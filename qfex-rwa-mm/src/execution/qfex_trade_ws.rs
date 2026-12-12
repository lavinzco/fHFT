use crate::auth::{build_auth_message, build_trade_ws_url, generate_nonce, now_unix_secs};
use crate::config::Credentials;
use crate::marketdata::now_ms;
use crate::protocol::{
    build_add_alo_order_msg, build_cancel_all_orders_msg, build_cancel_on_disconnect_msg,
    build_cancel_order_msg, build_get_user_orders_msg, build_trade_subscribe_msg,
    parse_trade_ws_event, BalanceResponseEvent, OrderResponseEvent, TradeWsEvent,
};
use crate::telemetry::ledger::{ExecOpKind, FillRecord, StrategyTelemetryCounters};
use futures_util::{SinkExt, StreamExt};
use rust_decimal::Decimal;
use serde_json::Value;
use std::collections::{HashMap, HashSet};
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::{broadcast, mpsc, RwLock};
use tokio::time::sleep;
use tokio_tungstenite::connect_async;
use tokio_tungstenite::tungstenite::Message;
use tracing::{debug, info, warn};

/// 订单生命周期状态机（红线 2：下单提交仅停留在 PendingPlace，必须等撮合 ACK 才升格 Open）
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LocalOrderState {
    PendingPlace,
    Open,
    PendingCancel,
}

#[derive(Debug, Clone)]
pub struct TrackedOrder {
    pub client_order_id: String,
    pub order_id: Option<String>,
    pub symbol: String,
    pub side: String,
    pub price: Decimal,
    pub qty: Decimal,
    pub filled_qty: Decimal,
    pub reduce_only: bool,
    pub state: LocalOrderState,
    pub place_sent_at: Instant,
    pub cancel_sent_at: Option<Instant>,
    pub last_update_ms: u64,
}

#[derive(Debug, Clone, Default)]
pub struct PositionState {
    pub qty: Decimal,
    pub average_price: Option<Decimal>,
    pub since_non_zero_ms: Option<u64>,
    pub last_update_ms: u64,
}

impl PositionState {
    pub fn update_qty(&mut self, new_qty: Decimal, now: u64) {
        if new_qty.is_zero() {
            self.since_non_zero_ms = None;
        } else if self.qty.is_zero() || (self.qty.is_sign_positive() != new_qty.is_sign_positive())
        {
            self.since_non_zero_ms = Some(now);
        }
        self.qty = new_qty;
        self.last_update_ms = now;
    }

    pub fn holding_secs(&self, now: u64) -> u64 {
        match self.since_non_zero_ms {
            Some(t0) if !self.qty.is_zero() => now.saturating_sub(t0) / 1_000,
            _ => 0,
        }
    }
}

#[derive(Debug, Default)]
pub struct AccountExecutionState {
    pub connected: bool,
    pub authenticated: bool,
    pub sub_orders: bool,
    pub sub_balances: bool,
    pub sub_positions: bool,
    pub balances_synced: bool,
    pub positions_sync_ready_at_ms: u64,
    pub balance: Option<BalanceResponseEvent>,
    pub positions: HashMap<String, PositionState>,
    pub active_orders: HashMap<String, TrackedOrder>,
    pub seen_trade_ids: HashSet<String>,
}

impl AccountExecutionState {
    /// 红线 2：私有 WS 必须完成鉴权、订阅、余额首帧同步以及仓位首帧同步窗口后，才允许放行报价。
    pub fn is_ready_to_quote(&self, now: u64) -> bool {
        self.connected
            && self.authenticated
            && self.sub_orders
            && self.sub_balances
            && self.sub_positions
            && self.balances_synced
            && self.positions_sync_ready_at_ms > 0
            && now >= self.positions_sync_ready_at_ms
    }

    pub fn equity_usd(&self) -> Option<Decimal> {
        self.balance.as_ref().and_then(|b| b.total_equity_usd())
    }

    pub fn position_qty(&self, symbol: &str) -> Decimal {
        self.positions
            .get(symbol)
            .map(|p| p.qty)
            .unwrap_or(Decimal::ZERO)
    }

    pub fn position_holding_secs(&self, symbol: &str, now: u64) -> u64 {
        self.positions
            .get(symbol)
            .map(|p| p.holding_secs(now))
            .unwrap_or(0)
    }

    /// 查找指定标的与方向的活跃订单（PendingPlace / Open / PendingCancel）
    pub fn active_orders_for_side(&self, symbol: &str, side: &str) -> Vec<TrackedOrder> {
        self.active_orders
            .values()
            .filter(|o| {
                o.symbol.eq_ignore_ascii_case(symbol) && o.side.eq_ignore_ascii_case(side)
            })
            .cloned()
            .collect()
    }

    /// 清理超时无回包的悬挂 PendingPlace / PendingCancel（防止孤儿状态卡死报价）
    pub fn prune_stale_pending(&mut self, now: u64, max_pending_ms: u64) -> usize {
        let before = self.active_orders.len();
        self.active_orders.retain(|_, o| {
            let stale = matches!(
                o.state,
                LocalOrderState::PendingPlace | LocalOrderState::PendingCancel
            ) && now.saturating_sub(o.last_update_ms) > max_pending_ms;
            !stale
        });
        before.saturating_sub(self.active_orders.len())
    }
}

#[derive(Debug, Clone)]
pub enum ExecCommand {
    PlaceAlo {
        symbol: String,
        side: String,
        price: Decimal,
        qty: Decimal,
        client_order_id: String,
        reduce_only: bool,
    },
    CancelOrder {
        symbol: String,
        order_id: Option<String>,
        client_order_id: String,
    },
    CancelAll {
        symbol: String,
    },
    QueryUserOrders {
        symbol: String,
    },
    Shutdown,
}

#[derive(Debug, Clone)]
pub enum ExecEvent {
    Rtt {
        op: ExecOpKind,
        ok: bool,
        rtt_ms: f64,
    },
    Fill(FillRecord),
    Rejected {
        symbol: Option<String>,
        reason: String,
    },
    AccountUpdated,
}

#[derive(Clone)]
pub struct QfexExecHandle {
    pub state: Arc<RwLock<AccountExecutionState>>,
    cmd_tx: mpsc::UnboundedSender<ExecCommand>,
}

impl QfexExecHandle {
    pub fn send_place_alo(
        &self,
        symbol: String,
        side: String,
        price: Decimal,
        qty: Decimal,
        client_order_id: String,
        reduce_only: bool,
    ) {
        let _ = self.cmd_tx.send(ExecCommand::PlaceAlo {
            symbol,
            side,
            price,
            qty,
            client_order_id,
            reduce_only,
        });
    }

    pub fn send_cancel_order(
        &self,
        symbol: String,
        order_id: Option<String>,
        client_order_id: String,
    ) {
        let _ = self.cmd_tx.send(ExecCommand::CancelOrder {
            symbol,
            order_id,
            client_order_id,
        });
    }

    pub fn send_cancel_all(&self, symbol: String) {
        let _ = self.cmd_tx.send(ExecCommand::CancelAll { symbol });
    }

    pub fn send_query_user_orders(&self, symbol: String) {
        let _ = self.cmd_tx.send(ExecCommand::QueryUserOrders { symbol });
    }

    pub fn send_shutdown(&self) {
        let _ = self.cmd_tx.send(ExecCommand::Shutdown);
    }
}

/// 启动 QFEX 私有交易 WS 协程（自动鉴权、开启 COD、首帧门控、FLAT 防卡死与 REDUCE_ONLY 自愈）
pub fn spawn_qfex_trade_ws_task(
    base_ws_url: String,
    creds: Credentials,
    target_symbols: Vec<String>,
    counters: Arc<StrategyTelemetryCounters>,
    event_tx: broadcast::Sender<ExecEvent>,
) -> (QfexExecHandle, tokio::task::JoinHandle<()>) {
    let state = Arc::new(RwLock::new(AccountExecutionState::default()));
    let (cmd_tx, mut cmd_rx) = mpsc::unbounded_channel::<ExecCommand>();
    let handle = QfexExecHandle {
        state: Arc::clone(&state),
        cmd_tx,
    };

    let task = tokio::spawn(async move {
        let mut backoff_ms: u64 = 500;
        let mut shutdown = false;

        while !shutdown {
            {
                let mut st = state.write().await;
                st.connected = false;
                st.authenticated = false;
                st.sub_orders = false;
                st.sub_balances = false;
                st.sub_positions = false;
                st.balances_synced = false;
                st.positions_sync_ready_at_ms = 0;
                // COD 开启时断连后交易所自动撤单，清空本地挂单防止幽灵单
                st.active_orders.clear();
            }

            let connect_url = build_trade_ws_url(&base_ws_url, &creds.api_key);
            info!(
                url = %base_ws_url,
                api_key = %creds.masked_key(),
                "connecting QFEX private Trade WS"
            );

            match connect_async(&connect_url).await {
                Ok((mut ws, _)) => {
                    backoff_ms = 500;
                    {
                        let mut st = state.write().await;
                        st.connected = true;
                    }

                    // 1. 立即发送 HMAC-SHA256 auth
                    let nonce = generate_nonce();
                    let ts = now_unix_secs();
                    let auth_msg = match build_auth_message(
                        &creds.api_key,
                        &creds.api_secret,
                        &nonce,
                        ts,
                    ) {
                        Ok(m) => m,
                        Err(e) => {
                            warn!(err = %e, "failed to build auth message");
                            break;
                        }
                    };
                    if let Err(e) = ws.send(Message::Text(auth_msg.to_string())).await {
                        warn!(err = %e, "failed to send auth frame");
                        sleep(Duration::from_millis(backoff_ms)).await;
                        continue;
                    }

                    // 2. 立即开启 Cancel-on-Disconnect 死人开关（红线 4）
                    let cod_msg = build_cancel_on_disconnect_msg(true);
                    let _ = ws.send(Message::Text(cod_msg.to_string())).await;

                    // 3. 订阅私有频道（orders / balances / positions）
                    let sub_msg =
                        build_trade_subscribe_msg(&["order_responses", "balances", "positions"]);
                    let _ = ws.send(Message::Text(sub_msg.to_string())).await;

                    // 4. 启动前全撤目标标的可能遗留的历史挂单
                    for sym in &target_symbols {
                        let ca = build_cancel_all_orders_msg(sym);
                        let _ = ws.send(Message::Text(ca.to_string())).await;
                    }

                    let rotate_sleep = tokio::time::sleep(Duration::from_secs(22 * 3600));
                    tokio::pin!(rotate_sleep);
                    let mut ping_interval = tokio::time::interval(Duration::from_secs(15));
                    ping_interval.tick().await;
                    let idle = tokio::time::sleep(Duration::from_secs(45));
                    tokio::pin!(idle);

                    loop {
                        tokio::select! {
                            _ = &mut rotate_sleep => {
                                info!("QFEX Trade WS reached 22h rotation; cancelling all & reconnecting");
                                for sym in &target_symbols {
                                    let _ = ws.send(Message::Text(build_cancel_all_orders_msg(sym).to_string())).await;
                                }
                                let _ = ws.close(None).await;
                                break;
                            }
                            _ = ping_interval.tick() => {
                                if let Err(e) = ws.send(Message::Ping(b"qfex-trade".to_vec())).await {
                                    warn!(err = %e, "QFEX Trade WS ping failed");
                                    break;
                                }
                            }
                            _ = &mut idle => {
                                warn!("QFEX Trade WS idle timeout (45s); reconnecting");
                                let _ = ws.close(None).await;
                                break;
                            }
                            cmd = cmd_rx.recv() => {
                                match cmd {
                                    None | Some(ExecCommand::Shutdown) => {
                                        info!("QFEX Trade WS received Shutdown; cancelling all open orders");
                                        for sym in &target_symbols {
                                            let _ = ws.send(Message::Text(build_cancel_all_orders_msg(sym).to_string())).await;
                                        }
                                        sleep(Duration::from_millis(250)).await;
                                        let _ = ws.close(None).await;
                                        shutdown = true;
                                        break;
                                    }
                                    Some(ExecCommand::PlaceAlo { symbol, side, price, qty, client_order_id, reduce_only }) => {
                                        match build_add_alo_order_msg(&symbol, &side, price, qty, &client_order_id, reduce_only) {
                                            Ok(msg) => {
                                                let now = now_ms();
                                                {
                                                    let mut st = state.write().await;
                                                    st.active_orders.insert(client_order_id.clone(), TrackedOrder {
                                                        client_order_id: client_order_id.clone(),
                                                        order_id: None,
                                                        symbol: symbol.clone(),
                                                        side: side.clone(),
                                                        price,
                                                        qty,
                                                        filled_qty: Decimal::ZERO,
                                                        reduce_only,
                                                        state: LocalOrderState::PendingPlace,
                                                        place_sent_at: Instant::now(),
                                                        cancel_sent_at: None,
                                                        last_update_ms: now,
                                                    });
                                                }
                                                if let Err(e) = ws.send(Message::Text(msg.to_string())).await {
                                                    warn!(err = %e, "failed to send add_order");
                                                    break;
                                                }
                                            }
                                            Err(e) => {
                                                warn!(err = %e, symbol = %symbol, "invalid ALO order params");
                                            }
                                        }
                                    }
                                    Some(ExecCommand::CancelOrder { symbol, order_id, client_order_id }) => {
                                        let (id_str, by_cid) = match order_id.as_deref() {
                                            Some(oid) => (oid, false),
                                            None => (client_order_id.as_str(), true),
                                        };
                                        let msg = build_cancel_order_msg(id_str, &symbol, by_cid);
                                        let now = now_ms();
                                        {
                                            let mut st = state.write().await;
                                            if let Some(o) = st.active_orders.get_mut(&client_order_id) {
                                                o.state = LocalOrderState::PendingCancel;
                                                o.cancel_sent_at = Some(Instant::now());
                                                o.last_update_ms = now;
                                            }
                                        }
                                        if let Err(e) = ws.send(Message::Text(msg.to_string())).await {
                                            warn!(err = %e, "failed to send cancel_order");
                                            break;
                                        }
                                    }
                                    Some(ExecCommand::CancelAll { symbol }) => {
                                        let msg = build_cancel_all_orders_msg(&symbol);
                                        if let Err(e) = ws.send(Message::Text(msg.to_string())).await {
                                            warn!(err = %e, "failed to send cancel_all_orders");
                                            break;
                                        }
                                    }
                                    Some(ExecCommand::QueryUserOrders { symbol }) => {
                                        let msg = build_get_user_orders_msg(&symbol, 50, 0);
                                        if let Err(e) = ws.send(Message::Text(msg.to_string())).await {
                                            warn!(err = %e, "failed to send get_user_orders");
                                            break;
                                        }
                                    }
                                }
                            }
                            msg = ws.next() => {
                                idle.as_mut().reset(tokio::time::Instant::now() + Duration::from_secs(45));
                                match msg {
                                    Some(Ok(Message::Text(txt))) => {
                                        if let Ok(val) = serde_json::from_str::<Value>(&txt) {
                                            let need_resync_sym = handle_trade_ws_message(
                                                &val,
                                                &state,
                                                &counters,
                                                &event_tx,
                                            )
                                            .await;
                                            // 红线 1：收到 REDUCE_ONLY 拒单立即触发仓位重同步 + 查单
                                            if let Some(sym) = need_resync_sym {
                                                let resub = build_trade_subscribe_msg(&["positions"]);
                                                let _ = ws.send(Message::Text(resub.to_string())).await;
                                                let q = build_get_user_orders_msg(&sym, 50, 0);
                                                let _ = ws.send(Message::Text(q.to_string())).await;
                                            }
                                        }
                                    }
                                    Some(Ok(Message::Ping(p))) => {
                                        let _ = ws.send(Message::Pong(p)).await;
                                    }
                                    Some(Ok(Message::Pong(_))) => {
                                        debug!("QFEX Trade WS pong");
                                    }
                                    Some(Ok(Message::Close(f))) => {
                                        warn!(frame = ?f, "QFEX Trade WS closed by server");
                                        break;
                                    }
                                    Some(Err(e)) => {
                                        warn!(err = %e, "QFEX Trade WS read error");
                                        break;
                                    }
                                    None => {
                                        warn!("QFEX Trade WS stream ended");
                                        break;
                                    }
                                    _ => {}
                                }
                            }
                        }
                    }
                }
                Err(e) => {
                    warn!(err = %e, backoff_ms, "QFEX Trade WS connect failed");
                }
            }

            if !shutdown {
                sleep(Duration::from_millis(backoff_ms)).await;
                backoff_ms = (backoff_ms * 2).min(10_000);
            }
        }
    });

    (handle, task)
}

async fn handle_trade_ws_message(
    val: &Value,
    state: &Arc<RwLock<AccountExecutionState>>,
    counters: &Arc<StrategyTelemetryCounters>,
    event_tx: &broadcast::Sender<ExecEvent>,
) -> Option<String> {
    let now = now_ms();
    match parse_trade_ws_event(val) {
        TradeWsEvent::Authenticated(ok) => {
            let mut st = state.write().await;
            st.authenticated = ok;
            info!(authenticated = ok, "QFEX Trade WS auth response");
            None
        }
        TradeWsEvent::Subscribed(ch) => {
            let mut st = state.write().await;
            match ch.as_str() {
                "order_responses" => st.sub_orders = true,
                "balances" => st.sub_balances = true,
                "positions" => {
                    st.sub_positions = true;
                    // 若账户为空仓可能不推某标的 position_response，给 1200ms 首帧快照接收窗口后放行
                    if st.positions_sync_ready_at_ms == 0 {
                        st.positions_sync_ready_at_ms = now.saturating_add(1_200);
                    }
                }
                _ => {}
            }
            info!(channel = %ch, "QFEX Trade WS subscribed");
            None
        }
        TradeWsEvent::BalanceResponse(bal) => {
            let eq = bal.total_equity_usd();
            let mut st = state.write().await;
            st.balances_synced = true;
            st.balance = Some(bal);
            debug!(equity_usd = ?eq, "updated QFEX balance snapshot");
            let _ = event_tx.send(ExecEvent::AccountUpdated);
            None
        }
        TradeWsEvent::PositionResponse(pos) => {
            let mut st = state.write().await;
            let entry = st.positions.entry(pos.symbol.clone()).or_default();
            entry.average_price = pos.average_price;
            entry.update_qty(pos.position, now);
            debug!(
                symbol = %pos.symbol,
                position = %pos.position,
                open_orders = ?pos.open_orders,
                "updated QFEX position snapshot"
            );
            let _ = event_tx.send(ExecEvent::AccountUpdated);
            None
        }
        TradeWsEvent::ParseWarning(msg) => {
            // 红线 1：解析失败显式打 WARN，绝不静默丢弃
            warn!(detail = %msg, "QFEX Trade WS payload parse warning");
            None
        }
        TradeWsEvent::OrderResponse(ord) => {
            apply_order_response(&ord, state, event_tx, now).await;
            None
        }
        TradeWsEvent::UserOrdersSnapshot(orders) => {
            let mut st = state.write().await;
            let live_ids: HashSet<String> = orders
                .iter()
                .filter_map(|o| o.client_order_id.clone().or_else(|| o.order_id.clone()))
                .collect();
            let before = st.active_orders.len();
            st.active_orders.retain(|cid, o| {
                // 刚发出的 2s 内 Pending 单不误删，其余以交易所快照为准
                if now.saturating_sub(o.last_update_ms) < 2_000 {
                    return true;
                }
                live_ids.contains(cid)
                    || o.order_id
                        .as_ref()
                        .map(|oid| live_ids.contains(oid))
                        .unwrap_or(false)
            });
            let pruned = before.saturating_sub(st.active_orders.len());
            if pruned > 0 {
                info!(pruned, exchange_open = orders.len(), "reconciled orphan local orders via get_user_orders");
            }
            None
        }
        TradeWsEvent::Error(err) => {
            let combined = format!("{}: {}", err.code, err.message);
            warn!(
                code = %err.code,
                message = %err.message,
                symbol = ?err.incoming_symbol,
                cid = ?err.incoming_client_order_id,
                "QFEX Trade WS error"
            );
            let _ = event_tx.send(ExecEvent::Rejected {
                symbol: err.incoming_symbol.clone(),
                reason: combined.clone(),
            });

            // 清理对应挂单
            if let Some(cid) = &err.incoming_client_order_id {
                let mut st = state.write().await;
                st.active_orders.remove(cid);
            }

            // 红线 1：收到 REDUCE_ONLY 拒单立即归零本地仓位并触发重同步
            let up = combined.to_ascii_uppercase();
            if up.contains("REDUCE_ONLY") || up.contains("REDUCE ONLY") {
                counters.reduce_only_resyncs.fetch_add(1, Ordering::Relaxed);
                if let Some(sym) = err.incoming_symbol {
                    let mut st = state.write().await;
                    let entry = st.positions.entry(sym.clone()).or_default();
                    warn!(
                        symbol = %sym,
                        prev_qty = %entry.qty,
                        "REDUCE_ONLY reject detected; forcing local position reset to FLAT and triggering resync"
                    );
                    entry.update_qty(Decimal::ZERO, now);
                    return Some(sym);
                }
            }
            None
        }
        TradeWsEvent::Other => None,
    }
}

async fn apply_order_response(
    ord: &OrderResponseEvent,
    state: &Arc<RwLock<AccountExecutionState>>,
    event_tx: &broadcast::Sender<ExecEvent>,
    now: u64,
) {
    let status_up = ord.status.to_ascii_uppercase();
    let mut st = state.write().await;

    // 定位本地跟踪订单（优先 client_order_id，其次 order_id）
    let key = ord
        .client_order_id
        .clone()
        .filter(|cid| st.active_orders.contains_key(cid))
        .or_else(|| {
            ord.order_id.as_ref().and_then(|oid| {
                st.active_orders
                    .iter()
                    .find(|(_, v)| v.order_id.as_deref() == Some(oid.as_str()))
                    .map(|(k, _)| k.clone())
            })
        });

    let mut emit_fill: Option<FillRecord> = None;
    let mut emit_rtt: Option<(ExecOpKind, bool, f64)> = None;
    let mut remove_key = false;

    if let Some(ref k) = key {
        let st_inner = &mut *st;
        let seen_ids = &st_inner.seen_trade_ids;
        let active_orders = &mut st_inner.active_orders;
        if let Some(tracked) = active_orders.get_mut(k) {
            if let Some(oid) = &ord.order_id {
                tracked.order_id = Some(oid.clone());
            }
            tracked.last_update_ms = now;

            // 检测成交增量（quantity - quantity_remaining 或 FILLED）
            let total_q = ord.quantity.unwrap_or(tracked.qty);
            let rem_q = ord.quantity_remaining.unwrap_or(total_q);
            let cum_filled = (total_q - rem_q).max(Decimal::ZERO);
            let delta_qty = cum_filled - tracked.filled_qty;

            if delta_qty > Decimal::ZERO
                || matches!(status_up.as_str(), "FILLED" | "PARTIALLY_FILLED")
            {
                let fill_qty = if delta_qty > Decimal::ZERO {
                    delta_qty
                } else if status_up == "FILLED" {
                    (tracked.qty - tracked.filled_qty).max(Decimal::ZERO)
                } else {
                    Decimal::ZERO
                };
                if fill_qty > Decimal::ZERO {
                    let tid = ord.trade_id.clone().unwrap_or_else(|| {
                        format!(
                            "{}-{}",
                            tracked.order_id.as_deref().unwrap_or(&tracked.client_order_id),
                            cum_filled.normalize()
                        )
                    });
                    if !seen_ids.contains(&tid) {
                        tracked.filled_qty = cum_filled.max(tracked.filled_qty + fill_qty);
                        let is_maker = ord
                            .order_type
                            .as_deref()
                            .map(|t| t.eq_ignore_ascii_case("ALO") || t.eq_ignore_ascii_case("LIMIT"))
                            .unwrap_or(true);
                        emit_fill = Some(FillRecord {
                            trade_id: tid,
                            order_id: tracked.order_id.clone().unwrap_or_default(),
                            client_order_id: tracked.client_order_id.clone(),
                            symbol: tracked.symbol.clone(),
                            side: ord.side.clone().unwrap_or_else(|| tracked.side.clone()),
                            price: ord.price.unwrap_or(tracked.price),
                            qty: fill_qty,
                            fee_usd: Decimal::ZERO, // QFEX Maker 0 bps
                            is_maker,
                            reduce_only: ord.reduce_only || tracked.reduce_only,
                        });
                    }
                }
            }

            if matches!(status_up.as_str(), "ACK" | "NEW" | "OPEN" | "ACCEPTED") {
                if tracked.state == LocalOrderState::PendingPlace {
                    let rtt_ms = tracked.place_sent_at.elapsed().as_secs_f64() * 1000.0;
                    emit_rtt = Some((ExecOpKind::AddOrder, true, rtt_ms));
                    tracked.state = LocalOrderState::Open;
                }
            } else if status_up.contains("CANCEL") {
                if let Some(t_c) = tracked.cancel_sent_at {
                    let rtt_ms = t_c.elapsed().as_secs_f64() * 1000.0;
                    emit_rtt = Some((ExecOpKind::CancelOrder, true, rtt_ms));
                }
                remove_key = true;
            } else if status_up == "FILLED" {
                remove_key = true;
            } else if status_up.contains("REJECT") {
                if tracked.state == LocalOrderState::PendingPlace {
                    let rtt_ms = tracked.place_sent_at.elapsed().as_secs_f64() * 1000.0;
                    emit_rtt = Some((ExecOpKind::AddOrder, false, rtt_ms));
                }
                remove_key = true;
            }
        }
    }

    if let Some(fill) = emit_fill {
        st.seen_trade_ids.insert(fill.trade_id.clone());
        // 乐观更新本地仓位，随后由交易所 position_response 精确覆盖
        let signed_delta = if fill.side.eq_ignore_ascii_case("BUY") {
            fill.qty
        } else {
            -fill.qty
        };
        let entry = st.positions.entry(fill.symbol.clone()).or_default();
        let next_qty = entry.qty + signed_delta;
        entry.update_qty(next_qty, now);
        info!(
            symbol = %fill.symbol,
            side = %fill.side,
            price = %fill.price,
            qty = %fill.qty,
            est_pos = %next_qty,
            "QFEX order fill recorded"
        );
        let _ = event_tx.send(ExecEvent::Fill(fill));
    }

    if remove_key {
        if let Some(k) = key {
            st.active_orders.remove(&k);
        }
    }

    drop(st);

    if let Some((op, ok, rtt_ms)) = emit_rtt {
        let _ = event_tx.send(ExecEvent::Rtt { op, ok, rtt_ms });
    }
    if status_up.contains("REJECT") {
        let _ = event_tx.send(ExecEvent::Rejected {
            symbol: ord.symbol.clone(),
            reason: ord
                .rejection_reason
                .clone()
                .unwrap_or_else(|| ord.status.clone()),
        });
    }
}
