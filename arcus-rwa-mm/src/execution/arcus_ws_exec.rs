// arcus-rwa-mm/src/execution/arcus_ws_exec.rs
#![allow(dead_code)]

use crate::auth::arcus_sign::{ArcusSigner, Side, TimeInForce};
use crate::config::{AppConfig, Credentials, NetworkEnv};
use crate::marketdata::{now_ms, now_ns};
use crate::protocol::{
    CancelOrderBody, OrderRecord, OrdersSnapshotContents, PlaceOrderBody, PositionRecord,
    PositionsPayload, ScheduleCancelBody, UserFillRecord, WsPostEnvelope, WsSignedRequest,
};
use crate::strategy::quote_engine::{DesiredOrder, MarketSpec};
use anyhow::{anyhow, Result};
use futures_util::{SinkExt, StreamExt};
use rust_decimal::Decimal;
use serde::Serialize;
use serde_json::{json, Value};
use std::collections::{HashMap, HashSet, VecDeque};
use std::str::FromStr;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::{broadcast, mpsc, watch, RwLock};
use tokio::time::sleep;
use tokio_tungstenite::connect_async;
use tokio_tungstenite::tungstenite::Message;
use tracing::{debug, error, info, warn};

/// 主网实锤要求 goodTilTime >= +1 个月，统一设为 +40 天（微秒）
const GOOD_TIL_AHEAD_US: u64 = 40 * 86_400 * 1_000_000;
/// 单个挂单/撤单在途状态超时兜底阈值（ms）
const PENDING_SLOT_TIMEOUT_MS: u64 = 5_000;
/// 紧急撤单 / scheduleCancel 预留的额外在途槽位（40 + 8 = 48 < 服务端硬限 50）
const EMERGENCY_INFLIGHT_HEADROOM: usize = 8;
/// 小时止损滚动窗口长度（ms）
const ONE_HOUR_MS: u64 = 3_600_000;

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
struct CancelAllOrdersBody {
    address: String,
    account_index: u32,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ExecOpKind {
    PlaceOrder,
    CancelOrder,
    CancelAllOrders,
    ScheduleCancelArm,
    ScheduleCancelDisarm,
}

impl ExecOpKind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::PlaceOrder => "placeOrder",
            Self::CancelOrder => "cancelOrder",
            Self::CancelAllOrders => "cancelAllOrders",
            Self::ScheduleCancelArm => "scheduleCancelArm",
            Self::ScheduleCancelDisarm => "scheduleCancelDisarm",
        }
    }
}

/// 发送给第 4 步遥测与主策略循环的执行层事件
#[derive(Debug, Clone)]
pub enum ExecEvent {
    RttSample {
        op: ExecOpKind,
        market_id: Option<u32>,
        status: u64,
        rtt_ms: f64,
        ts_ms: u64,
    },
    OrderTerminal {
        market_id: u32,
        side: Side,
        client_id: Option<String>,
        status: String,
        rejection_reason: Option<String>,
    },
    LiveFill {
        fill: UserFillRecord,
        recv_ms: u64,
    },
    FundingPayment {
        market_id: u32,
        symbol: Option<String>,
        funding_rate: Decimal,
        size: Decimal,
        payment: Decimal,
        time_us: u64,
    },
    PositionChanged {
        market_id: u32,
        position_qty: Decimal,
    },
    HardStopLossTriggered {
        reason: String,
        hourly_pnl_usd: Decimal,
        daily_pnl_usd: Decimal,
    },
}

/// 策略循环下发给私有执行 WS Actor 的控制指令
#[derive(Debug, Clone)]
pub enum ExecCommand {
    Place {
        spec: MarketSpec,
        side: Side,
        order: DesiredOrder,
        client_id: String,
    },
    CancelByClientId {
        market_id: u32,
        side: Side,
        client_id: String,
        emergency: bool,
    },
    CancelByOrderId {
        market_id: u32,
        side: Side,
        order_id: String,
        emergency: bool,
    },
    /// 仅用于账户硬止损或紧急全撤，常规做市循环严禁调用
    EmergencyCancelAllAndHalt {
        reason: String,
    },
}

/// 单标的、单方向（买或卖）的本地挂单状态机
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum OrderSlot {
    Empty,
    PendingPlace {
        client_id: String,
        price: Decimal,
        qty: Decimal,
        reduce_only: bool,
        sent_ms: u64,
    },
    Open {
        client_id: Option<String>,
        order_id: String,
        price: Decimal,
        qty: Decimal,
        remaining_qty: Decimal,
        reduce_only: bool,
        updated_ms: u64,
    },
    PendingCancel {
        client_id: Option<String>,
        order_id: Option<String>,
        sent_ms: u64,
    },
}

impl OrderSlot {
    pub fn is_empty(&self) -> bool {
        matches!(self, Self::Empty)
    }

    pub fn matches_ids(&self, order_id: &str, client_id: Option<&str>) -> bool {
        match self {
            Self::Empty => false,
            Self::PendingPlace {
                client_id: my_cid, ..
            } => client_id.is_some_and(|c| c == my_cid),
            Self::Open {
                client_id: my_cid,
                order_id: my_oid,
                ..
            } => my_oid == order_id || (my_cid.is_some() && my_cid.as_deref() == client_id),
            Self::PendingCancel {
                client_id: my_cid,
                order_id: my_oid,
                ..
            } => {
                my_oid.as_deref() == Some(order_id)
                    || (my_cid.is_some() && my_cid.as_deref() == client_id)
            }
        }
    }
}

#[derive(Debug, Clone)]
pub struct MarketOrderPair {
    pub bid: OrderSlot,
    pub ask: OrderSlot,
    pub last_bid_action_ms: u64,
    pub last_ask_action_ms: u64,
}

impl Default for MarketOrderPair {
    fn default() -> Self {
        Self {
            bid: OrderSlot::Empty,
            ask: OrderSlot::Empty,
            last_bid_action_ms: 0,
            last_ask_action_ms: 0,
        }
    }
}

impl MarketOrderPair {
    pub fn slot(&self, side: Side) -> &OrderSlot {
        match side {
            Side::Buy => &self.bid,
            Side::Sell => &self.ask,
        }
    }

    pub fn slot_mut(&mut self, side: Side) -> &mut OrderSlot {
        match side {
            Side::Buy => &mut self.bid,
            Side::Sell => &mut self.ask,
        }
    }

    pub fn last_action_ms(&self, side: Side) -> u64 {
        match side {
            Side::Buy => self.last_bid_action_ms,
            Side::Sell => self.last_ask_action_ms,
        }
    }

    pub fn set_last_action_ms(&mut self, side: Side, ts_ms: u64) {
        match side {
            Side::Buy => self.last_bid_action_ms = ts_ms,
            Side::Sell => self.last_ask_action_ms = ts_ms,
        }
    }
}

#[derive(Debug, Clone, Default)]
pub struct PositionState {
    /// 正数 = LONG，负数 = SHORT，0 = FLAT
    pub qty: Decimal,
    pub avg_entry_price: Option<Decimal>,
    pub opened_at_ms: Option<u64>,
}

impl PositionState {
    pub fn holding_secs(&self, now_ms: u64) -> u64 {
        if self.qty.is_zero() {
            return 0;
        }
        self.opened_at_ms
            .map(|t| now_ms.saturating_sub(t) / 1_000)
            .unwrap_or(0)
    }

    pub fn update_signed_qty(&mut self, new_qty: Decimal, avg_entry: Option<Decimal>, now_ms: u64) {
        let prev_qty = self.qty;
        self.qty = new_qty;
        self.avg_entry_price = if new_qty.is_zero() { None } else { avg_entry };

        if new_qty.is_zero() {
            self.opened_at_ms = None;
        } else if prev_qty.is_zero() || (prev_qty > Decimal::ZERO) != (new_qty > Decimal::ZERO) {
            // 新开仓或仓位反向时重置持仓计时
            self.opened_at_ms = Some(now_ms);
        } else if self.opened_at_ms.is_none() {
            self.opened_at_ms = Some(now_ms);
        }
    }
}

/// 小时 -$7.5 / 单日 -$15.0 硬止损追踪器（对 netDeposits 变化免疫）
#[derive(Debug, Clone)]
pub struct StopLossTracker {
    hourly_limit_usd: Decimal,
    daily_limit_usd: Decimal,
    hourly_window: VecDeque<(u64, Decimal)>,
    current_utc_day: Option<u64>,
    day_anchor_adj_equity: Option<Decimal>,
    pub triggered_reason: Option<String>,
}

impl StopLossTracker {
    pub fn new(hourly_limit_usd: Decimal, daily_limit_usd: Decimal) -> Self {
        Self {
            hourly_limit_usd: hourly_limit_usd.abs(),
            daily_limit_usd: daily_limit_usd.abs(),
            hourly_window: VecDeque::new(),
            current_utc_day: None,
            day_anchor_adj_equity: None,
            triggered_reason: None,
        }
    }

    /// 输入账户实时权益与净入金，返回 (hourly_pnl, daily_pnl, 是否刚触发硬止损)
    pub fn update_equity(
        &mut self,
        account_equity: Decimal,
        net_deposits: Decimal,
        now_ms: u64,
    ) -> (Decimal, Decimal, Option<String>) {
        let adj_equity = account_equity - net_deposits;
        let utc_day = now_ms / 86_400_000;

        if self.current_utc_day != Some(utc_day) {
            self.current_utc_day = Some(utc_day);
            self.day_anchor_adj_equity = Some(adj_equity);
        }

        self.hourly_window.push_back((now_ms, adj_equity));
        let cutoff = now_ms.saturating_sub(ONE_HOUR_MS);
        while self.hourly_window.len() > 1 {
            if let Some(&(ts, _)) = self.hourly_window.front() {
                if ts < cutoff {
                    self.hourly_window.pop_front();
                } else {
                    break;
                }
            }
        }

        let hour_anchor = self
            .hourly_window
            .front()
            .map(|&(_, eq)| eq)
            .unwrap_or(adj_equity);
        let day_anchor = self.day_anchor_adj_equity.unwrap_or(adj_equity);

        let hourly_pnl = adj_equity - hour_anchor;
        let daily_pnl = adj_equity - day_anchor;

        if self.triggered_reason.is_some() {
            return (hourly_pnl, daily_pnl, None);
        }

        if hourly_pnl <= -self.hourly_limit_usd {
            let reason = format!(
                "HOURLY_STOP_LOSS_BREACHED (pnl={:.2} <= -{:.2})",
                hourly_pnl, self.hourly_limit_usd
            );
            self.triggered_reason = Some(reason.clone());
            return (hourly_pnl, daily_pnl, Some(reason));
        }
        if daily_pnl <= -self.daily_limit_usd {
            let reason = format!(
                "DAILY_STOP_LOSS_BREACHED (pnl={:.2} <= -{:.2})",
                daily_pnl, self.daily_limit_usd
            );
            self.triggered_reason = Some(reason.clone());
            return (hourly_pnl, daily_pnl, Some(reason));
        }

        (hourly_pnl, daily_pnl, None)
    }
}

/// 线程共享的账户仓位、活单、去重成交与风控止损状态
#[derive(Debug)]
pub struct AccountExecutionState {
    pub orders: HashMap<u32, MarketOrderPair>,
    pub positions: HashMap<u32, PositionState>,
    pub seen_trade_ids: HashSet<String>,
    pub stop_loss: StopLossTracker,
    pub account_equity: Option<Decimal>,
    pub free_collateral: Option<Decimal>,
    pub net_quote_balance: Option<Decimal>,
    pub net_deposits: Option<Decimal>,
    pub place_backoff_until_ms: u64,
    pub ws_ready: bool,
    pub orders_synced: bool,
    pub positions_synced: bool,
    pub halted_reason: Option<String>,
    client_seq: u64,
}

impl AccountExecutionState {
    pub fn new(hourly_stop_loss_usd: Decimal, daily_stop_loss_usd: Decimal) -> Self {
        Self {
            orders: HashMap::new(),
            positions: HashMap::new(),
            seen_trade_ids: HashSet::new(),
            stop_loss: StopLossTracker::new(hourly_stop_loss_usd, daily_stop_loss_usd),
            account_equity: None,
            free_collateral: None,
            net_quote_balance: None,
            net_deposits: None,
            place_backoff_until_ms: 0,
            ws_ready: false,
            orders_synced: false,
            positions_synced: false,
            halted_reason: None,
            client_seq: 1,
        }
    }

    /// 私有 WS 连上且 orders + positions 首帧快照均已同步后，才允许对外报价，防止带仓重启重挂
    pub fn is_ready_for_quoting(&self) -> bool {
        self.ws_ready && self.orders_synced && self.positions_synced
    }

    pub fn reset_ws_session(&mut self) {
        self.ws_ready = false;
        self.orders_synced = false;
        self.positions_synced = false;
    }

    pub fn next_client_id(&mut self, market_id: u32, side: Side, now_ms: u64) -> String {
        let seq = self.client_seq;
        self.client_seq = self.client_seq.wrapping_add(1);
        let s = match side {
            Side::Buy => 'b',
            Side::Sell => 's',
        };
        format!("mm-{market_id}-{s}-{:x}-{seq}", now_ms & 0xffff_ffff)
    }

    pub fn position_qty(&self, market_id: u32) -> Decimal {
        self.positions
            .get(&market_id)
            .map(|p| p.qty)
            .unwrap_or(Decimal::ZERO)
    }

    pub fn holding_secs(&self, market_id: u32, now_ms: u64) -> u64 {
        self.positions
            .get(&market_id)
            .map(|p| p.holding_secs(now_ms))
            .unwrap_or(0)
    }

    /// 计算除 exclude_market_id 外所有标的的绝对名义敞口之和（用于双币 $175 上限）
    pub fn other_markets_abs_notional_usd(
        &self,
        exclude_market_id: u32,
        mids: &HashMap<u32, Decimal>,
    ) -> Decimal {
        let mut total = Decimal::ZERO;
        for (&mid_id, pos) in &self.positions {
            if mid_id == exclude_market_id || pos.qty.is_zero() {
                continue;
            }
            if let Some(&px) = mids.get(&mid_id).or(pos.avg_entry_price.as_ref()) {
                total += (pos.qty * px).abs();
            }
        }
        total
    }

    /// 清理超时的 PendingPlace / PendingCancel 槽位，避免丢帧导致永久锁死
    pub fn expire_stale_pending(&mut self, now_ms: u64) {
        for pair in self.orders.values_mut() {
            for side in [Side::Buy, Side::Sell] {
                let is_stale = match pair.slot(side) {
                    OrderSlot::PendingPlace { sent_ms, .. }
                    | OrderSlot::PendingCancel { sent_ms, .. } => {
                        now_ms.saturating_sub(*sent_ms) >= PENDING_SLOT_TIMEOUT_MS
                    }
                    _ => false,
                };
                if is_stale {
                    warn!(?side, "expiring stale pending order slot");
                    *pair.slot_mut(side) = OrderSlot::Empty;
                }
            }
        }
    }

    /// 比对单侧目标订单与当前活单状态，输出精确的执行命令（含 250ms 死区与紧急撤单旁路）
    #[allow(clippy::too_many_arguments)]
    pub fn reconcile_side(
        &mut self,
        spec: &MarketSpec,
        side: Side,
        desired: Option<DesiredOrder>,
        emergency_cancel: bool,
        min_requote_ms: u64,
        now_ms: u64,
    ) -> Option<ExecCommand> {
        if !self.is_ready_for_quoting() {
            return None;
        }
        self.expire_stale_pending(now_ms);

        let market_id = spec.market_id;
        let slot_snapshot = self
            .orders
            .get(&market_id)
            .map(|p| (p.slot(side).clone(), p.last_action_ms(side)))
            .unwrap_or((OrderSlot::Empty, 0));
        let (slot, last_action_ms) = slot_snapshot;
        let deadband_ok = now_ms.saturating_sub(last_action_ms) >= min_requote_ms;

        // 1. 不需要挂单（desired == None）或触发紧急撤单
        if desired.is_none() || emergency_cancel {
            match slot {
                OrderSlot::Empty | OrderSlot::PendingCancel { .. } => return None,
                OrderSlot::PendingPlace { client_id, .. } => {
                    if !emergency_cancel && !deadband_ok {
                        return None;
                    }
                    let pair = self.orders.entry(market_id).or_default();
                    *pair.slot_mut(side) = OrderSlot::PendingCancel {
                        client_id: Some(client_id.clone()),
                        order_id: None,
                        sent_ms: now_ms,
                    };
                    pair.set_last_action_ms(side, now_ms);
                    return Some(ExecCommand::CancelByClientId {
                        market_id,
                        side,
                        client_id,
                        emergency: emergency_cancel,
                    });
                }
                OrderSlot::Open {
                    client_id,
                    order_id,
                    ..
                } => {
                    if !emergency_cancel && !deadband_ok {
                        return None;
                    }
                    let pair = self.orders.entry(market_id).or_default();
                    *pair.slot_mut(side) = OrderSlot::PendingCancel {
                        client_id: client_id.clone(),
                        order_id: Some(order_id.clone()),
                        sent_ms: now_ms,
                    };
                    pair.set_last_action_ms(side, now_ms);
                    return if let Some(cid) = client_id {
                        Some(ExecCommand::CancelByClientId {
                            market_id,
                            side,
                            client_id: cid,
                            emergency: emergency_cancel,
                        })
                    } else {
                        Some(ExecCommand::CancelByOrderId {
                            market_id,
                            side,
                            order_id,
                            emergency: emergency_cancel,
                        })
                    };
                }
            }
        }

        // 2. 目标有挂单，且未触发全局停机或 429 退避
        let target = desired.unwrap();
        if self.halted_reason.is_some() || now_ms < self.place_backoff_until_ms {
            return None;
        }

        match slot {
            OrderSlot::Empty => {
                if !deadband_ok {
                    return None;
                }
                let cid = self.next_client_id(market_id, side, now_ms);
                let pair = self.orders.entry(market_id).or_default();
                *pair.slot_mut(side) = OrderSlot::PendingPlace {
                    client_id: cid.clone(),
                    price: target.price,
                    qty: target.qty,
                    reduce_only: target.reduce_only,
                    sent_ms: now_ms,
                };
                pair.set_last_action_ms(side, now_ms);
                Some(ExecCommand::Place {
                    spec: spec.clone(),
                    side,
                    order: target,
                    client_id: cid,
                })
            }
            OrderSlot::PendingPlace { .. } | OrderSlot::PendingCancel { .. } => None,
            OrderSlot::Open {
                client_id,
                order_id,
                price,
                remaining_qty,
                reduce_only,
                ..
            } => {
                // 价格、方向、reduce_only 一致且剩余量差距不大时直接保队不改单
                let same_px = price.normalize() == target.price.normalize();
                let same_ro = reduce_only == target.reduce_only;
                let qty_close = if target.qty > Decimal::ZERO {
                    ((remaining_qty - target.qty).abs() / target.qty)
                        <= Decimal::from_str("0.15").unwrap()
                } else {
                    false
                };
                if same_px && same_ro && qty_close {
                    return None;
                }
                if !deadband_ok {
                    return None;
                }

                // 改单统一走已实锤的 8.4ms 单笔 cancelOrder(clientId)，终结推送到达后即时以最新价重挂
                let pair = self.orders.entry(market_id).or_default();
                *pair.slot_mut(side) = OrderSlot::PendingCancel {
                    client_id: client_id.clone(),
                    order_id: Some(order_id.clone()),
                    sent_ms: now_ms,
                };
                pair.set_last_action_ms(side, now_ms);
                if let Some(cid) = client_id {
                    Some(ExecCommand::CancelByClientId {
                        market_id,
                        side,
                        client_id: cid,
                        emergency: false,
                    })
                } else {
                    Some(ExecCommand::CancelByOrderId {
                        market_id,
                        side,
                        order_id,
                        emergency: false,
                    })
                }
            }
        }
    }

    /// 处理 orders 频道快照（严格只载入 openOrders，严禁合并 recentClosedOrders）
    pub fn apply_orders_snapshot(&mut self, snap: OrdersSnapshotContents, now_ms: u64) {
        self.orders.clear();
        self.orders_synced = true;
        for rec in snap.open_orders {
            if !rec.status.eq_ignore_ascii_case("OPEN") {
                continue;
            }
            let Some(side) = parse_order_side(&rec.side) else {
                continue;
            };
            let pair = self.orders.entry(rec.market_id).or_default();
            *pair.slot_mut(side) = OrderSlot::Open {
                client_id: rec.client_id,
                order_id: rec.order_id,
                price: rec.price,
                qty: rec.original_size,
                remaining_qty: rec.remaining_size,
                reduce_only: false,
                updated_ms: now_ms,
            };
        }
    }

    /// 处理 orders 频道单条流式事件
    pub fn apply_order_update(&mut self, rec: OrderRecord, now_ms: u64) -> Option<ExecEvent> {
        let status_upper = rec.status.to_ascii_uppercase();
        let parsed_side = parse_order_side(&rec.side);

        // 终结态且 market_id == 0（主网部分拒单帧不回填 marketId）：全局扫表匹配并立即清槽，防 5s 卡死
        if rec.market_id == 0 && is_terminal_order_status(&status_upper) {
            let sides_to_check: &[Side] = match parsed_side {
                Some(s) => &[s],
                None => &[Side::Buy, Side::Sell],
            };
            let mut matched: Option<(u32, Side)> = None;
            'outer: for (&mkt_id, pair) in self.orders.iter_mut() {
                for &side in sides_to_check {
                    if pair.slot(side).matches_ids(&rec.order_id, rec.client_id.as_deref()) {
                        *pair.slot_mut(side) = OrderSlot::Empty;
                        matched = Some((mkt_id, side));
                        break 'outer;
                    }
                }
            }
            if let Some((matched_mkt_id, matched_side)) = matched {
                return Some(ExecEvent::OrderTerminal {
                    market_id: matched_mkt_id,
                    side: matched_side,
                    client_id: rec.client_id,
                    status: status_upper,
                    rejection_reason: rec.rejection_reason,
                });
            }
            return parsed_side.map(|side| ExecEvent::OrderTerminal {
                market_id: 0,
                side,
                client_id: rec.client_id,
                status: status_upper,
                rejection_reason: rec.rejection_reason,
            });
        }

        let side = parsed_side?;
        let pair = self.orders.entry(rec.market_id).or_default();

        if status_upper == "OPEN" {
            // 若该单正在撤单中，忽略迟到的 OPEN 帧，防止覆盖 PendingCancel 意图
            if let OrderSlot::PendingCancel { .. } = pair.slot(side) {
                if pair.slot(side).matches_ids(&rec.order_id, rec.client_id.as_deref()) {
                    return None;
                }
            }
            let prev_ro = match pair.slot(side) {
                OrderSlot::PendingPlace { reduce_only, .. }
                | OrderSlot::Open { reduce_only, .. } => *reduce_only,
                _ => false,
            };
            *pair.slot_mut(side) = OrderSlot::Open {
                client_id: rec.client_id,
                order_id: rec.order_id,
                price: rec.price,
                qty: rec.original_size,
                remaining_qty: rec.remaining_size,
                reduce_only: prev_ro,
                updated_ms: now_ms,
            };
            return None;
        }

        // 终结态：FILLED / CANCELED / MARGIN_CANCELED / REJECTED / LIQUIDATED / ADL
        if is_terminal_order_status(&status_upper) {
            if pair.slot(side).matches_ids(&rec.order_id, rec.client_id.as_deref()) {
                *pair.slot_mut(side) = OrderSlot::Empty;
            }
            return Some(ExecEvent::OrderTerminal {
                market_id: rec.market_id,
                side,
                client_id: rec.client_id,
                status: status_upper,
                rejection_reason: rec.rejection_reason,
            });
        }
        None
    }

    /// 处理 positions 频道快照（Map）与流式增量（1-element Vec）
    pub fn apply_positions_payload(
        &mut self,
        is_snapshot: bool,
        payload: PositionsPayload,
        now_ms: u64,
    ) -> Vec<ExecEvent> {
        if is_snapshot {
            self.positions_synced = true;
        }
        let mut events = Vec::new();
        let rows: Vec<PositionRecord> = match payload {
            PositionsPayload::SnapshotMap(map) => {
                if is_snapshot {
                    // 快照中未出现的标的视为空仓
                    let present: HashSet<u32> = map.values().map(|r| r.market_id).collect();
                    for (&mkt_id, pos) in self.positions.iter_mut() {
                        if !present.contains(&mkt_id) && !pos.qty.is_zero() {
                            pos.update_signed_qty(Decimal::ZERO, None, now_ms);
                            events.push(ExecEvent::PositionChanged {
                                market_id: mkt_id,
                                position_qty: Decimal::ZERO,
                            });
                        }
                    }
                }
                map.into_values().collect()
            }
            PositionsPayload::StreamList(list) => list,
        };

        for rec in rows {
            let signed_qty = match rec.side.to_ascii_uppercase().as_str() {
                "LONG" => rec.size.abs(),
                "SHORT" => -rec.size.abs(),
                _ => Decimal::ZERO, // "FLAT"
            };
            let entry = self.positions.entry(rec.market_id).or_default();
            let changed = entry.qty != signed_qty;
            entry.update_signed_qty(signed_qty, rec.average_entry_price, now_ms);
            if changed {
                events.push(ExecEvent::PositionChanged {
                    market_id: rec.market_id,
                    position_qty: signed_qty,
                });
            }
        }
        events
    }

    /// 处理 userFills（按 tradeId 去重；仅非快照流触发 LiveFill 事件）
    pub fn apply_user_fills(
        &mut self,
        is_snapshot: bool,
        fills: Vec<UserFillRecord>,
        recv_ms: u64,
    ) -> Vec<ExecEvent> {
        let mut events = Vec::new();
        for fill in fills {
            if !self.seen_trade_ids.insert(fill.trade_id.clone()) {
                continue;
            }
            if !is_snapshot {
                events.push(ExecEvent::LiveFill { fill, recv_ms });
            }
        }
        events
    }

    /// 处理 account 5s 快照，驱动小时 -$7.5 / 单日 -$15.0 硬止损
    pub fn apply_account_snapshot(&mut self, contents: &Value, now_ms: u64) -> Option<ExecEvent> {
        if contents.get("noActivity").and_then(Value::as_bool) == Some(true) {
            return None;
        }
        let eq = contents
            .get("accountEquity")
            .or_else(|| contents.get("equity"))
            .and_then(Value::as_str)
            .and_then(|s| Decimal::from_str(s).ok())?;
        let free = contents
            .get("freeCollateral")
            .and_then(Value::as_str)
            .and_then(|s| Decimal::from_str(s).ok());
        let net_quote = contents
            .get("netQuoteBalance")
            .and_then(Value::as_str)
            .and_then(|s| Decimal::from_str(s).ok());
        let net_dep = contents
            .get("netDeposits")
            .and_then(Value::as_str)
            .and_then(|s| Decimal::from_str(s).ok())
            .or(self.net_deposits)
            .unwrap_or(Decimal::ZERO);

        self.account_equity = Some(eq);
        self.free_collateral = free;
        self.net_quote_balance = net_quote;
        self.net_deposits = Some(net_dep);

        let (hourly_pnl, daily_pnl, breach) = self.stop_loss.update_equity(eq, net_dep, now_ms);
        if let Some(reason) = breach {
            self.halted_reason = Some(reason.clone());
            return Some(ExecEvent::HardStopLossTriggered {
                reason,
                hourly_pnl_usd: hourly_pnl,
                daily_pnl_usd: daily_pnl,
            });
        }
        None
    }

    /// 枚举当前所有本地追踪到的非空活单，供 22h 轮换或正常退出逐笔撤单
    pub fn collect_active_cancel_commands(&self) -> Vec<ExecCommand> {
        let mut cmds = Vec::new();
        for (&market_id, pair) in &self.orders {
            for side in [Side::Buy, Side::Sell] {
                match pair.slot(side) {
                    OrderSlot::PendingPlace { client_id, .. } => {
                        cmds.push(ExecCommand::CancelByClientId {
                            market_id,
                            side,
                            client_id: client_id.clone(),
                            emergency: true,
                        });
                    }
                    OrderSlot::Open {
                        client_id,
                        order_id,
                        ..
                    } => {
                        if let Some(cid) = client_id {
                            cmds.push(ExecCommand::CancelByClientId {
                                market_id,
                                side,
                                client_id: cid.clone(),
                                emergency: true,
                            });
                        } else {
                            cmds.push(ExecCommand::CancelByOrderId {
                                market_id,
                                side,
                                order_id: order_id.clone(),
                                emergency: true,
                            });
                        }
                    }
                    _ => {}
                }
            }
        }
        cmds
    }
}

fn parse_order_side(s: &str) -> Option<Side> {
    if s.eq_ignore_ascii_case("BUY") {
        Some(Side::Buy)
    } else if s.eq_ignore_ascii_case("SELL") {
        Some(Side::Sell)
    } else {
        None
    }
}

fn is_terminal_order_status(status_upper: &str) -> bool {
    matches!(
        status_upper,
        "FILLED" | "CANCELED" | "MARGIN_CANCELED" | "REJECTED" | "LIQUIDATED" | "ADL"
    )
}

#[derive(Debug)]
struct InflightReq {
    op: ExecOpKind,
    market_id: Option<u32>,
    side: Option<Side>,
    client_id: Option<String>,
    sent_at: Instant,
}

type WsStream =
    tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>;

/// 启动 Arcus 私有交易 WS Actor（单连接、在途限流、scheduleCancel 微秒续期、22h 轮换与安全停机）
#[allow(clippy::too_many_arguments)]
pub fn spawn_arcus_exec_ws_task(
    env: NetworkEnv,
    cfg: AppConfig,
    creds: Credentials,
    state: Arc<RwLock<AccountExecutionState>>,
    mut cmd_rx: mpsc::Receiver<ExecCommand>,
    event_tx: broadcast::Sender<ExecEvent>,
    mut shutdown_rx: watch::Receiver<bool>,
) -> Result<tokio::task::JoinHandle<()>> {
    let signer = ArcusSigner::from_hex(&creds.api_secret, &creds.address, creds.account_index)?;
    if !signer.public_key_hex().eq_ignore_ascii_case(&creds.api_key) {
        return Err(anyhow!(
            "ARCUS_API_KEY mismatch with ARCUS_API_SECRET public key"
        ));
    }

    let handle = tokio::spawn(async move {
        let url = env.ws_url().to_owned();
        let max_inflight = cfg.runtime.ws_max_inflight_posts.min(40);
        let rotate_dur = Duration::from_secs(cfg.runtime.ws_rotate_hours.max(1) * 3600);
        let sc_ttl_secs = cfg.runtime.schedule_cancel_ttl_secs.max(10);
        let sc_refresh_secs = cfg.runtime.schedule_cancel_refresh_secs.clamp(2, sc_ttl_secs / 2);

        let mut next_req_id: u64 = 1;
        let mut backoff_ms: u64 = 500;

        loop {
            if *shutdown_rx.borrow() {
                info!("Arcus exec WS task observed shutdown before connect; exiting");
                break;
            }

            info!(
                url = %url,
                account_index = creds.account_index,
                "connecting Arcus private execution WS"
            );

            match connect_async(&url).await {
                Ok((mut ws, _)) => {
                    backoff_ms = 500;
                    let mut inflight: HashMap<u64, InflightReq> = HashMap::new();

                    // 订阅全套私有状态频道
                    let subs = vec![
                        json!({"type": "subscribe", "channel": "orders", "id": creds.address, "accountIndex": creds.account_index, "nRecentClosed": 50}),
                        json!({"type": "subscribe", "channel": "userFills", "id": creds.address, "accountIndex": creds.account_index, "nFills": 100}),
                        json!({"type": "subscribe", "channel": "positions", "id": creds.address, "accountIndex": creds.account_index}),
                        json!({"type": "subscribe", "channel": "funding", "id": creds.address, "accountIndex": creds.account_index}),
                        json!({"type": "subscribe", "channel": "account", "id": creds.address, "accountIndex": creds.account_index}),
                    ];
                    let mut sub_ok = true;
                    for s in subs {
                        if let Err(e) = ws.send(Message::Text(s.to_string())).await {
                            warn!(err = %e, "Arcus exec WS subscribe failed");
                            sub_ok = false;
                            break;
                        }
                    }
                    if !sub_ok {
                        sleep(Duration::from_millis(backoff_ms)).await;
                        continue;
                    }

                    // 首次连接立刻武装 scheduleCancel（微秒单位）
                    if let Err(e) = send_schedule_cancel(
                        &mut ws,
                        &signer,
                        &creds,
                        &mut next_req_id,
                        &mut inflight,
                        Some(sc_ttl_secs),
                    )
                    .await
                    {
                        warn!(err = %e, "initial scheduleCancel arm failed; reconnecting");
                        sleep(Duration::from_millis(backoff_ms)).await;
                        continue;
                    }

                    {
                        let mut st = state.write().await;
                        st.ws_ready = true;
                        st.orders_synced = false;
                        st.positions_synced = false;
                    }
                    info!(
                        sc_ttl_secs,
                        sc_refresh_secs,
                        max_inflight,
                        "Arcus private execution WS connected; waiting for orders & positions snapshots"
                    );

                    let rotate_sleep = tokio::time::sleep(rotate_dur);
                    tokio::pin!(rotate_sleep);
                    let mut sc_interval = tokio::time::interval(Duration::from_secs(sc_refresh_secs));
                    sc_interval.tick().await;
                    let mut ping_interval = tokio::time::interval(Duration::from_secs(15));
                    ping_interval.tick().await;

                    let mut should_exit_process = false;

                    loop {
                        tokio::select! {
                            biased;

                            // 1. 最高优先级：进程退出信号（SIGINT / SIGTERM）
                            _ = shutdown_rx.changed() => {
                                if *shutdown_rx.borrow() {
                                    info!("Arcus exec WS received shutdown signal; canceling orders & disarming scheduleCancel");
                                    graceful_cleanup(
                                        &mut ws,
                                        &signer,
                                        &creds,
                                        &state,
                                        &mut next_req_id,
                                        &mut inflight,
                                        false,
                                    ).await;
                                    should_exit_process = true;
                                    break;
                                }
                            }

                            // 2. 策略 / 风控执行指令
                            maybe_cmd = cmd_rx.recv() => {
                                let Some(cmd) = maybe_cmd else {
                                    info!("exec command channel closed; cleaning up");
                                    graceful_cleanup(
                                        &mut ws,
                                        &signer,
                                        &creds,
                                        &state,
                                        &mut next_req_id,
                                        &mut inflight,
                                        false,
                                    ).await;
                                    should_exit_process = true;
                                    break;
                                };

                                match cmd {
                                    ExecCommand::EmergencyCancelAllAndHalt { reason } => {
                                        error!(%reason, "EMERGENCY_CANCEL_ALL_AND_HALT triggered");
                                        state.write().await.halted_reason = Some(reason);
                                        graceful_cleanup(
                                            &mut ws,
                                            &signer,
                                            &creds,
                                            &state,
                                            &mut next_req_id,
                                            &mut inflight,
                                            true,
                                        ).await;
                                        should_exit_process = true;
                                        break;
                                    }
                                    other_cmd => {
                                        if let Err(e) = dispatch_command(
                                            &mut ws,
                                            &signer,
                                            &creds,
                                            &state,
                                            &mut next_req_id,
                                            &mut inflight,
                                            max_inflight,
                                            other_cmd,
                                        ).await {
                                            warn!(err = %e, "failed to dispatch exec command; reconnecting");
                                            break;
                                        }
                                    }
                                }
                            }

                            // 3. 定时续期 scheduleCancel（每 5s 续到 now + 15s）
                            _ = sc_interval.tick() => {
                                if inflight.len() < max_inflight + EMERGENCY_INFLIGHT_HEADROOM {
                                    if let Err(e) = send_schedule_cancel(
                                        &mut ws,
                                        &signer,
                                        &creds,
                                        &mut next_req_id,
                                        &mut inflight,
                                        Some(sc_ttl_secs),
                                    ).await {
                                        warn!(err = %e, "scheduleCancel refresh failed; reconnecting");
                                        break;
                                    }
                                }
                            }

                            // 4. 22h 主动轮换（防 24h 强制断开）
                            _ = &mut rotate_sleep => {
                                info!("Arcus exec WS reached 22h proactive rotation; canceling & disarming before reconnect");
                                graceful_cleanup(
                                    &mut ws,
                                    &signer,
                                    &creds,
                                    &state,
                                    &mut next_req_id,
                                    &mut inflight,
                                    false,
                                ).await;
                                break;
                            }

                            // 5. 心跳保活
                            _ = ping_interval.tick() => {
                                if let Err(e) = ws.send(Message::Ping(Vec::new())).await {
                                    warn!(err = %e, "Arcus exec WS ping failed");
                                    break;
                                }
                            }

                            // 6. 入站回包与私有推送处理
                            msg = ws.next() => {
                                match msg {
                                    Some(Ok(Message::Text(txt))) => {
                                        let recv_ms = now_ms();
                                        match serde_json::from_str::<Value>(&txt) {
                                            Ok(val) => {
                                                let trigger_hard_halt = handle_inbound_exec_msg(
                                                    &val,
                                                    recv_ms,
                                                    creds.account_index,
                                                    &state,
                                                    &mut inflight,
                                                    &event_tx,
                                                ).await;
                                                if let Some(reason) = trigger_hard_halt {
                                                    error!(%reason, "account hard stop-loss breached; executing cancelAllOrders + disarm");
                                                    graceful_cleanup(
                                                        &mut ws,
                                                        &signer,
                                                        &creds,
                                                        &state,
                                                        &mut next_req_id,
                                                        &mut inflight,
                                                        true,
                                                    ).await;
                                                    should_exit_process = true;
                                                    break;
                                                }
                                            }
                                            Err(e) => warn!(err = %e, "Arcus exec WS invalid JSON"),
                                        }
                                    }
                                    Some(Ok(Message::Ping(p))) => {
                                        let _ = ws.send(Message::Pong(p)).await;
                                    }
                                    Some(Ok(Message::Close(c))) => {
                                        warn!(close = ?c, "Arcus exec WS closed by peer");
                                        break;
                                    }
                                    Some(Err(e)) => {
                                        warn!(err = %e, "Arcus exec WS read error");
                                        break;
                                    }
                                    None => {
                                        warn!("Arcus exec WS stream ended");
                                        break;
                                    }
                                    _ => {}
                                }
                            }
                        }
                    }

                    state.write().await.reset_ws_session();
                    if should_exit_process {
                        info!("Arcus exec WS task stopped cleanly");
                        break;
                    }
                }
                Err(e) => {
                    warn!(err = %e, backoff_ms, "Arcus exec WS connect failed");
                }
            }

            sleep(Duration::from_millis(backoff_ms)).await;
            backoff_ms = (backoff_ms * 2).min(10_000);
        }
    });

    Ok(handle)
}

#[allow(clippy::too_many_arguments)]
async fn dispatch_command(
    ws: &mut WsStream,
    signer: &ArcusSigner,
    creds: &Credentials,
    state: &Arc<RwLock<AccountExecutionState>>,
    next_req_id: &mut u64,
    inflight: &mut HashMap<u64, InflightReq>,
    max_inflight: usize,
    cmd: ExecCommand,
) -> Result<()> {
    match cmd {
        ExecCommand::Place {
            spec,
            side,
            order,
            client_id,
        } => {
            if inflight.len() >= max_inflight {
                warn!(
                    inflight = inflight.len(),
                    max_inflight,
                    "inflight post cap reached; dropping placeOrder"
                );
                let mut st = state.write().await;
                let pair = st.orders.entry(spec.market_id).or_default();
                if matches!(pair.slot(side), OrderSlot::PendingPlace { client_id: c, .. } if c == &client_id)
                {
                    *pair.slot_mut(side) = OrderSlot::Empty;
                }
                return Ok(());
            }

            let ts_ns = now_ns();
            let good_til_us = (ts_ns / 1_000).saturating_add(GOOD_TIL_AHEAD_US);
            let sign_payload = signer.build_place_payload(
                spec.market_id,
                order.price,
                order.qty,
                spec.tick_size,
                spec.step_size,
                side,
                TimeInForce::Alo,
                order.reduce_only,
                good_til_us,
                Some(&client_id),
                ts_ns,
            )?;
            let (_canon, sig) = signer.sign_scheme1(&sign_payload)?;

            let req_id = *next_req_id;
            *next_req_id += 1;

            let body = PlaceOrderBody {
                address: creds.address.clone(),
                account_index: creds.account_index,
                market_id: spec.market_id,
                order_side: match side {
                    Side::Buy => "BUY",
                    Side::Sell => "SELL",
                },
                order_type: "LIMIT",
                quantity: order.qty.normalize().to_string(),
                price: order.price.normalize().to_string(),
                time_in_force: "ALO",
                good_til_time: good_til_us.to_string(),
                timestamp: ts_ns,
                reduce_only: Some(order.reduce_only),
                client_id: Some(client_id.clone()),
            };
            let env_msg = WsPostEnvelope {
                msg_type: "post",
                id: req_id,
                request: WsSignedRequest {
                    action: "placeOrder",
                    payload: body,
                    api_key: signer.public_key_hex(),
                    timestamp: ts_ns.to_string(),
                    signature: sig,
                },
            };

            inflight.insert(
                req_id,
                InflightReq {
                    op: ExecOpKind::PlaceOrder,
                    market_id: Some(spec.market_id),
                    side: Some(side),
                    client_id: Some(client_id),
                    sent_at: Instant::now(),
                },
            );
            ws.send(Message::Text(serde_json::to_string(&env_msg)?))
                .await?;
        }
        ExecCommand::CancelByClientId {
            market_id,
            side,
            client_id,
            emergency,
        } => {
            let limit = if emergency {
                max_inflight + EMERGENCY_INFLIGHT_HEADROOM
            } else {
                max_inflight + 4
            };
            if inflight.len() >= limit {
                warn!(inflight = inflight.len(), "inflight cap reached on cancelOrder(clientId)");
                return Ok(());
            }

            let ts_ns = now_ns();
            let sign_payload =
                signer.build_cancel_payload(market_id, None, Some(&client_id), ts_ns)?;
            let (_canon, sig) = signer.sign_scheme1(&sign_payload)?;

            let req_id = *next_req_id;
            *next_req_id += 1;

            let body = CancelOrderBody {
                address: creds.address.clone(),
                account_index: creds.account_index,
                market_id,
                kind: "clientId",
                order_id: None,
                client_id: Some(client_id.clone()),
                timestamp: ts_ns,
            };
            let env_msg = WsPostEnvelope {
                msg_type: "post",
                id: req_id,
                request: WsSignedRequest {
                    action: "cancelOrder",
                    payload: body,
                    api_key: signer.public_key_hex(),
                    timestamp: ts_ns.to_string(),
                    signature: sig,
                },
            };

            inflight.insert(
                req_id,
                InflightReq {
                    op: ExecOpKind::CancelOrder,
                    market_id: Some(market_id),
                    side: Some(side),
                    client_id: Some(client_id),
                    sent_at: Instant::now(),
                },
            );
            ws.send(Message::Text(serde_json::to_string(&env_msg)?))
                .await?;
        }
        ExecCommand::CancelByOrderId {
            market_id,
            side,
            order_id,
            emergency,
        } => {
            let limit = if emergency {
                max_inflight + EMERGENCY_INFLIGHT_HEADROOM
            } else {
                max_inflight + 4
            };
            if inflight.len() >= limit {
                warn!(inflight = inflight.len(), "inflight cap reached on cancelOrder(orderId)");
                return Ok(());
            }

            let ts_ns = now_ns();
            let sign_payload =
                signer.build_cancel_payload(market_id, Some(&order_id), None, ts_ns)?;
            let (_canon, sig) = signer.sign_scheme1(&sign_payload)?;

            let req_id = *next_req_id;
            *next_req_id += 1;

            let body = CancelOrderBody {
                address: creds.address.clone(),
                account_index: creds.account_index,
                market_id,
                kind: "orderId",
                order_id: Some(order_id),
                client_id: None,
                timestamp: ts_ns,
            };
            let env_msg = WsPostEnvelope {
                msg_type: "post",
                id: req_id,
                request: WsSignedRequest {
                    action: "cancelOrder",
                    payload: body,
                    api_key: signer.public_key_hex(),
                    timestamp: ts_ns.to_string(),
                    signature: sig,
                },
            };

            inflight.insert(
                req_id,
                InflightReq {
                    op: ExecOpKind::CancelOrder,
                    market_id: Some(market_id),
                    side: Some(side),
                    client_id: None,
                    sent_at: Instant::now(),
                },
            );
            ws.send(Message::Text(serde_json::to_string(&env_msg)?))
                .await?;
        }
        ExecCommand::EmergencyCancelAllAndHalt { .. } => {}
    }
    Ok(())
}

/// 发送 scheduleCancel（Some(ttl_secs) 为武装/续期，单位微秒；None 为 time: null 解除）
async fn send_schedule_cancel(
    ws: &mut WsStream,
    signer: &ArcusSigner,
    creds: &Credentials,
    next_req_id: &mut u64,
    inflight: &mut HashMap<u64, InflightReq>,
    ttl_secs: Option<u64>,
) -> Result<u64> {
    let ts_ns = now_ns();
    let time_us = ttl_secs.map(|s| (ts_ns / 1_000).saturating_add(s * 1_000_000));
    let body = ScheduleCancelBody {
        address: creds.address.clone(),
        account_index: creds.account_index,
        time: time_us,
    };
    let val = serde_json::to_value(&body)?;
    let (_pre, sig) = signer.sign_scheme2(ts_ns, "scheduleCancel", Some(&val))?;

    let req_id = *next_req_id;
    *next_req_id += 1;

    let env_msg = WsPostEnvelope {
        msg_type: "post",
        id: req_id,
        request: WsSignedRequest {
            action: "scheduleCancel",
            payload: body,
            api_key: signer.public_key_hex(),
            timestamp: ts_ns.to_string(),
            signature: sig,
        },
    };
    inflight.insert(
        req_id,
        InflightReq {
            op: if ttl_secs.is_some() {
                ExecOpKind::ScheduleCancelArm
            } else {
                ExecOpKind::ScheduleCancelDisarm
            },
            market_id: None,
            side: None,
            client_id: None,
            sent_at: Instant::now(),
        },
    );
    ws.send(Message::Text(serde_json::to_string(&env_msg)?))
        .await?;
    Ok(req_id)
}

/// 仅限硬熔断 / 紧急停机调用的 cancelAllOrders（Scheme 2，扣 1,000 撤单额度）
async fn send_cancel_all_orders(
    ws: &mut WsStream,
    signer: &ArcusSigner,
    creds: &Credentials,
    next_req_id: &mut u64,
    inflight: &mut HashMap<u64, InflightReq>,
) -> Result<u64> {
    let ts_ns = now_ns();
    let body = CancelAllOrdersBody {
        address: creds.address.clone(),
        account_index: creds.account_index,
    };
    let val = serde_json::to_value(&body)?;
    let (_pre, sig) = signer.sign_scheme2(ts_ns, "cancelAllOrders", Some(&val))?;

    let req_id = *next_req_id;
    *next_req_id += 1;

    let env_msg = WsPostEnvelope {
        msg_type: "post",
        id: req_id,
        request: WsSignedRequest {
            action: "cancelAllOrders",
            payload: body,
            api_key: signer.public_key_hex(),
            timestamp: ts_ns.to_string(),
            signature: sig,
        },
    };
    inflight.insert(
        req_id,
        InflightReq {
            op: ExecOpKind::CancelAllOrders,
            market_id: None,
            side: None,
            client_id: None,
            sent_at: Instant::now(),
        },
    );
    ws.send(Message::Text(serde_json::to_string(&env_msg)?))
        .await?;
    Ok(req_id)
}

/// 退出、22h 轮换或硬止损前的收尾：撤光挂单 + 强制发送 scheduleCancel(time: null) 并等待确认
async fn graceful_cleanup(
    ws: &mut WsStream,
    signer: &ArcusSigner,
    creds: &Credentials,
    state: &Arc<RwLock<AccountExecutionState>>,
    next_req_id: &mut u64,
    inflight: &mut HashMap<u64, InflightReq>,
    use_cancel_all: bool,
) {
    state.write().await.reset_ws_session();

    if use_cancel_all {
        if let Err(e) = send_cancel_all_orders(ws, signer, creds, next_req_id, inflight).await {
            error!(err = %e, "emergency cancelAllOrders send failed");
        }
    } else {
        let active_cancels = state.read().await.collect_active_cancel_commands();
        for cmd in active_cancels {
            if let Err(e) =
                dispatch_command(ws, signer, creds, state, next_req_id, inflight, 40, cmd).await
            {
                warn!(err = %e, "cleanup single cancelOrder failed");
            }
        }
    }

    // 无条件解除死人开关（time: null），确保每日自动触发计数保持 0
    let disarm_id =
        match send_schedule_cancel(ws, signer, creds, next_req_id, inflight, None).await {
            Ok(id) => Some(id),
            Err(e) => {
                error!(err = %e, "scheduleCancel disarm send failed during cleanup");
                None
            }
        };

    // 最多等待 2s 确认 disarm 200 回包后再断开连接
    if let Some(target_id) = disarm_id {
        let deadline = Instant::now() + Duration::from_secs(2);
        while Instant::now() < deadline {
            let rem = deadline.saturating_duration_since(Instant::now());
            match tokio::time::timeout(rem, ws.next()).await {
                Ok(Some(Ok(Message::Text(txt)))) => {
                    if let Ok(v) = serde_json::from_str::<Value>(&txt) {
                        if v.get("channel").is_none()
                            && v.get("id").and_then(Value::as_u64) == Some(target_id)
                        {
                            info!(ack = %v, "scheduleCancel disarm confirmed before close");
                            break;
                        }
                    }
                }
                _ => break,
            }
        }
    }
    let _ = ws.close(None).await;
}

/// 15s REST /v1/account 权益兜底轮询，防止私有 WS account 静默导致硬止损失效
pub fn spawn_arcus_account_rest_poller_task(
    env: NetworkEnv,
    creds: Credentials,
    state: Arc<RwLock<AccountExecutionState>>,
    cmd_tx: mpsc::Sender<ExecCommand>,
    event_tx: broadcast::Sender<ExecEvent>,
    mut shutdown_rx: watch::Receiver<bool>,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let client = reqwest::Client::builder()
            .timeout(Duration::from_secs(10))
            .build()
            .expect("reqwest client build");
        let url = format!(
            "{}/v1/account?address={}&accountIndex={}",
            env.rest_base(),
            creds.address,
            creds.account_index
        );
        let mut tick = tokio::time::interval(Duration::from_secs(15));

        loop {
            tokio::select! {
                _ = shutdown_rx.changed() => {
                    if *shutdown_rx.borrow() {
                        break;
                    }
                }
                _ = tick.tick() => {
                    match client.get(&url).send().await {
                        Ok(resp) if resp.status().is_success() => {
                            if let Ok(v) = resp.json::<Value>().await {
                                if let Some(acct_obj) = extract_account_payload(&v, creds.account_index) {
                                    let (ev, latest_eq) = {
                                        let mut st = state.write().await;
                                        let ev = st.apply_account_snapshot(acct_obj, now_ms());
                                        (ev, st.account_equity)
                                    };
                                    if latest_eq.is_some_and(|e| e <= Decimal::ZERO) {
                                        warn!(
                                            account_index = creds.account_index,
                                            equity = %latest_eq.unwrap(),
                                            "REST /v1/account equity is zero; check ARCUS_ACCOUNT_INDEX or subaccount funding"
                                        );
                                    }
                                    if let Some(ev) = ev {
                                        if let ExecEvent::HardStopLossTriggered { ref reason, .. } = ev {
                                            let _ = cmd_tx
                                                .send(ExecCommand::EmergencyCancelAllAndHalt {
                                                    reason: reason.clone(),
                                                })
                                                .await;
                                        }
                                        let _ = event_tx.send(ev);
                                        break;
                                    }
                                }
                            }
                        }
                        Ok(resp) => warn!(status = %resp.status(), "REST /v1/account fallback non-200"),
                        Err(e) => warn!(err = %e, "REST /v1/account fallback error"),
                    }
                }
            }
        }
    })
}

/// 提取匹配 accountIndex 的账户权益对象（兼容直接对象、嵌套 account、以及 accounts 数组）
fn extract_account_payload(val: &Value, expected_account_index: u32) -> Option<&Value> {
    if let Some(arr) = val.get("accounts").and_then(Value::as_array) {
        return arr.iter().find(|item| {
            item.get("accountIndex")
                .and_then(Value::as_u64)
                .map(|idx| idx == expected_account_index as u64)
                .unwrap_or(false)
        });
    }
    if let Some(inner) = val.get("account") {
        if let Some(idx) = inner.get("accountIndex").and_then(Value::as_u64) {
            if idx != expected_account_index as u64 {
                return None;
            }
        }
        return Some(inner);
    }
    if let Some(idx) = val.get("accountIndex").and_then(Value::as_u64) {
        if idx != expected_account_index as u64 {
            return None;
        }
    }
    Some(val)
}

/// 处理所有入站私有消息（RPC ack、orders、userFills、positions、funding、account）
/// 返回 Some(reason) 表示账户硬止损被触发，外层应立即全撤停机
async fn handle_inbound_exec_msg(
    val: &Value,
    recv_ms: u64,
    expected_account_index: u32,
    state: &Arc<RwLock<AccountExecutionState>>,
    inflight: &mut HashMap<u64, InflightReq>,
    event_tx: &broadcast::Sender<ExecEvent>,
) -> Option<String> {
    // 1. RPC 响应回包（无 channel 字段，携带整数 id）
    if val.get("channel").is_none() {
        if let Some(req_id) = val.get("id").and_then(Value::as_u64) {
            if let Some(req) = inflight.remove(&req_id) {
                let rtt_ms = req.sent_at.elapsed().as_secs_f64() * 1000.0;
                let status = val.get("status").and_then(Value::as_u64).unwrap_or(0);
                let _ = event_tx.send(ExecEvent::RttSample {
                    op: req.op,
                    market_id: req.market_id,
                    status,
                    rtt_ms,
                    ts_ms: recv_ms,
                });

                if status == 429 {
                    let retry_ms = val
                        .pointer("/error/retryAfterMs")
                        .or_else(|| val.get("retryAfterMs"))
                        .and_then(Value::as_u64)
                        .unwrap_or(1_000);
                    let reason = val
                        .pointer("/error/reason")
                        .or_else(|| val.get("reason"))
                        .and_then(Value::as_str)
                        .unwrap_or("unknown");
                    warn!(
                        op = req.op.as_str(),
                        reason,
                        retry_ms,
                        raw = %val,
                        "Arcus 429 rate-limited; backing off placeOrder"
                    );
                    state.write().await.place_backoff_until_ms = recv_ms.saturating_add(retry_ms);
                }

                // 下单/撤单同步拒单（非 200/202）立即回滚本地 Pending 槽位
                if status != 200 && status != 202 {
                    warn!(
                        op = req.op.as_str(),
                        status,
                        rtt_ms = format!("{rtt_ms:.2}"),
                        raw = %val,
                        "WS post returned non-2xx"
                    );
                    if let (Some(mkt_id), Some(side)) = (req.market_id, req.side) {
                        let mut st = state.write().await;
                        let pair = st.orders.entry(mkt_id).or_default();
                        match req.op {
                            ExecOpKind::PlaceOrder => {
                                if matches!(pair.slot(side), OrderSlot::PendingPlace { .. }) {
                                    *pair.slot_mut(side) = OrderSlot::Empty;
                                }
                            }
                            ExecOpKind::CancelOrder => {
                                if matches!(pair.slot(side), OrderSlot::PendingCancel { .. }) {
                                    *pair.slot_mut(side) = OrderSlot::Empty;
                                }
                            }
                            _ => {}
                        }
                    }
                } else {
                    // 200/202 回执不可提前升格为 Open（202 仅代表网关接收，撮合仍可能异步拒单 POST_ONLY_WOULD_CROSS）
                    debug!(
                        op = req.op.as_str(),
                        status,
                        rtt_ms = format!("{rtt_ms:.2}"),
                        "WS post ack ok"
                    );
                }
            }
        } else if val.get("type").and_then(Value::as_str) == Some("error") {
            warn!(raw = %val, "Arcus exec WS protocol error frame");
        }
        return None;
    }

    // 2. 私有订阅频道推送
    let msg_type = val.get("type").and_then(Value::as_str).unwrap_or("");
    let channel = val.get("channel").and_then(Value::as_str).unwrap_or("");
    let Some(contents) = val.get("contents") else {
        return None;
    };

    // 子账户 accountIndex 严格过滤，防止串号推送污染当前实例状态机
    if let Some(msg_acc_idx) = val
        .get("accountIndex")
        .or_else(|| contents.get("accountIndex"))
        .and_then(Value::as_u64)
    {
        if msg_acc_idx != expected_account_index as u64 {
            debug!(
                channel,
                msg_acc_idx,
                expected_account_index,
                "ignoring private WS frame for different accountIndex"
            );
            return None;
        }
    }

    match channel {
        "orders" => {
            if msg_type == "subscribed"
                || contents.get("isSnapshot").and_then(Value::as_bool) == Some(true)
            {
                let mut st = state.write().await;
                let was_ready = st.is_ready_for_quoting();
                if let Ok(snap) = serde_json::from_value::<OrdersSnapshotContents>(contents.clone())
                {
                    let n_open = snap.open_orders.len();
                    let n_closed = snap.recent_closed_orders.len();
                    st.apply_orders_snapshot(snap, recv_ms);
                    info!(open = n_open, recent_closed_ignored = n_closed, "orders snapshot loaded");
                } else {
                    st.orders_synced = true;
                    info!("orders subscribed snapshot loaded (empty)");
                }
                if !was_ready && st.is_ready_for_quoting() {
                    info!("Arcus private WS initial snapshots synced (orders + positions); quoting enabled");
                }
            } else if msg_type == "channel_data" {
                if let Ok(rec) = serde_json::from_value::<OrderRecord>(contents.clone()) {
                    if let Some(ev) = state.write().await.apply_order_update(rec, recv_ms) {
                        let _ = event_tx.send(ev);
                    }
                }
            }
        }
        "positions" => {
            let is_snap = msg_type == "subscribed"
                || contents.get("isSnapshot").and_then(Value::as_bool) == Some(true);
            let mut st = state.write().await;
            let was_ready = st.is_ready_for_quoting();
            let mut events = Vec::new();
            if let Some(pos_val) = contents.get("positions") {
                if let Ok(payload) = serde_json::from_value::<PositionsPayload>(pos_val.clone()) {
                    events = st.apply_positions_payload(is_snap, payload, recv_ms);
                } else if is_snap {
                    st.positions_synced = true;
                }
            } else if is_snap {
                st.positions_synced = true;
            }
            if !was_ready && st.is_ready_for_quoting() {
                info!("Arcus private WS initial snapshots synced (orders + positions); quoting enabled");
            }
            drop(st);
            for ev in events {
                let _ = event_tx.send(ev);
            }
        }
        "userFills" => {
            let is_snap = msg_type == "subscribed"
                || contents.get("isSnapshot").and_then(Value::as_bool) == Some(true);
            if let Some(fills_val) = contents.get("fills") {
                if let Ok(fills) = serde_json::from_value::<Vec<UserFillRecord>>(fills_val.clone())
                {
                    let events = state
                        .write()
                        .await
                        .apply_user_fills(is_snap, fills, recv_ms);
                    for ev in events {
                        let _ = event_tx.send(ev);
                    }
                }
            }
        }
        "funding" => {
            if msg_type == "channel_data" {
                if let (Some(mkt_id), Some(rate), Some(size), Some(payment), Some(time_us)) = (
                    contents.get("marketId").and_then(Value::as_u64).map(|x| x as u32),
                    contents
                        .get("fundingRate")
                        .and_then(Value::as_str)
                        .and_then(|s| Decimal::from_str(s).ok()),
                    contents
                        .get("size")
                        .and_then(Value::as_str)
                        .and_then(|s| Decimal::from_str(s).ok()),
                    contents
                        .get("payment")
                        .and_then(Value::as_str)
                        .and_then(|s| Decimal::from_str(s).ok()),
                    contents.get("time").and_then(Value::as_u64),
                ) {
                    let symbol = contents
                        .get("marketDisplayName")
                        .and_then(Value::as_str)
                        .map(str::to_owned);
                    let _ = event_tx.send(ExecEvent::FundingPayment {
                        market_id: mkt_id,
                        symbol,
                        funding_rate: rate,
                        size,
                        payment,
                        time_us,
                    });
                }
            }
        }
        "account" => {
            if let Some(acct_obj) = extract_account_payload(contents, expected_account_index) {
                if let Some(ev) = state.write().await.apply_account_snapshot(acct_obj, recv_ms) {
                    let reason = match &ev {
                        ExecEvent::HardStopLossTriggered { reason, .. } => Some(reason.clone()),
                        _ => None,
                    };
                    let _ = event_tx.send(ev);
                    return reason;
                }
            }
        }
        _ => {}
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    fn dec(s: &str) -> Decimal {
        Decimal::from_str(s).unwrap()
    }

    fn crcl_spec() -> MarketSpec {
        MarketSpec {
            market_id: 19,
            symbol: "CRCL-USD".to_owned(),
            tick_size: dec("0.01"),
            step_size: dec("0.0000001"),
            min_order_size: dec("0.01"),
            min_order_notional: dec("5"),
        }
    }

    #[test]
    fn orders_snapshot_ignores_recent_closed_orders() {
        let mut st = AccountExecutionState::new(dec("7.5"), dec("15.0"));
        let snap = OrdersSnapshotContents {
            is_snapshot: true,
            open_orders: vec![OrderRecord {
                order_id: "ord-live".into(),
                client_id: Some("cid-live".into()),
                market_id: 19,
                market_display_name: Some("CRCL-USD".into()),
                side: "BUY".into(),
                status: "OPEN".into(),
                price: dec("43.80"),
                original_size: dec("0.35"),
                remaining_size: dec("0.35"),
                time_in_force: Some("ALO".into()),
                rejection_reason: None,
                created_at: None,
                updated_at: None,
                sequence_number: None,
            }],
            recent_closed_orders: vec![OrderRecord {
                order_id: "ord-old".into(),
                client_id: Some("cid-old".into()),
                market_id: 19,
                market_display_name: Some("CRCL-USD".into()),
                side: "SELL".into(),
                status: "FILLED".into(),
                price: dec("43.81"),
                original_size: dec("0.35"),
                remaining_size: dec("0"),
                time_in_force: Some("ALO".into()),
                rejection_reason: None,
                created_at: None,
                updated_at: None,
                sequence_number: None,
            }],
        };

        st.apply_orders_snapshot(snap, 1_000);
        let pair = st.orders.get(&19).unwrap();
        assert!(matches!(pair.bid, OrderSlot::Open { ref order_id, .. } if order_id == "ord-live"));
        assert!(pair.ask.is_empty());
    }

    #[test]
    fn positions_handles_snapshot_map_stream_vec_and_aging() {
        let mut st = AccountExecutionState::new(dec("7.5"), dec("15.0"));
        let snap_val = json!({
            "19": {
                "marketId": 19,
                "marketDisplayName": "CRCL-USD",
                "side": "LONG",
                "size": "0.5",
                "averageEntryPrice": "43.80"
            }
        });
        let snap: PositionsPayload = serde_json::from_value(snap_val).unwrap();
        st.apply_positions_payload(true, snap, 10_000);
        assert_eq!(st.position_qty(19), dec("0.5"));
        assert_eq!(st.holding_secs(19, 100_000), 90);

        // 流式数组更新为 FLAT
        let stream_val = json!([{
            "marketId": 19,
            "marketDisplayName": "CRCL-USD",
            "side": "FLAT",
            "size": "0",
            "averageEntryPrice": "0"
        }]);
        let stream: PositionsPayload = serde_json::from_value(stream_val).unwrap();
        st.apply_positions_payload(false, stream, 120_000);
        assert_eq!(st.position_qty(19), Decimal::ZERO);
        assert_eq!(st.holding_secs(19, 150_000), 0);
    }

    #[test]
    fn reconcile_enforces_deadband_but_bypasses_for_emergency_cancel() {
        let mut st = AccountExecutionState::new(dec("7.5"), dec("15.0"));
        st.ws_ready = true;
        st.orders_synced = true;
        st.positions_synced = true;
        let spec = crcl_spec();

        let order1 = DesiredOrder {
            price: dec("43.80"),
            qty: dec("0.35"),
            reduce_only: false,
        };
        // t=1000 首次挂单成功
        let cmd1 = st.reconcile_side(&spec, Side::Buy, Some(order1), false, 250, 1_000);
        let cid = match cmd1 {
            Some(ExecCommand::Place { client_id, .. }) => client_id,
            other => panic!("expected Place, got {other:?}"),
        };

        // 模拟 202 / OPEN 确认
        st.apply_order_update(
            OrderRecord {
                order_id: "ord-1".into(),
                client_id: Some(cid.clone()),
                market_id: 19,
                market_display_name: Some("CRCL-USD".into()),
                side: "BUY".into(),
                status: "OPEN".into(),
                price: dec("43.80"),
                original_size: dec("0.35"),
                remaining_size: dec("0.35"),
                time_in_force: Some("ALO".into()),
                rejection_reason: None,
                created_at: None,
                updated_at: None,
                sequence_number: None,
            },
            1_010,
        );

        // t=1100（距上次仅 100ms < 250ms 死区）：常规改价应被抑制
        let order2 = DesiredOrder {
            price: dec("43.79"),
            qty: dec("0.35"),
            reduce_only: false,
        };
        assert!(st
            .reconcile_side(&spec, Side::Buy, Some(order2), false, 250, 1_100)
            .is_none());

        // t=1120：BULK 跳价紧急撤单（emergency_cancel=true）必须跳过 250ms 死区立即撤单
        let cancel_cmd = st.reconcile_side(&spec, Side::Buy, None, true, 250, 1_120);
        assert!(matches!(
            cancel_cmd,
            Some(ExecCommand::CancelByClientId {
                emergency: true,
                ref client_id,
                ..
            }) if client_id == &cid
        ));
    }

    #[test]
    fn stop_loss_triggers_hourly_and_daily_ignoring_deposits() {
        let mut tracker = StopLossTracker::new(dec("7.5"), dec("15.0"));
        let t0 = 1_796_440_000_000u64;

        // 初始 300u 本金
        let (_, _, b0) = tracker.update_equity(dec("300.0"), dec("300.0"), t0);
        assert!(b0.is_none());

        // 提现 50u（equity 和 netDeposits 同步减 50）不应误触发止损
        let (hp, dp, b1) = tracker.update_equity(dec("250.0"), dec("250.0"), t0 + 60_000);
        assert_eq!(hp, dec("0"));
        assert_eq!(dp, dec("0"));
        assert!(b1.is_none());

        // 10 分钟内真实回撤 -$7.6 -> 触发小时硬止损
        let (hp2, _, b2) = tracker.update_equity(dec("242.4"), dec("250.0"), t0 + 600_000);
        assert_eq!(hp2, dec("-7.6"));
        assert!(b2.unwrap().contains("HOURLY_STOP_LOSS_BREACHED"));

        // 独立测试单日 -$15 止损（每小时慢跌 $5，连续 3 小时）
        let mut tracker2 = StopLossTracker::new(dec("7.5"), dec("15.0"));
        let day_start = (t0 / 86_400_000) * 86_400_000 + 1_000;
        assert!(tracker2.update_equity(dec("300"), dec("300"), day_start).2.is_none());
        assert!(tracker2
            .update_equity(dec("295"), dec("300"), day_start + 3_700_000)
            .2
            .is_none());
        assert!(tracker2
            .update_equity(dec("290"), dec("300"), day_start + 7_400_000)
            .2
            .is_none());
        let (_, dp3, b3) = tracker2.update_equity(dec("284.5"), dec("300"), day_start + 11_100_000);
        assert_eq!(dp3, dec("-15.5"));
        assert!(b3.unwrap().contains("DAILY_STOP_LOSS_BREACHED"));
    }

    #[test]
    fn fills_deduplicate_by_trade_id_across_reconnect() {
        let mut st = AccountExecutionState::new(dec("7.5"), dec("15.0"));
        let mk_fill = |id: &str| UserFillRecord {
            trade_id: id.into(),
            order_id: "ord-1".into(),
            market_id: 19,
            market_display_name: Some("CRCL-USD".into()),
            client_id: Some("cid-1".into()),
            side: "BUY".into(),
            original_size: dec("0.35"),
            size: dec("0.35"),
            price: dec("43.80"),
            fee: dec("0"),
            closed_pnl: Some(dec("0")),
            role: "MAKER".into(),
            remaining_size: dec("0"),
            position_effect: Some("OPEN_LONG".into()),
            created_at: 1_796_440_000_000_000,
            sequence_number: Some(1),
            liquidation: None,
        };

        // 快照导入不触发 LiveFill，但写入去重集合
        assert!(st.apply_user_fills(true, vec![mk_fill("t-1")], 1_000).is_empty());
        // 重放 t-1 被去重，新成交 t-2 正常吐出 1 条 LiveFill
        let evs = st.apply_user_fills(false, vec![mk_fill("t-1"), mk_fill("t-2")], 2_000);
        assert_eq!(evs.len(), 1);
    }

    #[test]
    fn market_id_zero_terminal_reject_sweeps_all_markets_and_clears_slot() {
        let mut st = AccountExecutionState::new(dec("2.5"), dec("5.0"));
        st.ws_ready = true;
        st.orders_synced = true;
        st.positions_synced = true;
        let spec = crcl_spec();
        let cmd = st.reconcile_side(
            &spec,
            Side::Buy,
            Some(DesiredOrder {
                price: dec("43.80"),
                qty: dec("0.20"),
                reduce_only: false,
            }),
            false,
            1_500,
            10_000,
        );
        let cid = match cmd {
            Some(ExecCommand::Place { client_id, .. }) => client_id,
            other => panic!("expected Place, got {other:?}"),
        };
        assert!(matches!(
            st.orders.get(&19).unwrap().bid,
            OrderSlot::PendingPlace { .. }
        ));

        // 模拟主网返回 marketId == 0 的异步拒单帧
        let ev = st.apply_order_update(
            OrderRecord {
                order_id: "ord-rej".into(),
                client_id: Some(cid.clone()),
                market_id: 0,
                market_display_name: None,
                side: "BUY".into(),
                status: "REJECTED".into(),
                price: dec("43.80"),
                original_size: dec("0.20"),
                remaining_size: dec("0"),
                time_in_force: Some("ALO".into()),
                rejection_reason: Some("POST_ONLY_WOULD_CROSS".into()),
                created_at: None,
                updated_at: None,
                sequence_number: None,
            },
            10_015,
        );
        // 必须立刻清掉 market 19 的 PendingPlace 槽位并返回真实 market_id=19
        assert!(st.orders.get(&19).unwrap().bid.is_empty());
        match ev {
            Some(ExecEvent::OrderTerminal {
                market_id,
                side,
                status,
                rejection_reason,
                ..
            }) => {
                assert_eq!(market_id, 19);
                assert_eq!(side, Side::Buy);
                assert_eq!(status, "REJECTED");
                assert_eq!(rejection_reason.as_deref(), Some("POST_ONLY_WOULD_CROSS"));
            }
            other => panic!("expected OrderTerminal(market_id=19), got {other:?}"),
        }
    }

    #[tokio::test]
    async fn place_202_does_not_upgrade_pending_place_and_wrong_account_index_ignored() {
        let state = Arc::new(RwLock::new(AccountExecutionState::new(
            dec("2.5"),
            dec("5.0"),
        )));
        {
            let mut st = state.write().await;
            st.ws_ready = true;
            st.orders_synced = true;
            st.positions_synced = true;
            let spec = crcl_spec();
            st.reconcile_side(
                &spec,
                Side::Buy,
                Some(DesiredOrder {
                    price: dec("43.80"),
                    qty: dec("0.20"),
                    reduce_only: false,
                }),
                false,
                1_500,
                10_000,
            );
        }

        let (event_tx, _rx) = broadcast::channel::<ExecEvent>(16);
        let mut inflight = HashMap::new();
        inflight.insert(
            7u64,
            InflightReq {
                op: ExecOpKind::PlaceOrder,
                market_id: Some(19),
                side: Some(Side::Buy),
                client_id: Some("cid-test".into()),
                sent_at: Instant::now(),
            },
        );

        // 1. 202 回包带 orderId，不得提前升格为 Open
        let ack_202 = json!({
            "id": 7,
            "status": 202,
            "result": { "orderId": "ord-202" }
        });
        let halt = handle_inbound_exec_msg(&ack_202, 1_010, 0, &state, &mut inflight, &event_tx).await;
        assert!(halt.is_none());
        assert!(matches!(
            state.read().await.orders.get(&19).unwrap().bid,
            OrderSlot::PendingPlace { .. }
        ));

        // 2. 错误子账户 accountIndex=1 的 account 推送必须被忽略，不得污染主账户权益
        let wrong_sub = json!({
            "type": "channel_data",
            "channel": "account",
            "accountIndex": 1,
            "contents": {
                "accountEquity": "999.0",
                "netDeposits": "999.0"
            }
        });
        handle_inbound_exec_msg(&wrong_sub, 1_020, 0, &state, &mut inflight, &event_tx).await;
        assert!(state.read().await.account_equity.is_none());

        // 3. 正确子账户 accountIndex=0 正常更新权益
        let right_sub = json!({
            "type": "channel_data",
            "channel": "account",
            "accountIndex": 0,
            "contents": {
                "accountEquity": "100.0",
                "netDeposits": "100.0"
            }
        });
        handle_inbound_exec_msg(&right_sub, 1_030, 0, &state, &mut inflight, &event_tx).await;
        assert_eq!(state.read().await.account_equity, Some(dec("100.0")));
    }

    #[tokio::test]
    async fn quoting_blocked_until_both_orders_and_positions_snapshots_sync() {
        let state = Arc::new(RwLock::new(AccountExecutionState::new(
            dec("2.5"),
            dec("5.0"),
        )));
        state.write().await.ws_ready = true;
        assert!(!state.read().await.is_ready_for_quoting());

        let (event_tx, _rx) = broadcast::channel::<ExecEvent>(8);
        let mut inflight = HashMap::new();

        // 仅收到 orders 快照时仍未就绪
        let orders_sub = json!({
            "type": "subscribed",
            "channel": "orders",
            "contents": { "isSnapshot": true, "openOrders": [], "recentClosedOrders": [] }
        });
        handle_inbound_exec_msg(&orders_sub, 1_000, 1, &state, &mut inflight, &event_tx).await;
        assert!(!state.read().await.is_ready_for_quoting());

        // 收到 positions 快照后才正式放行报价
        let pos_sub = json!({
            "type": "subscribed",
            "channel": "positions",
            "contents": { "isSnapshot": true, "positions": {} }
        });
        handle_inbound_exec_msg(&pos_sub, 1_010, 1, &state, &mut inflight, &event_tx).await;
        assert!(state.read().await.is_ready_for_quoting());

        // 断线重置后重新阻塞
        state.write().await.reset_ws_session();
        assert!(!state.read().await.is_ready_for_quoting());
    }

    #[test]
    fn rest_account_snapshot_parses_equity_field_and_drives_stop_loss() {
        let mut st = AccountExecutionState::new(dec("2.5"), dec("5.0"));
        let rest_acct = json!({
            "accountIndex": 0,
            "netQuoteBalance": "300.005038311",
            "equity": "300.005038311",
            "freeCollateral": "300.005038311",
            "netDeposits": "-50.27"
        });
        assert!(st.apply_account_snapshot(&rest_acct, 1_000).is_none());
        assert_eq!(st.account_equity, Some(dec("300.005038311")));
        assert_eq!(st.free_collateral, Some(dec("300.005038311")));

        // 权益回撤超过 -$2.5 必须触发小时硬止损
        let rest_acct_loss = json!({
            "accountIndex": 0,
            "equity": "297.40",
            "freeCollateral": "297.40",
            "netDeposits": "-50.27"
        });
        let ev = st.apply_account_snapshot(&rest_acct_loss, 60_000);
        assert!(matches!(ev, Some(ExecEvent::HardStopLossTriggered { .. })));
    }
}
