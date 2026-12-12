use crate::auth::generate_nonce;
use crate::config::{AppConfig, Credentials, LiveMarketConfig, NetworkEnv};
use crate::execution::qfex_trade_ws::{
    spawn_qfex_trade_ws_task, ExecEvent, LocalOrderState, QfexExecHandle,
};
use crate::marketdata::lighter_ws::{
    spawn_lighter_ws_task, LighterMarketStore, LIGHTER_MAINNET_REST_DETAILS_URL,
    LIGHTER_MAINNET_WS_URL,
};
use crate::marketdata::qfex_mds_ws::{spawn_qfex_mds_ws_task, QfexMarketStore};
use crate::marketdata::{now_ms, MarketWake};
use crate::protocol::{parse_refdata_response, RefDataInstrument};
use crate::strategy::quote_engine::{
    evaluate_quote, is_us_rth_epoch_secs, update_basis_ema, DesiredOrder, MarketRuntimeState,
    QuoteAction,
};
use crate::telemetry::ledger::{
    append_ledger_jsonl, DualLedger, StrategyTelemetryCounters,
};
use anyhow::{anyhow, bail, Context, Result};
use rust_decimal::Decimal;
use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::sync::{broadcast, RwLock};
use tracing::{error, info, warn};

struct PerMarketTracker {
    spec: RefDataInstrument,
    cfg: LiveMarketConfig,
    basis_ema_bps: Option<Decimal>,
    last_basis_ts_ms: u64,
    bid_cooldown_until_ms: u64,
    ask_cooldown_until_ms: u64,
    last_bid_quote_ms: u64,
    last_ask_quote_ms: u64,
    last_halt_reason: Option<&'static str>,
}

struct StopLossGuard {
    start_equity: Option<Decimal>,
    hour_start_equity: Option<Decimal>,
    hour_start_ms: u64,
    tripped_reason: Option<String>,
}

impl StopLossGuard {
    fn new(now: u64) -> Self {
        Self {
            start_equity: None,
            hour_start_equity: None,
            hour_start_ms: now,
            tripped_reason: None,
        }
    }

    fn update_and_check(
        &mut self,
        equity: Decimal,
        now: u64,
        hourly_limit: Decimal,
        daily_limit: Decimal,
    ) -> Option<String> {
        if let Some(ref r) = self.tripped_reason {
            return Some(r.clone());
        }
        if equity <= Decimal::ZERO {
            return None;
        }
        if self.start_equity.is_none() {
            self.start_equity = Some(equity);
            self.hour_start_equity = Some(equity);
            self.hour_start_ms = now;
            info!(start_equity_usd = %equity.round_dp(4), "initialized hard stop-loss baseline");
            return None;
        }
        if now.saturating_sub(self.hour_start_ms) >= 3_600_000 {
            self.hour_start_equity = Some(equity);
            self.hour_start_ms = now;
        }
        let hour_dd = self.hour_start_equity.unwrap() - equity;
        if hour_dd >= hourly_limit {
            let reason = format!(
                "HOURLY_STOP_LOSS_BREACHED (dd=${:.4} >= ${:.2})",
                hour_dd, hourly_limit
            );
            self.tripped_reason = Some(reason.clone());
            return Some(reason);
        }
        let day_dd = self.start_equity.unwrap() - equity;
        if day_dd >= daily_limit {
            let reason = format!(
                "DAILY_STOP_LOSS_BREACHED (dd=${:.4} >= ${:.2})",
                day_dd, daily_limit
            );
            self.tripped_reason = Some(reason.clone());
            return Some(reason);
        }
        None
    }
}

async fn fetch_refdata_map(env: NetworkEnv) -> Result<HashMap<String, RefDataInstrument>> {
    let url = format!("{}/refdata", env.rest_base());
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(10))
        .build()?;
    let raw: serde_json::Value = client
        .get(&url)
        .send()
        .await
        .with_context(|| format!("GET {url} failed"))?
        .error_for_status()?
        .json()
        .await?;
    let list = parse_refdata_response(&raw)?;
    Ok(list
        .into_iter()
        .map(|i| (i.symbol.to_ascii_uppercase(), i))
        .collect())
}

fn next_client_order_id(symbol: &str, side: &str) -> String {
    let base = symbol.split('-').next().unwrap_or("qf").to_ascii_lowercase();
    let s = if side.eq_ignore_ascii_case("BUY") {
        "b"
    } else {
        "s"
    };
    let nonce = generate_nonce();
    format!("qf-{base}-{s}-{}", &nonce[..10])
}

async fn reconcile_side(
    exec: &QfexExecHandle,
    symbol: &str,
    side: &str,
    desired: Option<&DesiredOrder>,
    emergency_cancel: bool,
    min_requote_ms: u64,
    last_quote_ms: &mut u64,
    now: u64,
) {
    let active = {
        let st = exec.state.read().await;
        st.active_orders_for_side(symbol, side)
    };

    match desired {
        None => {
            for ord in active {
                if ord.state != LocalOrderState::PendingCancel {
                    exec.send_cancel_order(
                        symbol.to_string(),
                        ord.order_id.clone(),
                        ord.client_order_id.clone(),
                    );
                }
            }
        }
        Some(target) => {
            // 若已有完全一致的 Open 或 PendingPlace 订单则保持队头不动
            if active.len() == 1 {
                let cur = &active[0];
                if cur.state != LocalOrderState::PendingCancel
                    && cur.price == target.price
                    && cur.qty == target.qty
                    && cur.reduce_only == target.reduce_only
                {
                    return;
                }
            }

            // 非紧急状态下遵守 min_requote_ms 防过度刷单
            if !emergency_cancel && now.saturating_sub(*last_quote_ms) < min_requote_ms {
                return;
            }

            // 若有旧单先撤，等待下一次 tick / 撤单确认后再挂，避免双挂超敞口
            if !active.is_empty() {
                for ord in active {
                    if ord.state != LocalOrderState::PendingCancel {
                        exec.send_cancel_order(
                            symbol.to_string(),
                            ord.order_id.clone(),
                            ord.client_order_id.clone(),
                        );
                    }
                }
                return;
            }

            let cid = next_client_order_id(symbol, side);
            *last_quote_ms = now;
            exec.send_place_alo(
                symbol.to_string(),
                side.to_string(),
                target.price,
                target.qty,
                cid,
                target.reduce_only,
            );
        }
    }
}

/// Stage 2 实盘主循环（严格 0 bps ALO + Lighter 2.84ms 快锚 + 4 条工程防坑红线）
pub async fn run_live(env: NetworkEnv, cfg: &AppConfig) -> Result<()> {
    let (runtime_cfg, risk_cfg, filter_cfg, live_markets) = cfg.require_live_sections()?;
    let creds = Credentials::require_from_env()?;

    let refdata = fetch_refdata_map(env).await?;
    let mut trackers: HashMap<String, PerMarketTracker> = HashMap::new();
    let mut symbols = Vec::with_capacity(live_markets.len());
    let mut lighter_fallbacks: HashMap<String, u64> = HashMap::new();

    for mcfg in live_markets {
        let key = mcfg.symbol.to_ascii_uppercase();
        let spec = refdata
            .get(&key)
            .ok_or_else(|| anyhow!("symbol {} not found in /refdata on {}", mcfg.symbol, env.as_str()))?
            .clone();
        if !spec.supports_alo() {
            bail!("symbol {} does not support ALO on {}", spec.symbol, env.as_str());
        }
        info!(
            symbol = %spec.symbol,
            tick_size = %spec.tick_size,
            lot_size = %spec.lot_size,
            lighter_id = mcfg.lighter_market_id,
            order_notional = %mcfg.order_notional_usd,
            max_inv = %mcfg.max_net_inventory_usd,
            "loaded live market spec"
        );
        symbols.push(spec.symbol.clone());
        lighter_fallbacks.insert(spec.symbol.clone(), mcfg.lighter_market_id);
        trackers.insert(
            spec.symbol.clone(),
            PerMarketTracker {
                spec,
                cfg: mcfg.clone(),
                basis_ema_bps: None,
                last_basis_ts_ms: 0,
                bid_cooldown_until_ms: 0,
                ask_cooldown_until_ms: 0,
                last_bid_quote_ms: 0,
                last_ask_quote_ms: 0,
                last_halt_reason: None,
            },
        );
    }

    let ledger_path: PathBuf = runtime_cfg
        .log_dir
        .join(format!("ledger_{}.jsonl", env.as_str()));
    info!(
        env = env.as_str(),
        ledger = %ledger_path.display(),
        total_capital_usd = %risk_cfg.total_capital_usd,
        outside_rth_reduce_only = risk_cfg.outside_rth_reduce_only,
        hourly_stop_loss = %risk_cfg.hourly_stop_loss_usd,
        daily_stop_loss = %risk_cfg.daily_stop_loss_usd,
        "starting qfex-rwa-mm Stage 2 live engine"
    );

    let (wake_tx, mut wake_rx) = broadcast::channel::<MarketWake>(2048);
    let (exec_tx, mut exec_rx) = broadcast::channel::<ExecEvent>(1024);

    let qfex_store = QfexMarketStore::new();
    let lighter_store = LighterMarketStore::new(&symbols);
    let counters = Arc::new(StrategyTelemetryCounters::default());
    let ledger = Arc::new(RwLock::new(DualLedger::default()));

    // 1. 拉起 QFEX MDS 行情 WS (2 Hz level2)
    let _mds_task = spawn_qfex_mds_ws_task(
        env.mds_ws_url(),
        symbols.clone(),
        Arc::clone(&qfex_store),
        wake_tx.clone(),
    );

    // 2. 拉起 Lighter 2.84ms 快锚 WS
    let _lighter_task = spawn_lighter_ws_task(
        LIGHTER_MAINNET_REST_DETAILS_URL.to_string(),
        LIGHTER_MAINNET_WS_URL.to_string(),
        symbols.clone(),
        lighter_fallbacks,
        Arc::clone(&lighter_store),
        wake_tx.clone(),
    );

    // 3. 拉起 QFEX 私有交易 WS（自动鉴权 + COD + 首帧门控 + REDUCE_ONLY 自愈）
    let (exec_handle, trade_task) = spawn_qfex_trade_ws_task(
        env.trade_ws_url(),
        creds,
        symbols.clone(),
        Arc::clone(&counters),
        exec_tx,
    );

    let mut tick_interval = tokio::time::interval(Duration::from_millis(250));
    let mut reconcile_interval =
        tokio::time::interval(Duration::from_secs(runtime_cfg.reconcile_interval_secs.max(5)));
    let mut summary_interval =
        tokio::time::interval(Duration::from_secs(runtime_cfg.summary_interval_secs.max(10)));
    // 跳过第 0 秒立即触发的空摘要（避免首条 equity_usd=null 干扰复盘）
    summary_interval.tick().await;
    let mut markout_interval = tokio::time::interval(Duration::from_millis(500));

    let mut stop_loss = StopLossGuard::new(now_ms());
    let mut ready_logged = false;

    loop {
        let mut symbols_to_eval: Vec<String> = Vec::new();

        tokio::select! {
            _ = tokio::signal::ctrl_c() => {
                warn!("received Ctrl+C; cancelling all open orders and shutting down");
                for sym in &symbols {
                    exec_handle.send_cancel_all(sym.clone());
                }
                exec_handle.send_shutdown();
                let _ = tokio::time::timeout(Duration::from_secs(3), trade_task).await;
                break;
            }
            wake = wake_rx.recv() => {
                match wake {
                    Ok(MarketWake::QfexBbo { symbol }) | Ok(MarketWake::LighterTick { symbol }) => {
                        symbols_to_eval.push(symbol);
                    }
                    Err(broadcast::error::RecvError::Lagged(_)) => {
                        symbols_to_eval.extend(symbols.iter().cloned());
                    }
                    Err(broadcast::error::RecvError::Closed) => break,
                }
            }
            ev = exec_rx.recv() => {
                match ev {
                    Ok(ExecEvent::Rtt { op, ok, rtt_ms }) => {
                        let mut l = ledger.write().await;
                        l.record_rtt(op, ok, rtt_ms);
                    }
                    Ok(ExecEvent::Fill(fill)) => {
                        let now = now_ms();
                        let ref_mid = match lighter_store.get_signal(&fill.symbol, now).await {
                            Some(sig) if sig.ws_age_ms <= filter_cfg.max_ws_age_ms => Some(sig.mid),
                            _ => qfex_store.get(&fill.symbol).await.map(|b| b.mid()),
                        };
                        let ev_json = {
                            let mut l = ledger.write().await;
                            l.record_fill(&fill, ref_mid, now)
                        };
                        append_ledger_jsonl(&ledger_path, &ev_json);
                        symbols_to_eval.push(fill.symbol);
                    }
                    Ok(ExecEvent::Rejected { symbol, reason }) => {
                        {
                            let mut l = ledger.write().await;
                            l.record_reject(&reason);
                        }
                        if let Some(sym) = symbol {
                            symbols_to_eval.push(sym);
                        }
                    }
                    Ok(ExecEvent::AccountUpdated) => {
                        let eq = {
                            let st = exec_handle.state.read().await;
                            st.equity_usd()
                        };
                        if let Some(equity) = eq {
                            if let Some(reason) = stop_loss.update_and_check(
                                equity,
                                now_ms(),
                                risk_cfg.hourly_stop_loss_usd,
                                risk_cfg.daily_stop_loss_usd,
                            ) {
                                error!(reason = %reason, equity_usd = %equity, "HARD STOP LOSS triggered; cancelling all & halting");
                                for sym in &symbols {
                                    exec_handle.send_cancel_all(sym.clone());
                                }
                                exec_handle.send_shutdown();
                                let _ = tokio::time::timeout(Duration::from_secs(3), trade_task).await;
                                break;
                            }
                        }
                    }
                    Err(broadcast::error::RecvError::Lagged(_)) => {}
                    Err(broadcast::error::RecvError::Closed) => break,
                }
            }
            _ = tick_interval.tick() => {
                symbols_to_eval.extend(symbols.iter().cloned());
            }
            _ = reconcile_interval.tick() => {
                // 红线 1 & 2：15s 定时兜底对账（清理超时 Pending + get_user_orders 校对孤儿单）
                let now = now_ms();
                let pruned = {
                    let mut st = exec_handle.state.write().await;
                    st.prune_stale_pending(now, runtime_cfg.pending_order_timeout_ms)
                };
                if pruned > 0 {
                    warn!(pruned, "pruned stale pending orders during periodic reconcile");
                }
                for sym in &symbols {
                    exec_handle.send_query_user_orders(sym.clone());
                }
            }
            _ = markout_interval.tick() => {
                let now = now_ms();
                let mut mids: HashMap<String, Decimal> = HashMap::new();
                for sym in &symbols {
                    if let Some(sig) = lighter_store.get_signal(sym, now).await {
                        if sig.ws_age_ms <= filter_cfg.max_ws_age_ms {
                            mids.insert(sym.clone(), sig.mid);
                            continue;
                        }
                    }
                    if let Some(b) = qfex_store.get(sym).await {
                        mids.insert(sym.clone(), b.mid());
                    }
                }
                let emitted = {
                    let mut l = ledger.write().await;
                    l.drain_due_markouts(now, |sym| mids.get(sym).copied())
                };
                for ev in emitted {
                    append_ledger_jsonl(&ledger_path, &ev);
                }
            }
            _ = summary_interval.tick() => {
                let now = now_ms();
                let (eq, rpnl, upnl, fund) = {
                    let st = exec_handle.state.read().await;
                    (
                        st.equity_usd(),
                        st.balance.as_ref().and_then(|b| b.realised_pnl),
                        st.balance.as_ref().and_then(|b| b.unrealised_pnl),
                        st.balance.as_ref().and_then(|b| b.net_funding),
                    )
                };
                let summary = {
                    let l = ledger.read().await;
                    l.build_summary(now, eq, rpnl, upnl, fund, &counters)
                };
                append_ledger_jsonl(&ledger_path, &summary);
                info!(summary = %summary, "ledger_summary");
            }
        }

        if symbols_to_eval.is_empty() {
            continue;
        }

        let now = now_ms();
        let is_ready = {
            let st = exec_handle.state.read().await;
            st.is_ready_to_quote(now)
        };
        if !is_ready {
            continue;
        }
        if !ready_logged {
            ready_logged = true;
            info!("private WS initial sync gate passed; quoting enabled");
        }

        let unix_secs = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("clock")
            .as_secs() as i64;
        let is_rth = is_us_rth_epoch_secs(unix_secs);

        // 计算各标的当前绝对名义敞口用于组合上限检查
        let mut abs_notionals: HashMap<String, Decimal> = HashMap::new();
        {
            let st = exec_handle.state.read().await;
            for sym in &symbols {
                let qty = st.position_qty(sym);
                if let Some(b) = qfex_store.get(sym).await {
                    abs_notionals.insert(sym.clone(), (qty * b.mid()).abs());
                }
            }
        }

        for sym in symbols_to_eval {
            let Some(tracker) = trackers.get_mut(&sym) else {
                continue;
            };
            let Some(book) = qfex_store.get(&sym).await else {
                continue;
            };
            let lighter_sig = lighter_store.get_signal(&sym, now).await;

            // 更新 60s 基差 EMA
            if let Some(ref sig) = lighter_sig {
                if sig.ws_age_ms <= filter_cfg.max_ws_age_ms
                    && sig.spread_bps <= filter_cfg.max_spread_bps
                {
                    let dt = if tracker.last_basis_ts_ms == 0 {
                        0.0
                    } else {
                        now.saturating_sub(tracker.last_basis_ts_ms) as f64 / 1000.0
                    };
                    tracker.basis_ema_bps = update_basis_ema(
                        tracker.basis_ema_bps,
                        sig.mid,
                        book.mid(),
                        dt,
                        tracker.cfg.basis_ema_window_secs,
                    );
                    tracker.last_basis_ts_ms = now;
                }
            }

            let (pos_qty, holding_secs) = {
                let st = exec_handle.state.read().await;
                (st.position_qty(&sym), st.position_holding_secs(&sym, now))
            };
            let other_notional: Decimal = abs_notionals
                .iter()
                .filter(|(k, _)| k.as_str() != sym.as_str())
                .map(|(_, &v)| v)
                .sum();

            let mstate = MarketRuntimeState {
                position_qty: pos_qty,
                holding_secs,
                other_markets_abs_notional_usd: other_notional,
                basis_ema_bps: tracker.basis_ema_bps,
                now_ms: now,
                bid_cooldown_until_ms: tracker.bid_cooldown_until_ms,
                ask_cooldown_until_ms: tracker.ask_cooldown_until_ms,
            };

            match evaluate_quote(
                &tracker.spec,
                &tracker.cfg,
                risk_cfg,
                filter_cfg,
                &book,
                lighter_sig.as_ref(),
                &mstate,
                is_rth,
            ) {
                QuoteAction::CancelAllHalt { reason } => {
                    if reason.starts_with("LIGHTER_") {
                        counters.lighter_invalid_ticks.fetch_add(1, Ordering::Relaxed);
                        counters.lighter_offline_halts.fetch_add(1, Ordering::Relaxed);
                    }
                    if tracker.last_halt_reason != Some(reason) {
                        warn!(symbol = %sym, reason = reason, "per-market halt active; cancelling open orders");
                        tracker.last_halt_reason = Some(reason);
                    }
                    reconcile_side(
                        &exec_handle,
                        &sym,
                        "BUY",
                        None,
                        true,
                        tracker.cfg.min_requote_ms,
                        &mut tracker.last_bid_quote_ms,
                        now,
                    )
                    .await;
                    reconcile_side(
                        &exec_handle,
                        &sym,
                        "SELL",
                        None,
                        true,
                        tracker.cfg.min_requote_ms,
                        &mut tracker.last_ask_quote_ms,
                        now,
                    )
                    .await;
                }
                QuoteAction::Quote {
                    bid,
                    ask,
                    emergency_cancel_bid,
                    emergency_cancel_ask,
                    lighter_valid,
                    lighter_jump_triggered,
                    basis_defend_triggered,
                    new_bid_cooldown_until_ms,
                    new_ask_cooldown_until_ms,
                    ..
                } => {
                    tracker.last_halt_reason = None;
                    tracker.bid_cooldown_until_ms = new_bid_cooldown_until_ms;
                    tracker.ask_cooldown_until_ms = new_ask_cooldown_until_ms;

                    if lighter_valid {
                        counters.lighter_valid_ticks.fetch_add(1, Ordering::Relaxed);
                    } else {
                        counters.lighter_invalid_ticks.fetch_add(1, Ordering::Relaxed);
                    }
                    if lighter_jump_triggered {
                        counters.lighter_jump_cancels.fetch_add(1, Ordering::Relaxed);
                    }
                    if basis_defend_triggered {
                        counters.basis_defends.fetch_add(1, Ordering::Relaxed);
                    }

                    reconcile_side(
                        &exec_handle,
                        &sym,
                        "BUY",
                        bid.as_ref(),
                        emergency_cancel_bid,
                        tracker.cfg.min_requote_ms,
                        &mut tracker.last_bid_quote_ms,
                        now,
                    )
                    .await;
                    reconcile_side(
                        &exec_handle,
                        &sym,
                        "SELL",
                        ask.as_ref(),
                        emergency_cancel_ask,
                        tracker.cfg.min_requote_ms,
                        &mut tracker.last_ask_quote_ms,
                        now,
                    )
                    .await;
                }
            }
        }
    }

    info!("qfex-rwa-mm live engine stopped cleanly");
    Ok(())
}
