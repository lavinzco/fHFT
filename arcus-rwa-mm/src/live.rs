// arcus-rwa-mm/src/live.rs
use crate::auth::arcus_sign::Side;
use crate::config::{AppConfig, Credentials, MarketStrategyConfig, NetworkEnv};
use crate::execution::arcus_ws_exec::{
    spawn_arcus_account_rest_poller_task, spawn_arcus_exec_ws_task, AccountExecutionState,
    ExecCommand, ExecEvent,
};
use crate::marketdata::arcus_ws::{
    spawn_arcus_public_ws_task, spawn_arcus_rest_poller_task, ArcusMarketStore,
};
use crate::marketdata::bulk_ws::{spawn_bulk_ws_task, BulkMarketStore, BULK_MAINNET_WS_URL};
use crate::marketdata::lighter_ws::{
    spawn_lighter_ws_task, LighterMarketStore, LIGHTER_MAINNET_REST_DETAILS_URL,
    LIGHTER_MAINNET_WS_URL,
};
use crate::marketdata::{now_ms, MarketWake};
use crate::strategy::quote_engine::{
    compute_quotes_dual_anchor, is_bulk_signal_valid, update_basis_ema, InventoryAndSignalState,
    QuoteAction,
};
use crate::telemetry::ledger::{spawn_ledger_task, StrategyTelemetryCounters};
use anyhow::{anyhow, Result};
use rust_decimal::Decimal;
use std::collections::HashMap;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{broadcast, mpsc, watch, RwLock};
use tracing::{debug, error, info, warn};

const POST_ONLY_CROSS_BACKOFF_MS: u64 = 1_000;

fn is_post_only_would_cross(reason: Option<&str>) -> bool {
    reason.is_some_and(|r| r.to_ascii_uppercase().contains("POST_ONLY_WOULD_CROSS"))
}

fn is_order_not_found(reason: Option<&str>) -> bool {
    reason.is_some_and(|r| r.to_ascii_uppercase().contains("ORDER_NOT_FOUND"))
}

#[derive(Debug, Default)]
struct PerMarketRuntime {
    basis_ema_bps: Option<Decimal>,
    last_basis_update_ms: u64,
    bid_cooldown_until_ms: u64,
    ask_cooldown_until_ms: u64,
    last_halt_reason: Option<&'static str>,
}

/// 3. --live：启动双所行情 + MSTR-USD / CRCL-USD 实盘做市闭环
pub async fn run_live(env: NetworkEnv, cfg: &AppConfig) -> Result<()> {
    let creds_exec = Credentials::from_env()?;
    let creds_rest = Credentials {
        address: creds_exec.address.clone(),
        account_index: creds_exec.account_index,
        api_key: creds_exec.api_key.clone(),
        api_secret: creds_exec.api_secret.clone(),
    };
    let creds_acct_rest = Credentials {
        address: creds_exec.address.clone(),
        account_index: creds_exec.account_index,
        api_key: creds_exec.api_key.clone(),
        api_secret: creds_exec.api_secret.clone(),
    };

    // 1. 启动引导：从 /v1/markets 拉取精确 tickSize / stepSize / marketId 与初始保护状态
    let arcus_store = ArcusMarketStore::bootstrap_from_rest(env, cfg).await?;
    let mut market_cfgs_by_id: HashMap<u32, MarketStrategyConfig> = HashMap::new();
    let mut symbol_to_id: HashMap<String, u32> = HashMap::new();
    let mut symbols: Vec<String> = Vec::with_capacity(cfg.markets.len());

    for mkt_cfg in &cfg.markets {
        let live_id = arcus_store
            .resolve_market_id(&mkt_cfg.symbol)
            .await
            .ok_or_else(|| anyhow!("failed to resolve live marketId for {}", mkt_cfg.symbol))?;
        if live_id != mkt_cfg.market_id {
            warn!(
                symbol = %mkt_cfg.symbol,
                toml_id = mkt_cfg.market_id,
                live_id,
                "using live marketId resolved from /v1/markets"
            );
        }
        let mut resolved = mkt_cfg.clone();
        resolved.market_id = live_id;
        market_cfgs_by_id.insert(live_id, resolved);
        symbol_to_id.insert(mkt_cfg.symbol.clone(), live_id);
        symbols.push(mkt_cfg.symbol.clone());
    }

    let bulk_store = BulkMarketStore::new(&symbols);
    let lighter_store = LighterMarketStore::new(&symbols);
    let exec_state = Arc::new(RwLock::new(AccountExecutionState::new(
        cfg.risk.hourly_stop_loss_usd,
        cfg.risk.daily_stop_loss_usd,
    )));

    let (wake_tx, mut wake_rx) = broadcast::channel::<MarketWake>(1024);
    let (event_tx, mut exec_ev_rx) = broadcast::channel::<ExecEvent>(1024);
    let ledger_ev_rx = event_tx.subscribe();
    let (cmd_tx, cmd_rx) = mpsc::channel::<ExecCommand>(256);
    let (shutdown_tx, mut shutdown_rx) = watch::channel(false);

    // 2. 安装 panic hook：异常崩溃时立刻通知执行 WS 撤单并解除 scheduleCancel
    let panic_shutdown_tx = shutdown_tx.clone();
    let prev_hook = std::panic::take_hook();
    std::panic::set_hook(Box::new(move |info| {
        let _ = panic_shutdown_tx.send(true);
        prev_hook(info);
    }));

    // 3. 监听 SIGINT / SIGTERM 触发优雅撤单与死人开关解除
    let sig_shutdown_tx = shutdown_tx.clone();
    tokio::spawn(async move {
        wait_for_shutdown_signal().await;
        warn!("OS shutdown signal received; triggering graceful cancel & scheduleCancel disarm");
        let _ = sig_shutdown_tx.send(true);
    });

    // 4. 启动 5 个独立后台任务（行情、快信号、低频 REST 兜底、私有执行、双账本）
    let public_ws_handle = spawn_arcus_public_ws_task(
        env,
        symbols.clone(),
        cfg.runtime.ws_rotate_hours,
        arcus_store.clone(),
        wake_tx.clone(),
    );
    let bulk_ws_handle = spawn_bulk_ws_task(
        BULK_MAINNET_WS_URL.to_owned(),
        symbols.clone(),
        bulk_store.clone(),
        wake_tx.clone(),
    );
    let lighter_ws_handle = spawn_lighter_ws_task(
        LIGHTER_MAINNET_REST_DETAILS_URL.to_owned(),
        LIGHTER_MAINNET_WS_URL.to_owned(),
        symbols.clone(),
        lighter_store.clone(),
        wake_tx.clone(),
    );
    let rest_poller_handle =
        spawn_arcus_rest_poller_task(env, cfg.clone(), Some(creds_rest), arcus_store.clone());
    let account_rest_poller_handle = spawn_arcus_account_rest_poller_task(
        env,
        creds_acct_rest,
        exec_state.clone(),
        cmd_tx.clone(),
        event_tx.clone(),
        shutdown_tx.subscribe(),
    );
    let exec_ws_handle = spawn_arcus_exec_ws_task(
        env,
        cfg.clone(),
        creds_exec,
        exec_state.clone(),
        cmd_rx,
        event_tx.clone(),
        shutdown_tx.subscribe(),
    )?;
    let strategy_counters = Arc::new(StrategyTelemetryCounters::default());
    let ledger_path = cfg
        .runtime
        .log_dir
        .join(format!("ledger_{}.jsonl", env.as_str()));
    let ledger_handle = spawn_ledger_task(
        ledger_path,
        arcus_store.clone(),
        exec_state.clone(),
        strategy_counters.clone(),
        ledger_ev_rx,
        shutdown_tx.subscribe(),
    );

    info!(
        env = env.as_str(),
        symbols = ?symbols,
        capital_usdc = %cfg.risk.total_capital_usdc,
        max_combined_usd = %cfg.risk.max_combined_notional_usd,
        "arcus-rwa-mm --live strategy loop started"
    );

    let mut per_market: HashMap<u32, PerMarketRuntime> = market_cfgs_by_id
        .keys()
        .map(|&id| (id, PerMarketRuntime::default()))
        .collect();
    let all_market_ids: Vec<u32> = market_cfgs_by_id.keys().copied().collect();

    // 100ms 周期时钟：保证断流(>800ms)、冷却到期、250ms 死区解除与 15min 持仓老化及时评估
    let mut sweep_interval = tokio::time::interval(Duration::from_millis(100));

    loop {
        tokio::select! {
            biased;

            _ = shutdown_rx.changed() => {
                if *shutdown_rx.borrow() {
                    info!("live strategy loop received shutdown signal; stopping evaluation");
                    break;
                }
            }

            ev = exec_ev_rx.recv() => {
                match ev {
                    Ok(ExecEvent::HardStopLossTriggered { reason, hourly_pnl_usd, daily_pnl_usd }) => {
                        error!(
                            %reason,
                            hourly_pnl = %hourly_pnl_usd,
                            daily_pnl = %daily_pnl_usd,
                            "HARD STOP LOSS triggered; halting live engine"
                        );
                        let _ = shutdown_tx.send(true);
                        break;
                    }
                    Ok(ExecEvent::OrderTerminal { market_id, side, status, rejection_reason, .. }) => {
                        if status == "REJECTED" {
                            if is_post_only_would_cross(rejection_reason.as_deref()) {
                                let until_ms = now_ms().saturating_add(POST_ONLY_CROSS_BACKOFF_MS);
                                let rt = per_market.entry(market_id).or_default();
                                match side {
                                    Side::Buy => {
                                        rt.bid_cooldown_until_ms = rt.bid_cooldown_until_ms.max(until_ms);
                                    }
                                    Side::Sell => {
                                        rt.ask_cooldown_until_ms = rt.ask_cooldown_until_ms.max(until_ms);
                                    }
                                }
                                debug!(
                                    market_id,
                                    ?side,
                                    backoff_ms = POST_ONLY_CROSS_BACKOFF_MS,
                                    reason = ?rejection_reason,
                                    "POST_ONLY_WOULD_CROSS; applying single-side short backoff"
                                );
                            } else if is_order_not_found(rejection_reason.as_deref()) {
                                debug!(
                                    market_id,
                                    ?side,
                                    reason = ?rejection_reason,
                                    "ORDER_NOT_FOUND cancel race (order already terminal)"
                                );
                            } else {
                                warn!(market_id, ?side, reason = ?rejection_reason, "order rejected by matching engine");
                            }
                        }
                        evaluate_market(
                            market_id,
                            cfg,
                            &market_cfgs_by_id,
                            &all_market_ids,
                            &arcus_store,
                            &bulk_store,
                            &lighter_store,
                            &exec_state,
                            &mut per_market,
                            &strategy_counters,
                            &cmd_tx,
                        ).await;
                    }
                    Ok(ExecEvent::PositionChanged { market_id, position_qty }) => {
                        info!(market_id, %position_qty, "position updated");
                        evaluate_market(
                            market_id,
                            cfg,
                            &market_cfgs_by_id,
                            &all_market_ids,
                            &arcus_store,
                            &bulk_store,
                            &lighter_store,
                            &exec_state,
                            &mut per_market,
                            &strategy_counters,
                            &cmd_tx,
                        ).await;
                    }
                    Ok(_) => {}
                    Err(broadcast::error::RecvError::Lagged(n)) => {
                        debug!(skipped = n, "strategy exec_ev_rx lagged");
                    }
                    Err(broadcast::error::RecvError::Closed) => break,
                }
            }

            wake = wake_rx.recv() => {
                match wake {
                    Ok(MarketWake::ArcusBbo { market_id })
                    | Ok(MarketWake::ArcusGuard { market_id, .. }) => {
                        evaluate_market(
                            market_id,
                            cfg,
                            &market_cfgs_by_id,
                            &all_market_ids,
                            &arcus_store,
                            &bulk_store,
                            &lighter_store,
                            &exec_state,
                            &mut per_market,
                            &strategy_counters,
                            &cmd_tx,
                        ).await;
                    }
                    Ok(MarketWake::BulkTick { symbol }) | Ok(MarketWake::LighterTick { symbol }) => {
                        if let Some(&market_id) = symbol_to_id.get(&symbol) {
                            evaluate_market(
                                market_id,
                                cfg,
                                &market_cfgs_by_id,
                                &all_market_ids,
                                &arcus_store,
                                &bulk_store,
                                &lighter_store,
                                &exec_state,
                                &mut per_market,
                                &strategy_counters,
                                &cmd_tx,
                            ).await;
                        }
                    }
                    Ok(MarketWake::ArcusTrade { .. }) => {}
                    Err(broadcast::error::RecvError::Lagged(_)) => {
                        for &id in &all_market_ids {
                            evaluate_market(
                                id,
                                cfg,
                                &market_cfgs_by_id,
                                &all_market_ids,
                                &arcus_store,
                                &bulk_store,
                                &lighter_store,
                                &exec_state,
                                &mut per_market,
                                &strategy_counters,
                                &cmd_tx,
                            ).await;
                        }
                    }
                    Err(broadcast::error::RecvError::Closed) => break,
                }
            }

            _ = sweep_interval.tick() => {
                for &id in &all_market_ids {
                    evaluate_market(
                        id,
                        cfg,
                        &market_cfgs_by_id,
                        &all_market_ids,
                        &arcus_store,
                        &bulk_store,
                        &lighter_store,
                        &exec_state,
                        &mut per_market,
                        &strategy_counters,
                        &cmd_tx,
                    ).await;
                }
            }
        }
    }

    // 等待私有执行 WS 完成撤单与 scheduleCancel(time: null) 解除确认（最多 5s）
    let _ = shutdown_tx.send(true);
    match tokio::time::timeout(Duration::from_secs(5), exec_ws_handle).await {
        Ok(_) => info!("exec WS task exited cleanly after cancel & disarm"),
        Err(_) => warn!("timed out waiting 5s for exec WS graceful exit"),
    }
    let _ = tokio::time::timeout(Duration::from_secs(2), ledger_handle).await;
    public_ws_handle.abort();
    bulk_ws_handle.abort();
    lighter_ws_handle.abort();
    rest_poller_handle.abort();
    account_rest_poller_handle.abort();

    info!("arcus-rwa-mm --live exited cleanly");
    Ok(())
}

#[allow(clippy::too_many_arguments)]
async fn evaluate_market(
    market_id: u32,
    cfg: &AppConfig,
    market_cfgs: &HashMap<u32, MarketStrategyConfig>,
    all_market_ids: &[u32],
    arcus_store: &Arc<ArcusMarketStore>,
    bulk_store: &Arc<BulkMarketStore>,
    lighter_store: &Arc<LighterMarketStore>,
    exec_state: &Arc<RwLock<AccountExecutionState>>,
    per_market: &mut HashMap<u32, PerMarketRuntime>,
    strategy_counters: &Arc<StrategyTelemetryCounters>,
    cmd_tx: &mpsc::Sender<ExecCommand>,
) {
    let Some(mkt_cfg) = market_cfgs.get(&market_id) else {
        return;
    };
    let Some(spec) = arcus_store.get_spec(market_id).await else {
        return;
    };
    let Some(guard) = arcus_store.get_guard(market_id).await else {
        return;
    };

    let ts_ms = now_ms();
    let book_opt = arcus_store.get_book_top(market_id, ts_ms).await;

    // 若尚未收到首帧 BBO，只在市场保护触发时确保已有残留挂单被单笔撤掉
    let Some(book) = book_opt else {
        if !guard.status_online
            || guard.is_halted
            || guard.is_upper_in_expansion_zone
            || guard.is_lower_in_expansion_zone
        {
            let cmds = {
                let mut st = exec_state.write().await;
                let c1 = st.reconcile_side(&spec, Side::Buy, None, true, mkt_cfg.min_requote_ms, ts_ms);
                let c2 = st.reconcile_side(&spec, Side::Sell, None, true, mkt_cfg.min_requote_ms, ts_ms);
                (c1, c2)
            };
            send_cmd_pair(cmd_tx, cmds).await;
        }
        return;
    };

    let bulk_opt = bulk_store.get_signal(&mkt_cfg.symbol, ts_ms).await;
    let lighter_opt = lighter_store.get_signal(&mkt_cfg.symbol, ts_ms).await;
    let rt = per_market.entry(market_id).or_default();

    let bulk_valid = bulk_opt
        .as_ref()
        .is_some_and(|b| is_bulk_signal_valid(b, &cfg.bulk_filter));
    if bulk_valid {
        strategy_counters
            .bulk_valid_ticks
            .fetch_add(1, Ordering::Relaxed);
    } else {
        strategy_counters
            .bulk_invalid_ticks
            .fetch_add(1, Ordering::Relaxed);
    }

    let lighter_valid = lighter_opt
        .as_ref()
        .is_some_and(|l| is_bulk_signal_valid(l, &cfg.bulk_filter));
    if lighter_valid {
        strategy_counters
            .lighter_valid_ticks
            .fetch_add(1, Ordering::Relaxed);
    } else {
        strategy_counters
            .lighter_invalid_ticks
            .fetch_add(1, Ordering::Relaxed);
    }

    // 更新 60s 滚动基差 EMA（优先使用通过过滤的 BULK，否则回退 Lighter）
    let anchor_for_ema = if bulk_valid {
        bulk_opt.as_ref()
    } else if lighter_valid {
        lighter_opt.as_ref()
    } else {
        None
    };
    if let Some(a) = anchor_for_ema {
        let dt_secs = if rt.last_basis_update_ms == 0 {
            0.0
        } else {
            ts_ms.saturating_sub(rt.last_basis_update_ms) as f64 / 1_000.0
        };
        rt.basis_ema_bps = update_basis_ema(
            rt.basis_ema_bps,
            a.mid,
            book.mid(),
            dt_secs,
            mkt_cfg.basis_ema_window_secs,
        );
        rt.last_basis_update_ms = ts_ms;
    }

    // 汇总其它标的最新 mid，用于计算双币 $175 总敞口上限
    let mut mids: HashMap<u32, Decimal> = HashMap::with_capacity(all_market_ids.len());
    for &id in all_market_ids {
        if id == market_id {
            mids.insert(id, book.mid());
        } else if let Some(top) = arcus_store.get_book_top(id, ts_ms).await {
            mids.insert(id, top.mid());
        } else if let Some(g) = arcus_store.get_guard(id).await {
            if let Some(mp) = g.mark_price {
                mids.insert(id, mp);
            }
        }
    }

    let (pos_qty, holding_secs, other_abs_notional) = {
        let st = exec_state.read().await;
        if !st.is_ready_for_quoting() || st.halted_reason.is_some() {
            return;
        }
        (
            st.position_qty(market_id),
            st.holding_secs(market_id, ts_ms),
            st.other_markets_abs_notional_usd(market_id, &mids),
        )
    };

    let inv_state = InventoryAndSignalState {
        position_qty: pos_qty,
        holding_secs,
        other_markets_abs_notional_usd: other_abs_notional,
        basis_ema_bps: rt.basis_ema_bps,
        now_ms: ts_ms,
        bid_cooldown_until_ms: rt.bid_cooldown_until_ms,
        ask_cooldown_until_ms: rt.ask_cooldown_until_ms,
    };

    let action = compute_quotes_dual_anchor(
        &spec,
        mkt_cfg,
        &cfg.risk,
        &cfg.bulk_filter,
        &guard,
        &book,
        bulk_opt.as_ref(),
        lighter_opt.as_ref(),
        &inv_state,
    );

    let cmds = match action {
        QuoteAction::CancelAllHalt { reason } => {
            if rt.last_halt_reason != Some(reason) {
                warn!(
                    symbol = %mkt_cfg.symbol,
                    market_id,
                    reason,
                    "per-market halt active; canceling active quotes via single cancelOrder"
                );
                rt.last_halt_reason = Some(reason);
            }
            let mut st = exec_state.write().await;
            let c1 = st.reconcile_side(&spec, Side::Buy, None, true, mkt_cfg.min_requote_ms, ts_ms);
            let c2 = st.reconcile_side(&spec, Side::Sell, None, true, mkt_cfg.min_requote_ms, ts_ms);
            (c1, c2)
        }
        QuoteAction::Quote {
            bid,
            ask,
            emergency_cancel_bid,
            emergency_cancel_ask,
            bulk_jump_triggered,
            lighter_jump_triggered,
            basis_defend_triggered,
            new_bid_cooldown_until_ms,
            new_ask_cooldown_until_ms,
            ..
        } => {
            if bulk_jump_triggered {
                strategy_counters
                    .bulk_jump_cancels
                    .fetch_add(1, Ordering::Relaxed);
            }
            if lighter_jump_triggered {
                strategy_counters
                    .lighter_jump_cancels
                    .fetch_add(1, Ordering::Relaxed);
            }
            if basis_defend_triggered {
                strategy_counters
                    .basis_defends
                    .fetch_add(1, Ordering::Relaxed);
            }
            if let Some(prev) = rt.last_halt_reason.take() {
                info!(
                    symbol = %mkt_cfg.symbol,
                    market_id,
                    cleared_reason = prev,
                    "per-market halt cleared; resuming quote reconciliation"
                );
            }
            rt.bid_cooldown_until_ms = new_bid_cooldown_until_ms;
            rt.ask_cooldown_until_ms = new_ask_cooldown_until_ms;

            let mut st = exec_state.write().await;
            let c1 = st.reconcile_side(
                &spec,
                Side::Buy,
                bid,
                emergency_cancel_bid,
                mkt_cfg.min_requote_ms,
                ts_ms,
            );
            let c2 = st.reconcile_side(
                &spec,
                Side::Sell,
                ask,
                emergency_cancel_ask,
                mkt_cfg.min_requote_ms,
                ts_ms,
            );
            (c1, c2)
        }
    };

    send_cmd_pair(cmd_tx, cmds).await;
}

async fn send_cmd_pair(
    cmd_tx: &mpsc::Sender<ExecCommand>,
    pair: (Option<ExecCommand>, Option<ExecCommand>),
) {
    if let Some(cmd) = pair.0 {
        let _ = cmd_tx.send(cmd).await;
    }
    if let Some(cmd) = pair.1 {
        let _ = cmd_tx.send(cmd).await;
    }
}

async fn wait_for_shutdown_signal() {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{signal, SignalKind};
        let mut sigterm = signal(SignalKind::terminate()).expect("install SIGTERM handler");
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {}
            _ = sigterm.recv() => {}
        }
    }
    #[cfg(not(unix))]
    {
        let _ = tokio::signal::ctrl_c().await;
    }
}
