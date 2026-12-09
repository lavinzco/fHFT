use anyhow::{bail, ensure, Context, Result};
use clap::Parser;
use core_signals::Side;
use entropy_sniper::sniper::{
    hl_exec::{HlHip3Executor, HlL1Signer},
    lighter_exec::{inspect_signer_client_py_file, LighterHedgeExecutor, LighterIncrementalBook},
    strategy::{RejectReason, SniperStrategyEngine, VenueBbo},
    LiveSniperConfig, HIP3_DEX_NAME,
};
use futures_util::{SinkExt, StreamExt};
use reqwest::Client;
use serde_json::{json, Value};
use std::collections::HashMap;
use std::fs::OpenOptions;
use std::io::Write;
use std::path::PathBuf;
use std::sync::{Arc, RwLock};
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::signal;
use tokio::sync::mpsc;
use tokio_tungstenite::{connect_async, tungstenite::Message};
use tracing::{error, info, warn};

#[derive(Debug, Parser)]
#[command(
    name = "live_sniper",
    about = "Entropy (dex='io') volatility Taker sniper + Lighter 0-fee FFI IOC hedger"
)]
struct Cli {
    /// 离线/上线前强制动作：校验本机 signer_client.py 的 SignCreateOrder C-ABI 参数表与返回结构体
    #[arg(long)]
    check_lighter_abi: Option<PathBuf>,

    /// 只读元数据探针：拉取 HIP-3 perpDexs + meta(dex="io") 动态 asset_id / growthMode 与 Lighter market_id
    #[arg(long)]
    probe_meta_only: bool,

    /// 只读跨所持仓与保证金对账探针：拉取 Hyperliquid clearinghouseState(dex="io") + Lighter /api/v1/account 核查裸敞口
    #[arg(long)]
    probe_positions: bool,

    /// 上线前强制首单验费模式：打 1 笔极小额 IOC 单并通过 userFills 验证真实 Growth Mode 扣费档位 (bps)
    #[arg(long)]
    probe_fee_once: bool,

    /// 首单验费标的（默认 io:INTC，单价低便于贴合最小名义额）
    #[arg(long, default_value = "io:INTC")]
    probe_symbol: String,

    /// 首单验费目标名义额（USD，硬限 11..=25 USD）
    #[arg(long, default_value_t = 12.5)]
    probe_notional_usd: f64,

    /// 首单验费成交后是否走 Lighter FFI IOC 对冲（默认 false 则直接在 Entropy 反向 IOC 平仓以独立测单所费率；置 true 同时验收双腿闭环）
    #[arg(long)]
    probe_hedge_lighter: bool,

    /// 实盘模式显式确认开关（须同时满足环境变量 DRY_RUN=false 与 LIVE_TRADING_ARMED=I_ACCEPT_LIVE_RISK）
    #[arg(long)]
    confirm_live: bool,
}

#[derive(Debug)]
enum MarketFeedEvent {
    EntropyBbo {
        coin: String,
        bbo: VenueBbo,
    },
    LighterBbo {
        coin: String,
        bbo: VenueBbo,
    },
    GrowthModeRefresh {
        states: HashMap<String, bool>,
    },
    GrowthModePollFailed {
        consecutive_failures: u32,
    },
    CrossVenuePositionSync {
        /// `(entropy_coin, hl_signed_szi, lt_signed_pos, ref_px)`
        positions: Vec<(String, f64, f64, f64)>,
    },
}

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "info".into()),
        )
        .init();

    let cli = Cli::parse();

    // 1. 离线 C-ABI 核验子命令（零网络、零密钥）
    if let Some(py_path) = &cli.check_lighter_abi {
        let report = inspect_signer_client_py_file(py_path)?;
        info!(
            path = %py_path.display(),
            arg_count = report.argtypes.len(),
            argtypes = ?report.argtypes,
            restype = %report.restype,
            matched_rust_abi = ?report.matched_variant,
            "inspected signer_client.py SignCreateOrder C-ABI"
        );
        match report.matched_variant {
            Some(variant) => {
                println!(
                    "LIGHTER_ABI_CHECK = PASS (matched variant: {:?}, args: {}, restype: {})",
                    variant,
                    report.argtypes.len(),
                    report.restype
                );
                return Ok(());
            }
            None => {
                bail!(
                    "LIGHTER_ABI_CHECK = FAIL: SignCreateOrder({} args {:?}) -> {} does not match any compiled Rust trampoline",
                    report.argtypes.len(),
                    report.argtypes,
                    report.restype
                );
            }
        }
    }

    let cfg = LiveSniperConfig::from_env()?;

    // 2. 只读跨所元数据探针（无需私钥）
    if cli.probe_meta_only {
        return run_probe_meta_only(&cfg).await;
    }

    // 2b. 只读跨所持仓与裸敞口对账探针（零下单）
    if cli.probe_positions {
        return run_probe_positions(&cfg).await;
    }

    // 3. 首单验费闭环模式（强制验证真实 Growth Mode Taker 费率档位）
    if cli.probe_fee_once {
        return run_probe_fee_once(&cfg, &cli).await;
    }

    // 4. 实盘/Dry-Run 主循环双重授权门控
    cfg.verify_live_double_authorization(cli.confirm_live)?;

    let hl_signer = if cfg.dry_run {
        None
    } else {
        Some(HlL1Signer::from_env(cfg.hl_is_mainnet)?)
    };
    let hl_exec = Arc::new(HlHip3Executor::new(
        &cfg.hl_rest_base,
        HIP3_DEX_NAME,
        hl_signer,
    )?);
    let mut lt_exec = LighterHedgeExecutor::from_env_if_live(&cfg.lighter_rest_base, cfg.dry_run)?;

    // 启动强制动态解析 HIP-3 asset_id 与 Lighter market_id
    let hip3_map = hl_exec.refresh_hip3_metadata().await?;
    let lt_markets = lt_exec.refresh_markets().await?.clone();
    if !cfg.dry_run {
        let init_nonce = lt_exec.sync_nonce().await?;
        info!(init_nonce, "Lighter /api/v1/nextNonce synchronized");
    }
    let lt_exec = Arc::new(lt_exec);

    let mut engine = SniperStrategyEngine::new(cfg.clone());
    let mut lt_market_to_ent: HashMap<u32, String> = HashMap::new();
    let mut target_ent_coins: Vec<String> = Vec::new();

    for pair in &cfg.pairs {
        let meta = hip3_map.get(&pair.entropy_coin).with_context(|| {
            format!(
                "configured pair '{}' missing from Hyperliquid meta(dex='io')",
                pair.entropy_coin
            )
        })?;
        let lt_spec = lt_markets.get(&pair.lighter_symbol).with_context(|| {
            format!(
                "configured pair '{}' missing from Lighter /api/v1/orderBookDetails",
                pair.lighter_symbol
            )
        })?;
        engine.set_growth_mode(&pair.entropy_coin, meta.growth_mode_enabled);
        lt_market_to_ent.insert(lt_spec.market_id, pair.entropy_coin.clone());
        target_ent_coins.push(pair.entropy_coin.clone());

        info!(
            entropy_coin = %pair.entropy_coin,
            hip3_asset_id = meta.asset_id,
            sz_decimals = meta.sz_decimals,
            growth_mode = meta.growth_mode_enabled,
            raw_growth_mode = %meta.raw_growth_mode,
            lighter_symbol = %pair.lighter_symbol,
            lighter_market_id = lt_spec.market_id,
            lt_size_decimals = lt_spec.size_decimals,
            lt_price_decimals = lt_spec.price_decimals,
            "verified dynamic cross-venue contract metadata"
        );
    }

    if !cfg.rth_only {
        warn!(
            "RTH_ONLY=false is set: non-regular US hours have thinner books and higher HL ioc_miss rates; consider RTH_ONLY=true"
        );
    }

    // 启动期强制跨所权威持仓对账（防止带既有裸仓盲启动叠加风险！）
    if !cfg.dry_run {
        match fetch_cross_venue_positions(&hl_exec, &lt_exec, &cfg).await {
            Ok((hl_val, lt_avail, lt_acct_type, synced)) => {
                for (coin, hl_sz, lt_sz, ref_px) in &synced {
                    engine.set_authoritative_positions(coin, *hl_sz, *lt_sz, *ref_px);
                    let net_unhedged = hl_sz + lt_sz;
                    info!(
                        coin = %coin,
                        hl_signed_sz = hl_sz,
                        lt_signed_sz = lt_sz,
                        net_unhedged_sz = net_unhedged,
                        est_unhedged_usd = format!("{:.2}", net_unhedged.abs() * ref_px),
                        "startup cross-venue position reconciled"
                    );
                }
                info!(
                    hl_account_value_usd = format!("{:.2}", hl_val),
                    lt_available_balance_usd = format!("{:.2}", lt_avail),
                    lt_account_type = lt_acct_type,
                    total_unhedged_usd = format!("{:.2}", engine.total_unhedged_usd()),
                    "verified cross-venue account balances & net unhedged exposure"
                );
                if engine.total_unhedged_usd() > cfg.max_unhedged_usd {
                    error!(
                        total_unhedged_usd = format!("{:.2}", engine.total_unhedged_usd()),
                        max_unhedged_usd = cfg.max_unhedged_usd,
                        "PRE-EXISTING UNHEDGED EXPOSURE EXCEEDS LIMIT! New snipes are paused by UnhedgedExposureActive until flattened (auto-rechecked every 60s)"
                    );
                }
            }
            Err(e) => {
                warn!(
                    error = %e,
                    "startup cross-venue position query failed; will retry on 60s position watchdog"
                );
            }
        }
    }

    info!(
        dry_run = cfg.dry_run,
        rth_only = cfg.rth_only,
        min_res_edge_bps = cfg.min_res_edge_bps,
        min_exec_touch_edge_bps = cfg.min_exec_touch_edge_bps,
        min_ent_touch_notional_usd = cfg.min_ent_touch_notional_usd,
        min_signed_ret_1s_bps = cfg.min_signed_ret_1s_bps,
        order_notional_usd = cfg.order_notional_usd,
        max_symbol_net_usd = cfg.max_symbol_net_usd,
        daily_loss_limit_usd = cfg.daily_loss_limit_usd,
        lighter_hedge_slip_bps = cfg.lighter_hedge_slip_bps,
        lighter_hedge_max_retries = cfg.lighter_hedge_max_retries,
        lighter_taker_fee_bps = cfg.lighter_taker_fee_bps,
        emergency_unwind_on_hedge_fail = cfg.emergency_unwind_on_hedge_fail,
        moc_halt_before_close_mins = cfg.moc_halt_before_close_mins,
        audit_log_path = %cfg.audit_log_path,
        "live_sniper Step 3 initialized"
    );

    let (tx, mut rx) = mpsc::channel::<MarketFeedEvent>(8192);
    let live_lt_bbos: Arc<RwLock<HashMap<String, VenueBbo>>> =
        Arc::new(RwLock::new(HashMap::new()));

    // 启动 60s Growth Mode 看门狗协程
    {
        let tx_wd = tx.clone();
        let hl_wd = Arc::clone(&hl_exec);
        let coins_wd = target_ent_coins.clone();
        tokio::spawn(async move {
            run_growth_mode_watchdog(hl_wd, coins_wd, tx_wd).await;
        });
    }

    // 实盘模式启动 60s 跨所真实仓位对账协程（手动平掉残仓后无需重启即可自动解锁）
    if !cfg.dry_run {
        let tx_pos = tx.clone();
        let hl_pos = Arc::clone(&hl_exec);
        let lt_pos = Arc::clone(&lt_exec);
        let cfg_pos = cfg.clone();
        tokio::spawn(async move {
            run_position_reconcile_watchdog(hl_pos, lt_pos, cfg_pos, tx_pos).await;
        });
    }

    // 启动 Hyperliquid `bbo` 低延迟 WS 协程（v2 默认切至 bbo 频道）
    {
        let tx_hl = tx.clone();
        let ws_url = cfg.hl_ws_url.clone();
        let coins_hl = target_ent_coins.clone();
        tokio::spawn(async move {
            run_hl_bbo_ws(ws_url, coins_hl, tx_hl).await;
        });
    }

    // 启动 Lighter `order_book/{id}` WS 协程（严格校验 begin_nonce == prev_nonce 并直写 0ms 共享最新盘口缓存）
    {
        let tx_lt = tx.clone();
        let ws_url = cfg.lighter_ws_url.clone();
        let bbo_cache_lt = Arc::clone(&live_lt_bbos);
        tokio::spawn(async move {
            run_lighter_bbo_ws(ws_url, lt_market_to_ent, bbo_cache_lt, tx_lt).await;
        });
    }

    let mut audit_file = OpenOptions::new()
        .create(true)
        .append(true)
        .open(&cfg.audit_log_path)
        .with_context(|| format!("failed to open audit log {}", cfg.audit_log_path))?;

    let shutdown = shutdown_signal();
    tokio::pin!(shutdown);

    loop {
        tokio::select! {
            _ = &mut shutdown => {
                let _ = audit_file.flush();
                warn!("shutdown signal received; exiting live_sniper cleanly");
                return Ok(());
            }
            Some(ev) = rx.recv() => {
                match ev {
                    MarketFeedEvent::GrowthModeRefresh { states } => {
                        for (coin, enabled) in states {
                            let prev = engine.is_growth_mode_enabled(&coin);
                            engine.set_growth_mode(&coin, enabled);
                            if prev && !enabled {
                                error!(
                                    coin = %coin,
                                    "WATCHDOG ALERT: HIP-3 Growth Mode turned OFF! Blocking all new Taker snipes on symbol"
                                );
                            } else if !prev && enabled {
                                info!(coin = %coin, "HIP-3 Growth Mode confirmed ENABLED");
                            }
                        }
                    }
                    MarketFeedEvent::GrowthModePollFailed { consecutive_failures } => {
                        if consecutive_failures >= 3 {
                            error!(
                                consecutive_failures,
                                "WATCHDOG FAIL-CLOSED: 3 consecutive meta(dex='io') failures; disabling Growth Mode gate until recovery"
                            );
                            for coin in &target_ent_coins {
                                engine.set_growth_mode(coin, false);
                            }
                        }
                    }
                    MarketFeedEvent::CrossVenuePositionSync { positions } => {
                        let prev_unhedged = engine.total_unhedged_usd();
                        for (coin, hl_sz, lt_sz, ref_px) in positions {
                            engine.set_authoritative_positions(&coin, hl_sz, lt_sz, ref_px);
                        }
                        let now_unhedged = engine.total_unhedged_usd();
                        if prev_unhedged > cfg.max_unhedged_usd && now_unhedged <= cfg.max_unhedged_usd {
                            info!(
                                total_unhedged_usd = format!("{:.2}", now_unhedged),
                                "cross-venue unhedged exposure resolved below threshold; resuming normal sniping"
                            );
                        } else if now_unhedged > cfg.max_unhedged_usd {
                            warn!(
                                total_unhedged_usd = format!("{:.2}", now_unhedged),
                                max_unhedged_usd = cfg.max_unhedged_usd,
                                "60s position sync: unhedged exposure remains above threshold; keeping new snipes locked"
                            );
                        }
                    }
                    MarketFeedEvent::EntropyBbo { coin, bbo } => {
                        engine.on_entropy_bbo(&coin, bbo);
                    }
                    MarketFeedEvent::LighterBbo { coin, bbo } => {
                        match engine.on_lighter_bbo(&coin, bbo) {
                            Ok(intent) => {
                                if cfg.dry_run {
                                    info!(
                                        mode = "DRY_RUN",
                                        coin = %intent.entropy_coin,
                                        side = ?intent.ent_side,
                                        ent_px = intent.ent_trigger_px,
                                        lt_touch = intent.lighter_hedge_touch_px,
                                        res_edge_bps = format!("{:.2}", intent.res_edge_bps),
                                        ema_basis_bps = format!("{:.2}", intent.ema_basis_bps),
                                        ret_1s_bps = format!("{:+.2}", intent.signed_ret_1s_bps),
                                        "snipe intent triggered (DRY_RUN=true, no order sent)"
                                    );
                                    let rec = json!({
                                        "event": "dry_run_snipe_intent",
                                        "ts_ms": intent.ts_ms,
                                        "coin": intent.entropy_coin,
                                        "side": format!("{:?}", intent.ent_side),
                                        "ent_trigger_px": intent.ent_trigger_px,
                                        "lighter_hedge_touch_px": intent.lighter_hedge_touch_px,
                                        "target_size": intent.target_size,
                                        "notional_usd": intent.notional_usd,
                                        "ema_basis_bps": intent.ema_basis_bps,
                                        "res_edge_bps": intent.res_edge_bps,
                                        "signed_ret_1s_bps": intent.signed_ret_1s_bps,
                                        "ent_bbo_age_ms": intent.ent_bbo_age_ms,
                                    });
                                    let _ = writeln!(audit_file, "{rec}");
                                    continue;
                                }

                                // === 实盘双腿执行：先打 Entropy IOC，成交返回瞬间读取 0ms 最新 Lighter WS BBO 闭环核验对冲 ===
                                let known_lt_pos_before = engine
                                    .symbol_positions(&intent.entropy_coin)
                                    .map(|(_, lt)| lt);
                                let hl_res = hl_exec
                                    .place_ioc_order(
                                        &intent.entropy_coin,
                                        intent.ent_side,
                                        intent.ent_ioc_limit_px,
                                        intent.target_size,
                                        false,
                                    )
                                    .await;

                                match hl_res {
                                    Ok(fill) if fill.filled_sz > 0.0 => {
                                        let ent_signed = match intent.ent_side {
                                            Side::Buy => fill.filled_sz,
                                            Side::Sell => -fill.filled_sz,
                                        };
                                        let hedge_side = match intent.ent_side {
                                            Side::Buy => Side::Sell,
                                            Side::Sell => Side::Buy,
                                        };
                                        let sign_mult = match hedge_side {
                                            Side::Buy => 1.0,
                                            Side::Sell => -1.0,
                                        };

                                        // 先记入 Entropy 腿真实敞口；只有 Lighter 权威仓位增量核验通过的张数才允许抵消敞口！
                                        engine.record_leg_fills(&intent.entropy_coin, ent_signed, 0.0);

                                        let lt_min_quote_usd = lt_exec
                                            .market_spec(&intent.lighter_symbol)
                                            .map(|s| s.min_quote_amount)
                                            .unwrap_or(10.0)
                                            .max(10.0);
                                        let filled_notional_usd = fill.filled_sz * fill.avg_px;

                                        // 若极小额部分成交 (< $10.0 Lighter min_quote_amount)，Lighter 无法下单，直接原地平回 Entropy！
                                        let hedge_outcome = if filled_notional_usd < lt_min_quote_usd {
                                            warn!(
                                                coin = %intent.entropy_coin,
                                                filled_sz = fill.filled_sz,
                                                filled_notional_usd,
                                                lt_min_quote_usd,
                                                "Entropy partial fill is below Lighter min_quote_amount ($10); unwinding directly on Entropy"
                                            );
                                            Err(anyhow::anyhow!(
                                                "Entropy partial fill ${filled_notional_usd:.2} < Lighter min_quote_amount ${lt_min_quote_usd:.2}"
                                            ))
                                        } else {
                                            lt_exec
                                                .hedge_ioc_verified(
                                                    &intent.lighter_symbol,
                                                    Some(&intent.entropy_coin),
                                                    hedge_side,
                                                    fill.filled_sz,
                                                    intent.lighter_hedge_touch_px,
                                                    cfg.lighter_hedge_slip_bps,
                                                    cfg.lighter_hedge_max_retries,
                                                    Some(&live_lt_bbos),
                                                    known_lt_pos_before,
                                                )
                                                .await
                                        };

                                        match hedge_outcome {
                                            Ok(hedge) if hedge.fully_hedged => {
                                                let lt_signed = sign_mult * hedge.verified_filled_size;
                                                engine.record_leg_fills(&intent.entropy_coin, 0.0, lt_signed);

                                                let eff_lt_px = hedge
                                                    .avg_fill_px
                                                    .unwrap_or(intent.lighter_hedge_touch_px);
                                                let eff_lt_fee_bps = hedge
                                                    .realized_taker_fee_bps
                                                    .unwrap_or(cfg.lighter_taker_fee_bps);
                                                let gross_usd = match intent.ent_side {
                                                    Side::Buy => (eff_lt_px - fill.avg_px) * hedge.verified_filled_size,
                                                    Side::Sell => (fill.avg_px - eff_lt_px) * hedge.verified_filled_size,
                                                };
                                                let est_hl_fee_usd = fill.avg_px
                                                    * fill.filled_sz
                                                    * (cfg.max_allowed_taker_fee_bps / 10_000.0);
                                                let est_lt_fee_usd = eff_lt_px
                                                    * hedge.verified_filled_size
                                                    * (eff_lt_fee_bps / 10_000.0);
                                                let trade_net_pnl_usd =
                                                    gross_usd - est_hl_fee_usd - est_lt_fee_usd;
                                                engine.record_realized_pnl(trade_net_pnl_usd);

                                                info!(
                                                    coin = %intent.entropy_coin,
                                                    side = ?intent.ent_side,
                                                    filled_sz = fill.filled_sz,
                                                    lt_verified_sz = hedge.verified_filled_size,
                                                    ent_avg_px = fill.avg_px,
                                                    lt_avg_px = ?hedge.avg_fill_px,
                                                    lt_fee_bps = ?hedge.realized_taker_fee_bps,
                                                    hl_rtt_ms = format!("{:.1}", fill.rtt_ms),
                                                    lt_rtt_ms = format!("{:.1}", hedge.rtt_ms),
                                                    lt_attempts = hedge.attempts,
                                                    lt_tx_hash = ?hedge.tx_hash,
                                                    trade_net_pnl_usd = format!("{:+.4}", trade_net_pnl_usd),
                                                    daily_est_pnl_usd = format!("{:+.3}", engine.realized_daily_pnl_usd()),
                                                    "LIVE SNIPE + VERIFIED LIGHTER POSITION HEDGE COMPLETED"
                                                );
                                                let rec = json!({
                                                    "event": "live_snipe_hedged",
                                                    "ts_ms": now_ms(),
                                                    "coin": intent.entropy_coin,
                                                    "side": format!("{:?}", intent.ent_side),
                                                    "filled_sz": fill.filled_sz,
                                                    "lt_verified_filled_sz": hedge.verified_filled_size,
                                                    "fully_hedged": true,
                                                    "ent_avg_px": fill.avg_px,
                                                    "ent_oid": fill.oid,
                                                    "hl_rtt_ms": fill.rtt_ms,
                                                    "lt_touch_px": intent.lighter_hedge_touch_px,
                                                    "lt_avg_fill_px": hedge.avg_fill_px,
                                                    "lt_realized_fee_bps": hedge.realized_taker_fee_bps,
                                                    "lt_limit_px": hedge.limit_px,
                                                    "lt_rtt_ms": hedge.rtt_ms,
                                                    "lt_attempts": hedge.attempts,
                                                    "lt_tx_hash": hedge.tx_hash,
                                                    "res_edge_bps": intent.res_edge_bps,
                                                    "exec_touch_edge_bps": intent.exec_touch_edge_bps,
                                                    "ema_basis_bps": intent.ema_basis_bps,
                                                    "ret_1s_bps": intent.signed_ret_1s_bps,
                                                    "trade_net_pnl_usd": trade_net_pnl_usd,
                                                });
                                                let _ = writeln!(audit_file, "{rec}");
                                                let _ = audit_file.flush();
                                            }
                                            other => {
                                                let (hedged_sz, err_summary, lt_tx_hash, lt_attempts) =
                                                    match other {
                                                        Ok(partial) => (
                                                            partial.verified_filled_size,
                                                            format!(
                                                                "incomplete Lighter hedge after {} attempts: filled {:.6}/{:.6}",
                                                                partial.attempts,
                                                                partial.verified_filled_size,
                                                                fill.filled_sz
                                                            ),
                                                            partial.tx_hash,
                                                            partial.attempts,
                                                        ),
                                                        Err(e) => (0.0, e.to_string(), None, 0),
                                                    };
                                                if hedged_sz > 0.0 {
                                                    engine.record_leg_fills(
                                                        &intent.entropy_coin,
                                                        0.0,
                                                        sign_mult * hedged_sz,
                                                    );
                                                }
                                                let unhedged_rem_sz =
                                                    (fill.filled_sz - hedged_sz).max(0.0);
                                                let mut unwound_sz = 0.0_f64;
                                                let mut unwind_avg_px = None;

                                                // 自动紧急自平保护：立即在 Entropy 发送反向 reduce_only IOC 消除裸露残仓！
                                                if cfg.emergency_unwind_on_hedge_fail
                                                    && unhedged_rem_sz > 1e-8
                                                {
                                                    let unwind_px = match hedge_side {
                                                        Side::Buy => fill.avg_px * 1.006,  // +60 bps reduce_only 平空
                                                        Side::Sell => fill.avg_px * 0.994, // -60 bps reduce_only 平多
                                                    };
                                                    match hl_exec
                                                        .place_ioc_order(
                                                            &intent.entropy_coin,
                                                            hedge_side,
                                                            unwind_px,
                                                            unhedged_rem_sz,
                                                            true,
                                                        )
                                                        .await
                                                    {
                                                        Ok(uf) if uf.filled_sz > 0.0 => {
                                                            unwound_sz = uf.filled_sz;
                                                            unwind_avg_px = Some(uf.avg_px);
                                                            let unwind_ent_signed =
                                                                sign_mult * uf.filled_sz;
                                                            engine.record_leg_fills(
                                                                &intent.entropy_coin,
                                                                unwind_ent_signed,
                                                                0.0,
                                                            );
                                                            let unwind_pnl = match intent.ent_side {
                                                                Side::Buy => {
                                                                    (uf.avg_px - fill.avg_px)
                                                                        * uf.filled_sz
                                                                }
                                                                Side::Sell => {
                                                                    (fill.avg_px - uf.avg_px)
                                                                        * uf.filled_sz
                                                                }
                                                            } - (fill.avg_px + uf.avg_px)
                                                                * uf.filled_sz
                                                                * (cfg.max_allowed_taker_fee_bps
                                                                    / 10_000.0);
                                                            engine.record_realized_pnl(unwind_pnl);
                                                            warn!(
                                                                coin = %intent.entropy_coin,
                                                                unwound_sz,
                                                                unwind_avg_px = uf.avg_px,
                                                                unwind_pnl_usd = format!("{:+.4}", unwind_pnl),
                                                                remaining_unhedged_usd = format!("{:.2}", engine.total_unhedged_usd()),
                                                                "EMERGENCY ENTROPY REDUCE_ONLY UNWIND EXECUTED AFTER INCOMPLETE LIGHTER HEDGE"
                                                            );
                                                        }
                                                        Ok(miss) => {
                                                            error!(
                                                                coin = %intent.entropy_coin,
                                                                status = %miss.raw_status,
                                                                "emergency Entropy reduce_only unwind missed (0 fill)!"
                                                            );
                                                        }
                                                        Err(ue) => {
                                                            error!(
                                                                error = %ue,
                                                                coin = %intent.entropy_coin,
                                                                "emergency Entropy reduce_only unwind submission failed!"
                                                            );
                                                        }
                                                    }
                                                }

                                                error!(
                                                    reason = %err_summary,
                                                    coin = %intent.entropy_coin,
                                                    hl_filled_sz = fill.filled_sz,
                                                    lt_verified_hedged_sz = hedged_sz,
                                                    ent_emergency_unwound_sz = unwound_sz,
                                                    residual_unhedged_usd = format!("{:.2}", engine.total_unhedged_usd()),
                                                    "LIGHTER HEDGE INCOMPLETE OR UNWOUND; verified net exposure updated"
                                                );
                                                let rec = json!({
                                                    "event": "critical_unhedged_or_unwound_leg",
                                                    "ts_ms": now_ms(),
                                                    "coin": intent.entropy_coin,
                                                    "ent_side": format!("{:?}", intent.ent_side),
                                                    "hl_filled_sz": fill.filled_sz,
                                                    "ent_avg_px": fill.avg_px,
                                                    "lt_verified_hedged_sz": hedged_sz,
                                                    "lt_attempts": lt_attempts,
                                                    "lt_tx_hash": lt_tx_hash,
                                                    "ent_emergency_unwound_sz": unwound_sz,
                                                    "ent_unwind_avg_px": unwind_avg_px,
                                                    "residual_unhedged_usd": engine.total_unhedged_usd(),
                                                    "error": err_summary,
                                                });
                                                let _ = writeln!(audit_file, "{rec}");
                                                let _ = audit_file.flush();
                                            }
                                        }
                                    }
                                    Ok(miss) => {
                                        info!(
                                            coin = %intent.entropy_coin,
                                            side = ?intent.ent_side,
                                            hl_rtt_ms = format!("{:.1}", miss.rtt_ms),
                                            status = %miss.raw_status,
                                            "Entropy IOC snipe missed stale quote (0 fill)"
                                        );
                                    }
                                    Err(e) => {
                                        warn!(
                                            error = %e,
                                            coin = %intent.entropy_coin,
                                            "Entropy IOC order submission error"
                                        );
                                    }
                                }

                                // 排空阻塞发单 (~750ms) 期间在通道里积压的旧 WS 行情帧（仅推进盘口/EMA 状态，绝不拿过期帧连续误开第 2 枪！）
                                drain_queued_feed_events(&mut rx, &mut engine, &target_ent_coins);

                                if engine.is_daily_halted() {
                                    error!(
                                        daily_pnl_usd = engine.realized_daily_pnl_usd(),
                                        limit_usd = cfg.daily_loss_limit_usd,
                                        "DAILY LOSS HARD CIRCUIT BREAKER TRIPPED; shutting down live_sniper"
                                    );
                                    let _ = audit_file.flush();
                                    return Ok(());
                                }
                            }
                            Err(RejectReason::DailyLossCircuitBreaker) => {
                                error!("daily loss circuit breaker active; exiting");
                                return Ok(());
                            }
                            Err(_) => {}
                        }
                    }
                }
            }
        }
    }
}

fn drain_queued_feed_events(
    rx: &mut mpsc::Receiver<MarketFeedEvent>,
    engine: &mut SniperStrategyEngine,
    target_ent_coins: &[String],
) {
    while let Ok(ev) = rx.try_recv() {
        match ev {
            MarketFeedEvent::EntropyBbo { coin, bbo } => {
                engine.on_entropy_bbo(&coin, bbo);
            }
            MarketFeedEvent::LighterBbo { coin, bbo } => {
                engine.ingest_lighter_bbo_passive(&coin, bbo);
            }
            MarketFeedEvent::GrowthModeRefresh { states } => {
                for (coin, enabled) in states {
                    engine.set_growth_mode(&coin, enabled);
                }
            }
            MarketFeedEvent::GrowthModePollFailed {
                consecutive_failures,
            } => {
                if consecutive_failures >= 3 {
                    for coin in target_ent_coins {
                        engine.set_growth_mode(coin, false);
                    }
                }
            }
            MarketFeedEvent::CrossVenuePositionSync { positions } => {
                for (coin, hl_sz, lt_sz, ref_px) in positions {
                    engine.set_authoritative_positions(&coin, hl_sz, lt_sz, ref_px);
                }
            }
        }
    }
}

async fn fetch_cross_venue_positions(
    hl_exec: &HlHip3Executor,
    lt_exec: &LighterHedgeExecutor,
    cfg: &LiveSniperConfig,
) -> Result<(f64, f64, i32, Vec<(String, f64, f64, f64)>)> {
    let hl_snap = hl_exec.fetch_hip3_account_snapshot(None).await?;
    let lt_snap = lt_exec.fetch_account_snapshot().await?;
    let mut out = Vec::with_capacity(cfg.pairs.len());

    for pair in &cfg.pairs {
        let hl_sz = hl_snap.signed_position(&pair.entropy_coin);
        let lt_sz = lt_snap.signed_position(&pair.lighter_symbol);
        let ref_px = hl_snap
            .positions
            .get(&pair.entropy_coin)
            .filter(|p| p.signed_szi.abs() > 1e-12 && p.position_value_usd > 0.0)
            .map(|p| p.position_value_usd / p.signed_szi.abs())
            .or_else(|| {
                lt_snap
                    .positions
                    .get(&pair.lighter_symbol)
                    .filter(|p| p.signed_position.abs() > 1e-12 && p.position_value_usd > 0.0)
                    .map(|p| p.position_value_usd / p.signed_position.abs())
            })
            .or_else(|| {
                hl_snap
                    .positions
                    .get(&pair.entropy_coin)
                    .map(|p| p.entry_px)
                    .filter(|&px| px > 0.0)
            })
            .unwrap_or(0.0);
        out.push((pair.entropy_coin.clone(), hl_sz, lt_sz, ref_px));
    }

    Ok((
        hl_snap.account_value_usd,
        lt_snap.available_balance_usd,
        lt_snap.account_type,
        out,
    ))
}

async fn run_position_reconcile_watchdog(
    hl_exec: Arc<HlHip3Executor>,
    lt_exec: Arc<LighterHedgeExecutor>,
    cfg: LiveSniperConfig,
    tx: mpsc::Sender<MarketFeedEvent>,
) {
    let mut ticker = tokio::time::interval(Duration::from_secs(60));
    ticker.tick().await;
    loop {
        ticker.tick().await;
        match fetch_cross_venue_positions(&hl_exec, &lt_exec, &cfg).await {
            Ok((_, _, _, positions)) => {
                let _ = tx
                    .send(MarketFeedEvent::CrossVenuePositionSync { positions })
                    .await;
            }
            Err(e) => {
                warn!(
                    error = %e,
                    "60s cross-venue position reconciliation poll failed"
                );
            }
        }
    }
}

async fn run_probe_positions(cfg: &LiveSniperConfig) -> Result<()> {
    let hl_exec = HlHip3Executor::new(&cfg.hl_rest_base, HIP3_DEX_NAME, None)?;
    let lt_exec = LighterHedgeExecutor::new(&cfg.lighter_rest_base, None)?;
    let (hl_val, lt_avail, lt_acct_type, rows) =
        fetch_cross_venue_positions(&hl_exec, &lt_exec, cfg).await?;

    println!("=== CROSS-VENUE POSITION & COLLATERAL REPORT ===");
    println!(
        "Hyperliquid (dex='io') Account Value : ${:.4}",
        hl_val
    );
    println!(
        "Lighter Available Balance            : ${:.4} (account_type={} [0=Standard 0-fee, 1=Premium ~2.8bps])",
        lt_avail, lt_acct_type
    );
    let mut total_unhedged_usd = 0.0_f64;
    for (coin, hl_sz, lt_sz, ref_px) in rows {
        let net_sz = hl_sz + lt_sz;
        let unhedged_usd = net_sz.abs() * ref_px;
        total_unhedged_usd += unhedged_usd;
        println!(
            "  {:10} | HL szi: {:+10.4} | Lighter pos: {:+10.4} | Net unhedged: {:+10.4} (~${:.2})",
            coin, hl_sz, lt_sz, net_sz, unhedged_usd
        );
    }
    let status = if total_unhedged_usd <= cfg.max_unhedged_usd {
        "CLEAN (READY FOR LIVE)"
    } else {
        "WARNING: UNHEDGED EXPOSURE EXCEEDS MAX_UNHEDGED_USD — FLATTEN BEFORE NEW SNIPES"
    };
    println!(
        "Total Unhedged Exposure              : ${:.2} (threshold <= ${:.2}) -> {}",
        total_unhedged_usd, cfg.max_unhedged_usd, status
    );
    Ok(())
}

async fn run_probe_meta_only(cfg: &LiveSniperConfig) -> Result<()> {
    let hl_exec = HlHip3Executor::new(&cfg.hl_rest_base, HIP3_DEX_NAME, None)?;
    let mut lt_exec = LighterHedgeExecutor::new(&cfg.lighter_rest_base, None)?;

    let hip3 = hl_exec.refresh_hip3_metadata().await?;
    let lt = lt_exec.refresh_markets().await?;

    for pair in &cfg.pairs {
        let h = hip3
            .get(&pair.entropy_coin)
            .with_context(|| format!("missing {} in HIP-3 meta", pair.entropy_coin))?;
        let l = lt
            .get(&pair.lighter_symbol)
            .with_context(|| format!("missing {} in Lighter details", pair.lighter_symbol))?;
        println!(
            "[META OK] {} -> asset_id={} (dex_idx={}, meta_idx={}, szDecimals={}, growthMode={} [{}]) | Lighter {} -> market_id={} (szDec={}, pxDec={})",
            pair.entropy_coin,
            h.asset_id,
            h.perp_dex_index,
            h.index_in_meta,
            h.sz_decimals,
            h.growth_mode_enabled,
            h.raw_growth_mode,
            pair.lighter_symbol,
            l.market_id,
            l.size_decimals,
            l.price_decimals
        );
    }
    Ok(())
}

/// 上线实盘循环前的强制首单验费门槛 (`--probe-fee-once`)
async fn run_probe_fee_once(cfg: &LiveSniperConfig, cli: &Cli) -> Result<()> {
    ensure!(
        cli.probe_notional_usd >= 11.0 && cli.probe_notional_usd <= 25.0,
        "--probe-notional-usd must be between $11 and $25 for safe fee probing"
    );
    ensure!(
        !cfg.dry_run && cli.confirm_live,
        "--probe-fee-once sends a real minimum-notional IOC order; set DRY_RUN=false, LIVE_TRADING_ARMED=I_ACCEPT_LIVE_RISK, and --confirm-live"
    );
    cfg.verify_live_double_authorization(cli.confirm_live)?;

    let signer = HlL1Signer::from_env(cfg.hl_is_mainnet)?;
    let hl_exec = HlHip3Executor::new(&cfg.hl_rest_base, HIP3_DEX_NAME, Some(signer))?;
    let hip3_map = hl_exec.refresh_hip3_metadata().await?;
    let meta = hip3_map
        .get(&cli.probe_symbol)
        .with_context(|| format!("probe symbol '{}' not found in meta(dex='io')", cli.probe_symbol))?;

    info!(
        coin = %meta.coin,
        asset_id = meta.asset_id,
        growth_mode = meta.growth_mode_enabled,
        raw_growth_mode = %meta.raw_growth_mode,
        "loaded HIP-3 metadata for fee probe"
    );
    ensure!(
        meta.growth_mode_enabled,
        "NO-GO BEFORE ORDER: meta(dex='io') reports growthMode={} for {}",
        meta.raw_growth_mode,
        meta.coin
    );

    // 拉取当前盘口顶档价
    let http = Client::builder().timeout(Duration::from_secs(6)).build()?;
    let book_raw: Value = http
        .post(format!("{}/info", cfg.hl_rest_base))
        .json(&json!({ "type": "l2Book", "coin": cli.probe_symbol }))
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    let best_bid = parse_num(book_raw.pointer("/levels/0/0/px"))
        .context("missing best bid on Entropy l2Book")?;
    let best_ask = parse_num(book_raw.pointer("/levels/1/0/px"))
        .context("missing best ask on Entropy l2Book")?;
    ensure!(best_bid > 0.0 && best_ask > best_bid, "invalid Entropy BBO");

    let start_ms = now_ms().saturating_sub(2_000);
    let raw_sz = cli.probe_notional_usd / best_ask;
    let buy_limit = best_ask * 1.003; // +30 bps IOC 确保首单成交测费

    info!(
        coin = %cli.probe_symbol,
        best_bid,
        best_ask,
        raw_sz,
        notional_usd = cli.probe_notional_usd,
        "submitting probe Taker IOC BUY order"
    );
    let fill = hl_exec
        .place_ioc_order(&cli.probe_symbol, Side::Buy, buy_limit, raw_sz, false)
        .await?;
    ensure!(
        fill.filled_sz > 0.0,
        "probe IOC order did not fill (status={}); retry when top-of-book liquidity is steady",
        fill.raw_status
    );

    // 立即消除探针敞口：可选走 Lighter FFI IOC 对冲，或直接在 Entropy reduce_only IOC 平掉
    if cli.probe_hedge_lighter {
        let lt_sym = cli
            .probe_symbol
            .strip_prefix("io:")
            .unwrap_or(&cli.probe_symbol);
        let mut lt_exec = LighterHedgeExecutor::from_env_if_live(&cfg.lighter_rest_base, false)?;
        lt_exec.refresh_markets().await?;
        lt_exec.sync_nonce().await?;
        let hedge = lt_exec
            .hedge_ioc_with_retry(lt_sym, Side::Sell, fill.filled_sz, best_bid, 25.0, 3)
            .await?;
        info!(
            lt_rtt_ms = hedge.rtt_ms,
            lt_tx_hash = ?hedge.tx_hash,
            "probe position hedged via Lighter FFI IOC"
        );
    } else {
        let flat_limit = best_bid * 0.995;
        let flat = hl_exec
            .place_ioc_order(&cli.probe_symbol, Side::Sell, flat_limit, fill.filled_sz, true)
            .await?;
        info!(
            flattened_sz = flat.filled_sz,
            flat_avg_px = flat.avg_px,
            "probe position flattened via Entropy reduce_only IOC"
        );
    }

    // 留 800ms 供索引落库后拉取 userFillsByTime 精确核对扣费
    tokio::time::sleep(Duration::from_millis(800)).await;
    let report = hl_exec
        .fetch_recent_fill_fee(&cli.probe_symbol, fill.oid, start_ms)
        .await?;

    let verdict = if report.realized_fee_bps <= cfg.max_allowed_taker_fee_bps {
        "GO (Growth Mode ~0.9 bps fee tier verified)"
    } else {
        "NO-GO (Realized fee exceeds Growth Mode threshold — DO NOT START LIVE LOOP)"
    };

    println!(
        "=== FEE PROBE REPORT ===\ncoin: {}\noid: {:?}\nfilled_sz: {}\navg_px: {}\nnotional_usd: {:.4}\nfee_usd: {:.6} {}\nrealized_fee_bps: {:.4} bps (threshold <= {:.2} bps)\nVERDICT: {}",
        report.coin,
        report.oid,
        report.filled_sz,
        report.avg_px,
        report.notional_usd,
        report.fee_usd,
        report.fee_token,
        report.realized_fee_bps,
        cfg.max_allowed_taker_fee_bps,
        verdict
    );

    if report.realized_fee_bps > cfg.max_allowed_taker_fee_bps {
        bail!(
            "FEE PROBE NO-GO: realized_fee_bps={:.4} > {:.2} bps",
            report.realized_fee_bps,
            cfg.max_allowed_taker_fee_bps
        );
    }
    Ok(())
}

async fn run_growth_mode_watchdog(
    hl_exec: Arc<HlHip3Executor>,
    coins: Vec<String>,
    tx: mpsc::Sender<MarketFeedEvent>,
) {
    let mut ticker = tokio::time::interval(Duration::from_secs(60));
    ticker.tick().await; // 首帧已在启动时同步
    let mut consecutive_failures = 0_u32;

    loop {
        ticker.tick().await;
        match hl_exec.refresh_hip3_metadata().await {
            Ok(map) => {
                consecutive_failures = 0;
                let mut states = HashMap::new();
                for c in &coins {
                    let enabled = map.get(c).map(|m| m.growth_mode_enabled).unwrap_or(false);
                    states.insert(c.clone(), enabled);
                }
                let _ = tx.send(MarketFeedEvent::GrowthModeRefresh { states }).await;
            }
            Err(e) => {
                consecutive_failures = consecutive_failures.saturating_add(1);
                warn!(
                    error = %e,
                    consecutive_failures,
                    "60s Growth Mode watchdog meta(dex='io') poll failed"
                );
                let _ = tx
                    .send(MarketFeedEvent::GrowthModePollFailed {
                        consecutive_failures,
                    })
                    .await;
            }
        }
    }
}

async fn run_hl_bbo_ws(
    ws_url: String,
    coins: Vec<String>,
    tx: mpsc::Sender<MarketFeedEvent>,
) {
    loop {
        match connect_async(&ws_url).await {
            Ok((mut ws, _)) => {
                info!(coins = ?coins, "Hyperliquid WS connected; subscribing to bbo channel");
                let mut sub_ok = true;
                for coin in &coins {
                    let sub = json!({
                        "method": "subscribe",
                        "subscription": { "type": "bbo", "coin": coin }
                    });
                    if let Err(e) = ws.send(Message::Text(sub.to_string())).await {
                        warn!(coin = %coin, error = %e, "Hyperliquid WS bbo subscribe send failed; reconnecting");
                        sub_ok = false;
                        break;
                    }
                }
                if !sub_ok {
                    tokio::time::sleep(Duration::from_secs(2)).await;
                    continue;
                }

                let mut ping_tick = tokio::time::interval(Duration::from_secs(20));
                ping_tick.tick().await;
                let mut idle = Box::pin(tokio::time::sleep(Duration::from_secs(40)));

                loop {
                    tokio::select! {
                        _ = &mut idle => {
                            warn!("Hyperliquid WS idle timeout (40s); disconnecting for reconnect");
                            break;
                        }
                        _ = ping_tick.tick() => {
                            if let Err(e) = ws.send(Message::Text(r#"{"method":"ping"}"#.to_string())).await {
                                warn!(error = %e, "Hyperliquid WS ping send failed; reconnecting");
                                break;
                            }
                        }
                        msg = ws.next() => {
                            idle.as_mut().reset(tokio::time::Instant::now() + Duration::from_secs(40));
                            match msg {
                                Some(Ok(Message::Text(txt))) => {
                                    let Ok(v) = serde_json::from_str::<Value>(&txt) else { continue };
                                    let ch = v.get("channel").and_then(Value::as_str).unwrap_or("");
                                    if ch == "bbo" {
                                        if let Some((coin, bbo)) = parse_hl_bbo_frame(&v, now_ms()) {
                                            let _ = tx.try_send(MarketFeedEvent::EntropyBbo { coin, bbo });
                                        }
                                    } else if ch == "error" {
                                        warn!(frame = %v, "Hyperliquid WS returned error frame");
                                    }
                                }
                                Some(Ok(Message::Ping(p))) => {
                                    if let Err(e) = ws.send(Message::Pong(p)).await {
                                        warn!(error = %e, "Hyperliquid WS pong send failed; reconnecting");
                                        break;
                                    }
                                }
                                Some(Ok(Message::Close(frame))) => {
                                    warn!(?frame, "Hyperliquid WS closed by peer; reconnecting");
                                    break;
                                }
                                Some(Err(e)) => {
                                    warn!(error = %e, "Hyperliquid WS read error; reconnecting");
                                    break;
                                }
                                None => {
                                    warn!("Hyperliquid WS stream EOF; reconnecting");
                                    break;
                                }
                                _ => {}
                            }
                        }
                    }
                }
            }
            Err(e) => {
                warn!(error = %e, "Hyperliquid WS connect failed; retrying in 2s");
            }
        }
        tokio::time::sleep(Duration::from_secs(2)).await;
    }
}

fn parse_hl_bbo_frame(v: &Value, ts_ms: u64) -> Option<(String, VenueBbo)> {
    let data = v.get("data")?;
    let coin = data.get("coin")?.as_str()?.to_string();
    let arr = data.get("bbo")?.as_array()?;
    if arr.len() < 2 {
        return None;
    }
    let bid_px = parse_num(arr[0].get("px"))?;
    let bid_sz = parse_num(arr[0].get("sz")).unwrap_or(0.0);
    let ask_px = parse_num(arr[1].get("px"))?;
    let ask_sz = parse_num(arr[1].get("sz")).unwrap_or(0.0);
    let bbo = VenueBbo {
        bid_px,
        bid_sz,
        ask_px,
        ask_sz,
        ts_ms,
    };
    bbo.is_valid().then_some((coin, bbo))
}

async fn run_lighter_bbo_ws(
    ws_url: String,
    market_to_ent: HashMap<u32, String>,
    bbo_cache: Arc<RwLock<HashMap<String, VenueBbo>>>,
    tx: mpsc::Sender<MarketFeedEvent>,
) {
    loop {
        match connect_async(&ws_url).await {
            Ok((mut ws, _)) => {
                info!(markets = market_to_ent.len(), "Lighter WS connected; subscribing order_book channels");
                let mut books: HashMap<u32, LighterIncrementalBook> = HashMap::new();
                let mut sub_ok = true;
                for &mid in market_to_ent.keys() {
                    books.insert(mid, LighterIncrementalBook::default());
                    let sub = json!({
                        "type": "subscribe",
                        "channel": format!("order_book/{mid}")
                    });
                    if let Err(e) = ws.send(Message::Text(sub.to_string())).await {
                        warn!(market_id = mid, error = %e, "Lighter WS subscribe failed; reconnecting");
                        sub_ok = false;
                        break;
                    }
                }
                if !sub_ok {
                    tokio::time::sleep(Duration::from_secs(2)).await;
                    continue;
                }

                let mut ping_tick = tokio::time::interval(Duration::from_secs(30));
                ping_tick.tick().await;
                let mut idle = Box::pin(tokio::time::sleep(Duration::from_secs(40)));

                loop {
                    tokio::select! {
                        _ = &mut idle => {
                            warn!("Lighter WS idle timeout (40s); disconnecting for reconnect");
                            break;
                        }
                        _ = ping_tick.tick() => {
                            if let Err(e) = ws.send(Message::Text(r#"{"type":"ping"}"#.to_string())).await {
                                warn!(error = %e, "Lighter WS ping send failed; reconnecting");
                                break;
                            }
                        }
                        msg = ws.next() => {
                            idle.as_mut().reset(tokio::time::Instant::now() + Duration::from_secs(40));
                            match msg {
                                Some(Ok(Message::Text(txt))) => {
                                    let Ok(v) = serde_json::from_str::<Value>(&txt) else { continue };
                                    let mtype = v.get("type").and_then(Value::as_str).unwrap_or("");
                                    if mtype == "ping" {
                                        if let Err(e) = ws.send(Message::Text(r#"{"type":"pong"}"#.to_string())).await {
                                            warn!(error = %e, "Lighter WS app-pong send failed; reconnecting");
                                            break;
                                        }
                                        continue;
                                    }
                                    let ch = v.get("channel").and_then(Value::as_str).unwrap_or("");
                                    let Some(mid) = ch
                                        .strip_prefix("order_book:")
                                        .or_else(|| ch.strip_prefix("order_book/"))
                                        .and_then(|s| s.parse::<u32>().ok())
                                    else {
                                        continue;
                                    };
                                    let (Some(ent_coin), Some(book), Some(ob)) = (
                                        market_to_ent.get(&mid),
                                        books.get_mut(&mid),
                                        v.get("order_book"),
                                    ) else {
                                        continue;
                                    };

                                    if mtype == "subscribed/order_book" {
                                        if !book.apply_snapshot(ob) {
                                            warn!(coin = %ent_coin, market_id = mid, "Lighter snapshot missing valid nonce; resubscribing");
                                            let unsub = json!({"type": "unsubscribe", "channel": format!("order_book/{mid}")});
                                            let resub = json!({"type": "subscribe", "channel": format!("order_book/{mid}")});
                                            if ws.send(Message::Text(unsub.to_string())).await.is_err()
                                                || ws.send(Message::Text(resub.to_string())).await.is_err()
                                            {
                                                warn!(market_id = mid, "Lighter WS resubscribe failed; reconnecting");
                                                break;
                                            }
                                            continue;
                                        }
                                    } else if mtype == "update/order_book" {
                                        if !book.apply_delta(ob) {
                                            warn!(coin = %ent_coin, market_id = mid, "Lighter order_book begin_nonce gap detected; resubscribing");
                                            let unsub = json!({"type": "unsubscribe", "channel": format!("order_book/{mid}")});
                                            let resub = json!({"type": "subscribe", "channel": format!("order_book/{mid}")});
                                            if ws.send(Message::Text(unsub.to_string())).await.is_err()
                                                || ws.send(Message::Text(resub.to_string())).await.is_err()
                                            {
                                                warn!(market_id = mid, "Lighter WS resubscribe failed; reconnecting");
                                                break;
                                            }
                                            continue;
                                        }
                                    } else {
                                        continue;
                                    }

                                    let ts = now_ms();
                                    if let Some(bbo) = book.top_bbo(ts) {
                                        if let Ok(mut guard) = bbo_cache.write() {
                                            guard.insert(ent_coin.clone(), bbo);
                                        }
                                        let _ = tx.try_send(MarketFeedEvent::LighterBbo {
                                            coin: ent_coin.clone(),
                                            bbo,
                                        });
                                    }
                                }
                                Some(Ok(Message::Ping(p))) => {
                                    if let Err(e) = ws.send(Message::Pong(p)).await {
                                        warn!(error = %e, "Lighter WS pong send failed; reconnecting");
                                        break;
                                    }
                                }
                                Some(Ok(Message::Close(frame))) => {
                                    warn!(?frame, "Lighter WS closed by peer; reconnecting");
                                    break;
                                }
                                Some(Err(e)) => {
                                    warn!(error = %e, "Lighter WS read error; reconnecting");
                                    break;
                                }
                                None => {
                                    warn!("Lighter WS stream EOF; reconnecting");
                                    break;
                                }
                                _ => {}
                            }
                        }
                    }
                }
            }
            Err(e) => {
                warn!(error = %e, "Lighter WS connect failed; retrying in 2s");
            }
        }
        tokio::time::sleep(Duration::from_secs(2)).await;
    }
}

fn parse_num(v: Option<&Value>) -> Option<f64> {
    let val = v?;
    val.as_f64()
        .or_else(|| val.as_str().and_then(|s| s.parse::<f64>().ok()))
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

async fn shutdown_signal() {
    let ctrl_c = async {
        let _ = signal::ctrl_c().await;
    };
    #[cfg(unix)]
    let terminate = async {
        if let Ok(mut sig) = signal::unix::signal(signal::unix::SignalKind::terminate()) {
            sig.recv().await;
        }
    };
    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();

    tokio::select! {
        _ = ctrl_c => {}
        _ = terminate => {}
    }
}
