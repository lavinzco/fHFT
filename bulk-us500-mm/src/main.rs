mod config;
mod execution;
mod marketdata;
mod probe;
mod protocol;
mod risk;
mod strategy;
mod telemetry;

use anyhow::Result;
use chrono::Utc;
use clap::Parser;
use config::{
    is_us_market_close_hour_utc, is_us_market_open_hour_utc, AppConfig, Credentials,
    InventoryConfig, RefFeedSource, RiskConfig,
};
use execution::{
    bulk_exec::{redact_pubkey_in_text, summarize_response_redacted, BulkExecutor, LiveOrder},
    signer::BulkSigner,
};
use futures_util::{SinkExt, StreamExt};
use marketdata::{
    hl_ref::{spawn_hl_ref_task, HlBboSample},
    lighter_ref::{
        spawn_lighter_ref_task, LighterMomentumGuard, LighterMomentumState, RefBasisGuardTracker,
    },
    orderbook::{LocalOrderBook, TopOfBook, TradeFlowTracker},
};
use protocol::types::{
    is_l2_delta_snapshot_frame, BookPayload, FullAccountData, PublicTrade, WsCancelAllRejected,
    WsCancelOneRejected, WsFill, WsMarginUpdate, WsOrderUpdate, WsPositionUpdate,
};
use risk::guard::{FlattenLogRecord, RiskGuard, RiskVerdict};
use serde_json::{json, Value};
use std::collections::VecDeque;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use strategy::quote_engine::{
    compute_quotes_with_defense, DesiredQuote, HysteresisState, InventoryState, QuoteDefense,
    QuoteMode, RefBasisState, SideAction,
};
use telemetry::ledger::{DualLedger, FillMicroContext};
use tokio::signal;
use tokio_tungstenite::{connect_async, tungstenite::Message};

#[derive(Parser)]
struct Cli {
    #[arg(long, default_value = "config.toml")]
    config: PathBuf,
    /// 启动单次小额实盘探针：验证签名、延迟、OrderResponse 与 Account Stream
    #[arg(long)]
    probe_once: bool,
}

fn now_unix_ns() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos() as u64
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

/// 注册全局 panic hook：进程崩溃瞬间同步通过独立 HTTP 连接发送 REST cxa 防裸奔
fn install_panic_cancel_hook(rest_base: String, symbol: String, signer: Arc<BulkSigner>) {
    let default_hook = std::panic::take_hook();
    std::panic::set_hook(Box::new(move |info| {
        eprintln!(
            "FATAL PANIC DETECTED: {} -> sending emergency REST cancel_all",
            info
        );
        if let Ok(payload) = signer.sign_cancel_all(&symbol) {
            if let Ok(rt) = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
            {
                let url = format!("{}/order", rest_base.trim_end_matches('/'));
                let _ = rt.block_on(async {
                    let client = reqwest::Client::builder()
                        .timeout(Duration::from_secs(3))
                        .build()?;
                    let _ = client.post(&url).json(&payload).send().await;
                    Ok::<(), anyhow::Error>(())
                });
            }
        }
        default_hook(info);
    }));
}

fn log_flatten_record(rec: &FlattenLogRecord, phase: &'static str) {
    tracing::warn!(
        phase,
        reason = rec.reason,
        symbol = %rec.symbol,
        net_size = rec.net_size,
        mid = rec.mid,
        notional_usd = rec.notional_usd,
        hard_cap_usd = rec.hard_cap_usd,
        threshold_usd = rec.threshold_usd,
        elapsed_secs = rec.elapsed_secs,
        account_equity_usd = ?rec.account_equity_usd,
        snapshot_margin_notional_usd = ?rec.snapshot_margin_notional_usd,
        "inventory hard-cap reduce-only flatten active"
    );
}

/// Lighter 参考价变化。非 Lighter 源或通道关闭时永久挂起，不占用 select。
async fn wait_lighter_ref_change(
    rx: &mut Option<tokio::sync::watch::Receiver<Option<HlBboSample>>>,
    enabled: bool,
) -> Option<HlBboSample> {
    if !enabled {
        std::future::pending().await
    } else {
        match rx {
            Some(r) => {
                if r.changed().await.is_ok() {
                    *r.borrow_and_update()
                } else {
                    std::future::pending().await
                }
            }
            None => std::future::pending().await,
        }
    }
}

/// 退出 flatten、恢复双边报价前的权威 REST 对账闸门结果
#[derive(Debug, Clone, PartialEq, Eq)]
enum FlattenExitDecision {
    /// 对账成功、挂单未超限且重评仍为 Allow -> 允许清除 in_flatten_mode 并恢复双边
    ResumeNormal,
    /// 对账失败或挂单超限 -> 严禁恢复双边，保持 flatten / 暂停新挂
    Defer(&'static str),
    /// 对账后重评返回非 Allow 判决（如仍需减仓 / 冷却 / 硬熔断）
    Reevaluated(RiskVerdict),
}

/// 退出 flatten 恢复双边前的纯状态转移闸门（供主循环与单元测试共用）
#[allow(clippy::too_many_arguments)]
fn resolve_flatten_exit(
    reconcile_result: Result<&FullAccountData, &str>,
    symbol: &str,
    now: Instant,
    book: &LocalOrderBook,
    ref_basis: &RefBasisState,
    hour_start_equity: f64,
    day_start_equity: f64,
    exec: &mut BulkExecutor,
    inv: &mut InventoryState,
    guard: &mut RiskGuard,
    latest_equity: &mut f64,
) -> FlattenExitDecision {
    let acct = match reconcile_result {
        Ok(a) => a,
        Err(err_msg) => {
            tracing::warn!(
                error = err_msg,
                symbol,
                net_size = inv.net_size,
                "failed to reconcile fullAccount before exiting flatten; keeping flatten mode"
            );
            return FlattenExitDecision::Defer("post_flatten_reconcile_failed");
        }
    };

    exec.reconcile_open_orders(acct);
    *latest_equity = acct.margin.total_margin;
    sync_inventory(symbol, acct, inv, "post_flatten_reconcile");

    if exec.is_open_order_cap_exceeded() || exec.is_orders_unsynced() {
        tracing::warn!(
            symbol,
            local_live_orders = exec.live_orders.len(),
            exchange_open_orders = exec.observed_exchange_open_orders(),
            cap = exec.max_open_orders(),
            net_size = inv.net_size,
            "post-flatten REST reconcile found open orders over cap or unsynced; blocking normal resume"
        );
        return FlattenExitDecision::Defer("post_flatten_open_orders_unhealthy");
    }

    let refreshed_hourly_pnl = *latest_equity - hour_start_equity;
    let refreshed_daily_pnl = *latest_equity - day_start_equity;
    let reeval = guard.evaluate(
        now,
        book,
        inv,
        ref_basis,
        refreshed_hourly_pnl,
        refreshed_daily_pnl,
    );
    match reeval {
        RiskVerdict::Allow => {
            if let Some(tob) = book.top_of_book() {
                if !guard.is_below_soft_cap(&tob, inv) {
                    tracing::warn!(
                        symbol,
                        net_size = inv.net_size,
                        notional_usd = (inv.net_size * tob.mid_px).abs(),
                        "post-flatten REST reconcile still >= soft_cap_ratio; keeping flatten mode"
                    );
                    return FlattenExitDecision::Reevaluated(
                        RiskVerdict::ReduceOnlyFlatten("inventory_hard_cap_flattening"),
                    );
                }
            }
            FlattenExitDecision::ResumeNormal
        }
        other => FlattenExitDecision::Reevaluated(other),
    }
}

/// 同侧成交后冷却与连续被扫阶梯退避器：
/// 阻断 12-08 13:27 HKT 在同一价位连续 4 次原地补单喂给对手吸筹盘的行为。
#[derive(Debug, Default)]
struct PostFillSideGuard {
    buy_fills: VecDeque<Instant>,
    sell_fills: VecDeque<Instant>,
}

#[derive(Debug, Default)]
struct QuotePresenceStats {
    ticks_total: u64,
    two_sided_ticks: u64,
    one_sided_ticks: u64,
    zero_order_ticks: u64,
    spread_gated_ticks: u64,
    session_gated_ticks: u64,
    toxicity_paused_ticks: u64,
    cooldown_ticks: u64,
    unsynced_ticks: u64,
    throttled_ticks: u64,
    event_fast_cancels: u64,
    degraded_single_side: u64,
}

impl QuotePresenceStats {
    fn observe_resting(&mut self, live_orders: &std::collections::HashMap<String, LiveOrder>) {
        self.ticks_total += 1;
        let has_bid = live_orders.values().any(|o| o.is_buy);
        let has_ask = live_orders.values().any(|o| !o.is_buy);
        match (has_bid, has_ask) {
            (true, true) => self.two_sided_ticks += 1,
            (true, false) | (false, true) => self.one_sided_ticks += 1,
            (false, false) => self.zero_order_ticks += 1,
        }
    }

    fn flush_and_reset(&mut self, symbol: &str, net_size: f64, mid_px: f64, spread_bps: f64, live_orders: usize) {
        if self.ticks_total == 0 {
            return;
        }
        let two_sided_pct = (self.two_sided_ticks as f64 * 100.0) / (self.ticks_total as f64);
        tracing::info!(
            symbol,
            ticks_total = self.ticks_total,
            two_sided_ticks = self.two_sided_ticks,
            two_sided_pct = format!("{two_sided_pct:.1}"),
            one_sided_ticks = self.one_sided_ticks,
            zero_order_ticks = self.zero_order_ticks,
            spread_gated_ticks = self.spread_gated_ticks,
            session_gated_ticks = self.session_gated_ticks,
            toxicity_paused_ticks = self.toxicity_paused_ticks,
            cooldown_ticks = self.cooldown_ticks,
            unsynced_ticks = self.unsynced_ticks,
            throttled_ticks = self.throttled_ticks,
            event_fast_cancels = self.event_fast_cancels,
            degraded_single_side = self.degraded_single_side,
            live_orders_now = live_orders,
            net_size,
            notional_usd = (net_size * mid_px).abs(),
            spread_bps,
            "quote presence 60s summary"
        );
        *self = Self::default();
    }
}

/// 传给 WS Fill 处理器的瞬时微观结构快照（用于 Phase 1 8 维 Markout 归因埋点）
#[derive(Debug, Clone, Copy, Default)]
struct FillTelemetrySnapshot {
    ref_basis: RefBasisState,
    momentum_state: LighterMomentumState,
    lighter_active: bool,
    obi_levels: usize,
    last_throttled_at: Option<Instant>,
}

/// 0ms WS 事件驱动防御快撤决策
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum EventDefenseDecision {
    None,
    CancelAll(&'static str),
    CancelSides {
        cancel_bid: Option<&'static str>,
        cancel_ask: Option<&'static str>,
    },
}

/// 在 BULK WS `l2Delta`/`l2Snapshot`/`trades` 帧到达瞬间（0ms，不再等待 250ms quote_tick）评估紧急防御快撤：
/// 1. 局部 1s 振幅 >= vol_jump_halt_bps -> 立即全撤；
/// 2. 挂单因外部买一/卖一撤退而裸露超过 0.08 bps（豁免主动 1-tick 减仓插队单）-> 单侧快撤；
/// 3. 2s 成交流净扫盘 >= trade_sweep_pause_notional_usd -> 单侧快撤毒侧；
/// 4. 极端单边盘口失衡 |OBI| >= max(obi_pause_trigger, 0.92) 且该侧非减仓侧 -> 单侧快撤。
#[allow(clippy::too_many_arguments)]
fn evaluate_event_driven_defense(
    now: Instant,
    book: &LocalOrderBook,
    exec: &BulkExecutor,
    trade_flow: &mut TradeFlowTracker,
    inv: &InventoryState,
    r_cfg: &RiskConfig,
    tick_size: f64,
    last_bid_cancel: Option<Instant>,
    last_ask_cancel: Option<Instant>,
) -> EventDefenseDecision {
    if exec.live_orders.is_empty() || !book.is_initialized() {
        return EventDefenseDecision::None;
    }

    // 1. 剧烈中价跳变：立即全撤
    let jump_bps = book.max_jump_bps(now, Duration::from_millis(r_cfg.vol_jump_window_ms));
    if r_cfg.vol_jump_halt_bps > 0.0 && jump_bps >= r_cfg.vol_jump_halt_bps {
        return EventDefenseDecision::CancelAll("event_vol_jump_fast_cancel");
    }

    const EVENT_CANCEL_COOLDOWN: Duration = Duration::from_millis(300);
    let naked_expose_trigger_bps = if r_cfg.event_naked_expose_bps.is_finite()
        && r_cfg.event_naked_expose_bps > 0.0
    {
        r_cfg.event_naked_expose_bps
    } else {
        0.22
    };
    let bid_cd_ok = last_bid_cancel
        .map(|t| now.saturating_duration_since(t) >= EVENT_CANCEL_COOLDOWN)
        .unwrap_or(true);
    let ask_cd_ok = last_ask_cancel
        .map(|t| now.saturating_duration_since(t) >= EVENT_CANCEL_COOLDOWN)
        .unwrap_or(true);

    let has_bid = exec.live_orders.values().any(|o| o.is_buy);
    let has_ask = exec.live_orders.values().any(|o| !o.is_buy);
    let mut cancel_bid: Option<&'static str> = None;
    let mut cancel_ask: Option<&'static str> = None;

    // 2. 挂单裸露检测（严格剔除自有单后比对外部 BBO，豁免主动 1-tick 减仓插队且仍紧贴外部顶档 1.5 ticks 内的减仓单）
    if let Some(ext_tob) = book.top_of_book_excluding(
        exec.live_orders
            .values()
            .map(|o| (o.is_buy, o.price, o.remaining_abs_sz)),
    ) {
        if ext_tob.mid_px > 0.0 {
            let safe_tick = if tick_size.is_finite() && tick_size > 0.0 {
                tick_size
            } else {
                0.001
            };
            for o in exec.live_orders.values() {
                if o.is_buy && bid_cd_ok && cancel_bid.is_none() {
                    let lead_px = o.price - ext_tob.bid_px;
                    let lead_bps = (lead_px / ext_tob.mid_px) * 10_000.0;
                    let is_intentional_1tick_reduce = inv.net_size < -1e-12
                        && exec
                            .order_meta_for_order(&o.oid)
                            .map(|m| m.was_1tick_improved)
                            .unwrap_or(false)
                        && lead_px <= safe_tick * 1.5;
                    if lead_bps > naked_expose_trigger_bps && !is_intentional_1tick_reduce {
                        cancel_bid = Some("event_naked_bid_exposed");
                    }
                } else if !o.is_buy && ask_cd_ok && cancel_ask.is_none() {
                    let lead_px = ext_tob.ask_px - o.price;
                    let lead_bps = (lead_px / ext_tob.mid_px) * 10_000.0;
                    let is_intentional_1tick_reduce = inv.net_size > 1e-12
                        && exec
                            .order_meta_for_order(&o.oid)
                            .map(|m| m.was_1tick_improved)
                            .unwrap_or(false)
                        && lead_px <= safe_tick * 1.5;
                    if lead_bps > naked_expose_trigger_bps && !is_intentional_1tick_reduce {
                        cancel_ask = Some("event_naked_ask_exposed");
                    }
                }
            }
        }
    }

    // 3. 2s 成交流扫盘爆破检测
    let tf = trade_flow.evaluate(now);
    if r_cfg.trade_sweep_pause_notional_usd > 0.0 {
        if has_ask
            && ask_cd_ok
            && cancel_ask.is_none()
            && tf.burst_net_usd >= r_cfg.trade_sweep_pause_notional_usd
        {
            cancel_ask = Some("event_trade_sweep_up");
        }
        if has_bid
            && bid_cd_ok
            && cancel_bid.is_none()
            && tf.burst_net_usd <= -r_cfg.trade_sweep_pause_notional_usd
        {
            cancel_bid = Some("event_trade_sweep_down");
        }
    }

    // 4. 极端外部盘口失衡（|OBI| >= 0.92）仅撤非减仓侧，防止被扫穿
    let obi_trigger = r_cfg.obi_pause_trigger.max(0.92);
    let obi = book.weighted_obi_excluding(
        r_cfg.obi_levels,
        exec.live_orders
            .values()
            .map(|o| (o.is_buy, o.price, o.remaining_abs_sz)),
    );
    if has_ask && ask_cd_ok && cancel_ask.is_none() && obi >= obi_trigger && inv.net_size <= 1e-12 {
        cancel_ask = Some("event_extreme_obi_ask");
    }
    if has_bid && bid_cd_ok && cancel_bid.is_none() && obi <= -obi_trigger && inv.net_size >= -1e-12 {
        cancel_bid = Some("event_extreme_obi_bid");
    }

    if cancel_bid.is_some() || cancel_ask.is_some() {
        EventDefenseDecision::CancelSides {
            cancel_bid,
            cancel_ask,
        }
    } else {
        EventDefenseDecision::None
    }
}

/// 当双边均需 Replace（共 4 actions）但 `quote_bucket` 令牌仅够单边（例如 2.0–3.9 tokens）时，
/// 按优先级挑选更紧急的一侧先执行，避免全批被限流丢弃导致裸露单或减仓单卡死：
/// Tier 3：本侧存在裸露超前挂单且正在向安全价位回退；
/// Tier 2：本侧为减仓侧，或本侧当前空挂需回场；
/// Tier 1：常规价格微调，按偏离当前挂单的 bps 幅度大者优先。
#[allow(clippy::too_many_arguments)]
fn select_degraded_side_for_throttle(
    avail_tokens: f64,
    bid_cost: usize,
    ask_cost: usize,
    bid_quotes: &[DesiredQuote],
    ask_quotes: &[DesiredQuote],
    tob: &TopOfBook,
    inv: &InventoryState,
    live_orders: &std::collections::HashMap<String, LiveOrder>,
    tick_size: f64,
) -> Option<bool> {
    let bid_ok = bid_cost > 0 && avail_tokens >= bid_cost as f64;
    let ask_ok = ask_cost > 0 && avail_tokens >= ask_cost as f64;
    if !bid_ok && !ask_ok {
        return None;
    }
    if bid_ok && !ask_ok {
        return Some(true);
    }
    if ask_ok && !bid_ok {
        return Some(false);
    }

    let safe_tick = if tick_size.is_finite() && tick_size > 0.0 {
        tick_size
    } else {
        0.001
    };
    let mid = tob.mid_px.max(1e-9);

    let resting_bid = live_orders
        .values()
        .filter(|o| o.is_buy)
        .map(|o| o.price)
        .reduce(f64::max);
    let resting_ask = live_orders
        .values()
        .filter(|o| !o.is_buy)
        .map(|o| o.price)
        .reduce(f64::min);

    let target_bid = bid_quotes.first().map(|q| q.price);
    let target_ask = ask_quotes.first().map(|q| q.price);

    let bid_naked_retreat = match (resting_bid, target_bid) {
        (Some(rest), Some(tgt)) => rest > tob.bid_px + 0.5 * safe_tick && tgt < rest,
        _ => false,
    };
    let ask_naked_retreat = match (resting_ask, target_ask) {
        (Some(rest), Some(tgt)) => rest < tob.ask_px - 0.5 * safe_tick && tgt > rest,
        _ => false,
    };

    let bid_tier: u8 = if bid_naked_retreat {
        3
    } else if inv.net_size < -1e-12 || resting_bid.is_none() {
        2
    } else {
        1
    };
    let ask_tier: u8 = if ask_naked_retreat {
        3
    } else if inv.net_size > 1e-12 || resting_ask.is_none() {
        2
    } else {
        1
    };

    if bid_tier != ask_tier {
        return Some(bid_tier > ask_tier);
    }

    let bid_diff_bps = match (resting_bid, target_bid) {
        (Some(rest), Some(tgt)) => ((tgt - rest).abs() / mid) * 10_000.0,
        (None, Some(_)) => 100.0,
        _ => 0.0,
    };
    let ask_diff_bps = match (resting_ask, target_ask) {
        (Some(rest), Some(tgt)) => ((tgt - rest).abs() / mid) * 10_000.0,
        (None, Some(_)) => 100.0,
        _ => 0.0,
    };
    Some(bid_diff_bps >= ask_diff_bps)
}

#[derive(Debug, Clone, Copy, Default)]
struct LocalMicroDefense {
    pause_bid: bool,
    pause_ask: bool,
    extra_bid_edge_bps: f64,
    extra_ask_edge_bps: f64,
}

impl PostFillSideGuard {
    fn clear(&mut self) {
        self.buy_fills.clear();
        self.sell_fills.clear();
    }

    fn record_fill(&mut self, is_buy: bool, now: Instant) {
        if is_buy {
            self.buy_fills.push_back(now);
            // 对侧成交代表健康的双边做市往返（BUY <-> SELL ping-pong），立即清零对侧单边连击计数以全速吃返佣！
            self.sell_fills.clear();
        } else {
            self.sell_fills.push_back(now);
            self.buy_fills.clear();
        }
    }

    fn evaluate(&mut self, now: Instant, i_cfg: &InventoryConfig) -> LocalMicroDefense {
        let win = Duration::from_secs(i_cfg.post_fill_window_secs.max(1));
        let cd = Duration::from_millis(i_cfg.post_fill_same_side_cooldown_ms);
        let cutoff = now.checked_sub(win).unwrap_or(now);

        while let Some(&t) = self.buy_fills.front() {
            if t < cutoff {
                self.buy_fills.pop_front();
            } else {
                break;
            }
        }
        while let Some(&t) = self.sell_fills.front() {
            if t < cutoff {
                self.sell_fills.pop_front();
            } else {
                break;
            }
        }

        let pause_bid = cd > Duration::ZERO
            && self
                .buy_fills
                .back()
                .map(|t| now.saturating_duration_since(*t) < cd)
                .unwrap_or(false);
        let pause_ask = cd > Duration::ZERO
            && self
                .sell_fills
                .back()
                .map(|t| now.saturating_duration_since(*t) < cd)
                .unwrap_or(false);

        let step = i_cfg.post_fill_step_back_bps.max(0.0);
        let cap = i_cfg.post_fill_max_step_back_bps.max(0.0);
        // 首笔正常成交在 1.2s 微冷却后仍以 0.00 bps 回到 L1 队首保证成交率；
        // 仅在同一方向 20s 内未发生对侧平仓、连续挨第 2/3/4 枪（如 13:27 单边吸筹盘）时才阶梯外退 +0.25 / +0.50 / +0.75 bps！
        let buy_streak = self.buy_fills.len().saturating_sub(1);
        let sell_streak = self.sell_fills.len().saturating_sub(1);
        let extra_bid = ((buy_streak as f64) * step).min(cap);
        let extra_ask = ((sell_streak as f64) * step).min(cap);

        LocalMicroDefense {
            pause_bid,
            pause_ask,
            extra_bid_edge_bps: extra_bid,
            extra_ask_edge_bps: extra_ask,
        }
    }
}

/// 综合评估 BULK 原生盘口前 N 档失衡（OBI）、1s 渐进波动率加宽、Lee-Ready 成交流毒性与同侧成交退避
fn evaluate_local_microstructure_defense(
    now: Instant,
    book: &LocalOrderBook,
    live_orders: &std::collections::HashMap<String, LiveOrder>,
    trade_flow: &mut TradeFlowTracker,
    post_fill: &mut PostFillSideGuard,
    r_cfg: &RiskConfig,
    i_cfg: &InventoryConfig,
) -> LocalMicroDefense {
    let pf = post_fill.evaluate(now, i_cfg);
    let tf = trade_flow.evaluate(now);

    // 1. 前 N 档外部盘口失衡 OBI ∈ [-1, 1]
    let obi = book.weighted_obi_excluding(
        r_cfg.obi_levels,
        live_orders
            .values()
            .map(|o| (o.is_buy, o.price, o.remaining_abs_sz)),
    );
    let mut obi_bid_edge = 0.0;
    let mut obi_ask_edge = 0.0;
    let mut obi_pause_bid = false;
    let mut obi_pause_ask = false;
    if r_cfg.obi_max_retreat_bps > 0.0 && obi.abs() >= r_cfg.obi_retreat_trigger {
        let span = (1.0 - r_cfg.obi_retreat_trigger).max(0.05);
        let prog = ((obi.abs() - r_cfg.obi_retreat_trigger) / span).clamp(0.0, 1.0);
        let retreat = prog * r_cfg.obi_max_retreat_bps;
        if obi > 0.0 {
            obi_ask_edge = retreat;
            obi_pause_ask = obi >= r_cfg.obi_pause_trigger;
        } else {
            obi_bid_edge = retreat;
            obi_pause_bid = obi <= -r_cfg.obi_pause_trigger;
        }
    }

    // 2. 本地 1s 渐进波动率加宽（在 5.0 bps 硬冷却熔断前平滑保护加仓侧）
    let vol_1s = book.max_jump_bps(now, Duration::from_millis(r_cfg.vol_jump_window_ms));
    let vol_edge = if r_cfg.local_vol_widen_max_bps > 0.0
        && vol_1s >= r_cfg.local_vol_widen_start_bps
    {
        let span = (r_cfg.vol_jump_halt_bps - r_cfg.local_vol_widen_start_bps).max(0.20);
        let prog = ((vol_1s - r_cfg.local_vol_widen_start_bps) / span).clamp(0.0, 1.0);
        prog * r_cfg.local_vol_widen_max_bps
    } else {
        0.0
    };

    // 3. 成交流毒性：2s 大额扫单暂停毒侧（708424）+ 60s 持续单边 TWAP 巨鲸退边（242）
    let sweep_pause_ask = r_cfg.trade_sweep_pause_notional_usd > 0.0
        && tf.burst_net_usd >= r_cfg.trade_sweep_pause_notional_usd;
    let sweep_pause_bid = r_cfg.trade_sweep_pause_notional_usd > 0.0
        && tf.burst_net_usd <= -r_cfg.trade_sweep_pause_notional_usd;
    let (twap_bid_edge, twap_ask_edge) = if r_cfg.twap_retreat_bps > 0.0
        && tf.twap_gross_usd >= r_cfg.twap_min_notional_usd
        && tf.twap_imbalance.abs() >= r_cfg.twap_imbalance_trigger
    {
        if tf.twap_imbalance > 0.0 {
            (0.0, r_cfg.twap_retreat_bps)
        } else {
            (r_cfg.twap_retreat_bps, 0.0)
        }
    } else {
        (0.0, 0.0)
    };

    LocalMicroDefense {
        pause_bid: pf.pause_bid || obi_pause_bid || sweep_pause_bid,
        pause_ask: pf.pause_ask || obi_pause_ask || sweep_pause_ask,
        extra_bid_edge_bps: pf.extra_bid_edge_bps + obi_bid_edge + vol_edge + twap_bid_edge,
        extra_ask_edge_bps: pf.extra_ask_edge_bps + obi_ask_edge + vol_edge + twap_ask_edge,
    }
}

/// 对齐死区缓存与交易所真实在场活单：
/// - 若某侧无活单（已成交/被拒/被撤），立即清空该侧 `hyst`；
/// - 若单侧恰有 1 笔真实活单，用真实在场价格与剩余数量回写 `hyst`，确保部分成交后的同 Tick 排位保护精确生效。
fn sync_hysteresis_with_live_orders(
    hyst: &mut HysteresisState,
    live_orders: &std::collections::HashMap<String, LiveOrder>,
) {
    let mut bid_orders = live_orders.values().filter(|o| o.is_buy);
    match (bid_orders.next(), bid_orders.next()) {
        (None, _) => {
            hyst.last_bid_px = None;
            hyst.last_bid_sz = None;
        }
        (Some(single), None) => {
            hyst.last_bid_px = Some(single.price);
            hyst.last_bid_sz = Some(single.remaining_abs_sz);
        }
        _ => {}
    }

    let mut ask_orders = live_orders.values().filter(|o| !o.is_buy);
    match (ask_orders.next(), ask_orders.next()) {
        (None, _) => {
            hyst.last_ask_px = None;
            hyst.last_ask_sz = None;
        }
        (Some(single), None) => {
            hyst.last_ask_px = Some(single.price);
            hyst.last_ask_sz = Some(single.remaining_abs_sz);
        }
        _ => {}
    }
}

/// 提取用于报价与点差门控的真实外部盘口顶档：
/// 始终先剔除本引擎自有活单；若剔除后某侧已无外部挂单：
/// - 常规模式且仍有自有活单时返回 None（触发暂停/避免对着自己挂单循环抬价）
/// - 强制减仓或空活单时安全回退到完整盘口顶档
fn quote_tob_for_cycle(
    book: &LocalOrderBook,
    live_orders: &std::collections::HashMap<String, LiveOrder>,
    quote_mode: QuoteMode,
) -> Option<TopOfBook> {
    if live_orders.is_empty() {
        return book.top_of_book();
    }
    let ext = book.top_of_book_excluding(
        live_orders
            .values()
            .map(|o| (o.is_buy, o.price, o.remaining_abs_sz)),
    );
    match ext {
        Some(tob) => Some(tob),
        None if quote_mode == QuoteMode::ForceReduceOnly => book.top_of_book(),
        None => None,
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "info".into()),
        )
        .json()
        .init();

    let cli = Cli::parse();
    let cfg = AppConfig::load(&cli.config)?;
    let creds = Credentials::from_env()?;
    let signer = Arc::new(BulkSigner::new(&creds)?);
    let max_open_orders = cfg.effective_max_open_orders();
    let snapshot_jump_limit_usd =
        3.0 * cfg.quote.level_notional_usd * (cfg.quote.levels_per_side as f64);

    install_panic_cancel_hook(
        cfg.exchange.rest_base_url.clone(),
        cfg.exchange.symbol.clone(),
        Arc::clone(&signer),
    );

    let mut exec = BulkExecutor::new(&cfg.exchange, &cfg.risk, max_open_orders, Arc::clone(&signer))?;

    if cli.probe_once {
        return probe::run_probe_once(&cfg, &mut exec, &creds.account_pubkey).await;
    }

    let (rules, _) = exec.fetch_market_rules().await?;
    let ref_feed = cfg.exchange.effective_ref_feed();
    tracing::info!(
        ?rules,
        symbol = %cfg.exchange.symbol,
        ?ref_feed,
        lighter_ref_symbol = %cfg.exchange.lighter_ref_symbol,
        allow_improve_bbo_in_normal = cfg.quote.allow_improve_bbo_in_normal,
        max_open_orders,
        snapshot_jump_limit_usd,
        "live sandbox engine starting"
    );

    let mut ref_rx = match ref_feed {
        RefFeedSource::Lighter => Some(spawn_lighter_ref_task(
            cfg.exchange.lighter_rest_details_url.clone(),
            cfg.exchange.lighter_ws_url.clone(),
            cfg.exchange.lighter_ref_symbol.clone(),
        )),
        RefFeedSource::Hyperliquid => Some(spawn_hl_ref_task(
            cfg.exchange.hl_ws_url.clone(),
            cfg.exchange.hl_ref_coin.clone(),
        )),
        RefFeedSource::None => None,
    };

    let mut book = LocalOrderBook::new();
    let mut trade_flow = TradeFlowTracker::new(
        Duration::from_millis(cfg.risk.trade_sweep_window_ms),
        Duration::from_secs(cfg.risk.twap_window_secs),
    );
    let mut post_fill_guard = PostFillSideGuard::default();
    let mut basis_tracker = RefBasisGuardTracker::new(
        cfg.risk.ref_basis_ema_secs,
        Duration::from_secs(cfg.risk.ref_basis_warmup_secs),
        cfg.risk.ref_basis_deadband_bps,
        cfg.risk.ref_basis_retreat_trigger_bps,
        cfg.risk.ref_basis_retreat_bps,
    );
    let mut momentum = LighterMomentumGuard::new(
        Duration::from_millis(cfg.risk.lighter_fast_window_ms),
        cfg.risk.lighter_fast_cancel_bps,
        Duration::from_millis(cfg.risk.lighter_slow_window_ms),
        cfg.risk.lighter_slow_retreat_bps,
        cfg.risk.lighter_slow_retreat_edge_bps,
        cfg.risk.lighter_slow_cancel_bps,
        Duration::from_millis(cfg.risk.lighter_one_sided_cooldown_ms),
    );
    let mut momentum_state = LighterMomentumState::default();
    let lighter_toxicity_cancel = ref_feed == RefFeedSource::Lighter;
    let mut guard = RiskGuard::new(cfg.risk.clone(), cfg.inventory.clone());
    let mut ledger = DualLedger::new(
        &cfg.telemetry.ledger_dir,
        cfg.telemetry.est_maker_rebate_bps,
    )?;
    let mut inv = InventoryState::default();
    let mut ref_basis = RefBasisState::default();
    let mut hyst: HysteresisState;
    let mut in_flatten_mode: bool;
    let mut pending_jump_reconcile: bool;
    let mut last_rest_reconcile_attempt: Option<Instant> = None;
    let mut presence_stats = QuotePresenceStats::default();
    let mut last_presence_log = Instant::now();
    let mut last_throttled_at: Option<Instant> = None;
    let mut last_event_bid_cancel: Option<Instant>;
    let mut last_event_ask_cancel: Option<Instant>;

    // 基准保证金快照，用于计算纯交易小时/日盈亏
    let (init_acct, _) = exec.fetch_full_account().await?;
    let mut hour_start_equity = init_acct.margin.total_margin;
    let mut day_start_equity = init_acct.margin.total_margin;
    let mut last_hour_reset = Instant::now();
    let mut last_day_reset = Instant::now();
    let mut latest_equity = init_acct.margin.total_margin;
    let mut last_authoritative_rest_ns: u64 = 0;
    let mut ws_disconnected_at: Option<Instant> = None;
    let mut need_pre_connect_clean = true;

    // 断线自动重连 + 对账主循环
    loop {
        book.clear();
        trade_flow.clear();
        post_fill_guard.clear();
        hyst = HysteresisState::default();
        in_flatten_mode = false;
        pending_jump_reconcile = false;
        last_event_bid_cancel = None;
        last_event_ask_cancel = None;
        guard.set_account_reconciled(false);

        if need_pre_connect_clean
            || !exec.live_orders.is_empty()
            || exec.observed_exchange_open_orders() > 0
        {
            if exec.cancel_all_rest("pre_connect_clean").await.is_ok() {
                need_pre_connect_clean = false;
            }
            let rest_sync_start_ns = now_unix_ns();
            if let Ok((acct, _)) = exec.fetch_full_account().await {
                exec.reconcile_open_orders(&acct);
                latest_equity = acct.margin.total_margin;
                sync_inventory(&cfg.exchange.symbol, &acct, &mut inv, "pre_connect_rest");
                ledger.record_account_snapshot(
                    "pre_connect_rest",
                    &cfg.exchange.symbol,
                    &acct.margin,
                    inv.net_size,
                    inv.avg_entry_px,
                    acct.open_orders.len(),
                );
                last_authoritative_rest_ns = rest_sync_start_ns;
            }
        }

        let ws_conn = match connect_async(&cfg.exchange.ws_url).await {
            Ok((ws, _)) => ws,
            Err(e) => {
                ws_disconnected_at.get_or_insert_with(Instant::now);
                tracing::warn!(
                    error = %e,
                    symbol = %cfg.exchange.symbol,
                    "BULK production WS connect failed; retrying in 1s"
                );
                tokio::time::sleep(Duration::from_secs(1)).await;
                continue;
            }
        };

        let (mut ws_tx, mut ws_rx) = ws_conn.split();
        let sub = json!({
            "method": "subscribe",
            "subscription": [
                { "type": "l2Snapshot", "symbol": cfg.exchange.symbol },
                { "type": "l2Delta", "symbol": cfg.exchange.symbol },
                { "type": "trades", "symbol": cfg.exchange.symbol },
                { "type": "ticker", "symbol": cfg.exchange.symbol },
                { "type": "account", "user": creds.account_pubkey }
            ]
        });
        if let Err(e) = ws_tx.send(Message::Text(sub.to_string())).await {
            ws_disconnected_at.get_or_insert_with(Instant::now);
            tracing::warn!(
                error = %e,
                symbol = %cfg.exchange.symbol,
                "BULK production WS subscribe send failed; reconnecting"
            );
            continue;
        }
        if let Some(t_disc) = ws_disconnected_at.take() {
            tracing::warn!(
                symbol = %cfg.exchange.symbol,
                reconnect_ms = t_disc.elapsed().as_secs_f64() * 1000.0,
                "BULK production WS reconnected and subscribed after disconnect"
            );
        }
        need_pre_connect_clean = true;

        let mut quote_tick = tokio::time::interval(Duration::from_millis(250));
        let mut ping_tick = tokio::time::interval(Duration::from_secs(15));
        let mut got_account_snapshot = false;

        loop {
            tokio::select! {
                _ = shutdown_signal() => {
                    tracing::warn!("shutdown signal received, executing synchronous cancel_all");
                    let _ = exec.cancel_all_rest("graceful_shutdown").await;
                    ledger.flush_latency_quantiles();
                    return Ok(());
                }
                _ = ping_tick.tick() => {
                    if let Err(e) = ws_tx.send(Message::Ping(vec![])).await {
                        tracing::warn!(
                            error = %e,
                            symbol = %cfg.exchange.symbol,
                            "BULK WS ping send failed (disconnected) -> REST cancel_all"
                        );
                        let _ = exec.cancel_all_rest("ws_ping_send_error").await;
                        break;
                    }
                }
                msg = ws_rx.next() => {
                    let now = Instant::now();
                    match msg {
                        Some(Ok(Message::Text(txt))) => {
                            book.mark_ws_heartbeat(now);
                            if let Ok(v) = serde_json::from_str::<Value>(&txt) {
                                let fill_telemetry = FillTelemetrySnapshot {
                                    ref_basis,
                                    momentum_state,
                                    lighter_active: lighter_toxicity_cancel && ref_basis.ref_mid.is_some(),
                                    obi_levels: cfg.risk.obi_levels,
                                    last_throttled_at,
                                };
                                handle_ws_message_with_micro(
                                    &v,
                                    &cfg.exchange.symbol,
                                    now,
                                    snapshot_jump_limit_usd,
                                    guard.hard_cap_threshold_usd(),
                                    last_authoritative_rest_ns,
                                    &mut book,
                                    &mut trade_flow,
                                    &mut post_fill_guard,
                                    &mut exec,
                                    &mut inv,
                                    &mut ledger,
                                    &mut got_account_snapshot,
                                    &mut pending_jump_reconcile,
                                    &mut latest_equity,
                                    Some(&fill_telemetry),
                                );
                                if got_account_snapshot && book.is_initialized() {
                                    guard.set_account_reconciled(true);
                                }
                                // 0ms 事件驱动防御快撤：在 l2Delta/l2Snapshot/trades 到达瞬间执行，消灭 250ms 轮询盲窗
                                let msg_ty = v.get("type").and_then(Value::as_str).unwrap_or("");
                                if matches!(msg_ty, "l2Delta" | "l2Snapshot" | "trades")
                                    && !in_flatten_mode
                                    && !exec.live_orders.is_empty()
                                {
                                    match evaluate_event_driven_defense(
                                        now,
                                        &book,
                                        &exec,
                                        &mut trade_flow,
                                        &inv,
                                        &cfg.risk,
                                        rules.tick_size,
                                        last_event_bid_cancel,
                                        last_event_ask_cancel,
                                    ) {
                                        EventDefenseDecision::None => {}
                                        EventDefenseDecision::CancelAll(reason) => {
                                            if exec.cancel_all_rest(reason).await.is_ok() {
                                                hyst = HysteresisState::default();
                                                last_event_bid_cancel = Some(now);
                                                last_event_ask_cancel = Some(now);
                                                presence_stats.event_fast_cancels += 1;
                                            }
                                        }
                                        EventDefenseDecision::CancelSides {
                                            cancel_bid,
                                            cancel_ask,
                                        } => {
                                            if let Some(reason) = cancel_bid {
                                                match exec.cancel_side_rest(true, reason).await {
                                                    Ok(Some(_)) => {
                                                        last_event_bid_cancel = Some(now);
                                                        hyst.last_bid_px = None;
                                                        hyst.last_bid_sz = None;
                                                        presence_stats.event_fast_cancels += 1;
                                                    }
                                                    Ok(None) => {}
                                                    Err(_) => {
                                                        last_event_bid_cancel = Some(now);
                                                    }
                                                }
                                            }
                                            if let Some(reason) = cancel_ask {
                                                match exec.cancel_side_rest(false, reason).await {
                                                    Ok(Some(_)) => {
                                                        last_event_ask_cancel = Some(now);
                                                        hyst.last_ask_px = None;
                                                        hyst.last_ask_sz = None;
                                                        presence_stats.event_fast_cancels += 1;
                                                    }
                                                    Ok(None) => {}
                                                    Err(_) => {
                                                        last_event_ask_cancel = Some(now);
                                                    }
                                                }
                                            }
                                        }
                                    }
                                }
                            }
                        }
                        Some(Ok(Message::Pong(_))) => {
                            book.mark_ws_heartbeat(now);
                        }
                        Some(Ok(Message::Ping(p))) => {
                            book.mark_ws_heartbeat(now);
                            if let Err(e) = ws_tx.send(Message::Pong(p)).await {
                                tracing::warn!(
                                    error = %e,
                                    symbol = %cfg.exchange.symbol,
                                    "BULK WS pong send failed (disconnected) -> REST cancel_all"
                                );
                                let _ = exec.cancel_all_rest("ws_pong_send_error").await;
                                break;
                            }
                        }
                        Some(Err(e)) => {
                            tracing::warn!(
                                error = %e,
                                symbol = %cfg.exchange.symbol,
                                "BULK WS read error (disconnected) -> REST cancel_all"
                            );
                            let _ = exec.cancel_all_rest("ws_read_error").await;
                            break;
                        }
                        Some(Ok(Message::Close(frame))) => {
                            tracing::warn!(
                                ?frame,
                                symbol = %cfg.exchange.symbol,
                                "BULK WS closed by peer -> REST cancel_all"
                            );
                            let _ = exec.cancel_all_rest("ws_closed").await;
                            break;
                        }
                        None => {
                            tracing::warn!(
                                symbol = %cfg.exchange.symbol,
                                "BULK WS stream EOF -> REST cancel_all"
                            );
                            let _ = exec.cancel_all_rest("ws_eof").await;
                            break;
                        }
                        _ => {}
                    }
                }
                _ = quote_tick.tick() => {
                    let now = Instant::now();
                    if last_hour_reset.elapsed() >= Duration::from_secs(3600) {
                        hour_start_equity = latest_equity;
                        last_hour_reset = now;
                    }
                    if last_day_reset.elapsed() >= Duration::from_secs(86_400) {
                        day_start_equity = latest_equity;
                        last_day_reset = now;
                    }

                    if let Some(tob) = book.top_of_book() {
                        ledger.poll_markouts(now, tob.mid_px);
                        if let Some(rx) = &ref_rx {
                            ref_basis = basis_tracker.update(tob.mid_px, *rx.borrow(), now);
                        }
                    }
                    if lighter_toxicity_cancel {
                        if let Some(rx) = &ref_rx {
                            momentum_state = momentum.observe(*rx.borrow(), now);
                        }
                    }

                    let mid_now = book.top_of_book().map(|t| t.mid_px).unwrap_or(0.0);
                    let notional_now = (inv.net_size * mid_now).abs();

                    // [防堆积硬熔断 B] 挂单数超过上限：立即全撤、停止新挂并拉 REST fullAccount 对账
                    if exec.is_open_order_cap_exceeded() {
                        tracing::error!(
                            symbol = %cfg.exchange.symbol,
                            local_live_orders = exec.live_orders.len(),
                            exchange_open_orders = exec.observed_exchange_open_orders(),
                            cap = exec.max_open_orders(),
                            net_size = inv.net_size,
                            notional_usd = notional_now,
                            "open orders cap exceeded; triggering immediate REST cancel_all and reconcile"
                        );
                        let _ = exec.cancel_all_rest("open_orders_cap_exceeded").await;
                        hyst = HysteresisState::default();
                        last_rest_reconcile_attempt = Some(now);
                        let rest_t0_ns = now_unix_ns();
                        match exec.fetch_full_account().await {
                            Ok((acct, _)) => {
                                exec.reconcile_open_orders(&acct);
                                latest_equity = acct.margin.total_margin;
                                sync_inventory(&cfg.exchange.symbol, &acct, &mut inv, "order_cap_reconcile");
                                last_authoritative_rest_ns = rest_t0_ns;
                                if exec.is_open_order_cap_exceeded() {
                                    tracing::error!(
                                        symbol = %cfg.exchange.symbol,
                                        local_live_orders = exec.live_orders.len(),
                                        exchange_open_orders = exec.observed_exchange_open_orders(),
                                        cap = exec.max_open_orders(),
                                        net_size = inv.net_size,
                                        notional_usd = (inv.net_size * mid_now).abs(),
                                        "exchange open orders still exceed cap after cancel_all; keeping new quotes halted"
                                    );
                                }
                            }
                            Err(e) => {
                                exec.mark_orders_unsynced("order_cap_reconcile_failed");
                                tracing::error!(error = %e, "REST fullAccount failed after order-cap cancel_all");
                            }
                        }
                        continue;
                    }

                    // [单次快照名义额跳变保护 F] 先全撤再 REST 对账，决定减仓还是恢复
                    if pending_jump_reconcile {
                        pending_jump_reconcile = false;
                        let _ = exec.cancel_all_rest("ws_snapshot_notional_jump").await;
                        hyst = HysteresisState::default();
                        last_rest_reconcile_attempt = Some(now);
                        let rest_t0_ns = now_unix_ns();
                        match exec.fetch_full_account().await {
                            Ok((acct, _)) => {
                                exec.reconcile_open_orders(&acct);
                                latest_equity = acct.margin.total_margin;
                                sync_inventory(&cfg.exchange.symbol, &acct, &mut inv, "snapshot_jump_reconcile");
                                last_authoritative_rest_ns = rest_t0_ns;
                            }
                            Err(e) => {
                                exec.mark_orders_unsynced("snapshot_jump_reconcile_failed");
                                tracing::error!(error = %e, "REST fullAccount failed after snapshot notional jump");
                                continue;
                            }
                        }
                    }

                    // [回执/快照未同步门控 A & C] unsynced 期间禁止发新单，节流拉 REST fullAccount 自愈
                    if exec.is_orders_unsynced() {
                        let due = last_rest_reconcile_attempt
                            .map(|t| now.saturating_duration_since(t) >= Duration::from_millis(1500))
                            .unwrap_or(true);
                        if due {
                            last_rest_reconcile_attempt = Some(now);
                            let rest_t0_ns = now_unix_ns();
                            match exec.fetch_full_account().await {
                                Ok((acct, _)) => {
                                    exec.reconcile_open_orders(&acct);
                                    latest_equity = acct.margin.total_margin;
                                    sync_inventory(&cfg.exchange.symbol, &acct, &mut inv, "unsynced_rest_reconcile");
                                    last_authoritative_rest_ns = rest_t0_ns;
                                    hyst = HysteresisState::default();
                                }
                                Err(e) => {
                                    tracing::warn!(
                                        error = %e,
                                        reason = ?exec.unsynced_reason(),
                                        "REST reconcile failed while orders_unsynced; keeping new quotes paused"
                                    );
                                }
                            }
                        }
                    }

                    let hourly_pnl = latest_equity - hour_start_equity;
                    let daily_pnl = latest_equity - day_start_equity;

                    let mut verdict = guard.evaluate(now, &book, &inv, &ref_basis, hourly_pnl, daily_pnl);

                    // 首次进入硬上限强制减仓前：先全撤开仓单，并用 REST fullAccount 核对真实净仓后再决定挂减仓单还是 HardHalt
                    if let RiskVerdict::ReduceOnlyFlatten(reason) = verdict {
                        if !in_flatten_mode {
                            let local_net_before = inv.net_size;
                            let _ = exec.cancel_all_rest("enter_inventory_hard_cap_flatten").await;
                            hyst = HysteresisState::default();

                            let rest_t0_ns = now_unix_ns();
                            match exec.fetch_full_account().await {
                                Ok((acct, _)) => {
                                    exec.reconcile_open_orders(&acct);
                                    latest_equity = acct.margin.total_margin;
                                    sync_inventory(&cfg.exchange.symbol, &acct, &mut inv, "pre_flatten_reconcile");
                                    last_authoritative_rest_ns = rest_t0_ns;
                                    if (local_net_before - inv.net_size).abs() > 1e-9 {
                                        tracing::warn!(
                                            symbol = %cfg.exchange.symbol,
                                            local_net_before,
                                            exchange_net_after = inv.net_size,
                                            "reconciled inventory drift before entering flatten mode"
                                        );
                                    }
                                    let refreshed_hourly_pnl = latest_equity - hour_start_equity;
                                    let refreshed_daily_pnl = latest_equity - day_start_equity;
                                    verdict = guard.evaluate(
                                        now,
                                        &book,
                                        &inv,
                                        &ref_basis,
                                        refreshed_hourly_pnl,
                                        refreshed_daily_pnl,
                                    );
                                }
                                Err(e) => {
                                    tracing::error!(
                                        error = %e,
                                        reason,
                                        symbol = %cfg.exchange.symbol,
                                        net_size = inv.net_size,
                                        "failed to reconcile fullAccount before flatten; deferring flatten orders"
                                    );
                                    continue;
                                }
                            }
                        }
                    }

                    // [退出 flatten 恢复双边前强制 REST 对账闸门 D]
                    if matches!(verdict, RiskVerdict::Allow) && in_flatten_mode {
                        let rest_t0_ns = now_unix_ns();
                        let rest_res = exec.fetch_full_account().await;
                        if rest_res.is_ok() {
                            last_authoritative_rest_ns = rest_t0_ns;
                        }
                        let exit_decision = match &rest_res {
                            Ok((acct, _)) => resolve_flatten_exit(
                                Ok(acct),
                                &cfg.exchange.symbol,
                                now,
                                &book,
                                &ref_basis,
                                hour_start_equity,
                                day_start_equity,
                                &mut exec,
                                &mut inv,
                                &mut guard,
                                &mut latest_equity,
                            ),
                            Err(e) => {
                                let msg = e.to_string();
                                resolve_flatten_exit(
                                    Err(&msg),
                                    &cfg.exchange.symbol,
                                    now,
                                    &book,
                                    &ref_basis,
                                    hour_start_equity,
                                    day_start_equity,
                                    &mut exec,
                                    &mut inv,
                                    &mut guard,
                                    &mut latest_equity,
                                )
                            }
                        };

                        match exit_decision {
                            FlattenExitDecision::ResumeNormal => {
                                let mid = book.top_of_book().map(|t| t.mid_px).unwrap_or(0.0);
                                tracing::info!(
                                    symbol = %cfg.exchange.symbol,
                                    net_size = inv.net_size,
                                    mid,
                                    notional_usd = (inv.net_size * mid).abs(),
                                    local_live_orders = exec.live_orders.len(),
                                    exchange_open_orders = exec.observed_exchange_open_orders(),
                                    hard_cap_usd = cfg.inventory.hard_cap_usd,
                                    soft_cap_usd = cfg.inventory.hard_cap_usd * cfg.inventory.soft_cap_ratio,
                                    "REST reconciled below soft_cap_ratio; resuming normal two-sided quoting"
                                );
                                in_flatten_mode = false;
                                hyst = HysteresisState::default();
                            }
                            FlattenExitDecision::Defer(defer_reason) => {
                                if exec.is_open_order_cap_exceeded() {
                                    let _ = exec.cancel_all_rest(defer_reason).await;
                                    hyst = HysteresisState::default();
                                }
                                continue;
                            }
                            FlattenExitDecision::Reevaluated(new_verdict) => {
                                verdict = new_verdict;
                            }
                        }
                    }

                    let quote_mode = match verdict {
                        RiskVerdict::CancelAllHardHalt(reason) => {
                            let mid = book.top_of_book().map(|t| t.mid_px).unwrap_or(0.0);
                            let notional_usd = (inv.net_size * mid).abs();
                            let _ = exec.cancel_all_rest(reason).await;
                            tracing::error!(
                                reason,
                                symbol = %cfg.exchange.symbol,
                                net_size = inv.net_size,
                                mid,
                                notional_usd,
                                hard_cap_usd = cfg.inventory.hard_cap_usd,
                                threshold_usd = guard.hard_cap_threshold_usd(),
                                elapsed_secs = guard.flatten_elapsed_secs(now),
                                account_equity_usd = ?inv.account_equity_usd,
                                snapshot_margin_notional_usd = ?inv.snapshot_margin_notional_usd,
                                local_live_orders = exec.live_orders.len(),
                                exchange_open_orders = exec.observed_exchange_open_orders(),
                                residual_position = inv.net_size.abs() > 1e-12,
                                hourly_pnl = latest_equity - hour_start_equity,
                                daily_pnl = latest_equity - day_start_equity,
                                "HARD HALT triggered after cancel_all"
                            );
                            ledger.flush_latency_quantiles();
                            return Ok(());
                        }
                        RiskVerdict::CancelAllCooldown(reason) => {
                            presence_stats.cooldown_ticks += 1;
                            presence_stats.observe_resting(&exec.live_orders);
                            if !exec.live_orders.is_empty() || exec.observed_exchange_open_orders() > 0 {
                                let _ = exec.cancel_all_rest(reason).await;
                                hyst = HysteresisState::default();
                            }
                            continue;
                        }
                        RiskVerdict::ReduceOnlyFlatten(reason) => {
                            let Some(tob) = book.top_of_book() else { continue };
                            if !in_flatten_mode {
                                in_flatten_mode = true;
                                let rec = guard.build_flatten_log(
                                    reason,
                                    &cfg.exchange.symbol,
                                    &tob,
                                    &inv,
                                    now,
                                );
                                log_flatten_record(&rec, "enter");
                                guard.mark_flatten_logged(now);
                            } else if guard.should_log_flatten(now) {
                                let rec = guard.build_flatten_log(
                                    reason,
                                    &cfg.exchange.symbol,
                                    &tob,
                                    &inv,
                                    now,
                                );
                                log_flatten_record(&rec, "periodic");
                                guard.mark_flatten_logged(now);
                            }
                            QuoteMode::ForceReduceOnly
                        }
                        RiskVerdict::Allow => QuoteMode::Normal,
                    };

                    // 最终防线：未同步或超挂单上限时禁止继续报价
                    if !exec.can_submit_new_quotes() {
                        presence_stats.unsynced_ticks += 1;
                        presence_stats.observe_resting(&exec.live_orders);
                        continue;
                    }

                    // 剔除自有活单后的外部真 BBO（防止把自己的顶档挂单当成市场价）
                    let Some(tob) = quote_tob_for_cycle(&book, &exec.live_orders, quote_mode) else {
                        if !exec.live_orders.is_empty() {
                            let _ = exec.cancel_all_rest("no_external_bbo_excluding_own_orders").await;
                            hyst = HysteresisState::default();
                        }
                        continue;
                    };
                    // 对齐真实在场活单与死区状态：已成交/被拒/已撤空的一侧绝不可误判为 Keep
                    sync_hysteresis_with_live_orders(&mut hyst, &exec.live_orders);
                    let local_micro = evaluate_local_microstructure_defense(
                        now,
                        &book,
                        &exec.live_orders,
                        &mut trade_flow,
                        &mut post_fill_guard,
                        &cfg.risk,
                        &cfg.inventory,
                    );
                    let has_resting_bid = exec.live_orders.values().any(|o| o.is_buy);
                    let has_resting_ask = exec.live_orders.values().any(|o| !o.is_buy);

                    let now_utc = Utc::now();
                    let defense = QuoteDefense {
                        is_open_hour: is_us_market_open_hour_utc(now_utc),
                        is_close_hour: is_us_market_close_hour_utc(now_utc),
                        pause_bid: momentum_state.pause_bid || local_micro.pause_bid,
                        pause_ask: momentum_state.pause_ask || local_micro.pause_ask,
                        has_resting_bid,
                        has_resting_ask,
                        lighter_extra_bid_edge_bps: momentum_state.extra_bid_edge_bps,
                        lighter_extra_ask_edge_bps: momentum_state.extra_ask_edge_bps,
                        local_extra_bid_edge_bps: local_micro.extra_bid_edge_bps,
                        local_extra_ask_edge_bps: local_micro.extra_ask_edge_bps,
                        basis_deadband_bps: cfg.risk.ref_basis_deadband_bps,
                        basis_retreat_trigger_bps: cfg.risk.ref_basis_retreat_trigger_bps,
                        basis_retreat_bps: cfg.risk.ref_basis_retreat_bps,
                    };
                    let (decision, next_hyst) = compute_quotes_with_defense(
                        &tob,
                        &ref_basis,
                        &inv,
                        &rules,
                        &hyst,
                        &cfg.quote,
                        &cfg.inventory,
                        quote_mode,
                        &defense,
                        now_unix_ns(),
                    );

                    if decision.reason == "hard_cap_flatten_below_min_notional" {
                        hyst = next_hyst;
                        if !exec.live_orders.is_empty() {
                            let _ = exec.cancel_all_rest("flatten_below_min_notional").await;
                        }
                        if guard.should_log_flatten(now) {
                            tracing::warn!(
                                reason = decision.reason,
                                symbol = %cfg.exchange.symbol,
                                net_size = inv.net_size,
                                mid = tob.mid_px,
                                notional_usd = (inv.net_size * tob.mid_px).abs(),
                                min_notional_usd = rules.min_notional,
                                hard_cap_usd = cfg.inventory.hard_cap_usd,
                                threshold_usd = guard.hard_cap_threshold_usd(),
                                elapsed_secs = guard.flatten_elapsed_secs(now),
                                "remaining position below minNotional; holding flat orders pending reconciliation/timeout"
                            );
                            guard.mark_flatten_logged(now);
                        }
                        continue;
                    }

                    if decision.reason == "spread_gate_reduce_only" {
                        presence_stats.spread_gated_ticks += 1;
                    } else if decision.reason == "open_close_reduce_only" {
                        presence_stats.session_gated_ticks += 1;
                    } else if decision.reason == "lighter_momentum_one_sided" {
                        presence_stats.toxicity_paused_ticks += 1;
                    }

                    let bid_improved_1tick = match &decision.bid_action {
                        SideAction::Replace(qs) => {
                            qs.iter().any(|q| q.price > tob.bid_px + 0.5 * rules.tick_size)
                        }
                        _ => false,
                    };
                    let ask_improved_1tick = match &decision.ask_action {
                        SideAction::Replace(qs) => {
                            qs.iter().any(|q| q.price < tob.ask_px - 0.5 * rules.tick_size)
                        }
                        _ => false,
                    };

                    let bid_cancel_oids = match &decision.bid_action {
                        SideAction::Keep => Vec::new(),
                        SideAction::CancelSide | SideAction::Replace(_) => exec.oids_by_side(true),
                    };
                    let ask_cancel_oids = match &decision.ask_action {
                        SideAction::Keep => Vec::new(),
                        SideAction::CancelSide | SideAction::Replace(_) => exec.oids_by_side(false),
                    };
                    let bid_new_quotes = match &decision.bid_action {
                        SideAction::Replace(qs) => qs.clone(),
                        _ => Vec::new(),
                    };
                    let ask_new_quotes = match &decision.ask_action {
                        SideAction::Replace(qs) => qs.clone(),
                        _ => Vec::new(),
                    };

                    let bid_cost = bid_cancel_oids.len() + bid_new_quotes.len();
                    let ask_cost = ask_cancel_oids.len() + ask_new_quotes.len();
                    let combined_cost = bid_cost + ask_cost;
                    let has_any_new_quotes = !bid_new_quotes.is_empty() || !ask_new_quotes.is_empty();

                    if combined_cost == 0 {
                        hyst = next_hyst;
                    } else {
                        let avail_tokens = exec.quote_bucket_available_tokens();
                        let bid_is_pure_cancel =
                            matches!(decision.bid_action, SideAction::CancelSide) && !bid_cancel_oids.is_empty();
                        let ask_is_pure_cancel =
                            matches!(decision.ask_action, SideAction::CancelSide) && !ask_cancel_oids.is_empty();
                        let bid_is_replace = !bid_new_quotes.is_empty();
                        let ask_is_replace = !ask_new_quotes.is_empty();

                        if has_any_new_quotes && avail_tokens < combined_cost as f64 && (bid_is_pure_cancel ^ ask_is_pure_cancel) && (bid_is_replace ^ ask_is_replace) {
                            // 拆单优先保障纯撤单走 cancel_bucket（0 quote_bucket 消耗），再尝试提交另一侧新单
                            let (pure_c_oids, pure_c_is_bid, rep_c_oids, rep_qs, rep_is_bid) = if bid_is_pure_cancel {
                                (bid_cancel_oids, true, ask_cancel_oids, ask_new_quotes, false)
                            } else {
                                (ask_cancel_oids, false, bid_cancel_oids, bid_new_quotes, true)
                            };
                            match exec
                                .execute_batch_quote_with_meta(
                                    pure_c_oids,
                                    Vec::new(),
                                    cfg.quote.allow_alo_slide,
                                    Some(tob.mid_px),
                                    false,
                                    false,
                                )
                                .await
                            {
                                Ok(Some((_, _, rtt_ms))) => {
                                    if pure_c_is_bid {
                                        hyst.last_bid_px = next_hyst.last_bid_px;
                                        hyst.last_bid_sz = next_hyst.last_bid_sz;
                                    } else {
                                        hyst.last_ask_px = next_hyst.last_ask_px;
                                        hyst.last_ask_sz = next_hyst.last_ask_sz;
                                    }
                                    sync_hysteresis_with_live_orders(&mut hyst, &exec.live_orders);
                                    ledger.record_rtt(rtt_ms);
                                    presence_stats.degraded_single_side += 1;
                                }
                                Ok(None) => {
                                    last_throttled_at = Some(now);
                                    presence_stats.throttled_ticks += 1;
                                }
                                Err(e) => tracing::error!(error = %e, "split pure-cancel batch failed"),
                            }
                            if exec.quote_bucket_available_tokens() >= (rep_c_oids.len() + rep_qs.len()) as f64 {
                                match exec
                                    .execute_batch_quote_with_meta(
                                        rep_c_oids,
                                        rep_qs,
                                        cfg.quote.allow_alo_slide,
                                        Some(tob.mid_px),
                                        rep_is_bid && bid_improved_1tick,
                                        !rep_is_bid && ask_improved_1tick,
                                    )
                                    .await
                                {
                                    Ok(Some((_, _, rtt_ms))) => {
                                        if rep_is_bid {
                                            hyst.last_bid_px = next_hyst.last_bid_px;
                                            hyst.last_bid_sz = next_hyst.last_bid_sz;
                                        } else {
                                            hyst.last_ask_px = next_hyst.last_ask_px;
                                            hyst.last_ask_sz = next_hyst.last_ask_sz;
                                        }
                                        sync_hysteresis_with_live_orders(&mut hyst, &exec.live_orders);
                                        ledger.record_rtt(rtt_ms);
                                    }
                                    Ok(None) => {
                                        last_throttled_at = Some(now);
                                        presence_stats.throttled_ticks += 1;
                                    }
                                    Err(e) => tracing::error!(error = %e, "split replace batch failed"),
                                }
                            } else {
                                last_throttled_at = Some(now);
                                presence_stats.throttled_ticks += 1;
                            }
                        } else if bid_is_replace && ask_is_replace && avail_tokens < combined_cost as f64 {
                            // 双边均需 Replace 但令牌不足 4.0：降级仅执行优先级更高的一侧，避免全批丢弃！
                            if let Some(pick_bid) = select_degraded_side_for_throttle(
                                avail_tokens,
                                bid_cost,
                                ask_cost,
                                &bid_new_quotes,
                                &ask_new_quotes,
                                &tob,
                                &inv,
                                &exec.live_orders,
                                rules.tick_size,
                            ) {
                                let (c_oids, n_qs, b_imp, a_imp) = if pick_bid {
                                    (bid_cancel_oids, bid_new_quotes, bid_improved_1tick, false)
                                } else {
                                    (ask_cancel_oids, ask_new_quotes, false, ask_improved_1tick)
                                };
                                match exec
                                    .execute_batch_quote_with_meta(
                                        c_oids,
                                        n_qs,
                                        cfg.quote.allow_alo_slide,
                                        Some(tob.mid_px),
                                        b_imp,
                                        a_imp,
                                    )
                                    .await
                                {
                                    Ok(Some((_, _, rtt_ms))) => {
                                        if pick_bid {
                                            hyst.last_bid_px = next_hyst.last_bid_px;
                                            hyst.last_bid_sz = next_hyst.last_bid_sz;
                                        } else {
                                            hyst.last_ask_px = next_hyst.last_ask_px;
                                            hyst.last_ask_sz = next_hyst.last_ask_sz;
                                        }
                                        sync_hysteresis_with_live_orders(&mut hyst, &exec.live_orders);
                                        ledger.record_rtt(rtt_ms);
                                        presence_stats.degraded_single_side += 1;
                                    }
                                    Ok(None) => {
                                        last_throttled_at = Some(now);
                                        presence_stats.throttled_ticks += 1;
                                    }
                                    Err(e) => tracing::error!(error = %e, "degraded single-side quote failed"),
                                }
                            } else {
                                last_throttled_at = Some(now);
                                presence_stats.throttled_ticks += 1;
                            }
                        } else {
                            let mut cancel_oids = bid_cancel_oids;
                            cancel_oids.extend(ask_cancel_oids);
                            let mut new_quotes = bid_new_quotes;
                            new_quotes.extend(ask_new_quotes);
                            match exec
                                .execute_batch_quote_with_meta(
                                    cancel_oids,
                                    new_quotes,
                                    cfg.quote.allow_alo_slide,
                                    Some(tob.mid_px),
                                    bid_improved_1tick,
                                    ask_improved_1tick,
                                )
                                .await
                            {
                                Ok(Some((_, _, rtt_ms))) => {
                                    hyst = next_hyst;
                                    sync_hysteresis_with_live_orders(&mut hyst, &exec.live_orders);
                                    ledger.record_rtt(rtt_ms);
                                }
                                Ok(None) => {
                                    // 令牌桶限流跳过时严禁提前覆写 hyst，确保下一 tick 立即重试！
                                    last_throttled_at = Some(now);
                                    presence_stats.throttled_ticks += 1;
                                }
                                Err(e) => tracing::error!(error = %e, "execute_batch_quote failed"),
                            }
                        }
                    }

                    presence_stats.observe_resting(&exec.live_orders);
                    if last_presence_log.elapsed() >= Duration::from_secs(60) {
                        presence_stats.flush_and_reset(
                            &cfg.exchange.symbol,
                            inv.net_size,
                            tob.mid_px,
                            tob.spread_bps,
                            exec.live_orders.len(),
                        );
                        last_presence_log = now;
                    }
                }
                sample_opt = wait_lighter_ref_change(&mut ref_rx, lighter_toxicity_cancel) => {
                    if let Some(sample) = sample_opt {
                        let now = Instant::now();
                        if let Some(tob) = book.top_of_book() {
                            ref_basis = basis_tracker.update(tob.mid_px, Some(sample), now);
                        }
                        let state = momentum.observe(Some(sample), now);
                        momentum_state = state;
                        // 只撤毒侧。强制减仓期间不打断卸仓单，也不碰另一侧。
                        if !in_flatten_mode {
                            if state.cancel_bid {
                                match exec.cancel_side_rest(true, state.bid_cancel_reason).await {
                                    Ok(Some(_)) => {
                                        momentum.mark_cancel(true, now);
                                        hyst.last_bid_px = None;
                                        hyst.last_bid_sz = None;
                                    }
                                    Ok(None) => {}
                                    Err(_) => {
                                        momentum.mark_cancel(true, now);
                                    }
                                }
                            }
                            if state.cancel_ask {
                                match exec.cancel_side_rest(false, state.ask_cancel_reason).await {
                                    Ok(Some(_)) => {
                                        momentum.mark_cancel(false, now);
                                        hyst.last_ask_px = None;
                                        hyst.last_ask_sz = None;
                                    }
                                    Ok(None) => {}
                                    Err(_) => {
                                        momentum.mark_cancel(false, now);
                                    }
                                }
                            }
                        }
                    }
                }
            }
        }

        ws_disconnected_at = Some(Instant::now());
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
}

/// 更新多空持仓老化起始时间：名义额低于 $12.50 的残渣碎仓视为平仓归零，彻底杜绝 $0.05 碎仓累积老化偏斜
fn update_inventory_aging_timestamps(
    inv: &mut InventoryState,
    prev_sz: f64,
    new_sz: f64,
    ref_px: f64,
) {
    let px = if ref_px.is_finite() && ref_px > 0.0 {
        ref_px
    } else {
        7000.0
    };
    let prev_notional = prev_sz * px;
    let new_notional = new_sz * px;
    const DUST_USD: f64 = 12.50;

    if new_notional >= DUST_USD {
        inv.short_held_since_ns = None;
        if prev_notional < DUST_USD || inv.long_held_since_ns.is_none() {
            inv.long_held_since_ns = Some(now_unix_ns());
        }
    } else if new_notional <= -DUST_USD {
        inv.long_held_since_ns = None;
        if prev_notional > -DUST_USD || inv.short_held_since_ns.is_none() {
            inv.short_held_since_ns = Some(now_unix_ns());
        }
    } else {
        inv.long_held_since_ns = None;
        inv.short_held_since_ns = None;
    }
}

fn sync_inventory(
    symbol: &str,
    acct: &FullAccountData,
    inv: &mut InventoryState,
    source: &'static str,
) {
    let mut cross_sum = 0.0_f64;
    let mut cross_entry_px = 0.0_f64;
    let mut found_cross = false;
    let mut has_other = false;

    for p in &acct.positions {
        if p.symbol == symbol && !p.iso {
            cross_sum += p.size.raw();
            cross_entry_px = p.price;
            found_cross = true;
        } else if p.size.abs() > 1e-12 {
            has_other = true;
            if p.symbol == symbol && p.iso {
                tracing::warn!(
                    source,
                    symbol = %p.symbol,
                    iso_size = p.size.raw(),
                    iso_pubkey = ?p.iso_pubkey,
                    "observed isolated position on managed symbol (engine only quotes cross)"
                );
            }
        }
    }

    let prev_sz = inv.net_size;
    if found_cross && cross_sum.abs() > 1e-12 {
        update_inventory_aging_timestamps(inv, prev_sz, cross_sum, cross_entry_px);
        inv.net_size = cross_sum;
        inv.avg_entry_px = cross_entry_px;
        inv.snapshot_net_size = Some(cross_sum);
    } else {
        inv.net_size = 0.0;
        inv.avg_entry_px = 0.0;
        inv.long_held_since_ns = None;
        inv.short_held_since_ns = None;
        inv.snapshot_net_size = Some(0.0);
    }

    inv.account_equity_usd = Some(acct.margin.total_margin);
    inv.snapshot_margin_notional_usd = Some(acct.margin.notional);
    inv.has_other_positions = has_other;
    inv.snapshot_synced = true;

    tracing::info!(
        source,
        symbol,
        net_size = inv.net_size,
        avg_entry_px = inv.avg_entry_px,
        total_margin = acct.margin.total_margin,
        margin_notional = acct.margin.notional,
        realized_pnl = acct.margin.realized_pnl,
        unrealized_pnl = acct.margin.unrealized_pnl,
        fees = acct.margin.fees,
        funding = acct.margin.funding,
        has_other_positions = has_other,
        open_orders = acct.open_orders.len(),
        "inventory synced from account snapshot"
    );
}

fn apply_ws_order_update(
    ou_val: &Value,
    symbol: &str,
    exec: &mut BulkExecutor,
) {
    match serde_json::from_value::<WsOrderUpdate>(ou_val.clone()) {
        Ok(ou) => {
            if ou.sym != symbol {
                return;
            }
            if ou.iso.unwrap_or(false) {
                tracing::debug!(oid = %ou.oid, "ignoring isolated WS orderUpdate");
                return;
            }
            if ou.is_terminal() {
                exec.live_orders.remove(&ou.oid);
            } else {
                let is_buy = ou.is_buy();
                let mid_at_quote = exec.quote_mid_for_order(&ou.oid);
                exec.live_orders.insert(
                    ou.oid.clone(),
                    LiveOrder {
                        oid: ou.oid,
                        is_buy,
                        price: ou.px,
                        remaining_abs_sz: ou.sz.abs(),
                        mid_at_quote,
                    },
                );
            }
        }
        Err(e) => {
            exec.mark_orders_unsynced("ws_order_update_parse_error");
            tracing::warn!(
                error = %e,
                summary = %summarize_response_redacted(ou_val),
                "failed to parse WS orderUpdate; marking orders_unsynced"
            );
        }
    }
}

fn normalize_ts_to_ns(ts: u64) -> u64 {
    if ts == 0 {
        0
    } else if ts < 10_000_000_000_000 {
        ts.saturating_mul(1_000_000)
    } else if ts < 10_000_000_000_000_000 {
        ts.saturating_mul(1_000)
    } else {
        ts
    }
}

#[allow(clippy::too_many_arguments)]
fn apply_ws_fill_with_guard(
    fill_val: &Value,
    symbol: &str,
    now: Instant,
    last_authoritative_rest_ns: u64,
    book: &LocalOrderBook,
    exec: &BulkExecutor,
    inv: &mut InventoryState,
    ledger: &mut DualLedger,
    mut post_fill_guard: Option<&mut PostFillSideGuard>,
    fill_telemetry: Option<&FillTelemetrySnapshot>,
) {
    match serde_json::from_value::<WsFill>(fill_val.clone()) {
        Ok(fill) => {
            if fill.symbol != symbol {
                return;
            }
            if fill.iso.unwrap_or(false) {
                tracing::warn!(
                    trade_id = %fill.trade_id,
                    symbol = %fill.symbol,
                    "observed isolated WS fill on managed symbol; skipping cross inventory update"
                );
                return;
            }
            let mid = book.top_of_book().map(|t| t.mid_px).unwrap_or(fill.price);
            let order_meta = exec.order_meta_for_order(&fill.order_id);
            let mid_at_quote = order_meta
                .and_then(|m| m.mid_at_quote)
                .or_else(|| exec.quote_mid_for_order(&fill.order_id));

            // 严格在更新 inv.net_size 之前采集 8 维微观结构归因上下文
            let ext_tob = book
                .top_of_book_excluding(
                    exec.live_orders
                        .values()
                        .map(|o| (o.is_buy, o.price, o.remaining_abs_sz)),
                )
                .or_else(|| book.top_of_book());
            let l1_ext_notional_usd = ext_tob.map(|t| {
                if fill.is_buy {
                    t.bid_px * t.bid_sz
                } else {
                    t.ask_px * t.ask_sz
                }
            });
            let pre_notional_signed = inv.net_size * mid;
            let is_reducing = Some(
                (fill.is_buy && pre_notional_signed <= -12.50)
                    || (!fill.is_buy && pre_notional_signed >= 12.50),
            );
            let micro_ctx = FillMicroContext {
                ref_residual_bps: fill_telemetry
                    .and_then(|s| s.ref_basis.healthy.then_some(s.ref_basis.residual_bps)),
                lighter_200ms_ret_bps: fill_telemetry.and_then(|s| {
                    (s.lighter_active && s.momentum_state.fast_move_bps.is_finite())
                        .then_some(s.momentum_state.fast_move_bps)
                }),
                lighter_1000ms_ret_bps: fill_telemetry.and_then(|s| {
                    (s.lighter_active && s.momentum_state.slow_move_bps.is_finite())
                        .then_some(s.momentum_state.slow_move_bps)
                }),
                weighted_obi: fill_telemetry.filter(|_| book.is_initialized()).map(|s| {
                    book.weighted_obi_excluding(
                        s.obi_levels.max(1),
                        exec.live_orders
                            .values()
                            .map(|o| (o.is_buy, o.price, o.remaining_abs_sz)),
                    )
                }),
                l1_ext_notional_usd,
                order_age_ms: order_meta
                    .map(|m| now.saturating_duration_since(m.placed_at).as_millis() as u64),
                is_reducing,
                was_1tick_improved: order_meta.map(|m| m.was_1tick_improved),
                throttled_recently: fill_telemetry.map(|s| {
                    s.last_throttled_at
                        .map(|t| now.saturating_duration_since(t) <= Duration::from_secs(2))
                        .unwrap_or(false)
                }),
            };

            if ledger.on_fill_with_context(&fill, mid, mid_at_quote, &micro_ctx, now) {
                if let Some(pfg) = post_fill_guard.as_mut() {
                    pfg.record_fill(fill.is_buy, now);
                }
                let fill_ts_ns = normalize_ts_to_ns(fill.timestamp);
                if last_authoritative_rest_ns > 0
                    && fill_ts_ns > 0
                    && fill_ts_ns < last_authoritative_rest_ns
                {
                    tracing::warn!(
                        trade_id = %fill.trade_id,
                        fill_ts_ns,
                        last_authoritative_rest_ns,
                        "skipping inventory delta for delayed pre-REST-reconcile WS fill (recorded in ledger)"
                    );
                    return;
                }
                let delta = if fill.is_buy {
                    fill.size.abs()
                } else {
                    -fill.size.abs()
                };
                let prev = inv.net_size;
                let updated = prev + delta;
                inv.net_size = if updated.abs() < 1e-12 { 0.0 } else { updated };
                inv.snapshot_synced = false;
                update_inventory_aging_timestamps(inv, prev, inv.net_size, fill.price);

                tracing::info!(
                    trade_id = %fill.trade_id,
                    order_id = %fill.order_id,
                    symbol = %fill.symbol,
                    side = if fill.is_buy { "BUY" } else { "SELL" },
                    maker = fill.maker,
                    price = fill.price,
                    size = fill.size,
                    notional_usd = fill.price * fill.size.abs(),
                    mid_at_fill = mid,
                    mid_at_quote = ?mid_at_quote,
                    is_reducing = ?micro_ctx.is_reducing,
                    was_1tick_improved = ?micro_ctx.was_1tick_improved,
                    order_age_ms = ?micro_ctx.order_age_ms,
                    ref_residual_bps = ?micro_ctx.ref_residual_bps,
                    weighted_obi = ?micro_ctx.weighted_obi,
                    throttled_recently = ?micro_ctx.throttled_recently,
                    net_size_after = inv.net_size,
                    "maker fill recorded"
                );
            }
        }
        Err(e) => {
            tracing::warn!(
                error = %e,
                summary = %summarize_response_redacted(fill_val),
                "failed to parse WS fill"
            );
        }
    }
}

#[cfg(test)]
fn apply_ws_fill(
    fill_val: &Value,
    symbol: &str,
    now: Instant,
    last_authoritative_rest_ns: u64,
    book: &LocalOrderBook,
    exec: &BulkExecutor,
    inv: &mut InventoryState,
    ledger: &mut DualLedger,
) {
    apply_ws_fill_with_guard(
        fill_val,
        symbol,
        now,
        last_authoritative_rest_ns,
        book,
        exec,
        inv,
        ledger,
        None,
        None,
    );
}

fn apply_ws_position_update(
    pos_val: &Value,
    symbol: &str,
    inv: &mut InventoryState,
) {
    match serde_json::from_value::<WsPositionUpdate>(pos_val.clone()) {
        Ok(pos) => {
            if pos.symbol != symbol {
                return;
            }
            if pos.iso {
                tracing::warn!(
                    symbol = %pos.symbol,
                    iso_size = pos.size.raw(),
                    "observed isolated WS positionUpdate on managed symbol; ignoring for cross inventory"
                );
                return;
            }
            let new_sz = if pos.size.abs() < 1e-12 {
                0.0
            } else {
                pos.size.raw()
            };
            let prev = inv.net_size;
            update_inventory_aging_timestamps(inv, prev, new_sz, pos.price);
            inv.net_size = new_sz;
            inv.avg_entry_px = if new_sz == 0.0 { 0.0 } else { pos.price };
            // positionUpdate 与 marginUpdate 分帧到达（间隔约数十微秒），严禁置 snapshot_synced = true
            inv.snapshot_synced = false;
            tracing::debug!(
                symbol = %pos.symbol,
                net_size = inv.net_size,
                avg_entry_px = inv.avg_entry_px,
                signed_notional = ?pos.notional,
                "inventory updated from WS positionUpdate"
            );
        }
        Err(e) => {
            tracing::warn!(
                error = %e,
                summary = %summarize_response_redacted(pos_val),
                "failed to parse WS positionUpdate"
            );
        }
    }
}

fn apply_ws_margin_update(
    margin_val: &Value,
    inv: &mut InventoryState,
    latest_equity: &mut f64,
) {
    match serde_json::from_value::<WsMarginUpdate>(margin_val.clone()) {
        Ok(m) => {
            *latest_equity = m.total_margin;
            inv.account_equity_usd = Some(m.total_margin);
            inv.snapshot_margin_notional_usd = Some(m.notional.abs());
            // marginUpdate 与 positionUpdate 分帧到达，严禁置 snapshot_synced = true
            inv.snapshot_synced = false;
            tracing::debug!(
                total_margin = m.total_margin,
                notional = m.notional,
                realized_pnl = m.realized_pnl,
                unrealized_pnl = m.unrealized_pnl,
                "equity updated from WS marginUpdate"
            );
        }
        Err(e) => {
            tracing::warn!(
                error = %e,
                summary = %summarize_response_redacted(margin_val),
                "failed to parse WS marginUpdate"
            );
        }
    }
}

fn apply_ws_cancel_one_rejected(
    val: &Value,
    symbol: &str,
    exec: &mut BulkExecutor,
) {
    match serde_json::from_value::<WsCancelOneRejected>(val.clone()) {
        Ok(rej) => {
            if rej.iso {
                return;
            }
            if let Some(sym) = &rej.symbol {
                if sym != symbol {
                    return;
                }
            }
            let safe_reason = redact_pubkey_in_text(&rej.reason);
            if safe_reason.to_ascii_lowercase().contains("order not found") {
                exec.live_orders.remove(&rej.order_id);
                tracing::debug!(
                    order_id = %rej.order_id,
                    reason = %safe_reason,
                    "WS cancelOneRejected (order not found); removed from local live_orders"
                );
            } else {
                exec.mark_orders_unsynced("ws_cancel_one_rejected");
                tracing::warn!(
                    order_id = %rej.order_id,
                    reason = %safe_reason,
                    "WS cancelOneRejected; marking orders_unsynced"
                );
            }
        }
        Err(e) => {
            exec.mark_orders_unsynced("ws_cancel_one_rejected_parse_error");
            tracing::warn!(
                error = %e,
                summary = %summarize_response_redacted(val),
                "failed to parse WS cancelOneRejected; marking orders_unsynced"
            );
        }
    }
}

fn apply_ws_cancel_all_rejected(val: &Value, exec: &mut BulkExecutor) {
    match serde_json::from_value::<WsCancelAllRejected>(val.clone()) {
        Ok(rej) => {
            if rej.iso {
                return;
            }
            let safe_reason = redact_pubkey_in_text(&rej.reason);
            if safe_reason.to_ascii_lowercase().contains("no orders found") {
                tracing::debug!(
                    reason = %safe_reason,
                    "WS cancelAllRejected (no orders found)"
                );
            } else {
                exec.mark_orders_unsynced("ws_cancel_all_rejected");
                tracing::warn!(
                    reason = %safe_reason,
                    "WS cancelAllRejected; marking orders_unsynced"
                );
            }
        }
        Err(e) => {
            exec.mark_orders_unsynced("ws_cancel_all_rejected_parse_error");
            tracing::warn!(
                error = %e,
                summary = %summarize_response_redacted(val),
                "failed to parse WS cancelAllRejected; marking orders_unsynced"
            );
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn apply_ws_account_snapshot(
    snap: &Value,
    symbol: &str,
    snapshot_jump_limit_usd: f64,
    hard_cap_threshold_usd: f64,
    book: &LocalOrderBook,
    exec: &mut BulkExecutor,
    inv: &mut InventoryState,
    ledger: &mut DualLedger,
    got_account_snapshot: &mut bool,
    pending_jump_reconcile: &mut bool,
    latest_equity: &mut f64,
) {
    match serde_json::from_value::<FullAccountData>(snap.clone()) {
        Ok(acct) => {
            let had_prior_snapshot = *got_account_snapshot;
            let prev_net = inv.net_size;

            // 只读观测 WS openOrders，绝不 clear 本地 live_orders
            exec.observe_ws_open_orders(&acct);
            sync_inventory(symbol, &acct, inv, "ws_account_snapshot");
            ledger.record_account_snapshot(
                "ws_account_snapshot",
                symbol,
                &acct.margin,
                inv.net_size,
                inv.avg_entry_px,
                acct.open_orders.len(),
            );
            *latest_equity = acct.margin.total_margin;
            *got_account_snapshot = true;

            // 单次快照名义额跳变检测（超过 3*level_notional*levels 或直接穿越硬上限触发线）
            if had_prior_snapshot {
                if let Some(tob) = book.top_of_book() {
                    let prev_notional = (prev_net * tob.mid_px).abs();
                    let new_notional = (inv.net_size * tob.mid_px).abs();
                    let delta_notional = ((inv.net_size - prev_net) * tob.mid_px).abs();
                    if delta_notional > snapshot_jump_limit_usd
                        || (prev_notional <= hard_cap_threshold_usd
                            && new_notional > hard_cap_threshold_usd)
                    {
                        tracing::warn!(
                            symbol,
                            prev_net_size = prev_net,
                            new_net_size = inv.net_size,
                            delta_notional_usd = delta_notional,
                            new_notional_usd = new_notional,
                            jump_limit_usd = snapshot_jump_limit_usd,
                            threshold_usd = hard_cap_threshold_usd,
                            "large single-snapshot notional jump detected; scheduling cancel_all + REST reconcile"
                        );
                        *pending_jump_reconcile = true;
                        exec.mark_orders_unsynced("ws_snapshot_notional_jump");
                    }
                }
            }
        }
        Err(e) => {
            tracing::warn!(
                error = %e,
                summary = %summarize_response_redacted(snap),
                "failed to parse WS accountSnapshot"
            );
        }
    }
}

#[cfg(test)]
#[allow(clippy::too_many_arguments)]
fn handle_ws_message(
    v: &Value,
    symbol: &str,
    now: Instant,
    snapshot_jump_limit_usd: f64,
    hard_cap_threshold_usd: f64,
    book: &mut LocalOrderBook,
    exec: &mut BulkExecutor,
    inv: &mut InventoryState,
    ledger: &mut DualLedger,
    got_account_snapshot: &mut bool,
    pending_jump_reconcile: &mut bool,
    latest_equity: &mut f64,
) {
    handle_ws_message_with_sync_ts(
        v,
        symbol,
        now,
        snapshot_jump_limit_usd,
        hard_cap_threshold_usd,
        0,
        book,
        exec,
        inv,
        ledger,
        got_account_snapshot,
        pending_jump_reconcile,
        latest_equity,
    );
}

#[allow(clippy::too_many_arguments)]
fn handle_ws_message_with_sync_ts(
    v: &Value,
    symbol: &str,
    now: Instant,
    snapshot_jump_limit_usd: f64,
    hard_cap_threshold_usd: f64,
    last_authoritative_rest_ns: u64,
    book: &mut LocalOrderBook,
    exec: &mut BulkExecutor,
    inv: &mut InventoryState,
    ledger: &mut DualLedger,
    got_account_snapshot: &mut bool,
    pending_jump_reconcile: &mut bool,
    latest_equity: &mut f64,
) {
    let mut dummy_tf = TradeFlowTracker::new(Duration::from_secs(2), Duration::from_secs(60));
    let mut dummy_pf = PostFillSideGuard::default();
    handle_ws_message_with_micro(
        v,
        symbol,
        now,
        snapshot_jump_limit_usd,
        hard_cap_threshold_usd,
        last_authoritative_rest_ns,
        book,
        &mut dummy_tf,
        &mut dummy_pf,
        exec,
        inv,
        ledger,
        got_account_snapshot,
        pending_jump_reconcile,
        latest_equity,
        None,
    );
}

#[allow(clippy::too_many_arguments)]
fn handle_ws_message_with_micro(
    v: &Value,
    symbol: &str,
    now: Instant,
    snapshot_jump_limit_usd: f64,
    hard_cap_threshold_usd: f64,
    last_authoritative_rest_ns: u64,
    book: &mut LocalOrderBook,
    trade_flow: &mut TradeFlowTracker,
    post_fill_guard: &mut PostFillSideGuard,
    exec: &mut BulkExecutor,
    inv: &mut InventoryState,
    ledger: &mut DualLedger,
    got_account_snapshot: &mut bool,
    pending_jump_reconcile: &mut bool,
    latest_equity: &mut f64,
    fill_telemetry: Option<&FillTelemetrySnapshot>,
) {
    let ty = v.get("type").and_then(Value::as_str).unwrap_or("");
    let data = v.get("data");

    match ty {
        "l2Snapshot" => {
            if let Some(b) = data.and_then(|d| d.get("book")) {
                if let Ok(payload) = serde_json::from_value::<BookPayload>(b.clone()) {
                    book.apply_snapshot(&payload, now);
                }
            }
        }
        "l2Delta" => {
            if let Some(b) = data.and_then(|d| d.get("book")) {
                if let Ok(payload) = serde_json::from_value::<BookPayload>(b.clone()) {
                    // BULK l2Delta 首帧或重同步帧可能携带 updateType == "snapshot"，须走全量快照初始化/清旧档
                    if is_l2_delta_snapshot_frame(v, data, b) {
                        book.apply_snapshot(&payload, now);
                    } else {
                        book.apply_delta(&payload, now);
                    }
                }
            }
        }
        "trades" => {
            // 喂入基于盘口报价规则的成交流毒性追踪器，并原样保留 debug 日志核验极性
            let tob_snap = book.top_of_book();
            if let Some(arr) = data.and_then(|d| d.get("trades")).and_then(Value::as_array) {
                for item in arr {
                    if let Ok(tr) = serde_json::from_value::<PublicTrade>(item.clone()) {
                        trade_flow.record_trade(now, tr.px, tr.sz, tob_snap.as_ref());
                        tracing::debug!(
                            px = tr.px,
                            sz = tr.sz,
                            raw_side = tr.side,
                            time_ns = tr.time_ns(),
                            "public_trade"
                        );
                    }
                }
            }
        }
        "account" => {
            let Some(d) = data else { return };
            let mut handled = false;

            // 优先按实盘扁平内标 `data.type` 分流（向下兼容旧外标嵌套格式）
            if let Some(inner_ty) = d.get("type").and_then(Value::as_str) {
                match inner_ty {
                    "accountSnapshot" => {
                        handled = true;
                        let snap = d.get("accountSnapshot").unwrap_or(d);
                        apply_ws_account_snapshot(
                            snap,
                            symbol,
                            snapshot_jump_limit_usd,
                            hard_cap_threshold_usd,
                            book,
                            exec,
                            inv,
                            ledger,
                            got_account_snapshot,
                            pending_jump_reconcile,
                            latest_equity,
                        );
                    }
                    "orderUpdate" => {
                        handled = true;
                        apply_ws_order_update(d, symbol, exec);
                    }
                    "fill" => {
                        handled = true;
                        apply_ws_fill_with_guard(
                            d,
                            symbol,
                            now,
                            last_authoritative_rest_ns,
                            book,
                            exec,
                            inv,
                            ledger,
                            Some(post_fill_guard),
                            fill_telemetry,
                        );
                    }
                    "positionUpdate" => {
                        handled = true;
                        apply_ws_position_update(d, symbol, inv);
                    }
                    "marginUpdate" => {
                        handled = true;
                        apply_ws_margin_update(d, inv, latest_equity);
                    }
                    "lockedAmountsUpdate" => {
                        handled = true;
                        tracing::trace!("ignored WS lockedAmountsUpdate");
                    }
                    "cancelOneRejected" => {
                        handled = true;
                        apply_ws_cancel_one_rejected(d, symbol, exec);
                    }
                    "cancelAllRejected" => {
                        handled = true;
                        apply_ws_cancel_all_rejected(d, exec);
                    }
                    _ => {}
                }
            }

            if !handled {
                // 向下兼容：外标嵌套或无 type 键的 accountSnapshot（严禁在此调用 reconcile_open_orders）
                let snap_opt = d.get("accountSnapshot").or_else(|| {
                    (d.get("margin").is_some() && d.get("positions").is_some()).then_some(d)
                });
                if let Some(snap) = snap_opt {
                    handled = true;
                    apply_ws_account_snapshot(
                        snap,
                        symbol,
                        snapshot_jump_limit_usd,
                        hard_cap_threshold_usd,
                        book,
                        exec,
                        inv,
                        ledger,
                        got_account_snapshot,
                        pending_jump_reconcile,
                        latest_equity,
                    );
                }

                if let Some(ou_val) = d.get("orderUpdate") {
                    handled = true;
                    apply_ws_order_update(ou_val, symbol, exec);
                }
                if let Some(arr) = d.get("orderUpdates").and_then(Value::as_array) {
                    handled = true;
                    for item in arr {
                        apply_ws_order_update(item, symbol, exec);
                    }
                }

                if let Some(fill_val) = d.get("fill") {
                    handled = true;
                    apply_ws_fill_with_guard(
                        fill_val,
                        symbol,
                        now,
                        last_authoritative_rest_ns,
                        book,
                        exec,
                        inv,
                        ledger,
                        Some(post_fill_guard),
                        fill_telemetry,
                    );
                }
                if let Some(arr) = d.get("fills").and_then(Value::as_array) {
                    handled = true;
                    for item in arr {
                        apply_ws_fill_with_guard(
                            item,
                            symbol,
                            now,
                            last_authoritative_rest_ns,
                            book,
                            exec,
                            inv,
                            ledger,
                            Some(post_fill_guard),
                            fill_telemetry,
                        );
                    }
                }

                if let Some(pos_val) = d.get("positionUpdate") {
                    handled = true;
                    apply_ws_position_update(pos_val, symbol, inv);
                }
                if let Some(m_val) = d.get("marginUpdate") {
                    handled = true;
                    apply_ws_margin_update(m_val, inv, latest_equity);
                }
                if d.get("lockedAmountsUpdate").is_some() {
                    handled = true;
                    tracing::trace!("ignored WS lockedAmountsUpdate");
                }
                if let Some(c1_val) = d.get("cancelOneRejected") {
                    handled = true;
                    apply_ws_cancel_one_rejected(c1_val, symbol, exec);
                }
                if let Some(ca_val) = d.get("cancelAllRejected") {
                    handled = true;
                    apply_ws_cancel_all_rejected(ca_val, exec);
                }
            }

            if !handled {
                tracing::warn!(
                    summary = %summarize_response_redacted(d),
                    "unhandled WS account payload"
                );
            }
        }
        _ => {}
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::{ExchangeConfig, InventoryConfig, RiskConfig};
    use crate::protocol::types::{
        AccountMargin, AccountOpenOrder, AccountPosition, RawBookLevel, SignedQty,
    };

    fn test_components() -> (BulkExecutor, RiskGuard, LocalOrderBook, Instant) {
        let ex_cfg = ExchangeConfig {
            symbol: "US500-USD".into(),
            rest_base_url: "http://127.0.0.1:9".into(),
            ws_url: "ws://127.0.0.1:9".into(),
            ref_feed_source: Some(RefFeedSource::None),
            lighter_rest_details_url: "http://127.0.0.1:9".into(),
            lighter_ws_url: "ws://127.0.0.1:9".into(),
            lighter_ref_symbol: "US500".into(),
            enable_hl_ref: false,
            hl_ws_url: "ws://127.0.0.1:9".into(),
            hl_ref_coin: "xyz:SP500".into(),
        };
        let risk_cfg = RiskConfig {
            hourly_loss_limit_usd: 10.0,
            daily_loss_limit_usd: 20.0,
            ws_stale_timeout_ms: 1500,
            vol_jump_window_ms: 1000,
            vol_jump_halt_bps: 5.0,
            vol_jump_cooldown_secs: 15,
            ref_basis_ema_secs: 60.0,
            ref_basis_dev_halt_bps: 5.0,
            ref_basis_warmup_secs: 60,
            ref_basis_deadband_bps: 0.6,
            ref_basis_retreat_trigger_bps: 1.5,
            ref_basis_retreat_bps: 0.8,
            lighter_fast_window_ms: 200,
            lighter_fast_cancel_bps: 2.0,
            lighter_slow_window_ms: 1000,
            lighter_slow_retreat_bps: 2.0,
            lighter_slow_retreat_edge_bps: 1.0,
            lighter_slow_cancel_bps: 3.0,
            lighter_one_sided_cooldown_ms: 1000,
            event_naked_expose_bps: 0.22,
            obi_levels: 5,
            obi_retreat_trigger: 0.60,
            obi_max_retreat_bps: 0.45,
            obi_pause_trigger: 0.90,
            local_vol_widen_start_bps: 1.20,
            local_vol_widen_max_bps: 0.80,
            trade_sweep_window_ms: 2000,
            trade_sweep_pause_notional_usd: 20_000.0,
            twap_window_secs: 60,
            twap_min_notional_usd: 30_000.0,
            twap_imbalance_trigger: 0.65,
            twap_retreat_bps: 0.40,
            flatten_timeout_secs: 120,
            flatten_log_interval_secs: 30,
            max_plausible_notional_to_equity_ratio: 5.0,
            max_open_orders: None,
            quote_actions_per_sec: 3.0,
            quote_burst: 10.0,
            cancel_reserve_actions_per_sec: 1.0,
            cancel_reserve_burst: 16.0,
        };
        let inv_cfg = InventoryConfig {
            hard_cap_usd: 250.0,
            hard_cap_buffer_ratio: 1.15,
            soft_cap_ratio: 0.70,
            base_skew_bps_at_full: 0.80,
            flatten_extra_skew_bps: 0.30,
            asym_retreat_start_ratio: 0.20,
            asym_retreat_min_bps: 0.20,
            asym_retreat_max_bps: 0.60,
            long_aging_start_secs: 900,
            long_aging_skew_bps_per_min: 0.04,
            long_aging_max_extra_skew_bps: 1.20,
            short_aging_start_secs: 900,
            short_aging_skew_bps_per_min: 0.04,
            short_aging_max_extra_skew_bps: 1.20,
            post_fill_same_side_cooldown_ms: 1500,
            post_fill_window_secs: 20,
            post_fill_step_back_bps: 0.25,
            post_fill_max_step_back_bps: 0.75,
        };
        let creds = Credentials {
            account_pubkey: "TestAccountPubkey".into(),
            signer_secret_b58: "TestSecretKey".into(),
        };
        let signer = Arc::new(BulkSigner::new(&creds).unwrap());
        let exec = BulkExecutor::new(&ex_cfg, &risk_cfg, 4, signer).unwrap();
        let mut guard = RiskGuard::new(risk_cfg, inv_cfg);
        guard.set_account_reconciled(true);

        let now = Instant::now();
        let mut book = LocalOrderBook::new();
        book.apply_snapshot(
            &BookPayload {
                symbol: Some("US500-USD".into()),
                timestamp: 1000,
                levels: [
                    vec![RawBookLevel::Arr(7350.0, 5.0)],
                    vec![RawBookLevel::Arr(7350.5, 5.0)],
                ],
            },
            now,
        );
        (exec, guard, book, now)
    }

    fn mk_rest_acct(pos_sz: f64, margin_notional: f64, open_order_count: usize) -> FullAccountData {
        let open_orders = (0..open_order_count)
            .map(|i| AccountOpenOrder {
                symbol: "US500-USD".into(),
                order_id: format!("oid_{i}"),
                price: 7350.0,
                original_size: SignedQty(0.01),
                size: SignedQty(0.01),
                filled_size: 0.0,
                order_type: Some("limit".into()),
                tif: Some("ALO".into()),
                status: Some("working".into()),
                iso: false,
                iso_pubkey: None,
            })
            .collect();
        let positions = if pos_sz.abs() > 1e-12 {
            vec![AccountPosition {
                symbol: "US500-USD".into(),
                size: SignedQty(pos_sz),
                price: 7350.0,
                iso: false,
                iso_pubkey: None,
            }]
        } else {
            vec![]
        };
        FullAccountData {
            kind: Some("MasterEOA".into()),
            margin: AccountMargin {
                total_margin: 400.0,
                available_margin: 380.0,
                transferable_balance: 380.0,
                margin_used: 20.0,
                notional: margin_notional,
                ..Default::default()
            },
            positions,
            open_orders,
            leverage_settings: vec![],
        }
    }

    #[test]
    fn flatten_exit_defers_when_rest_reconcile_fails() {
        let (mut exec, mut guard, book, now) = test_components();
        let mut inv = InventoryState::default();
        let mut equity = 400.0;

        let dec = resolve_flatten_exit(
            Err("timeout"),
            "US500-USD",
            now,
            &book,
            &RefBasisState::default(),
            400.0,
            400.0,
            &mut exec,
            &mut inv,
            &mut guard,
            &mut equity,
        );
        assert_eq!(dec, FlattenExitDecision::Defer("post_flatten_reconcile_failed"));
    }

    #[test]
    fn flatten_exit_blocks_when_exchange_still_over_cap_or_over_soft_cap() {
        let (mut exec, mut guard, book, now) = test_components();
        let mut inv = InventoryState::default();
        let mut equity = 400.0;

        // 1. REST 对账发现挂单数 5 > cap(4) -> 阻止恢复双边
        let over_cap_acct = mk_rest_acct(0.01, 73.5, 5);
        let dec1 = resolve_flatten_exit(
            Ok(&over_cap_acct),
            "US500-USD",
            now,
            &book,
            &RefBasisState::default(),
            400.0,
            400.0,
            &mut exec,
            &mut inv,
            &mut guard,
            &mut equity,
        );
        assert_eq!(
            dec1,
            FlattenExitDecision::Defer("post_flatten_open_orders_unhealthy")
        );

        // 2. REST 对账挂单正常(0)，但真实仓位仍超硬上限(0.040 -> ~294 USD) -> 重评为 ReduceOnlyFlatten
        let still_heavy_acct = mk_rest_acct(0.040, 294.0, 0);
        let dec2 = resolve_flatten_exit(
            Ok(&still_heavy_acct),
            "US500-USD",
            now,
            &book,
            &RefBasisState::default(),
            400.0,
            400.0,
            &mut exec,
            &mut inv,
            &mut guard,
            &mut equity,
        );
        assert_eq!(
            dec2,
            FlattenExitDecision::Reevaluated(RiskVerdict::ReduceOnlyFlatten(
                "inventory_hard_cap_exceeded"
            ))
        );

        // 2b. REST 对账挂单正常(0)，真实仓位在软上限与硬上限之间(0.028 -> ~205.8 USD >= 175) -> 仍保持减仓
        let still_above_soft_acct = mk_rest_acct(0.028, 205.8, 0);
        let dec2b = resolve_flatten_exit(
            Ok(&still_above_soft_acct),
            "US500-USD",
            now,
            &book,
            &RefBasisState::default(),
            400.0,
            400.0,
            &mut exec,
            &mut inv,
            &mut guard,
            &mut equity,
        );
        assert_eq!(
            dec2b,
            FlattenExitDecision::Reevaluated(RiskVerdict::ReduceOnlyFlatten(
                "inventory_hard_cap_flattening"
            ))
        );

        // 3. REST 对账确认仓位回到软上限以下(0.015 -> ~110 USD)且挂单 <= cap -> 允许恢复双边
        let clean_acct = mk_rest_acct(0.015, 110.25, 0);
        let dec3 = resolve_flatten_exit(
            Ok(&clean_acct),
            "US500-USD",
            now,
            &book,
            &RefBasisState::default(),
            400.0,
            400.0,
            &mut exec,
            &mut inv,
            &mut guard,
            &mut equity,
        );
        assert_eq!(dec3, FlattenExitDecision::ResumeNormal);
    }

    #[test]
    fn ws_account_inner_tag_routes_all_seven_mainnet_payloads() {
        let (mut exec, _guard, mut book, now) = test_components();
        let tmp_dir = std::env::temp_dir().join(format!(
            "bulk_us500_ws_test_{}",
            now_unix_ns()
        ));
        let mut ledger = DualLedger::new(tmp_dir.to_str().unwrap(), 0.5).unwrap();
        let mut inv = InventoryState::default();
        let mut got_snap = false;
        let mut pending_jump = false;
        let mut latest_equity = 0.0;

        // 宏而不是长生命周期闭包：每次调用结束后释放对 exec/inv 的可变借用，断言才能穿插其间。
        macro_rules! dispatch {
            ($data:expr) => {{
                let data = $data;
                let envelope = json!({
                    "type": "account",
                    "topic": "account.<REDACTED>",
                    "data": data
                });
                handle_ws_message(
                    &envelope,
                    "US500-USD",
                    now,
                    180.0,
                    287.5,
                    &mut book,
                    &mut exec,
                    &mut inv,
                    &mut ledger,
                    &mut got_snap,
                    &mut pending_jump,
                    &mut latest_equity,
                );
            }};
        }

        // 1. marginUpdate + lockedAmountsUpdate + positionUpdate（2026-12-04 L8/L9/L10 脱敏样本）
        dispatch!(json!({
            "availableMargin": 299.37254703123676, "bufferedMargin": 0.8680171172014018,
            "executionImpact": -0.027735, "fees": -0.783347, "funding": -0.041034457,
            "marginBufferRate": 0.05, "marginUsed": 0.8266829687632398,
            "notional": 20.667074219080995, "realizedPnl": 0.363286,
            "totalMargin": 300.19923, "transferableBalance": 299.29350888279856,
            "type": "marginUpdate", "unrealizedPnl": -0.009969
        }));
        assert!((latest_equity - 300.19923).abs() < 1e-9);
        assert!(!inv.snapshot_synced, "marginUpdate must not mark atomic snapshot_synced");

        dispatch!(json!({"lockedAmounts": [], "type": "lockedAmountsUpdate"}));

        dispatch!(json!({
            "fairPrice": 7365.0833704, "fees": 0.0, "funding": 0.0, "impact": 13.4199,
            "iso": false, "lambda": 0.04, "leverage": 25.0, "liquidationPrice": 114047.8678982891,
            "maintenanceMargin": 0.8266829687632398, "notional": -20.66716044567944,
            "price": 7361.52492005, "realizedPnl": -0.00024719, "reserve": [65.0, 0.25],
            "riskAllocation": 300.19923, "size": -0.0028061, "symbol": "US500-USD",
            "type": "positionUpdate", "unrealizedPnl": -0.009985367527133528,
            "worstCaseMaintenanceMargin": 0.8266864178271776
        }));
        assert!((inv.net_size - (-0.0028061)).abs() < 1e-12);
        assert!((inv.avg_entry_px - 7361.52492005).abs() < 1e-9);
        assert!(!inv.snapshot_synced, "positionUpdate must not mark atomic snapshot_synced");

        // 2. orderUpdate: resting 写入 live_orders，working 更新剩余量，filled / partiallyFilled / cancelled / rejectedCrossing 移除
        dispatch!(json!({
            "fillSz": 0.0, "iso": false, "mk": true,
            "oid": "Aih3SxMQycVaToa1yWHKKmQrjBqCXYKVBxVHESKniDAX",
            "origSz": 0.00815005, "ot": "limit", "px": 7361.921, "r": false,
            "status": "resting", "sym": "US500-USD", "sz": 0.00815005,
            "tif": "postOnly", "trigger": null, "ts": 1796389100000000000_u64,
            "type": "orderUpdate", "vwap": 0.0
        }));
        dispatch!(json!({
            "fillSz": 0.0, "iso": false, "mk": true,
            "oid": "EEteX2estRZWHcpimmbNaJuuac1Z6E2iZNUYrFR15Qtf",
            "origSz": -0.00814955, "ot": "limit", "px": 7362.371, "r": false,
            "status": "resting", "sym": "US500-USD", "sz": -0.00814955,
            "tif": "postOnly", "trigger": null, "ts": 1796389100000000000_u64,
            "type": "orderUpdate", "vwap": 0.0
        }));
        assert_eq!(exec.live_orders.len(), 2);

        // 3. fill（reasonCode: 0）实时更新净仓并记录去重账本，重复推送不重复累加
        let buy_fill = json!({
            "counterpartyHint": "<REDACTED>", "fee": 0.0, "isBuy": true, "iso": false,
            "maker": true, "orderId": "Aih3SxMQycVaToa1yWHKKmQrjBqCXYKVBxVHESKniDAX",
            "price": 7361.921, "reasonCode": 0, "size": 0.00815005, "symbol": "US500-USD",
            "timestamp": 1796389105048040133_u64, "tradeId": "1017846864:5", "type": "fill"
        });
        dispatch!(buy_fill.clone());
        let expected_after_buy = -0.0028061 + 0.00815005;
        assert!((inv.net_size - expected_after_buy).abs() < 1e-12);
        // 幂等去重：同 tradeId 再推一次不得重复加仓
        dispatch!(buy_fill);
        assert!((inv.net_size - expected_after_buy).abs() < 1e-12);

        // 4. orderUpdate:filled 移除 Aih3
        dispatch!(json!({
            "fillSz": 0.00815005, "iso": false, "mk": true,
            "oid": "Aih3SxMQycVaToa1yWHKKmQrjBqCXYKVBxVHESKniDAX",
            "origSz": 0.00815005, "ot": "limit", "px": 7361.921, "r": false,
            "status": "filled", "sym": "US500-USD", "sz": 0.0,
            "tif": "postOnly", "trigger": null, "ts": 1796389105048040133_u64,
            "type": "orderUpdate", "vwap": 7361.921
        }));
        assert_eq!(exec.live_orders.len(), 1);
        assert!(!exec.live_orders.contains_key("Aih3SxMQycVaToa1yWHKKmQrjBqCXYKVBxVHESKniDAX"));

        // 5. cancelOneRejected (order not found) 移除残余 EEte 且不标 unsynced
        dispatch!(json!({
            "iso": false,
            "orderId": "EEteX2estRZWHcpimmbNaJuuac1Z6E2iZNUYrFR15Qtf",
            "reason": "order not found: EEteX2estRZWHcpimmbNaJuuac1Z6E2iZNUYrFR15Qtf",
            "symbol": "US500-USD",
            "timestamp": 1796389105384246428_u64,
            "type": "cancelOneRejected"
        }));
        assert!(exec.live_orders.is_empty());
        assert!(!exec.is_orders_unsynced());

        // 6. cancelAllRejected (no orders found) 不标 unsynced
        dispatch!(json!({
            "iso": false,
            "reason": "no orders found for symbols: [\"US500-USD\"], for pubkey: <REDACTED>",
            "timestamp": 1796391054136514583_u64,
            "type": "cancelAllRejected"
        }));
        assert!(!exec.is_orders_unsynced());

        // 7. orderUpdate:working 极小残量仍保留在 live_orders，随后 partiallyFilled 移除
        dispatch!(json!({
            "fillSz": 0.00814675, "iso": false, "mk": true,
            "oid": "3UyFm8NMKRSefobadk3NSZsD3KZ9CP8YMryGuNg44vsE",
            "origSz": -0.00814676, "ot": "limit", "px": 7354.923, "r": true,
            "status": "working", "sym": "US500-USD", "sz": -9.999999999940612e-9,
            "tif": "postOnly", "trigger": null, "ts": 1796390907128057194_u64,
            "type": "orderUpdate", "vwap": 7354.923
        }));
        assert!(exec.live_orders.contains_key("3UyFm8NMKRSefobadk3NSZsD3KZ9CP8YMryGuNg44vsE"));

        dispatch!(json!({
            "fillSz": 0.00814676, "iso": false, "mk": true,
            "oid": "3UyFm8NMKRSefobadk3NSZsD3KZ9CP8YMryGuNg44vsE",
            "origSz": -0.00814676, "ot": "limit", "px": 7354.923, "r": true,
            "status": "partiallyFilled", "sym": "US500-USD", "sz": -1e-9,
            "tif": "postOnly", "trigger": null, "ts": 1796390907200000000_u64,
            "type": "orderUpdate", "vwap": 7354.923
        }));
        assert!(!exec.live_orders.contains_key("3UyFm8NMKRSefobadk3NSZsD3KZ9CP8YMryGuNg44vsE"));

        let _ = std::fs::remove_dir_all(&tmp_dir);
    }

    #[test]
    fn ws_account_snapshot_never_clears_live_orders_on_empty_or_fewer_orders() {
        let (mut exec, _guard, mut book, now) = test_components();
        let tmp_dir = std::env::temp_dir().join(format!(
            "bulk_us500_ws_snap_test_{}",
            now_unix_ns()
        ));
        let mut ledger = DualLedger::new(tmp_dir.to_str().unwrap(), 0.5).unwrap();
        let mut inv = InventoryState::default();
        let mut got_snap = false;
        let mut pending_jump = false;
        let mut latest_equity = 300.0;

        // 先通过 REST 写入 2 个活单
        exec.reconcile_open_orders(&mk_rest_acct(0.0, 0.0, 2));
        assert_eq!(exec.live_orders.len(), 2);

        // 收到扁平内标 type="accountSnapshot" 但 openOrders 为空 -> 绝不 clear 本地活单，只标 unsynced
        let snap_env = json!({
            "type": "account",
            "data": {
                "type": "accountSnapshot",
                "margin": {
                    "totalMargin": 300.0,
                    "availableMargin": 300.0,
                    "transferableBalance": 300.0,
                    "marginUsed": 0.0,
                    "notional": 0.0
                },
                "positions": [],
                "openOrders": []
            }
        });
        handle_ws_message(
            &snap_env,
            "US500-USD",
            now,
            180.0,
            287.5,
            &mut book,
            &mut exec,
            &mut inv,
            &mut ledger,
            &mut got_snap,
            &mut pending_jump,
            &mut latest_equity,
        );
        assert!(got_snap);
        assert_eq!(exec.live_orders.len(), 2);
        assert!(exec.is_orders_unsynced());

        let _ = std::fs::remove_dir_all(&tmp_dir);
    }

    #[test]
    fn quote_tob_for_cycle_strips_own_top_order_and_returns_none_if_only_self_remains() {
        let (mut exec, _guard, mut book, now) = test_components();
        book.apply_snapshot(
            &BookPayload {
                symbol: Some("US500-USD".into()),
                timestamp: 2000,
                levels: [
                    vec![
                        RawBookLevel::Arr(7266.077, 0.008257),
                        RawBookLevel::Arr(7265.961, 0.074900),
                    ],
                    vec![RawBookLevel::Arr(7266.859, 0.255800)],
                ],
            },
            now,
        );
        exec.live_orders.insert(
            "own_bid".into(),
            LiveOrder {
                oid: "own_bid".into(),
                is_buy: true,
                price: 7266.077,
                remaining_abs_sz: 0.008257,
                mid_at_quote: None,
            },
        );
        let tob = quote_tob_for_cycle(&book, &exec.live_orders, QuoteMode::Normal).unwrap();
        assert!((tob.bid_px - 7265.961).abs() < 1e-6);

        // 若全买盘只剩自己挂单 -> Normal 模式返回 None（避免对着自己定价）
        book.apply_snapshot(
            &BookPayload {
                symbol: Some("US500-USD".into()),
                timestamp: 3000,
                levels: [
                    vec![RawBookLevel::Arr(7266.077, 0.008257)],
                    vec![RawBookLevel::Arr(7266.859, 0.255800)],
                ],
            },
            now,
        );
        assert!(quote_tob_for_cycle(&book, &exec.live_orders, QuoteMode::Normal).is_none());
        // ForceReduceOnly 仍可安全回退到完整盘口顶档
        assert!(quote_tob_for_cycle(&book, &exec.live_orders, QuoteMode::ForceReduceOnly).is_some());
    }

    #[test]
    fn sync_hysteresis_clears_filled_or_missing_sides_to_prevent_silent_unquoted_strike() {
        let mut live = std::collections::HashMap::new();
        let mut hyst = HysteresisState {
            last_bid_px: Some(7350.0),
            last_bid_sz: Some(0.008),
            last_ask_px: Some(7350.5),
            last_ask_sz: Some(0.008),
        };
        // 模拟买单被吃光后 live_orders 只剩卖单 -> 买侧 hyst 必须被清空，否则会误返回 SideAction::Keep
        live.insert(
            "ask_1".into(),
            LiveOrder {
                oid: "ask_1".into(),
                is_buy: false,
                price: 7350.5,
                remaining_abs_sz: 0.008,
                mid_at_quote: None,
            },
        );
        sync_hysteresis_with_live_orders(&mut hyst, &live);
        assert!(hyst.last_bid_px.is_none() && hyst.last_bid_sz.is_none());
        assert_eq!(hyst.last_ask_px, Some(7350.5));
    }

    #[test]
    fn l2_delta_with_snapshot_update_type_initializes_book_and_clears_ghost_levels() {
        let (mut exec, _guard, mut book, now) = test_components();
        book.clear();
        assert!(!book.is_initialized());

        let tmp_dir = std::env::temp_dir().join("bulk_l2delta_snap_test");
        let mut ledger = DualLedger::new(tmp_dir.to_str().unwrap(), 0.5).unwrap();
        let mut inv = InventoryState::default();
        let mut got_snap = false;
        let mut jump = false;
        let mut eq = 400.0;

        // 首帧到达的是 l2Delta 但携带 updateType = "snapshot"，且含 n: 0, sz > 0 档位
        let delta_snap = json!({
            "type": "l2Delta",
            "data": {
                "updateType": "snapshot",
                "book": {
                    "symbol": "US500-USD",
                    "timestamp": 5000_u64,
                    "levels": [
                        [{"px": 7350.0, "sz": 1.5, "n": 0}],
                        [{"px": 7350.5, "sz": 2.0, "n": 0}]
                    ]
                }
            }
        });
        handle_ws_message_with_sync_ts(
            &delta_snap,
            "US500-USD",
            now,
            180.0,
            287.5,
            0,
            &mut book,
            &mut exec,
            &mut inv,
            &mut ledger,
            &mut got_snap,
            &mut jump,
            &mut eq,
        );
        assert!(book.is_initialized(), "l2Delta snapshot must initialize empty book");
        let tob = book.top_of_book().unwrap();
        assert!((tob.bid_px - 7350.0).abs() < 1e-6);
        assert!((tob.ask_px - 7350.5).abs() < 1e-6);

        let _ = std::fs::remove_dir_all(&tmp_dir);
    }

    #[test]
    fn delayed_pre_rest_reconcile_ws_fill_records_ledger_without_double_counting_inventory() {
        let (exec, _guard, book, now) = test_components();
        let tmp_dir = std::env::temp_dir().join("bulk_delayed_fill_dedup_test");
        let mut ledger = DualLedger::new(tmp_dir.to_str().unwrap(), 0.5).unwrap();
        // 假设 t=2000ns 已通过 REST fullAccount 同步出真实仓位 +0.008
        let mut inv = InventoryState {
            net_size: 0.008,
            snapshot_synced: true,
            ..Default::default()
        };
        let rest_sync_ns = 2_000_000_000_000_000_000_u64;
        // t=1500ns 发生的老成交在 REST 返回后才从 WS 姗姗来迟：记账本，但严禁再次 +0.008 变 +0.016！
        let stale_fill = json!({
            "tradeId": "1017846864:99",
            "symbol": "US500-USD",
            "orderId": "oid_1",
            "price": 7350.0,
            "size": 0.008,
            "fee": 0.0,
            "isBuy": true,
            "timestamp": 1_500_000_000_000_000_000_u64,
            "maker": true
        });
        apply_ws_fill(
            &stale_fill,
            "US500-USD",
            now,
            rest_sync_ns,
            &book,
            &exec,
            &mut inv,
            &mut ledger,
        );
        assert!((inv.net_size - 0.008).abs() < 1e-12, "must not double count stale fill");

        // t=2500ns 的新成交正常累加至 +0.016
        let fresh_fill = json!({
            "tradeId": "1017846864:100",
            "symbol": "US500-USD",
            "orderId": "oid_2",
            "price": 7350.0,
            "size": 0.008,
            "fee": 0.0,
            "isBuy": true,
            "timestamp": 2_500_000_000_000_000_000_u64,
            "maker": true
        });
        apply_ws_fill(
            &fresh_fill,
            "US500-USD",
            now,
            rest_sync_ns,
            &book,
            &exec,
            &mut inv,
            &mut ledger,
        );
        assert!((inv.net_size - 0.016).abs() < 1e-12);
        let _ = std::fs::remove_dir_all(&tmp_dir);
    }

    #[test]
    fn post_fill_guard_blocks_instant_reload_and_steps_back_consecutive_sweeps() {
        let raw = include_str!("../config.example.toml");
        let cfg: AppConfig = toml::from_str(raw).unwrap();
        let mut pfg = PostFillSideGuard::default();
        let t0 = Instant::now();

        // 1. 首笔卖单成交：1200ms 内短暂暂停同侧补仓，冷却结束后首笔不附加外退 (0.0 bps) 以保持顶档成交率
        pfg.record_fill(false, t0);
        let d_immediate = pfg.evaluate(t0 + Duration::from_millis(250), &cfg.inventory);
        assert!(d_immediate.pause_ask);
        assert!(!d_immediate.pause_bid);
        assert_eq!(d_immediate.extra_ask_edge_bps, 0.0);

        // 2. 6s 后同侧连续挨第 2 枪（无买单往返）：激活单边连击退避 +0.25 bps；第 3 枪升至 +0.50 bps
        let t1 = t0 + Duration::from_secs(6);
        pfg.record_fill(false, t1);
        let d_streak2 = pfg.evaluate(t1 + Duration::from_millis(1300), &cfg.inventory);
        assert!(!d_streak2.pause_ask);
        assert!((d_streak2.extra_ask_edge_bps - 0.25).abs() < 1e-9);

        let t2 = t0 + Duration::from_secs(12);
        pfg.record_fill(false, t2);
        let d_streak3 = pfg.evaluate(t2 + Duration::from_millis(1300), &cfg.inventory);
        assert!((d_streak3.extra_ask_edge_bps - 0.50).abs() < 1e-9);

        // 3. 一旦发生对侧买单成交（双边健康往返），卖侧连击退避立即清零！
        let t3 = t0 + Duration::from_secs(14);
        pfg.record_fill(true, t3);
        let d_pingpong = pfg.evaluate(t3 + Duration::from_millis(1300), &cfg.inventory);
        assert_eq!(d_pingpong.extra_ask_edge_bps, 0.0);
        assert_eq!(d_pingpong.extra_bid_edge_bps, 0.0);
    }

    #[test]
    fn event_driven_defense_cancels_naked_and_sweep_while_exempting_intentional_1tick_reduce() {
        let (mut exec, _guard, mut book, t0) = test_components();
        let raw = include_str!("../config.example.toml");
        let cfg: AppConfig = toml::from_str(raw).unwrap();
        let mut tf = TradeFlowTracker::new(Duration::from_secs(2), Duration::from_secs(60));
        let mut inv = InventoryState::default();

        // 挂一笔买单在 7350.00（与外部 BBO 齐平）：
        // 1) 外部买一小幅微抖下撤至 7349.93（仅 0.095 bps < 0.22 bps）-> 必须静默忽略，防止微抖噪声刷撤单！
        exec.live_orders.insert(
            "bid_1".into(),
            LiveOrder {
                oid: "bid_1".into(),
                is_buy: true,
                price: 7350.0,
                remaining_abs_sz: 0.02,
                mid_at_quote: Some(7350.25),
            },
        );
        book.apply_snapshot(
            &BookPayload {
                symbol: Some("US500-USD".into()),
                timestamp: 1500,
                levels: [
                    vec![
                        RawBookLevel::Arr(7350.0, 0.02),
                        RawBookLevel::Arr(7349.93, 5.0),
                    ],
                    vec![RawBookLevel::Arr(7350.5, 5.0)],
                ],
            },
            t0 + Duration::from_millis(20),
        );
        let d_jitter = evaluate_event_driven_defense(
            t0 + Duration::from_millis(20),
            &book,
            &exec,
            &mut tf,
            &inv,
            &cfg.risk,
            0.001,
            None,
            None,
        );
        assert_eq!(d_jitter, EventDefenseDecision::None);

        // 2) 外部买一真实下撤到 7349.80（裸露 ~0.272 bps > 0.22 bps）-> 立即触发单侧快撤
        book.apply_snapshot(
            &BookPayload {
                symbol: Some("US500-USD".into()),
                timestamp: 2000,
                levels: [
                    vec![
                        RawBookLevel::Arr(7350.0, 0.02), // 仅剩我们自己的买单
                        RawBookLevel::Arr(7349.80, 5.0), // 外部真实买一已撤退
                    ],
                    vec![RawBookLevel::Arr(7350.5, 5.0)],
                ],
            },
            t0 + Duration::from_millis(50),
        );
        let d1 = evaluate_event_driven_defense(
            t0 + Duration::from_millis(50),
            &book,
            &exec,
            &mut tf,
            &inv,
            &cfg.risk,
            0.001,
            None,
            None,
        );
        assert_eq!(
            d1,
            EventDefenseDecision::CancelSides {
                cancel_bid: Some("event_naked_bid_exposed"),
                cancel_ask: None,
            }
        );

        // 冷却期内（<300ms）不重复触发买侧快撤
        let d_cd = evaluate_event_driven_defense(
            t0 + Duration::from_millis(150),
            &book,
            &exec,
            &mut tf,
            &inv,
            &cfg.risk,
            0.001,
            Some(t0 + Duration::from_millis(50)),
            None,
        );
        assert_eq!(d_cd, EventDefenseDecision::None);

        // 验证主动 1-tick 减仓插队豁免：空仓持仓 + 挂单仅高出外部买一 1 tick（0.001）且有 1-tick 标记 -> 不误撤
        exec.live_orders.clear();
        let resp_json = json!({
            "status": "ok",
            "response": { "data": { "statuses": [ { "resting": { "oid": "bid_reduce_1tick" } } ] } }
        });
        let resp: crate::protocol::types::OrderResponse =
            serde_json::from_value(resp_json.clone()).unwrap();
        exec.apply_batch_order_response_with_meta(
            &[],
            &[DesiredQuote {
                is_buy: true,
                price: 7349.851,
                size: 0.02,
                reduce_only: true,
            }],
            Some(7350.175),
            true,
            false,
            &resp,
            &resp_json,
        );
        book.apply_snapshot(
            &BookPayload {
                symbol: Some("US500-USD".into()),
                timestamp: 3000,
                levels: [
                    vec![
                        RawBookLevel::Arr(7349.851, 0.02),
                        RawBookLevel::Arr(7349.85, 5.0),
                    ],
                    vec![RawBookLevel::Arr(7350.5, 5.0)],
                ],
            },
            t0 + Duration::from_millis(400),
        );
        inv.net_size = -0.02;
        let d_exempt = evaluate_event_driven_defense(
            t0 + Duration::from_millis(400),
            &book,
            &exec,
            &mut tf,
            &inv,
            &cfg.risk,
            0.001,
            None,
            None,
        );
        assert_eq!(d_exempt, EventDefenseDecision::None);

        // 验证 2s 大额买扫单瞬时快撤卖侧
        exec.live_orders.insert(
            "ask_1".into(),
            LiveOrder {
                oid: "ask_1".into(),
                is_buy: false,
                price: 7350.5,
                remaining_abs_sz: 0.02,
                mid_at_quote: Some(7350.175),
            },
        );
        let tob_snap = book.top_of_book();
        tf.record_trade(t0 + Duration::from_millis(450), 7350.5, 4.0, tob_snap.as_ref());
        let d_sweep = evaluate_event_driven_defense(
            t0 + Duration::from_millis(460),
            &book,
            &exec,
            &mut tf,
            &inv,
            &cfg.risk,
            0.001,
            None,
            None,
        );
        assert_eq!(
            d_sweep,
            EventDefenseDecision::CancelSides {
                cancel_bid: None,
                cancel_ask: Some("event_trade_sweep_up"),
            }
        );
    }

    #[test]
    fn degraded_throttle_prioritizes_naked_retreat_and_reducing_side() {
        let tob = TopOfBook {
            bid_px: 7350.0,
            bid_sz: 5.0,
            ask_px: 7350.5,
            ask_sz: 5.0,
            mid_px: 7350.25,
            spread_bps: 0.68,
        };
        let bid_qs = vec![DesiredQuote {
            is_buy: true,
            price: 7349.95,
            size: 0.02,
            reduce_only: false,
        }];
        let ask_qs = vec![DesiredQuote {
            is_buy: false,
            price: 7350.55,
            size: 0.02,
            reduce_only: false,
        }];

        // 1. 买单裸露在 7350.20（高于外部买一 7350.00）且需要回退，即使当前多仓（卖侧为减仓侧），买侧裸露回退仍是 Tier 3 最高优！
        let mut live = std::collections::HashMap::new();
        live.insert(
            "b1".into(),
            LiveOrder {
                oid: "b1".into(),
                is_buy: true,
                price: 7350.20,
                remaining_abs_sz: 0.02,
                mid_at_quote: Some(7350.25),
            },
        );
        live.insert(
            "a1".into(),
            LiveOrder {
                oid: "a1".into(),
                is_buy: false,
                price: 7350.50,
                remaining_abs_sz: 0.02,
                mid_at_quote: Some(7350.25),
            },
        );
        let mut inv = InventoryState::default();
        inv.net_size = 0.02; // long -> ask is reducing
        assert_eq!(
            select_degraded_side_for_throttle(2.5, 2, 2, &bid_qs, &ask_qs, &tob, &inv, &live, 0.001),
            Some(true)
        );

        // 2. 双边都未裸露，当前多仓 -> 卖侧（减仓侧 Tier 2）优先于买侧（Tier 1）
        live.get_mut("b1").unwrap().price = 7350.0;
        assert_eq!(
            select_degraded_side_for_throttle(2.5, 2, 2, &bid_qs, &ask_qs, &tob, &inv, &live, 0.001),
            Some(false)
        );

        // 3. 令牌连单边都不够（< 2.0）-> 返回 None
        assert_eq!(
            select_degraded_side_for_throttle(1.5, 2, 2, &bid_qs, &ask_qs, &tob, &inv, &live, 0.001),
            None
        );
    }
}
