// arcus-rwa-mm/src/telemetry/ledger.rs
#![allow(dead_code)]

use crate::execution::arcus_ws_exec::{AccountExecutionState, ExecEvent, ExecOpKind};
use crate::marketdata::arcus_ws::ArcusMarketStore;
use crate::marketdata::now_ms;
use crate::protocol::UserFillRecord;
use rust_decimal::Decimal;
use serde_json::{json, Value};
use std::collections::{HashMap, VecDeque};
use std::fs::{self, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{broadcast, watch, RwLock};
use tracing::{info, warn};

const MARKOUT_HORIZONS_SECS: [u64; 3] = [1, 5, 30];
const RTT_WINDOW_CAP: usize = 1_000;

#[derive(Debug, Clone)]
pub struct PendingMarkout {
    pub due_ms: u64,
    pub horizon_secs: u64,
    pub trade_id: String,
    pub market_id: u32,
    pub symbol: String,
    pub is_buy: bool,
    pub fill_price: Decimal,
    pub size: Decimal,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FillEdgeMetrics {
    pub spread_capture_bps: Decimal,
    pub spread_capture_usd: Decimal,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MarkoutResult {
    pub horizon_secs: u64,
    pub markout_bps: Decimal,
    pub markout_usd: Decimal,
    pub ref_mid: Decimal,
}

#[derive(Debug, Clone, Copy)]
pub struct RttPercentiles {
    pub count: usize,
    pub p50_ms: f64,
    pub p95_ms: f64,
    pub p99_ms: f64,
}

/// 纯点差捕获：买单以低于 mid 成交为正，卖单以高于 mid 成交为正
pub fn compute_spread_capture(is_buy: bool, fill_price: Decimal, size: Decimal, mid_at_fill: Decimal) -> FillEdgeMetrics {
    if mid_at_fill <= Decimal::ZERO || size <= Decimal::ZERO {
        return FillEdgeMetrics {
            spread_capture_bps: Decimal::ZERO,
            spread_capture_usd: Decimal::ZERO,
        };
    }
    let price_diff = if is_buy {
        mid_at_fill - fill_price
    } else {
        fill_price - mid_at_fill
    };
    let bps = (price_diff / mid_at_fill) * Decimal::from(10_000);
    let usd = price_diff * size;
    FillEdgeMetrics {
        spread_capture_bps: bps,
        spread_capture_usd: usd,
    }
}

/// 事后 Markout：买单后价格上涨为正，卖单后价格下跌为正
pub fn compute_markout(
    horizon_secs: u64,
    is_buy: bool,
    fill_price: Decimal,
    size: Decimal,
    mid_after: Decimal,
) -> MarkoutResult {
    if fill_price <= Decimal::ZERO || mid_after <= Decimal::ZERO || size <= Decimal::ZERO {
        return MarkoutResult {
            horizon_secs,
            markout_bps: Decimal::ZERO,
            markout_usd: Decimal::ZERO,
            ref_mid: mid_after,
        };
    }
    let diff = if is_buy {
        mid_after - fill_price
    } else {
        fill_price - mid_after
    };
    let bps = (diff / fill_price) * Decimal::from(10_000);
    let usd = diff * size;
    MarkoutResult {
        horizon_secs,
        markout_bps: bps,
        markout_usd: usd,
        ref_mid: mid_after,
    }
}

/// 计算有限样本的 P50 / P95 / P99 分位（ms）
pub fn compute_rtt_percentiles(samples: &VecDeque<f64>) -> Option<RttPercentiles> {
    if samples.is_empty() {
        return None;
    }
    let mut sorted: Vec<f64> = samples.iter().copied().collect();
    sorted.sort_by(|a, b| a.total_cmp(b));
    let n = sorted.len();
    let pick = |q: f64| -> f64 {
        let idx = (((n - 1) as f64) * q).round() as usize;
        sorted[idx.min(n - 1)]
    };
    Some(RttPercentiles {
        count: n,
        p50_ms: pick(0.50),
        p95_ms: pick(0.95),
        p99_ms: pick(0.99),
    })
}

/// 策略热路径无锁原子计数器（统计 BULK / Lighter 双快锚有效率、跳价撤单与基差防御触发次数）
#[derive(Debug, Default)]
pub struct StrategyTelemetryCounters {
    pub bulk_valid_ticks: AtomicU64,
    pub bulk_invalid_ticks: AtomicU64,
    pub bulk_jump_cancels: AtomicU64,
    pub lighter_valid_ticks: AtomicU64,
    pub lighter_invalid_ticks: AtomicU64,
    pub lighter_jump_cancels: AtomicU64,
    pub basis_defends: AtomicU64,
}

impl StrategyTelemetryCounters {
    pub fn snapshot(&self) -> (u64, u64, u64, u64, u64, u64, u64) {
        (
            self.bulk_valid_ticks.load(Ordering::Relaxed),
            self.bulk_invalid_ticks.load(Ordering::Relaxed),
            self.bulk_jump_cancels.load(Ordering::Relaxed),
            self.lighter_valid_ticks.load(Ordering::Relaxed),
            self.lighter_invalid_ticks.load(Ordering::Relaxed),
            self.lighter_jump_cancels.load(Ordering::Relaxed),
            self.basis_defends.load(Ordering::Relaxed),
        )
    }
}

/// 独立双账本状态（拆分纯点差、1s/5s/30s Markout、资金费、手续费与操作 RTT）
#[derive(Debug, Default)]
pub struct DualLedger {
    pub maker_fills: u64,
    pub taker_fills: u64,
    pub total_notional_usd: Decimal,
    pub total_spread_capture_usd: Decimal,
    pub total_fees_usd: Decimal,
    pub total_funding_usd: Decimal,
    pub total_closed_pnl_usd: Decimal,
    pub markout_usd_by_horizon: HashMap<u64, Decimal>,
    pub markout_count_by_horizon: HashMap<u64, u64>,
    pub pending_markouts: Vec<PendingMarkout>,
    pub rtt_windows: HashMap<&'static str, VecDeque<f64>>,
    pub op_total_counts: HashMap<&'static str, u64>,
    pub op_error_counts: HashMap<&'static str, u64>,
    pub async_reject_post_only_cross: u64,
    pub async_reject_order_not_found: u64,
    pub async_reject_other: u64,
}

impl DualLedger {
    pub fn record_rtt(&mut self, op: ExecOpKind, status: u64, rtt_ms: f64) {
        let key = op.as_str();
        *self.op_total_counts.entry(key).or_insert(0) += 1;
        let win = self.rtt_windows.entry(key).or_default();
        win.push_back(rtt_ms);
        while win.len() > RTT_WINDOW_CAP {
            win.pop_front();
        }
        if status != 200 && status != 202 {
            *self.op_error_counts.entry(key).or_insert(0) += 1;
        }
    }

    pub fn record_order_terminal(&mut self, status: &str, rejection_reason: Option<&str>) {
        if !status.eq_ignore_ascii_case("REJECTED") {
            return;
        }
        let reason_upper = rejection_reason.unwrap_or("").to_ascii_uppercase();
        if reason_upper.contains("POST_ONLY_WOULD_CROSS") {
            self.async_reject_post_only_cross += 1;
        } else if reason_upper.contains("ORDER_NOT_FOUND") {
            self.async_reject_order_not_found += 1;
        } else {
            self.async_reject_other += 1;
        }
    }

    pub fn record_fill(
        &mut self,
        fill: &UserFillRecord,
        mid_at_fill: Option<Decimal>,
        recv_ms: u64,
    ) -> Value {
        let is_buy = fill.side.eq_ignore_ascii_case("BUY");
        let is_maker = fill.role.eq_ignore_ascii_case("MAKER");
        if is_maker {
            self.maker_fills += 1;
        } else {
            self.taker_fills += 1;
        }

        let notional = (fill.price * fill.size).abs();
        self.total_notional_usd += notional;
        self.total_fees_usd += fill.fee;
        if let Some(cpnl) = fill.closed_pnl {
            self.total_closed_pnl_usd += cpnl;
        }

        let edge = mid_at_fill
            .map(|m| compute_spread_capture(is_buy, fill.price, fill.size, m))
            .unwrap_or(FillEdgeMetrics {
                spread_capture_bps: Decimal::ZERO,
                spread_capture_usd: Decimal::ZERO,
            });
        self.total_spread_capture_usd += edge.spread_capture_usd;

        let symbol = fill
            .market_display_name
            .clone()
            .unwrap_or_else(|| format!("MKT-{}", fill.market_id));

        for h in MARKOUT_HORIZONS_SECS {
            self.pending_markouts.push(PendingMarkout {
                due_ms: recv_ms.saturating_add(h * 1_000),
                horizon_secs: h,
                trade_id: fill.trade_id.clone(),
                market_id: fill.market_id,
                symbol: symbol.clone(),
                is_buy,
                fill_price: fill.price,
                size: fill.size,
            });
        }

        json!({
            "event": "fill",
            "ts_ms": recv_ms,
            "trade_id": fill.trade_id,
            "order_id": fill.order_id,
            "client_id": fill.client_id,
            "market_id": fill.market_id,
            "symbol": symbol,
            "side": fill.side,
            "role": fill.role,
            "price": fill.price.normalize().to_string(),
            "size": fill.size.normalize().to_string(),
            "notional_usd": notional.round_dp(4).to_string(),
            "fee_usd": fill.fee.normalize().to_string(),
            "closed_pnl_usd": fill.closed_pnl.map(|v| v.normalize().to_string()),
            "mid_at_fill": mid_at_fill.map(|v| v.normalize().to_string()),
            "spread_capture_bps": edge.spread_capture_bps.round_dp(3).to_string(),
            "spread_capture_usd": edge.spread_capture_usd.round_dp(5).to_string(),
            "forced_liquidation": fill.liquidation.is_some(),
        })
    }

    pub fn record_funding(
        &mut self,
        market_id: u32,
        symbol: Option<String>,
        funding_rate: Decimal,
        size: Decimal,
        payment: Decimal,
        time_us: u64,
        recv_ms: u64,
    ) -> Value {
        self.total_funding_usd += payment;
        json!({
            "event": "funding",
            "ts_ms": recv_ms,
            "market_id": market_id,
            "symbol": symbol,
            "funding_rate": funding_rate.normalize().to_string(),
            "size": size.normalize().to_string(),
            "payment_usd": payment.normalize().to_string(),
            "exchange_time_us": time_us,
        })
    }

    /// 到期结算 1s / 5s / 30s Markout，返回需要落盘的 JSON 行
    pub fn settle_matured_markouts<F>(&mut self, now_ms: u64, mut mid_lookup: F) -> Vec<Value>
    where
        F: FnMut(u32) -> Option<Decimal>,
    {
        let mut remaining = Vec::with_capacity(self.pending_markouts.len());
        let mut out = Vec::new();

        for item in self.pending_markouts.drain(..) {
            if now_ms < item.due_ms {
                remaining.push(item);
                continue;
            }
            let Some(mid_now) = mid_lookup(item.market_id) else {
                // 超过到期时间 5s 仍无行情则放弃该样本，避免队列泄漏
                if now_ms.saturating_sub(item.due_ms) <= 5_000 {
                    remaining.push(item);
                }
                continue;
            };
            let res = compute_markout(
                item.horizon_secs,
                item.is_buy,
                item.fill_price,
                item.size,
                mid_now,
            );
            *self
                .markout_usd_by_horizon
                .entry(item.horizon_secs)
                .or_insert(Decimal::ZERO) += res.markout_usd;
            *self
                .markout_count_by_horizon
                .entry(item.horizon_secs)
                .or_insert(0) += 1;

            out.push(json!({
                "event": "markout",
                "ts_ms": now_ms,
                "trade_id": item.trade_id,
                "market_id": item.market_id,
                "symbol": item.symbol,
                "side": if item.is_buy { "BUY" } else { "SELL" },
                "horizon_secs": item.horizon_secs,
                "fill_price": item.fill_price.normalize().to_string(),
                "mid_after": res.ref_mid.normalize().to_string(),
                "size": item.size.normalize().to_string(),
                "markout_bps": res.markout_bps.round_dp(3).to_string(),
                "markout_usd": res.markout_usd.round_dp(5).to_string(),
            }));
        }

        self.pending_markouts = remaining;
        out
    }

    /// 输出周期双账本 + RTT P50/P95/P99 + BULK 防御与异步拒单累计汇总快照
    pub fn build_summary_entry(
        &self,
        ts_ms: u64,
        exchange_equity: Option<Decimal>,
        free_collateral: Option<Decimal>,
    ) -> Value {
        self.build_summary_entry_with_counters(ts_ms, exchange_equity, free_collateral, None)
    }

    pub fn build_summary_entry_with_counters(
        &self,
        ts_ms: u64,
        exchange_equity: Option<Decimal>,
        free_collateral: Option<Decimal>,
        strategy_counters: Option<&StrategyTelemetryCounters>,
    ) -> Value {
        let mut rtt_map = serde_json::Map::new();
        for (&op_name, samples) in &self.rtt_windows {
            if let Some(p) = compute_rtt_percentiles(samples) {
                let total = self
                    .op_total_counts
                    .get(op_name)
                    .copied()
                    .unwrap_or(p.count as u64);
                rtt_map.insert(
                    op_name.to_owned(),
                    json!({
                        "n": p.count,
                        "total": total,
                        "p50_ms": (p.p50_ms * 100.0).round() / 100.0,
                        "p95_ms": (p.p95_ms * 100.0).round() / 100.0,
                        "p99_ms": (p.p99_ms * 100.0).round() / 100.0,
                        "errors": self.op_error_counts.get(op_name).copied().unwrap_or(0),
                    }),
                );
            }
        }

        let (
            bulk_valid,
            bulk_invalid,
            bulk_jump_cancels,
            lighter_valid,
            lighter_invalid,
            lighter_jump_cancels,
            basis_defends,
        ) = strategy_counters
            .map(StrategyTelemetryCounters::snapshot)
            .unwrap_or((0, 0, 0, 0, 0, 0, 0));
        let bulk_total = bulk_valid + bulk_invalid;
        let bulk_valid_pct = if bulk_total > 0 {
            ((bulk_valid as f64 / bulk_total as f64) * 10000.0).round() / 100.0
        } else {
            0.0
        };
        let lighter_total = lighter_valid + lighter_invalid;
        let lighter_valid_pct = if lighter_total > 0 {
            ((lighter_valid as f64 / lighter_total as f64) * 10000.0).round() / 100.0
        } else {
            0.0
        };

        let mk_usd = |h: u64| {
            self.markout_usd_by_horizon
                .get(&h)
                .copied()
                .unwrap_or(Decimal::ZERO)
                .round_dp(4)
                .to_string()
        };

        // 独立账本估算净收益：已实现平仓 + 资金费 - 手续费（Arcus fee 正数为付费，负数为返佣）
        let net_realized_ledger =
            self.total_closed_pnl_usd + self.total_funding_usd - self.total_fees_usd;

        json!({
            "event": "ledger_summary",
            "ts_ms": ts_ms,
            "maker_fills": self.maker_fills,
            "taker_fills": self.taker_fills,
            "notional_usd": self.total_notional_usd.round_dp(2).to_string(),
            "spread_capture_usd": self.total_spread_capture_usd.round_dp(4).to_string(),
            "markout_1s_usd": mk_usd(1),
            "markout_5s_usd": mk_usd(5),
            "markout_30s_usd": mk_usd(30),
            "fees_usd": self.total_fees_usd.round_dp(5).to_string(),
            "funding_usd": self.total_funding_usd.round_dp(5).to_string(),
            "closed_pnl_usd": self.total_closed_pnl_usd.round_dp(4).to_string(),
            // round_dp does not raise scale, so Display drops the trailing zero
            // (0.098 stays "0.098"). Pin four places to match the 4dp ledger field.
            "net_realized_ledger_usd": format!("{:.4}", net_realized_ledger.round_dp(4)),
            "exchange_equity_usd": exchange_equity.map(|v| v.round_dp(4).to_string()),
            "free_collateral_usd": free_collateral.map(|v| v.round_dp(4).to_string()),
            "rtt": rtt_map,
            "async_rejects": {
                "post_only_would_cross": self.async_reject_post_only_cross,
                "order_not_found": self.async_reject_order_not_found,
                "other": self.async_reject_other,
            },
            "bulk_defense": {
                "valid_ticks": bulk_valid,
                "invalid_ticks": bulk_invalid,
                "valid_pct": bulk_valid_pct,
                "jump_cancels": bulk_jump_cancels,
                "basis_defends": basis_defends,
            },
            "lighter_defense": {
                "valid_ticks": lighter_valid,
                "invalid_ticks": lighter_invalid,
                "valid_pct": lighter_valid_pct,
                "jump_cancels": lighter_jump_cancels,
            },
        })
    }
}

fn append_jsonl(path: &Path, entry: &Value) {
    if let Some(parent) = path.parent() {
        if let Err(e) = fs::create_dir_all(parent) {
            warn!(err = %e, path = %parent.display(), "failed to create ledger log dir");
            return;
        }
    }
    match OpenOptions::new().create(true).append(true).open(path) {
        Ok(mut f) => {
            if let Ok(line) = serde_json::to_string(entry) {
                if let Err(e) = writeln!(f, "{line}") {
                    warn!(err = %e, "failed to write ledger jsonl line");
                }
            }
        }
        Err(e) => warn!(err = %e, path = %path.display(), "failed to open ledger jsonl"),
    }
}

/// 启动后台双账本遥测任务
pub fn spawn_ledger_task(
    ledger_path: PathBuf,
    arcus_store: Arc<ArcusMarketStore>,
    exec_state: Arc<RwLock<AccountExecutionState>>,
    strategy_counters: Arc<StrategyTelemetryCounters>,
    mut event_rx: broadcast::Receiver<ExecEvent>,
    mut shutdown_rx: watch::Receiver<bool>,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let mut ledger = DualLedger::default();
        let mut markout_tick = tokio::time::interval(Duration::from_millis(250));
        let mut summary_tick = tokio::time::interval(Duration::from_secs(60));
        summary_tick.tick().await;

        info!(path = %ledger_path.display(), "telemetry dual-ledger task started");

        loop {
            tokio::select! {
                _ = shutdown_rx.changed() => {
                    if *shutdown_rx.borrow() {
                        let (eq, free) = {
                            let st = exec_state.read().await;
                            (st.account_equity, st.free_collateral)
                        };
                        let summary = ledger.build_summary_entry_with_counters(
                            now_ms(),
                            eq,
                            free,
                            Some(&strategy_counters),
                        );
                        append_jsonl(&ledger_path, &summary);
                        info!(summary = %summary, "final dual-ledger summary flushed on shutdown");
                        break;
                    }
                }
                ev = event_rx.recv() => {
                    match ev {
                        Ok(ExecEvent::RttSample { op, status, rtt_ms, .. }) => {
                            ledger.record_rtt(op, status, rtt_ms);
                        }
                        Ok(ExecEvent::OrderTerminal { status, rejection_reason, .. }) => {
                            ledger.record_order_terminal(&status, rejection_reason.as_deref());
                        }
                        Ok(ExecEvent::LiveFill { fill, recv_ms }) => {
                            let mid_now = arcus_store
                                .get_book_top(fill.market_id, recv_ms)
                                .await
                                .map(|b| b.mid());
                            let entry = ledger.record_fill(&fill, mid_now, recv_ms);
                            info!(fill_ledger = %entry, "live fill recorded");
                            append_jsonl(&ledger_path, &entry);
                        }
                        Ok(ExecEvent::FundingPayment {
                            market_id,
                            symbol,
                            funding_rate,
                            size,
                            payment,
                            time_us,
                        }) => {
                            let entry = ledger.record_funding(
                                market_id,
                                symbol,
                                funding_rate,
                                size,
                                payment,
                                time_us,
                                now_ms(),
                            );
                            info!(funding = %entry, "funding payment recorded");
                            append_jsonl(&ledger_path, &entry);
                        }
                        Ok(ExecEvent::HardStopLossTriggered {
                            reason,
                            hourly_pnl_usd,
                            daily_pnl_usd,
                        }) => {
                            let entry = json!({
                                "event": "hard_stop_loss",
                                "ts_ms": now_ms(),
                                "reason": reason,
                                "hourly_pnl_usd": hourly_pnl_usd.round_dp(4).to_string(),
                                "daily_pnl_usd": daily_pnl_usd.round_dp(4).to_string(),
                            });
                            append_jsonl(&ledger_path, &entry);
                        }
                        Ok(_) => {}
                        Err(broadcast::error::RecvError::Lagged(n)) => {
                            warn!(skipped = n, "ledger event receiver lagged");
                        }
                        Err(broadcast::error::RecvError::Closed) => break,
                    }
                }
                _ = markout_tick.tick() => {
                    if ledger.pending_markouts.is_empty() {
                        continue;
                    }
                    let ts = now_ms();
                    // 批量缓存涉及标的的最新 mid，避免在闭包的同步遍历里 await
                    let mut mid_cache: HashMap<u32, Decimal> = HashMap::new();
                    let mut needed_ids: Vec<u32> = ledger
                        .pending_markouts
                        .iter()
                        .filter(|p| ts >= p.due_ms)
                        .map(|p| p.market_id)
                        .collect();
                    needed_ids.sort_unstable();
                    needed_ids.dedup();
                    for id in needed_ids {
                        if let Some(top) = arcus_store.get_book_top(id, ts).await {
                            mid_cache.insert(id, top.mid());
                        }
                    }
                    let settled = ledger.settle_matured_markouts(ts, |id| mid_cache.get(&id).copied());
                    for row in settled {
                        append_jsonl(&ledger_path, &row);
                    }
                }
                _ = summary_tick.tick() => {
                    let (eq, free) = {
                        let st = exec_state.read().await;
                        (st.account_equity, st.free_collateral)
                    };
                    let summary = ledger.build_summary_entry_with_counters(
                        now_ms(),
                        eq,
                        free,
                        Some(&strategy_counters),
                    );
                    info!(summary = %summary, "periodic dual-ledger & RTT summary");
                    append_jsonl(&ledger_path, &summary);
                }
            }
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::str::FromStr;

    fn dec(s: &str) -> Decimal {
        Decimal::from_str(s).unwrap()
    }

    #[test]
    fn computes_spread_capture_and_markout_signs_for_buy_and_sell() {
        // BUY @ 43.80 when mid=43.805 -> spread capture = +0.005 / 43.805 (~+1.14 bps)
        let buy_edge = compute_spread_capture(true, dec("43.80"), dec("1"), dec("43.805"));
        assert!(buy_edge.spread_capture_bps > Decimal::ZERO);
        assert_eq!(buy_edge.spread_capture_usd, dec("0.005"));

        // 5s 后 mid 跌至 43.78 -> BUY 逆向选择 Markout 为负 (-0.02 USD)
        let buy_mk = compute_markout(5, true, dec("43.80"), dec("1"), dec("43.78"));
        assert!(buy_mk.markout_bps < Decimal::ZERO);
        assert_eq!(buy_mk.markout_usd, dec("-0.02"));

        // SELL @ 43.81，5s 后 mid 跌至 43.79 -> SELL 正向 Markout (+0.02 USD)
        let sell_mk = compute_markout(5, false, dec("43.81"), dec("1"), dec("43.79"));
        assert!(sell_mk.markout_bps > Decimal::ZERO);
        assert_eq!(sell_mk.markout_usd, dec("0.02"));
    }

    #[test]
    fn settles_1s_5s_30s_markouts_and_aggregates_dual_ledger() {
        let mut ledger = DualLedger::default();
        let fill = UserFillRecord {
            trade_id: "t-100".into(),
            order_id: "ord-1".into(),
            market_id: 19,
            market_display_name: Some("CRCL-USD".into()),
            client_id: Some("mm-19-b-1".into()),
            side: "BUY".into(),
            original_size: dec("0.5"),
            size: dec("0.5"),
            price: dec("43.80"),
            fee: dec("0"),
            closed_pnl: Some(dec("0.10")),
            role: "MAKER".into(),
            remaining_size: dec("0"),
            position_effect: Some("OPEN_LONG".into()),
            created_at: 1_796_440_000_000_000,
            sequence_number: Some(1),
            liquidation: None,
        };

        let _ = ledger.record_fill(&fill, Some(dec("43.81")), 10_000);
        assert_eq!(ledger.pending_markouts.len(), 3);
        assert_eq!(ledger.total_spread_capture_usd, dec("0.005"));

        // t=11_000：仅 1s Markout 到期
        let s1 = ledger.settle_matured_markouts(11_000, |_| Some(dec("43.82")));
        assert_eq!(s1.len(), 1);
        assert_eq!(ledger.pending_markouts.len(), 2);
        assert_eq!(ledger.markout_usd_by_horizon.get(&1), Some(&dec("0.01")));

        // t=41_000：5s 和 30s 均到期
        let s2 = ledger.settle_matured_markouts(41_000, |_| Some(dec("43.78")));
        assert_eq!(s2.len(), 2);
        assert!(ledger.pending_markouts.is_empty());

        let _ = ledger.record_funding(19, Some("CRCL-USD".into()), dec("0.00001"), dec("0.5"), dec("-0.002"), 1, 42_000);
        let summary = ledger.build_summary_entry(42_000, Some(dec("300.098")), Some(dec("295")));
        assert_eq!(summary["maker_fills"], 1);
        assert_eq!(summary["net_realized_ledger_usd"], "0.0980");
    }

    #[test]
    fn computes_rtt_p50_p95_p99_percentiles() {
        let mut q = VecDeque::new();
        for i in 1..=100 {
            q.push_back(i as f64);
        }
        let p = compute_rtt_percentiles(&q).unwrap();
        assert_eq!(p.count, 100);
        assert!((p.p50_ms - 50.0).abs() <= 1.0);
        assert!((p.p95_ms - 95.0).abs() <= 1.0);
        assert!((p.p99_ms - 99.0).abs() <= 1.0);
    }

    #[test]
    fn summary_reports_uncapped_totals_async_rejects_and_bulk_defense() {
        let mut ledger = DualLedger::default();
        for _ in 0..1_050 {
            ledger.record_rtt(ExecOpKind::PlaceOrder, 202, 8.0);
        }
        ledger.record_order_terminal("REJECTED", Some("POST_ONLY_WOULD_CROSS"));
        ledger.record_order_terminal("REJECTED", Some("POST_ONLY_WOULD_CROSS"));
        ledger.record_order_terminal("REJECTED", Some("ORDER_NOT_FOUND"));
        ledger.record_order_terminal("REJECTED", Some("INSUFFICIENT_MARGIN"));

        let counters = StrategyTelemetryCounters::default();
        counters.bulk_valid_ticks.store(80, Ordering::Relaxed);
        counters.bulk_invalid_ticks.store(20, Ordering::Relaxed);
        counters.bulk_jump_cancels.store(7, Ordering::Relaxed);
        counters.basis_defends.store(3, Ordering::Relaxed);

        let summary = ledger.build_summary_entry_with_counters(
            10_000,
            Some(dec("100")),
            Some(dec("100")),
            Some(&counters),
        );
        assert_eq!(summary["rtt"]["placeOrder"]["n"], 1000);
        assert_eq!(summary["rtt"]["placeOrder"]["total"], 1050);
        assert_eq!(summary["async_rejects"]["post_only_would_cross"], 2);
        assert_eq!(summary["async_rejects"]["order_not_found"], 1);
        assert_eq!(summary["async_rejects"]["other"], 1);
        assert_eq!(summary["bulk_defense"]["valid_ticks"], 80);
        assert_eq!(summary["bulk_defense"]["invalid_ticks"], 20);
        assert_eq!(summary["bulk_defense"]["valid_pct"], 80.0);
        assert_eq!(summary["bulk_defense"]["jump_cancels"], 7);
        assert_eq!(summary["bulk_defense"]["basis_defends"], 3);
    }
}
