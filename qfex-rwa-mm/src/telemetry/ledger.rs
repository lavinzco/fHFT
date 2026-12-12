use rust_decimal::Decimal;
use serde_json::{json, Value};
use std::collections::{HashMap, VecDeque};
use std::fs::{self, OpenOptions};
use std::io::Write;
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};

const MARKOUT_HORIZONS_SECS: [u64; 3] = [1, 5, 30];
const RTT_WINDOW_CAP: usize = 1_000;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[allow(dead_code)]
pub enum ExecOpKind {
    AddOrder,
    CancelOrder,
    CancelAll,
}

impl ExecOpKind {
    pub fn as_str(&self) -> &'static str {
        match self {
            ExecOpKind::AddOrder => "add_order",
            ExecOpKind::CancelOrder => "cancel_order",
            ExecOpKind::CancelAll => "cancel_all",
        }
    }
}

#[derive(Debug, Clone)]
pub struct FillRecord {
    pub trade_id: String,
    pub order_id: String,
    pub client_order_id: String,
    pub symbol: String,
    pub side: String,
    pub price: Decimal,
    pub qty: Decimal,
    pub fee_usd: Decimal,
    pub is_maker: bool,
    pub reduce_only: bool,
}

#[derive(Debug, Clone)]
pub struct PendingMarkout {
    pub due_ms: u64,
    pub horizon_secs: u64,
    pub trade_id: String,
    pub symbol: String,
    pub is_buy: bool,
    pub fill_price: Decimal,
    pub size: Decimal,
}

#[derive(Debug, Clone, Copy)]
pub struct RttPercentiles {
    pub count: usize,
    pub p50_ms: f64,
    pub p95_ms: f64,
    pub p99_ms: f64,
}

/// 纯点差捕获：买单以低于 mid 成交为正，卖单以高于 mid 成交为正
pub fn compute_spread_capture(
    is_buy: bool,
    fill_price: Decimal,
    size: Decimal,
    mid_at_fill: Decimal,
) -> (Decimal, Decimal) {
    if mid_at_fill <= Decimal::ZERO || size <= Decimal::ZERO {
        return (Decimal::ZERO, Decimal::ZERO);
    }
    let diff = if is_buy {
        mid_at_fill - fill_price
    } else {
        fill_price - mid_at_fill
    };
    let bps = (diff / mid_at_fill) * Decimal::from(10_000);
    let usd = diff * size;
    (bps, usd)
}

/// 事后 Markout：买单后价格上涨为正，卖单后价格下跌为正
pub fn compute_markout(
    is_buy: bool,
    fill_price: Decimal,
    size: Decimal,
    mid_after: Decimal,
) -> (Decimal, Decimal) {
    if fill_price <= Decimal::ZERO || mid_after <= Decimal::ZERO || size <= Decimal::ZERO {
        return (Decimal::ZERO, Decimal::ZERO);
    }
    let diff = if is_buy {
        mid_after - fill_price
    } else {
        fill_price - mid_after
    };
    let bps = (diff / fill_price) * Decimal::from(10_000);
    let usd = diff * size;
    (bps, usd)
}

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

/// 热路径无锁原子计数器（统计 Lighter 快锚在线率、跳价撤单、基差防御与 REDUCE_ONLY 自愈）
#[derive(Debug, Default)]
pub struct StrategyTelemetryCounters {
    pub lighter_valid_ticks: AtomicU64,
    pub lighter_invalid_ticks: AtomicU64,
    pub lighter_offline_halts: AtomicU64,
    pub lighter_jump_cancels: AtomicU64,
    pub basis_defends: AtomicU64,
    pub reduce_only_resyncs: AtomicU64,
}

impl StrategyTelemetryCounters {
    pub fn snapshot(&self) -> (u64, u64, u64, u64, u64, u64) {
        (
            self.lighter_valid_ticks.load(Ordering::Relaxed),
            self.lighter_invalid_ticks.load(Ordering::Relaxed),
            self.lighter_offline_halts.load(Ordering::Relaxed),
            self.lighter_jump_cancels.load(Ordering::Relaxed),
            self.basis_defends.load(Ordering::Relaxed),
            self.reduce_only_resyncs.load(Ordering::Relaxed),
        )
    }
}

/// 独立双账本状态（纯点差、1s/5s/30s Markout、手续费、无 1000 截断累计操作计数与 RTT）
#[derive(Debug, Default)]
pub struct DualLedger {
    pub maker_fills: u64,
    pub taker_fills: u64,
    pub total_notional_usd: Decimal,
    pub total_spread_capture_usd: Decimal,
    pub total_fees_usd: Decimal,
    pub markout_usd_by_horizon: HashMap<u64, Decimal>,
    pub markout_count_by_horizon: HashMap<u64, u64>,
    pub pending_markouts: Vec<PendingMarkout>,
    pub rtt_windows: HashMap<&'static str, VecDeque<f64>>,
    pub op_total_counts: HashMap<&'static str, u64>,
    pub op_error_counts: HashMap<&'static str, u64>,
    pub reject_alo_cross: u64,
    pub reject_reduce_only: u64,
    pub reject_other: u64,
}

impl DualLedger {
    pub fn record_rtt(&mut self, op: ExecOpKind, ok: bool, rtt_ms: f64) {
        let key = op.as_str();
        *self.op_total_counts.entry(key).or_insert(0) += 1;
        let win = self.rtt_windows.entry(key).or_default();
        win.push_back(rtt_ms);
        while win.len() > RTT_WINDOW_CAP {
            win.pop_front();
        }
        if !ok {
            *self.op_error_counts.entry(key).or_insert(0) += 1;
        }
    }

    pub fn record_reject(&mut self, reason: &str) {
        let up = reason.to_ascii_uppercase();
        if up.contains("ALO") || up.contains("POST_ONLY") || up.contains("CROSS") {
            self.reject_alo_cross += 1;
        } else if up.contains("REDUCE_ONLY") {
            self.reject_reduce_only += 1;
        } else {
            self.reject_other += 1;
        }
    }

    pub fn record_fill(
        &mut self,
        fill: &FillRecord,
        mid_at_fill: Option<Decimal>,
        recv_ms: u64,
    ) -> Value {
        let is_buy = fill.side.eq_ignore_ascii_case("BUY");
        if fill.is_maker {
            self.maker_fills += 1;
        } else {
            self.taker_fills += 1;
        }
        let notional = (fill.price * fill.qty).abs();
        self.total_notional_usd += notional;
        self.total_fees_usd += fill.fee_usd;

        let (sc_bps, sc_usd) = mid_at_fill
            .map(|m| compute_spread_capture(is_buy, fill.price, fill.qty, m))
            .unwrap_or((Decimal::ZERO, Decimal::ZERO));
        self.total_spread_capture_usd += sc_usd;

        for h in MARKOUT_HORIZONS_SECS {
            self.pending_markouts.push(PendingMarkout {
                due_ms: recv_ms.saturating_add(h * 1_000),
                horizon_secs: h,
                trade_id: fill.trade_id.clone(),
                symbol: fill.symbol.clone(),
                is_buy,
                fill_price: fill.price,
                size: fill.qty,
            });
        }

        json!({
            "event": "fill",
            "ts_ms": recv_ms,
            "trade_id": fill.trade_id,
            "order_id": fill.order_id,
            "client_order_id": fill.client_order_id,
            "symbol": fill.symbol,
            "side": fill.side,
            "role": if fill.is_maker { "MAKER" } else { "TAKER" },
            "reduce_only": fill.reduce_only,
            "price": fill.price.to_string(),
            "size": fill.qty.to_string(),
            "notional_usd": notional.round_dp(4).to_string(),
            "fee_usd": fill.fee_usd.to_string(),
            "mid_at_fill": mid_at_fill.map(|m| m.to_string()),
            "spread_capture_bps": sc_bps.round_dp(3).to_string(),
            "spread_capture_usd": sc_usd.round_dp(6).to_string(),
        })
    }

    /// 结算到期的 1s / 5s / 30s Markout，返回需要写入 JSONL 的事件数组
    pub fn drain_due_markouts<F>(&mut self, now_ms: u64, mut lookup_mid: F) -> Vec<Value>
    where
        F: FnMut(&str) -> Option<Decimal>,
    {
        let mut remaining = Vec::with_capacity(self.pending_markouts.len());
        let mut emitted = Vec::new();
        for p in self.pending_markouts.drain(..) {
            if now_ms < p.due_ms {
                remaining.push(p);
                continue;
            }
            if let Some(mid_after) = lookup_mid(&p.symbol) {
                let (bps, usd) = compute_markout(p.is_buy, p.fill_price, p.size, mid_after);
                *self.markout_usd_by_horizon.entry(p.horizon_secs).or_insert(Decimal::ZERO) += usd;
                *self.markout_count_by_horizon.entry(p.horizon_secs).or_insert(0) += 1;
                emitted.push(json!({
                    "event": "markout",
                    "ts_ms": now_ms,
                    "trade_id": p.trade_id,
                    "symbol": p.symbol,
                    "horizon_secs": p.horizon_secs,
                    "side": if p.is_buy { "BUY" } else { "SELL" },
                    "fill_price": p.fill_price.to_string(),
                    "size": p.size.to_string(),
                    "ref_mid": mid_after.to_string(),
                    "markout_bps": bps.round_dp(3).to_string(),
                    "markout_usd": usd.round_dp(6).to_string(),
                }));
            }
        }
        self.pending_markouts = remaining;
        emitted
    }

    pub fn build_summary(
        &self,
        now_ms: u64,
        equity_usd: Option<Decimal>,
        realised_pnl_usd: Option<Decimal>,
        unrealised_pnl_usd: Option<Decimal>,
        net_funding_usd: Option<Decimal>,
        counters: &StrategyTelemetryCounters,
    ) -> Value {
        let mut rtt_map = serde_json::Map::new();
        for (&op, win) in &self.rtt_windows {
            if let Some(p) = compute_rtt_percentiles(win) {
                rtt_map.insert(
                    op.to_string(),
                    json!({
                        "total_count": self.op_total_counts.get(op).copied().unwrap_or(p.count as u64),
                        "window_count": p.count,
                        "errors": self.op_error_counts.get(op).copied().unwrap_or(0),
                        "p50_ms": (p.p50_ms * 100.0).round() / 100.0,
                        "p95_ms": (p.p95_ms * 100.0).round() / 100.0,
                        "p99_ms": (p.p99_ms * 100.0).round() / 100.0,
                    }),
                );
            }
        }

        let (l_valid, l_invalid, l_halts, l_jumps, b_defends, ro_resyncs) = counters.snapshot();
        json!({
            "event": "ledger_summary",
            "ts_ms": now_ms,
            "maker_fills": self.maker_fills,
            "taker_fills": self.taker_fills,
            "total_notional_usd": self.total_notional_usd.round_dp(2).to_string(),
            "total_spread_capture_usd": self.total_spread_capture_usd.round_dp(6).to_string(),
            "total_fees_usd": self.total_fees_usd.round_dp(6).to_string(),
            "markout_1s_usd": self.markout_usd_by_horizon.get(&1).copied().unwrap_or(Decimal::ZERO).round_dp(6).to_string(),
            "markout_5s_usd": self.markout_usd_by_horizon.get(&5).copied().unwrap_or(Decimal::ZERO).round_dp(6).to_string(),
            "markout_30s_usd": self.markout_usd_by_horizon.get(&30).copied().unwrap_or(Decimal::ZERO).round_dp(6).to_string(),
            "equity_usd": equity_usd.map(|d| d.round_dp(4).to_string()),
            "realised_pnl_usd": realised_pnl_usd.map(|d| d.round_dp(4).to_string()),
            "unrealised_pnl_usd": unrealised_pnl_usd.map(|d| d.round_dp(4).to_string()),
            "net_funding_usd": net_funding_usd.map(|d| d.round_dp(4).to_string()),
            "reject_alo_cross": self.reject_alo_cross,
            "reject_reduce_only": self.reject_reduce_only,
            "reject_other": self.reject_other,
            "lighter_valid_ticks": l_valid,
            "lighter_invalid_ticks": l_invalid,
            "lighter_offline_halts": l_halts,
            "lighter_jump_cancels": l_jumps,
            "basis_defends": b_defends,
            "reduce_only_resyncs": ro_resyncs,
            "rtt": rtt_map,
        })
    }
}

pub fn append_ledger_jsonl(path: &Path, entry: &Value) {
    if let Some(parent) = path.parent() {
        if !parent.as_os_str().is_empty() {
            let _ = fs::create_dir_all(parent);
        }
    }
    if let Ok(mut f) = OpenOptions::new().create(true).append(true).open(path) {
        let _ = writeln!(f, "{}", entry);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::str::FromStr;

    #[test]
    fn ledger_tracks_fill_and_markout_accurately() {
        let mut ledger = DualLedger::default();
        let fill = FillRecord {
            trade_id: "t-1".into(),
            order_id: "o-1".into(),
            client_order_id: "c-1".into(),
            symbol: "MSTR-USD".into(),
            side: "BUY".into(),
            price: Decimal::from_str("62.10").unwrap(),
            qty: Decimal::from_str("0.50").unwrap(),
            fee_usd: Decimal::ZERO,
            is_maker: true,
            reduce_only: false,
        };
        let _ev = ledger.record_fill(&fill, Some(Decimal::from_str("62.12").unwrap()), 10_000);
        assert_eq!(ledger.maker_fills, 1);
        assert_eq!(ledger.total_spread_capture_usd, Decimal::from_str("0.01").unwrap());
        assert_eq!(ledger.pending_markouts.len(), 3);

        // 1.5s 后结算 1s markout：价格涨到 62.20 (+0.10 * 0.50 = +$0.05)
        let emitted = ledger.drain_due_markouts(11_500, |_| Some(Decimal::from_str("62.20").unwrap()));
        assert_eq!(emitted.len(), 1);
        assert_eq!(emitted[0]["horizon_secs"], 1);
        assert_eq!(
            ledger.markout_usd_by_horizon.get(&1).copied().unwrap(),
            Decimal::from_str("0.05").unwrap()
        );
    }
}
