use crate::protocol::types::{AccountMargin, WsFill};
use anyhow::Result;
use chrono::Utc;
use serde::Serialize;
use std::collections::{HashSet, VecDeque};
use std::fs::{create_dir_all, OpenOptions};
use std::io::Write;
use std::path::PathBuf;
use std::time::{Duration, Instant};

#[derive(Debug, Clone)]
struct PendingMarkout {
    trade_id: String,
    is_buy: bool,
    fill_px: f64,
    horizon_secs: u64,
    due_at: Instant,
}

/// 第一阶段 8 维微观结构归因上下文（可选字段，旧脚本与旧日志 100% 向前向后兼容）
#[derive(Debug, Clone, Copy, Default)]
pub struct FillMicroContext {
    pub ref_residual_bps: Option<f64>,
    pub lighter_200ms_ret_bps: Option<f64>,
    pub lighter_1000ms_ret_bps: Option<f64>,
    pub weighted_obi: Option<f64>,
    pub l1_ext_notional_usd: Option<f64>,
    pub order_age_ms: Option<u64>,
    pub is_reducing: Option<bool>,
    pub was_1tick_improved: Option<bool>,
    pub throttled_recently: Option<bool>,
}

#[derive(Debug, Serialize)]
#[serde(tag = "event")]
enum LedgerEvent<'a> {
    Fill {
        ts_utc: String,
        trade_id: &'a str,
        order_id: &'a str,
        symbol: &'a str,
        is_buy: bool,
        maker: bool,
        price: f64,
        size: f64,
        mid_at_fill: f64,
        /// 下单报价瞬间的本地盘口中价（消除 l2Delta 抢跑 fill 导致的 SC=0.00 竞态偏差）
        mid_at_quote: Option<f64>,
        /// 纯交易账本：相对成交瞬时中价的静态点差捕获（bps，保持旧字段口径兼容）
        spread_capture_bps: f64,
        /// 相对挂单报价时中价的原始静态点差捕获（bps）
        quote_spread_capture_bps: Option<f64>,
        exchange_fee_usd: f64,
        /// 独立激励账本：预估返佣（绝不计入纯交易 PnL）
        est_rebate_usd: f64,
        #[serde(skip_serializing_if = "Option::is_none")]
        ref_residual_bps: Option<f64>,
        #[serde(skip_serializing_if = "Option::is_none")]
        lighter_200ms_ret_bps: Option<f64>,
        #[serde(skip_serializing_if = "Option::is_none")]
        lighter_1000ms_ret_bps: Option<f64>,
        #[serde(skip_serializing_if = "Option::is_none")]
        weighted_obi: Option<f64>,
        #[serde(skip_serializing_if = "Option::is_none")]
        l1_ext_notional_usd: Option<f64>,
        #[serde(skip_serializing_if = "Option::is_none")]
        order_age_ms: Option<u64>,
        #[serde(skip_serializing_if = "Option::is_none")]
        is_reducing: Option<bool>,
        #[serde(skip_serializing_if = "Option::is_none")]
        was_1tick_improved: Option<bool>,
        #[serde(skip_serializing_if = "Option::is_none")]
        throttled_recently: Option<bool>,
    },
    Markout {
        ts_utc: String,
        trade_id: &'a str,
        horizon_secs: u64,
        fill_px: f64,
        ref_mid: f64,
        /// 正值表示成交后价格朝有利方向走；负值表示被毒流逆向选择
        markout_bps: f64,
    },
    LatencySnapshot {
        ts_utc: String,
        samples: usize,
        p50_ms: f64,
        p95_ms: f64,
        p99_ms: f64,
    },
    AccountSnapshot {
        ts_utc: String,
        source: &'a str,
        symbol: &'a str,
        total_margin: f64,
        available_margin: f64,
        transferable_balance: f64,
        notional: f64,
        realized_pnl: f64,
        unrealized_pnl: f64,
        fees: f64,
        funding: f64,
        execution_impact: f64,
        net_size: f64,
        avg_entry_px: f64,
        open_orders: usize,
    },
}

pub struct DualLedger {
    log_path: PathBuf,
    est_rebate_bps: f64,
    seen_trade_ids: HashSet<String>,
    pending_markouts: VecDeque<PendingMarkout>,
    rtt_samples_ms: Vec<f64>,
    pub pure_trading_fee_usd: f64,
    pub pure_funding_usd: f64,
    pub est_rebate_total_usd: f64,
}

impl DualLedger {
    pub fn new(ledger_dir: &str, est_rebate_bps: f64) -> Result<Self> {
        create_dir_all(ledger_dir)?;
        let fname = format!("bulk_us500_{}.jsonl", Utc::now().format("%Y%m%d"));
        Ok(Self {
            log_path: PathBuf::from(ledger_dir).join(fname),
            est_rebate_bps,
            seen_trade_ids: HashSet::new(),
            pending_markouts: VecDeque::new(),
            rtt_samples_ms: Vec::with_capacity(512),
            pure_trading_fee_usd: 0.0,
            pure_funding_usd: 0.0,
            est_rebate_total_usd: 0.0,
        })
    }

    pub fn record_rtt(&mut self, rtt_ms: f64) {
        self.rtt_samples_ms.push(rtt_ms);
        if self.rtt_samples_ms.len() >= 100 {
            self.flush_latency_quantiles();
        }
    }

    /// 持久化账户快照分项（total_margin / realized_pnl / unrealized_pnl / fees / funding），
    /// 彻底解决 margin Δ 无法与资金费/未实现盈亏/残渣仓拆干净的数据缺口。
    pub fn record_account_snapshot(
        &mut self,
        source: &str,
        symbol: &str,
        margin: &AccountMargin,
        net_size: f64,
        avg_entry_px: f64,
        open_orders: usize,
    ) {
        self.pure_funding_usd = margin.funding;
        self.write_line(&LedgerEvent::AccountSnapshot {
            ts_utc: Utc::now().to_rfc3339(),
            source,
            symbol,
            total_margin: margin.total_margin,
            available_margin: margin.available_margin,
            transferable_balance: margin.transferable_balance,
            notional: margin.notional,
            realized_pnl: margin.realized_pnl,
            unrealized_pnl: margin.unrealized_pnl,
            fees: margin.fees,
            funding: margin.funding,
            execution_impact: margin.execution_impact,
            net_size,
            avg_entry_px,
            open_orders,
        });
    }

    /// 幂等记录成交（以 tradeId = slot:seq 去重）并排期 1s / 5s / 30s Markout 采样。
    /// 返回 true 表示首次收到该成交，false 表示重复推送（调用方不得重复累加库存）。
    pub fn on_fill(
        &mut self,
        fill: &WsFill,
        current_mid: f64,
        mid_at_quote: Option<f64>,
        now: Instant,
    ) -> bool {
        self.on_fill_with_context(
            fill,
            current_mid,
            mid_at_quote,
            &FillMicroContext::default(),
            now,
        )
    }

    /// 带 8 维微观结构归因上下文的幂等成交记录（Phase 1 Markout 归因采集专用）
    pub fn on_fill_with_context(
        &mut self,
        fill: &WsFill,
        current_mid: f64,
        mid_at_quote: Option<f64>,
        micro: &FillMicroContext,
        now: Instant,
    ) -> bool {
        if !self.seen_trade_ids.insert(fill.trade_id.clone()) {
            return false;
        }

        let dir = if fill.is_buy { 1.0 } else { -1.0 };
        let spread_capture_bps = if current_mid > 0.0 {
            dir * ((current_mid - fill.price) / current_mid) * 10_000.0
        } else {
            0.0
        };
        let valid_mid_at_quote = mid_at_quote.filter(|m| m.is_finite() && *m > 0.0);
        let quote_spread_capture_bps =
            valid_mid_at_quote.map(|mq| dir * ((mq - fill.price) / mq) * 10_000.0);
        let notional = fill.price * fill.size.abs();
        let est_rebate_usd = if fill.maker {
            notional * (self.est_rebate_bps / 10_000.0)
        } else {
            0.0
        };

        self.pure_trading_fee_usd += fill.fee;
        self.est_rebate_total_usd += est_rebate_usd;

        self.write_line(&LedgerEvent::Fill {
            ts_utc: Utc::now().to_rfc3339(),
            trade_id: &fill.trade_id,
            order_id: &fill.order_id,
            symbol: &fill.symbol,
            is_buy: fill.is_buy,
            maker: fill.maker,
            price: fill.price,
            size: fill.size,
            mid_at_fill: current_mid,
            mid_at_quote: valid_mid_at_quote,
            spread_capture_bps,
            quote_spread_capture_bps,
            exchange_fee_usd: fill.fee,
            est_rebate_usd,
            ref_residual_bps: micro.ref_residual_bps.filter(|v| v.is_finite()),
            lighter_200ms_ret_bps: micro.lighter_200ms_ret_bps.filter(|v| v.is_finite()),
            lighter_1000ms_ret_bps: micro.lighter_1000ms_ret_bps.filter(|v| v.is_finite()),
            weighted_obi: micro.weighted_obi.filter(|v| v.is_finite()),
            l1_ext_notional_usd: micro.l1_ext_notional_usd.filter(|v| v.is_finite()),
            order_age_ms: micro.order_age_ms,
            is_reducing: micro.is_reducing,
            was_1tick_improved: micro.was_1tick_improved,
            throttled_recently: micro.throttled_recently,
        });

        for &h in &[1_u64, 5, 30] {
            self.pending_markouts.push_back(PendingMarkout {
                trade_id: fill.trade_id.clone(),
                is_buy: fill.is_buy,
                fill_px: fill.price,
                horizon_secs: h,
                due_at: now + Duration::from_secs(h),
            });
        }
        true
    }

    pub fn poll_markouts(&mut self, now: Instant, current_mid: f64) {
        if current_mid <= 0.0 {
            return;
        }
        let mut remaining = VecDeque::with_capacity(self.pending_markouts.len());
        while let Some(item) = self.pending_markouts.pop_front() {
            if now >= item.due_at {
                let dir = if item.is_buy { 1.0 } else { -1.0 };
                let markout_bps = dir * ((current_mid - item.fill_px) / item.fill_px) * 10_000.0;
                self.write_line(&LedgerEvent::Markout {
                    ts_utc: Utc::now().to_rfc3339(),
                    trade_id: &item.trade_id,
                    horizon_secs: item.horizon_secs,
                    fill_px: item.fill_px,
                    ref_mid: current_mid,
                    markout_bps,
                });
            } else {
                remaining.push_back(item);
            }
        }
        self.pending_markouts = remaining;
    }

    pub fn flush_latency_quantiles(&mut self) {
        if self.rtt_samples_ms.is_empty() {
            return;
        }
        self.rtt_samples_ms
            .sort_by(|a, b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal));
        let n = self.rtt_samples_ms.len();
        let q = |p: f64| -> f64 {
            let idx = ((p * (n as f64 - 1.0)).round() as usize).min(n - 1);
            self.rtt_samples_ms[idx]
        };
        self.write_line(&LedgerEvent::LatencySnapshot {
            ts_utc: Utc::now().to_rfc3339(),
            samples: n,
            p50_ms: q(0.50),
            p95_ms: q(0.95),
            p99_ms: q(0.99),
        });
        self.rtt_samples_ms.clear();
    }

    fn write_line<T: Serialize>(&self, ev: &T) {
        if let Ok(mut f) = OpenOptions::new()
            .create(true)
            .append(true)
            .open(&self.log_path)
        {
            if let Ok(line) = serde_json::to_string(ev) {
                let _ = writeln!(f, "{}", line);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::Value;

    #[test]
    fn fill_records_mid_at_quote_and_quote_spread_capture_bps() {
        let tmp_dir = std::env::temp_dir().join(format!(
            "bulk_us500_ledger_mid_quote_{}",
            Utc::now().timestamp_nanos_opt().unwrap_or(0)
        ));
        let mut ledger = DualLedger::new(tmp_dir.to_str().unwrap(), 0.5).unwrap();
        let fill = WsFill {
            trade_id: "1017846864:5".into(),
            symbol: "US500-USD".into(),
            order_id: "oid_quote_mid".into(),
            price: 7350.0,
            size: 0.008,
            fee: 0.0,
            is_buy: true,
            reason_code: None,
            counterparty_hint: None,
            timestamp: 1796389105048040133_u64,
            maker: true,
            iso: Some(false),
            iso_pubkey: None,
        };
        // 模拟 l2Delta 抢跑导致成交瞬间 mid_at_fill 已跌至 7350.0 (SC=0.0)，但挂单时 mid_at_quote 为 7350.30
        assert!(ledger.on_fill(&fill, 7350.0, Some(7350.30), Instant::now()));

        let content = std::fs::read_to_string(&ledger.log_path).unwrap();
        let line = content.lines().next().unwrap();
        let v: Value = serde_json::from_str(line).unwrap();
        assert!((v["mid_at_fill"].as_f64().unwrap() - 7350.0).abs() < 1e-9);
        assert!((v["spread_capture_bps"].as_f64().unwrap() - 0.0).abs() < 1e-9);
        assert!((v["mid_at_quote"].as_f64().unwrap() - 7350.30).abs() < 1e-9);
        let qsc = v["quote_spread_capture_bps"].as_f64().unwrap();
        assert!((qsc - (0.30 / 7350.30 * 10_000.0)).abs() < 1e-6);

        // 验证 8 维微观结构归因上下文写入 JSONL
        let fill2 = WsFill {
            trade_id: "1017846864:6".into(),
            ..fill
        };
        let ctx = FillMicroContext {
            ref_residual_bps: Some(-0.85),
            lighter_200ms_ret_bps: Some(-1.12),
            lighter_1000ms_ret_bps: Some(-1.55),
            weighted_obi: Some(-0.62),
            l1_ext_notional_usd: Some(48_500.0),
            order_age_ms: Some(4_320),
            is_reducing: Some(false),
            was_1tick_improved: Some(true),
            throttled_recently: Some(false),
        };
        assert!(ledger.on_fill_with_context(&fill2, 7350.0, Some(7350.30), &ctx, Instant::now()));
        let content2 = std::fs::read_to_string(&ledger.log_path).unwrap();
        let line2 = content2.lines().nth(1).unwrap();
        let v2: Value = serde_json::from_str(line2).unwrap();
        assert!((v2["ref_residual_bps"].as_f64().unwrap() - (-0.85)).abs() < 1e-9);
        assert!((v2["lighter_200ms_ret_bps"].as_f64().unwrap() - (-1.12)).abs() < 1e-9);
        assert_eq!(v2["order_age_ms"].as_u64().unwrap(), 4_320);
        assert_eq!(v2["is_reducing"].as_bool().unwrap(), false);
        assert_eq!(v2["was_1tick_improved"].as_bool().unwrap(), true);
        assert_eq!(v2["throttled_recently"].as_bool().unwrap(), false);

        let _ = std::fs::remove_dir_all(&tmp_dir);
    }
}
