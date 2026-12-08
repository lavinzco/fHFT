use core_signals::{MarkoutTracker, Side, VolTracker};

pub struct BulkGridConfig {
    pub gamma_bps: f64,    // 满仓偏斜，默认 2.0 bps
    pub q_max_usd: f64,    // 最大库存，默认 1000.0 USD
    pub delta0_bps: f64,   // 内圈半点差，默认 1.0 bps
    pub step_bps: f64,     // 网格间距，默认 0.4 bps
    pub levels: usize,     // 每侧档数，默认 5
    pub level_usd: f64,    // 单档名义，默认 150.0 USD
    pub vol_gate_bps: f64, // 1s 防毒流门控，默认 5.0 bps
}

#[derive(Debug, Clone)]
pub struct SimQuote {
    pub side: Side,
    pub price: f64,
    pub notional_usd: f64,
}

pub struct BulkShadowEngine {
    pub cfg: BulkGridConfig,
    pub q_usd: f64,
    pub vol: VolTracker,
    pub markout: MarkoutTracker,
    pub active_bids: Vec<SimQuote>,
    pub active_asks: Vec<SimQuote>,
}

impl BulkShadowEngine {
    pub fn new(cfg: BulkGridConfig) -> Self {
        Self {
            cfg,
            q_usd: 0.0,
            vol: VolTracker::new(1_000),
            markout: MarkoutTracker::new(),
            active_bids: Vec::new(),
            active_asks: Vec::new(),
        }
    }

    /// 收到 Binance 公允价更新：刷新波动率、结算 Markout、重算微网格
    pub fn on_fair_price(&mut self, ts_ms: u64, fair_px: f64) {
        let move_1s = self.vol.update(ts_ms, fair_px);
        self.markout.on_fair_price(ts_ms, fair_px);

        let inv_ratio = (self.q_usd / self.cfg.q_max_usd).clamp(-1.0, 1.0);
        let r = fair_px * (1.0 - self.cfg.gamma_bps * inv_ratio * 1e-4);

        // 防毒流门控：1s 跳动 > 5 bps 时放大 delta0 且跳过内圈第 1 档
        let toxic = move_1s > self.cfg.vol_gate_bps;
        let eff_delta0 = if toxic {
            self.cfg.delta0_bps * 2.5
        } else {
            self.cfg.delta0_bps
        };
        let start_lvl = if toxic { 1 } else { 0 };

        self.active_bids.clear();
        self.active_asks.clear();

        for i in start_lvl..self.cfg.levels {
            let offset = (eff_delta0 + (i as f64) * self.cfg.step_bps) * 1e-4;
            if self.q_usd + self.cfg.level_usd <= self.cfg.q_max_usd {
                self.active_bids.push(SimQuote {
                    side: Side::Buy,
                    price: r * (1.0 - offset),
                    notional_usd: self.cfg.level_usd,
                });
            }
            if self.q_usd - self.cfg.level_usd >= -self.cfg.q_max_usd {
                self.active_asks.push(SimQuote {
                    side: Side::Sell,
                    price: r * (1.0 + offset),
                    notional_usd: self.cfg.level_usd,
                });
            }
        }
    }

    /// 收到 BULK 真实成交帧：检查是否穿透模拟挂单
    pub fn on_bulk_trade(&mut self, ts_ms: u64, trade_px: f64) {
        // 严格穿透：买单仅 trade_px < bid_px，卖单仅 trade_px > ask_px。
        // 成交价等于挂单价不算成交。若改成 <= / >=，打在价上的成交也会被记入，成交率会被抬高。
        let mut remaining_bids = Vec::with_capacity(self.active_bids.len());
        for q in self.active_bids.drain(..) {
            if trade_px < q.price {
                self.q_usd += q.notional_usd;
                self.markout
                    .record_fill(ts_ms, Side::Buy, q.price, q.notional_usd);
            } else {
                remaining_bids.push(q);
            }
        }
        self.active_bids = remaining_bids;

        let mut remaining_asks = Vec::with_capacity(self.active_asks.len());
        for q in self.active_asks.drain(..) {
            if trade_px > q.price {
                self.q_usd -= q.notional_usd;
                self.markout
                    .record_fill(ts_ms, Side::Sell, q.price, q.notional_usd);
            } else {
                remaining_asks.push(q);
            }
        }
        self.active_asks = remaining_asks;
    }
}

impl Default for BulkGridConfig {
    fn default() -> Self {
        Self {
            gamma_bps: 2.0,
            q_max_usd: 1_000.0,
            delta0_bps: 1.0,
            step_bps: 0.4,
            levels: 5,
            level_usd: 150.0,
            vol_gate_bps: 5.0,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn approx(actual: f64, expected: f64) {
        assert!(
            (actual - expected).abs() < 1e-8,
            "actual={actual} expected={expected}"
        );
    }

    #[test]
    fn resting_grid_is_five_levels_around_reservation() {
        let mut engine = BulkShadowEngine::new(BulkGridConfig::default());
        engine.on_fair_price(0, 100.0);
        assert_eq!(engine.active_bids.len(), 5);
        assert_eq!(engine.active_asks.len(), 5);
        // q = 0 时保留价等于公允价；内圈半价差 1.0 bps。
        approx(engine.active_bids[0].price, 100.0 * (1.0 - 1.0e-4));
        approx(engine.active_asks[0].price, 100.0 * (1.0 + 1.0e-4));
        approx(engine.active_bids[4].price, 100.0 * (1.0 - 2.6e-4));
        approx(engine.active_asks[4].price, 100.0 * (1.0 + 2.6e-4));
    }

    #[test]
    fn vol_gate_widens_and_skips_inside_only_inside_the_window() {
        let mut engine = BulkShadowEngine::new(BulkGridConfig::default());
        engine.on_fair_price(0, 100.0);
        // 6 bps，仍在 1s 窗内：delta0 * 2.5，并从第 2 档开始，每侧剩 4 档。
        engine.on_fair_price(500, 100.06);
        assert_eq!(engine.active_bids.len(), 4);
        assert_eq!(engine.active_asks.len(), 4);
        let offset = (2.5 + 0.4) * 1e-4;
        approx(engine.active_bids[0].price, 100.06 * (1.0 - offset));
        approx(engine.active_asks[0].price, 100.06 * (1.0 + offset));

        // 刚好 5.0 bps 不超过门控，不放大、不撤内档。
        let mut calm = BulkShadowEngine::new(BulkGridConfig::default());
        calm.on_fair_price(0, 100.0);
        calm.on_fair_price(500, 100.05);
        assert_eq!(calm.active_bids.len(), 5);
        approx(calm.active_bids[0].price, 100.05 * (1.0 - 1.0e-4));

        // t=0 的价格在 t=1001 已经出窗，旧跳动不得触发门控。
        let mut stale = BulkShadowEngine::new(BulkGridConfig::default());
        stale.on_fair_price(0, 100.0);
        stale.on_fair_price(1_001, 101.0);
        assert_eq!(stale.active_bids.len(), 5);
        approx(stale.active_bids[0].price, 101.0 * (1.0 - 1.0e-4));
    }

    #[test]
    fn trade_through_requires_strict_price_cross() {
        let mut engine = BulkShadowEngine::new(BulkGridConfig::default());
        engine.on_fair_price(1_000, 100.0);
        let best_bid = engine.active_bids[0].price;
        let next_bid = engine.active_bids[1].price;
        let best_ask = engine.active_asks[0].price;
        let next_ask = engine.active_asks[1].price;

        engine.on_bulk_trade(1_010, best_bid);
        engine.on_bulk_trade(1_011, best_ask);
        assert_eq!(engine.markout.stats.fills, 0);
        assert_eq!(engine.q_usd, 0.0);
        assert_eq!(engine.active_bids.len(), 5);
        assert_eq!(engine.active_asks.len(), 5);

        let between = (best_bid + best_ask) / 2.0;
        engine.on_bulk_trade(1_012, between);
        assert_eq!(engine.markout.stats.fills, 0);

        let through_bid = (best_bid + next_bid) / 2.0;
        assert!(through_bid < best_bid && through_bid > next_bid);
        engine.on_bulk_trade(1_020, through_bid);
        assert_eq!(engine.markout.stats.fills, 1);
        assert_eq!(engine.active_bids.len(), 4);
        approx(engine.q_usd, 150.0);

        let through_ask = (best_ask + next_ask) / 2.0;
        assert!(through_ask > best_ask && through_ask < next_ask);
        engine.on_bulk_trade(1_021, through_ask);
        assert_eq!(engine.markout.stats.fills, 2);
        assert_eq!(engine.active_asks.len(), 4);
        approx(engine.q_usd, 0.0);

        // 成交记账后，要等更晚的公允时间戳到达 horizon 才结算 markout。
        engine.on_fair_price(1_999, 100.0);
        approx(engine.markout.stats.notional_1s, 0.0);
        engine.on_fair_price(2_021, 100.0);
        approx(engine.markout.stats.notional_1s, 300.0);
        approx(engine.markout.stats.notional_10s, 0.0);
    }

    #[test]
    fn inventory_cap_drops_the_side_that_would_breach() {
        let mut engine = BulkShadowEngine::new(BulkGridConfig {
            q_max_usd: 200.0,
            ..BulkGridConfig::default()
        });
        engine.q_usd = 100.0;
        engine.on_fair_price(0, 50.0);
        assert!(engine.active_bids.is_empty());
        assert_eq!(engine.active_asks.len(), 5);
        // 正库存把保留价打到公允价下方。
        let inv_ratio = 100.0 / 200.0;
        let r = 50.0 * (1.0 - 2.0 * inv_ratio * 1e-4);
        approx(engine.active_asks[0].price, r * (1.0 + 1.0e-4));
    }
}
