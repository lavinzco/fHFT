use core_signals::{Side, VolTracker};
use std::collections::VecDeque;

pub struct SniperConfig {
    pub min_edge_bps: f64,     // 5.5 bps
    pub min_vol_1s_bps: f64,   // 4.0 bps
    pub cooldown_ms: u64,      // 1800 ms
    pub hedge_delay_ms: u64,   // 170 ms (Lighter P50 E2E)
    pub est_fee_slip_bps: f64, // Entropy taker fee + Lighter P95 0.8 bps 缓冲
}

#[derive(Debug, Clone)]
pub struct SniperSignal {
    pub ts_ms: u64,
    pub side: Side,
    pub ent_trigger_px: f64,
    pub fair_at_trigger: f64,
    pub edge_bps: f64,
    pub vol_1s_bps: f64,
    pub stale_cleared_ms: Option<u64>, // 滞后报价消失时间戳
    pub hedge_settled: bool,
    pub net_pnl_bps: Option<f64>,
}

pub struct EntropyShadowSniper {
    pub symbol: String,
    pub cfg: SniperConfig,
    pub vol: VolTracker,
    pub last_long_ts: u64,
    pub last_short_ts: u64,
    pub ent_bid: f64,
    pub ent_ask: f64,
    pub active_signals: VecDeque<SniperSignal>,
    pub completed: Vec<SniperSignal>,
}

impl EntropyShadowSniper {
    pub fn new(symbol: &str, cfg: SniperConfig) -> Self {
        Self {
            symbol: symbol.to_string(),
            cfg,
            vol: VolTracker::new(1_000),
            last_long_ts: 0,
            last_short_ts: 0,
            ent_bid: 0.0,
            ent_ask: 0.0,
            active_signals: VecDeque::new(),
            completed: Vec::new(),
        }
    }

    /// 收到 Entropy (HIP-3) BBO 更新：检查活跃信号的滞后报价是否已撤离/修正
    pub fn on_entropy_bbo(&mut self, ts_ms: u64, bid: f64, ask: f64) {
        self.ent_bid = bid;
        self.ent_ask = ask;

        for sig in self.active_signals.iter_mut() {
            if sig.stale_cleared_ms.is_none() {
                let cleared = match sig.side {
                    Side::Buy => ask > sig.ent_trigger_px,
                    Side::Sell => bid < sig.ent_trigger_px,
                };
                if cleared {
                    sig.stale_cleared_ms = Some(ts_ms.saturating_sub(sig.ts_ms));
                }
            }
        }
    }

    /// 收到 Lighter 公允中间价更新：评估触发 + 结算 +170ms 对冲理论净利
    pub fn on_lighter_fair(&mut self, ts_ms: u64, fair_px: f64) {
        let vol_1s = self.vol.update(ts_ms, fair_px);

        // 1. 结算到达 +170ms 对冲窗口的历史信号
        for sig in self.active_signals.iter_mut() {
            if !sig.hedge_settled && ts_ms >= sig.ts_ms + self.cfg.hedge_delay_ms {
                let gross_bps = match sig.side {
                    Side::Buy => ((fair_px - sig.ent_trigger_px) / sig.ent_trigger_px) * 10_000.0,
                    Side::Sell => ((sig.ent_trigger_px - fair_px) / sig.ent_trigger_px) * 10_000.0,
                };
                sig.net_pnl_bps = Some(gross_bps - self.cfg.est_fee_slip_bps);
                sig.hedge_settled = true;
            }
        }

        // 归档已结算且超过 2s 观察窗的信号
        while let Some(front) = self.active_signals.front() {
            if front.hedge_settled && ts_ms >= front.ts_ms + 2_000 {
                if let Some(done) = self.active_signals.pop_front() {
                    self.completed.push(done);
                }
            } else {
                break;
            }
        }

        // 2. 触发门控检查
        if self.ent_bid <= 0.0 || self.ent_ask <= 0.0 || vol_1s < self.cfg.min_vol_1s_bps {
            return;
        }

        // 做多狙击：Lighter 公允价显著高于 Entropy 卖一
        let long_edge = ((fair_px - self.ent_ask) / fair_px) * 10_000.0;
        if long_edge >= self.cfg.min_edge_bps && ts_ms >= self.last_long_ts + self.cfg.cooldown_ms {
            self.last_long_ts = ts_ms;
            self.active_signals.push_back(SniperSignal {
                ts_ms,
                side: Side::Buy,
                ent_trigger_px: self.ent_ask,
                fair_at_trigger: fair_px,
                edge_bps: long_edge,
                vol_1s_bps: vol_1s,
                stale_cleared_ms: None,
                hedge_settled: false,
                net_pnl_bps: None,
            });
        }

        // 做空狙击：Entropy 买一显著高于 Lighter 公允价
        let short_edge = ((self.ent_bid - fair_px) / fair_px) * 10_000.0;
        if short_edge >= self.cfg.min_edge_bps && ts_ms >= self.last_short_ts + self.cfg.cooldown_ms
        {
            self.last_short_ts = ts_ms;
            self.active_signals.push_back(SniperSignal {
                ts_ms,
                side: Side::Sell,
                ent_trigger_px: self.ent_bid,
                fair_at_trigger: fair_px,
                edge_bps: short_edge,
                vol_1s_bps: vol_1s,
                stale_cleared_ms: None,
                hedge_settled: false,
                net_pnl_bps: None,
            });
        }
    }
}

impl SniperConfig {
    /// 规格里写明的门控默认值。`est_fee_slip_bps` 必须由调用方给出
    /// （Entropy taker 费率 + 0.8 bps 对冲滑点缓冲），这里不内置费率。
    pub fn new(est_fee_slip_bps: f64) -> Self {
        Self {
            min_edge_bps: 5.5,
            min_vol_1s_bps: 4.0,
            cooldown_ms: 1_800,
            hedge_delay_ms: 170,
            est_fee_slip_bps,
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

    fn fixture() -> EntropyShadowSniper {
        EntropyShadowSniper::new("io:NVDA", SniperConfig::new(2.5))
    }

    #[test]
    fn hedge_net_waits_170ms_and_stale_life_is_duration() {
        let mut sniper = fixture();
        sniper.on_entropy_bbo(0, 100.02, 99.0);
        sniper.on_lighter_fair(1_000, 100.0);
        assert!(sniper.active_signals.is_empty());

        // 5 bps 窗内波动，卖一相对公允有足够 edge，只触发做多。
        // last_long_ts 从 0 起算，第一笔也要过 cooldown。
        sniper.on_lighter_fair(1_800, 100.05);
        assert_eq!(sniper.active_signals.len(), 1);
        let sig = &sniper.active_signals[0];
        assert_eq!(sig.side, Side::Buy);
        approx(sig.ent_trigger_px, 99.0);
        assert!(sig.net_pnl_bps.is_none());
        assert!(sig.stale_cleared_ms.is_none());
        assert!(!sig.hedge_settled);

        // 卖一离开触发价，记录滞后报价存活时长，而不是绝对时间戳。
        sniper.on_entropy_bbo(1_900, 100.02, 99.5);
        approx(
            sniper.active_signals[0].stale_cleared_ms.unwrap() as f64,
            100.0,
        );

        // 169ms 时即使已经有更晚的公允价，也不得结算。
        sniper.on_lighter_fair(1_969, 100.20);
        assert!(sniper.active_signals[0].net_pnl_bps.is_none());

        sniper.on_lighter_fair(1_970, 100.20);
        let gross = ((100.20 - 99.0) / 99.0) * 10_000.0;
        approx(sniper.active_signals[0].net_pnl_bps.unwrap(), gross - 2.5);
        assert!(sniper.active_signals[0].hedge_settled);
        assert!(sniper.completed.is_empty());

        sniper.on_lighter_fair(3_799, 100.20);
        assert!(sniper.completed.is_empty());
        sniper.on_lighter_fair(3_800, 100.20);
        assert_eq!(sniper.completed.len(), 1);
        assert!(sniper.active_signals.is_empty());
        approx(sniper.completed[0].net_pnl_bps.unwrap(), gross - 2.5);
    }

    #[test]
    fn short_signal_respects_cooldown_and_vol_gate() {
        let mut sniper = fixture();
        sniper.on_entropy_bbo(0, 101.0, 101.2);
        sniper.on_lighter_fair(1_000, 100.0);
        sniper.on_lighter_fair(1_800, 100.05);
        assert_eq!(sniper.active_signals.len(), 1);
        assert_eq!(sniper.active_signals[0].side, Side::Sell);

        // 冷却期内即使 edge 还在也不再开一笔。
        sniper.on_lighter_fair(2_800, 100.10);
        assert_eq!(sniper.active_signals.len(), 1);

        // 波动不足 4 bps 时不触发。时间戳已过 cooldown，所以挡住它的是波动门。
        let mut quiet = fixture();
        quiet.on_entropy_bbo(0, 101.0, 99.0);
        quiet.on_lighter_fair(1_000, 100.0);
        quiet.on_lighter_fair(1_800, 100.01);
        assert!(quiet.active_signals.is_empty());
    }
}
