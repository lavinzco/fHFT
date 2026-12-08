use std::collections::VecDeque;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Side {
    Buy,
    Sell,
}

/// 因果 1s 滑动窗口波动率追踪器
pub struct VolTracker {
    window_ms: u64,
    samples: VecDeque<(u64, f64)>,
}

impl VolTracker {
    pub fn new(window_ms: u64) -> Self {
        Self {
            window_ms,
            samples: VecDeque::with_capacity(256),
        }
    }

    /// 推入最新公允价，返回过去 window_ms 内的绝对变动 (bps)
    pub fn update(&mut self, ts_ms: u64, fair_px: f64) -> f64 {
        self.samples.push_back((ts_ms, fair_px));
        let cutoff = ts_ms.saturating_sub(self.window_ms);
        while let Some(&(t, _)) = self.samples.front() {
            if t < cutoff {
                self.samples.pop_front();
            } else {
                break;
            }
        }
        if let Some(&(_, oldest_px)) = self.samples.front() {
            if oldest_px > 0.0 {
                return ((fair_px - oldest_px) / oldest_px).abs() * 10_000.0;
            }
        }
        0.0
    }
}

#[derive(Debug, Clone)]
pub struct PendingFill {
    pub ts_ms: u64,
    pub side: Side,
    pub fill_px: f64,
    pub notional_usd: f64,
    pub done_1s: bool,
    pub done_10s: bool,
    pub done_60s: bool,
}

#[derive(Default, Debug, Clone)]
pub struct MarkoutStats {
    pub fills: u64,
    pub total_notional: f64,
    pub w_markout_1s: f64,
    pub w_markout_10s: f64,
    pub w_markout_60s: f64,
    pub notional_1s: f64,
    pub notional_10s: f64,
    pub notional_60s: f64,
}

impl MarkoutStats {
    pub fn avg_1s_bps(&self) -> f64 {
        if self.notional_1s > 0.0 {
            self.w_markout_1s / self.notional_1s
        } else {
            0.0
        }
    }
    pub fn avg_10s_bps(&self) -> f64 {
        if self.notional_10s > 0.0 {
            self.w_markout_10s / self.notional_10s
        } else {
            0.0
        }
    }
    pub fn avg_60s_bps(&self) -> f64 {
        if self.notional_60s > 0.0 {
            self.w_markout_60s / self.notional_60s
        } else {
            0.0
        }
    }
}

/// 严格因果的 +1s / +10s / +60s 资金加权 Markout 统计器
pub struct MarkoutTracker {
    pending: VecDeque<PendingFill>,
    pub stats: MarkoutStats,
}

impl MarkoutTracker {
    pub fn new() -> Self {
        Self {
            pending: VecDeque::with_capacity(1024),
            stats: MarkoutStats::default(),
        }
    }

    pub fn record_fill(&mut self, ts_ms: u64, side: Side, fill_px: f64, notional_usd: f64) {
        self.stats.fills += 1;
        self.stats.total_notional += notional_usd;
        self.pending.push_back(PendingFill {
            ts_ms,
            side,
            fill_px,
            notional_usd,
            done_1s: false,
            done_10s: false,
            done_60s: false,
        });
    }

    /// 每次收到新的公允中间价时推进结算
    pub fn on_fair_price(&mut self, now_ms: u64, fair_px: f64) {
        for f in self.pending.iter_mut() {
            let sign = match f.side {
                Side::Buy => 1.0,
                Side::Sell => -1.0,
            };
            let bps = sign * ((fair_px - f.fill_px) / f.fill_px) * 10_000.0;

            if !f.done_1s && now_ms >= f.ts_ms + 1_000 {
                self.stats.w_markout_1s += bps * f.notional_usd;
                self.stats.notional_1s += f.notional_usd;
                f.done_1s = true;
            }
            if !f.done_10s && now_ms >= f.ts_ms + 10_000 {
                self.stats.w_markout_10s += bps * f.notional_usd;
                self.stats.notional_10s += f.notional_usd;
                f.done_10s = true;
            }
            if !f.done_60s && now_ms >= f.ts_ms + 60_000 {
                self.stats.w_markout_60s += bps * f.notional_usd;
                self.stats.notional_60s += f.notional_usd;
                f.done_60s = true;
            }
        }
        while let Some(front) = self.pending.front() {
            if front.done_60s {
                self.pending.pop_front();
            } else {
                break;
            }
        }
    }
}

impl Default for MarkoutTracker {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn approx(actual: f64, expected: f64) {
        assert!(
            (actual - expected).abs() < 1e-9,
            "actual={actual} expected={expected}"
        );
    }

    #[test]
    fn vol_window_keeps_only_samples_in_lookback() {
        let mut vol = VolTracker::new(1_000);

        approx(vol.update(0, 100.0), 0.0);
        // t=0 仍在 [0, 1000] 内：(101-100)/100 = 100 bps
        approx(vol.update(1_000, 101.0), 100.0);
        // cutoff = 1，t=0 被丢掉；窗口里只剩当前价，变动为 0。
        // 更早的 100 bps 跳动不得再进入结果。
        approx(vol.update(1_001, 101.0), 0.0);

        let mut vol = VolTracker::new(1_000);
        vol.update(0, 100.0);
        vol.update(400, 100.0);
        // 边界样本 t = now - window 保留：(102-100)/100 = 200 bps
        approx(vol.update(1_000, 102.0), 200.0);
        // t=400 成为最老样本：(103-100)/100 = 300 bps，t=0 已出窗
        approx(vol.update(1_400, 103.0), 300.0);
    }

    #[test]
    fn markout_settles_horizon_only_when_later_timestamp_arrives() {
        let mut markout = MarkoutTracker::new();
        markout.record_fill(1_000, Side::Buy, 100.0, 200.0);
        markout.record_fill(1_000, Side::Sell, 100.0, 50.0);
        assert_eq!(markout.stats.fills, 2);
        approx(markout.stats.total_notional, 250.0);

        // 距 fill 只有 999ms，三个 horizon 都不得结算。
        markout.on_fair_price(1_999, 101.0);
        approx(markout.stats.notional_1s, 0.0);
        approx(markout.stats.notional_10s, 0.0);
        approx(markout.stats.notional_60s, 0.0);
        approx(markout.stats.avg_1s_bps(), 0.0);

        // 正好 +1s。用这一笔公允价，不改写尚未到达的 10s/60s。
        // buy: +100 bps * 200；sell: -100 bps * 50
        markout.on_fair_price(2_000, 101.0);
        approx(markout.stats.notional_1s, 250.0);
        approx(markout.stats.w_markout_1s, 100.0 * 200.0 + (-100.0) * 50.0);
        approx(markout.stats.avg_1s_bps(), 15_000.0 / 250.0);
        approx(markout.stats.notional_10s, 0.0);
        approx(markout.stats.notional_60s, 0.0);

        // 已结算的 1s 不得被更晚的价格回写。
        markout.on_fair_price(10_999, 102.0);
        approx(markout.stats.w_markout_1s, 15_000.0);
        approx(markout.stats.notional_10s, 0.0);

        // +10s：buy +200 bps * 200；sell -200 bps * 50
        markout.on_fair_price(11_000, 102.0);
        approx(markout.stats.notional_10s, 250.0);
        approx(markout.stats.w_markout_10s, 200.0 * 200.0 + (-200.0) * 50.0);
        approx(markout.stats.avg_10s_bps(), 30_000.0 / 250.0);
        approx(markout.stats.notional_60s, 0.0);

        // +60s：buy -100 bps * 200；sell +100 bps * 50。队列随后清空。
        markout.on_fair_price(61_000, 99.0);
        approx(markout.stats.notional_60s, 250.0);
        approx(markout.stats.w_markout_60s, -100.0 * 200.0 + 100.0 * 50.0);
        approx(markout.stats.avg_60s_bps(), -15_000.0 / 250.0);
        assert!(markout.pending.is_empty());
    }
}
