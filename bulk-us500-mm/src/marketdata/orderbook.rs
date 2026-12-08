use crate::protocol::types::BookPayload;
use std::collections::{BTreeMap, VecDeque};
use std::time::{Duration, Instant};

/// 使用 1e8 定点整数作为 BTreeMap 键，与 BULK 内部定点一致且彻底杜绝浮点精度键碰撞
const PX_SCALE: f64 = 1e8;

#[inline]
pub fn to_px_key(px: f64) -> i64 {
    (px * PX_SCALE).round() as i64
}

#[inline]
pub fn from_px_key(k: i64) -> f64 {
    (k as f64) / PX_SCALE
}

#[derive(Debug, Clone, Copy)]
pub struct TopOfBook {
    pub bid_px: f64,
    pub bid_sz: f64,
    pub ask_px: f64,
    pub ask_sz: f64,
    pub mid_px: f64,
    pub spread_bps: f64,
}

#[derive(Debug, Clone)]
pub struct LocalOrderBook {
    bids: BTreeMap<i64, f64>,
    asks: BTreeMap<i64, f64>,
    initialized: bool,
    last_ex_ns: u64,
    last_snap_ex_ns: u64,
    has_delta_since_snap: bool,
    last_ws_recv: Option<Instant>,
    /// 滚动中价窗口，用于检测短时价格剧烈跳动
    mid_history: VecDeque<(Instant, f64)>,
}

impl LocalOrderBook {
    pub fn new() -> Self {
        Self {
            bids: BTreeMap::new(),
            asks: BTreeMap::new(),
            initialized: false,
            last_ex_ns: 0,
            last_snap_ex_ns: 0,
            has_delta_since_snap: false,
            last_ws_recv: None,
            mid_history: VecDeque::with_capacity(256),
        }
    }

    pub fn clear(&mut self) {
        self.bids.clear();
        self.asks.clear();
        self.initialized = false;
        self.last_ex_ns = 0;
        self.last_snap_ex_ns = 0;
        self.has_delta_since_snap = false;
        self.last_ws_recv = None;
        self.mid_history.clear();
    }

    /// 任何 BULK WS 有效帧到达时刷新本地接收心跳（不依赖 exchange_ts）
    pub fn mark_ws_heartbeat(&mut self, now: Instant) {
        self.last_ws_recv = Some(now);
    }

    /// l2Snapshot 自愈覆盖逻辑
    /// 返回 true 表示执行了全量覆盖，false 表示安全跳过
    pub fn apply_snapshot(&mut self, payload: &BookPayload, now: Instant) -> bool {
        self.last_ws_recv = Some(now);
        let snap_ex = payload.timestamp;

        // 1. 严格乱序旧帧：跳过
        if self.initialized && snap_ex < self.last_ex_ns {
            return false;
        }
        // 2. 纯冻结重复帧（期间无任何 delta 且时间戳与上次快照相同）：跳过
        if self.initialized && snap_ex == self.last_snap_ex_ns && !self.has_delta_since_snap {
            return false;
        }

        // 3. 首次初始化，或期间收到过任意 l2Delta 且 snap_ex >= last_ex：全量自愈覆盖
        self.bids.clear();
        self.asks.clear();
        for lvl in &payload.levels[0] {
            let (px, sz) = lvl.px_sz();
            if px > 0.0 && sz > 0.0 {
                self.bids.insert(to_px_key(px), sz);
            }
        }
        for lvl in &payload.levels[1] {
            let (px, sz) = lvl.px_sz();
            if px > 0.0 && sz > 0.0 {
                self.asks.insert(to_px_key(px), sz);
            }
        }

        self.initialized = true;
        self.last_snap_ex_ns = snap_ex;
        self.last_ex_ns = self.last_ex_ns.max(snap_ex);
        self.has_delta_since_snap = false;
        self.record_mid(now);
        true
    }

    /// l2Delta 增量更新
    pub fn apply_delta(&mut self, payload: &BookPayload, now: Instant) {
        self.last_ws_recv = Some(now);
        if !self.initialized {
            return;
        }
        if payload.timestamp < self.last_ex_ns {
            return;
        }
        for lvl in &payload.levels[0] {
            let (px, sz) = lvl.px_sz();
            let k = to_px_key(px);
            if sz <= 0.0 {
                self.bids.remove(&k);
            } else {
                self.bids.insert(k, sz);
            }
        }
        for lvl in &payload.levels[1] {
            let (px, sz) = lvl.px_sz();
            let k = to_px_key(px);
            if sz <= 0.0 {
                self.asks.remove(&k);
            } else {
                self.asks.insert(k, sz);
            }
        }

        self.last_ex_ns = self.last_ex_ns.max(payload.timestamp);
        self.has_delta_since_snap = true;
        self.record_mid(now);
    }

    fn record_mid(&mut self, now: Instant) {
        if let Some(tob) = self.top_of_book() {
            self.mid_history.push_back((now, tob.mid_px));
            let cutoff = now.checked_sub(Duration::from_secs(5)).unwrap_or(now);
            while let Some((ts, _)) = self.mid_history.front() {
                if *ts < cutoff {
                    self.mid_history.pop_front();
                } else {
                    break;
                }
            }
        }
    }

    pub fn is_initialized(&self) -> bool {
        self.initialized
    }

    pub fn is_stale(&self, now: Instant, max_age: Duration) -> bool {
        match self.last_ws_recv {
            Some(ts) => now.saturating_duration_since(ts) > max_age,
            None => true,
        }
    }

    /// 若为空盘或交叉盘（best_bid >= best_ask），返回 None
    pub fn top_of_book(&self) -> Option<TopOfBook> {
        if !self.initialized {
            return None;
        }
        let (&best_bid_k, &bid_sz) = self.bids.iter().next_back()?;
        let (&best_ask_k, &ask_sz) = self.asks.iter().next()?;
        if best_bid_k >= best_ask_k {
            return None;
        }
        let bid_px = from_px_key(best_bid_k);
        let ask_px = from_px_key(best_ask_k);
        let mid_px = 0.5 * (bid_px + ask_px);
        let spread_bps = ((ask_px - bid_px) / mid_px) * 10_000.0;
        Some(TopOfBook {
            bid_px,
            bid_sz,
            ask_px,
            ask_sz,
            mid_px,
            spread_bps,
        })
    }

    /// 剔除自有挂单后的真实外部盘口顶档（用于定价与点差门控，防止引擎把自己的挂单当成市场价）。
    /// `own_orders` 元素为 `(is_buy, price, remaining_abs_sz)`。
    pub fn top_of_book_excluding<I>(&self, own_orders: I) -> Option<TopOfBook>
    where
        I: IntoIterator<Item = (bool, f64, f64)>,
    {
        if !self.initialized {
            return None;
        }
        let mut own_bids: Vec<(i64, f64)> = Vec::new();
        let mut own_asks: Vec<(i64, f64)> = Vec::new();
        for (is_buy, px, sz) in own_orders {
            if px <= 0.0 || sz <= 0.0 || !px.is_finite() || !sz.is_finite() {
                continue;
            }
            let k = to_px_key(px);
            let target = if is_buy { &mut own_bids } else { &mut own_asks };
            if let Some(entry) = target.iter_mut().find(|(ek, _)| *ek == k) {
                entry.1 += sz;
            } else {
                target.push((k, sz));
            }
        }

        let (best_bid_k, bid_sz) = self.bids.iter().rev().find_map(|(&k, &sz)| {
            let own = own_bids
                .iter()
                .find(|(ek, _)| *ek == k)
                .map(|(_, s)| *s)
                .unwrap_or(0.0);
            let ext = sz - own;
            (ext > 1e-9).then_some((k, ext))
        })?;

        let (best_ask_k, ask_sz) = self.asks.iter().find_map(|(&k, &sz)| {
            let own = own_asks
                .iter()
                .find(|(ek, _)| *ek == k)
                .map(|(_, s)| *s)
                .unwrap_or(0.0);
            let ext = sz - own;
            (ext > 1e-9).then_some((k, ext))
        })?;

        if best_bid_k >= best_ask_k {
            return None;
        }
        let bid_px = from_px_key(best_bid_k);
        let ask_px = from_px_key(best_ask_k);
        let mid_px = 0.5 * (bid_px + ask_px);
        let spread_bps = ((ask_px - bid_px) / mid_px) * 10_000.0;
        Some(TopOfBook {
            bid_px,
            bid_sz,
            ask_px,
            ask_sz,
            mid_px,
            spread_bps,
        })
    }

    /// 计算最近 window 内的最大中价振幅（bps）
    pub fn max_jump_bps(&self, now: Instant, window: Duration) -> f64 {
        let cutoff = now.checked_sub(window).unwrap_or(now);
        let mut min_px = f64::INFINITY;
        let mut max_px = 0.0_f64;
        for &(ts, mid) in self.mid_history.iter().rev() {
            if ts < cutoff {
                break;
            }
            if mid < min_px {
                min_px = mid;
            }
            if mid > max_px {
                max_px = mid;
            }
        }
        if !min_px.is_finite() || min_px <= 0.0 || max_px <= min_px {
            return 0.0;
        }
        ((max_px - min_px) / min_px) * 10_000.0
    }

    /// 计算剔除自有活单后的外部前 `max_levels` 档距离衰减深度失衡（Order Book Imbalance, OBI ∈ [-1, 1]）。
    /// `OBI > 0` 表示买盘显著厚于卖盘（卖一即将被扫穿，需退/停卖单）；`OBI < 0` 表示卖盘显著厚于买盘（需退/停买单）。
    pub fn weighted_obi_excluding<I>(&self, max_levels: usize, own_orders: I) -> f64
    where
        I: IntoIterator<Item = (bool, f64, f64)>,
    {
        if !self.initialized || max_levels == 0 {
            return 0.0;
        }
        let mut own_bids: Vec<(i64, f64)> = Vec::new();
        let mut own_asks: Vec<(i64, f64)> = Vec::new();
        for (is_buy, px, sz) in own_orders {
            if px <= 0.0 || sz <= 0.0 || !px.is_finite() || !sz.is_finite() {
                continue;
            }
            let k = to_px_key(px);
            let target = if is_buy { &mut own_bids } else { &mut own_asks };
            if let Some(entry) = target.iter_mut().find(|(ek, _)| *ek == k) {
                entry.1 += sz;
            } else {
                target.push((k, sz));
            }
        }

        let mut w_bid = 0.0_f64;
        let mut lvl_idx = 0usize;
        for (&k, &sz) in self.bids.iter().rev() {
            let own = own_bids
                .iter()
                .find(|(ek, _)| *ek == k)
                .map(|(_, s)| *s)
                .unwrap_or(0.0);
            let rem = sz - own;
            if rem > 1e-9 {
                let w = 1.0 / (1.0 + lvl_idx as f64);
                w_bid += w * rem * from_px_key(k);
                lvl_idx += 1;
                if lvl_idx >= max_levels {
                    break;
                }
            }
        }

        let mut w_ask = 0.0_f64;
        let mut ask_idx = 0usize;
        for (&k, &sz) in self.asks.iter() {
            let own = own_asks
                .iter()
                .find(|(ek, _)| *ek == k)
                .map(|(_, s)| *s)
                .unwrap_or(0.0);
            let rem = sz - own;
            if rem > 1e-9 {
                let w = 1.0 / (1.0 + ask_idx as f64);
                w_ask += w * rem * from_px_key(k);
                ask_idx += 1;
                if ask_idx >= max_levels {
                    break;
                }
            }
        }

        let denom = w_bid + w_ask;
        if denom <= 1e-6 {
            0.0
        } else {
            ((w_bid - w_ask) / denom).clamp(-1.0, 1.0)
        }
    }
}

#[derive(Debug, Clone, Copy)]
struct ClassifiedTrade {
    at: Instant,
    signed_usd: f64,
    abs_usd: f64,
}

#[derive(Debug, Clone, Copy, Default)]
pub struct TradeFlowToxicity {
    /// 最近短窗口（默认 2s）带符号净主动成交额（正=主动扫卖盘，负=主动砸买盘）
    pub burst_net_usd: f64,
    /// 最近长窗口（默认 60s）总成交额
    pub twap_gross_usd: f64,
    /// 最近长窗口（默认 60s）单边失衡度 ∈ [-1, 1]（识别持续单边 TWAP 巨鲸 242）
    pub twap_imbalance: f64,
}

/// 基于盘口报价规则（Lee-Ready Quote Rule）的公开成交流毒性追踪器（零依赖未证实的 `PublicTrade.side` 布尔值）
pub struct TradeFlowTracker {
    burst_window: Duration,
    twap_window: Duration,
    trades: VecDeque<ClassifiedTrade>,
}

impl TradeFlowTracker {
    pub fn new(burst_window: Duration, twap_window: Duration) -> Self {
        let eff_twap = twap_window.max(burst_window).max(Duration::from_secs(5));
        Self {
            burst_window,
            twap_window: eff_twap,
            trades: VecDeque::with_capacity(512),
        }
    }

    pub fn clear(&mut self) {
        self.trades.clear();
    }

    /// 用成交发生时刻的本地盘口顶档判定主动成交方向：
    /// `px >= mid_px` 记为主动买（+），`px < mid_px` 记为主动卖（-）；若恰等于中价则忽略方向贡献。
    pub fn record_trade(&mut self, now: Instant, px: f64, sz: f64, tob: Option<&TopOfBook>) {
        if !px.is_finite() || !sz.is_finite() || px <= 0.0 || sz <= 0.0 {
            return;
        }
        let Some(t) = tob else {
            return;
        };
        let abs_usd = px * sz;
        let sign = if px >= t.ask_px - 1e-6 || px > t.mid_px + 1e-7 {
            1.0
        } else if px <= t.bid_px + 1e-6 || px < t.mid_px - 1e-7 {
            -1.0
        } else {
            0.0
        };
        self.trades.push_back(ClassifiedTrade {
            at: now,
            signed_usd: sign * abs_usd,
            abs_usd,
        });
        self.trim(now);
    }

    fn trim(&mut self, now: Instant) {
        let cutoff = now.checked_sub(self.twap_window).unwrap_or(now);
        while let Some(front) = self.trades.front() {
            if front.at < cutoff {
                self.trades.pop_front();
            } else {
                break;
            }
        }
    }

    pub fn evaluate(&mut self, now: Instant) -> TradeFlowToxicity {
        self.trim(now);
        let burst_cutoff = now.checked_sub(self.burst_window).unwrap_or(now);
        let mut burst_net = 0.0_f64;
        let mut twap_net = 0.0_f64;
        let mut twap_gross = 0.0_f64;

        for tr in &self.trades {
            twap_net += tr.signed_usd;
            twap_gross += tr.abs_usd;
            if tr.at >= burst_cutoff {
                burst_net += tr.signed_usd;
            }
        }
        let twap_imbalance = if twap_gross > 1e-6 {
            (twap_net / twap_gross).clamp(-1.0, 1.0)
        } else {
            0.0
        };
        TradeFlowToxicity {
            burst_net_usd: burst_net,
            twap_gross_usd: twap_gross,
            twap_imbalance,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::protocol::types::RawBookLevel;

    fn snap(ts: u64, bid: f64, ask: f64) -> BookPayload {
        BookPayload {
            symbol: Some("US500-USD".into()),
            timestamp: ts,
            levels: [
                vec![RawBookLevel::Arr(bid, 1.0)],
                vec![RawBookLevel::Arr(ask, 1.0)],
            ],
        }
    }

    #[test]
    fn snapshot_heals_ghost_order_when_timestamp_equals_last_delta() {
        let mut ob = LocalOrderBook::new();
        let t0 = Instant::now();
        assert!(ob.apply_snapshot(&snap(100, 7350.0, 7351.0), t0));

        // 收到一条时间戳=200的 delta 插入一个幽灵顶档 7350.5
        ob.apply_delta(
            &BookPayload {
                symbol: Some("US500-USD".into()),
                timestamp: 200,
                levels: [vec![RawBookLevel::Arr(7350.5, 2.0)], vec![]],
            },
            t0 + Duration::from_millis(5),
        );
        assert!((ob.top_of_book().unwrap().bid_px - 7350.5).abs() < 1e-6);

        // BULK 权威快照复用了 timestamp=200，其中 7350.5 已撤单，必须全量覆盖自愈
        assert!(ob.apply_snapshot(&snap(200, 7350.0, 7351.0), t0 + Duration::from_millis(50)));
        assert!((ob.top_of_book().unwrap().bid_px - 7350.0).abs() < 1e-6);

        // 之后再收到相同 timestamp=200 且期间无 delta 的冻结重复帧，应安全跳过
        assert!(!ob.apply_snapshot(&snap(200, 7350.0, 7351.0), t0 + Duration::from_millis(250)));
    }

    #[test]
    fn top_of_book_excluding_strips_own_solo_top_level_and_retains_shared_level() {
        let mut ob = LocalOrderBook::new();
        let t0 = Instant::now();
        ob.apply_snapshot(
            &BookPayload {
                symbol: Some("US500-USD".into()),
                timestamp: 100,
                levels: [
                    vec![
                        RawBookLevel::Arr(7266.077, 0.00825756), // 仅我方 $60 买单
                        RawBookLevel::Arr(7265.961, 0.0749007),  // 真实外部买一
                    ],
                    vec![
                        RawBookLevel::Arr(7266.859, 0.25583969), // 共享卖一（我方 0.008 + 外部 0.247）
                    ],
                ],
            },
            t0,
        );

        let ext = ob
            .top_of_book_excluding([
                (true, 7266.077, 0.00825756),
                (false, 7266.859, 0.00825700),
            ])
            .unwrap();
        // 剔除我方独挂顶档后，买一准确回落到外部真买一 7265.961
        assert!((ext.bid_px - 7265.961).abs() < 1e-6);
        assert!((ext.bid_sz - 0.0749007).abs() < 1e-6);
        // 共享卖一保留，仅扣除我方挂单量
        assert!((ext.ask_px - 7266.859).abs() < 1e-6);
        assert!((ext.ask_sz - (0.25583969 - 0.00825700)).abs() < 1e-6);
    }

    #[test]
    fn retains_levels_with_n_zero_and_positive_sz_and_deletes_only_non_positive_sz() {
        // 12-08 排雷实证：BULK 原始帧存在 `{px, sz > 0, n: 0}` 的真实有效挂单，严禁按 `n == 0` 删档！
        let mut ob = LocalOrderBook::new();
        let t0 = Instant::now();
        assert!(ob.apply_snapshot(
            &BookPayload {
                symbol: Some("US500-USD".into()),
                timestamp: 100,
                levels: [
                    vec![RawBookLevel::Obj {
                        px: 7350.0,
                        sz: 1.25,
                        n: Some(0),
                    }],
                    vec![RawBookLevel::Obj {
                        px: 7350.5,
                        sz: 2.0,
                        n: Some(0),
                    }],
                ],
            },
            t0,
        ));
        let tob = ob.top_of_book().expect("n=0 but sz>0 must stay on book");
        assert!((tob.bid_px - 7350.0).abs() < 1e-6);
        assert!((tob.bid_sz - 1.25).abs() < 1e-6);

        // delta 更新：`n: 0, sz: 0.8` 必须保留更新；`n: 3, sz: 0.0` 才清档
        ob.apply_delta(
            &BookPayload {
                symbol: Some("US500-USD".into()),
                timestamp: 200,
                levels: [
                    vec![
                        RawBookLevel::Obj {
                            px: 7350.1,
                            sz: 0.8,
                            n: Some(0),
                        },
                        RawBookLevel::Obj {
                            px: 7350.0,
                            sz: 0.0,
                            n: Some(3),
                        },
                    ],
                    vec![],
                ],
            },
            t0 + Duration::from_millis(5),
        );
        let tob2 = ob.top_of_book().unwrap();
        assert!((tob2.bid_px - 7350.1).abs() < 1e-6);
        assert!((tob2.bid_sz - 0.8).abs() < 1e-6);
    }

    #[test]
    fn weighted_obi_and_quote_inferred_trade_flow_detect_sweep_and_twap_whale() {
        let mut ob = LocalOrderBook::new();
        let t0 = Instant::now();
        // 买盘厚 (10 张 ≈ $73.5k)，卖盘极薄 (0.2 张 ≈ $1.47k) -> OBI 强正 (> 0.90)
        ob.apply_snapshot(
            &BookPayload {
                symbol: Some("US500-USD".into()),
                timestamp: 100,
                levels: [
                    vec![RawBookLevel::Arr(7350.0, 10.0)],
                    vec![RawBookLevel::Arr(7350.5, 0.2)],
                ],
            },
            t0,
        );
        let obi = ob.weighted_obi_excluding(5, []);
        assert!(obi > 0.90, "expected strong positive OBI, got {obi}");

        let tob = ob.top_of_book();
        let mut tf = TradeFlowTracker::new(Duration::from_secs(2), Duration::from_secs(60));
        // 30s 前至现在的持续单边买盘 TWAP ($35k) + 最近 1s 内突发 $22k 扫单
        tf.record_trade(t0, 7350.5, 2.0, tob.as_ref()); // ~$14.7k @ t0
        let t1 = t0 + Duration::from_secs(25);
        tf.record_trade(t1, 7350.5, 3.0, tob.as_ref()); // ~$22.05k @ t1
        let tox = tf.evaluate(t1 + Duration::from_millis(500));
        assert!(tox.burst_net_usd > 20_000.0);
        assert!(tox.twap_gross_usd > 35_000.0);
        assert!((tox.twap_imbalance - 1.0).abs() < 1e-9);
    }
}
