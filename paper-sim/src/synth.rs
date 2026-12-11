//! 市场事件抽象 + 确定性合成行情（无网络时用于验证排队模拟）。

use std::collections::BTreeMap;

#[derive(Debug, Clone)]
pub enum MarketEvent {
    Book {
        ts_ns: u64,
        snapshot: bool,
        bids: Vec<(f64, f64)>,
        asks: Vec<(f64, f64)>,
    },
    Trade {
        ts_ns: u64,
        px: f64,
        sz: f64,
    },
}

impl MarketEvent {
    pub fn ts_ns(&self) -> u64 {
        match self {
            MarketEvent::Book { ts_ns, .. } | MarketEvent::Trade { ts_ns, .. } => *ts_ns,
        }
    }
}

struct Rng(u64);
impl Rng {
    fn next(&mut self) -> u64 {
        // xorshift64*
        let mut x = self.0;
        x ^= x >> 12;
        x ^= x << 25;
        x ^= x >> 27;
        self.0 = x;
        x.wrapping_mul(0x2545F4914F6CDD1D)
    }
    fn f(&mut self) -> f64 {
        (self.next() >> 11) as f64 / (1u64 << 53) as f64
    }
    fn exp(&mut self, mean: f64) -> f64 {
        -mean * (1.0 - self.f()).max(1e-12).ln()
    }
}

/// 以 tick 为单位维护的合成盘口。
pub struct SynthMarket {
    rng: Rng,
    pub tick: f64,
    lvl_ticks: i64,
    bids: BTreeMap<i64, f64>,
    asks: BTreeMap<i64, f64>,
    ts_ns: u64,
    step_ns: u64,
    mean_level: f64,
    started: bool,
}

impl SynthMarket {
    pub fn new(seed: u64, start_mid: f64, tick: f64, lvl_ticks: i64, mean_level: f64) -> Self {
        let mid_t = (start_mid / tick).round() as i64;
        let mut s = Self {
            rng: Rng(seed.max(1) ^ 0x9E3779B97F4A7C15),
            tick,
            lvl_ticks,
            bids: BTreeMap::new(),
            asks: BTreeMap::new(),
            ts_ns: 1_700_000_000_000_000_000,
            step_ns: 10_000_000,
            mean_level,
            started: false,
        };
        let half = lvl_ticks * 3 / 2;
        for i in 0..8 {
            let b = mid_t - half - i * lvl_ticks;
            let a = mid_t + half + i * lvl_ticks;
            let (sb, sa) = (s.rng.exp(mean_level) + 1.0, s.rng.exp(mean_level) + 1.0);
            s.bids.insert(b, sb);
            s.asks.insert(a, sa);
        }
        s
    }

    /// 当前 BBO：((bid_px, bid_sz), (ask_px, ask_sz))
    pub fn top(&self) -> Option<((f64, f64), (f64, f64))> {
        let (bk, bs) = self.bids.iter().next_back()?;
        let (ak, as_) = self.asks.iter().next()?;
        Some(((self.px(*bk), *bs), (self.px(*ak), *as_)))
    }

    pub fn now_ns(&self) -> u64 {
        self.ts_ns
    }

    fn px(&self, k: i64) -> f64 {
        k as f64 * self.tick
    }

    fn snapshot(&self) -> MarketEvent {
        MarketEvent::Book {
            ts_ns: self.ts_ns,
            snapshot: true,
            bids: self.bids.iter().rev().map(|(k, s)| (self.px(*k), *s)).collect(),
            asks: self.asks.iter().map(|(k, s)| (self.px(*k), *s)).collect(),
        }
    }

    /// 前进一个 10ms 步长，返回该步产生的事件（时间戳递增）。
    pub fn step(&mut self) -> Vec<MarketEvent> {
        let mut out = Vec::new();
        if !self.started {
            self.started = true;
            out.push(self.snapshot());
            return out;
        }
        self.ts_ns += self.step_ns;
        let ts = self.ts_ns;
        let mut dbids: Vec<(f64, f64)> = Vec::new();
        let mut dasks: Vec<(f64, f64)> = Vec::new();

        // 1) 成交：打在最优价位
        if self.rng.f() < 0.35 {
            let sell_hits_bid = self.rng.f() < 0.5;
            let sz = self.rng.exp(self.mean_level * 0.25).max(0.01);
            if sell_hits_bid {
                if let Some((&k, &s)) = self.bids.iter().next_back() {
                    let take = sz.min(s);
                    out.push(MarketEvent::Trade { ts_ns: ts, px: self.px(k), sz: take });
                    let rest = s - take;
                    if rest <= 1e-9 {
                        self.bids.remove(&k);
                        dbids.push((self.px(k), 0.0));
                    } else {
                        self.bids.insert(k, rest);
                        dbids.push((self.px(k), rest));
                    }
                }
            } else if let Some((&k, &s)) = self.asks.iter().next() {
                let take = sz.min(s);
                out.push(MarketEvent::Trade { ts_ns: ts, px: self.px(k), sz: take });
                let rest = s - take;
                if rest <= 1e-9 {
                    self.asks.remove(&k);
                    dasks.push((self.px(k), 0.0));
                } else {
                    self.asks.insert(k, rest);
                    dasks.push((self.px(k), rest));
                }
            }
        }

        // 2) 撤单 / 新增：靠近盘口的前 3 档
        for _ in 0..2 {
            let is_bid = self.rng.f() < 0.5;
            let depth = (self.rng.next() % 3) as usize;
            let cancel = self.rng.f() < 0.55;
            let frac = 0.1 + 0.5 * self.rng.f();
            let add = self.rng.exp(self.mean_level * 0.3);
            let (map, dv) = if is_bid { (&mut self.bids, &mut dbids) } else { (&mut self.asks, &mut dasks) };
            let key = if is_bid { map.keys().rev().nth(depth).copied() } else { map.keys().nth(depth).copied() };
            if let Some(k) = key {
                let s = map[&k];
                let ns = if cancel { s * (1.0 - frac) } else { s + add };
                if ns < 0.05 {
                    map.remove(&k);
                    dv.push((k as f64 * self.tick, 0.0));
                } else {
                    map.insert(k, ns);
                    dv.push((k as f64 * self.tick, ns));
                }
            }
        }

        // 3) 价差修复：盘口过宽时在价差内新增最优档；档位不足时补深
        let (bb, ba) = (self.bids.keys().next_back().copied(), self.asks.keys().next().copied());
        if let (Some(b), Some(a)) = (bb, ba) {
            let spread = a - b;
            if spread > self.lvl_ticks * 2 && self.rng.f() < 0.25 {
                let sz = self.rng.exp(self.mean_level) + 1.0;
                let off = 1 + (self.rng.next() % (self.lvl_ticks.max(2) as u64 / 2).max(1)) as i64;
                if self.rng.f() < 0.5 {
                    self.bids.insert(b + off, sz);
                    dbids.push(((b + off) as f64 * self.tick, sz));
                } else {
                    self.asks.insert(a - off, sz);
                    dasks.push(((a - off) as f64 * self.tick, sz));
                }
            }
        }
        while self.bids.len() < 6 {
            let w = *self.bids.keys().next().unwrap();
            let sz = self.rng.exp(self.mean_level) + 1.0;
            self.bids.insert(w - self.lvl_ticks, sz);
            dbids.push(((w - self.lvl_ticks) as f64 * self.tick, sz));
        }
        while self.asks.len() < 6 {
            let w = *self.asks.keys().next_back().unwrap();
            let sz = self.rng.exp(self.mean_level) + 1.0;
            self.asks.insert(w + self.lvl_ticks, sz);
            dasks.push(((w + self.lvl_ticks) as f64 * self.tick, sz));
        }

        if !dbids.is_empty() || !dasks.is_empty() {
            out.push(MarketEvent::Book { ts_ns: ts, snapshot: false, bids: dbids, asks: dasks });
        }
        out
    }
}
