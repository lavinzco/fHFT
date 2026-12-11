//! 与交易所无关的模拟撮合核心：ALO 挂单 → 排队（queue position）→ 成交。
//!
//! 排队模型
//! ---------
//! * 下单后经过 `submit_latency_ms` 才在撮合侧"生效"；生效时若价格会吃单则按 ALO 拒单，
//!   否则排在该价位**当前可见深度的队尾**（`ahead = 该价位镜像盘口数量`）；
//!   价位在盘口之内（改善 BBO）则 `ahead = 0`。
//! * 公开成交（trade）先消耗 `ahead`，耗尽后才轮到我们成交；成交价穿过我们的价格则直接全部成交。
//! * 盘口某价位数量减少：先扣除"已被成交解释"的部分（trade_accum），剩余视为撤单，
//!   按 `CancelModel` 分摊到我们前面的队列：
//!     - Conservative：撤单不使我们前移（最悲观）
//!     - Proportional：按 ahead / 档位剩余 比例前移（默认，prob-queue 风格）
//!     - Optimistic：撤单全部发生在我们前面（最乐观）
//! * 撤单同样有 `cancel_latency_ms` 延迟，期间订单仍可被成交（模拟"撤单在途被吃"）。
//!
//! 已知近似：若 delta 先于对应 trade 到达，则这部分减量会先被当作撤单，轻微高估前移。

use serde_json::{json, Value};
use std::collections::{BTreeMap, HashMap};
use std::fs::File;
use std::io::{BufWriter, Write};

const PX_SCALE: f64 = 1e8;

#[inline]
pub fn pxk(px: f64) -> i64 {
    (px * PX_SCALE).round() as i64
}
#[inline]
pub fn pxf(k: i64) -> f64 {
    k as f64 / PX_SCALE
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Side {
    Buy,
    Sell,
}

impl Side {
    pub fn sign(self) -> f64 {
        match self {
            Side::Buy => 1.0,
            Side::Sell => -1.0,
        }
    }
    pub fn as_str(self) -> &'static str {
        match self {
            Side::Buy => "buy",
            Side::Sell => "sell",
        }
    }
    pub fn from_is_buy(b: bool) -> Self {
        if b {
            Side::Buy
        } else {
            Side::Sell
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CancelModel {
    Conservative,
    Proportional,
    Optimistic,
}

impl std::str::FromStr for CancelModel {
    type Err = String;
    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.to_ascii_lowercase().as_str() {
            "conservative" | "cons" => Ok(Self::Conservative),
            "proportional" | "prob" => Ok(Self::Proportional),
            "optimistic" | "opt" => Ok(Self::Optimistic),
            o => Err(format!("unknown cancel model: {o}")),
        }
    }
}

#[derive(Debug, Clone)]
pub struct SimConfig {
    pub submit_latency_ms: u64,
    pub cancel_latency_ms: u64,
    pub cancel_model: CancelModel,
    /// 负数 = 返佣（bps of notional）
    pub maker_fee_bps: f64,
    pub markout_secs: Vec<f64>,
    pub log_path: Option<String>,
}

impl Default for SimConfig {
    fn default() -> Self {
        Self {
            submit_latency_ms: 15,
            cancel_latency_ms: 15,
            cancel_model: CancelModel::Proportional,
            maker_fee_bps: -0.5,
            markout_secs: vec![1.0, 5.0, 30.0],
            log_path: None,
        }
    }
}

#[derive(Debug, Clone)]
pub struct SimOrder {
    pub id: u64,
    pub side: Side,
    pub px: f64,
    pub sz: f64,
    pub remaining: f64,
    pub reduce_only: bool,
    pub submit_ns: u64,
    pub active_at_ns: u64,
    pub live: bool,
    /// 前方队列量（仅 live 后有意义）
    pub ahead: f64,
    pub initial_ahead: f64,
    pub cancel_at_ns: Option<u64>,
    pub filled: f64,
}

impl SimOrder {
    pub fn key(&self) -> i64 {
        pxk(self.px)
    }
    pub fn is_cancelling(&self) -> bool {
        self.cancel_at_ns.is_some()
    }
}

#[derive(Debug, Clone)]
pub struct Fill {
    pub ts_ns: u64,
    pub order_id: u64,
    pub side: Side,
    pub px: f64,
    pub sz: f64,
    pub queue_wait_ns: u64,
    pub initial_ahead: f64,
    pub order_done: bool,
}

#[derive(Debug, Clone)]
pub enum SimEvent {
    Accepted { id: u64, ts_ns: u64, ahead: f64 },
    Rejected { id: u64, side: Side, ts_ns: u64, reason: &'static str },
    Fill(Fill),
    Canceled { id: u64, ts_ns: u64, remaining: f64 },
}

#[derive(Debug, Default, Clone)]
pub struct Portfolio {
    pub net_size: f64,
    pub avg_entry_px: f64,
    pub realized_pnl: f64,
    pub fees: f64,
    pub volume_notional: f64,
    pub fills: u64,
    pub long_since_ns: Option<u64>,
    pub short_since_ns: Option<u64>,
}

impl Portfolio {
    pub fn on_fill(&mut self, side: Side, px: f64, sz: f64, ts_ns: u64, fee_bps: f64) {
        self.fills += 1;
        self.volume_notional += px * sz;
        self.fees += px * sz * fee_bps / 1e4;
        let signed = side.sign() * sz;
        let prev = self.net_size;
        if prev == 0.0 || prev.signum() == signed.signum() {
            let new = prev + signed;
            self.avg_entry_px = (self.avg_entry_px * prev.abs() + px * sz) / new.abs().max(1e-18);
            self.net_size = new;
        } else {
            let closing = sz.min(prev.abs());
            self.realized_pnl += closing * (px - self.avg_entry_px) * prev.signum();
            let new = prev + signed;
            if new.abs() < 1e-12 {
                self.net_size = 0.0;
                self.avg_entry_px = 0.0;
            } else if new.signum() != prev.signum() {
                self.net_size = new;
                self.avg_entry_px = px;
            } else {
                self.net_size = new;
            }
        }
        if self.net_size.abs() < 1e-12 {
            self.net_size = 0.0;
        }
        self.long_since_ns = if self.net_size > 0.0 {
            self.long_since_ns.or(Some(ts_ns))
        } else {
            None
        };
        self.short_since_ns = if self.net_size < 0.0 {
            self.short_since_ns.or(Some(ts_ns))
        } else {
            None
        };
    }

    pub fn unrealized(&self, mid: f64) -> f64 {
        self.net_size * (mid - self.avg_entry_px)
    }
    pub fn total_pnl(&self, mid: f64) -> f64 {
        self.realized_pnl + self.unrealized(mid) - self.fees
    }
}

#[derive(Debug, Default, Clone)]
pub struct Stats {
    pub submitted: u64,
    pub accepted: u64,
    pub rejected: u64,
    pub canceled: u64,
    pub canceled_unfilled: u64,
    pub canceled_partial: u64,
    pub fully_filled: u64,
    pub fill_events: u64,
    pub filled_while_cancelling: u64,
    pub queue_wait_sum_ms: f64,
    pub queue_wait_n: u64,
    pub initial_ahead_sum: f64,
    /// horizon -> (sum_bps, n)
    pub markout: Vec<(f64, f64, u64)>,
}

struct PendingMarkout {
    ts_ns: u64,
    side: Side,
    px: f64,
    next_idx: usize,
}

pub struct PaperExchange {
    pub cfg: SimConfig,
    pub orders: BTreeMap<u64, SimOrder>,
    next_id: u64,
    bids: BTreeMap<i64, f64>,
    asks: BTreeMap<i64, f64>,
    trade_accum: HashMap<i64, f64>,
    events: Vec<SimEvent>,
    pub portfolio: Portfolio,
    pub stats: Stats,
    markouts: Vec<PendingMarkout>,
    log: Option<BufWriter<File>>,
    pub now_ns: u64,
}

impl PaperExchange {
    pub fn new(cfg: SimConfig) -> anyhow::Result<Self> {
        let log = match &cfg.log_path {
            Some(p) => {
                if let Some(parent) = std::path::Path::new(p).parent() {
                    if !parent.as_os_str().is_empty() {
                        std::fs::create_dir_all(parent)?;
                    }
                }
                Some(BufWriter::new(File::create(p)?))
            }
            None => None,
        };
        let stats = Stats {
            markout: cfg.markout_secs.iter().map(|h| (*h, 0.0, 0)).collect(),
            ..Default::default()
        };
        Ok(Self {
            cfg,
            orders: BTreeMap::new(),
            next_id: 1,
            bids: BTreeMap::new(),
            asks: BTreeMap::new(),
            trade_accum: HashMap::new(),
            events: Vec::new(),
            portfolio: Portfolio::default(),
            stats,
            markouts: Vec::new(),
            log,
            now_ns: 0,
        })
    }

    fn log(&mut self, v: Value) {
        if let Some(w) = self.log.as_mut() {
            let _ = writeln!(w, "{v}");
        }
    }

    pub fn flush(&mut self) {
        if let Some(w) = self.log.as_mut() {
            let _ = w.flush();
        }
    }

    pub fn drain_events(&mut self) -> Vec<SimEvent> {
        std::mem::take(&mut self.events)
    }

    // ---------------------------------------------------------------- book mirror

    pub fn best_bid(&self) -> Option<(f64, f64)> {
        self.bids.iter().next_back().map(|(k, s)| (pxf(*k), *s))
    }
    pub fn best_ask(&self) -> Option<(f64, f64)> {
        self.asks.iter().next().map(|(k, s)| (pxf(*k), *s))
    }
    pub fn mid(&self) -> Option<f64> {
        Some((self.best_bid()?.0 + self.best_ask()?.0) / 2.0)
    }
    pub fn level_size(&self, side: Side, px: f64) -> f64 {
        let k = pxk(px);
        match side {
            Side::Buy => self.bids.get(&k).copied().unwrap_or(0.0),
            Side::Sell => self.asks.get(&k).copied().unwrap_or(0.0),
        }
    }

    pub fn apply_snapshot(&mut self, ts_ns: u64, bids: &[(f64, f64)], asks: &[(f64, f64)]) {
        self.now_ns = self.now_ns.max(ts_ns);
        self.bids.clear();
        self.asks.clear();
        self.trade_accum.clear();
        for &(p, s) in bids {
            if p > 0.0 && s > 0.0 {
                self.bids.insert(pxk(p), s);
            }
        }
        for &(p, s) in asks {
            if p > 0.0 && s > 0.0 {
                self.asks.insert(pxk(p), s);
            }
        }
        self.clamp_all_ahead();
        self.step(ts_ns);
    }

    pub fn apply_delta(&mut self, ts_ns: u64, bids: &[(f64, f64)], asks: &[(f64, f64)]) {
        self.now_ns = self.now_ns.max(ts_ns);
        self.step(ts_ns);
        for &(p, s) in bids {
            self.update_level(Side::Buy, p, s);
        }
        for &(p, s) in asks {
            self.update_level(Side::Sell, p, s);
        }
        self.step(ts_ns);
    }

    /// 单档位更新（size<=0 即删除），并把撤单效应传导给我们的排队位置。
    pub fn update_level(&mut self, side: Side, px: f64, new_sz: f64) {
        let k = pxk(px);
        let map = match side {
            Side::Buy => &mut self.bids,
            Side::Sell => &mut self.asks,
        };
        let old = map.get(&k).copied().unwrap_or(0.0);
        let new_sz = new_sz.max(0.0);
        if new_sz <= 0.0 {
            map.remove(&k);
        } else {
            map.insert(k, new_sz);
        }
        if new_sz < old {
            let dec = old - new_sz;
            let accum = self.trade_accum.remove(&k).unwrap_or(0.0);
            let unexplained = (dec - accum).max(0.0);
            let base = (old - accum).max(1e-18);
            let model = self.cfg.cancel_model;
            for o in self.orders.values_mut() {
                if !o.live || o.side != side || o.key() != k {
                    continue;
                }
                match model {
                    CancelModel::Conservative => {}
                    CancelModel::Proportional => {
                        let frac = (unexplained / base).clamp(0.0, 1.0);
                        o.ahead *= 1.0 - frac;
                    }
                    CancelModel::Optimistic => {
                        o.ahead = (o.ahead - unexplained).max(0.0);
                    }
                }
                o.ahead = o.ahead.min(new_sz);
            }
        } else if new_sz > old {
            self.trade_accum.remove(&k);
        }
    }

    fn clamp_all_ahead(&mut self) {
        let bids = &self.bids;
        let asks = &self.asks;
        for o in self.orders.values_mut() {
            if !o.live {
                continue;
            }
            let k = o.key();
            let lvl = match o.side {
                Side::Buy => bids.get(&k),
                Side::Sell => asks.get(&k),
            }
            .copied()
            .unwrap_or(0.0);
            o.ahead = o.ahead.min(lvl);
        }
    }

    // ---------------------------------------------------------------- order entry

    /// 提交 ALO 限价单；返回本地订单 id。生效发生在 `now + submit_latency`。
    pub fn submit(&mut self, now_ns: u64, side: Side, px: f64, sz: f64, reduce_only: bool) -> u64 {
        let id = self.next_id;
        self.next_id += 1;
        let active = now_ns + self.cfg.submit_latency_ms * 1_000_000;
        self.orders.insert(
            id,
            SimOrder {
                id,
                side,
                px,
                sz,
                remaining: sz,
                reduce_only,
                submit_ns: now_ns,
                active_at_ns: active,
                live: false,
                ahead: 0.0,
                initial_ahead: 0.0,
                cancel_at_ns: None,
                filled: 0.0,
            },
        );
        self.stats.submitted += 1;
        self.log(json!({"ev":"submit","ts_ns":now_ns,"id":id,"side":side.as_str(),"px":px,"sz":sz,"reduce_only":reduce_only}));
        id
    }

    pub fn cancel(&mut self, now_ns: u64, id: u64) {
        let lat = self.cfg.cancel_latency_ms * 1_000_000;
        if let Some(o) = self.orders.get_mut(&id) {
            if o.cancel_at_ns.is_none() {
                o.cancel_at_ns = Some(now_ns + lat);
                let v = json!({"ev":"cancel_req","ts_ns":now_ns,"id":id});
                self.log(v);
            }
        }
    }

    /// 我方存活（含待生效、不含撤单在途）订单
    pub fn active_orders(&self, side: Side) -> Vec<&SimOrder> {
        self.orders
            .values()
            .filter(|o| o.side == side && !o.is_cancelling())
            .collect()
    }

    pub fn has_resting(&self, side: Side) -> bool {
        self.orders
            .values()
            .any(|o| o.side == side && o.live && !o.is_cancelling())
    }

    /// 推进时钟：生效到期的订单、执行到期的撤单。
    pub fn step(&mut self, now_ns: u64) {
        self.now_ns = self.now_ns.max(now_ns);
        let now = self.now_ns;
        let best_bid = self.best_bid().map(|x| x.0);
        let best_ask = self.best_ask().map(|x| x.0);

        let ids: Vec<u64> = self.orders.keys().copied().collect();
        for id in ids {
            let Some(o) = self.orders.get(&id).cloned() else { continue };

            // 撤单优先于生效（若撤单到期时订单还没生效，则订单从未上盘）
            if let Some(c) = o.cancel_at_ns {
                if c <= now {
                    // 先让订单在 c 之前生效（如果适用）——此处近似：未生效则直接取消
                    self.orders.remove(&id);
                    self.stats.canceled += 1;
                    if o.filled <= 0.0 {
                        self.stats.canceled_unfilled += 1;
                    } else {
                        self.stats.canceled_partial += 1;
                    }
                    self.events.push(SimEvent::Canceled { id, ts_ns: c, remaining: o.remaining });
                    self.log(json!({"ev":"canceled","ts_ns":c,"id":id,"remaining":o.remaining,"filled":o.filled,"ahead":o.ahead}));
                    continue;
                }
            }

            if !o.live && o.active_at_ns <= now {
                // ALO：生效时若会吃单则拒绝
                let crosses = match o.side {
                    Side::Buy => best_ask.map(|a| o.px >= a - 1e-12).unwrap_or(false),
                    Side::Sell => best_bid.map(|b| o.px <= b + 1e-12).unwrap_or(false),
                };
                if crosses {
                    self.orders.remove(&id);
                    self.stats.rejected += 1;
                    self.events.push(SimEvent::Rejected { id, side: o.side, ts_ns: o.active_at_ns, reason: "ALO_WOULD_CROSS" });
                    self.log(json!({"ev":"rejected","ts_ns":o.active_at_ns,"id":id,"reason":"ALO_WOULD_CROSS"}));
                    continue;
                }
                let ahead = self.level_size(o.side, o.px);
                if let Some(m) = self.orders.get_mut(&id) {
                    m.live = true;
                    m.ahead = ahead;
                    m.initial_ahead = ahead;
                }
                self.stats.accepted += 1;
                self.stats.initial_ahead_sum += ahead;
                self.events.push(SimEvent::Accepted { id, ts_ns: o.active_at_ns, ahead });
                self.log(json!({"ev":"accepted","ts_ns":o.active_at_ns,"id":id,"side":o.side.as_str(),"px":o.px,"ahead":ahead}));
            }
        }
    }

    // ---------------------------------------------------------------- trades → fills

    /// 公开成交。仅凭价格判断：成交价 <= 我方买价 → 打到我们的买盘；成交价 >= 我方卖价 → 打到卖盘。
    pub fn on_trade(&mut self, ts_ns: u64, px: f64, sz: f64) {
        self.now_ns = self.now_ns.max(ts_ns);
        self.step(ts_ns);
        let tk = pxk(px);
        *self.trade_accum.entry(tk).or_insert(0.0) += sz;

        // 买单：价格高者优先，同价按生效时间
        let mut bid_ids: Vec<u64> = self
            .orders
            .values()
            .filter(|o| o.live && o.side == Side::Buy && o.key() >= tk)
            .map(|o| o.id)
            .collect();
        bid_ids.sort_by(|a, b| {
            let (oa, ob) = (&self.orders[a], &self.orders[b]);
            ob.key().cmp(&oa.key()).then(oa.active_at_ns.cmp(&ob.active_at_ns))
        });
        let mut vol = sz;
        for id in bid_ids {
            self.match_one(ts_ns, id, tk, &mut vol);
        }

        let mut ask_ids: Vec<u64> = self
            .orders
            .values()
            .filter(|o| o.live && o.side == Side::Sell && o.key() <= tk)
            .map(|o| o.id)
            .collect();
        ask_ids.sort_by(|a, b| {
            let (oa, ob) = (&self.orders[a], &self.orders[b]);
            oa.key().cmp(&ob.key()).then(oa.active_at_ns.cmp(&ob.active_at_ns))
        });
        let mut vol = sz;
        for id in ask_ids {
            self.match_one(ts_ns, id, tk, &mut vol);
        }
    }

    fn match_one(&mut self, ts_ns: u64, id: u64, trade_key: i64, vol: &mut f64) {
        let Some(o) = self.orders.get_mut(&id) else { return };
        let through = o.key() != trade_key; // 成交价比我们更差 → 我们所在价位及其前方队列已被扫完
        let fill_sz;
        if through {
            o.ahead = 0.0;
            fill_sz = o.remaining;
        } else {
            if o.ahead > 0.0 {
                let d = o.ahead.min(*vol);
                o.ahead -= d;
                *vol -= d;
            }
            if o.ahead > 1e-12 || *vol <= 1e-12 {
                return;
            }
            fill_sz = o.remaining.min(*vol);
            *vol -= fill_sz;
        }
        if fill_sz <= 1e-12 {
            return;
        }
        o.remaining -= fill_sz;
        o.filled += fill_sz;
        let done = o.remaining <= 1e-12;
        let cancelling = o.is_cancelling();
        let fill = Fill {
            ts_ns,
            order_id: id,
            side: o.side,
            px: o.px,
            sz: fill_sz,
            queue_wait_ns: ts_ns.saturating_sub(o.active_at_ns),
            initial_ahead: o.initial_ahead,
            order_done: done,
        };
        if done {
            self.orders.remove(&id);
            self.stats.fully_filled += 1;
        }
        self.record_fill(fill, cancelling);
    }

    fn record_fill(&mut self, fill: Fill, while_cancelling: bool) {
        self.portfolio
            .on_fill(fill.side, fill.px, fill.sz, fill.ts_ns, self.cfg.maker_fee_bps);
        self.stats.fill_events += 1;
        if while_cancelling {
            self.stats.filled_while_cancelling += 1;
        }
        self.stats.queue_wait_sum_ms += fill.queue_wait_ns as f64 / 1e6;
        self.stats.queue_wait_n += 1;
        self.markouts.push(PendingMarkout { ts_ns: fill.ts_ns, side: fill.side, px: fill.px, next_idx: 0 });
        self.log(json!({
            "ev":"fill","ts_ns":fill.ts_ns,"id":fill.order_id,"side":fill.side.as_str(),"px":fill.px,"sz":fill.sz,
            "queue_wait_ms":fill.queue_wait_ns as f64/1e6,"initial_ahead":fill.initial_ahead,
            "while_cancelling":while_cancelling,"net_size":self.portfolio.net_size,
            "realized":self.portfolio.realized_pnl
        }));
        self.events.push(SimEvent::Fill(fill));
    }

    // ---------------------------------------------------------------- markout & report

    pub fn poll_markouts(&mut self, now_ns: u64, mid: f64) {
        let hz: Vec<f64> = self.stats.markout.iter().map(|m| m.0).collect();
        let mut keep = Vec::with_capacity(self.markouts.len());
        let pend = std::mem::take(&mut self.markouts);
        for mut m in pend {
            while m.next_idx < hz.len() && now_ns >= m.ts_ns + (hz[m.next_idx] * 1e9) as u64 {
                let bps = m.side.sign() * (mid - m.px) / m.px * 1e4;
                let e = &mut self.stats.markout[m.next_idx];
                e.1 += bps;
                e.2 += 1;
                m.next_idx += 1;
            }
            if m.next_idx < hz.len() {
                keep.push(m);
            }
        }
        self.markouts = keep;
    }

    pub fn queue_snapshot_json(&self) -> String {
        let bbo = match (self.best_bid(), self.best_ask()) {
            (Some((bp, bs)), Some((ap, as_))) => json!([bp, bs, ap, as_]),
            _ => Value::Null,
        };
        let orders: Vec<Value> = self
            .orders
            .values()
            .map(|o| {
                let state = if o.is_cancelling() {
                    "cancelling"
                } else if o.live {
                    "resting"
                } else {
                    "pending"
                };
                json!({
                    "id": o.id,
                    "side": o.side.as_str(),
                    "px": o.px,
                    "rem": o.remaining,
                    "sz": o.sz,
                    "state": state,
                    "ahead": o.ahead,
                    "ahead0": o.initial_ahead,
                })
            })
            .collect();
        json!({"bbo": bbo, "orders": orders}).to_string()
    }

    pub fn report(&self, label: &str) -> String {
        let s = &self.stats;
        let p = &self.portfolio;
        let mid = self.mid().unwrap_or(0.0);
        let fill_rate = if s.accepted > 0 { (s.fully_filled + s.canceled_partial) as f64 / s.accepted as f64 } else { 0.0 };
        let mut out = String::new();
        out.push_str(&format!("===== paper-sim report [{label}] =====\n"));
        out.push_str(&format!(
            "orders: submitted={} accepted={} rejected(ALO)={} canceled={} (unfilled={}, partial={}) fully_filled={}\n",
            s.submitted, s.accepted, s.rejected, s.canceled, s.canceled_unfilled, s.canceled_partial, s.fully_filled
        ));
        out.push_str(&format!(
            "fills: events={} filled_while_cancel_in_flight={} order_fill_rate={:.1}%\n",
            s.fill_events, s.filled_while_cancelling, fill_rate * 100.0
        ));
        if s.accepted > 0 {
            out.push_str(&format!("avg initial queue ahead at accept: {:.4}\n", s.initial_ahead_sum / s.accepted as f64));
        }
        if s.queue_wait_n > 0 {
            out.push_str(&format!("avg queue wait to fill: {:.1} ms\n", s.queue_wait_sum_ms / s.queue_wait_n as f64));
        }
        out.push_str(&format!(
            "position: net={:.5} avg_entry={:.4} | realized={:.4} fees(neg=rebate)={:.4} unrealized={:.4} TOTAL={:.4} USD | volume=${:.1}\n",
            p.net_size, p.avg_entry_px, p.realized_pnl, p.fees, p.unrealized(mid), p.total_pnl(mid), p.volume_notional
        ));
        for (h, sum, n) in &s.markout {
            if *n > 0 {
                out.push_str(&format!("markout {:>4.0}s: avg {:+.3} bps (n={})\n", h, sum / *n as f64, n));
            }
        }
        out
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ex(model: CancelModel) -> PaperExchange {
        PaperExchange::new(SimConfig { submit_latency_ms: 10, cancel_latency_ms: 10, cancel_model: model, ..Default::default() }).unwrap()
    }

    const MS: u64 = 1_000_000;

    fn seed(e: &mut PaperExchange) {
        e.apply_snapshot(0, &[(100.0, 10.0), (99.0, 5.0)], &[(101.0, 8.0), (102.0, 5.0)]);
    }

    #[test]
    fn queue_position_then_trade_fill() {
        let mut e = ex(CancelModel::Proportional);
        seed(&mut e);
        let id = e.submit(0, Side::Buy, 100.0, 2.0, false);
        e.step(20 * MS);
        assert!(e.orders[&id].live);
        assert!((e.orders[&id].ahead - 10.0).abs() < 1e-9);
        e.on_trade(30 * MS, 100.0, 6.0); // 前方剩 4
        assert_eq!(e.portfolio.fills, 0);
        e.on_trade(40 * MS, 100.0, 5.0); // 前方清空，成交 1
        assert!((e.portfolio.net_size - 1.0).abs() < 1e-9);
        e.on_trade(50 * MS, 100.0, 5.0); // 再成交 1 → 完成
        assert!((e.portfolio.net_size - 2.0).abs() < 1e-9);
        assert!(e.orders.is_empty());
    }

    #[test]
    fn alo_rejects_crossing_order() {
        let mut e = ex(CancelModel::Proportional);
        seed(&mut e);
        let id = e.submit(0, Side::Buy, 101.0, 1.0, false);
        e.step(20 * MS);
        assert!(!e.orders.contains_key(&id));
        assert_eq!(e.stats.rejected, 1);
    }

    #[test]
    fn trade_through_fills_without_queue() {
        let mut e = ex(CancelModel::Conservative);
        seed(&mut e);
        e.submit(0, Side::Sell, 101.0, 1.0, false);
        e.step(20 * MS);
        e.on_trade(30 * MS, 101.5, 0.1); // 成交价高于我们的卖价 → 穿价
        assert!((e.portfolio.net_size + 1.0).abs() < 1e-9);
    }

    #[test]
    fn proportional_cancel_moves_queue_forward() {
        let mut e = ex(CancelModel::Proportional);
        seed(&mut e);
        e.submit(0, Side::Buy, 100.0, 1.0, false);
        e.step(20 * MS);
        e.apply_delta(30 * MS, &[(100.0, 5.0)], &[]); // 10 → 5，无成交 = 撤单
        let o = e.orders.values().next().unwrap();
        assert!((o.ahead - 5.0).abs() < 1e-9);
    }

    #[test]
    fn trade_explained_decrease_not_double_counted() {
        let mut e = ex(CancelModel::Proportional);
        seed(&mut e);
        e.submit(0, Side::Buy, 100.0, 1.0, false);
        e.step(20 * MS);
        e.on_trade(30 * MS, 100.0, 4.0); // ahead 10 → 6
        e.apply_delta(31 * MS, &[(100.0, 6.0)], &[]); // 减量 4 已被成交解释
        assert!((e.orders.values().next().unwrap().ahead - 6.0).abs() < 1e-9);
    }

    #[test]
    fn cancel_in_flight_can_still_fill() {
        let mut e = ex(CancelModel::Optimistic);
        e.apply_snapshot(0, &[(100.0, 1.0)], &[(101.0, 1.0)]);
        let id = e.submit(0, Side::Buy, 100.0, 1.0, false);
        e.step(20 * MS);
        e.cancel(25 * MS, id);
        e.on_trade(30 * MS, 100.0, 5.0); // 撤单尚未生效（35ms）
        assert!((e.portfolio.net_size - 1.0).abs() < 1e-9);
        assert_eq!(e.stats.filled_while_cancelling, 1);
    }

    #[test]
    fn portfolio_pnl_roundtrip() {
        let mut p = Portfolio::default();
        p.on_fill(Side::Buy, 100.0, 2.0, 1, 0.0);
        p.on_fill(Side::Sell, 101.0, 2.0, 2, 0.0);
        assert!((p.realized_pnl - 2.0).abs() < 1e-9);
        assert_eq!(p.net_size, 0.0);
    }
}
