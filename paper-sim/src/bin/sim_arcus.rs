//! arcus-rwa-mm 模拟盘：复用真实 `compute_quotes_dual_anchor`、Arcus/BULK 行情存储与配置，
//! 用 paper_sim::sim 的排队模型模拟 ALO 挂单排队与成交（不发任何真实订单、不需要密钥）。
//!
//! Arcus 公共行情只有 BBO 顶档（无逐档深度、成交无数量），因此排队只在顶档建模：
//!   * BBO 顶档数量下降 且 期间有同价成交 → 视为成交量，消耗我们前方队列；
//!   * BBO 顶档数量下降 且 无成交 → 视为撤单，按 --cancel-model 前移；
//!   * BBO 价位让开（价格穿过我们）且期间有成交 → 该价位被扫光，我们成交。
//!
//! 用法：
//!   cargo run --release --bin sim_arcus -- --mode synthetic --duration-secs 600
//!   cargo run --release --bin sim_arcus -- --mode live --symbol MSTR-USD --duration-secs 3600
#![allow(dead_code, unused_imports)]

#[path = "../../../arcus-rwa-mm/src/config.rs"]
mod config;
#[path = "../../../arcus-rwa-mm/src/protocol.rs"]
mod protocol;
#[path = "../../../arcus-rwa-mm/src/marketdata/mod.rs"]
mod marketdata;
mod strategy {
    #[path = "../../../../arcus-rwa-mm/src/strategy/quote_engine.rs"]
    pub mod quote_engine;
}

use anyhow::{anyhow, Context, Result};
use clap::{Parser, ValueEnum};
use config::{AppConfig, MarketStrategyConfig, NetworkEnv};
use marketdata::arcus_ws::{spawn_arcus_public_ws_task, ArcusMarketStore};
use marketdata::bulk_ws::{spawn_bulk_ws_task, BulkMarketStore, BULK_MAINNET_WS_URL};
use marketdata::{now_ms, MarketWake};
use paper_sim::sim::{CancelModel, PaperExchange, Side, SimConfig, SimEvent};
use paper_sim::synth::{MarketEvent, SynthMarket};
use rust_decimal::prelude::*;
use rust_decimal::Decimal;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use strategy::quote_engine::{
    compute_quotes_dual_anchor, is_bulk_signal_valid, update_basis_ema, ArcusBookTop, BulkSignal,
    DesiredOrder, InventoryAndSignalState, MarketGuardState, MarketSpec, QuoteAction,
};
use tokio::sync::broadcast;

#[derive(Copy, Clone, Debug, ValueEnum, PartialEq, Eq)]
enum Mode {
    Synthetic,
    Live,
}

#[derive(Parser, Debug)]
#[command(about = "Arcus RWA paper-trading simulator with queue-position modelling")]
struct Cli {
    #[arg(long, default_value = "../arcus-rwa-mm/config/sandbox_300u.toml")]
    config: PathBuf,
    #[arg(long, value_enum, default_value = "synthetic")]
    mode: Mode,
    #[arg(long, value_enum, default_value = "mainnet")]
    env: NetworkEnv,
    /// 要模拟的标的（须在配置的 [[markets]] 中），默认取第一个
    #[arg(long)]
    symbol: Option<String>,
    #[arg(long, default_value_t = 600)]
    duration_secs: u64,
    #[arg(long, default_value_t = 7)]
    seed: u64,
    #[arg(long, default_value_t = 300.0)]
    start_mid: f64,
    #[arg(long, default_value_t = 0.01)]
    tick: f64,
    #[arg(long, default_value_t = 0.0001)]
    step: f64,
    #[arg(long, default_value_t = 10.0)]
    min_order_notional: f64,
    #[arg(long, default_value_t = 5)]
    synth_lvl_ticks: i64,
    #[arg(long, default_value_t = 40.0)]
    synth_mean_level: f64,
    #[arg(long, default_value_t = 20)]
    submit_latency_ms: u64,
    #[arg(long, default_value_t = 20)]
    cancel_latency_ms: u64,
    #[arg(long, default_value = "proportional")]
    cancel_model: CancelModel,
    /// Arcus 0 bps Maker
    #[arg(long, default_value_t = 0.0, allow_hyphen_values = true)]
    maker_fee_bps: f64,
    #[arg(long, default_value = "logs/paper_arcus.jsonl")]
    log: String,
    #[arg(long, default_value_t = 60)]
    status_secs: u64,
    /// synthetic 回放倍速（1=实时，0=尽快）
    #[arg(long, default_value_t = 0.0)]
    speed: f64,
}

fn now_ns() -> u64 {
    SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_nanos() as u64
}

fn dec(x: f64) -> Decimal {
    Decimal::from_str(&format!("{x:.10}")).unwrap_or(Decimal::ZERO)
}

#[derive(Default)]
struct Runtime {
    basis_ema_bps: Option<Decimal>,
    last_basis_update_ms: u64,
    bid_cd_until_ms: u64,
    ask_cd_until_ms: u64,
    last_act_ms: [u64; 2],
    halts: u64,
    cycles: u64,
    bulk_jump_cancels: u64,
    basis_defend: u64,
}

struct Sim {
    ex: PaperExchange,
    cfg: AppConfig,
    mkt: MarketStrategyConfig,
    spec: MarketSpec,
    rt: Runtime,
    /// 自上次 BBO 以来出现的成交价
    trades_since_bbo: Vec<f64>,
    have_bbo: bool,
}

/// POST_ONLY_WOULD_CROSS 后与 live.rs 一致的单侧短退避
const POST_ONLY_CROSS_BACKOFF_MS: u64 = 250;

impl Sim {
    fn side_idx(s: Side) -> usize {
        if s == Side::Buy { 0 } else { 1 }
    }

    /// 把 BBO 顶档喂给排队模拟器（见文件头部说明）
    fn on_bbo(&mut self, ts_ns: u64, bid: (f64, f64), ask: (f64, f64)) {
        if !self.have_bbo {
            self.have_bbo = true;
            self.ex.apply_snapshot(ts_ns, &[bid], &[ask]);
            self.trades_since_bbo.clear();
            return;
        }
        self.ex.step(ts_ns);
        let prev_bid = self.ex.best_bid();
        let prev_ask = self.ex.best_ask();
        let tr = std::mem::take(&mut self.trades_since_bbo);
        let eps = self.spec.tick_size.to_f64().unwrap_or(0.01) * 0.25;

        // ---- 买盘
        if let Some((pb, sb)) = prev_bid {
            if (bid.0 - pb).abs() < eps {
                if bid.1 < sb && tr.iter().any(|p| (p - pb).abs() < eps) {
                    self.ex.on_trade(ts_ns, pb, sb - bid.1);
                }
                self.ex.update_level(Side::Buy, bid.0, bid.1);
            } else if bid.0 < pb {
                // 原顶档消失：若期间有 <= pb 的成交，视为被扫光
                if tr.iter().any(|p| *p <= pb + eps) {
                    self.ex.on_trade(ts_ns, pb, sb);
                }
                self.ex.update_level(Side::Buy, pb, 0.0);
                self.ex.update_level(Side::Buy, bid.0, bid.1);
            } else {
                self.ex.update_level(Side::Buy, bid.0, bid.1);
            }
        } else {
            self.ex.update_level(Side::Buy, bid.0, bid.1);
        }
        // ---- 卖盘
        if let Some((pa, sa)) = prev_ask {
            if (ask.0 - pa).abs() < eps {
                if ask.1 < sa && tr.iter().any(|p| (p - pa).abs() < eps) {
                    self.ex.on_trade(ts_ns, pa, sa - ask.1);
                }
                self.ex.update_level(Side::Sell, ask.0, ask.1);
            } else if ask.0 > pa {
                if tr.iter().any(|p| *p >= pa - eps) {
                    self.ex.on_trade(ts_ns, pa, sa);
                }
                self.ex.update_level(Side::Sell, pa, 0.0);
                self.ex.update_level(Side::Sell, ask.0, ask.1);
            } else {
                self.ex.update_level(Side::Sell, ask.0, ask.1);
            }
        } else {
            self.ex.update_level(Side::Sell, ask.0, ask.1);
        }
        self.ex.step(ts_ns);
    }

    fn on_trade_px(&mut self, px: f64) {
        self.trades_since_bbo.push(px);
    }

    fn evaluate(
        &mut self,
        ts_ns: u64,
        book: &ArcusBookTop,
        guard: &MarketGuardState,
        bulk: Option<&BulkSignal>,
    ) {
        self.ex.step(ts_ns);
        let ts_ms = ts_ns / 1_000_000;
        self.rt.cycles += 1;

        self.post_step(ts_ns);

        let bulk_valid = bulk.is_some_and(|b| is_bulk_signal_valid(b, &self.cfg.bulk_filter));
        if bulk_valid {
            let a = bulk.unwrap();
            let dt = if self.rt.last_basis_update_ms == 0 {
                0.0
            } else {
                ts_ms.saturating_sub(self.rt.last_basis_update_ms) as f64 / 1000.0
            };
            self.rt.basis_ema_bps =
                update_basis_ema(self.rt.basis_ema_bps, a.mid, book.mid(), dt, self.mkt.basis_ema_window_secs);
            self.rt.last_basis_update_ms = ts_ms;
        }

        let p = &self.ex.portfolio;
        let holding_secs = p
            .long_since_ns
            .or(p.short_since_ns)
            .map(|s| ts_ns.saturating_sub(s) / 1_000_000_000)
            .unwrap_or(0);
        let inv = InventoryAndSignalState {
            position_qty: Decimal::from_f64(p.net_size).unwrap_or(Decimal::ZERO),
            holding_secs,
            other_markets_abs_notional_usd: Decimal::ZERO,
            basis_ema_bps: self.rt.basis_ema_bps,
            now_ms: ts_ms,
            bid_cooldown_until_ms: self.rt.bid_cd_until_ms,
            ask_cooldown_until_ms: self.rt.ask_cd_until_ms,
        };
        let action = compute_quotes_dual_anchor(
            &self.spec, &self.mkt, &self.cfg.risk, &self.cfg.bulk_filter, guard, book, bulk, None, &inv,
        );

        match action {
            QuoteAction::CancelAllHalt { .. } => {
                self.rt.halts += 1;
                self.cancel_side(ts_ns, Side::Buy);
                self.cancel_side(ts_ns, Side::Sell);
            }
            QuoteAction::Quote {
                bid,
                ask,
                emergency_cancel_bid,
                emergency_cancel_ask,
                bulk_jump_triggered,
                basis_defend_triggered,
                new_bid_cooldown_until_ms,
                new_ask_cooldown_until_ms,
                ..
            } => {
                if bulk_jump_triggered {
                    self.rt.bulk_jump_cancels += 1;
                }
                if basis_defend_triggered {
                    self.rt.basis_defend += 1;
                }
                self.rt.bid_cd_until_ms = new_bid_cooldown_until_ms;
                self.rt.ask_cd_until_ms = new_ask_cooldown_until_ms;
                self.reconcile(ts_ns, Side::Buy, bid, emergency_cancel_bid);
                self.reconcile(ts_ns, Side::Sell, ask, emergency_cancel_ask);
            }
        }
    }

    fn cancel_side(&mut self, ts_ns: u64, side: Side) {
        let ids: Vec<u64> = self.ex.active_orders(side).iter().map(|o| o.id).collect();
        for id in ids {
            self.ex.cancel(ts_ns, id);
        }
    }

    fn reconcile(&mut self, ts_ns: u64, side: Side, want: Option<DesiredOrder>, emergency: bool) {
        let ts_ms = ts_ns / 1_000_000;
        let idx = Self::side_idx(side);
        let Some(w) = want else {
            self.cancel_side(ts_ns, side);
            return;
        };
        let px = w.price.to_f64().unwrap_or(0.0);
        let qty = w.qty.to_f64().unwrap_or(0.0);
        let tick = self.spec.tick_size.to_f64().unwrap_or(0.01);
        let existing: Vec<(u64, f64)> = self.ex.active_orders(side).iter().map(|o| (o.id, o.px)).collect();
        if existing.len() == 1 && (existing[0].1 - px).abs() < tick * 0.5 && !emergency {
            return; // 价格一致：保持排队位置
        }
        // 非紧急：遵守 min_requote_ms
        if !emergency
            && !existing.is_empty()
            && ts_ms.saturating_sub(self.rt.last_act_ms[idx]) < self.mkt.min_requote_ms
        {
            return;
        }
        for (id, _) in &existing {
            self.ex.cancel(ts_ns, *id);
        }
        if emergency {
            self.rt.last_act_ms[idx] = ts_ms;
            return;
        }
        self.ex.submit(ts_ns, side, px, qty, w.reduce_only);
        self.rt.last_act_ms[idx] = ts_ms;
    }

    fn print_fill(&self, f: &paper_sim::sim::Fill) {
        println!(
            "[fill] {} #{} @ {:.4} sz={:.5} wait={:.0}ms ahead0={:.3} | net={:.5} pnl={:.4}",
            f.side.as_str(),
            f.order_id,
            f.px,
            f.sz,
            f.queue_wait_ns as f64 / 1e6,
            f.initial_ahead,
            self.ex.portfolio.net_size,
            self.ex.portfolio.total_pnl(self.ex.mid().unwrap_or(f.px))
        );
    }

    /// 处理 ALO 拒单 → 单侧退避
    fn post_step(&mut self, ts_ns: u64) {
        let ts_ms = ts_ns / 1_000_000;
        for e in self.ex.drain_events() {
            match e {
                // POST_ONLY_WOULD_CROSS → 单侧短退避（与 live.rs 一致）
                SimEvent::Rejected { side, .. } => {
                    let until = ts_ms + POST_ONLY_CROSS_BACKOFF_MS;
                    match side {
                        Side::Buy => self.rt.bid_cd_until_ms = self.rt.bid_cd_until_ms.max(until),
                        Side::Sell => self.rt.ask_cd_until_ms = self.rt.ask_cd_until_ms.max(until),
                    }
                }
                SimEvent::Fill(f) => self.print_fill(&f),
                _ => {}
            }
        }
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    let cli = Cli::parse();
    let mut cfg = AppConfig::load(&cli.config)?;
    let mkt = match &cli.symbol {
        Some(s) => match cfg.markets.iter().find(|m| &m.symbol == s).cloned() {
            Some(found) => found,
            None => {
                let mut tmpl = cfg.markets.first().cloned().ok_or_else(|| anyhow!("no [[markets]] in config"))?;
                eprintln!("[sim_arcus] symbol {s} not in config, using {} parameters as template", tmpl.symbol);
                tmpl.symbol = s.clone();
                tmpl.market_id = 0;
                cfg.markets.push(tmpl.clone());
                tmpl
            }
        },
        None => cfg.markets.first().cloned().ok_or_else(|| anyhow!("no [[markets]] in config"))?,
    };

    let ex = PaperExchange::new(SimConfig {
        submit_latency_ms: cli.submit_latency_ms,
        cancel_latency_ms: cli.cancel_latency_ms,
        cancel_model: cli.cancel_model,
        maker_fee_bps: cli.maker_fee_bps,
        markout_secs: vec![1.0, 5.0, 30.0],
        log_path: Some(cli.log.clone()),
    })?;

    let mut spec = MarketSpec {
        market_id: mkt.market_id,
        symbol: mkt.symbol.clone(),
        tick_size: dec(cli.tick),
        step_size: dec(cli.step),
        min_order_size: dec(cli.step),
        min_order_notional: dec(cli.min_order_notional),
    };

    let mut sim = Sim {
        ex,
        cfg: cfg.clone(),
        mkt: mkt.clone(),
        spec: spec.clone(),
        rt: Runtime::default(),
        trades_since_bbo: Vec::new(),
        have_bbo: false,
    };

    let result = match cli.mode {
        Mode::Synthetic => run_synthetic(&cli, &mut sim).await,
        Mode::Live => run_live(&cli, &mut sim, &mut spec).await,
    };
    sim.ex.flush();
    println!("[queue] {}", sim.ex.queue_snapshot_json());
    print!("{}", sim.ex.report(&format!("FINAL {}", mkt.symbol)));
    println!(
        "strategy cycles={} halts={} bulk_jump_cancels={} basis_defend={} log={}",
        sim.rt.cycles, sim.rt.halts, sim.rt.bulk_jump_cancels, sim.rt.basis_defend, cli.log
    );
    result
}

fn healthy_guard(sym_mid: f64) -> MarketGuardState {
    MarketGuardState {
        status_online: true,
        is_halted: false,
        is_outside_rth: false,
        is_upper_in_expansion_zone: false,
        is_lower_in_expansion_zone: false,
        upper_trading_bound: None,
        lower_trading_bound: None,
        mark_price: Some(dec(sym_mid)),
    }
}

async fn run_synthetic(cli: &Cli, sim: &mut Sim) -> Result<()> {
    let mut mk = SynthMarket::new(cli.seed, cli.start_mid, cli.tick, cli.synth_lvl_ticks, cli.synth_mean_level);
    let wall_start = Instant::now();
    let mut last_queue_wall = Instant::now();
    let mut start = None;
    let mut last_status = 0u64;
    let mut hist: std::collections::VecDeque<(u64, f64)> = Default::default();
    let mut rng_state = cli.seed.wrapping_mul(6364136223846793005).wrapping_add(1);
    loop {
        let evs = mk.step();
        let ts = mk.now_ns();
        let start_ns = *start.get_or_insert(ts);
        for ev in evs {
            if let MarketEvent::Trade { px, .. } = ev {
                sim.on_trade_px(px);
                // 公共成交无数量，让 trade 先登记；数量由 BBO 下降推断
            }
        }
        let Some((bid, ask)) = mk.top() else { continue };
        sim.on_bbo(ts, bid, ask);
        let mid = (bid.0 + ask.0) / 2.0;
        sim.ex.poll_markouts(ts, mid);

        // 合成 BULK 快信号：= Arcus 中间价 + 微小噪声
        rng_state ^= rng_state << 13;
        rng_state ^= rng_state >> 7;
        rng_state ^= rng_state << 17;
        let noise = ((rng_state % 2001) as f64 / 1000.0 - 1.0) * cli.tick * 0.3;
        hist.push_back((ts, mid + noise));
        while hist.front().is_some_and(|(t, _)| ts - t > 400_000_000) {
            hist.pop_front();
        }
        let bulk_mid = mid + noise;
        let ret = hist
            .iter()
            .find(|(t, _)| ts - t <= 150_000_000)
            .map(|(_, m)| (bulk_mid - m) / m * 1e4)
            .unwrap_or(0.0);
        let bulk = BulkSignal {
            mid: dec(bulk_mid),
            spread_bps: dec(1.0),
            ret_150ms_bps: dec(ret),
            age_ms: 20,
        };
        let book = ArcusBookTop {
            best_bid: dec(bid.0),
            best_bid_size: dec(bid.1),
            best_ask: dec(ask.0),
            best_ask_size: dec(ask.1),
            age_ms: 5,
        };
        sim.evaluate(ts, &book, &healthy_guard(mid), Some(&bulk));
        if ts - last_status >= cli.status_secs * 1_000_000_000 {
            last_status = ts;
            print!("{}", sim.ex.report(&format!("t+{}s", (ts - start_ns) / 1_000_000_000)));
        }
        if last_queue_wall.elapsed() >= Duration::from_millis(150) {
            last_queue_wall = Instant::now();
            println!("[queue] {}", sim.ex.queue_snapshot_json());
        }
        if ts - start_ns >= cli.duration_secs * 1_000_000_000 {
            break;
        }
        if cli.speed > 0.0 {
            let target_s = (ts.saturating_sub(start_ns) as f64 / 1e9) / cli.speed;
            let elapsed_s = wall_start.elapsed().as_secs_f64();
            if target_s - elapsed_s >= 0.016 {
                tokio::time::sleep(Duration::from_secs_f64(target_s - elapsed_s)).await;
            }
        }
    }
    Ok(())
}

async fn run_live(cli: &Cli, sim: &mut Sim, spec_out: &mut MarketSpec) -> Result<()> {
    let env = cli.env;
    let store = ArcusMarketStore::bootstrap_from_rest(env, &sim.cfg)
        .await
        .context("bootstrap /v1/markets (需要网络)")?;
    let mid = store
        .resolve_market_id(&sim.mkt.symbol)
        .await
        .ok_or_else(|| anyhow!("cannot resolve marketId for {}", sim.mkt.symbol))?;
    sim.mkt.market_id = mid;
    sim.spec = store.get_spec(mid).await.ok_or_else(|| anyhow!("no spec for market {mid}"))?;
    *spec_out = sim.spec.clone();
    let symbols = vec![sim.mkt.symbol.clone()];
    let bulk_store = BulkMarketStore::new(&symbols);
    let (wake_tx, mut wake_rx) = broadcast::channel::<MarketWake>(2048);
    let h1 = spawn_arcus_public_ws_task(env, symbols.clone(), sim.cfg.runtime.ws_rotate_hours, store.clone(), wake_tx.clone());
    let h2 = spawn_bulk_ws_task(BULK_MAINNET_WS_URL.to_owned(), symbols.clone(), bulk_store.clone(), wake_tx.clone());

    let start = now_ns();
    let mut last_status = start;
    let mut last_queue_wall = Instant::now();
    let mut tick = tokio::time::interval(Duration::from_millis(100));
    let stop = tokio::signal::ctrl_c();
    tokio::pin!(stop);
    let sym = sim.mkt.symbol.clone();

    loop {
        let mut do_eval = false;
        tokio::select! {
            _ = &mut stop => break,
            _ = tick.tick() => { do_eval = true; }
            w = wake_rx.recv() => {
                match w {
                    Ok(MarketWake::ArcusTrade { market_id, price, .. }) if market_id == mid => {
                        if let Some(p) = price.to_f64() { sim.on_trade_px(p); }
                    }
                    Ok(MarketWake::ArcusBbo { market_id }) if market_id == mid => {
                        let ts_ms = now_ms();
                        if let Some(b) = store.get_book_top(mid, ts_ms).await {
                            if b.age_ms != u64::MAX {
                                let f = |d: Decimal| d.to_f64().unwrap_or(0.0);
                                sim.on_bbo(now_ns(), (f(b.best_bid), f(b.best_bid_size)), (f(b.best_ask), f(b.best_ask_size)));
                            }
                        }
                        do_eval = true;
                    }
                    Ok(MarketWake::BulkTick { .. }) | Ok(MarketWake::ArcusGuard { .. }) => { do_eval = true; }
                    _ => {}
                }
            }
        }
        let ts = now_ns();
        if do_eval {
            let ts_ms = now_ms();
            if let (Some(book), Some(guard)) = (store.get_book_top(mid, ts_ms).await, store.get_guard(mid).await) {
                let bulk = bulk_store.get_signal(&sym, ts_ms).await;
                sim.evaluate(ts, &book, &guard, bulk.as_ref());
            } else {
                sim.ex.step(ts);
            }
        }
        if let Some(m) = sim.ex.mid() {
            sim.ex.poll_markouts(ts, m);
        }
        sim.post_step(ts);
        if ts - last_status >= cli.status_secs * 1_000_000_000 {
            last_status = ts;
            print!("{}", sim.ex.report(&format!("t+{}s", (ts - start) / 1_000_000_000)));
        }
        if last_queue_wall.elapsed() >= Duration::from_millis(200) {
            last_queue_wall = Instant::now();
            println!("[queue] {}", sim.ex.queue_snapshot_json());
        }
        if ts - start >= cli.duration_secs * 1_000_000_000 {
            break;
        }
    }
    h1.abort();
    h2.abort();
    Ok(())
}
