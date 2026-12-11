//! bulk-us500-mm 模拟盘：复用真实 `quote_engine`/`orderbook`/`config`，
//! 用 paper_sim::sim 的排队模型代替真实下单，模拟"挂单 → 排队 → 成交"。
//!
//! 用法：
//!   cargo run --release --bin sim_bulk -- --mode synthetic --duration-secs 600
//!   cargo run --release --bin sim_bulk -- --mode live --duration-secs 3600   # 连 BULK 主网公共行情，不发任何订单
#![allow(dead_code, unused_imports)]

#[path = "../../../bulk-us500-mm/src/config.rs"]
mod config;

mod protocol {
    #[path = "../../../../bulk-us500-mm/src/protocol/types.rs"]
    pub mod types;
}
mod marketdata {
    #[path = "../../../../bulk-us500-mm/src/marketdata/orderbook.rs"]
    pub mod orderbook;
}
mod strategy {
    #[path = "../../../../bulk-us500-mm/src/strategy/quote_engine.rs"]
    pub mod quote_engine;
}

use anyhow::{Context, Result};
use clap::{Parser, ValueEnum};
use config::{is_us_market_open_hour_utc, AppConfig};
use futures_util::{SinkExt, StreamExt};
use marketdata::orderbook::LocalOrderBook;
use paper_sim::sim::{CancelModel, PaperExchange, SimConfig, SimEvent, Side};
use paper_sim::synth::{MarketEvent, SynthMarket};
use protocol::types::{BookPayload, MarketRules, PublicTrade, RawBookLevel};
use serde_json::{json, Value};
use std::path::PathBuf;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use strategy::quote_engine::{
    compute_quotes_with_defense, DesiredQuote, HysteresisState, InventoryState, QuoteDefense, QuoteMode,
    RefBasisState, SideAction,
};
use tokio::sync::mpsc;
use tokio_tungstenite::{connect_async, tungstenite::Message};

#[derive(Copy, Clone, Debug, ValueEnum)]
enum Mode {
    Synthetic,
    Live,
}

#[derive(Parser, Debug)]
#[command(about = "BULK US500 paper-trading simulator with queue-position modelling")]
struct Cli {
    #[arg(long, default_value = "../bulk-us500-mm/config.example.toml")]
    config: PathBuf,
    #[arg(long, value_enum, default_value = "synthetic")]
    mode: Mode,
    /// 覆盖配置中的标的（如 US500-USD）
    #[arg(long)]
    symbol: Option<String>,
    /// 模拟/实盘行情的运行时长（秒；synthetic 为模拟时间）
    #[arg(long, default_value_t = 600)]
    duration_secs: u64,
    #[arg(long, default_value_t = 42)]
    seed: u64,
    #[arg(long, default_value_t = 7200.0)]
    start_mid: f64,
    #[arg(long, default_value_t = 0.001)]
    tick: f64,
    #[arg(long, default_value_t = 0.0001)]
    step: f64,
    #[arg(long, default_value_t = 50.0)]
    min_notional: f64,
    /// synthetic 档位间距（tick 数）
    #[arg(long, default_value_t = 30)]
    synth_lvl_ticks: i64,
    /// synthetic 平均档位深度（合约张数）
    #[arg(long, default_value_t = 12.0)]
    synth_mean_level: f64,
    #[arg(long, default_value_t = 15)]
    submit_latency_ms: u64,
    #[arg(long, default_value_t = 15)]
    cancel_latency_ms: u64,
    /// conservative | proportional | optimistic
    #[arg(long, default_value = "proportional")]
    cancel_model: CancelModel,
    /// 负数 = 返佣 bps
    #[arg(long, default_value_t = -0.5, allow_hyphen_values = true)]
    maker_fee_bps: f64,
    /// 最小重报价间隔（ms，按事件时间）
    #[arg(long, default_value_t = 100)]
    requote_ms: u64,
    #[arg(long, default_value = "logs/paper_bulk.jsonl")]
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

fn to_payload(ts_ns: u64, bids: &[(f64, f64)], asks: &[(f64, f64)]) -> BookPayload {
    let mk = |v: &[(f64, f64)]| v.iter().map(|&(p, s)| RawBookLevel::Arr(p, s)).collect::<Vec<_>>();
    BookPayload { symbol: None, timestamp: ts_ns, levels: [mk(bids), mk(asks)] }
}

// ------------------------------------------------------------------ live feed

async fn live_feed(ws_url: String, symbol: String, tx: mpsc::Sender<MarketEvent>) {
    loop {
        match connect_async(&ws_url).await {
            Ok((ws, _)) => {
                let (mut w, mut r) = ws.split();
                let sub = json!({"method":"subscribe","subscription":[
                    {"type":"l2Snapshot","symbol":symbol},
                    {"type":"l2Delta","symbol":symbol},
                    {"type":"trades","symbol":symbol}]});
                if w.send(Message::Text(sub.to_string())).await.is_err() {
                    tokio::time::sleep(Duration::from_secs(1)).await;
                    continue;
                }
                eprintln!("[live] BULK WS subscribed: {symbol}");
                while let Some(msg) = r.next().await {
                    let Ok(Message::Text(t)) = msg else { continue };
                    let Ok(v) = serde_json::from_str::<Value>(&t) else { continue };
                    for ev in parse_frame(&v) {
                        if tx.send(ev).await.is_err() {
                            return;
                        }
                    }
                }
                eprintln!("[live] WS closed, reconnecting");
            }
            Err(e) => eprintln!("[live] connect failed: {e}"),
        }
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
}

fn parse_frame(v: &Value) -> Vec<MarketEvent> {
    let ty = v.get("type").and_then(Value::as_str).unwrap_or("");
    let data = v.get("data");
    let ts = now_ns();
    let mut out = Vec::new();
    match ty {
        "l2Snapshot" | "l2Delta" => {
            if let Some(b) = data.and_then(|d| d.get("book")) {
                if let Ok(p) = serde_json::from_value::<BookPayload>(b.clone()) {
                    let snap = ty == "l2Snapshot" || protocol::types::is_l2_delta_snapshot_frame(v, data, b);
                    let conv = |l: &Vec<RawBookLevel>| l.iter().map(|x| x.px_sz()).collect::<Vec<_>>();
                    out.push(MarketEvent::Book {
                        ts_ns: ts,
                        snapshot: snap,
                        bids: conv(&p.levels[0]),
                        asks: conv(&p.levels[1]),
                    });
                }
            }
        }
        "trades" => {
            if let Some(arr) = data.and_then(|d| d.get("trades")).and_then(Value::as_array) {
                for it in arr {
                    if let Ok(t) = serde_json::from_value::<PublicTrade>(it.clone()) {
                        out.push(MarketEvent::Trade { ts_ns: ts, px: t.px, sz: t.sz });
                    }
                }
            }
        }
        _ => {}
    }
    out
}

// ------------------------------------------------------------------ strategy glue

struct Strategy {
    cfg: AppConfig,
    rules: MarketRules,
    hyst: HysteresisState,
    last_quote_ns: u64,
    requote_ns: u64,
    use_open_hour: bool,
    cycles: u64,
    decisions_keep: u64,
}

impl Strategy {
    fn cycle(&mut self, ex: &mut PaperExchange, book: &LocalOrderBook, now: u64) {
        if now.saturating_sub(self.last_quote_ns) < self.requote_ns {
            return;
        }
        let Some(tob) = book.top_of_book() else { return };
        self.last_quote_ns = now;
        self.cycles += 1;

        // 同 main.rs：某侧无存活订单则清掉迟滞记忆，避免"静默不再挂"
        if ex.active_orders(Side::Buy).is_empty() {
            self.hyst.last_bid_px = None;
            self.hyst.last_bid_sz = None;
        }
        if ex.active_orders(Side::Sell).is_empty() {
            self.hyst.last_ask_px = None;
            self.hyst.last_ask_sz = None;
        }

        let p = &ex.portfolio;
        let inv = InventoryState {
            net_size: p.net_size,
            avg_entry_px: p.avg_entry_px,
            long_held_since_ns: p.long_since_ns,
            short_held_since_ns: p.short_since_ns,
            snapshot_synced: true,
            ..Default::default()
        };
        let i_cfg = &self.cfg.inventory;
        let inv_notional = (p.net_size * tob.mid_px).abs();
        let mode = if inv_notional >= i_cfg.hard_cap_usd * i_cfg.hard_cap_buffer_ratio {
            QuoteMode::ForceReduceOnly
        } else {
            QuoteMode::Normal
        };
        let defense = QuoteDefense {
            is_open_hour: self.use_open_hour && is_us_market_open_hour_utc(chrono::Utc::now()),
            has_resting_bid: ex.has_resting(Side::Buy),
            has_resting_ask: ex.has_resting(Side::Sell),
            ..Default::default()
        };
        let (decision, next) = compute_quotes_with_defense(
            &tob,
            &RefBasisState::default(),
            &inv,
            &self.rules,
            &self.hyst,
            &self.cfg.quote,
            i_cfg,
            mode,
            &defense,
            now,
        );
        self.hyst = next;
        let keep_ratio = self.cfg.quote.same_px_keep_min_size_ratio;
        Self::apply_side(ex, now, Side::Buy, &decision.bid_action, keep_ratio, self.rules.tick_size);
        Self::apply_side(ex, now, Side::Sell, &decision.ask_action, keep_ratio, self.rules.tick_size);
    }

    fn apply_side(ex: &mut PaperExchange, now: u64, side: Side, act: &SideAction, keep_ratio: f64, tick: f64) {
        match act {
            SideAction::Keep => {}
            SideAction::CancelSide => {
                let ids: Vec<u64> = ex.active_orders(side).iter().map(|o| o.id).collect();
                for id in ids {
                    ex.cancel(now, id);
                }
            }
            SideAction::Replace(qs) => {
                let existing: Vec<(u64, f64, f64)> =
                    ex.active_orders(side).iter().map(|o| (o.id, o.px, o.remaining)).collect();
                let mut used = vec![false; existing.len()];
                let mut to_submit: Vec<&DesiredQuote> = Vec::new();
                for q in qs {
                    let hit = existing.iter().enumerate().position(|(i, (_, px, rem))| {
                        !used[i] && (px - q.price).abs() < tick * 0.5 && *rem >= q.size * keep_ratio
                    });
                    match hit {
                        Some(i) => used[i] = true,
                        None => to_submit.push(q),
                    }
                }
                for (i, (id, _, _)) in existing.iter().enumerate() {
                    if !used[i] {
                        ex.cancel(now, *id);
                    }
                }
                for q in to_submit {
                    ex.submit(now, side, q.price, q.size, q.reduce_only);
                }
            }
        }
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    let cli = Cli::parse();
    let mut cfg = AppConfig::load(&cli.config).with_context(|| format!("load {}", cli.config.display()))?;
    if let Some(s) = &cli.symbol {
        cfg.exchange.symbol = s.clone();
    }
    let rules = MarketRules { tick_size: cli.tick, step_size: cli.step, min_notional: cli.min_notional };

    let mut ex = PaperExchange::new(SimConfig {
        submit_latency_ms: cli.submit_latency_ms,
        cancel_latency_ms: cli.cancel_latency_ms,
        cancel_model: cli.cancel_model,
        maker_fee_bps: cli.maker_fee_bps,
        markout_secs: vec![1.0, 5.0, 30.0],
        log_path: Some(cli.log.clone()),
    })?;
    let mut book = LocalOrderBook::new();
    let mut strat = Strategy {
        cfg: cfg.clone(),
        rules,
        hyst: HysteresisState::default(),
        last_quote_ns: 0,
        requote_ns: cli.requote_ms * 1_000_000,
        use_open_hour: matches!(cli.mode, Mode::Live),
        cycles: 0,
        decisions_keep: 0,
    };

    let mut synth = SynthMarket::new(cli.seed, cli.start_mid, cli.tick, cli.synth_lvl_ticks, cli.synth_mean_level);
    let mut rx: Option<mpsc::Receiver<MarketEvent>> = None;
    if matches!(cli.mode, Mode::Live) {
        let (tx, r) = mpsc::channel(8192);
        tokio::spawn(live_feed(cfg.exchange.ws_url.clone(), cfg.exchange.symbol.clone(), tx));
        rx = Some(r);
    }

    let wall_start = Instant::now();
    let mut last_queue_wall = Instant::now();
    let mut sim_start_ns: Option<u64> = None;
    let mut last_status_ns = 0u64;
    let mut last_ts = 0u64;
    let mut events_seen = 0u64;
    let stop = tokio::signal::ctrl_c();
    tokio::pin!(stop);

    'outer: loop {
        let batch: Vec<MarketEvent> = match (&mut rx, cli.mode) {
            (Some(r), Mode::Live) => {
                tokio::select! {
                    _ = &mut stop => break 'outer,
                    m = tokio::time::timeout(Duration::from_millis(10), r.recv()) => match m {
                        Ok(Some(ev)) => {
                            let mut v = vec![ev];
                            while let Ok(e) = r.try_recv() { v.push(e); if v.len() > 512 { break; } }
                            v
                        }
                        Ok(None) => break 'outer,
                        Err(_) => Vec::new(),
                    }
                }
            }
            _ => synth.step(),
        };

        let ts_default = if matches!(cli.mode, Mode::Live) { now_ns() } else { last_ts };
        for ev in &batch {
            events_seen += 1;
            last_ts = ev.ts_ns();
            match ev {
                MarketEvent::Book { ts_ns, snapshot, bids, asks } => {
                    let payload = to_payload(*ts_ns, bids, asks);
                    let now = Instant::now();
                    if *snapshot {
                        book.apply_snapshot(&payload, now);
                        ex.apply_snapshot(*ts_ns, bids, asks);
                    } else {
                        book.apply_delta(&payload, now);
                        ex.apply_delta(*ts_ns, bids, asks);
                    }
                }
                MarketEvent::Trade { ts_ns, px, sz } => ex.on_trade(*ts_ns, *px, *sz),
            }
        }
        let now = if batch.is_empty() { ts_default.max(last_ts) } else { last_ts };
        if now == 0 {
            continue;
        }
        let start = *sim_start_ns.get_or_insert(now);
        ex.step(now);
        if let Some(mid) = ex.mid() {
            ex.poll_markouts(now, mid);
        }
        strat.cycle(&mut ex, &book, now);
        for e in ex.drain_events() {
            if let SimEvent::Fill(f) = e {
                println!(
                    "[fill] {} {} @ {:.4} sz={:.5} wait={:.0}ms ahead0={:.3} | net={:.5} pnl={:.4}",
                    f.side.as_str(),
                    f.order_id,
                    f.px,
                    f.sz,
                    f.queue_wait_ns as f64 / 1e6,
                    f.initial_ahead,
                    ex.portfolio.net_size,
                    ex.portfolio.total_pnl(ex.mid().unwrap_or(f.px))
                );
            }
        }
        if now.saturating_sub(last_status_ns) >= cli.status_secs * 1_000_000_000 {
            last_status_ns = now;
            print!("{}", ex.report(&format!("t+{}s", (now - start) / 1_000_000_000)));
        }
        if last_queue_wall.elapsed() >= Duration::from_millis(150) {
            last_queue_wall = Instant::now();
            println!("[queue] {}", ex.queue_snapshot_json());
        }
        if now.saturating_sub(start) >= cli.duration_secs * 1_000_000_000 {
            break;
        }
        if matches!(cli.mode, Mode::Synthetic) && cli.speed > 0.0 {
            let target_s = (now.saturating_sub(start) as f64 / 1e9) / cli.speed;
            let elapsed_s = wall_start.elapsed().as_secs_f64();
            if target_s - elapsed_s >= 0.016 {
                tokio::time::sleep(Duration::from_secs_f64(target_s - elapsed_s)).await;
            }
        }
        if matches!(cli.mode, Mode::Synthetic) && events_seen % 5000 == 0 {
            tokio::task::yield_now().await;
        }
    }

    ex.flush();
    println!("[queue] {}", ex.queue_snapshot_json());
    print!("{}", ex.report("FINAL"));
    println!(
        "strategy cycles={} events={} wall={:.1}s log={}",
        strat.cycles,
        events_seen,
        wall_start.elapsed().as_secs_f64(),
        cli.log
    );
    Ok(())
}
