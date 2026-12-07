mod shadow;

use anyhow::Result;
use futures_util::{SinkExt, StreamExt};
use serde_json::json;
use shadow::{BulkGridConfig, BulkShadowEngine};
use std::collections::{HashMap, VecDeque};
use std::env;
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::sync::mpsc;
use tokio_tungstenite::{connect_async, tungstenite::Message};
use tracing::{info, warn};

const BINANCE_FUTURES_WS: &str =
    "wss://fstream.binance.com/stream?streams=btcusdt@bookTicker/ethusdt@bookTicker/solusdt@bookTicker";
const BULK_WS_URL: &str = "wss://mainnet-ws1.bulk.trade";
const SYMBOLS: [&str; 3] = ["BTC-USD", "ETH-USD", "SOL-USD"];

#[derive(Debug)]
enum MarketEvent {
    BinanceFair {
        symbol: &'static str,
        ts_ms: u64,
        fair_px: f64,
    },
    BulkTrade {
        symbol: &'static str,
        ts_ms: u64,
        price: f64,
    },
    BulkBookUpdate {
        symbol: &'static str,
    },
}

/// 基于 1s 库存采样序列的 AR(1) 因果库存半衰期估算器：
/// q_t = phi * q_{t-1} + eps  =>  half_life_s = -ln(2) / ln(phi)
struct InventoryHalfLife {
    samples: VecDeque<f64>,
    max_samples: usize,
}

impl InventoryHalfLife {
    fn new(max_samples: usize) -> Self {
        Self {
            samples: VecDeque::with_capacity(max_samples),
            max_samples,
        }
    }

    fn push(&mut self, q_usd: f64) {
        if self.samples.len() >= self.max_samples {
            self.samples.pop_front();
        }
        self.samples.push_back(q_usd);
    }

    fn estimate_seconds(&self) -> Option<f64> {
        if self.samples.len() < 30 {
            return None;
        }
        let mut num = 0.0;
        let mut den = 0.0;
        for i in 1..self.samples.len() {
            let prev = self.samples[i - 1];
            let curr = self.samples[i];
            num += prev * curr;
            den += prev * prev;
        }
        if den <= 1e-6 {
            return None;
        }
        let phi = num / den;
        if phi <= 0.0 || phi >= 0.9999 {
            return None;
        }
        Some(-2.0_f64.ln() / phi.ln())
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter("info")
        .init();

    // 工程红线：Shadow Mode 强制默认 DRY_RUN=true，不读取私钥、不发任何实盘请求
    let dry_run = env::var("DRY_RUN")
        .map(|v| v.to_lowercase() != "false")
        .unwrap_or(true);
    if !dry_run {
        warn!("bulk-mm 当前仅为 Step 2 Shadow Mode，已强制忽略 DRY_RUN=false 并继续纯模拟运行");
    }

    let report_interval_secs: u64 = env::var("REPORT_INTERVAL_SECS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(60);

    info!(
        report_interval_secs,
        "启动 BULK 744430 微网格 Shadow Mode (BTC-USD / ETH-USD / SOL-USD)"
    );

    let (tx, mut rx) = mpsc::channel::<MarketEvent>(8192);

    // 1. 启动 Binance 永续 bookTicker 协程（外部公允价源）
    let tx_bn = tx.clone();
    tokio::spawn(async move {
        run_binance_feed(tx_bn).await;
    });

    // 2. 启动 BULK 行情协程（l2book + l2-deltas + trades）
    let tx_bulk = tx.clone();
    tokio::spawn(async move {
        run_bulk_feed(tx_bulk).await;
    });

    // 3. 初始化各标的微网格模拟引擎与库存半衰期追踪器
    let mut engines: HashMap<&'static str, BulkShadowEngine> = HashMap::new();
    let mut half_lives: HashMap<&'static str, InventoryHalfLife> = HashMap::new();
    let mut book_updates: HashMap<&'static str, u64> = HashMap::new();
    let mut trade_counts: HashMap<&'static str, u64> = HashMap::new();

    for sym in SYMBOLS {
        engines.insert(
            sym,
            BulkShadowEngine::new(BulkGridConfig {
                gamma_bps: 2.0,
                q_max_usd: 1000.0,
                delta0_bps: 1.0,
                step_bps: 0.4,
                levels: 5,
                level_usd: 150.0,
                vol_gate_bps: 5.0,
            }),
        );
        // 保留最近 1800 秒（30 分钟）的 1s 库存采样
        half_lives.insert(sym, InventoryHalfLife::new(1800));
        book_updates.insert(sym, 0);
        trade_counts.insert(sym, 0);
    }

    let mut inv_tick = tokio::time::interval(Duration::from_secs(1));
    let mut report_tick = tokio::time::interval(Duration::from_secs(report_interval_secs));

    loop {
        tokio::select! {
            Some(ev) = rx.recv() => {
                match ev {
                    MarketEvent::BinanceFair { symbol, ts_ms, fair_px } => {
                        if let Some(eng) = engines.get_mut(symbol) {
                            eng.on_fair_price(ts_ms, fair_px);
                        }
                    }
                    MarketEvent::BulkTrade { symbol, ts_ms, price } => {
                        *trade_counts.entry(symbol).or_insert(0) += 1;
                        if let Some(eng) = engines.get_mut(symbol) {
                            eng.on_bulk_trade(ts_ms, price);
                        }
                    }
                    MarketEvent::BulkBookUpdate { symbol } => {
                        *book_updates.entry(symbol).or_insert(0) += 1;
                    }
                }
            }
            _ = inv_tick.tick() => {
                for sym in SYMBOLS {
                    if let (Some(eng), Some(hl)) = (engines.get(sym), half_lives.get_mut(sym)) {
                        hl.push(eng.q_usd);
                    }
                }
            }
            _ = report_tick.tick() => {
                for sym in SYMBOLS {
                    if let (Some(eng), Some(hl)) = (engines.get(sym), half_lives.get(sym)) {
                        let st = &eng.markout.stats;
                        let hl_str = match hl.estimate_seconds() {
                            Some(s) => format!("{s:.1}s"),
                            None => "N/A".to_string(),
                        };
                        info!(
                            symbol = sym,
                            fills = st.fills,
                            notional_usd = format!("{:.0}", st.total_notional),
                            q_usd = format!("{:.0}", eng.q_usd),
                            half_life = %hl_str,
                            mk_1s_bps = format!("{:+.2}", st.avg_1s_bps()),
                            mk_10s_bps = format!("{:+.2}", st.avg_10s_bps()),
                            mk_60s_bps = format!("{:+.2}", st.avg_60s_bps()),
                            bulk_trades = trade_counts[sym],
                            bulk_book_msgs = book_updates[sym],
                            "Shadow Mode 定期统计"
                        );
                    }
                }
            }
        }
    }
}

async fn run_binance_feed(tx: mpsc::Sender<MarketEvent>) {
    loop {
        info!("连接 Binance 永续 bookTicker WS...");
        match connect_async(BINANCE_FUTURES_WS).await {
            Ok((mut ws, _)) => {
                info!("Binance 永续 WS 已连接");
                while let Some(msg) = ws.next().await {
                    match msg {
                        Ok(Message::Text(txt)) => {
                            if let Ok(v) = serde_json::from_str::<serde_json::Value>(&txt) {
                                let data = v.get("data").unwrap_or(&v);
                                let raw_sym = data.get("s").and_then(|s| s.as_str()).unwrap_or("");
                                let mapped = match raw_sym {
                                    "BTCUSDT" => Some("BTC-USD"),
                                    "ETHUSDT" => Some("ETH-USD"),
                                    "SOLUSDT" => Some("SOL-USD"),
                                    _ => None,
                                };
                                if let Some(symbol) = mapped {
                                    let bid = parse_f64(data.get("b"));
                                    let ask = parse_f64(data.get("a"));
                                    if let (Some(b), Some(a)) = (bid, ask) {
                                        if b > 0.0 && a > 0.0 {
                                            let fair_px = 0.5 * (b + a);
                                            let ts_ms = now_ms();
                                            let _ = tx.try_send(MarketEvent::BinanceFair {
                                                symbol,
                                                ts_ms,
                                                fair_px,
                                            });
                                        }
                                    }
                                }
                            }
                        }
                        Ok(Message::Ping(p)) => {
                            let _ = ws.send(Message::Pong(p)).await;
                        }
                        Ok(Message::Close(_)) | Err(_) => break,
                        _ => {}
                    }
                }
            }
            Err(e) => warn!(error = %e, "Binance WS 连接失败，2 秒后重连"),
        }
        tokio::time::sleep(Duration::from_secs(2)).await;
    }
}

async fn run_bulk_feed(tx: mpsc::Sender<MarketEvent>) {
    loop {
        info!("连接 BULK 生产 WS...");
        match connect_async(BULK_WS_URL).await {
            Ok((mut ws, _)) => {
                info!("BULK WS 已连接，订阅 l2book / l2-deltas / trades");
                let sub = json!({
                    "method": "subscribe",
                    "subscription": [
                        { "type": "l2book", "symbol": "BTC-USD" },
                        { "type": "l2-deltas", "symbol": "BTC-USD" },
                        { "type": "trades", "symbol": "BTC-USD" },
                        { "type": "l2book", "symbol": "ETH-USD" },
                        { "type": "l2-deltas", "symbol": "ETH-USD" },
                        { "type": "trades", "symbol": "ETH-USD" },
                        { "type": "l2book", "symbol": "SOL-USD" },
                        { "type": "l2-deltas", "symbol": "SOL-USD" },
                        { "type": "trades", "symbol": "SOL-USD" }
                    ]
                });
                if let Err(e) = ws.send(Message::Text(sub.to_string())).await {
                    warn!(error = %e, "BULK 订阅发送失败");
                    tokio::time::sleep(Duration::from_secs(2)).await;
                    continue;
                }

                while let Some(msg) = ws.next().await {
                    match msg {
                        Ok(Message::Text(txt)) => {
                            if let Ok(v) = serde_json::from_str::<serde_json::Value>(&txt) {
                                dispatch_bulk_frame(&v, &tx);
                            }
                        }
                        Ok(Message::Ping(p)) => {
                            let _ = ws.send(Message::Pong(p)).await;
                        }
                        Ok(Message::Close(_)) | Err(_) => break,
                        _ => {}
                    }
                }
            }
            Err(e) => warn!(error = %e, "BULK WS 连接失败，2 秒后重连"),
        }
        tokio::time::sleep(Duration::from_secs(2)).await;
    }
}

fn dispatch_bulk_frame(v: &serde_json::Value, tx: &mpsc::Sender<MarketEvent>) {
    let ch = v
        .get("type")
        .or_else(|| v.get("channel"))
        .and_then(|s| s.as_str())
        .unwrap_or("");

    let sym_raw = v
        .get("symbol")
        .or_else(|| v.pointer("/data/symbol"))
        .and_then(|s| s.as_str())
        .unwrap_or("");

    let symbol = match sym_raw {
        "BTC-USD" => "BTC-USD",
        "ETH-USD" => "ETH-USD",
        "SOL-USD" => "SOL-USD",
        _ => return,
    };

    if ch.contains("l2") || ch.contains("book") {
        let _ = tx.try_send(MarketEvent::BulkBookUpdate { symbol });
        return;
    }

    if ch.contains("trade") {
        let ts_ms = now_ms();
        // 兼容单条成交对象或成交数组
        if let Some(arr) = v.get("data").and_then(|d| d.as_array()) {
            for item in arr {
                if let Some(px) = extract_trade_px(item) {
                    let _ = tx.try_send(MarketEvent::BulkTrade {
                        symbol,
                        ts_ms,
                        price: px,
                    });
                }
            }
        } else if let Some(px) = extract_trade_px(v.get("data").unwrap_or(v)) {
            let _ = tx.try_send(MarketEvent::BulkTrade {
                symbol,
                ts_ms,
                price: px,
            });
        }
    }
}

fn extract_trade_px(v: &serde_json::Value) -> Option<f64> {
    parse_f64(v.get("px"))
        .or_else(|| parse_f64(v.get("price")))
        .or_else(|| parse_f64(v.get("p")))
}

fn parse_f64(v: Option<&serde_json::Value>) -> Option<f64> {
    let val = v?;
    val.as_f64()
        .or_else(|| val.as_str().and_then(|s| s.parse::<f64>().ok()))
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}
