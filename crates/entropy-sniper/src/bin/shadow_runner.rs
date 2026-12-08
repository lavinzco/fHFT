use anyhow::{Context, Result};
use futures_util::{SinkExt, StreamExt};
use reqwest::Client;
use serde_json::json;
use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::env;
use std::fs::OpenOptions;
use std::io::Write;
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::signal;
use tokio::sync::mpsc;
use tokio_tungstenite::{connect_async, tungstenite::Message};
use tracing::{info, warn};

const LIGHTER_REST_BASE: &str = "https://mainnet.zklighter.elliot.ai";
const LIGHTER_WS_URL: &str = "wss://mainnet.zklighter.elliot.ai/stream";
const HYPERLIQUID_WS_URL: &str = "wss://api.hyperliquid.xyz/ws";

/// 映射表：(Lighter 标的名, Entropy HIP-3 标的名)
const TARGET_PAIRS: [(&str, &str); 4] = [
    ("MU", "io:MU"),
    ("INTC", "io:INTC"),
    ("NVDA", "io:NVDA"),
    ("GOOGL", "io:GOOGL"),
];

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Side {
    Buy,
    Sell,
}

impl Side {
    fn as_str(self) -> &'static str {
        match self {
            Side::Buy => "BUY",
            Side::Sell => "SELL",
        }
    }
}

/// 严格因果 1s 滑动窗口波动率追踪器
struct VolTracker {
    window_ms: u64,
    samples: VecDeque<(u64, f64)>,
}

impl VolTracker {
    fn new(window_ms: u64) -> Self {
        Self {
            window_ms,
            samples: VecDeque::with_capacity(256),
        }
    }

    fn update(&mut self, ts_ms: u64, fair_px: f64) -> f64 {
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

#[derive(Clone)]
struct SniperConfig {
    min_edge_bps: f64,
    min_vol_1s_bps: f64,
    cooldown_ms: u64,
    hedge_delay_ms: u64,
    est_fee_slip_bps: f64,
    max_ent_bbo_age_ms: u64,
}

#[derive(Debug, Clone)]
struct SniperSignal {
    ts_ms: u64,
    side: Side,
    ent_trigger_px: f64,
    ent_bbo_age_ms: u64,
    fair_at_trigger: f64,
    fair_at_hedge: Option<f64>,
    edge_bps: f64,
    vol_1s_bps: f64,
    stale_cleared_ms: Option<u64>,
    hedge_settled: bool,
    gross_bps: Option<f64>,
    net_pnl_bps: Option<f64>,
}

struct ShadowSniperState {
    cfg: SniperConfig,
    vol: VolTracker,
    last_long_ts: u64,
    last_short_ts: u64,
    ent_bid: f64,
    ent_ask: f64,
    ent_last_ts_ms: u64,
    active_signals: VecDeque<SniperSignal>,
    completed: Vec<SniperSignal>,
}

impl ShadowSniperState {
    fn new(cfg: SniperConfig) -> Self {
        Self {
            cfg,
            vol: VolTracker::new(1_000),
            last_long_ts: 0,
            last_short_ts: 0,
            ent_bid: 0.0,
            ent_ask: 0.0,
            ent_last_ts_ms: 0,
            active_signals: VecDeque::new(),
            completed: Vec::new(),
        }
    }

    fn on_entropy_bbo(&mut self, ts_ms: u64, bid: f64, ask: f64) {
        self.ent_bid = bid;
        self.ent_ask = ask;
        self.ent_last_ts_ms = ts_ms;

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

    fn on_lighter_fair(&mut self, ts_ms: u64, fair_px: f64) {
        let vol_1s = self.vol.update(ts_ms, fair_px);

        // 1. 因果结算到达 +hedge_delay_ms (+170ms) 的活跃信号
        for sig in self.active_signals.iter_mut() {
            if !sig.hedge_settled && ts_ms >= sig.ts_ms + self.cfg.hedge_delay_ms {
                let gross = match sig.side {
                    Side::Buy => ((fair_px - sig.ent_trigger_px) / sig.ent_trigger_px) * 10_000.0,
                    Side::Sell => ((sig.ent_trigger_px - fair_px) / sig.ent_trigger_px) * 10_000.0,
                };
                sig.fair_at_hedge = Some(fair_px);
                sig.gross_bps = Some(gross);
                sig.net_pnl_bps = Some(gross - self.cfg.est_fee_slip_bps);
                sig.hedge_settled = true;
            }
        }

        // 归档已结算且超过 2s 观察窗（覆盖 Entropy 撤单尾部）的信号
        while let Some(front) = self.active_signals.front() {
            if front.hedge_settled && ts_ms >= front.ts_ms + 2_000 {
                if let Some(done) = self.active_signals.pop_front() {
                    self.completed.push(done);
                }
            } else {
                break;
            }
        }

        // 2. 盘口有效性与波动率门控
        if self.ent_bid <= 0.0 || self.ent_ask <= 0.0 || self.ent_last_ts_ms == 0 {
            return;
        }
        let ent_age = ts_ms.saturating_sub(self.ent_last_ts_ms);
        if ent_age > self.cfg.max_ent_bbo_age_ms || vol_1s < self.cfg.min_vol_1s_bps {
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
                ent_bbo_age_ms: ent_age,
                fair_at_trigger: fair_px,
                fair_at_hedge: None,
                edge_bps: long_edge,
                vol_1s_bps: vol_1s,
                stale_cleared_ms: None,
                hedge_settled: false,
                gross_bps: None,
                net_pnl_bps: None,
            });
        }

        // 做空狙击：Entropy 买一显著高于 Lighter 公允价
        let short_edge = ((self.ent_bid - fair_px) / fair_px) * 10_000.0;
        if short_edge >= self.cfg.min_edge_bps && ts_ms >= self.last_short_ts + self.cfg.cooldown_ms {
            self.last_short_ts = ts_ms;
            self.active_signals.push_back(SniperSignal {
                ts_ms,
                side: Side::Sell,
                ent_trigger_px: self.ent_bid,
                ent_bbo_age_ms: ent_age,
                fair_at_trigger: fair_px,
                fair_at_hedge: None,
                edge_bps: short_edge,
                vol_1s_bps: vol_1s,
                stale_cleared_ms: None,
                hedge_settled: false,
                gross_bps: None,
                net_pnl_bps: None,
            });
        }
    }
}

#[derive(Debug)]
enum RunnerEvent {
    LighterFair {
        ent_symbol: &'static str,
        ts_ms: u64,
        fair_px: f64,
    },
    LighterResync {
        ent_symbol: &'static str,
    },
    EntropyBbo {
        ent_symbol: &'static str,
        ts_ms: u64,
        bid: f64,
        ask: f64,
    },
    UnmatchedFrame {
        venue: &'static str,
    },
}

/// Lighter 本地增量订单簿（含 begin_nonce 连续性校验）
#[derive(Default)]
struct LighterOrderBook {
    bids: BTreeMap<u64, f64>,
    asks: BTreeMap<u64, f64>,
    nonce: Option<u64>,
    synced: bool,
}

impl LighterOrderBook {
    #[inline]
    fn to_key(px: f64) -> u64 {
        (px * 100_000_000.0).round() as u64
    }

    #[inline]
    fn from_key(k: u64) -> f64 {
        (k as f64) / 100_000_000.0
    }

    fn reset(&mut self) {
        self.bids.clear();
        self.asks.clear();
        self.nonce = None;
        self.synced = false;
    }

    fn apply_side(book_side: &mut BTreeMap<u64, f64>, levels: &[serde_json::Value]) {
        for lvl in levels {
            let px = parse_f64(lvl.get("price"))
                .or_else(|| parse_f64(lvl.get("px")))
                .or_else(|| lvl.get(0).and_then(|v| parse_f64(Some(v))));
            let sz = parse_f64(lvl.get("size"))
                .or_else(|| parse_f64(lvl.get("sz")))
                .or_else(|| parse_f64(lvl.get("remaining_base_amount")))
                .or_else(|| lvl.get(1).and_then(|v| parse_f64(Some(v))));

            if let (Some(p), Some(s)) = (px, sz) {
                if p > 0.0 {
                    let k = Self::to_key(p);
                    if s <= 1e-12 {
                        book_side.remove(&k);
                    } else {
                        book_side.insert(k, s);
                    }
                }
            }
        }
    }

    fn apply_snapshot(&mut self, ob: &serde_json::Value) {
        self.bids.clear();
        self.asks.clear();
        if let Some(bids) = ob.get("bids").and_then(|a| a.as_array()) {
            Self::apply_side(&mut self.bids, bids);
        }
        if let Some(asks) = ob.get("asks").and_then(|a| a.as_array()) {
            Self::apply_side(&mut self.asks, asks);
        }
        self.nonce = parse_u64(ob.get("nonce"));
        self.synced = true;
    }

    /// 返回 false 表示 begin_nonce 断序，调用方需立即退订重订
    fn apply_delta(&mut self, ob: &serde_json::Value) -> bool {
        if !self.synced {
            return true;
        }
        let begin_nonce = parse_u64(ob.get("begin_nonce"));
        if let (Some(expected), Some(actual)) = (self.nonce, begin_nonce) {
            if actual != expected {
                self.reset();
                return false;
            }
        }
        if let Some(bids) = ob.get("bids").and_then(|a| a.as_array()) {
            Self::apply_side(&mut self.bids, bids);
        }
        if let Some(asks) = ob.get("asks").and_then(|a| a.as_array()) {
            Self::apply_side(&mut self.asks, asks);
        }
        if let Some(n) = parse_u64(ob.get("nonce")) {
            self.nonce = Some(n);
        }
        true
    }

    fn mid_price(&self) -> Option<f64> {
        if !self.synced {
            return None;
        }
        let best_bid = self.bids.keys().next_back().map(|&k| Self::from_key(k))?;
        let best_ask = self.asks.keys().next().map(|&k| Self::from_key(k))?;
        if best_bid > 0.0 && best_ask > best_bid {
            Some(0.5 * (best_bid + best_ask))
        } else {
            None
        }
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| "info".into()),
        )
        .init();

    // 硬性红线：本二进制强制纯 Shadow Mode，绝不读取私钥或发实盘单
    let dry_run = env::var("DRY_RUN")
        .map(|v| v.to_lowercase() != "false")
        .unwrap_or(true);
    if !dry_run {
        warn!("shadow_runner 仅支持 Step 2 Shadow Mode，已强制忽略 DRY_RUN=false");
    }

    let cfg = SniperConfig {
        min_edge_bps: env_f64("MIN_EDGE_BPS", 5.5),
        min_vol_1s_bps: env_f64("MIN_VOL_1S_BPS", 4.0),
        cooldown_ms: env_u64("COOLDOWN_MS", 1_800),
        hedge_delay_ms: env_u64("HEDGE_DELAY_MS", 170),
        est_fee_slip_bps: env_f64("EST_FEE_SLIP_BPS", 4.5),
        max_ent_bbo_age_ms: env_u64("MAX_ENT_BBO_AGE_MS", 10_000),
    };
    let report_interval_secs = env_u64("REPORT_INTERVAL_SECS", 300);
    let log_path = env::var("SIGNAL_LOG_PATH")
        .unwrap_or_else(|_| "entropy_sniper_shadow.jsonl".to_string());

    info!(
        min_edge_bps = cfg.min_edge_bps,
        min_vol_1s_bps = cfg.min_vol_1s_bps,
        hedge_delay_ms = cfg.hedge_delay_ms,
        est_fee_slip_bps = cfg.est_fee_slip_bps,
        report_interval_secs,
        log_path = %log_path,
        "启动 Entropy 长驻 Shadow Runner (DRY_RUN=true, 零私钥零下单)"
    );

    let http = Client::builder()
        .tcp_nodelay(true)
        .timeout(Duration::from_secs(10))
        .build()?;

    let market_map = fetch_lighter_market_ids(&http).await?;
    if market_map.is_empty() {
        anyhow::bail!("未能从 Lighter /api/v1/orderBookDetails 解析到任何目标美股 market_id");
    }
    info!(?market_map, "Lighter 动态 market_id 解析成功");

    let (tx, mut rx) = mpsc::channel::<RunnerEvent>(8192);

    let tx_lt = tx.clone();
    let map_lt = market_map.clone();
    tokio::spawn(async move {
        run_lighter_ws(map_lt, tx_lt).await;
    });

    let tx_hl = tx.clone();
    tokio::spawn(async move {
        run_hyperliquid_ws(tx_hl).await;
    });

    let mut snipers: HashMap<&'static str, ShadowSniperState> = HashMap::new();
    let mut lt_updates: HashMap<&'static str, u64> = HashMap::new();
    let mut lt_resyncs: HashMap<&'static str, u64> = HashMap::new();
    let mut ent_updates: HashMap<&'static str, u64> = HashMap::new();
    let mut sig_counts: HashMap<&'static str, u64> = HashMap::new();
    let mut win_counts: HashMap<&'static str, u64> = HashMap::new();
    let mut gross_sum: HashMap<&'static str, f64> = HashMap::new();
    let mut net_sum: HashMap<&'static str, f64> = HashMap::new();
    let mut stale_ms_hist: HashMap<&'static str, Vec<u64>> = HashMap::new();
    let mut unmatched_lt: u64 = 0;
    let mut unmatched_hl: u64 = 0;

    for &(_, ent_sym) in &TARGET_PAIRS {
        snipers.insert(ent_sym, ShadowSniperState::new(cfg.clone()));
        lt_updates.insert(ent_sym, 0);
        lt_resyncs.insert(ent_sym, 0);
        ent_updates.insert(ent_sym, 0);
        sig_counts.insert(ent_sym, 0);
        win_counts.insert(ent_sym, 0);
        gross_sum.insert(ent_sym, 0.0);
        net_sum.insert(ent_sym, 0.0);
        stale_ms_hist.insert(ent_sym, Vec::new());
    }

    let mut log_file = OpenOptions::new()
        .create(true)
        .append(true)
        .open(&log_path)
        .with_context(|| format!("无法打开信号日志 {log_path}"))?;

    // 跳过 t=0 立即全 0 tick
    let report_dur = Duration::from_secs(report_interval_secs);
    let mut report_tick = tokio::time::interval_at(
        tokio::time::Instant::now() + report_dur,
        report_dur,
    );

    let shutdown = shutdown_signal();
    tokio::pin!(shutdown);

    loop {
        tokio::select! {
            _ = &mut shutdown => {
                let _ = log_file.flush();
                info!("收到退出信号，已刷新 JSONL 日志并安全退出 Entropy Shadow Runner");
                return Ok(());
            }
            Some(ev) = rx.recv() => {
                match ev {
                    RunnerEvent::LighterFair { ent_symbol, ts_ms, fair_px } => {
                        *lt_updates.entry(ent_symbol).or_insert(0) += 1;
                        if let Some(sniper) = snipers.get_mut(ent_symbol) {
                            sniper.on_lighter_fair(ts_ms, fair_px);
                            for sig in sniper.completed.drain(..) {
                                let gross = sig.gross_bps.unwrap_or(0.0);
                                let net = sig.net_pnl_bps.unwrap_or(0.0);
                                *sig_counts.entry(ent_symbol).or_insert(0) += 1;
                                *gross_sum.entry(ent_symbol).or_insert(0.0) += gross;
                                *net_sum.entry(ent_symbol).or_insert(0.0) += net;
                                if net > 0.0 {
                                    *win_counts.entry(ent_symbol).or_insert(0) += 1;
                                }
                                if let Some(ms) = sig.stale_cleared_ms {
                                    stale_ms_hist.entry(ent_symbol).or_default().push(ms);
                                }

                                info!(
                                    symbol = ent_symbol,
                                    side = sig.side.as_str(),
                                    edge_bps = format!("{:.2}", sig.edge_bps),
                                    vol_1s_bps = format!("{:.2}", sig.vol_1s_bps),
                                    stale_ms = ?sig.stale_cleared_ms,
                                    gross_bps = format!("{gross:+.2}"),
                                    net_pnl_bps = format!("{net:+.2}"),
                                    "捕获滞后报价狙击信号"
                                );

                                let rec = json!({
                                    "ts_ms": sig.ts_ms,
                                    "symbol": ent_symbol,
                                    "side": sig.side.as_str(),
                                    "ent_trigger_px": sig.ent_trigger_px,
                                    "ent_bbo_age_ms": sig.ent_bbo_age_ms,
                                    "fair_at_trigger": sig.fair_at_trigger,
                                    "fair_at_hedge": sig.fair_at_hedge,
                                    "edge_bps": sig.edge_bps,
                                    "vol_1s_bps": sig.vol_1s_bps,
                                    "stale_cleared_ms": sig.stale_cleared_ms,
                                    "gross_bps": gross,
                                    "net_pnl_bps": net,
                                });
                                let _ = writeln!(log_file, "{}", rec);
                                let _ = log_file.flush();
                            }
                        }
                    }
                    RunnerEvent::LighterResync { ent_symbol } => {
                        *lt_resyncs.entry(ent_symbol).or_insert(0) += 1;
                    }
                    RunnerEvent::EntropyBbo { ent_symbol, ts_ms, bid, ask } => {
                        *ent_updates.entry(ent_symbol).or_insert(0) += 1;
                        if let Some(sniper) = snipers.get_mut(ent_symbol) {
                            sniper.on_entropy_bbo(ts_ms, bid, ask);
                        }
                    }
                    RunnerEvent::UnmatchedFrame { venue } => {
                        if venue == "lighter" {
                            unmatched_lt += 1;
                        } else {
                            unmatched_hl += 1;
                        }
                    }
                }
            }
            _ = report_tick.tick() => {
                for &(_, ent_sym) in &TARGET_PAIRS {
                    let sigs = sig_counts[ent_sym];
                    let avg_gross = if sigs > 0 { gross_sum[ent_sym] / (sigs as f64) } else { 0.0 };
                    let avg_net = if sigs > 0 { net_sum[ent_sym] / (sigs as f64) } else { 0.0 };
                    let win_pct = if sigs > 0 { (win_counts[ent_sym] as f64 / sigs as f64) * 100.0 } else { 0.0 };
                    let (p50_stale, p95_stale) = format_quantiles(&stale_ms_hist[ent_sym]);
                    let active_cnt = snipers.get(ent_sym).map(|s| s.active_signals.len()).unwrap_or(0);

                    info!(
                        symbol = ent_sym,
                        signals = sigs,
                        active = active_cnt,
                        win_pct = format!("{win_pct:.1}"),
                        avg_gross_bps = format!("{avg_gross:+.2}"),
                        avg_net_bps = format!("{avg_net:+.2}"),
                        stale_p50 = %p50_stale,
                        stale_p95 = %p95_stale,
                        lt_updates = lt_updates[ent_sym],
                        lt_resyncs = lt_resyncs[ent_sym],
                        ent_updates = ent_updates[ent_sym],
                        unmatched_lt,
                        unmatched_hl,
                        "Entropy Shadow 定期统计"
                    );
                }
            }
        }
    }
}

async fn fetch_lighter_market_ids(http: &Client) -> Result<HashMap<u64, &'static str>> {
    let url = format!("{LIGHTER_REST_BASE}/api/v1/orderBookDetails");
    let resp = http
        .get(&url)
        .send()
        .await
        .context("请求 Lighter /api/v1/orderBookDetails 失败")?
        .error_for_status()?;
    let body: serde_json::Value = resp.json().await?;

    let details = body
        .get("order_book_details")
        .or_else(|| body.get("orderBookDetails"))
        .or_else(|| body.get("data"))
        .and_then(|v| v.as_array())
        .or_else(|| body.as_array())
        .context("orderBookDetails 响应缺少市场列表")?;

    let mut result = HashMap::new();
    for item in details {
        let status = item.get("status").and_then(|s| s.as_str());
        if let Some(st) = status {
            if !st.eq_ignore_ascii_case("active") {
                continue;
            }
        }
        let raw_sym = item
            .get("symbol")
            .and_then(|s| s.as_str())
            .unwrap_or("")
            .trim()
            .to_ascii_uppercase();
        let base_sym = raw_sym.split(['-', '/', '_']).next().unwrap_or(&raw_sym);

        if let Some(mid) = parse_u64(item.get("market_id").or_else(|| item.get("marketId"))) {
            for &(lt_sym, ent_sym) in &TARGET_PAIRS {
                if raw_sym == lt_sym || base_sym == lt_sym {
                    result.insert(mid, ent_sym);
                }
            }
        }
    }
    Ok(result)
}

async fn run_lighter_ws(
    market_map: HashMap<u64, &'static str>,
    tx: mpsc::Sender<RunnerEvent>,
) {
    loop {
        info!("连接 Lighter 生产 WS...");
        match connect_async(LIGHTER_WS_URL).await {
            Ok((mut ws, _)) => {
                info!(markets = market_map.len(), "Lighter WS 已连接，开始订阅订单簿");
                let mut books: HashMap<u64, LighterOrderBook> = HashMap::new();
                let mut first_logged: HashSet<u64> = HashSet::new();
                let mut raw_samples = 0usize;

                for &mid in market_map.keys() {
                    books.insert(mid, LighterOrderBook::default());
                    let sub = json!({
                        "type": "subscribe",
                        "channel": format!("order_book/{mid}")
                    });
                    if let Err(e) = ws.send(Message::Text(sub.to_string())).await {
                        warn!(market_id = mid, error = %e, "Lighter 订阅失败");
                    }
                }

                let mut ping_tick = tokio::time::interval(Duration::from_secs(45));
                ping_tick.tick().await;
                let mut watchdog = tokio::time::interval(Duration::from_secs(15));
                watchdog.tick().await;
                let mut last_rx = tokio::time::Instant::now();

                loop {
                    tokio::select! {
                        _ = watchdog.tick() => {
                            if last_rx.elapsed() > Duration::from_secs(35) {
                                warn!("Lighter WS 35s 无消息，主动重连");
                                break;
                            }
                        }
                        _ = ping_tick.tick() => {
                            if ws.send(Message::Text(r#"{"type":"ping"}"#.to_string())).await.is_err() {
                                break;
                            }
                        }
                        msg = ws.next() => {
                            match msg {
                                Some(Ok(Message::Text(txt))) => {
                                    last_rx = tokio::time::Instant::now();
                                    if raw_samples < 2 {
                                        let preview: String = txt.chars().take(240).collect();
                                        info!(idx = raw_samples, raw = %preview, "Lighter WS 原始帧样本");
                                        raw_samples += 1;
                                    }
                                    let Ok(v) = serde_json::from_str::<serde_json::Value>(&txt) else {
                                        continue;
                                    };
                                    let mtype = v.get("type").and_then(|s| s.as_str()).unwrap_or("");
                                    if mtype == "ping" {
                                        let _ = ws.send(Message::Text(r#"{"type":"pong"}"#.to_string())).await;
                                        continue;
                                    }
                                    if mtype == "pong" || mtype == "connected" {
                                        continue;
                                    }

                                    let channel = v.get("channel").and_then(|s| s.as_str()).unwrap_or("");
                                    let mid_opt = channel
                                        .strip_prefix("order_book:")
                                        .or_else(|| channel.strip_prefix("order_book/"))
                                        .and_then(|s| s.parse::<u64>().ok());

                                    let Some(mid) = mid_opt else {
                                        let _ = tx.try_send(RunnerEvent::UnmatchedFrame { venue: "lighter" });
                                        continue;
                                    };
                                    let (Some(&ent_sym), Some(book), Some(ob)) = (
                                        market_map.get(&mid),
                                        books.get_mut(&mid),
                                        v.get("order_book"),
                                    ) else {
                                        continue;
                                    };

                                    if mtype == "subscribed/order_book" {
                                        book.apply_snapshot(ob);
                                    } else if mtype == "update/order_book" {
                                        if !book.apply_delta(ob) {
                                            warn!(symbol = ent_sym, market_id = mid, "Lighter nonce 断序，立即退订重订");
                                            let _ = tx.try_send(RunnerEvent::LighterResync { ent_symbol: ent_sym });
                                            let unsub = json!({ "type": "unsubscribe", "channel": format!("order_book/{mid}") });
                                            let resub = json!({ "type": "subscribe", "channel": format!("order_book/{mid}") });
                                            let _ = ws.send(Message::Text(unsub.to_string())).await;
                                            let _ = ws.send(Message::Text(resub.to_string())).await;
                                            continue;
                                        }
                                    } else {
                                        continue;
                                    }

                                    if let Some(mid_px) = book.mid_price() {
                                        if first_logged.insert(mid) {
                                            info!(symbol = ent_sym, market_id = mid, mid_px, "Lighter 首帧公允中间价就绪");
                                        }
                                        let _ = tx.try_send(RunnerEvent::LighterFair {
                                            ent_symbol: ent_sym,
                                            ts_ms: now_ms(),
                                            fair_px: mid_px,
                                        });
                                    }
                                }
                                Some(Ok(Message::Ping(p))) => {
                                    last_rx = tokio::time::Instant::now();
                                    let _ = ws.send(Message::Pong(p)).await;
                                }
                                Some(Ok(Message::Pong(_))) => {
                                    last_rx = tokio::time::Instant::now();
                                }
                                Some(Ok(Message::Close(_))) | Some(Err(_)) | None => break,
                                _ => {}
                            }
                        }
                    }
                }
            }
            Err(e) => warn!(error = %e, "Lighter WS 连接失败，2 秒后重连"),
        }
        tokio::time::sleep(Duration::from_secs(2)).await;
    }
}

async fn run_hyperliquid_ws(tx: mpsc::Sender<RunnerEvent>) {
    loop {
        info!("连接 Hyperliquid HIP-3 WS...");
        match connect_async(HYPERLIQUID_WS_URL).await {
            Ok((mut ws, _)) => {
                info!("Hyperliquid WS 已连接，订阅 io:* l2Book");
                let mut first_logged: HashSet<&'static str> = HashSet::new();
                let mut raw_samples = 0usize;

                for &(_, ent_sym) in &TARGET_PAIRS {
                    let sub = json!({
                        "method": "subscribe",
                        "subscription": {
                            "type": "l2Book",
                            "coin": ent_sym
                        }
                    });
                    if let Err(e) = ws.send(Message::Text(sub.to_string())).await {
                        warn!(symbol = ent_sym, error = %e, "Hyperliquid 订阅发送失败");
                    }
                }

                let mut ping_tick = tokio::time::interval(Duration::from_secs(25));
                ping_tick.tick().await;
                let mut watchdog = tokio::time::interval(Duration::from_secs(15));
                watchdog.tick().await;
                let mut last_rx = tokio::time::Instant::now();

                loop {
                    tokio::select! {
                        _ = watchdog.tick() => {
                            if last_rx.elapsed() > Duration::from_secs(40) {
                                warn!("Hyperliquid WS 40s 无消息，主动重连");
                                break;
                            }
                        }
                        _ = ping_tick.tick() => {
                            if ws.send(Message::Text(r#"{"method":"ping"}"#.to_string())).await.is_err() {
                                break;
                            }
                        }
                        msg = ws.next() => {
                            match msg {
                                Some(Ok(Message::Text(txt))) => {
                                    last_rx = tokio::time::Instant::now();
                                    if raw_samples < 2 {
                                        let preview: String = txt.chars().take(240).collect();
                                        info!(idx = raw_samples, raw = %preview, "Hyperliquid WS 原始帧样本");
                                        raw_samples += 1;
                                    }
                                    let Ok(v) = serde_json::from_str::<serde_json::Value>(&txt) else {
                                        continue;
                                    };
                                    let ch = v.get("channel").and_then(|c| c.as_str()).unwrap_or("");
                                    if ch == "pong" {
                                        continue;
                                    }
                                    if ch == "subscriptionResponse" {
                                        info!(sub = %v.get("data").unwrap_or(&serde_json::Value::Null), "Hyperliquid 订阅确认");
                                        continue;
                                    }
                                    if ch == "error" {
                                        warn!(err = %v, "Hyperliquid 返回错误帧");
                                        continue;
                                    }
                                    if ch != "l2Book" {
                                        let _ = tx.try_send(RunnerEvent::UnmatchedFrame { venue: "hyperliquid" });
                                        continue;
                                    }

                                    let coin = v.pointer("/data/coin").and_then(|c| c.as_str()).unwrap_or("");
                                    if let Some(&(_, ent_sym)) = TARGET_PAIRS.iter().find(|&&(_, e)| e == coin) {
                                        let bid = parse_f64(v.pointer("/data/levels/0/0/px"));
                                        let ask = parse_f64(v.pointer("/data/levels/1/0/px"));
                                        if let (Some(b), Some(a)) = (bid, ask) {
                                            if b > 0.0 && a > b {
                                                if first_logged.insert(ent_sym) {
                                                    let spread_bps = ((a - b) / (0.5 * (a + b))) * 10_000.0;
                                                    info!(
                                                        symbol = ent_sym,
                                                        bid = b,
                                                        ask = a,
                                                        spread_bps = format!("{spread_bps:.1}"),
                                                        "Entropy HIP-3 首帧盘口就绪"
                                                    );
                                                }
                                                let _ = tx.try_send(RunnerEvent::EntropyBbo {
                                                    ent_symbol: ent_sym,
                                                    ts_ms: now_ms(),
                                                    bid: b,
                                                    ask: a,
                                                });
                                            }
                                        }
                                    }
                                }
                                Some(Ok(Message::Ping(p))) => {
                                    last_rx = tokio::time::Instant::now();
                                    let _ = ws.send(Message::Pong(p)).await;
                                }
                                Some(Ok(Message::Pong(_))) => {
                                    last_rx = tokio::time::Instant::now();
                                }
                                Some(Ok(Message::Close(_))) | Some(Err(_)) | None => break,
                                _ => {}
                            }
                        }
                    }
                }
            }
            Err(e) => warn!(error = %e, "Hyperliquid WS 连接失败，2 秒后重连"),
        }
        tokio::time::sleep(Duration::from_secs(2)).await;
    }
}

async fn shutdown_signal() {
    let ctrl_c = async {
        let _ = signal::ctrl_c().await;
    };
    #[cfg(unix)]
    let terminate = async {
        if let Ok(mut sig) = signal::unix::signal(signal::unix::SignalKind::terminate()) {
            sig.recv().await;
        }
    };
    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();

    tokio::select! {
        _ = ctrl_c => {}
        _ = terminate => {}
    }
}

fn format_quantiles(vals: &[u64]) -> (String, String) {
    if vals.is_empty() {
        return ("N/A".to_string(), "N/A".to_string());
    }
    let mut s = vals.to_vec();
    s.sort_unstable();
    let n = s.len();
    let p50 = s[n / 2];
    let p95 = s[((n - 1) as f64 * 0.95).round() as usize];
    (format!("{p50}ms"), format!("{p95}ms"))
}

fn env_f64(key: &str, default: f64) -> f64 {
    env::var(key)
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(default)
}

fn env_u64(key: &str, default: u64) -> u64 {
    env::var(key)
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(default)
}

fn parse_f64(v: Option<&serde_json::Value>) -> Option<f64> {
    let val = v?;
    val.as_f64()
        .or_else(|| val.as_str().and_then(|s| s.parse::<f64>().ok()))
}

fn parse_u64(v: Option<&serde_json::Value>) -> Option<u64> {
    let val = v?;
    val.as_u64()
        .or_else(|| val.as_str().and_then(|s| s.parse::<u64>().ok()))
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}
