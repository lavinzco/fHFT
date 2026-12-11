// arcus-rwa-mm/src/marketdata/bulk_ws.rs
#![allow(dead_code)]

use crate::marketdata::{now_ms, MarketWake};
use crate::strategy::quote_engine::BulkSignal;
use futures_util::{SinkExt, StreamExt};
use rust_decimal::Decimal;
use serde_json::{json, Value};
use std::collections::{BTreeMap, HashMap, VecDeque};
use std::str::FromStr;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{broadcast, RwLock};
use tokio::time::sleep;
use tokio_tungstenite::connect_async;
use tokio_tungstenite::tungstenite::Message;
use tracing::{debug, info, warn};

pub const BULK_MAINNET_WS_URL: &str = "wss://mainnet-ws1.bulk.trade";

const MID_HISTORY_MAX_AGE_MS: u64 = 2_000;
const RET_WINDOW_MS: u64 = 150;
const RET_MIN_WARMUP_MS: u64 = 50;
const RET_MAX_LOOKBACK_MS: u64 = 1_000;

/// 单个 BULK 标的的本地自愈订单簿（核心防幽灵单状态机）
#[derive(Debug, Default, Clone)]
pub struct BulkLocalBook {
    pub bids: BTreeMap<Decimal, Decimal>,
    pub asks: BTreeMap<Decimal, Decimal>,
    pub last_ex_ns: u64,
    pub last_recv_ms: u64,
    pub has_delta_since_snap: bool,
    pub initialized: bool,
    mid_history: VecDeque<(u64, Decimal)>,
}

impl BulkLocalBook {
    pub fn reset(&mut self) {
        self.bids.clear();
        self.asks.clear();
        self.last_ex_ns = 0;
        self.last_recv_ms = 0;
        self.has_delta_since_snap = false;
        self.initialized = false;
        self.mid_history.clear();
    }

    /// 严格落实 BULK 自愈规则：
    /// 5 Hz l2Snapshot 会复用最后变更纳秒时间戳（snap_ex == last_delta_ex）。
    /// 绝不可写 `if snap_ex <= last_ex { skip }`；
    /// 只要期间收到过任意 l2Delta 且 snap_ex >= last_ex，必须全量覆盖本地簿自愈。
    pub fn apply_snapshot(
        &mut self,
        snap_ex_ns: u64,
        bids: &[(Decimal, Decimal)],
        asks: &[(Decimal, Decimal)],
        recv_ms: u64,
    ) -> bool {
        let should_apply = !self.initialized
            || snap_ex_ns > self.last_ex_ns
            || (self.has_delta_since_snap && snap_ex_ns >= self.last_ex_ns);

        if !should_apply {
            return false;
        }

        self.bids.clear();
        self.asks.clear();
        for &(px, sz) in bids {
            if px > Decimal::ZERO && sz > Decimal::ZERO {
                self.bids.insert(px, sz);
            }
        }
        for &(px, sz) in asks {
            if px > Decimal::ZERO && sz > Decimal::ZERO {
                self.asks.insert(px, sz);
            }
        }

        self.last_ex_ns = snap_ex_ns;
        self.last_recv_ms = recv_ms;
        self.has_delta_since_snap = false;
        self.initialized = true;
        self.record_mid(recv_ms);
        true
    }

    /// 增量更新：必须已收到首帧快照且 delta_ex_ns >= last_ex_ns
    pub fn apply_delta(
        &mut self,
        delta_ex_ns: u64,
        bid_deltas: &[(Decimal, Decimal)],
        ask_deltas: &[(Decimal, Decimal)],
        recv_ms: u64,
    ) -> bool {
        if !self.initialized || delta_ex_ns < self.last_ex_ns {
            return false;
        }

        for &(px, sz) in bid_deltas {
            if px <= Decimal::ZERO {
                continue;
            }
            if sz <= Decimal::ZERO {
                self.bids.remove(&px);
            } else {
                self.bids.insert(px, sz);
            }
        }
        for &(px, sz) in ask_deltas {
            if px <= Decimal::ZERO {
                continue;
            }
            if sz <= Decimal::ZERO {
                self.asks.remove(&px);
            } else {
                self.asks.insert(px, sz);
            }
        }

        self.last_ex_ns = delta_ex_ns;
        self.last_recv_ms = recv_ms;
        self.has_delta_since_snap = true;
        self.record_mid(recv_ms);
        true
    }

    pub fn best_bid(&self) -> Option<(Decimal, Decimal)> {
        self.bids.iter().next_back().map(|(&p, &s)| (p, s))
    }

    pub fn best_ask(&self) -> Option<(Decimal, Decimal)> {
        self.asks.iter().next().map(|(&p, &s)| (p, s))
    }

    fn record_mid(&mut self, recv_ms: u64) {
        if let (Some((bid, _)), Some((ask, _))) = (self.best_bid(), self.best_ask()) {
            if bid > Decimal::ZERO && ask > bid {
                let mid = (bid + ask) / Decimal::from(2);
                self.mid_history.push_back((recv_ms, mid));
                let cutoff = recv_ms.saturating_sub(MID_HISTORY_MAX_AGE_MS);
                while let Some(&(ts, _)) = self.mid_history.front() {
                    if ts < cutoff {
                        self.mid_history.pop_front();
                    } else {
                        break;
                    }
                }
            }
        }
    }

    /// 计算最近 150ms 收益率（bps），启动预热不足 50ms 或窗口断层返回 0
    pub fn ret_150ms_bps(&self, now_ms: u64, current_mid: Decimal) -> Decimal {
        if current_mid <= Decimal::ZERO || self.mid_history.len() < 2 {
            return Decimal::ZERO;
        }
        let target_ts = now_ms.saturating_sub(RET_WINDOW_MS);
        let earliest_valid_ts = now_ms.saturating_sub(RET_MAX_LOOKBACK_MS);

        // 优先取时间戳 <= now - 150ms 的最新一条样本
        let mut ref_sample: Option<(u64, Decimal)> = None;
        for &(ts, mid) in self.mid_history.iter().rev() {
            if ts <= target_ts {
                if ts >= earliest_valid_ts {
                    ref_sample = Some((ts, mid));
                }
                break;
            }
        }

        // 若刚刚启动（总历史在 50..150ms 之间），平滑回退到最早样本
        if ref_sample.is_none() {
            if let Some(&(oldest_ts, oldest_mid)) = self.mid_history.front() {
                let span = now_ms.saturating_sub(oldest_ts);
                if (RET_MIN_WARMUP_MS..=RET_MAX_LOOKBACK_MS).contains(&span) {
                    ref_sample = Some((oldest_ts, oldest_mid));
                }
            }
        }

        let Some((_, ref_mid)) = ref_sample else {
            return Decimal::ZERO;
        };
        if ref_mid <= Decimal::ZERO {
            return Decimal::ZERO;
        }
        ((current_mid - ref_mid) / ref_mid) * Decimal::from(10_000)
    }

    /// 输出供 quote_engine 消费的 BulkSignal（未过过滤器，由 quote_engine 统一过滤）
    pub fn to_signal(&self, now_ms: u64) -> Option<BulkSignal> {
        if !self.initialized {
            return None;
        }
        let (bid, _) = self.best_bid()?;
        let (ask, _) = self.best_ask()?;
        if bid <= Decimal::ZERO || ask <= bid {
            return None;
        }
        let mid = (bid + ask) / Decimal::from(2);
        let spread_bps = ((ask - bid) / mid) * Decimal::from(10_000);
        let ret_150ms_bps = self.ret_150ms_bps(now_ms, mid);
        let age_ms = now_ms.saturating_sub(self.last_recv_ms);

        Some(BulkSignal {
            mid,
            spread_bps,
            ret_150ms_bps,
            age_ms,
        })
    }
}

/// 线程安全的多标的 BULK 本地簿存储
#[derive(Debug, Default)]
pub struct BulkMarketStore {
    books: RwLock<HashMap<String, BulkLocalBook>>,
}

impl BulkMarketStore {
    pub fn new(symbols: &[String]) -> Arc<Self> {
        let mut map = HashMap::new();
        for s in symbols {
            map.insert(s.clone(), BulkLocalBook::default());
        }
        Arc::new(Self {
            books: RwLock::new(map),
        })
    }

    pub async fn reset_all(&self) {
        let mut guard = self.books.write().await;
        for book in guard.values_mut() {
            book.reset();
        }
    }

    pub async fn get_signal(&self, symbol: &str, now_ms: u64) -> Option<BulkSignal> {
        let guard = self.books.read().await;
        guard.get(symbol).and_then(|b| b.to_signal(now_ms))
    }

    pub async fn apply_parsed_frame(&self, frame: ParsedBulkFrame, recv_ms: u64) -> Option<String> {
        let mut guard = self.books.write().await;
        let book = guard.entry(frame.symbol.clone()).or_default();
        let updated = match frame.kind {
            BulkFrameKind::Snapshot => {
                book.apply_snapshot(frame.ex_ts_ns, &frame.bids, &frame.asks, recv_ms)
            }
            BulkFrameKind::Delta => {
                book.apply_delta(frame.ex_ts_ns, &frame.bids, &frame.asks, recv_ms)
            }
        };
        if updated {
            Some(frame.symbol)
        } else {
            None
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BulkFrameKind {
    Snapshot,
    Delta,
}

#[derive(Debug, Clone)]
pub struct ParsedBulkFrame {
    pub kind: BulkFrameKind,
    pub symbol: String,
    pub ex_ts_ns: u64,
    pub bids: Vec<(Decimal, Decimal)>,
    pub asks: Vec<(Decimal, Decimal)>,
}

fn value_to_decimal(v: &Value) -> Option<Decimal> {
    match v {
        Value::String(s) => Decimal::from_str(s.trim()).ok(),
        Value::Number(n) => Decimal::from_str(&n.to_string()).ok(),
        _ => None,
    }
}

fn normalize_ts_ns(raw: u64) -> u64 {
    if raw >= 1_000_000_000_000_000_000 {
        raw // 19 位纳秒
    } else if raw >= 1_000_000_000_000_000 {
        raw.saturating_mul(1_000) // 16 位微秒
    } else if raw >= 1_000_000_000_000 {
        raw.saturating_mul(1_000_000) // 13 位毫秒
    } else {
        raw.saturating_mul(1_000_000_000) // 10 位秒
    }
}

fn parse_side_levels(arr: &Value) -> Vec<(Decimal, Decimal)> {
    let Some(items) = arr.as_array() else {
        return Vec::new();
    };
    let mut out = Vec::with_capacity(items.len());
    for item in items {
        if let Some(pair) = item.as_array() {
            if pair.len() >= 2 {
                if let (Some(px), Some(sz)) = (value_to_decimal(&pair[0]), value_to_decimal(&pair[1]))
                {
                    out.push((px, sz));
                }
            }
        } else if let Some(obj) = item.as_object() {
            let px = obj
                .get("px")
                .or_else(|| obj.get("price"))
                .and_then(value_to_decimal);
            let sz = obj
                .get("sz")
                .or_else(|| obj.get("size"))
                .or_else(|| obj.get("qty"))
                .and_then(value_to_decimal);
            if let (Some(px), Some(sz)) = (px, sz) {
                out.push((px, sz));
            }
        }
    }
    out
}

/// 兼容解析 BULK l2Snapshot / l2Delta JSON 帧（支持 topic 前缀、type 字段与 levels=[bids, asks]）
pub fn parse_bulk_frame(v: &Value) -> Option<ParsedBulkFrame> {
    let msg_type = v
        .get("type")
        .or_else(|| v.get("channel"))
        .and_then(Value::as_str);
    let topic = v.get("topic").and_then(Value::as_str);

    let kind = match (msg_type, topic) {
        (Some("l2Snapshot"), _) => BulkFrameKind::Snapshot,
        (Some("l2Delta"), _) => BulkFrameKind::Delta,
        (_, Some(t)) if t.starts_with("l2Snapshot.") => BulkFrameKind::Snapshot,
        (_, Some(t)) if t.starts_with("l2Delta.") => BulkFrameKind::Delta,
        _ => return None,
    };

    let data = v.get("data").unwrap_or(v);
    let symbol = data
        .get("symbol")
        .or_else(|| v.get("symbol"))
        .and_then(Value::as_str)
        .map(str::to_owned)
        .or_else(|| {
            topic
                .and_then(|t| t.split_once('.'))
                .map(|(_, sym)| sym.to_owned())
        })?;

    let raw_ts = data
        .get("timestamp")
        .or_else(|| data.get("ts"))
        .or_else(|| data.get("time"))
        .or_else(|| v.get("timestamp"))
        .and_then(Value::as_u64)
        .unwrap_or(0);
    let ex_ts_ns = if raw_ts > 0 { normalize_ts_ns(raw_ts) } else { 0 };

    let (bids, asks) = if let Some(levels) = data.get("levels").and_then(Value::as_array) {
        let b = levels.first().map(parse_side_levels).unwrap_or_default();
        let a = levels.get(1).map(parse_side_levels).unwrap_or_default();
        (b, a)
    } else {
        let b = data
            .get("bids")
            .or_else(|| data.get("b"))
            .map(parse_side_levels)
            .unwrap_or_default();
        let a = data
            .get("asks")
            .or_else(|| data.get("a"))
            .map(parse_side_levels)
            .unwrap_or_default();
        (b, a)
    };

    Some(ParsedBulkFrame {
        kind,
        symbol,
        ex_ts_ns,
        bids,
        asks,
    })
}

/// 生成 BULK 订阅帧（可对照东京同机 bulk-us500-mm 确认 subscription vs topic 格式）
fn build_bulk_subscribe_frames(symbols: &[String]) -> Vec<String> {
    let mut subs = Vec::with_capacity(symbols.len() * 2);
    for sym in symbols {
        subs.push(json!({"type": "l2Snapshot", "symbol": sym}));
        subs.push(json!({"type": "l2Delta", "symbol": sym}));
    }
    vec![json!({
        "method": "subscribe",
        "subscription": subs
    })
    .to_string()]
}

/// 启动自动重连的 BULK 快信号后台任务
pub fn spawn_bulk_ws_task(
    ws_url: String,
    symbols: Vec<String>,
    store: Arc<BulkMarketStore>,
    wake_tx: broadcast::Sender<MarketWake>,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let mut backoff_ms: u64 = 500;
        loop {
            info!(url = %ws_url, symbols = ?symbols, "connecting BULK WS");
            match connect_async(&ws_url).await {
                Ok((mut ws, _)) => {
                    backoff_ms = 500;
                    store.reset_all().await;

                    let mut sub_ok = true;
                    for frame in build_bulk_subscribe_frames(&symbols) {
                        if let Err(e) = ws.send(Message::Text(frame)).await {
                            warn!(err = %e, "BULK WS subscribe send failed");
                            sub_ok = false;
                            break;
                        }
                    }
                    if !sub_ok {
                        sleep(Duration::from_millis(backoff_ms)).await;
                        continue;
                    }
                    info!(symbols = ?symbols, "BULK WS subscribed");

                    let mut ping_interval = tokio::time::interval(Duration::from_secs(15));
                    ping_interval.tick().await;

                    loop {
                        tokio::select! {
                            _ = ping_interval.tick() => {
                                if let Err(e) = ws.send(Message::Ping(Vec::new())).await {
                                    warn!(err = %e, "BULK WS ping failed");
                                    break;
                                }
                            }
                            msg = ws.next() => {
                                match msg {
                                    Some(Ok(Message::Text(txt))) => {
                                        let recv_ms = now_ms();
                                        match serde_json::from_str::<Value>(&txt) {
                                            Ok(val) => {
                                                if let Some(frame) = parse_bulk_frame(&val) {
                                                    if let Some(sym) = store.apply_parsed_frame(frame, recv_ms).await {
                                                        let _ = wake_tx.send(MarketWake::BulkTick { symbol: sym });
                                                    }
                                                } else if val.get("error").is_some()
                                                    || val.get("type").and_then(Value::as_str) == Some("error")
                                                {
                                                    warn!(raw = %val, "BULK WS returned error frame");
                                                } else {
                                                    debug!(raw = %val, "BULK WS non-book frame");
                                                }
                                            }
                                            Err(e) => warn!(err = %e, "BULK WS invalid JSON"),
                                        }
                                    }
                                    Some(Ok(Message::Ping(p))) => {
                                        let _ = ws.send(Message::Pong(p)).await;
                                    }
                                    Some(Ok(Message::Close(c))) => {
                                        warn!(close = ?c, "BULK WS closed by peer");
                                        break;
                                    }
                                    Some(Err(e)) => {
                                        warn!(err = %e, "BULK WS read error");
                                        break;
                                    }
                                    None => {
                                        warn!("BULK WS stream ended");
                                        break;
                                    }
                                    _ => {}
                                }
                            }
                        }
                    }
                    // 断线立即重置，确保策略不会消费断流前的陈旧 BULK 盘口
                    store.reset_all().await;
                }
                Err(e) => {
                    warn!(err = %e, backoff_ms, "BULK WS connect failed");
                }
            }
            sleep(Duration::from_millis(backoff_ms)).await;
            backoff_ms = (backoff_ms * 2).min(10_000);
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn dec(s: &str) -> Decimal {
        Decimal::from_str(s).unwrap()
    }

    #[test]
    fn bulk_snapshot_self_heals_ghost_level_when_ts_equals_last_delta() {
        let mut book = BulkLocalBook::default();
        let t1 = 1_796_440_000_000_000_000u64;
        let t2 = t1 + 10_000_000;

        // 1. 初始快照
        assert!(book.apply_snapshot(
            t1,
            &[(dec("43.80"), dec("10"))],
            &[(dec("43.82"), dec("10"))],
            1_000,
        ));
        assert!(!book.has_delta_since_snap);

        // 2. 收到一条 delta，引入一档随后被撤但漏删的幽灵买档 43.81
        assert!(book.apply_delta(t2, &[(dec("43.81"), dec("5"))], &[], 1_050));
        assert!(book.has_delta_since_snap);
        assert_eq!(book.best_bid(), Some((dec("43.81"), dec("5"))));

        // 3. 5 Hz 快照到达，复用同一纳秒时间戳 t2（snap_ex == last_delta_ex），真实簿已无 43.81
        // 必须全量覆盖自愈，不可跳过！
        assert!(book.apply_snapshot(
            t2,
            &[(dec("43.80"), dec("10"))],
            &[(dec("43.82"), dec("10"))],
            1_200,
        ));
        assert!(!book.has_delta_since_snap);
        assert_eq!(book.best_bid(), Some((dec("43.80"), dec("10"))));

        // 4. 紧接着又来一条相同时间戳 t2 的重复快照（期间无新 delta），应跳过
        assert!(!book.apply_snapshot(
            t2,
            &[(dec("43.79"), dec("1"))],
            &[(dec("43.82"), dec("10"))],
            1_400,
        ));
        assert_eq!(book.best_bid(), Some((dec("43.80"), dec("10"))));
    }

    #[test]
    fn bulk_rejects_stale_delta_and_computes_150ms_return() {
        let mut book = BulkLocalBook::default();
        let t1 = 1_796_440_000_000_000_000u64;

        // 未初始化前拒绝 delta
        assert!(!book.apply_delta(t1, &[(dec("100.00"), dec("1"))], &[], 1_000));

        // t=1000ms: mid = 100.00
        assert!(book.apply_snapshot(
            t1,
            &[(dec("99.99"), dec("10"))],
            &[(dec("100.01"), dec("10"))],
            1_000,
        ));
        // 过期时间戳 delta 被拒绝
        assert!(!book.apply_delta(t1 - 1, &[(dec("99.98"), dec("1"))], &[], 1_050));

        // t=1160ms: mid 跳至 100.02 (+2.0 bps)
        assert!(book.apply_delta(
            t1 + 160_000_000,
            &[(dec("99.99"), dec("0")), (dec("100.01"), dec("10"))],
            &[(dec("100.01"), dec("0")), (dec("100.03"), dec("10"))],
            1_160,
        ));

        let sig = book.to_signal(1_170).unwrap();
        assert_eq!(sig.mid, dec("100.02"));
        assert_eq!(sig.age_ms, 10);
        assert_eq!(sig.ret_150ms_bps.round_dp(2), dec("2.00"));
    }

    #[test]
    fn parses_bulk_levels_array_and_object_formats() {
        let snap = json!({
            "type": "l2Snapshot",
            "data": {
                "symbol": "CRCL-USD",
                "timestamp": 1796440000000000000u64,
                "levels": [
                    [["43.80", "12.5"]],
                    [["43.81", "8.0"]]
                ]
            }
        });
        let parsed = parse_bulk_frame(&snap).unwrap();
        assert_eq!(parsed.kind, BulkFrameKind::Snapshot);
        assert_eq!(parsed.symbol, "CRCL-USD");
        assert_eq!(parsed.bids, vec![(dec("43.80"), dec("12.5"))]);
        assert_eq!(parsed.asks, vec![(dec("43.81"), dec("8.0"))]);

        let delta = json!({
            "topic": "l2Delta.MSTR-USD",
            "data": {
                "timestamp": 1796440000050000000u64,
                "levels": [
                    [{"px": 60.01, "sz": 0}],
                    []
                ]
            }
        });
        let parsed2 = parse_bulk_frame(&delta).unwrap();
        assert_eq!(parsed2.kind, BulkFrameKind::Delta);
        assert_eq!(parsed2.symbol, "MSTR-USD");
        assert_eq!(parsed2.bids, vec![(dec("60.01"), dec("0"))]);
        assert!(parsed2.asks.is_empty());
    }
}
