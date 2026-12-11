// arcus-rwa-mm/src/marketdata/lighter_ws.rs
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

pub const LIGHTER_MAINNET_REST_DETAILS_URL: &str =
    "https://mainnet.zklighter.elliot.ai/api/v1/orderBookDetails";
pub const LIGHTER_MAINNET_WS_URL: &str = "wss://mainnet.zklighter.elliot.ai/stream";

const MID_HISTORY_MAX_AGE_MS: u64 = 2_000;
const RET_WINDOW_MS: u64 = 150;
const RET_MIN_WARMUP_MS: u64 = 50;
const RET_MAX_LOOKBACK_MS: u64 = 1_000;

/// 单个 Lighter 标的的本地自愈订单簿（带 begin_nonce 连续性校验与 150ms 收益率滑窗）
#[derive(Debug, Default, Clone)]
pub struct LighterLocalBook {
    pub bids: BTreeMap<Decimal, Decimal>,
    pub asks: BTreeMap<Decimal, Decimal>,
    pub last_nonce: Option<i64>,
    pub last_recv_ms: u64,
    pub initialized: bool,
    mid_history: VecDeque<(u64, Decimal)>,
}

impl LighterLocalBook {
    pub fn reset(&mut self) {
        self.bids.clear();
        self.asks.clear();
        self.last_nonce = None;
        self.last_recv_ms = 0;
        self.initialized = false;
        self.mid_history.clear();
    }

    pub fn apply_snapshot(&mut self, ob: &Value, recv_ms: u64) -> bool {
        self.bids.clear();
        self.asks.clear();
        Self::apply_side(&mut self.bids, ob.get("bids"), true);
        Self::apply_side(&mut self.asks, ob.get("asks"), true);
        self.last_nonce = parse_i64(ob.get("nonce"));
        self.last_recv_ms = recv_ms;
        self.initialized = self.last_nonce.is_some();
        if self.initialized {
            self.record_mid(recv_ms);
        }
        self.initialized
    }

    /// 增量更新：校验 begin_nonce == last_nonce；断层时清空并返回 false 触发重订快照
    pub fn apply_delta(&mut self, ob: &Value, recv_ms: u64) -> bool {
        if !self.initialized {
            return false;
        }
        let begin_nonce = parse_i64(ob.get("begin_nonce"));
        let next_nonce = parse_i64(ob.get("nonce"));
        let (Some(prev), Some(begin), Some(next)) = (self.last_nonce, begin_nonce, next_nonce)
        else {
            self.reset();
            return false;
        };
        if begin != prev || next < begin {
            self.reset();
            return false;
        }

        Self::apply_side(&mut self.bids, ob.get("bids"), false);
        Self::apply_side(&mut self.asks, ob.get("asks"), false);
        self.last_nonce = Some(next);
        self.last_recv_ms = recv_ms;
        self.record_mid(recv_ms);
        true
    }

    fn apply_side(side: &mut BTreeMap<Decimal, Decimal>, levels: Option<&Value>, is_snapshot: bool) {
        let Some(arr) = levels.and_then(Value::as_array) else {
            return;
        };
        for lvl in arr {
            let (Some(px), Some(sz)) = (parse_dec(lvl.get("price")), parse_dec(lvl.get("size")))
            else {
                continue;
            };
            if px <= Decimal::ZERO {
                continue;
            }
            if sz <= Decimal::ZERO {
                if !is_snapshot {
                    side.remove(&px);
                }
            } else {
                side.insert(px, sz);
            }
        }
    }

    pub fn best_bid(&self) -> Option<(Decimal, Decimal)> {
        self.bids.iter().next_back().map(|(&p, &s)| (p, s))
    }

    pub fn best_ask(&self) -> Option<(Decimal, Decimal)> {
        self.asks.iter().next().map(|(&p, &s)| (p, s))
    }

    fn record_mid(&mut self, recv_ms: u64) {
        if let (Some((bb, _)), Some((ba, _))) = (self.best_bid(), self.best_ask()) {
            if bb > Decimal::ZERO && ba > bb {
                let mid = (bb + ba) / Decimal::from(2);
                self.mid_history.push_back((recv_ms, mid));
                while let Some(&(t, _)) = self.mid_history.front() {
                    if recv_ms.saturating_sub(t) > MID_HISTORY_MAX_AGE_MS {
                        self.mid_history.pop_front();
                    } else {
                        break;
                    }
                }
            }
        }
    }

    /// 计算与 BulkSignal 同构的 150ms 快锚信号（供 quote_engine 做 BULK || Lighter OR 撤单）
    pub fn to_signal(&self, now_ms: u64) -> Option<BulkSignal> {
        if !self.initialized || self.last_recv_ms == 0 {
            return None;
        }
        let (bb, _) = self.best_bid()?;
        let (ba, _) = self.best_ask()?;
        if bb <= Decimal::ZERO || ba <= bb {
            return None;
        }
        let mid = (bb + ba) / Decimal::from(2);
        let spread_bps = ((ba - bb) / mid) * Decimal::from(10_000);
        let age_ms = now_ms.saturating_sub(self.last_recv_ms);

        let target_ts = self.last_recv_ms.saturating_sub(RET_WINDOW_MS);
        let mut ref_mid: Option<Decimal> = None;
        for &(t, m) in self.mid_history.iter().rev() {
            let dt = self.last_recv_ms.saturating_sub(t);
            if dt > RET_MAX_LOOKBACK_MS {
                break;
            }
            if t <= target_ts {
                ref_mid = Some(m);
                break;
            }
            if dt >= RET_MIN_WARMUP_MS {
                ref_mid = Some(m);
            }
        }
        let ret_150ms_bps = match ref_mid {
            Some(m0) if m0 > Decimal::ZERO => ((mid - m0) / m0) * Decimal::from(10_000),
            _ => Decimal::ZERO,
        };

        Some(BulkSignal {
            mid,
            spread_bps,
            ret_150ms_bps,
            age_ms,
        })
    }
}

/// 并发安全的 Lighter 多标的快锚存储
#[derive(Debug, Default)]
pub struct LighterMarketStore {
    books: RwLock<HashMap<String, LighterLocalBook>>,
}

impl LighterMarketStore {
    pub fn new(symbols: &[String]) -> Arc<Self> {
        let mut map = HashMap::new();
        for s in symbols {
            map.insert(s.clone(), LighterLocalBook::default());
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
        guard.get(symbol)?.to_signal(now_ms)
    }

    /// 处理单条 Lighter WS 文本消息；返回 (Option<MarketWake>, need_resubscribe_market_id)
    pub async fn apply_ws_message(
        &self,
        val: &Value,
        id_to_symbol: &HashMap<u64, String>,
        recv_ms: u64,
    ) -> (Option<MarketWake>, Option<u64>) {
        let msg_type = val.get("type").and_then(Value::as_str).unwrap_or("");
        let channel = val.get("channel").and_then(Value::as_str).unwrap_or("");
        let Some(market_id) = parse_order_book_channel_id(channel) else {
            return (None, None);
        };
        let Some(symbol) = id_to_symbol.get(&market_id) else {
            return (None, None);
        };
        let Some(ob) = val.get("order_book") else {
            return (None, None);
        };

        let mut guard = self.books.write().await;
        let book = guard.entry(symbol.clone()).or_default();

        if msg_type.starts_with("subscribed") {
            if book.apply_snapshot(ob, recv_ms) {
                return (
                    Some(MarketWake::LighterTick {
                        symbol: symbol.clone(),
                    }),
                    None,
                );
            }
            return (None, None);
        }

        if msg_type.starts_with("update") {
            if book.apply_delta(ob, recv_ms) {
                return (
                    Some(MarketWake::LighterTick {
                        symbol: symbol.clone(),
                    }),
                    None,
                );
            }
            warn!(
                symbol = %symbol,
                market_id,
                "Lighter order_book nonce gap detected; requesting snapshot resubscribe"
            );
            return (None, Some(market_id));
        }

        (None, None)
    }
}

/// 从 Lighter `/api/v1/orderBookDetails` 动态映射活跃 market_id -> Arcus symbol（例如 121 -> "CRCL-USD"）
pub fn resolve_lighter_market_ids(raw: &Value, arcus_symbols: &[String]) -> HashMap<u64, String> {
    let mut active_by_upper: HashMap<String, u64> = HashMap::new();
    if let Some(arr) = raw.get("order_book_details").and_then(Value::as_array) {
        for item in arr {
            let status = item
                .get("status")
                .and_then(Value::as_str)
                .unwrap_or("active");
            if !status.eq_ignore_ascii_case("active") {
                continue;
            }
            if let (Some(sym), Some(mid)) = (
                item.get("symbol").and_then(Value::as_str),
                item.get("market_id").and_then(Value::as_u64),
            ) {
                active_by_upper.insert(sym.trim().to_ascii_uppercase(), mid);
            }
        }
    }

    let mut out = HashMap::new();
    for arcus_sym in arcus_symbols {
        let upper = arcus_sym.trim().to_ascii_uppercase();
        let stripped = upper.strip_suffix("-USD").unwrap_or(&upper);
        if let Some(&mid) = active_by_upper
            .get(&upper)
            .or_else(|| active_by_upper.get(stripped))
        {
            out.insert(mid, arcus_sym.clone());
        }
    }
    out
}

fn parse_order_book_channel_id(channel: &str) -> Option<u64> {
    if let Some(rest) = channel.strip_prefix("order_book:") {
        return rest.parse::<u64>().ok();
    }
    if let Some(rest) = channel.strip_prefix("order_book/") {
        return rest.parse::<u64>().ok();
    }
    None
}

fn parse_dec(v: Option<&Value>) -> Option<Decimal> {
    let v = v?;
    if let Some(s) = v.as_str() {
        Decimal::from_str(s).ok()
    } else if let Some(f) = v.as_f64() {
        Decimal::from_str(&f.to_string()).ok()
    } else if let Some(i) = v.as_i64() {
        Some(Decimal::from(i))
    } else {
        None
    }
}

fn parse_i64(v: Option<&Value>) -> Option<i64> {
    let v = v?;
    v.as_i64()
        .or_else(|| v.as_str().and_then(|s| s.parse::<i64>().ok()))
}

/// 启动只读 Lighter 主网 WS 快锚协程（自动解析 market_id、断层自愈、22h 轮换与退避重连）
pub fn spawn_lighter_ws_task(
    rest_details_url: String,
    ws_url: String,
    symbols: Vec<String>,
    store: Arc<LighterMarketStore>,
    wake_tx: broadcast::Sender<MarketWake>,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let http = reqwest::Client::builder()
            .timeout(Duration::from_secs(8))
            .build()
            .expect("reqwest client build");
        let mut backoff_ms: u64 = 500;

        loop {
            let id_to_symbol = match http
                .get(&rest_details_url)
                .header("User-Agent", "arcus-rwa-mm/0.1")
                .send()
                .await
            {
                Ok(resp) if resp.status().is_success() => match resp.json::<Value>().await {
                    Ok(raw) => resolve_lighter_market_ids(&raw, &symbols),
                    Err(e) => {
                        warn!(err = %e, "Lighter orderBookDetails JSON parse failed");
                        HashMap::new()
                    }
                },
                Ok(resp) => {
                    warn!(status = %resp.status(), "Lighter orderBookDetails non-200");
                    HashMap::new()
                }
                Err(e) => {
                    warn!(err = %e, "Lighter orderBookDetails request error");
                    HashMap::new()
                }
            };

            if id_to_symbol.is_empty() {
                warn!(symbols = ?symbols, backoff_ms, "no active Lighter markets matched; retrying");
                sleep(Duration::from_millis(backoff_ms)).await;
                backoff_ms = (backoff_ms * 2).min(15_000);
                continue;
            }

            store.reset_all().await;
            info!(
                url = %ws_url,
                markets = ?id_to_symbol,
                "connecting Lighter fast-anchor WS"
            );

            match connect_async(&ws_url).await {
                Ok((mut ws, _)) => {
                    backoff_ms = 500;
                    let mut sub_ok = true;
                    for &mid in id_to_symbol.keys() {
                        let sub = json!({
                            "type": "subscribe",
                            "channel": format!("order_book/{mid}")
                        });
                        if let Err(e) = ws.send(Message::Text(sub.to_string())).await {
                            warn!(err = %e, market_id = mid, "Lighter WS subscribe failed");
                            sub_ok = false;
                            break;
                        }
                    }
                    if !sub_ok {
                        sleep(Duration::from_millis(backoff_ms)).await;
                        continue;
                    }
                    info!(markets = ?id_to_symbol, "Lighter fast-anchor WS subscribed");

                    let rotate_sleep = tokio::time::sleep(Duration::from_secs(22 * 3600));
                    tokio::pin!(rotate_sleep);
                    let mut ping_interval = tokio::time::interval(Duration::from_secs(20));
                    ping_interval.tick().await;
                    let idle = tokio::time::sleep(Duration::from_secs(45));
                    tokio::pin!(idle);

                    loop {
                        tokio::select! {
                            _ = &mut rotate_sleep => {
                                info!("Lighter WS reached 22h proactive rotation; reconnecting");
                                let _ = ws.close(None).await;
                                break;
                            }
                            _ = ping_interval.tick() => {
                                let hb = json!({"type": "ping"});
                                if let Err(e) = ws.send(Message::Text(hb.to_string())).await {
                                    warn!(err = %e, "Lighter WS app ping failed");
                                    break;
                                }
                            }
                            _ = &mut idle => {
                                warn!("Lighter WS idle timeout (45s); reconnecting");
                                break;
                            }
                            msg = ws.next() => {
                                idle.as_mut().reset(tokio::time::Instant::now() + Duration::from_secs(45));
                                match msg {
                                    Some(Ok(Message::Text(txt))) => {
                                        let recv_ms = now_ms();
                                        let Ok(val) = serde_json::from_str::<Value>(&txt) else {
                                            continue;
                                        };
                                        let ty = val.get("type").and_then(Value::as_str).unwrap_or("");
                                        if ty == "ping" {
                                            let pong = json!({"type": "pong"});
                                            if ws.send(Message::Text(pong.to_string())).await.is_err() {
                                                break;
                                            }
                                            continue;
                                        }
                                        if ty == "pong" {
                                            continue;
                                        }
                                        let (wake, resub_mid) =
                                            store.apply_ws_message(&val, &id_to_symbol, recv_ms).await;
                                        if let Some(w) = wake {
                                            let _ = wake_tx.send(w);
                                        }
                                        if let Some(mid) = resub_mid {
                                            let resub = json!({
                                                "type": "subscribe",
                                                "channel": format!("order_book/{mid}")
                                            });
                                            if let Err(e) = ws.send(Message::Text(resub.to_string())).await {
                                                warn!(err = %e, market_id = mid, "Lighter WS resubscribe failed");
                                                break;
                                            }
                                        }
                                    }
                                    Some(Ok(Message::Ping(p))) => {
                                        let _ = ws.send(Message::Pong(p)).await;
                                    }
                                    Some(Ok(Message::Pong(_))) => {}
                                    Some(Ok(Message::Close(c))) => {
                                        warn!(close = ?c, "Lighter WS closed by peer");
                                        break;
                                    }
                                    Some(Err(e)) => {
                                        warn!(err = %e, "Lighter WS read error");
                                        break;
                                    }
                                    None => {
                                        warn!("Lighter WS stream ended");
                                        break;
                                    }
                                    _ => {}
                                }
                            }
                        }
                    }
                    store.reset_all().await;
                }
                Err(e) => {
                    warn!(err = %e, backoff_ms, "Lighter WS connect failed");
                }
            }

            debug!(backoff_ms, "reconnecting Lighter WS after backoff");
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
    fn resolves_active_lighter_markets_from_arcus_symbols() {
        let raw = json!({
            "order_book_details": [
                {"symbol": "CRCL", "market_id": 121, "status": "active"},
                {"symbol": "MSTR", "market_id": 122, "status": "active"},
                {"symbol": "DEAD", "market_id": 999, "status": "inactive"}
            ]
        });
        let map = resolve_lighter_market_ids(
            &raw,
            &["CRCL-USD".to_owned(), "MSTR-USD".to_owned(), "DEAD-USD".to_owned()],
        );
        assert_eq!(map.get(&121).map(String::as_str), Some("CRCL-USD"));
        assert_eq!(map.get(&122).map(String::as_str), Some("MSTR-USD"));
        assert!(!map.contains_key(&999));
    }

    #[test]
    fn lighter_book_computes_150ms_return_and_resets_on_nonce_gap() {
        let mut book = LighterLocalBook::default();
        let snap = json!({
            "nonce": 100,
            "bids": [{"price": "45.00", "size": "10"}],
            "asks": [{"price": "45.01", "size": "10"}]
        });
        assert!(book.apply_snapshot(&snap, 1_000));

        // t=1160 (+160ms): 盘口上涨 +0.02 (~4.44 bps)
        let delta = json!({
            "begin_nonce": 100,
            "nonce": 101,
            "bids": [{"price": "45.00", "size": "0"}, {"price": "45.02", "size": "12"}],
            "asks": [{"price": "45.01", "size": "0"}, {"price": "45.03", "size": "12"}]
        });
        assert!(book.apply_delta(&delta, 1_160));
        let sig = book.to_signal(1_170).unwrap();
        assert_eq!(sig.mid, dec("45.025"));
        assert_eq!(sig.age_ms, 10);
        assert!(sig.ret_150ms_bps > dec("4.0"));

        // nonce 断层：begin_nonce=105 != 101 必须返回 false 并清空本地簿
        let gap = json!({
            "begin_nonce": 105,
            "nonce": 106,
            "bids": [],
            "asks": []
        });
        assert!(!book.apply_delta(&gap, 1_200));
        assert!(!book.initialized);
        assert!(book.to_signal(1_210).is_none());
    }
}
