// arcus-rwa-mm/src/marketdata/arcus_ws.rs
#![allow(dead_code)]

use crate::config::{AppConfig, Credentials, NetworkEnv};
use crate::marketdata::{now_ms, MarketWake};
use crate::protocol::{BboContents, MarketAttributeEntry, MarketInfo, MarketsResponse};
use crate::strategy::quote_engine::{ArcusBookTop, MarketGuardState, MarketSpec};
use anyhow::{anyhow, Result};
use futures_util::{SinkExt, StreamExt};
use rust_decimal::Decimal;
use serde_json::{json, Value};
use std::collections::HashMap;
use std::str::FromStr;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{broadcast, RwLock};
use tokio::time::sleep;
use tokio_tungstenite::connect_async;
use tokio_tungstenite::tungstenite::Message;
use tracing::{info, warn};

#[derive(Debug, Clone)]
pub struct StoredArcusBook {
    pub best_bid: Decimal,
    pub best_bid_size: Decimal,
    pub best_ask: Decimal,
    pub best_ask_size: Decimal,
    pub exchange_ts_us: u64,
    pub recv_ms: u64,
    /// Incremental BBO delivery lag (recv_ms - exchange_ts_ms). Snapshots store 0.
    /// `u64::MAX` means the public socket invalidated this book.
    pub delivery_lag_ms: u64,
    pub last_sequence_id: Option<u64>,
}

#[derive(Debug, Clone)]
pub struct RateLimitSnapshot {
    pub raw: Value,
    pub updated_ms: u64,
}

#[derive(Debug, Default)]
struct ArcusInnerState {
    specs: HashMap<u32, MarketSpec>,
    symbol_to_id: HashMap<String, u32>,
    books: HashMap<u32, StoredArcusBook>,
    guards: HashMap<u32, MarketGuardState>,
    rate_limit: Option<RateLimitSnapshot>,
    ws_connected: bool,
    last_ws_rx_ms: u64,
}

impl ArcusInnerState {
    /// No public-WS bytes (subscribe ack, text, or pong) for this long → book is stale.
    const PUBLIC_WS_MAX_SILENCE_MS: u64 = 5_000;
}

/// 线程安全的 Arcus 公共行情、风控保护与限流池状态存储
#[derive(Debug, Default)]
pub struct ArcusMarketStore {
    inner: RwLock<ArcusInnerState>,
}

impl ArcusMarketStore {
    /// 启动引导：从 REST /v1/markets 载入目标标的的合约精度与初始保护状态
    pub async fn bootstrap_from_rest(
        env: NetworkEnv,
        cfg: &AppConfig,
    ) -> Result<Arc<Self>> {
        let client = reqwest::Client::builder()
            .timeout(Duration::from_secs(10))
            .build()?;
        let resp: MarketsResponse = client
            .get(format!("{}/v1/markets", env.rest_base()))
            .send()
            .await?
            .error_for_status()?
            .json()
            .await?;

        let store = Arc::new(Self::default());
        store.apply_rest_markets(&resp.markets, cfg).await?;
        Ok(store)
    }

    pub async fn apply_rest_markets(
        &self,
        markets: &[MarketInfo],
        cfg: &AppConfig,
    ) -> Result<()> {
        let mut st = self.inner.write().await;
        for target in &cfg.markets {
            let m = markets
                .iter()
                .find(|m| m.market_display_name.eq_ignore_ascii_case(&target.symbol))
                .ok_or_else(|| anyhow!("target symbol {} missing in /v1/markets", target.symbol))?;

            st.symbol_to_id
                .insert(m.market_display_name.clone(), m.market_id);
            st.specs.insert(
                m.market_id,
                MarketSpec {
                    market_id: m.market_id,
                    symbol: m.market_display_name.clone(),
                    tick_size: m.tick_size,
                    step_size: m.step_size,
                    min_order_size: m.min_order_size.unwrap_or(Decimal::from_str("0.01").unwrap()),
                    min_order_notional: m.min_order_notional.unwrap_or(Decimal::from(5)),
                },
            );

            let prev_halted = st.guards.get(&m.market_id).map(|g| g.is_halted).unwrap_or(false);
            st.guards.insert(
                m.market_id,
                MarketGuardState {
                    status_online: m.status == "ONLINE",
                    is_halted: prev_halted || m.status != "ONLINE",
                    is_outside_rth: m.is_outside_rth.unwrap_or(false),
                    is_upper_in_expansion_zone: m.is_upper_in_expansion_zone.unwrap_or(false),
                    is_lower_in_expansion_zone: m.is_lower_in_expansion_zone.unwrap_or(false),
                    upper_trading_bound: m.upper_trading_bound,
                    lower_trading_bound: m.lower_trading_bound,
                    mark_price: m.mark_price,
                },
            );
        }
        Ok(())
    }

    pub async fn touch_ws_rx(&self, recv_ms: u64) {
        let mut st = self.inner.write().await;
        st.ws_connected = true;
        st.last_ws_rx_ms = recv_ms;
    }

    pub async fn mark_all_books_stale(&self) {
        let mut st = self.inner.write().await;
        st.ws_connected = false;
        st.last_ws_rx_ms = 0;
        for b in st.books.values_mut() {
            b.recv_ms = 0;
            b.delivery_lag_ms = u64::MAX;
        }
    }

    pub async fn get_spec(&self, market_id: u32) -> Option<MarketSpec> {
        self.inner.read().await.specs.get(&market_id).cloned()
    }

    pub async fn resolve_market_id(&self, symbol: &str) -> Option<u32> {
        self.inner.read().await.symbol_to_id.get(symbol).copied()
    }

    pub async fn get_book_top(&self, market_id: u32, now_ms: u64) -> Option<ArcusBookTop> {
        let st = self.inner.read().await;
        let b = st.books.get(&market_id)?;
        let ws_dead = !st.ws_connected
            || st.last_ws_rx_ms == 0
            || now_ms.saturating_sub(st.last_ws_rx_ms) > ArcusInnerState::PUBLIC_WS_MAX_SILENCE_MS;
        Some(ArcusBookTop {
            best_bid: b.best_bid,
            best_bid_size: b.best_bid_size,
            best_ask: b.best_ask,
            best_ask_size: b.best_ask_size,
            age_ms: if ws_dead { u64::MAX } else { b.delivery_lag_ms },
        })
    }

    pub async fn get_guard(&self, market_id: u32) -> Option<MarketGuardState> {
        self.inner.read().await.guards.get(&market_id).cloned()
    }

    pub async fn set_rate_limit(&self, raw: Value, updated_ms: u64) {
        self.inner.write().await.rate_limit = Some(RateLimitSnapshot { raw, updated_ms });
    }

    pub async fn get_rate_limit(&self) -> Option<RateLimitSnapshot> {
        self.inner.read().await.rate_limit.clone()
    }

    /// 供单元测试与 WS 回调共用的单帧状态更新器，返回需要唤醒策略的事件列表
    pub async fn apply_ws_message(&self, val: &Value, recv_ms: u64) -> Vec<MarketWake> {
        let msg_type = val.get("type").and_then(Value::as_str).unwrap_or("");
        if msg_type != "channel_data" && msg_type != "subscribed" {
            return Vec::new();
        }
        let Some(channel) = val.get("channel").and_then(Value::as_str) else {
            return Vec::new();
        };
        let Some(contents) = val.get("contents") else {
            return Vec::new();
        };

        match channel {
            "bbo" => {
                self.handle_bbo(
                    val.get("id").and_then(Value::as_str),
                    contents,
                    recv_ms,
                    msg_type == "subscribed",
                )
                .await
            }
            "marketAttributes" => self.handle_market_attributes(contents).await,
            "marketUpdates" => self.handle_market_updates(contents).await,
            "oraclePrices" => self.handle_oracle_prices(contents).await,
            "trades" => self.handle_trades(contents).await,
            _ => Vec::new(),
        }
    }

    async fn handle_bbo(
        &self,
        symbol: Option<&str>,
        contents: &Value,
        recv_ms: u64,
        is_snapshot: bool,
    ) -> Vec<MarketWake> {
        let Some(sym) = symbol else { return Vec::new() };
        let Ok(bbo) = serde_json::from_value::<BboContents>(contents.clone()) else {
            return Vec::new();
        };
        let (Some(bid), Some(ask)) = (bbo.best_bid, bbo.best_ask) else {
            return Vec::new();
        };

        // Exchange `timestamp` is Unix microseconds. Snapshot subscribe frames are
        // not a delivery-lag sample; incremental `channel_data` frames are.
        let delivery_lag_ms = if is_snapshot {
            0
        } else {
            recv_ms.saturating_sub(bbo.timestamp / 1_000)
        };

        let mut st = self.inner.write().await;
        let Some(&market_id) = st.symbol_to_id.get(sym) else {
            return Vec::new();
        };
        st.books.insert(
            market_id,
            StoredArcusBook {
                best_bid: bid.price,
                best_bid_size: bid.size,
                best_ask: ask.price,
                best_ask_size: ask.size,
                exchange_ts_us: bbo.timestamp,
                recv_ms,
                delivery_lag_ms,
                last_sequence_id: bbo.last_sequence_id,
            },
        );
        vec![MarketWake::ArcusBbo { market_id }]
    }

    /// 毫秒级接收 RTH 边界穿越与 ExpansionZone 事件，整块替换保护字段
    async fn handle_market_attributes(&self, contents: &Value) -> Vec<MarketWake> {
        let Some(entries_val) = contents.get("entries") else {
            return Vec::new();
        };
        let Ok(entries) = serde_json::from_value::<Vec<MarketAttributeEntry>>(entries_val.clone())
        else {
            return Vec::new();
        };

        let mut st = self.inner.write().await;
        let mut wakes = Vec::new();
        for entry in entries {
            if !st.specs.contains_key(&entry.market_id) {
                continue;
            }
            let guard = st.guards.entry(entry.market_id).or_insert(MarketGuardState {
                status_online: true,
                is_halted: false,
                is_outside_rth: entry.is_outside_rth,
                is_upper_in_expansion_zone: false,
                is_lower_in_expansion_zone: false,
                upper_trading_bound: None,
                lower_trading_bound: None,
                mark_price: None,
            });
            guard.is_outside_rth = entry.is_outside_rth;
            guard.is_upper_in_expansion_zone = entry.is_upper_in_expansion_zone.unwrap_or(false);
            guard.is_lower_in_expansion_zone = entry.is_lower_in_expansion_zone.unwrap_or(false);
            guard.upper_trading_bound = entry.upper_trading_bound;
            guard.lower_trading_bound = entry.lower_trading_bound;

            let ev = entry.bound_event.unwrap_or_else(|| "snapshot".to_owned());
            if guard.is_upper_in_expansion_zone || guard.is_lower_in_expansion_zone {
                warn!(
                    symbol = %entry.market_display_name,
                    market_id = entry.market_id,
                    event = %ev,
                    upper_exp = guard.is_upper_in_expansion_zone,
                    lower_exp = guard.is_lower_in_expansion_zone,
                    "marketAttributes ExpansionZone active"
                );
            }
            wakes.push(MarketWake::ArcusGuard {
                market_id: entry.market_id,
                reason: ev,
            });
        }
        wakes
    }

    /// 接收 HALTED / RESUMED 与拆股事件
    async fn handle_market_updates(&self, contents: &Value) -> Vec<MarketWake> {
        let mut items: Vec<&Value> = Vec::new();
        if let Some(arr) = contents.as_array() {
            items.extend(arr.iter());
        } else if let Some(arr) = contents.get("updates").and_then(Value::as_array) {
            items.extend(arr.iter());
        } else if contents.is_object() {
            items.push(contents);
        }

        let mut st = self.inner.write().await;
        let mut wakes = Vec::new();
        for item in items {
            let Some(market_id) = item.get("marketId").and_then(Value::as_u64).map(|x| x as u32)
            else {
                continue;
            };
            if !st.specs.contains_key(&market_id) {
                continue;
            }
            let state_str = item.get("state").and_then(Value::as_str);
            if let Some(state_val) = state_str {
                if let Some(g) = st.guards.get_mut(&market_id) {
                    if state_val.eq_ignore_ascii_case("HALTED") {
                        g.is_halted = true;
                        warn!(market_id, "marketUpdates received HALTED");
                        wakes.push(MarketWake::ArcusGuard {
                            market_id,
                            reason: "MARKET_HALTED".to_owned(),
                        });
                    } else if state_val.eq_ignore_ascii_case("RESUMED") {
                        g.is_halted = false;
                        info!(market_id, "marketUpdates received RESUMED");
                        wakes.push(MarketWake::ArcusGuard {
                            market_id,
                            reason: "MARKET_RESUMED".to_owned(),
                        });
                    }
                }
            }
        }
        wakes
    }

    /// 接收 oraclePrices（按 channels.md：markPrice=="0" 时绝不回退到 price）
    async fn handle_oracle_prices(&self, contents: &Value) -> Vec<MarketWake> {
        let Some(prices) = contents.get("prices").and_then(Value::as_array) else {
            return Vec::new();
        };
        let mut st = self.inner.write().await;
        let mut wakes = Vec::new();
        for row in prices {
            let Some(market_id) = row.get("marketId").and_then(Value::as_u64).map(|x| x as u32)
            else {
                continue;
            };
            if !st.specs.contains_key(&market_id) {
                continue;
            }
            let Some(mp_str) = row.get("markPrice").and_then(Value::as_str) else {
                continue;
            };
            let Ok(mp) = Decimal::from_str(mp_str) else {
                continue;
            };
            if mp <= Decimal::ZERO {
                continue; // 0 表示不可用，绝不回退 oracle price
            }
            if let Some(g) = st.guards.get_mut(&market_id) {
                g.mark_price = Some(mp);
                // 休市有 TradingBound 时，每次 markPrice 变动都唤醒风控检查 0.5% 缓冲区
                if g.upper_trading_bound.is_some() || g.lower_trading_bound.is_some() {
                    wakes.push(MarketWake::ArcusGuard {
                        market_id,
                        reason: "MARK_PRICE_UPDATE".to_owned(),
                    });
                }
            }
        }
        wakes
    }

    async fn handle_trades(&self, contents: &Value) -> Vec<MarketWake> {
        let Some(arr) = contents.as_array() else {
            return Vec::new();
        };
        let st = self.inner.read().await;
        let mut wakes = Vec::new();
        for tr in arr {
            let Some(market_id) = tr.get("marketId").and_then(Value::as_u64).map(|x| x as u32)
            else {
                continue;
            };
            if !st.specs.contains_key(&market_id) {
                continue;
            }
            let Some(px) = tr
                .get("price")
                .and_then(Value::as_str)
                .and_then(|s| Decimal::from_str(s).ok())
            else {
                continue;
            };
            let side = tr
                .get("side")
                .and_then(Value::as_str)
                .unwrap_or("UNKNOWN")
                .to_owned();
            wakes.push(MarketWake::ArcusTrade {
                market_id,
                price: px,
                side,
            });
        }
        wakes
    }
}

/// 启动 Arcus 公共行情与毫秒级保护状态 WS 任务（含 22h 主动轮换与断线置陈）
pub fn spawn_arcus_public_ws_task(
    env: NetworkEnv,
    symbols: Vec<String>,
    rotate_hours: u64,
    store: Arc<ArcusMarketStore>,
    wake_tx: broadcast::Sender<MarketWake>,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let url = env.ws_url().to_owned();
        let rotate_dur = Duration::from_secs(rotate_hours.max(1) * 3600);
        let mut backoff_ms: u64 = 500;

        loop {
            info!(url = %url, symbols = ?symbols, "connecting Arcus public marketdata WS");
            match connect_async(&url).await {
                Ok((mut ws, _)) => {
                    backoff_ms = 500;
                    let mut subs = vec![
                        json!({"type": "subscribe", "channel": "marketAttributes"}),
                        json!({"type": "subscribe", "channel": "marketUpdates"}),
                    ];
                    for sym in &symbols {
                        subs.push(json!({"type": "subscribe", "channel": "bbo", "id": sym}));
                        subs.push(json!({"type": "subscribe", "channel": "trades", "id": sym}));
                        subs.push(json!({"type": "subscribe", "channel": "oraclePrices", "id": sym}));
                    }

                    let mut sub_ok = true;
                    for s in subs {
                        if let Err(e) = ws.send(Message::Text(s.to_string())).await {
                            warn!(err = %e, "Arcus public WS subscribe failed");
                            sub_ok = false;
                            break;
                        }
                    }
                    if !sub_ok {
                        store.mark_all_books_stale().await;
                        sleep(Duration::from_millis(backoff_ms)).await;
                        continue;
                    }
                    info!(symbols = ?symbols, "Arcus public WS subscribed");
                    store.touch_ws_rx(now_ms()).await;

                    let rotate_sleep = tokio::time::sleep(rotate_dur);
                    tokio::pin!(rotate_sleep);
                    let mut ping_interval = tokio::time::interval(Duration::from_secs(2));
                    ping_interval.tick().await;

                    loop {
                        tokio::select! {
                            _ = &mut rotate_sleep => {
                                info!("Arcus public WS reached proactive 22h rotation; reconnecting");
                                let _ = ws.close(None).await;
                                break;
                            }
                            _ = ping_interval.tick() => {
                                if let Err(e) = ws.send(Message::Ping(Vec::new())).await {
                                    warn!(err = %e, "Arcus public WS ping failed");
                                    break;
                                }
                            }
                            msg = ws.next() => {
                                match msg {
                                    Some(Ok(Message::Text(txt))) => {
                                        let recv_ms = now_ms();
                                        store.touch_ws_rx(recv_ms).await;
                                        if let Ok(val) = serde_json::from_str::<Value>(&txt) {
                                            for wake in store.apply_ws_message(&val, recv_ms).await {
                                                let _ = wake_tx.send(wake);
                                            }
                                        }
                                    }
                                    Some(Ok(Message::Ping(p))) => {
                                        let _ = ws.send(Message::Pong(p)).await;
                                    }
                                    Some(Ok(Message::Pong(_))) => {
                                        store.touch_ws_rx(now_ms()).await;
                                    }
                                    Some(Ok(Message::Close(c))) => {
                                        warn!(close = ?c, "Arcus public WS closed by peer");
                                        break;
                                    }
                                    Some(Err(e)) => {
                                        warn!(err = %e, "Arcus public WS read error");
                                        break;
                                    }
                                    None => {
                                        warn!("Arcus public WS stream ended");
                                        break;
                                    }
                                    _ => {}
                                }
                            }
                        }
                    }
                    store.mark_all_books_stale().await;
                }
                Err(e) => {
                    warn!(err = %e, backoff_ms, "Arcus public WS connect failed");
                    store.mark_all_books_stale().await;
                }
            }
            sleep(Duration::from_millis(backoff_ms)).await;
            backoff_ms = (backoff_ms * 2).min(10_000);
        }
    })
}

/// 低频 REST 兜底轮询：每 60s 校对 /v1/markets（权重 ~20+），每 30s 查 /v1/rateLimit（权重 2）
pub fn spawn_arcus_rest_poller_task(
    env: NetworkEnv,
    cfg: AppConfig,
    creds: Option<Credentials>,
    store: Arc<ArcusMarketStore>,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let client = reqwest::Client::builder()
            .timeout(Duration::from_secs(10))
            .build()
            .expect("reqwest client build");

        let mut mkts_tick = tokio::time::interval(Duration::from_secs(
            cfg.runtime.markets_fallback_poll_secs.max(15),
        ));
        let mut rl_tick = tokio::time::interval(Duration::from_secs(
            cfg.runtime.rate_limit_poll_secs.max(10),
        ));
        mkts_tick.tick().await; // 启动时已 bootstrap 过，跳过首次立即拉取

        loop {
            tokio::select! {
                _ = mkts_tick.tick() => {
                    match client.get(format!("{}/v1/markets", env.rest_base())).send().await {
                        Ok(resp) if resp.status().is_success() => {
                            if let Ok(parsed) = resp.json::<MarketsResponse>().await {
                                if let Err(e) = store.apply_rest_markets(&parsed.markets, &cfg).await {
                                    warn!(err = %e, "REST /v1/markets fallback apply failed");
                                }
                            }
                        }
                        Ok(resp) => warn!(status = %resp.status(), "REST /v1/markets fallback non-200"),
                        Err(e) => warn!(err = %e, "REST /v1/markets fallback error"),
                    }
                }
                _ = rl_tick.tick() => {
                    if let Some(c) = &creds {
                        let url = format!(
                            "{}/v1/rateLimit?address={}&accountIndex={}",
                            env.rest_base(),
                            c.address,
                            c.account_index
                        );
                        match client.get(&url).send().await {
                            Ok(resp) if resp.status().is_success() => {
                                if let Ok(v) = resp.json::<Value>().await {
                                    warn_if_rate_limit_low(&v);
                                    store.set_rate_limit(v, now_ms()).await;
                                }
                            }
                            Ok(resp) => warn!(status = %resp.status(), "REST /v1/rateLimit non-200"),
                            Err(e) => warn!(err = %e, "REST /v1/rateLimit error"),
                        }
                    }
                }
            }
        }
    })
}

/// 检查 /v1/rateLimit 返回中的剩余额度，低于 20% 或低于 100（或处于冷却 nextAvailableMs > 0）时发低水位告警
/// 兼容 Arcus 真实结构 `{"cancel":{"cap":40000,"used":0,"nextAvailableMs":0},"order":{...}}` 及 `remaining`/`limit` 结构
fn find_low_rate_limit_pools(val: &Value) -> Vec<(String, u64, Option<u64>, u64)> {
    fn inspect(node: &Value, path: &str, out: &mut Vec<(String, u64, Option<u64>, u64)>) {
        let Some(obj) = node.as_object() else {
            return;
        };
        let cap = obj
            .get("cap")
            .or_else(|| obj.get("limit"))
            .or_else(|| obj.get("capacity"))
            .or_else(|| obj.get("maxCapacity"))
            .and_then(Value::as_u64);
        let used = obj.get("used").and_then(Value::as_u64);
        let remaining = obj
            .get("remaining")
            .or_else(|| obj.get("remainingCapacity"))
            .and_then(Value::as_u64)
            .or_else(|| match (cap, used) {
                (Some(c), Some(u)) => Some(c.saturating_sub(u)),
                _ => None,
            });
        let next_avail_ms = obj
            .get("nextAvailableMs")
            .and_then(Value::as_u64)
            .unwrap_or(0);

        if let Some(rem) = remaining {
            let low_by_ratio = cap.is_some_and(|lim| lim > 0 && rem * 5 <= lim);
            if rem < 100 || low_by_ratio || next_avail_ms > 0 {
                out.push((path.to_owned(), rem, cap, next_avail_ms));
            }
        }
        for (k, child) in obj {
            if child.is_object() {
                let next_path = if path.is_empty() {
                    k.clone()
                } else {
                    format!("{path}.{k}")
                };
                inspect(child, &next_path, out);
            }
        }
    }
    let mut alerts = Vec::new();
    inspect(val, "root", &mut alerts);
    alerts
}

fn warn_if_rate_limit_low(val: &Value) {
    for (pool, remaining, cap, next_available_ms) in find_low_rate_limit_pools(val) {
        warn!(
            pool,
            remaining,
            cap = ?cap,
            next_available_ms,
            "Arcus rate limit low watermark alert"
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn dec(s: &str) -> Decimal {
        Decimal::from_str(s).unwrap()
    }

    async fn seeded_store() -> Arc<ArcusMarketStore> {
        let store = Arc::new(ArcusMarketStore::default());
        {
            let mut st = store.inner.write().await;
            st.symbol_to_id.insert("CRCL-USD".to_owned(), 19);
            st.specs.insert(
                19,
                MarketSpec {
                    market_id: 19,
                    symbol: "CRCL-USD".to_owned(),
                    tick_size: dec("0.01"),
                    step_size: dec("0.0000001"),
                    min_order_size: dec("0.01"),
                    min_order_notional: dec("5"),
                },
            );
            st.guards.insert(
                19,
                MarketGuardState {
                    status_online: true,
                    is_halted: false,
                    is_outside_rth: false,
                    is_upper_in_expansion_zone: false,
                    is_lower_in_expansion_zone: false,
                    upper_trading_bound: None,
                    lower_trading_bound: None,
                    mark_price: Some(dec("43.80")),
                },
            );
        }
        store
    }

    #[tokio::test]
    async fn market_attributes_updates_expansion_zone_and_rth_immediately() {
        let store = seeded_store().await;

        let ev = json!({
            "type": "channel_data",
            "channel": "marketAttributes",
            "contents": {
                "isSnapshot": false,
                "entries": [{
                    "marketId": 19,
                    "marketDisplayName": "CRCL-USD",
                    "offHoursInitialMarginFraction": "0.15",
                    "isOutsideRth": true,
                    "currentSettlementPrice": "43.82",
                    "upperTradingBound": "46.01",
                    "lowerTradingBound": "41.63",
                    "nextUpperTradingBound": "48.20",
                    "nextLowerTradingBound": "39.44",
                    "isUpperInExpansionZone": true,
                    "isLowerInExpansionZone": false,
                    "boundEvent": "expansionZoneEntered",
                    "boundSide": "upper",
                    "timestamp": 1796446376000000u64
                }]
            }
        });
        let wakes = store.apply_ws_message(&ev, 10_000).await;
        assert_eq!(wakes.len(), 1);

        let g = store.get_guard(19).await.unwrap();
        assert!(g.is_outside_rth);
        assert!(g.is_upper_in_expansion_zone);
        assert!(!g.is_lower_in_expansion_zone);
        assert_eq!(g.lower_trading_bound, Some(dec("41.63")));

        // 进入正股盘中 enterRth：所有 band 清空为 null
        let enter_rth = json!({
            "type": "channel_data",
            "channel": "marketAttributes",
            "contents": {
                "isSnapshot": false,
                "entries": [{
                    "marketId": 19,
                    "marketDisplayName": "CRCL-USD",
                    "offHoursInitialMarginFraction": "0.15",
                    "isOutsideRth": false,
                    "currentSettlementPrice": null,
                    "upperTradingBound": null,
                    "lowerTradingBound": null,
                    "nextUpperTradingBound": null,
                    "nextLowerTradingBound": null,
                    "isUpperInExpansionZone": null,
                    "isLowerInExpansionZone": null,
                    "boundEvent": "enterRth",
                    "boundSide": null,
                    "timestamp": 1796449900000000u64
                }]
            }
        });
        store.apply_ws_message(&enter_rth, 11_000).await;
        let g2 = store.get_guard(19).await.unwrap();
        assert!(!g2.is_outside_rth);
        assert!(!g2.is_upper_in_expansion_zone);
        assert_eq!(g2.lower_trading_bound, None);
    }

    #[tokio::test]
    async fn oracle_prices_ignores_zero_mark_and_bbo_tracks_age() {
        let store = seeded_store().await;

        let zero_mp = json!({
            "type": "channel_data",
            "channel": "oraclePrices",
            "contents": {
                "epoch": 1796446500000000000u64,
                "prices": [{
                    "marketId": 19,
                    "marketDisplayName": "CRCL-USD",
                    "price": "44.00",
                    "markPrice": "0"
                }]
            }
        });
        store.apply_ws_message(&zero_mp, 10_000).await;
        assert_eq!(store.get_guard(19).await.unwrap().mark_price, Some(dec("43.80")));

        let bbo = json!({
            "type": "subscribed",
            "channel": "bbo",
            "id": "CRCL-USD",
            "contents": {
                "bestBid": {"price": "43.80", "size": "25.0"},
                "bestAsk": {"price": "43.81", "size": "30.0"},
                "timestamp": 1796446500123456u64,
                "lastSequenceId": 100
            }
        });
        let wakes = store.apply_ws_message(&bbo, 10_000).await;
        assert_eq!(wakes.len(), 1);
        let top = store.get_book_top(19, 10_015).await.unwrap();
        assert_eq!(top.best_bid, dec("43.80"));
        assert_eq!(top.best_ask, dec("43.81"));
        // Public WS has not been marked live, so the book is stale.
        assert_eq!(top.age_ms, u64::MAX);

        store.touch_ws_rx(10_015).await;
        let live = store.get_book_top(19, 10_015).await.unwrap();
        assert_eq!(live.best_bid, dec("43.80"));
        assert_eq!(live.best_ask, dec("43.81"));
        // `subscribed` is a snapshot: exchange-timestamp lag is ignored.
        assert_eq!(live.age_ms, 0);
        assert_eq!(stored_delivery_lag(&store, 19).await, 0);
    }

    async fn stored_delivery_lag(store: &ArcusMarketStore, market_id: u32) -> u64 {
        store
            .inner
            .read()
            .await
            .books
            .get(&market_id)
            .unwrap()
            .delivery_lag_ms
    }

    fn crcl_bbo(msg_type: &str, ts_us: u64) -> Value {
        json!({
            "type": msg_type,
            "channel": "bbo",
            "id": "CRCL-USD",
            "contents": {
                "bestBid": {"price": "43.90", "size": "10.0"},
                "bestAsk": {"price": "43.91", "size": "12.0"},
                "timestamp": ts_us,
                "lastSequenceId": 200
            }
        })
    }

    #[tokio::test]
    async fn snapshot_bbo_delivery_lag_is_zero() {
        let store = seeded_store().await;
        // 20_000 ms recv minus 10_000 ms exchange time would be 10s if incremental.
        let snap = crcl_bbo("subscribed", 10_000_000);
        store.touch_ws_rx(20_000).await;
        let wakes = store.apply_ws_message(&snap, 20_000).await;
        assert_eq!(wakes.len(), 1);
        assert_eq!(stored_delivery_lag(&store, 19).await, 0);
        let top = store.get_book_top(19, 20_000).await.unwrap();
        assert_eq!(top.best_bid, dec("43.90"));
        assert_eq!(top.best_ask, dec("43.91"));
        assert_eq!(top.age_ms, 0);
    }

    #[tokio::test]
    async fn incremental_bbo_sets_delivery_lag_from_exchange_ts() {
        let store = seeded_store().await;
        store.touch_ws_rx(10_250).await;
        // timestamp is Unix microseconds: 10_000_000 us = 10_000 ms.
        let incremental = crcl_bbo("channel_data", 10_000_000);
        store.apply_ws_message(&incremental, 10_250).await;
        assert_eq!(stored_delivery_lag(&store, 19).await, 250);
        let top = store.get_book_top(19, 10_250).await.unwrap();
        assert_eq!(top.age_ms, 250);
        assert_eq!(top.best_bid, dec("43.90"));

        // Exchange clock ahead of local recv saturates to zero lag.
        let ahead = crcl_bbo("channel_data", 50_000_000);
        store.apply_ws_message(&ahead, 10_250).await;
        assert_eq!(stored_delivery_lag(&store, 19).await, 0);
        assert_eq!(store.get_book_top(19, 10_250).await.unwrap().age_ms, 0);
    }

    #[tokio::test]
    async fn silent_or_disconnected_ws_stales_book_until_touch() {
        let store = seeded_store().await;
        let recv_ms = 50_000u64;
        store.touch_ws_rx(recv_ms).await;
        // 49_800 ms exchange time → 200 ms delivery lag.
        store
            .apply_ws_message(&crcl_bbo("channel_data", 49_800_000), recv_ms)
            .await;
        assert_eq!(stored_delivery_lag(&store, 19).await, 200);

        let still_live = store
            .get_book_top(19, recv_ms + ArcusInnerState::PUBLIC_WS_MAX_SILENCE_MS)
            .await
            .unwrap();
        assert_eq!(still_live.age_ms, 200);

        let silent = store
            .get_book_top(19, recv_ms + ArcusInnerState::PUBLIC_WS_MAX_SILENCE_MS + 1)
            .await
            .unwrap();
        assert_eq!(silent.age_ms, u64::MAX);
        assert_eq!(silent.best_bid, dec("43.90"));
        assert_eq!(stored_delivery_lag(&store, 19).await, 200);

        let touched_at = recv_ms + ArcusInnerState::PUBLIC_WS_MAX_SILENCE_MS + 1;
        store.touch_ws_rx(touched_at).await;
        let restored = store.get_book_top(19, touched_at).await.unwrap();
        assert_eq!(restored.age_ms, 200);

        store.mark_all_books_stale().await;
        let disconnected = store.get_book_top(19, touched_at).await.unwrap();
        assert_eq!(disconnected.age_ms, u64::MAX);
        assert_eq!(disconnected.best_bid, dec("43.90"));
        assert_eq!(stored_delivery_lag(&store, 19).await, u64::MAX);

        // Touch clears the dead-socket flag. The invalidated lag stays until a new BBO.
        store.touch_ws_rx(touched_at).await;
        assert_eq!(store.get_book_top(19, touched_at).await.unwrap().age_ms, u64::MAX);

        store
            .apply_ws_message(&crcl_bbo("channel_data", 60_000_000), 60_040)
            .await;
        store.touch_ws_rx(60_040).await;
        assert_eq!(stored_delivery_lag(&store, 19).await, 40);
        assert_eq!(store.get_book_top(19, 60_040).await.unwrap().age_ms, 40);
    }

    #[test]
    fn rate_limit_low_watermark_handles_arcus_cap_and_used_schema() {
        // 正常满额不告警
        let healthy = json!({
            "accountIndex": 1,
            "cancel": { "cap": 40000, "used": 1000, "nextAvailableMs": 0 },
            "order": { "cap": 20000, "used": 500, "nextAvailableMs": 0 }
        });
        assert!(find_low_rate_limit_pools(&healthy).is_empty());

        // cancel 消耗超过 80%（剩余 <= 20%）或 order 触发 nextAvailableMs > 0 均必须告警
        let low = json!({
            "accountIndex": 1,
            "cancel": { "cap": 40000, "used": 33000, "nextAvailableMs": 0 },
            "order": { "cap": 20000, "used": 100, "nextAvailableMs": 500 }
        });
        let alerts = find_low_rate_limit_pools(&low);
        assert_eq!(alerts.len(), 2);
        assert!(alerts.iter().any(|(p, rem, cap, _)| p == "root.cancel" && *rem == 7000 && *cap == Some(40000)));
        assert!(alerts.iter().any(|(p, _, _, next_ms)| p == "root.order" && *next_ms == 500));
    }
}
