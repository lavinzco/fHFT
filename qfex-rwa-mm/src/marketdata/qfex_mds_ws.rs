use crate::marketdata::{now_ms, MarketWake};
use crate::protocol::{build_mds_subscribe_msg, parse_mds_level2_any_bbo, BboSnapshot};
use futures_util::{SinkExt, StreamExt};
use rust_decimal::Decimal;
use serde_json::Value;
use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{broadcast, RwLock};
use tokio::time::sleep;
use tokio_tungstenite::connect_async;
use tokio_tungstenite::tungstenite::Message;
use tracing::{debug, info, warn};

/// 带接收时间戳的 QFEX BBO 快照（QFEX mds.qfex.com level2 为 2 Hz 推送）
#[derive(Debug, Clone)]
#[allow(dead_code)]
pub struct QfexBookTop {
    pub best_bid: Decimal,
    pub best_bid_qty: Decimal,
    pub best_ask: Decimal,
    pub best_ask_qty: Decimal,
    pub recv_ms: u64,
}

impl QfexBookTop {
    pub fn mid(&self) -> Decimal {
        (self.best_bid + self.best_ask) / Decimal::TWO
    }

    pub fn spread_bps(&self) -> Decimal {
        let mid = self.mid();
        if mid <= Decimal::ZERO {
            return Decimal::ZERO;
        }
        ((self.best_ask - self.best_bid) / mid) * Decimal::from(10_000)
    }

    pub fn age_ms(&self, now: u64) -> u64 {
        now.saturating_sub(self.recv_ms)
    }
}

#[derive(Debug, Default)]
pub struct QfexMarketStore {
    books: RwLock<HashMap<String, QfexBookTop>>,
}

impl QfexMarketStore {
    pub fn new() -> Arc<Self> {
        Arc::new(Self {
            books: RwLock::new(HashMap::new()),
        })
    }

    pub async fn update(&self, bbo: BboSnapshot, recv_ms: u64) {
        let mut guard = self.books.write().await;
        guard.insert(
            bbo.symbol.clone(),
            QfexBookTop {
                best_bid: bbo.best_bid,
                best_bid_qty: bbo.best_bid_qty,
                best_ask: bbo.best_ask,
                best_ask_qty: bbo.best_ask_qty,
                recv_ms,
            },
        );
    }

    pub async fn get(&self, symbol: &str) -> Option<QfexBookTop> {
        let guard = self.books.read().await;
        guard.get(symbol).cloned()
    }

    pub async fn clear_all(&self) {
        let mut guard = self.books.write().await;
        guard.clear();
    }
}

/// 启动 QFEX 公共行情 WS (`wss://mds.qfex.com`) 后台协程，带自动重连与 22h 轮换
pub fn spawn_qfex_mds_ws_task(
    ws_url: String,
    symbols: Vec<String>,
    store: Arc<QfexMarketStore>,
    wake_tx: broadcast::Sender<MarketWake>,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let mut backoff_ms: u64 = 500;
        loop {
            store.clear_all().await;
            info!(url = %ws_url, symbols = ?symbols, "connecting QFEX MDS WS");
            match connect_async(&ws_url).await {
                Ok((mut ws, _)) => {
                    backoff_ms = 500;
                    let sym_refs: Vec<&str> = symbols.iter().map(String::as_str).collect();
                    let sub = build_mds_subscribe_msg(&["level2"], &sym_refs);
                    if let Err(e) = ws.send(Message::Text(sub.to_string())).await {
                        warn!(err = %e, "QFEX MDS WS subscribe failed");
                        sleep(Duration::from_millis(backoff_ms)).await;
                        continue;
                    }
                    info!(symbols = ?symbols, "QFEX MDS WS subscribed to level2");

                    let rotate_sleep = tokio::time::sleep(Duration::from_secs(22 * 3600));
                    tokio::pin!(rotate_sleep);
                    let mut ping_interval = tokio::time::interval(Duration::from_secs(15));
                    ping_interval.tick().await;
                    let idle = tokio::time::sleep(Duration::from_secs(30));
                    tokio::pin!(idle);

                    loop {
                        tokio::select! {
                            _ = &mut rotate_sleep => {
                                info!("QFEX MDS WS reached 22h rotation; reconnecting");
                                let _ = ws.close(None).await;
                                break;
                            }
                            _ = ping_interval.tick() => {
                                if let Err(e) = ws.send(Message::Ping(b"qfex-mds".to_vec())).await {
                                    warn!(err = %e, "QFEX MDS WS ping failed");
                                    break;
                                }
                            }
                            _ = &mut idle => {
                                warn!("QFEX MDS WS idle timeout (30s); reconnecting");
                                let _ = ws.close(None).await;
                                break;
                            }
                            msg = ws.next() => {
                                idle.as_mut().reset(tokio::time::Instant::now() + Duration::from_secs(30));
                                match msg {
                                    Some(Ok(Message::Text(txt))) => {
                                        if let Ok(val) = serde_json::from_str::<Value>(&txt) {
                                            if let Some(bbo) = parse_mds_level2_any_bbo(&val) {
                                                let sym = bbo.symbol.clone();
                                                let recv_ms = now_ms();
                                                store.update(bbo, recv_ms).await;
                                                let _ = wake_tx.send(MarketWake::QfexBbo { symbol: sym });
                                            }
                                        }
                                    }
                                    Some(Ok(Message::Ping(p))) => {
                                        let _ = ws.send(Message::Pong(p)).await;
                                    }
                                    Some(Ok(Message::Pong(_))) => {
                                        debug!("QFEX MDS WS pong");
                                    }
                                    Some(Ok(Message::Close(f))) => {
                                        warn!(frame = ?f, "QFEX MDS WS closed by server");
                                        break;
                                    }
                                    Some(Err(e)) => {
                                        warn!(err = %e, "QFEX MDS WS read error");
                                        break;
                                    }
                                    None => {
                                        warn!("QFEX MDS WS stream ended");
                                        break;
                                    }
                                    _ => {}
                                }
                            }
                        }
                    }
                }
                Err(e) => {
                    warn!(err = %e, backoff_ms, "QFEX MDS WS connect failed");
                }
            }
            sleep(Duration::from_millis(backoff_ms)).await;
            backoff_ms = (backoff_ms * 2).min(10_000);
        }
    })
}
