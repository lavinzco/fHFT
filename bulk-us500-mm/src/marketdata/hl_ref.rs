use crate::strategy::quote_engine::RefBasisState;
use futures_util::{SinkExt, StreamExt};
use serde_json::{json, Value};
use std::time::{Duration, Instant};
use tokio::sync::watch;
use tokio_tungstenite::{connect_async, tungstenite::Message};

#[derive(Debug, Clone, Copy)]
pub struct HlBboSample {
    pub mid_px: f64,
    pub recv_at: Instant,
}

/// 启动只读 Hyperliquid HIP-3 xyz:SP500 BBO 后台协程（仅作慢基差与异常熔断，不作快撤单源）
pub fn spawn_hl_ref_task(ws_url: String, coin: String) -> watch::Receiver<Option<HlBboSample>> {
    let (tx, rx) = watch::channel(None);

    tokio::spawn(async move {
        let mut disconnected_at: Option<Instant> = None;
        loop {
            match connect_async(&ws_url).await {
                Ok((ws, _)) => {
                    let (mut write, mut read) = ws.split();
                    let sub = json!({
                        "method": "subscribe",
                        "subscription": { "type": "bbo", "coin": coin }
                    });
                    if let Err(e) = write.send(Message::Text(sub.to_string())).await {
                        disconnected_at.get_or_insert_with(Instant::now);
                        tracing::warn!(
                            error = %e,
                            coin = %coin,
                            "HL slow ref WS subscribe send failed; reconnecting"
                        );
                        tokio::time::sleep(Duration::from_secs(2)).await;
                        continue;
                    }
                    if let Some(t_disc) = disconnected_at.take() {
                        tracing::warn!(
                            coin = %coin,
                            reconnect_ms = t_disc.elapsed().as_secs_f64() * 1000.0,
                            "HL slow ref WS reconnected after disconnect"
                        );
                    } else {
                        tracing::info!(coin = %coin, "connected read-only Hyperliquid slow reference feed");
                    }

                    let mut ping = tokio::time::interval(Duration::from_secs(20));
                    loop {
                        tokio::select! {
                            _ = ping.tick() => {
                                let hb = json!({"method": "ping"});
                                if let Err(e) = write.send(Message::Text(hb.to_string())).await {
                                    tracing::warn!(
                                        error = %e,
                                        coin = %coin,
                                        "HL slow ref WS ping send failed; reconnecting"
                                    );
                                    break;
                                }
                            }
                            msg = read.next() => {
                                match msg {
                                    Some(Ok(Message::Text(txt))) => {
                                        if let Some(mid) = parse_hl_bbo_mid(&txt) {
                                            let _ = tx.send(Some(HlBboSample {
                                                mid_px: mid,
                                                recv_at: Instant::now(),
                                            }));
                                        }
                                    }
                                    Some(Ok(Message::Ping(p))) => {
                                        if let Err(e) = write.send(Message::Pong(p)).await {
                                            tracing::warn!(
                                                error = %e,
                                                coin = %coin,
                                                "HL slow ref WS pong send failed; reconnecting"
                                            );
                                            break;
                                        }
                                    }
                                    Some(Err(e)) => {
                                        tracing::warn!(
                                            error = %e,
                                            coin = %coin,
                                            "HL slow ref WS read error; reconnecting"
                                        );
                                        break;
                                    }
                                    Some(Ok(Message::Close(frame))) => {
                                        tracing::warn!(
                                            ?frame,
                                            coin = %coin,
                                            "HL slow ref WS closed; reconnecting"
                                        );
                                        break;
                                    }
                                    None => {
                                        tracing::warn!(
                                            coin = %coin,
                                            "HL slow ref WS EOF; reconnecting"
                                        );
                                        break;
                                    }
                                    _ => {}
                                }
                            }
                        }
                    }
                    disconnected_at = Some(Instant::now());
                }
                Err(e) => {
                    disconnected_at.get_or_insert_with(Instant::now);
                    tracing::warn!(error = %e, coin = %coin, "HL slow ref WS connect failed, retrying");
                }
            }
            tokio::time::sleep(Duration::from_secs(2)).await;
        }
    });

    rx
}

fn parse_hl_bbo_mid(txt: &str) -> Option<f64> {
    let v: Value = serde_json::from_str(txt).ok()?;
    if v.get("channel").and_then(Value::as_str) != Some("bbo") {
        return None;
    }
    let bbo = v.get("data")?.get("bbo")?.as_array()?;
    if bbo.len() < 2 {
        return None;
    }
    let bid: f64 = bbo[0].get("px")?.as_str()?.parse().ok()?;
    let ask: f64 = bbo[1].get("px")?.as_str()?.parse().ok()?;
    if bid > 0.0 && ask > bid {
        Some(0.5 * (bid + ask))
    } else {
        None
    }
}

/// 旧口径 HL 基差估计（(bulk - ref) / ref）。实盘路径已改用 `RefBasisGuardTracker`。
#[allow(dead_code)]
pub struct BasisTracker {
    tau_secs: f64,
    ema_basis_bps: Option<f64>,
    last_update: Option<Instant>,
}

#[allow(dead_code)]
impl BasisTracker {
    pub fn new(tau_secs: f64) -> Self {
        Self {
            tau_secs: tau_secs.max(5.0),
            ema_basis_bps: None,
            last_update: None,
        }
    }

    pub fn update(
        &mut self,
        bulk_mid: f64,
        hl_sample: Option<HlBboSample>,
        now: Instant,
    ) -> RefBasisState {
        let Some(sample) = hl_sample else {
            return RefBasisState::default();
        };
        // 若 HL 慢参考源超过 10 秒未更新，标记不健康但不误触发交易熔断
        if now.saturating_duration_since(sample.recv_at) > Duration::from_secs(10)
            || sample.mid_px <= 0.0
        {
            return RefBasisState::default();
        }

        let raw_basis_bps = ((bulk_mid - sample.mid_px) / sample.mid_px) * 10_000.0;
        let ema = match (self.ema_basis_bps, self.last_update) {
            (Some(prev), Some(prev_t)) => {
                let dt = now.saturating_duration_since(prev_t).as_secs_f64().max(0.001);
                let alpha = 1.0 - (-dt / self.tau_secs).exp();
                prev + alpha * (raw_basis_bps - prev)
            }
            _ => raw_basis_bps,
        };
        self.ema_basis_bps = Some(ema);
        self.last_update = Some(now);

        RefBasisState {
            ref_mid: Some(sample.mid_px),
            raw_basis_bps,
            ema_basis_bps: ema,
            residual_bps: raw_basis_bps - ema,
            healthy: true,
        }
    }
}
