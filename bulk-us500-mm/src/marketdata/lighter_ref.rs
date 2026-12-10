use crate::marketdata::hl_ref::HlBboSample;
use crate::marketdata::orderbook::{from_px_key, to_px_key};
use crate::strategy::quote_engine::{residual_retreat_edges, RefBasisState};
use anyhow::{Context, Result};
use futures_util::{SinkExt, StreamExt};
use reqwest::Client;
use serde_json::{json, Value};
use std::collections::{BTreeMap, VecDeque};
use std::time::{Duration, Instant};
use tokio::sync::watch;
use tokio_tungstenite::{connect_async, tungstenite::Message};

/// 从 Lighter `/api/v1/orderBookDetails` 响应中动态解析目标 symbol 的 active market_id（严禁硬编码）
pub fn parse_lighter_market_id(raw: &Value, target_symbol: &str) -> Result<u64> {
    let list = raw
        .get("order_book_details")
        .and_then(Value::as_array)
        .context("missing order_book_details array in Lighter response")?;

    let entry = list
        .iter()
        .find(|m| {
            let sym_ok = m
                .get("symbol")
                .and_then(Value::as_str)
                .map(|s| s.eq_ignore_ascii_case(target_symbol))
                .unwrap_or(false);
            let status_ok = m
                .get("status")
                .and_then(Value::as_str)
                .map(|s| s.eq_ignore_ascii_case("active"))
                .unwrap_or(true);
            sym_ok && status_ok
        })
        .with_context(|| format!("active Lighter symbol '{}' not found", target_symbol))?;

    entry
        .get("market_id")
        .and_then(Value::as_u64)
        .context("missing numeric market_id in Lighter orderBookDetails")
}

/// 轻量 Lighter 本地订单簿（仅用于提取慢参考中价，带 begin_nonce 断层校验）
#[derive(Debug, Default)]
pub struct LighterRefBook {
    bids: BTreeMap<i64, f64>,
    asks: BTreeMap<i64, f64>,
    last_nonce: Option<i64>,
    initialized: bool,
}

impl LighterRefBook {
    pub fn clear(&mut self) {
        self.bids.clear();
        self.asks.clear();
        self.last_nonce = None;
        self.initialized = false;
    }

    pub fn apply_snapshot(&mut self, ob: &Value) {
        self.bids.clear();
        self.asks.clear();
        Self::apply_side(&mut self.bids, ob.get("bids"), true);
        Self::apply_side(&mut self.asks, ob.get("asks"), true);
        self.last_nonce = parse_i64(ob.get("nonce"));
        self.initialized = self.last_nonce.is_some();
    }

    /// 返回 false 表示发生 begin_nonce 断层或缺失，调用方必须重订快照
    pub fn apply_delta(&mut self, ob: &Value) -> bool {
        if !self.initialized {
            return false;
        }
        let begin_nonce = parse_i64(ob.get("begin_nonce"));
        let next_nonce = parse_i64(ob.get("nonce"));
        let (Some(prev), Some(begin), Some(next)) = (self.last_nonce, begin_nonce, next_nonce) else {
            self.clear();
            return false;
        };
        if begin != prev || next < begin {
            self.clear();
            return false;
        }
        Self::apply_side(&mut self.bids, ob.get("bids"), false);
        Self::apply_side(&mut self.asks, ob.get("asks"), false);
        self.last_nonce = Some(next);
        true
    }

    fn apply_side(side: &mut BTreeMap<i64, f64>, levels: Option<&Value>, is_snapshot: bool) {
        let Some(arr) = levels.and_then(Value::as_array) else {
            return;
        };
        for lvl in arr {
            let px = parse_num(lvl.get("price"));
            let sz = parse_num(lvl.get("size"));
            let (Some(px), Some(sz)) = (px, sz) else {
                continue;
            };
            if px <= 0.0 {
                continue;
            }
            let k = to_px_key(px);
            if sz <= 0.0 {
                if !is_snapshot {
                    side.remove(&k);
                }
            } else {
                side.insert(k, sz);
            }
        }
    }

    pub fn mid_px(&self) -> Option<f64> {
        if !self.initialized {
            return None;
        }
        let (&bid_k, _) = self.bids.iter().next_back()?;
        let (&ask_k, _) = self.asks.iter().next()?;
        if bid_k >= ask_k {
            return None;
        }
        Some(0.5 * (from_px_key(bid_k) + from_px_key(ask_k)))
    }
}

fn parse_num(v: Option<&Value>) -> Option<f64> {
    let v = v?;
    v.as_f64()
        .or_else(|| v.as_str().and_then(|s| s.parse::<f64>().ok()))
}

fn parse_i64(v: Option<&Value>) -> Option<i64> {
    let v = v?;
    v.as_i64()
        .or_else(|| v.as_str().and_then(|s| s.parse::<i64>().ok()))
}

async fn fetch_lighter_market_id(client: &Client, rest_url: &str, symbol: &str) -> Result<u64> {
    let raw: Value = client
        .get(rest_url)
        .header("User-Agent", "bulk-us500-mm/0.1")
        .send()
        .await?
        .json()
        .await?;
    parse_lighter_market_id(&raw, symbol)
}

/// 启动只读 Lighter US500 慢基差参考协程（动态查 market_id，复用 HlBboSample 与既有 BasisTracker）
pub fn spawn_lighter_ref_task(
    rest_details_url: String,
    ws_url: String,
    symbol: String,
) -> watch::Receiver<Option<HlBboSample>> {
    let (tx, rx) = watch::channel(None);

    tokio::spawn(async move {
        let http = match Client::builder().timeout(Duration::from_secs(8)).build() {
            Ok(c) => c,
            Err(e) => {
                tracing::error!(error = %e, "failed to build HTTP client for Lighter ref");
                return;
            }
        };

        let mut book = LighterRefBook::default();
        let mut disconnected_at: Option<Instant> = None;

        loop {
            let market_id = match fetch_lighter_market_id(&http, &rest_details_url, &symbol).await {
                Ok(id) => id,
                Err(e) => {
                    tracing::warn!(
                        error = %e,
                        symbol = %symbol,
                        "Lighter orderBookDetails lookup failed, retrying in 5s"
                    );
                    tokio::time::sleep(Duration::from_secs(5)).await;
                    continue;
                }
            };

            let ob_channel = format!("order_book/{market_id}");
            book.clear();

            match connect_async(&ws_url).await {
                Ok((ws, _)) => {
                    let (mut write, mut read) = ws.split();
                    let sub = json!({
                        "type": "subscribe",
                        "channel": ob_channel
                    });
                    if let Err(e) = write.send(Message::Text(sub.to_string())).await {
                        disconnected_at.get_or_insert_with(Instant::now);
                        tracing::warn!(
                            error = %e,
                            symbol = %symbol,
                            market_id,
                            "Lighter ref WS subscribe send failed; reconnecting"
                        );
                        tokio::time::sleep(Duration::from_secs(2)).await;
                        continue;
                    }
                    if let Some(t_disc) = disconnected_at.take() {
                        tracing::warn!(
                            symbol = %symbol,
                            market_id,
                            reconnect_ms = t_disc.elapsed().as_secs_f64() * 1000.0,
                            "Lighter ref WS reconnected after disconnect"
                        );
                    } else {
                        tracing::info!(
                            symbol = %symbol,
                            market_id,
                            "connected read-only Lighter slow reference feed"
                        );
                    }

                    let mut ping = tokio::time::interval(Duration::from_secs(30));
                    let idle = tokio::time::sleep(Duration::from_secs(45));
                    tokio::pin!(idle);
                    loop {
                        tokio::select! {
                            _ = ping.tick() => {
                                let hb = json!({"type": "ping"});
                                if write.send(Message::Text(hb.to_string())).await.is_err() {
                                    tracing::warn!(
                                        symbol = %symbol,
                                        market_id,
                                        "Lighter ref WS disconnected; reconnecting"
                                    );
                                    break;
                                }
                            }
                            _ = &mut idle => {
                                tracing::warn!(
                                    symbol = %symbol,
                                    market_id,
                                    "Lighter ref WS idle timeout; reconnecting"
                                );
                                break;
                            }
                            msg = read.next() => {
                                idle.as_mut().reset(
                                    tokio::time::Instant::now() + Duration::from_secs(45),
                                );
                                match msg {
                                    Some(Ok(Message::Text(txt))) => {
                                        let Ok(v) = serde_json::from_str::<Value>(&txt) else {
                                            continue;
                                        };
                                        let ty = v.get("type").and_then(Value::as_str).unwrap_or("");
                                        if ty == "ping" {
                                            let pong = json!({"type": "pong"});
                                            if let Err(e) = write.send(Message::Text(pong.to_string())).await {
                                                tracing::warn!(
                                                    error = %e,
                                                    symbol = %symbol,
                                                    market_id,
                                                    "Lighter ref WS app-pong send failed; reconnecting"
                                                );
                                                break;
                                            }
                                            continue;
                                        }
                                        if ty == "subscribed/order_book" {
                                            if let Some(ob) = v.get("order_book") {
                                                book.apply_snapshot(ob);
                                                if let Some(mid) = book.mid_px() {
                                                    let _ = tx.send(Some(HlBboSample {
                                                        mid_px: mid,
                                                        recv_at: Instant::now(),
                                                    }));
                                                }
                                            }
                                        } else if ty == "update/order_book" {
                                            if let Some(ob) = v.get("order_book") {
                                                if !book.apply_delta(ob) {
                                                    tracing::warn!(
                                                        symbol = %symbol,
                                                        market_id,
                                                        "Lighter ref order_book nonce gap; resubscribing"
                                                    );
                                                    book.clear();
                                                    let unsub = json!({"type": "unsubscribe", "channel": ob_channel});
                                                    let resub = json!({"type": "subscribe", "channel": ob_channel});
                                                    if write.send(Message::Text(unsub.to_string())).await.is_err()
                                                        || write.send(Message::Text(resub.to_string())).await.is_err()
                                                    {
                                                        tracing::warn!(
                                                            symbol = %symbol,
                                                            market_id,
                                                            "Lighter ref WS resubscribe send failed; reconnecting"
                                                        );
                                                        break;
                                                    }
                                                    continue;
                                                }
                                                if let Some(mid) = book.mid_px() {
                                                    let _ = tx.send(Some(HlBboSample {
                                                        mid_px: mid,
                                                        recv_at: Instant::now(),
                                                    }));
                                                }
                                            }
                                        }
                                    }
                                    Some(Ok(Message::Ping(p))) => {
                                        if write.send(Message::Pong(p)).await.is_err() {
                                            tracing::warn!(
                                                symbol = %symbol,
                                                market_id,
                                                "Lighter ref WS disconnected; reconnecting"
                                            );
                                            break;
                                        }
                                    }
                                    Some(Err(e)) => {
                                        tracing::warn!(
                                            error = %e,
                                            symbol = %symbol,
                                            market_id,
                                            "Lighter ref WS disconnected; reconnecting"
                                        );
                                        break;
                                    }
                                    None => {
                                        tracing::warn!(
                                            symbol = %symbol,
                                            market_id,
                                            "Lighter ref WS EOF; reconnecting"
                                        );
                                        break;
                                    }
                                    Some(Ok(Message::Close(_))) => {
                                        tracing::warn!(
                                            symbol = %symbol,
                                            market_id,
                                            "Lighter ref WS closed; reconnecting"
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
                    tracing::warn!(
                        error = %e,
                        symbol = %symbol,
                        "Lighter ref WS connect failed; reconnecting"
                    );
                }
            }
            tokio::time::sleep(Duration::from_secs(2)).await;
        }
    });

    rx
}

/// 120s EMA 基差守卫。raw = (ref_mid - bulk_mid) / bulk_mid * 10_000。
/// 预热未满或参考源超过 10s 未更新时 healthy=false，防御清零，不锁死报价。
pub struct RefBasisGuardTracker {
    ema_secs: f64,
    warmup: Duration,
    deadband_bps: f64,
    retreat_trigger_bps: f64,
    retreat_bps: f64,
    first_sample_at: Option<Instant>,
    last_update_at: Option<Instant>,
    ema_basis_bps: Option<f64>,
}

impl RefBasisGuardTracker {
    pub fn new(
        ema_secs: f64,
        warmup: Duration,
        deadband_bps: f64,
        retreat_trigger_bps: f64,
        retreat_bps: f64,
    ) -> Self {
        Self {
            ema_secs: ema_secs.max(1.0),
            warmup,
            deadband_bps,
            retreat_trigger_bps,
            retreat_bps,
            first_sample_at: None,
            last_update_at: None,
            ema_basis_bps: None,
        }
    }

    pub fn update(
        &mut self,
        bulk_mid: f64,
        ref_sample: Option<HlBboSample>,
        now: Instant,
    ) -> RefBasisState {
        let Some(sample) = ref_sample else {
            return RefBasisState::default();
        };
        if !bulk_mid.is_finite()
            || bulk_mid <= 0.0
            || !sample.mid_px.is_finite()
            || sample.mid_px <= 0.0
        {
            return RefBasisState::default();
        }
        // 断流超过 10s：不把冻结价格继续喂进 EMA，直接清掉防御。
        let fresh = now.saturating_duration_since(sample.recv_at) <= Duration::from_secs(10);
        if !fresh {
            return RefBasisState::default();
        }
        let raw_basis_bps = ((sample.mid_px - bulk_mid) / bulk_mid) * 10_000.0;
        let first = *self.first_sample_at.get_or_insert(now);
        let ema = match (self.ema_basis_bps, self.last_update_at) {
            (Some(prev), Some(prev_at)) => {
                let dt = now.saturating_duration_since(prev_at).as_secs_f64();
                let alpha = 1.0 - (-dt / self.ema_secs).exp();
                prev + alpha * (raw_basis_bps - prev)
            }
            _ => raw_basis_bps,
        };
        self.ema_basis_bps = Some(ema);
        self.last_update_at = Some(now);
        let warmed_up = now.saturating_duration_since(first) >= self.warmup;
        RefBasisState {
            ref_mid: Some(sample.mid_px),
            raw_basis_bps,
            ema_basis_bps: ema,
            residual_bps: raw_basis_bps - ema,
            healthy: warmed_up,
        }
    }

    /// 返回 (extra_bid_edge_bps, extra_ask_edge_bps)。
    /// residual > 0：公允偏高，退卖侧；residual < 0：退买侧。
    pub fn residual_retreat_edges(&self, state: &RefBasisState) -> (f64, f64) {
        residual_retreat_edges(
            state,
            self.deadband_bps,
            self.retreat_trigger_bps,
            self.retreat_bps,
        )
    }
}

#[derive(Debug, Clone, Copy)]
struct PxSample {
    mid: f64,
    at: Instant,
}

/// Lighter 双窗口动量门控。慢窗保留 1 帧早于 `now - slow_window` 的前向填充锚点。
/// 价格上冲撤/退卖侧，下冲撤/退买侧。参考样本超过 10s 未更新时状态清零。
pub struct LighterMomentumGuard {
    fast_window: Duration,
    fast_cancel_bps: f64,
    slow_window: Duration,
    slow_retreat_bps: f64,
    slow_retreat_edge_bps: f64,
    slow_cancel_bps: f64,
    cooldown: Duration,
    samples: VecDeque<PxSample>,
    last_bid_cancel: Option<Instant>,
    last_ask_cancel: Option<Instant>,
}

#[derive(Debug, Clone, Copy)]
pub struct LighterMomentumState {
    pub cancel_bid: bool,
    pub cancel_ask: bool,
    pub pause_bid: bool,
    pub pause_ask: bool,
    pub extra_bid_edge_bps: f64,
    pub extra_ask_edge_bps: f64,
    pub fast_move_bps: f64,
    pub slow_move_bps: f64,
    pub bid_cancel_reason: &'static str,
    pub ask_cancel_reason: &'static str,
}

impl Default for LighterMomentumState {
    fn default() -> Self {
        Self {
            cancel_bid: false,
            cancel_ask: false,
            pause_bid: false,
            pause_ask: false,
            extra_bid_edge_bps: 0.0,
            extra_ask_edge_bps: 0.0,
            fast_move_bps: 0.0,
            slow_move_bps: 0.0,
            bid_cancel_reason: "lighter_fast_window",
            ask_cancel_reason: "lighter_fast_window",
        }
    }
}

impl LighterMomentumGuard {
    pub fn new(
        fast_window: Duration,
        fast_cancel_bps: f64,
        slow_window: Duration,
        slow_retreat_bps: f64,
        slow_retreat_edge_bps: f64,
        slow_cancel_bps: f64,
        cooldown: Duration,
    ) -> Self {
        Self {
            fast_window,
            fast_cancel_bps,
            slow_window,
            slow_retreat_bps,
            slow_retreat_edge_bps: slow_retreat_edge_bps.max(0.0),
            slow_cancel_bps,
            cooldown,
            samples: VecDeque::new(),
            last_bid_cancel: None,
            last_ask_cancel: None,
        }
    }

    pub fn mark_cancel(&mut self, is_buy: bool, now: Instant) {
        if is_buy {
            self.last_bid_cancel = Some(now);
        } else {
            self.last_ask_cancel = Some(now);
        }
    }

    /// 喂入最新参考样本（或 None / 超过 10s 的陈旧样本）并返回当前单侧动作。
    pub fn observe(&mut self, sample: Option<HlBboSample>, now: Instant) -> LighterMomentumState {
        let Some(sample) = sample else {
            self.samples.clear();
            return LighterMomentumState::default();
        };
        if !sample.mid_px.is_finite() || sample.mid_px <= 0.0 {
            return LighterMomentumState::default();
        }
        if now.saturating_duration_since(sample.recv_at) > Duration::from_secs(10) {
            self.samples.clear();
            return LighterMomentumState::default();
        }
        self.push(sample.mid_px, sample.recv_at);
        self.trim(now);
        self.evaluate(now)
    }

    fn push(&mut self, mid: f64, at: Instant) {
        if let Some(last) = self.samples.back_mut() {
            if last.at == at {
                last.mid = mid;
                return;
            }
        }
        self.samples.push_back(PxSample { mid, at });
    }

    /// 丢掉多余的过期帧，只留 1 个 `at <= now - slow_window` 的锚点。
    fn trim(&mut self, now: Instant) {
        let cutoff = now.checked_sub(self.slow_window).unwrap_or(now);
        while self.samples.len() >= 2 {
            let second_at = self.samples[1].at;
            if second_at <= cutoff {
                self.samples.pop_front();
            } else {
                break;
            }
        }
    }

    fn window_move_bps(&self, now: Instant, window: Duration) -> f64 {
        let Some(latest) = self.samples.back() else {
            return 0.0;
        };
        if self.samples.len() < 2 || latest.mid <= 0.0 {
            return 0.0;
        }
        let cutoff = now.checked_sub(window).unwrap_or(now);
        let Some(anchor) = self.samples.iter().rev().find(|s| s.at <= cutoff) else {
            return 0.0;
        };
        if anchor.at == latest.at || anchor.mid <= 0.0 {
            return 0.0;
        }
        // 锚点最大年龄上限（默认 3 * window，下限 600ms）：
        // 防止 Lighter 平淡期数秒无推送后推来 1 帧补涨帧，将 4 秒慢漂移误判为 200ms 闪崩快撤单！
        let max_anchor_age = window
            .saturating_mul(3)
            .max(Duration::from_millis(600));
        if now.saturating_duration_since(anchor.at) > max_anchor_age {
            return 0.0;
        }
        ((latest.mid - anchor.mid) / anchor.mid) * 10_000.0
    }

    fn cooled(last: Option<Instant>, now: Instant, cooldown: Duration) -> bool {
        match last {
            None => true,
            Some(t) => now.saturating_duration_since(t) >= cooldown,
        }
    }

    fn evaluate(&self, now: Instant) -> LighterMomentumState {
        let fast = self.window_move_bps(now, self.fast_window);
        let slow = self.window_move_bps(now, self.slow_window);
        let fast_up = fast >= self.fast_cancel_bps;
        let fast_dn = fast <= -self.fast_cancel_bps;
        let slow_up_cancel = slow >= self.slow_cancel_bps;
        let slow_dn_cancel = slow <= -self.slow_cancel_bps;
        let want_cancel_ask = fast_up || slow_up_cancel;
        let want_cancel_bid = fast_dn || slow_dn_cancel;
        let extra_ask = if slow >= self.slow_retreat_bps && !want_cancel_ask {
            self.slow_retreat_edge_bps
        } else {
            0.0
        };
        let extra_bid = if slow <= -self.slow_retreat_bps && !want_cancel_bid {
            self.slow_retreat_edge_bps
        } else {
            0.0
        };
        LighterMomentumState {
            cancel_ask: want_cancel_ask && Self::cooled(self.last_ask_cancel, now, self.cooldown),
            cancel_bid: want_cancel_bid && Self::cooled(self.last_bid_cancel, now, self.cooldown),
            pause_ask: want_cancel_ask,
            pause_bid: want_cancel_bid,
            extra_bid_edge_bps: extra_bid,
            extra_ask_edge_bps: extra_ask,
            fast_move_bps: fast,
            slow_move_bps: slow,
            bid_cancel_reason: if fast_dn {
                "lighter_fast_window"
            } else {
                "lighter_slow_window"
            },
            ask_cancel_reason: if fast_up {
                "lighter_fast_window"
            } else {
                "lighter_slow_window"
            },
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn resolves_active_us500_market_id_dynamically() {
        let raw = json!({
            "order_book_details": [
                {"symbol": "BTC", "market_id": 1, "status": "active"},
                {"symbol": "US500", "market_id": 180, "status": "active"}
            ]
        });
        assert_eq!(parse_lighter_market_id(&raw, "US500").unwrap(), 180);
        assert_eq!(parse_lighter_market_id(&raw, "us500").unwrap(), 180);
        assert!(parse_lighter_market_id(&raw, "UNKNOWN").is_err());
    }

    #[test]
    fn lighter_ref_book_applies_snapshot_delta_and_detects_nonce_gap() {
        let mut ob = LighterRefBook::default();
        ob.apply_snapshot(&json!({
            "nonce": 100,
            "bids": [{"price": "7275.3", "size": "11.41847"}],
            "asks": [{"price": "7276.7", "size": "0.75"}]
        }));
        assert!((ob.mid_px().unwrap() - 7276.0).abs() < 1e-6);

        // 连续 begin_nonce == 100 -> 正常更新
        assert!(ob.apply_delta(&json!({
            "begin_nonce": 100,
            "nonce": 101,
            "bids": [{"price": "7275.4", "size": "0.02"}],
            "asks": []
        })));
        assert!((ob.mid_px().unwrap() - 7276.05).abs() < 1e-6);

        // begin_nonce 跳号 -> 返回 false 触发重订
        assert!(!ob.apply_delta(&json!({
            "begin_nonce": 105,
            "nonce": 106,
            "bids": [],
            "asks": []
        })));
    }

    fn tracker() -> RefBasisGuardTracker {
        RefBasisGuardTracker::new(
            120.0,
            Duration::from_secs(60),
            0.6,
            1.5,
            0.8,
        )
    }

    fn sample(mid: f64, at: Instant) -> HlBboSample {
        HlBboSample { mid_px: mid, recv_at: at }
    }

    #[test]
    fn basis_guard_stays_unhealthy_until_warmup_and_clears_when_stale() {
        let t0 = Instant::now();
        let mut g = tracker();
        let cold = g.update(7350.0, Some(sample(7351.0, t0)), t0);
        assert!(!cold.healthy);
        assert!(cold.raw_basis_bps > 0.0);

        let t_warm = t0 + Duration::from_secs(60);
        let warm = g.update(7350.0, Some(sample(7351.0, t_warm)), t_warm);
        assert!(warm.healthy);

        let stale_at = t_warm + Duration::from_secs(11);
        let cleared = g.update(7350.0, Some(sample(7351.0, t_warm)), stale_at);
        assert!(!cleared.healthy);
        assert_eq!(cleared.residual_bps, 0.0);
        let (bid_e, ask_e) = g.residual_retreat_edges(&cleared);
        assert_eq!((bid_e, ask_e), (0.0, 0.0));
    }

    #[test]
    fn positive_residual_retreats_ask_only_above_trigger() {
        let t0 = Instant::now();
        let mut g = tracker();
        let _ = g.update(7350.0, Some(sample(7350.0, t0)), t0);
        let t_warm = t0 + Duration::from_secs(60);
        let warmed = g.update(7350.0, Some(sample(7350.0, t_warm)), t_warm);
        assert!(warmed.healthy);
        assert!(warmed.residual_bps.abs() < 1e-9);
        // 预热完成后的瞬时跳动：EMA 几乎不动，残差约等于 raw
        let t1 = t_warm + Duration::from_millis(100);
        let jumped = g.update(
            7350.0,
            Some(sample(7350.0 * (1.0 + 2.0 / 10_000.0), t1)),
            t1,
        );
        assert!(jumped.healthy);
        assert!(jumped.residual_bps > 1.5);
        let (bid_e, ask_e) = g.residual_retreat_edges(&jumped);
        assert_eq!(bid_e, 0.0);
        assert!((ask_e - 0.8).abs() < 1e-9);

        let tiny = RefBasisState {
            healthy: true,
            residual_bps: 0.4,
            ..Default::default()
        };
        assert_eq!(g.residual_retreat_edges(&tiny), (0.0, 0.0));

        let down = RefBasisState {
            healthy: true,
            residual_bps: -2.0,
            ..Default::default()
        };
        assert_eq!(g.residual_retreat_edges(&down), (0.8, 0.0));
    }

    fn momentum() -> LighterMomentumGuard {
        LighterMomentumGuard::new(
            Duration::from_millis(200),
            2.0,
            Duration::from_millis(1000),
            2.0,
            1.0,
            3.0,
            Duration::from_millis(1000),
        )
    }

    #[test]
    fn fast_up_move_cancels_ask_only_and_keeps_slow_anchor() {
        let t0 = Instant::now();
        let mut g = momentum();
        let px0 = 7350.0;
        assert!(!g.observe(Some(sample(px0, t0)), t0).cancel_ask);

        // 慢窗内铺点，确认只保留 1 个早于 now-slow 的锚点
        for i in 1..=12 {
            let at = t0 + Duration::from_millis(i * 100);
            let _ = g.observe(Some(sample(px0, at)), at);
        }
        let now = t0 + Duration::from_millis(1200);
        let up = px0 * (1.0 + 2.5 / 10_000.0);
        let state = g.observe(Some(sample(up, now)), now);
        assert!(state.cancel_ask);
        assert!(!state.cancel_bid);
        assert!(state.pause_ask);
        assert!(!state.pause_bid);
        assert_eq!(state.ask_cancel_reason, "lighter_fast_window");

        let cutoff = now - Duration::from_millis(1000);
        let older: Vec<_> = g.samples.iter().filter(|s| s.at <= cutoff).collect();
        assert_eq!(older.len(), 1);

        g.mark_cancel(false, now);
        let again = g.observe(Some(sample(up, now)), now + Duration::from_millis(100));
        assert!(!again.cancel_ask);
        assert!(again.pause_ask);
    }

    #[test]
    fn slow_window_retreats_before_cancel_and_stale_sample_clears() {
        let t0 = Instant::now();
        let mut g = momentum();
        let px0 = 7350.0;
        let up_small = px0 * (1.0 + 2.4 / 10_000.0);
        let _ = g.observe(Some(sample(px0, t0)), t0);
        // 绝大部分跳动发生在快窗之外，最近 200ms 价格持平：只慢窗退边
        let t_drift = t0 + Duration::from_millis(800);
        let _ = g.observe(Some(sample(up_small, t_drift)), t_drift);
        let t_hold = t0 + Duration::from_millis(1000);
        let held = g.observe(Some(sample(up_small, t_hold)), t_hold);
        assert!(!held.cancel_ask, "2.4 bps slow move must not cancel");
        assert!(!held.pause_ask);
        assert!((held.extra_ask_edge_bps - 1.0).abs() < 1e-9);
        assert_eq!(held.extra_bid_edge_bps, 0.0);

        let mut g2 = momentum();
        let up_big = px0 * (1.0 + 3.2 / 10_000.0);
        let t2 = Instant::now();
        let _ = g2.observe(Some(sample(px0, t2)), t2);
        let t_drift2 = t2 + Duration::from_millis(800);
        let _ = g2.observe(Some(sample(up_big, t_drift2)), t_drift2);
        let t_big = t2 + Duration::from_millis(1000);
        let slow_cancel = g2.observe(Some(sample(up_big, t_big)), t_big);
        assert!(slow_cancel.cancel_ask);
        assert!(!slow_cancel.cancel_bid);
        assert_eq!(slow_cancel.ask_cancel_reason, "lighter_slow_window");

        let t_stale = t_big + Duration::from_secs(11);
        let cleared = g2.observe(Some(sample(up_big, t_big)), t_stale);
        assert!(!cleared.cancel_ask);
        assert!(!cleared.pause_ask);
        assert_eq!(cleared.extra_ask_edge_bps, 0.0);
        assert!(g2.samples.is_empty());
    }

    #[test]
    fn fast_down_move_cancels_bid_only() {
        let t0 = Instant::now();
        let mut g = momentum();
        let px0 = 7350.0;
        let _ = g.observe(Some(sample(px0, t0)), t0);
        let t1 = t0 + Duration::from_millis(200);
        let down = px0 * (1.0 - 2.2 / 10_000.0);
        let state = g.observe(Some(sample(down, t1)), t1);
        assert!(state.cancel_bid);
        assert!(!state.cancel_ask);
        assert!(state.pause_bid);
        assert_eq!(state.bid_cancel_reason, "lighter_fast_window");
    }

    #[test]
    fn multi_second_quiet_drift_does_not_misfire_fast_200ms_cancel() {
        let t0 = Instant::now();
        let mut g = momentum();
        let px0 = 7350.0;
        let _ = g.observe(Some(sample(px0, t0)), t0);

        // 1.5s 静默后温和漂移 +2.2 bps：超过快窗锚点年龄上限 (600ms)，不得误发 200ms 紧急撤单，仅走慢窗退边 (+1.0 bps)
        let t_1p5s = t0 + Duration::from_millis(1500);
        let drift_2p2 = px0 * (1.0 + 2.2 / 10_000.0);
        let st_mid = g.observe(Some(sample(drift_2p2, t_1p5s)), t_1p5s);
        assert!(!st_mid.cancel_ask, "1.5s gap must not misfire 200ms fast cancel");
        assert!(!st_mid.pause_ask);
        assert!((st_mid.extra_ask_edge_bps - 1.0).abs() < 1e-9);

        // 4.5s 长静默后补推 +2.3 bps：连慢窗锚点年龄上限 (3000ms) 也已超过，快慢窗均不误撤单（交由 120s EMA 基差处理）
        let mut g2 = momentum();
        let _ = g2.observe(Some(sample(px0, t0)), t0);
        let t_4p5s = t0 + Duration::from_millis(4500);
        let st_long_gap = g2.observe(Some(sample(drift_2p2, t_4p5s)), t_4p5s);
        assert!(!st_long_gap.cancel_ask);
        assert!(!st_long_gap.pause_ask);
        assert_eq!(st_long_gap.extra_ask_edge_bps, 0.0);
    }
}
