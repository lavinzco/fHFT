use crate::auth::arcus_sign::{ArcusSigner, Side, TimeInForce};
use crate::config::{AppConfig, Credentials, NetworkEnv};
use crate::protocol::{
    ws_ack_id_matches, BboContents, CancelOrderBody, MarketInfo, MarketsResponse, PlaceOrderBody,
    ScheduleCancelBody, ServerTimeResponse, WsPostEnvelope, WsSignedRequest,
};
use anyhow::{anyhow, bail, Context, Result};
use futures_util::{SinkExt, StreamExt};
use rust_decimal::{Decimal, RoundingStrategy};
use serde_json::{json, Value};
use std::fs::{self, OpenOptions};
use std::io::Write;
use std::path::Path;
use std::str::FromStr;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use tokio::time::timeout;
use tokio_tungstenite::connect_async;
use tokio_tungstenite::tungstenite::Message;
use tracing::{error, info, warn};

fn now_ns() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("system clock before UNIX_EPOCH")
        .as_nanos() as u64
}

fn append_jsonl(path: &Path, entry: &Value) -> Result<()> {
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)?;
    }
    let mut f = OpenOptions::new().create(true).append(true).open(path)?;
    writeln!(f, "{}", serde_json::to_string(entry)?)?;
    Ok(())
}

async fn fetch_time_and_markets(
    client: &reqwest::Client,
    env: NetworkEnv,
) -> Result<(ServerTimeResponse, Vec<MarketInfo>)> {
    let base = env.rest_base();
    let t0 = Instant::now();
    let time_resp: ServerTimeResponse = client
        .get(format!("{base}/v1/time"))
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    let time_rtt_ms = t0.elapsed().as_secs_f64() * 1000.0;
    let local_ns = now_ns();
    let clock_diff_ms = (local_ns as i128 - time_resp.time_ns as i128) as f64 / 1_000_000.0;
    info!(
        env = env.as_str(),
        rtt_ms = format!("{time_rtt_ms:.2}"),
        clock_diff_ms = format!("{clock_diff_ms:+.2}"),
        "GET /v1/time ok"
    );

    let t1 = Instant::now();
    let mkts: MarketsResponse = client
        .get(format!("{base}/v1/markets"))
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    info!(
        count = mkts.markets.len(),
        rtt_ms = format!("{:.2}", t1.elapsed().as_secs_f64() * 1000.0),
        "GET /v1/markets ok"
    );
    Ok((time_resp, mkts.markets))
}

/// 1. --dry-run：只读校验 /v1/time、/v1/markets、/v1/rateLimit 与本地 Ed25519 签名自检
pub async fn run_dry_run(env: NetworkEnv, cfg: &AppConfig) -> Result<()> {
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(10))
        .build()?;
    let (_server_time, markets) = fetch_time_and_markets(&client, env).await?;

    for target in &cfg.markets {
        match markets
            .iter()
            .find(|m| m.market_display_name == target.symbol || m.market_id == target.market_id)
        {
            Some(m) => {
                let bound_warn = m.is_upper_in_expansion_zone.unwrap_or(false)
                    || m.is_lower_in_expansion_zone.unwrap_or(false);
                info!(
                    symbol = %m.market_display_name,
                    market_id = m.market_id,
                    status = %m.status,
                    tick_size = %m.tick_size,
                    step_size = %m.step_size,
                    mark_price = ?m.mark_price,
                    is_outside_rth = ?m.is_outside_rth,
                    lower_bound = ?m.lower_trading_bound,
                    upper_bound = ?m.upper_trading_bound,
                    in_expansion_zone = bound_warn,
                    "target market spec"
                );
                if m.market_id != target.market_id {
                    warn!(
                        symbol = %m.market_display_name,
                        cfg_id = target.market_id,
                        live_id = m.market_id,
                        "marketId mismatch between TOML and environment (normal on testnet vs mainnet)"
                    );
                }
            }
            None => warn!(symbol = %target.symbol, "target market NOT found on {}", env.as_str()),
        }
    }

    if let Some(creds) = Credentials::try_from_env() {
        let signer = ArcusSigner::from_hex(&creds.api_secret, &creds.address, creds.account_index)?;
        let derived_pub = signer.public_key_hex();
        if !derived_pub.eq_ignore_ascii_case(&creds.api_key) {
            bail!(
                "ARCUS_API_KEY does not match public key derived from ARCUS_API_SECRET (derived={derived_pub})"
            );
        }
        info!(
            address = %signer.address_lower(),
            account_index = creds.account_index,
            "Ed25519 keypair check passed"
        );

        let rl_url = format!(
            "{}/v1/rateLimit?address={}&accountIndex={}",
            env.rest_base(),
            creds.address,
            creds.account_index
        );
        let rl_resp = client.get(&rl_url).send().await?;
        let status = rl_resp.status();
        let body: Value = rl_resp.json().await.unwrap_or_else(|_| json!({}));
        info!(status = %status, rate_limit = %body, "GET /v1/rateLimit");
    } else {
        info!("ARCUS_* credentials not set; skipped /v1/rateLimit & keypair verification");
    }

    info!("dry-run completed with ZERO write operations");
    Ok(())
}

/// 计算安全探针价与量：买一下方 4%，且高于 lowerTradingBound + 2 ticks，名义金额 ~$10
fn compute_safe_probe_order(
    mkt: &MarketInfo,
    ref_bid: Decimal,
    target_notional: Decimal,
) -> Result<(Decimal, Decimal)> {
    let pct_96 = Decimal::from_str("0.96")?;
    let raw_px = ref_bid * pct_96;
    let ticks = (raw_px / mkt.tick_size).round_dp_with_strategy(0, RoundingStrategy::ToZero);
    let mut px = (ticks * mkt.tick_size).normalize();

    if let Some(lb) = mkt.lower_trading_bound {
        let floor_px = (lb + mkt.tick_size * Decimal::from(2)).normalize();
        if px < floor_px {
            if floor_px >= ref_bid {
                bail!(
                    "lowerTradingBound ({lb}) is too close to ref_bid ({ref_bid}); aborting probe to avoid crossing/expansion zone"
                );
            }
            px = floor_px;
        }
    }
    if px >= ref_bid {
        bail!("computed probe price {px} >= ref_bid {ref_bid}");
    }

    // 数量按 0.0001（stepSize=1e-7 的整数倍）向上取整
    let qty_unit = Decimal::from_str("0.0001")?;
    let min_notional = mkt.min_order_notional.unwrap_or(Decimal::from(5));
    let notional = target_notional.max(min_notional + Decimal::from(1));
    let raw_qty = notional / px;
    let qty_steps = (raw_qty / qty_unit).round_dp_with_strategy(0, RoundingStrategy::AwayFromZero);
    let mut qty = (qty_steps * qty_unit).normalize();
    if let Some(min_sz) = mkt.min_order_size {
        if qty < min_sz {
            qty = min_sz.normalize();
        }
    }
    // 校验 tickSize / stepSize 精确整除
    ArcusSigner::scale_exact(px, mkt.tick_size)?;
    ArcusSigner::scale_exact(qty, mkt.step_size)?;
    Ok((px, qty))
}

/// Longest calendar month, in epoch microseconds.
///
/// Arcus mainnet rejects a nearer `goodTilTime` with
/// `400 InvalidField: "goodTilTime must be at least one month in the future"`.
/// Thirty-one days covers a 30-day month and a calendar-month add, whose
/// normalized result is never more than 31 days ahead.
const PROBE_GTT_ONE_MONTH_US: u64 = 31 * 24 * 60 * 60 * 1_000_000;

/// Host clock versus the exchange clock, plus the delay before validation.
/// The probe stamps `goodTilTime` from the local clock. A host that is behind
/// the exchange fails the one-month check if the offset is exact. One hour is
/// above NTP skew and request latency, and it does not add another month.
const PROBE_GTT_SKEW_MARGIN_US: u64 = 60 * 60 * 1_000_000;

/// `goodTilTime` for a probe order, as epoch microseconds.
///
/// The previous probe offset was `+600_000_000` µs (10 minutes). Testnet
/// accepted it; mainnet does not. Only the probe path uses this helper.
fn probe_good_til_time_us(now_ns: u64) -> Result<u64> {
    let now_us = now_ns / 1_000;
    now_us
        .checked_add(PROBE_GTT_ONE_MONTH_US + PROBE_GTT_SKEW_MARGIN_US)
        .ok_or_else(|| anyhow!("probe goodTilTime overflow"))
}

/// Mainnet rejects a nearer scheduleCancel `time` with
/// `400 InvalidField: "time must be at least 5000 ms in the future"`.
/// `time` is an absolute epoch-microsecond deadline. The accepted window
/// is 5 seconds through 5 minutes, inclusive.
#[cfg(test)]
const PROBE_ARM_MIN_LEAD_US: u64 = 5_000 * 1_000;

/// Host clock versus the exchange clock, plus the delay before validation.
/// The probe stamps `time` from the local clock. A host that is behind the
/// exchange fails the 5000 ms check if the lead is exactly 5 seconds.
/// One second is above NTP skew and the arm request's travel time, and it
/// does not push a 60-second lead near the 5-minute maximum.
#[cfg(test)]
const PROBE_ARM_SKEW_MARGIN_US: u64 = 1_000 * 1_000;

/// Lead used when arming the probe's dead man's switch, in epoch microseconds.
///
/// Arcus documents a typical refresh of now + 60s, inside the 5s–5min window.
/// The probe disarms immediately after the arm ack; 60s leaves that disarm
/// time to land before the switch fires (auto-fires are capped at 10 per UTC
/// day). 60s is above the 5000 ms floor plus the skew margin.
const PROBE_ARM_LEAD_US: u64 = 60 * 1_000_000;

/// Upper bound from the scheduleCancel spec, in epoch microseconds.
#[cfg(test)]
const PROBE_ARM_MAX_LEAD_US: u64 = 5 * 60 * 1_000_000;

/// `time` for a probe scheduleCancel arm, as epoch microseconds.
///
/// The previous stamp was `(now_ns / 1_000_000) + 60_000`: epoch milliseconds
/// plus 60 seconds. Mainnet reads `time` as epoch microseconds, so that value
/// is in 1970 and fails the 5000 ms check. Only the probe path uses this helper.
fn probe_schedule_cancel_time_us(now_ns: u64) -> Result<u64> {
    let now_us = now_ns / 1_000;
    now_us
        .checked_add(PROBE_ARM_LEAD_US)
        .ok_or_else(|| anyhow!("probe scheduleCancel time overflow"))
}

/// 2. --probe-rtt：在买一下方 4% 用 ~$10 跑 10 轮 ALO place -> cancel + 1 次 scheduleCancel 武装/解除闭环
pub async fn run_probe_rtt(
    env: NetworkEnv,
    cfg: &AppConfig,
    symbol: &str,
    rounds: usize,
    cancel_by_client_id: bool,
    test_schedule_cancel: bool,
) -> Result<()> {
    let creds = Credentials::from_env()?;
    let signer = ArcusSigner::from_hex(&creds.api_secret, &creds.address, creds.account_index)?;
    if !signer.public_key_hex().eq_ignore_ascii_case(&creds.api_key) {
        bail!("ARCUS_API_KEY mismatch with ARCUS_API_SECRET");
    }

    let raw_log_path = cfg
        .runtime
        .log_dir
        .join(format!("probe_raw_{}.jsonl", env.as_str()));
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(10))
        .build()?;
    let (_t, markets) = fetch_time_and_markets(&client, env).await?;
    let mkt = markets
        .iter()
        .find(|m| m.market_display_name.eq_ignore_ascii_case(symbol))
        .ok_or_else(|| anyhow!("symbol {symbol} not found in /v1/markets on {}", env.as_str()))?
        .clone();

    if mkt.status != "ONLINE" {
        bail!(
            "market {} status is {}, refusing probe",
            mkt.market_display_name,
            mkt.status
        );
    }
    if mkt.is_upper_in_expansion_zone.unwrap_or(false)
        || mkt.is_lower_in_expansion_zone.unwrap_or(false)
    {
        bail!(
            "market {} is in ExpansionZone, refusing probe",
            mkt.market_display_name
        );
    }

    let (mut ws, _) = connect_async(env.ws_url())
        .await
        .with_context(|| format!("failed to connect WS {}", env.ws_url()))?;
    info!(
        url = env.ws_url(),
        market = %mkt.market_display_name,
        market_id = mkt.market_id,
        "WS connected"
    );

    // 同步订阅 bbo + orders + userFills + marketAttributes，采集真实 Schema
    let subs = vec![
        json!({"type": "subscribe", "channel": "bbo", "id": mkt.market_display_name}),
        json!({"type": "subscribe", "channel": "orders", "id": creds.address, "nRecentClosed": 5}),
        json!({"type": "subscribe", "channel": "userFills", "id": creds.address, "nFills": 5}),
        json!({"type": "subscribe", "channel": "marketAttributes"}),
    ];
    for sub in subs {
        ws.send(Message::Text(sub.to_string())).await?;
    }

    // 等待首帧 BBO（最多 5s，若非盘中无盘口则回退 markPrice）
    let mut best_bid: Option<Decimal> = None;
    let deadline = Instant::now() + Duration::from_secs(5);
    while Instant::now() < deadline {
        match timeout(Duration::from_millis(500), ws.next()).await {
            Ok(Some(Ok(Message::Text(txt)))) => {
                if let Ok(v) = serde_json::from_str::<Value>(&txt) {
                    append_jsonl(
                        &raw_log_path,
                        &json!({"dir": "in", "ts_ns": now_ns(), "msg": v}),
                    )?;
                    if v.get("channel").and_then(Value::as_str) == Some("bbo") {
                        if let Some(c) = v.get("contents") {
                            if let Ok(bbo) = serde_json::from_value::<BboContents>(c.clone()) {
                                if let Some(bid) = bbo.best_bid {
                                    best_bid = Some(bid.price);
                                    break;
                                }
                            }
                        }
                    }
                }
            }
            _ => continue,
        }
    }

    let ref_bid = best_bid
        .or(mkt.mark_price)
        .or(mkt.oracle_price)
        .ok_or_else(|| anyhow!("no bestBid, markPrice, or oraclePrice available"))?;
    let (probe_px, probe_qty) = compute_safe_probe_order(&mkt, ref_bid, Decimal::from(10))?;
    info!(
        ref_bid = %ref_bid,
        probe_px = %probe_px,
        probe_qty = %probe_qty,
        notional = %(probe_px * probe_qty).round_dp(2),
        cancel_by_client_id,
        "computed safe probe order"
    );

    let mut place_rtts_ms = Vec::with_capacity(rounds);
    let mut cancel_rtts_ms = Vec::with_capacity(rounds);

    async fn send_and_wait_ack(
        ws: &mut tokio_tungstenite::WebSocketStream<
            tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>,
        >,
        raw_log_path: &Path,
        req_id: u64,
        out_json: String,
    ) -> Result<(Value, f64)> {
        append_jsonl(
            raw_log_path,
            &json!({"dir": "out", "ts_ns": now_ns(), "req_id": req_id, "msg": serde_json::from_str::<Value>(&out_json)?}),
        )?;
        let t0 = Instant::now();
        ws.send(Message::Text(out_json)).await?;

        let wait_deadline = Instant::now() + Duration::from_secs(10);
        while Instant::now() < wait_deadline {
            let remaining = wait_deadline.saturating_duration_since(Instant::now());
            match timeout(remaining, ws.next()).await {
                Ok(Some(Ok(Message::Text(txt)))) => {
                    let v: Value = serde_json::from_str(&txt)?;
                    append_jsonl(
                        raw_log_path,
                        &json!({"dir": "in", "ts_ns": now_ns(), "msg": v}),
                    )?;
                    if ws_ack_id_matches(&v, req_id) && v.get("channel").is_none() {
                        return Ok((v, t0.elapsed().as_secs_f64() * 1000.0));
                    }
                }
                Ok(Some(Ok(Message::Ping(p)))) => {
                    ws.send(Message::Pong(p)).await?;
                }
                Ok(Some(Err(e))) => return Err(e.into()),
                Ok(None) => bail!("WS closed while waiting for ack {req_id}"),
                Err(_) => bail!("timeout waiting for WS ack {req_id}"),
                _ => {}
            }
        }
        bail!("timeout waiting for WS ack {req_id}")
    }

    // Unique JSON-integer ids. String labels ("p-1", "c-1", "sc-arm") are
    // rejected on type "get"/"post", and each place/cancel/scheduleCancel
    // needs its own id so acks cannot cross-match.
    let mut next_req_id: u64 = 1;

    for i in 1..=rounds {
        let ts_ns = now_ns();
        let good_til_us = probe_good_til_time_us(ts_ns)?;
        let cid = format!("probe-{:x}-{i}", ts_ns & 0xffff_ffff);
        let place_req_id = next_req_id;
        next_req_id += 1;

        let sign_payload = signer.build_place_payload(
            mkt.market_id,
            probe_px,
            probe_qty,
            mkt.tick_size,
            mkt.step_size,
            Side::Buy,
            TimeInForce::Alo,
            false,
            good_til_us,
            Some(&cid),
            ts_ns,
        )?;
        let (_canon, sig) = signer.sign_scheme1(&sign_payload)?;

        let body = PlaceOrderBody {
            address: creds.address.clone(),
            account_index: creds.account_index,
            market_id: mkt.market_id,
            order_side: "BUY",
            order_type: "LIMIT",
            quantity: probe_qty.normalize().to_string(),
            price: probe_px.normalize().to_string(),
            time_in_force: "ALO",
            good_til_time: good_til_us.to_string(),
            timestamp: ts_ns,
            reduce_only: Some(false),
            client_id: Some(cid.clone()),
        };

        let env_msg = WsPostEnvelope {
            msg_type: "post",
            id: place_req_id,
            request: WsSignedRequest {
                action: "placeOrder",
                payload: body,
                api_key: creds.api_key.clone(),
                timestamp: ts_ns.to_string(),
                signature: sig,
            },
        };

        let (place_ack, place_rtt) = send_and_wait_ack(
            &mut ws,
            &raw_log_path,
            place_req_id,
            serde_json::to_string(&env_msg)?,
        )
        .await?;
        let place_status = place_ack.get("status").and_then(Value::as_u64).unwrap_or(0);
        if place_status != 202 {
            error!(
                round = i,
                raw_ack = %place_ack,
                "placeOrder failed; aborting immediately"
            );
            bail!("placeOrder round {i} returned status {place_status}: {place_ack}");
        }
        let order_id = place_ack
            .pointer("/result/orderId")
            .and_then(Value::as_str)
            .map(str::to_owned);
        place_rtts_ms.push(place_rtt);

        // 立即撤单
        let cancel_ts_ns = now_ns();
        let cancel_req_id = next_req_id;
        next_req_id += 1;
        let (cancel_sign, cancel_body) = if cancel_by_client_id {
            let sp = signer.build_cancel_payload(mkt.market_id, None, Some(&cid), cancel_ts_ns)?;
            let cb = CancelOrderBody {
                address: creds.address.clone(),
                account_index: creds.account_index,
                market_id: mkt.market_id,
                kind: "clientId",
                order_id: None,
                client_id: Some(cid.clone()),
                timestamp: cancel_ts_ns,
            };
            (sp, cb)
        } else {
            let oid = order_id
                .clone()
                .ok_or_else(|| anyhow!("placeOrder ack missing /result/orderId: {place_ack}"))?;
            let sp = signer.build_cancel_payload(mkt.market_id, Some(&oid), None, cancel_ts_ns)?;
            let cb = CancelOrderBody {
                address: creds.address.clone(),
                account_index: creds.account_index,
                market_id: mkt.market_id,
                kind: "orderId",
                order_id: Some(oid),
                client_id: None,
                timestamp: cancel_ts_ns,
            };
            (sp, cb)
        };
        let (_cc, csig) = signer.sign_scheme1(&cancel_sign)?;
        let c_env = WsPostEnvelope {
            msg_type: "post",
            id: cancel_req_id,
            request: WsSignedRequest {
                action: "cancelOrder",
                payload: cancel_body,
                api_key: creds.api_key.clone(),
                timestamp: cancel_ts_ns.to_string(),
                signature: csig,
            },
        };
        let (cancel_ack, cancel_rtt) = send_and_wait_ack(
            &mut ws,
            &raw_log_path,
            cancel_req_id,
            serde_json::to_string(&c_env)?,
        )
        .await?;
        let cancel_status = cancel_ack.get("status").and_then(Value::as_u64).unwrap_or(0);
        if cancel_status != 202 && cancel_status != 200 {
            error!(
                round = i,
                raw_ack = %cancel_ack,
                "cancelOrder failed; aborting immediately"
            );
            bail!("cancelOrder round {i} returned status {cancel_status}: {cancel_ack}");
        }
        cancel_rtts_ms.push(cancel_rtt);
        info!(
            round = i,
            order_id = ?order_id,
            place_rtt_ms = format!("{place_rtt:.2}"),
            cancel_rtt_ms = format!("{cancel_rtt:.2}"),
            "probe round ok"
        );
        tokio::time::sleep(Duration::from_millis(150)).await;
    }

    // scheduleCancel 武装（epoch µs，now+60s，满足 ≥5s 且 ≤5min）后强制解除
    // （防消耗每日 10 次触发额度）
    if test_schedule_cancel {
        let arm_ts = now_ns();
        let arm_time_us = probe_schedule_cancel_time_us(arm_ts)?;
        let arm_body = ScheduleCancelBody {
            address: creds.address.clone(),
            account_index: creds.account_index,
            time: Some(arm_time_us),
        };
        let arm_val = serde_json::to_value(&arm_body)?;
        let (_pre, arm_sig) = signer.sign_scheme2(arm_ts, "scheduleCancel", Some(&arm_val))?;
        let arm_req_id = next_req_id;
        next_req_id += 1;
        let arm_env = WsPostEnvelope {
            msg_type: "post",
            id: arm_req_id,
            request: WsSignedRequest {
                action: "scheduleCancel",
                payload: arm_body,
                api_key: creds.api_key.clone(),
                timestamp: arm_ts.to_string(),
                signature: arm_sig,
            },
        };
        let arm_res = send_and_wait_ack(
            &mut ws,
            &raw_log_path,
            arm_req_id,
            serde_json::to_string(&arm_env)?,
        )
        .await;
        match &arm_res {
            Ok((ack, rtt)) => {
                info!(rtt_ms = format!("{rtt:.2}"), ack = %ack, "scheduleCancel arm ack")
            }
            Err(e) => warn!(err = %e, "scheduleCancel arm error (will still send disarm)"),
        }

        // 无论武装回包如何，无条件发送 time: null 解除
        let disarm_ts = now_ns();
        let disarm_body = ScheduleCancelBody {
            address: creds.address.clone(),
            account_index: creds.account_index,
            time: None,
        };
        let disarm_val = serde_json::to_value(&disarm_body)?;
        let (_pre2, disarm_sig) =
            signer.sign_scheme2(disarm_ts, "scheduleCancel", Some(&disarm_val))?;
        let disarm_req_id = next_req_id;
        let disarm_env = WsPostEnvelope {
            msg_type: "post",
            id: disarm_req_id,
            request: WsSignedRequest {
                action: "scheduleCancel",
                payload: disarm_body,
                api_key: creds.api_key.clone(),
                timestamp: disarm_ts.to_string(),
                signature: disarm_sig,
            },
        };
        let (disarm_ack, disarm_rtt) = send_and_wait_ack(
            &mut ws,
            &raw_log_path,
            disarm_req_id,
            serde_json::to_string(&disarm_env)?,
        )
        .await?;
        info!(rtt_ms = format!("{disarm_rtt:.2}"), ack = %disarm_ack, "scheduleCancel disarm ack");
    }

    print_rtt_summary("placeOrder", &mut place_rtts_ms);
    print_rtt_summary("cancelOrder", &mut cancel_rtts_ms);
    info!(
        raw_log = %raw_log_path.display(),
        "probe-rtt complete; inspect raw jsonl for exact schemas"
    );
    Ok(())
}

fn print_rtt_summary(label: &str, samples: &mut [f64]) {
    if samples.is_empty() {
        return;
    }
    samples.sort_by(|a, b| a.total_cmp(b));
    let n = samples.len();
    let p50 = samples[n / 2];
    let p95_idx = (((n - 1) as f64) * 0.95).round() as usize;
    let p95 = samples[p95_idx.min(n - 1)];
    let max = samples[n - 1];
    info!(
        op = label,
        n,
        min_ms = format!("{:.2}", samples[0]),
        p50_ms = format!("{p50:.2}"),
        p95_ms = format!("{p95:.2}"),
        max_ms = format!("{max:.2}"),
        "RTT summary"
    );
}

#[cfg(test)]
mod tests {
    use super::{
        probe_good_til_time_us, probe_schedule_cancel_time_us, PROBE_ARM_LEAD_US,
        PROBE_ARM_MAX_LEAD_US, PROBE_ARM_MIN_LEAD_US, PROBE_ARM_SKEW_MARGIN_US,
        PROBE_GTT_ONE_MONTH_US, PROBE_GTT_SKEW_MARGIN_US,
    };

    /// The offset mainnet rejected on 2026-12-05.
    const REJECTED_TEN_MINUTE_OFFSET_US: u64 = 600_000_000;

    #[test]
    fn probe_good_til_time_is_one_month_plus_skew_margin() {
        let now_ns = 1_796_442_252_334_467_019_u64;
        let now_us = now_ns / 1_000;
        let gtt = probe_good_til_time_us(now_ns).unwrap();

        assert_eq!(
            gtt,
            now_us + PROBE_GTT_ONE_MONTH_US + PROBE_GTT_SKEW_MARGIN_US
        );
        assert!(gtt >= now_us + PROBE_GTT_ONE_MONTH_US);
        assert!(gtt - (now_us + PROBE_GTT_ONE_MONTH_US) >= PROBE_GTT_SKEW_MARGIN_US);

        let ten_minute = now_us + REJECTED_TEN_MINUTE_OFFSET_US;
        assert!(ten_minute < now_us + PROBE_GTT_ONE_MONTH_US);
        assert!(gtt > ten_minute);
    }

    #[test]
    fn probe_gtt_floor_is_a_full_month_and_the_margin_stays_small() {
        assert_eq!(PROBE_GTT_ONE_MONTH_US, 31 * 24 * 60 * 60 * 1_000_000);
        assert!(PROBE_GTT_ONE_MONTH_US > 30 * 24 * 60 * 60 * 1_000_000);
        assert!(PROBE_GTT_SKEW_MARGIN_US >= 60 * 60 * 1_000_000);
        assert!(PROBE_GTT_SKEW_MARGIN_US < 24 * 60 * 60 * 1_000_000);
        assert!(REJECTED_TEN_MINUTE_OFFSET_US < PROBE_GTT_ONE_MONTH_US);
    }

    #[test]
    fn microsecond_truncation_does_not_drop_below_the_month_floor() {
        let now_ns = 1_700_000_000_000_000_999_u64;
        let gtt = probe_good_til_time_us(now_ns).unwrap();
        let truncated_us = now_ns / 1_000;
        assert_eq!(
            gtt - truncated_us,
            PROBE_GTT_ONE_MONTH_US + PROBE_GTT_SKEW_MARGIN_US
        );
        let lead_from_truncated_ns = gtt.saturating_mul(1_000) - truncated_us.saturating_mul(1_000);
        assert!(lead_from_truncated_ns / 1_000 >= PROBE_GTT_ONE_MONTH_US);
    }

    /// The stamp mainnet rejected on 2026-12-05: epoch milliseconds + 60s.
    fn rejected_arm_time_ms(now_ns: u64) -> u64 {
        (now_ns / 1_000_000) + 60_000
    }

    #[test]
    fn probe_schedule_cancel_time_clears_five_second_floor_plus_skew_margin() {
        let now_ns = 1_796_442_252_334_467_019_u64;
        let now_us = now_ns / 1_000;
        let arm = probe_schedule_cancel_time_us(now_ns).unwrap();

        assert_eq!(arm, now_us + PROBE_ARM_LEAD_US);
        assert!(arm >= now_us + PROBE_ARM_MIN_LEAD_US);
        assert!(arm - (now_us + PROBE_ARM_MIN_LEAD_US) >= PROBE_ARM_SKEW_MARGIN_US);
        assert!(arm - now_us <= PROBE_ARM_MAX_LEAD_US);

        let rejected = rejected_arm_time_ms(now_ns);
        assert!(rejected < now_us + PROBE_ARM_MIN_LEAD_US);
        assert!(arm > rejected);
    }

    #[test]
    fn probe_arm_lead_covers_the_floor_and_skew_margin_inside_five_minutes() {
        assert_eq!(PROBE_ARM_MIN_LEAD_US, 5_000 * 1_000);
        assert!(PROBE_ARM_SKEW_MARGIN_US >= 1_000 * 1_000);
        assert!(PROBE_ARM_SKEW_MARGIN_US < PROBE_ARM_MIN_LEAD_US);
        assert!(PROBE_ARM_LEAD_US >= PROBE_ARM_MIN_LEAD_US + PROBE_ARM_SKEW_MARGIN_US);
        assert!(PROBE_ARM_LEAD_US <= PROBE_ARM_MAX_LEAD_US);
        assert_eq!(PROBE_ARM_MAX_LEAD_US, 5 * 60 * 1_000_000);
        // +60_000 on a millisecond clock is not 60s of microseconds.
        assert!(60_000 < PROBE_ARM_MIN_LEAD_US);
    }

    #[test]
    fn arm_microsecond_truncation_does_not_drop_below_the_five_second_floor() {
        let now_ns = 1_700_000_000_000_000_999_u64;
        let arm = probe_schedule_cancel_time_us(now_ns).unwrap();
        let truncated_us = now_ns / 1_000;
        assert_eq!(arm - truncated_us, PROBE_ARM_LEAD_US);
        let lead_from_truncated_ns = arm.saturating_mul(1_000) - truncated_us.saturating_mul(1_000);
        assert!(lead_from_truncated_ns / 1_000 >= PROBE_ARM_MIN_LEAD_US);
        assert!(lead_from_truncated_ns / 1_000 - PROBE_ARM_MIN_LEAD_US >= PROBE_ARM_SKEW_MARGIN_US);
    }
}
