use anyhow::{anyhow, Context, Result};
use futures_util::{SinkExt, StreamExt};
use hdrhistogram::Histogram;
use reqwest::Client;
use serde_json::{json, Value};
use std::env;
use std::time::{Duration, Instant};
use tokio_tungstenite::{connect_async, tungstenite::Message};
use tracing::{info, warn};

const REST_BASE: &str = "https://mainnet-api1.bulk.trade/api/v1";
const WS_URL: &str = "wss://mainnet-ws1.bulk.trade";
const SYMBOLS: [&str; 3] = ["BTC-USD", "ETH-USD", "SOL-USD"];

// 硬性风控红线
const MAX_PROBE_NOTIONAL_USD: f64 = 50.0;
const SAFE_BID_OFFSET_PCT: f64 = 0.08; // 低于盘口 8%，防止被动成交

#[derive(Debug)]
struct ProbeConfig {
    dry_run: bool,
    live_confirmed: bool,
    account_pubkey: Option<String>,
    private_key_b58: Option<String>,
    rounds: usize,
}

impl ProbeConfig {
    fn from_env() -> Self {
        let dry_run = env::var("DRY_RUN")
            .map(|v| v.to_lowercase() != "false")
            .unwrap_or(true);
        let live_confirmed = env::var("CONFIRM_LIVE_PROBE")
            .map(|v| v == "YES_I_UNDERSTAND")
            .unwrap_or(false);
        let account_pubkey = env::var("BULK_ACCOUNT_PUBKEY").ok();
        let private_key_b58 = env::var("BULK_PRIVATE_KEY").ok();
        let rounds = env::var("PROBE_ROUNDS")
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(30);

        Self {
            dry_run,
            live_confirmed,
            account_pubkey,
            private_key_b58,
            rounds,
        }
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter("info")
        .init();

    let cfg = ProbeConfig::from_env();
    info!(
        dry_run = cfg.dry_run,
        live_confirmed = cfg.live_confirmed,
        rounds = cfg.rounds,
        "启动 BULK 基础探针 (密钥仅从进程环境变量读取，不落盘不打印)"
    );

    let http = Client::builder()
        .tcp_nodelay(true)
        .timeout(Duration::from_secs(10))
        .build()?;

    // 1. 拉取 exchangeInfo，核实合约精度与费率元数据
    let bids = probe_exchange_info_and_bbo(&http).await?;

    // 2. 若提供了公钥，查询账户实际费率与状态（无签名公开接口）
    if let Some(ref pubkey) = cfg.account_pubkey {
        probe_account_info(&http, pubkey).await?;
    } else {
        info!("未设置 BULK_ACCOUNT_PUBKEY，跳过 /account 实际费率档位查询");
    }

    // 3. 测绘 WS 行情建连与 l2book 推送频率
    probe_ws_market_data().await?;

    // 4. 实盘 Post-Only 挂撤 E2E 延迟与 Rate Limit 探测（双重授权门控）
    if cfg.dry_run || !cfg.live_confirmed {
        info!("当前处于 DRY_RUN / 未双重授权模式，跳过实盘挂撤探针。");
        return Ok(());
    }

    let priv_key = cfg
        .private_key_b58
        .as_deref()
        .ok_or_else(|| anyhow!("实盘探针需要环境变量 BULK_PRIVATE_KEY"))?;

    probe_live_post_only_latency(&http, priv_key, &bids, cfg.rounds).await?;
    Ok(())
}

/// 1. 核实 exchangeInfo 与当前盘口买一价
async fn probe_exchange_info_and_bbo(http: &Client) -> Result<Vec<(String, f64)>> {
    let t0 = Instant::now();
    let resp = http.get(format!("{REST_BASE}/exchangeInfo")).send().await?;
    let rtt_ms = t0.elapsed().as_secs_f64() * 1000.0;
    log_rate_limit_headers("GET /exchangeInfo", resp.headers());

    let info_json: Value = resp.json().await?;
    info!(rtt_ms = format!("{rtt_ms:.2}"), "exchangeInfo 拉取完成");

    // 兼容数组或对象字段结构，提取目标 3 个标的元数据
    for sym in SYMBOLS {
        if let Some(meta) = find_symbol_meta(&info_json, sym) {
            info!(symbol = sym, meta = %meta, "合约元数据");
        } else {
            warn!(symbol = sym, "exchangeInfo 中未直接匹配到该符号，请核对返回字段名");
        }
    }

    let mut bbo_bids = Vec::new();
    for sym in SYMBOLS {
        let t1 = Instant::now();
        let r = http
            .get(format!("{REST_BASE}/ticker/{sym}"))
            .send()
            .await?;
        let ms = t1.elapsed().as_secs_f64() * 1000.0;
        let status = r.status();
        let raw = r.text().await?;
        let v: Value = serde_json::from_str(&raw).unwrap_or(Value::Null);
        let ref_px = extract_price(&v).unwrap_or(0.0);
        let rtt_ms = format!("{ms:.2}");
        if ref_px == 0.0 {
            let preview: String = raw.chars().take(300).collect();
            warn!(
                symbol = sym,
                status = %status,
                rtt_ms,
                body = %preview,
                "Ticker 未匹配到价格字段，打印原始响应"
            );
        } else {
            info!(symbol = sym, ref_px, rtt_ms, "Ticker 快照");
        }
        bbo_bids.push((sym.to_string(), ref_px));
    }

    Ok(bbo_bids)
}

/// 2. 公开无签名查询账户费率档位
async fn probe_account_info(http: &Client, pubkey: &str) -> Result<()> {
    let body = json!({
        "type": "fullAccount",
        "user": pubkey
    });
    let t0 = Instant::now();
    let resp = http
        .post(format!("{REST_BASE}/account"))
        .json(&body)
        .send()
        .await?;
    let ms = t0.elapsed().as_secs_f64() * 1000.0;
    log_rate_limit_headers("POST /account", resp.headers());

    let val: Value = resp.json().await?;
    // 只记录 feeTiers。不打印账户公钥、请求体或任何密钥。
    let fee_tiers = fee_tiers_from_account(&val);
    info!(
        rtt_ms = format!("{ms:.2}"),
        fee_tiers = %fee_tiers,
        "账户费率核实完成"
    );
    Ok(())
}

/// 读取账户费率档。线上 `/account` 对外是数组 `[{fullAccount:{feeTiers}}]`，
/// 所以先试 `/0/fullAccount/feeTiers`，再试 `/fullAccount/feeTiers` 和 `/feeTiers`。
/// 不读取顶层 `feeTier` / `makerFee` / `takerFee`。
fn fee_tiers_from_account(val: &Value) -> Value {
    const POINTERS: [&str; 3] = [
        "/0/fullAccount/feeTiers",
        "/fullAccount/feeTiers",
        "/feeTiers",
    ];
    for ptr in POINTERS {
        if let Some(found) = val.pointer(ptr) {
            return found.clone();
        }
    }
    Value::Null
}

/// 3. WS 建连，采样 l2 快照、增量盘口与成交（最多 50 条文本帧或 10 秒）
async fn probe_ws_market_data() -> Result<()> {
    let t0 = Instant::now();
    let (mut ws, _) = connect_async(WS_URL).await.context("WS 建连失败")?;
    let conn_ms = t0.elapsed().as_secs_f64() * 1000.0;
    info!(conn_ms = format!("{conn_ms:.2}"), "WS 生产端点建连成功");

    // 线网枚举是 l2Snapshot / l2Delta。`l2book` 与 `l2-deltas` 会被拒，连接随后无帧。
    let sub = json!({
        "method": "subscribe",
        "subscription": [
            { "type": "l2Snapshot", "symbol": "BTC-USD" },
            { "type": "l2Delta", "symbol": "BTC-USD" },
            { "type": "l2Delta", "symbol": "ETH-USD" },
            { "type": "l2Delta", "symbol": "SOL-USD" },
            { "type": "trades", "symbol": "BTC-USD" }
        ]
    });
    ws.send(Message::Text(sub.to_string())).await?;

    let mut received = 0usize;
    let mut l2book = 0usize;
    let mut l2_deltas = 0usize;
    let mut trades = 0usize;
    let mut other = 0usize;
    let mut last_ts = Instant::now();
    let mut hist = Histogram::<u64>::new(3)?;
    let window = Duration::from_secs(10);
    let started = Instant::now();

    while received < 50 {
        let left = window.saturating_sub(started.elapsed());
        if left.is_zero() {
            break;
        }
        let wait = left.min(Duration::from_secs(3));
        match tokio::time::timeout(wait, ws.next()).await {
            Ok(Some(Ok(Message::Text(txt)))) => {
                if received < 3 {
                    let preview: String = txt.chars().take(250).collect();
                    info!(sample = received, frame = %preview, "WS 原始帧样本");
                }
                match ws_frame_bucket(&txt) {
                    "l2book" => l2book += 1,
                    "l2-deltas" => l2_deltas += 1,
                    "trades" => trades += 1,
                    _ => other += 1,
                }
                let gap_us = last_ts.elapsed().as_micros() as u64;
                last_ts = Instant::now();
                if received > 0 {
                    let _ = hist.record(gap_us);
                }
                received += 1;
            }
            Ok(Some(Ok(Message::Ping(p)))) => {
                ws.send(Message::Pong(p)).await?;
            }
            Ok(Some(Ok(Message::Close(frame)))) => {
                warn!(frame = ?frame, "WS 连接关闭");
                break;
            }
            Ok(Some(Ok(_))) => {}
            Ok(Some(Err(err))) => {
                warn!(error = %err, "WS 读取失败");
                break;
            }
            Ok(None) => break,
            Err(_) => {
                if wait < Duration::from_secs(3) {
                    break;
                }
                warn!("3s 内无新 WS 消息，结束采样");
                break;
            }
        }
    }

    info!(
        samples = received,
        l2book,
        l2_deltas,
        trades,
        other,
        p50_gap_ms = format!("{:.2}", hist.value_at_quantile(0.50) as f64 / 1000.0),
        p95_gap_ms = format!("{:.2}", hist.value_at_quantile(0.95) as f64 / 1000.0),
        "WS 行情采样完成"
    );
    Ok(())
}

/// 4. 实盘远端 Post-Only 挂撤延迟探针（使用 bulk-keychain 签名）
async fn probe_live_post_only_latency(
    http: &Client,
    priv_key_b58: &str,
    bids: &[(String, f64)],
    rounds: usize,
) -> Result<()> {
    // bulk-keychain 0.1.35: Signer::new 的第二个参数是 SignatureDomain（Mainnet = 1），
    // 没有 Network。挂单/撤单走 Signer::sign，返回可直接 POST /order 的信封。
    let keypair = bulk_keychain::Keypair::from_base58(priv_key_b58)
        .map_err(|e| anyhow!("Keypair 解析失败: {e:?}"))?;
    let mut signer = bulk_keychain::Signer::new(keypair, bulk_keychain::SignatureDomain::Mainnet);

    let mut place_hist = Histogram::<u64>::new(3)?;
    let mut cancel_hist = Histogram::<u64>::new(3)?;

    for (sym, ref_px) in bids {
        if *ref_px <= 0.0 {
            warn!(symbol = sym, "参考价无效，跳过实盘挂撤探针");
            continue;
        }

        // 远端安全买价（下浮 8%，粗略取整；实跑前按 exchangeInfo tick_size 对齐）
        let safe_px = ((*ref_px) * (1.0 - SAFE_BID_OFFSET_PCT)).floor();
        // 单笔名义严格 <= MAX_PROBE_NOTIONAL_USD (例如取 $25)
        let target_notional = 25.0_f64.min(MAX_PROBE_NOTIONAL_USD);
        let sz = ((target_notional / safe_px) * 10000.0).ceil() / 10000.0;

        info!(symbol = sym, safe_px, sz, rounds, "开始远端 Post-Only 挂撤延迟采样");

        for i in 0..rounds {
            // --- A. 挂单 (Post-Only / ALO) ---
            let order = bulk_keychain::Order::limit(
                sym.as_str(),
                true,
                safe_px,
                sz,
                bulk_keychain::TimeInForce::Alo,
            );
            let signed_place = signer
                .sign(order.into(), None)
                .map_err(|e| anyhow!("挂单签名失败: {e:?}"))?;

            let t_place = Instant::now();
            let resp = http
                .post(format!("{REST_BASE}/order"))
                .json(&signed_place)
                .send()
                .await?;
            let place_us = t_place.elapsed().as_micros() as u64;
            let status = resp.status();
            if i == 0 {
                log_rate_limit_headers("POST /order (place)", resp.headers());
            }

            if status.as_u16() == 408 {
                warn!(symbol = sym, round = i, "HTTP 408 超时，需通过账户流对账后再继续");
                continue;
            }

            let body: Value = resp.json().await?;
            // 严格检查 response.data.statuses
            let oid = extract_order_id(&body);
            let _ = place_hist.record(place_us);

            // --- B. 立即撤单 ---
            // Cancel::new 需要 32 字节 Hash。响应里的 oid 正常就是该 base58；
            // 若 oid 存在但不是 Hash，则用签名器预计算的同一订单号撤单。
            let cancel_id = oid
                .as_deref()
                .and_then(|id| bulk_keychain::Hash::from_base58(id).ok())
                .or_else(|| {
                    oid.as_ref().and_then(|_| {
                        signed_place
                            .order_id
                            .as_deref()
                            .and_then(|id| bulk_keychain::Hash::from_base58(id).ok())
                    })
                });
            if let Some(order_id) = cancel_id {
                let cancel = bulk_keychain::Cancel::new(sym.as_str(), order_id);
                let signed_cancel = signer
                    .sign(cancel.into(), None)
                    .map_err(|e| anyhow!("撤单签名失败: {e:?}"))?;

                let t_cancel = Instant::now();
                let c_resp = http
                    .post(format!("{REST_BASE}/order"))
                    .json(&signed_cancel)
                    .send()
                    .await?;
                let cancel_us = t_cancel.elapsed().as_micros() as u64;
                let _ = cancel_hist.record(cancel_us);
                let _c_body: Value = c_resp.json().await?;
            } else {
                warn!(symbol = sym, round = i, resp = %body, "挂单未返回有效 oid，检查 statuses");
            }

            // 保护性间隔，避免探针阶段触发封禁
            tokio::time::sleep(Duration::from_millis(250)).await;
        }
    }

    info!(
        place_p50_ms = format!("{:.2}", place_hist.value_at_quantile(0.50) as f64 / 1000.0),
        place_p95_ms = format!("{:.2}", place_hist.value_at_quantile(0.95) as f64 / 1000.0),
        cancel_p50_ms = format!("{:.2}", cancel_hist.value_at_quantile(0.50) as f64 / 1000.0),
        cancel_p95_ms = format!("{:.2}", cancel_hist.value_at_quantile(0.95) as f64 / 1000.0),
        "BULK 远端 Post-Only 挂撤 E2E 延迟测绘完成"
    );
    Ok(())
}

fn extract_price(v: &serde_json::Value) -> Option<f64> {
    let candidates = [
        "/bid",
        "/bestBid",
        "/bidPx",
        "/markPrice",
        "/markPx",
        "/lastPrice",
        "/lastPx",
        "/midPx",
        "/data/bid",
        "/data/markPrice",
        "/data/markPx",
        "/data/lastPrice",
        "/data/lastPx",
    ];
    for ptr in candidates {
        if let Some(val) = v.pointer(ptr) {
            if let Some(n) = val.as_f64().or_else(|| val.as_str().and_then(|s| s.parse().ok())) {
                if n > 0.0 {
                    return Some(n);
                }
            }
        }
    }
    None
}

fn ws_frame_bucket(frame: &str) -> &'static str {
    let Ok(v) = serde_json::from_str::<Value>(frame) else {
        return "other";
    };
    let raw = v
        .get("type")
        .or_else(|| v.get("channel"))
        .or_else(|| v.get("topic"))
        .and_then(|x| x.as_str())
        .unwrap_or("");
    let head = raw
        .split(['.', ' '])
        .next()
        .unwrap_or("")
        .to_ascii_lowercase();
    match head.as_str() {
        "l2book" | "l2snapshot" => "l2book",
        "l2-deltas" | "l2deltas" | "l2delta" | "l2-delta" => "l2-deltas",
        "trades" => "trades",
        _ => "other",
    }
}

fn find_symbol_meta<'a>(info: &'a Value, sym: &str) -> Option<&'a Value> {
    if let Some(arr) = info.as_array() {
        return arr.iter().find(|x| x["symbol"].as_str() == Some(sym));
    }
    if let Some(arr) = info.get("symbols").and_then(|v| v.as_array()) {
        return arr.iter().find(|x| x["symbol"].as_str() == Some(sym));
    }
    None
}

fn extract_order_id(body: &Value) -> Option<String> {
    let statuses = body
        .pointer("/response/data/statuses")
        .or_else(|| body.pointer("/data/statuses"))?
        .as_array()?;
    let first = statuses.first()?;
    first
        .pointer("/resting/oid")
        .or_else(|| first.pointer("/working/oid"))
        .or_else(|| first.pointer("/oid"))
        .and_then(|v| {
            v.as_str()
                .map(String::from)
                .or_else(|| v.as_u64().map(|n| n.to_string()))
        })
}

fn log_rate_limit_headers(tag: &str, headers: &reqwest::header::HeaderMap) {
    for (k, v) in headers {
        let name = k.as_str().to_lowercase();
        if name.contains("rate") || name.contains("limit") || name.contains("retry") {
            info!(endpoint = tag, header = %name, value = ?v, "Rate Limit 响应头");
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use bulk_keychain::{Keypair, Order, SignatureDomain, Signer, TimeInForce};

    #[test]
    fn extract_order_id_reads_documented_and_legacy_statuses() {
        let documented = json!({
            "status": "ok",
            "response": {
                "type": "order",
                "data": {
                    "statuses": [{
                        "resting": { "oid": "Fpa3oVuL3UzjNANAMZZdmrn6D1Zhk83GmBuJpuAWG51F" }
                    }]
                }
            }
        });
        assert_eq!(
            extract_order_id(&documented).as_deref(),
            Some("Fpa3oVuL3UzjNANAMZZdmrn6D1Zhk83GmBuJpuAWG51F")
        );

        let legacy = json!({
            "data": { "statuses": [{ "resting": { "oid": 42 } }] }
        });
        assert_eq!(extract_order_id(&legacy).as_deref(), Some("42"));

        let working = json!({
            "response": {
                "data": {
                    "statuses": [{ "working": { "oid": "still-open" } }]
                }
            }
        });
        assert_eq!(extract_order_id(&working).as_deref(), Some("still-open"));

        let rejected = json!({
            "status": "error",
            "response": {
                "data": {
                    "statuses": [{ "error": { "message": "bad signature" } }]
                }
            }
        });
        assert!(extract_order_id(&rejected).is_none());
    }

    #[test]
    fn extract_price_reads_numeric_mark_before_last() {
        let ticker = json!({
            "symbol": "BTC-USD",
            "lastPrice": 48255.81,
            "markPrice": 48201.135
        });
        assert_eq!(extract_price(&ticker), Some(48201.135));

        let nested = json!({"data": {"lastPrice": "1495.634"}});
        assert_eq!(extract_price(&nested), Some(1495.634));

        let missing = json!({"symbol": "SOL-USD", "bid": 0.0});
        assert_eq!(extract_price(&missing), None);
    }

    #[test]
    fn ws_frame_bucket_counts_book_deltas_trades_and_other() {
        assert_eq!(
            ws_frame_bucket(r#"{"type":"l2Snapshot","topic":"l2snapshot.BTC-USD"}"#),
            "l2book"
        );
        assert_eq!(
            ws_frame_bucket(r#"{"type":"l2Delta","topic":"l2delta.ETH-USD"}"#),
            "l2-deltas"
        );
        assert_eq!(ws_frame_bucket(r#"{"type":"trades"}"#), "trades");
        assert_eq!(
            ws_frame_bucket(r#"{"type":"subscriptionResponse"}"#),
            "other"
        );
        assert_eq!(ws_frame_bucket("not-json"), "other");
    }

    #[test]
    fn sign_post_only_then_cancel_uses_keychain_envelope() {
        let mut signer = Signer::new(Keypair::generate(), SignatureDomain::Mainnet);
        assert_eq!(signer.signature_domain(), SignatureDomain::Mainnet);

        let order = Order::limit("BTC-USD", true, 100.0, 0.01, TimeInForce::Alo);
        let signed = signer.sign(order.into(), None).expect("sign place");
        let value = serde_json::to_value(&signed).expect("place json");
        assert_eq!(value["actions"][0]["l"]["c"], "BTC-USD");
        assert_eq!(value["actions"][0]["l"]["b"], true);
        assert_eq!(value["actions"][0]["l"]["tif"], "ALO");
        assert!(value.get("order_id").is_none());

        let oid = signed.order_id.expect("predicted order id");
        let hash = bulk_keychain::Hash::from_base58(&oid).expect("oid is a 32-byte hash");
        let signed_cancel = signer
            .sign(bulk_keychain::Cancel::new("BTC-USD", hash).into(), None)
            .expect("sign cancel");
        let cancel_json = serde_json::to_value(&signed_cancel).expect("cancel json");
        assert_eq!(cancel_json["actions"][0]["cx"]["c"], "BTC-USD");
        assert_eq!(cancel_json["actions"][0]["cx"]["oid"], oid);
        assert_ne!(signed.nonce, signed_cancel.nonce);
    }

    #[test]
    fn fee_tiers_reads_full_account_pointers_not_legacy_fields() {
        let array = json!([{
            "fullAccount": {
                "feeTiers": [{ "tier": 0, "maker": "0.0001", "taker": "0.00035" }],
                "feeTier": "legacy",
                "makerFee": 9,
                "takerFee": 9
            },
            "feeTiers": [{ "tier": "wrong-level" }],
            "user": "must-not-be-selected"
        }]);
        assert_eq!(
            fee_tiers_from_account(&array),
            json!([{ "tier": 0, "maker": "0.0001", "taker": "0.00035" }])
        );

        let object = json!({
            "fullAccount": { "feeTiers": { "maker": 1 } },
            "feeTiers": { "maker": 2 },
            "feeTier": "legacy",
            "makerFee": 3,
            "takerFee": 4,
            "user": "pubkey-must-not-be-logged-here"
        });
        assert_eq!(fee_tiers_from_account(&object), json!({ "maker": 1 }));

        let bare = json!({
            "feeTiers": { "maker": 2 },
            "feeTier": "legacy",
            "makerFee": 3,
            "takerFee": 4
        });
        assert_eq!(fee_tiers_from_account(&bare), json!({ "maker": 2 }));

        let legacy_only = json!({
            "feeTier": "gold",
            "makerFee": 1,
            "takerFee": 2,
            "user": "secret-pubkey"
        });
        assert!(fee_tiers_from_account(&legacy_only).is_null());
    }
}
