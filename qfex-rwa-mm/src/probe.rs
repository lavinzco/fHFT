use crate::auth::{build_auth_message, build_trade_ws_url, generate_nonce, now_unix_secs};
use crate::config::{AppConfig, Credentials, NetworkEnv};
use crate::protocol::{
    build_add_alo_order_msg, build_cancel_all_orders_msg, build_cancel_on_disconnect_msg,
    build_cancel_order_msg, build_mds_subscribe_msg, build_trade_subscribe_msg,
    parse_mds_level2_bbo, parse_refdata_response, parse_trade_ws_event, sanitize_for_schema_log,
    BboSnapshot, RefDataInstrument, TradeWsEvent,
};
use anyhow::{anyhow, bail, Context, Result};
use futures_util::{SinkExt, StreamExt};
use rust_decimal::{Decimal, RoundingStrategy};
use serde_json::{json, Value};
use std::fs::{self, OpenOptions};
use std::io::Write;
use std::path::Path;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use tokio::time::{sleep, timeout};
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::{connect_async, MaybeTlsStream, WebSocketStream};
use tracing::{info, warn};

type WsStream = WebSocketStream<MaybeTlsStream<tokio::net::TcpStream>>;

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("system clock before UNIX_EPOCH")
        .as_millis() as u64
}

fn append_schema_jsonl(path: &Path, tag: &str, payload: &Value) -> Result<()> {
    if let Some(parent) = path.parent() {
        if !parent.as_os_str().is_empty() {
            fs::create_dir_all(parent)?;
        }
    }
    let entry = json!({
        "ts_ms": now_ms(),
        "tag": tag,
        "payload": sanitize_for_schema_log(payload),
    });
    let mut f = OpenOptions::new().create(true).append(true).open(path)?;
    writeln!(f, "{}", serde_json::to_string(&entry)?)?;
    Ok(())
}

#[derive(Debug, Clone)]
pub struct LatencySummary {
    pub n: usize,
    pub min_ms: f64,
    pub p50_ms: f64,
    pub p95_ms: f64,
    pub p99_ms: f64,
    pub max_ms: f64,
}

fn percentile(sorted: &[f64], q: f64) -> f64 {
    let idx = ((sorted.len() - 1) as f64 * q).round() as usize;
    sorted[idx.min(sorted.len() - 1)]
}

pub fn summarize_latencies(samples: &[f64]) -> Option<LatencySummary> {
    if samples.is_empty() {
        return None;
    }
    let mut sorted = samples.to_vec();
    sorted.sort_by(|a, b| a.total_cmp(b));
    Some(LatencySummary {
        n: sorted.len(),
        min_ms: sorted[0],
        p50_ms: percentile(&sorted, 0.50),
        p95_ms: percentile(&sorted, 0.95),
        p99_ms: percentile(&sorted, 0.99),
        max_ms: *sorted.last().unwrap(),
    })
}

/// 计算安全远价 Post-Only (ALO) 买单价格与数量：
/// - 价格：best_bid * far_bid_ratio 向下对齐 tick_size，且高于 min_price + 2 ticks（若有），严格 < best_bid
/// - 数量：满足 max(target_notional / price, min_notional / price, effective_min_qty) 向上对齐 lot_size
pub fn compute_safe_alo_probe_order(
    inst: &RefDataInstrument,
    best_bid: Decimal,
    far_bid_ratio: Decimal,
    target_notional_usd: Decimal,
) -> Result<(Decimal, Decimal)> {
    if best_bid <= Decimal::ZERO {
        bail!("best_bid must be positive, got {best_bid}");
    }
    let raw_px = best_bid * far_bid_ratio;
    let ticks = (raw_px / inst.tick_size).round_dp_with_strategy(0, RoundingStrategy::ToZero);
    let mut px = (ticks * inst.tick_size).normalize();

    if let Some(min_p) = inst.min_price {
        let floor_px = (min_p + inst.tick_size * Decimal::TWO).normalize();
        if px < floor_px {
            let floor_ticks =
                (floor_px / inst.tick_size).round_dp_with_strategy(0, RoundingStrategy::AwayFromZero);
            px = (floor_ticks * inst.tick_size).normalize();
        }
    }

    if px <= Decimal::ZERO || px >= best_bid {
        bail!(
            "computed unsafe probe price {px} for {} (best_bid={best_bid}, min_price={:?})",
            inst.symbol,
            inst.min_price
        );
    }

    let eff_notional = match inst.min_notional {
        Some(mn) if mn > target_notional_usd => mn,
        _ => target_notional_usd,
    };
    let raw_qty = (eff_notional / px).max(inst.effective_min_qty());
    let lots = (raw_qty / inst.lot_size).round_dp_with_strategy(0, RoundingStrategy::AwayFromZero);
    let qty = (lots * inst.lot_size).normalize();

    if qty <= Decimal::ZERO {
        bail!("computed zero probe qty for {}", inst.symbol);
    }
    if let Some(max_q) = inst.max_quantity {
        if qty > max_q {
            bail!("computed probe qty {qty} exceeds max_quantity {max_q}");
        }
    }
    Ok((px, qty))
}

async fn fetch_refdata(
    client: &reqwest::Client,
    env: NetworkEnv,
) -> Result<(Vec<RefDataInstrument>, Value, f64)> {
    let url = format!("{}/refdata", env.rest_base());
    let t0 = Instant::now();
    let raw: Value = client
        .get(&url)
        .send()
        .await
        .with_context(|| format!("GET {url} failed"))?
        .error_for_status()
        .with_context(|| format!("GET {url} returned HTTP error"))?
        .json()
        .await
        .context("failed to decode /refdata JSON")?;
    let rtt_ms = t0.elapsed().as_secs_f64() * 1000.0;
    let instruments = parse_refdata_response(&raw)?;
    Ok((instruments, raw, rtt_ms))
}

async fn send_ws_json(ws: &mut WsStream, msg: &Value) -> Result<()> {
    ws.send(Message::Text(serde_json::to_string(msg)?))
        .await
        .context("failed to send WebSocket text message")
}

async fn recv_ws_json(ws: &mut WsStream, wait: Duration) -> Result<Option<Value>> {
    let deadline = Instant::now() + wait;
    loop {
        let remain = deadline.saturating_duration_since(Instant::now());
        if remain.is_zero() {
            return Ok(None);
        }
        match timeout(remain, ws.next()).await {
            Err(_) => return Ok(None),
            Ok(None) => bail!("WebSocket stream closed by remote peer"),
            Ok(Some(Err(e))) => bail!("WebSocket read error: {e}"),
            Ok(Some(Ok(Message::Ping(payload)))) => {
                ws.send(Message::Pong(payload)).await?;
            }
            Ok(Some(Ok(Message::Pong(_)))) => {}
            Ok(Some(Ok(Message::Close(frame)))) => {
                bail!("WebSocket closed by server: {frame:?}");
            }
            Ok(Some(Ok(Message::Text(txt)))) => match serde_json::from_str::<Value>(&txt) {
                Ok(v) => return Ok(Some(v)),
                Err(e) => {
                    warn!(error = %e, raw = %txt, "non-JSON text frame from QFEX WS");
                }
            },
            Ok(Some(Ok(Message::Binary(_)))) | Ok(Some(Ok(Message::Frame(_)))) => {}
        }
    }
}

async fn fetch_mds_bbo(
    env: NetworkEnv,
    symbol: &str,
    wait: Duration,
    schema_path: &Path,
) -> Result<BboSnapshot> {
    let mds_url = env.mds_ws_url();
    let t0 = Instant::now();
    let (mut ws, _) = timeout(wait, connect_async(&mds_url))
        .await
        .context("MDS WS connect timeout")?
        .with_context(|| format!("failed to connect MDS WS {mds_url}"))?;
    info!(
        url = %mds_url,
        connect_ms = format!("{:.2}", t0.elapsed().as_secs_f64() * 1000.0),
        "connected to QFEX MDS WS"
    );

    let sub = build_mds_subscribe_msg(&["level2"], &[symbol]);
    send_ws_json(&mut ws, &sub).await?;

    let deadline = Instant::now() + wait;
    while Instant::now() < deadline {
        let remain = deadline.saturating_duration_since(Instant::now());
        let Some(msg) = recv_ws_json(&mut ws, remain).await? else {
            break;
        };
        if let Some(bbo) = parse_mds_level2_bbo(&msg, symbol) {
            let _ = append_schema_jsonl(schema_path, "mds_level2_sample", &msg);
            let _ = ws.close(None).await;
            return Ok(bbo);
        }
    }
    bail!("timed out waiting for valid MDS level2 BBO for {symbol}");
}

async fn connect_and_auth_trade_ws(
    env: NetworkEnv,
    creds: &Credentials,
    wait: Duration,
    enable_cod: bool,
    schema_path: &Path,
) -> Result<WsStream> {
    let base_url = env.trade_ws_url();
    let connect_url = build_trade_ws_url(&base_url, &creds.api_key);
    let t0 = Instant::now();
    let (mut ws, _) = timeout(wait, connect_async(&connect_url))
        .await
        .context("Trade WS connect timeout")?
        .with_context(|| format!("failed to connect Trade WS {base_url}"))?;
    info!(
        url = %base_url,
        api_key = %creds.masked_key(),
        connect_ms = format!("{:.2}", t0.elapsed().as_secs_f64() * 1000.0),
        "connected to QFEX Trade WS"
    );

    let nonce = generate_nonce();
    let unix_ts = now_unix_secs();
    let auth_msg = build_auth_message(&creds.api_key, &creds.api_secret, &nonce, unix_ts)?;
    send_ws_json(&mut ws, &auth_msg).await?;
    info!("sent HMAC-SHA256 auth frame");

    if enable_cod {
        let cod_msg = build_cancel_on_disconnect_msg(true);
        send_ws_json(&mut ws, &cod_msg).await?;
        info!("sent cancel_on_disconnect=true");
    }

    let sub_msg = build_trade_subscribe_msg(&["order_responses", "balances", "positions"]);
    send_ws_json(&mut ws, &sub_msg).await?;

    // 等待短暂窗口收集 auth/subscribe/balance/position 首帧并检测是否鉴权失败
    let sync_deadline = Instant::now() + wait.min(Duration::from_secs(4));
    let mut got_balance = false;
    let mut sub_count = 0usize;
    while Instant::now() < sync_deadline {
        let remain = sync_deadline.saturating_duration_since(Instant::now());
        let Some(msg) = recv_ws_json(&mut ws, remain.min(Duration::from_millis(800))).await? else {
            if got_balance || sub_count >= 2 {
                break;
            }
            continue;
        };
        let _ = append_schema_jsonl(schema_path, "trade_ws_init", &msg);
        match parse_trade_ws_event(&msg) {
            TradeWsEvent::Error(err) => {
                bail!("QFEX Trade WS error during auth/init: {} - {}", err.code, err.message);
            }
            TradeWsEvent::Subscribed(ch) => {
                sub_count += 1;
                info!(channel = %ch, "subscribed private channel");
            }
            TradeWsEvent::BalanceResponse(bal) => {
                got_balance = true;
                info!(
                    deposit = ?bal.deposit,
                    realised_pnl = ?bal.realised_pnl,
                    order_margin = ?bal.order_margin,
                    position_margin = ?bal.position_margin,
                    "received balance_response snapshot"
                );
            }
            TradeWsEvent::PositionResponse(pos) => {
                info!(
                    symbol = %pos.symbol,
                    position = %pos.position,
                    margin_alloc = ?pos.margin_alloc,
                    realised_pnl = ?pos.realised_pnl,
                    unrealised_pnl = ?pos.unrealised_pnl,
                    open_orders = ?pos.open_orders,
                    open_quantity = ?pos.open_quantity,
                    "received position_response snapshot"
                );
            }
            TradeWsEvent::OrderResponse(ord) => {
                info!(
                    symbol = ?ord.symbol,
                    order_id = ?ord.order_id,
                    status = %ord.status,
                    price = ?ord.price,
                    quantity = ?ord.quantity,
                    quantity_remaining = ?ord.quantity_remaining,
                    "received initial order_response"
                );
            }
            TradeWsEvent::Authenticated(ok) => {
                info!(authenticated = ok, "received Trade WS auth result");
            }
            TradeWsEvent::ParseWarning(w) => {
                warn!(detail = %w, "Trade WS init parse warning");
            }
            TradeWsEvent::UserOrdersSnapshot(_) | TradeWsEvent::Other => {
                info!(msg = %sanitize_for_schema_log(&msg), "received Trade WS init message");
            }
        }
    }

    Ok(ws)
}

/// Stage 1 Mode 1 (`--dry-run`)：严格零写操作，校验 /refdata 精度与鉴权/权益连通。
pub async fn run_dry_run(env: NetworkEnv, cfg: &AppConfig) -> Result<()> {
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(10))
        .build()?;
    let (instruments, raw_refdata, ref_rtt_ms) = fetch_refdata(&client, env).await?;
    info!(
        env = env.as_str(),
        count = instruments.len(),
        rtt_ms = format!("{ref_rtt_ms:.2}"),
        "GET /refdata ok"
    );

    let schema_path = &cfg.probe.schema_log_path;
    for target in &cfg.markets {
        match instruments
            .iter()
            .find(|i| i.symbol.eq_ignore_ascii_case(&target.symbol))
        {
            Some(inst) => {
                info!(
                    symbol = %inst.symbol,
                    clob_pair_id = ?inst.clob_pair_id,
                    tick_size = %inst.tick_size,
                    lot_size = %inst.lot_size,
                    min_quantity = ?inst.min_quantity,
                    min_notional = ?inst.min_notional,
                    min_price = ?inst.min_price,
                    max_price = ?inst.max_price,
                    underlier_price = ?inst.underlier_price,
                    max_leverage = ?inst.default_max_leverage,
                    supports_alo = inst.supports_alo(),
                    tifs = ?inst.order_time_in_force,
                    lighter_market_id = ?target.lighter_market_id,
                    "target market refdata verified"
                );
                if !inst.supports_alo() {
                    warn!(symbol = %inst.symbol, order_types = ?inst.order_types, "ALO NOT listed in order_types!");
                }
            }
            None => {
                warn!(symbol = %target.symbol, env = env.as_str(), "target market NOT found in /refdata");
            }
        }
    }

    // 仅落盘目标标的的 refdata 样本，保持 schema 日志精简可读
    if let Some(arr) = raw_refdata
        .as_array()
        .or_else(|| raw_refdata.get("data").and_then(Value::as_array))
    {
        for item in arr {
            if let Some(sym) = item.get("symbol").and_then(Value::as_str) {
                if cfg
                    .markets
                    .iter()
                    .any(|m| m.symbol.eq_ignore_ascii_case(sym))
                {
                    let _ = append_schema_jsonl(schema_path, "refdata_target", item);
                }
            }
        }
    }

    if let Some(creds) = Credentials::try_from_env() {
        // 本地签名自检
        let nonce = generate_nonce();
        let ts = now_unix_secs();
        let _ = build_auth_message(&creds.api_key, &creds.api_secret, &nonce, ts)?;
        info!(api_key = %creds.masked_key(), "local HMAC-SHA256 signing self-check passed");

        // 严格只读连接：enable_cod = false，不发送任何写操作
        let mut ws = connect_and_auth_trade_ws(
            env,
            &creds,
            Duration::from_millis(cfg.probe.ws_timeout_ms),
            false,
            schema_path,
        )
        .await?;
        let _ = ws.close(None).await;
    } else {
        info!("QFEX_API_KEY / QFEX_API_SECRET not set; skipped private Trade WS auth & balance check");
    }

    info!("Stage 1 --dry-run completed with ZERO write operations");
    Ok(())
}

/// Stage 1 Mode 2 (`--probe-rtt`)：远价 Post-Only (ALO) 下单 + 立即撤单，实测撮合真实 RTT 并落盘原始 Schema。
pub async fn run_probe_rtt(
    env: NetworkEnv,
    cfg: &AppConfig,
    symbol: &str,
    rounds: usize,
    cancel_by_client_id: bool,
    skip_cod: bool,
) -> Result<()> {
    if rounds == 0 || rounds > 50 {
        bail!("probe_rounds must be in 1..=50, got {rounds}");
    }
    let creds = Credentials::require_from_env()?;
    let schema_path = &cfg.probe.schema_log_path;
    let ws_timeout = Duration::from_millis(cfg.probe.ws_timeout_ms);

    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(10))
        .build()?;
    let (instruments, _, ref_rtt_ms) = fetch_refdata(&client, env).await?;
    let inst = instruments
        .iter()
        .find(|i| i.symbol.eq_ignore_ascii_case(symbol))
        .ok_or_else(|| anyhow!("symbol {symbol} not found in /refdata on {}", env.as_str()))?
        .clone();
    info!(
        symbol = %inst.symbol,
        refdata_rtt_ms = format!("{ref_rtt_ms:.2}"),
        tick_size = %inst.tick_size,
        lot_size = %inst.lot_size,
        supports_alo = inst.supports_alo(),
        "loaded probe target refdata"
    );
    if !inst.supports_alo() {
        bail!("symbol {} does not list ALO in order_types: {:?}", inst.symbol, inst.order_types);
    }

    let bbo = fetch_mds_bbo(env, &inst.symbol, ws_timeout, schema_path).await?;
    info!(
        symbol = %bbo.symbol,
        best_bid = %bbo.best_bid,
        best_bid_qty = %bbo.best_bid_qty,
        best_ask = %bbo.best_ask,
        best_ask_qty = %bbo.best_ask_qty,
        spread_bps = format!("{:.2}", bbo.spread_bps()),
        "fetched live MDS BBO for safe far-off pricing"
    );

    let (probe_px, probe_qty) = compute_safe_alo_probe_order(
        &inst,
        bbo.best_bid,
        cfg.probe.far_bid_ratio,
        cfg.probe.target_notional_usd,
    )?;
    let notional = (probe_px * probe_qty).round_dp(2);
    info!(
        symbol = %inst.symbol,
        side = "BUY",
        order_type = "ALO",
        price = %probe_px,
        quantity = %probe_qty,
        notional_usd = %notional,
        far_bid_ratio = %cfg.probe.far_bid_ratio,
        rounds = rounds,
        "starting Stage 1 far-off ALO RTT probe"
    );

    let enable_cod = cfg.probe.enable_cancel_on_disconnect && !skip_cod;
    let mut ws =
        connect_and_auth_trade_ws(env, &creds, ws_timeout, enable_cod, schema_path).await?;

    let mut place_rtts = Vec::with_capacity(rounds);
    let mut cancel_rtts = Vec::with_capacity(rounds);
    let mut rejects = 0usize;

    for r in 1..=rounds {
        let nonce_full = generate_nonce();
        let short_id = &nonce_full[..8];
        let cid = format!("qfex-p1-r{r:02}-{short_id}");
        let add_msg =
            build_add_alo_order_msg(&inst.symbol, "BUY", probe_px, probe_qty, &cid, false)?;
        let _ = append_schema_jsonl(schema_path, "req_add_order", &add_msg);

        let t_place = Instant::now();
        send_ws_json(&mut ws, &add_msg).await?;

        let mut server_order_id: Option<String> = None;
        let mut place_accepted = false;
        let place_deadline = Instant::now() + ws_timeout;

        while Instant::now() < place_deadline {
            let remain = place_deadline.saturating_duration_since(Instant::now());
            let Some(msg) = recv_ws_json(&mut ws, remain).await? else {
                break;
            };
            let _ = append_schema_jsonl(schema_path, "resp_after_add", &msg);
            match parse_trade_ws_event(&msg) {
                TradeWsEvent::OrderResponse(ord) => {
                    let cid_match = ord.client_order_id.as_deref() == Some(cid.as_str());
                    if !cid_match {
                        continue;
                    }
                    let rtt_ms = t_place.elapsed().as_secs_f64() * 1000.0;
                    let status_up = ord.status.to_ascii_uppercase();
                    if matches!(status_up.as_str(), "ACK" | "NEW" | "OPEN" | "ACCEPTED") {
                        place_rtts.push(rtt_ms);
                        server_order_id = ord.order_id.clone();
                        place_accepted = true;
                        info!(
                            round = r,
                            status = %ord.status,
                            place_rtt_ms = format!("{rtt_ms:.2}"),
                            order_id = ?server_order_id,
                            "ALO add_order ACK"
                        );
                    } else {
                        rejects += 1;
                        warn!(
                            round = r,
                            status = %ord.status,
                            place_rtt_ms = format!("{rtt_ms:.2}"),
                            "ALO add_order not resting (rejected/cancelled)"
                        );
                    }
                    break;
                }
                TradeWsEvent::Error(err) => {
                    rejects += 1;
                    warn!(
                        round = r,
                        code = %err.code,
                        message = %err.message,
                        "add_order returned error"
                    );
                    break;
                }
                _ => {}
            }
        }

        if place_accepted {
            let (cancel_id, use_cid) = if cancel_by_client_id || server_order_id.is_none() {
                (cid.as_str(), true)
            } else {
                (server_order_id.as_deref().unwrap(), false)
            };
            let cancel_msg = build_cancel_order_msg(cancel_id, &inst.symbol, use_cid);
            let _ = append_schema_jsonl(schema_path, "req_cancel_order", &cancel_msg);

            let t_cancel = Instant::now();
            send_ws_json(&mut ws, &cancel_msg).await?;

            let cancel_deadline = Instant::now() + ws_timeout;
            let mut cancelled = false;
            while Instant::now() < cancel_deadline {
                let remain = cancel_deadline.saturating_duration_since(Instant::now());
                let Some(msg) = recv_ws_json(&mut ws, remain).await? else {
                    break;
                };
                let _ = append_schema_jsonl(schema_path, "resp_after_cancel", &msg);
                match parse_trade_ws_event(&msg) {
                    TradeWsEvent::OrderResponse(ord) => {
                        let matched = ord.client_order_id.as_deref() == Some(cid.as_str())
                            || (server_order_id.is_some() && ord.order_id == server_order_id);
                        if !matched {
                            continue;
                        }
                        let status_up = ord.status.to_ascii_uppercase();
                        if status_up.contains("CANCEL") {
                            let rtt_ms = t_cancel.elapsed().as_secs_f64() * 1000.0;
                            cancel_rtts.push(rtt_ms);
                            cancelled = true;
                            info!(
                                round = r,
                                status = %ord.status,
                                cancel_rtt_ms = format!("{rtt_ms:.2}"),
                                by_client_id = use_cid,
                                "cancel_order confirmed"
                            );
                            break;
                        }
                    }
                    TradeWsEvent::Error(err) => {
                        warn!(
                            round = r,
                            code = %err.code,
                            message = %err.message,
                            "cancel_order returned error"
                        );
                        break;
                    }
                    _ => {}
                }
            }
            if !cancelled {
                warn!(round = r, client_order_id = %cid, "cancel_order confirmation timed out");
            }
        } else {
            warn!(round = r, client_order_id = %cid, "place_order did not reach resting ACK");
        }

        if r < rounds && cfg.probe.round_interval_ms > 0 {
            sleep(Duration::from_millis(cfg.probe.round_interval_ms)).await;
        }
    }

    // 兜底全撤，确保零挂单残留
    let cancel_all = build_cancel_all_orders_msg(&inst.symbol);
    let _ = append_schema_jsonl(schema_path, "req_cancel_all", &cancel_all);
    let _ = send_ws_json(&mut ws, &cancel_all).await;
    let _ = recv_ws_json(&mut ws, Duration::from_millis(600)).await;
    let _ = ws.close(None).await;

    info!(
        rounds = rounds,
        rejects = rejects,
        schema_log = %schema_path.display(),
        "=== Stage 1 RTT Probe Summary ==="
    );
    if let Some(p) = summarize_latencies(&place_rtts) {
        info!(
            n = p.n,
            min_ms = format!("{:.2}", p.min_ms),
            p50_ms = format!("{:.2}", p.p50_ms),
            p95_ms = format!("{:.2}", p.p95_ms),
            p99_ms = format!("{:.2}", p.p99_ms),
            max_ms = format!("{:.2}", p.max_ms),
            "placeOrder (ALO) RTT"
        );
    } else {
        warn!("no successful placeOrder RTT samples recorded");
    }

    if let Some(c) = summarize_latencies(&cancel_rtts) {
        let one_way_est = c.p50_ms / 2.0;
        let lighter_plus_cancel = 2.84 + one_way_est;
        let margin_vs_500ms = 500.0 - lighter_plus_cancel;
        let pass_stage2_gate = c.p50_ms < 250.0;
        info!(
            n = c.n,
            min_ms = format!("{:.2}", c.min_ms),
            p50_ms = format!("{:.2}", c.p50_ms),
            p95_ms = format!("{:.2}", c.p95_ms),
            p99_ms = format!("{:.2}", c.p99_ms),
            max_ms = format!("{:.2}", c.max_ms),
            est_cancel_one_way_ms = format!("{:.2}", one_way_est),
            est_total_defense_ms = format!("{:.2}", lighter_plus_cancel),
            margin_vs_500ms_speed_bump_ms = format!("{:.2}", margin_vs_500ms),
            stage2_gate_pass = pass_stage2_gate,
            "cancelOrder RTT & 500ms Speed Bump Margin"
        );
    } else {
        warn!("no successful cancelOrder RTT samples recorded");
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::str::FromStr;

    fn mock_mstr() -> RefDataInstrument {
        RefDataInstrument {
            symbol: "MSTR-USD".to_string(),
            clob_pair_id: Some("10".to_string()),
            tick_size: Decimal::from_str("0.05").unwrap(),
            lot_size: Decimal::from_str("0.01").unwrap(),
            min_quantity: Some(Decimal::from_str("0.05").unwrap()),
            max_quantity: Some(Decimal::from_str("100000").unwrap()),
            min_price: Some(Decimal::from_str("50").unwrap()),
            max_price: Some(Decimal::from_str("500").unwrap()),
            min_notional: Some(Decimal::from_str("10").unwrap()),
            underlier_price: Some(Decimal::from_str("185.00").unwrap()),
            default_max_leverage: Some(Decimal::from_str("20").unwrap()),
            order_types: vec!["LIMIT".into(), "MARKET".into(), "ALO".into()],
            order_time_in_force: vec!["GTC".into(), "IOC".into()],
        }
    }

    #[test]
    fn safe_alo_probe_order_aligns_tick_and_lot() {
        let inst = mock_mstr();
        let (px, qty) = compute_safe_alo_probe_order(
            &inst,
            Decimal::from_str("185.00").unwrap(),
            Decimal::from_str("0.94").unwrap(),
            Decimal::from_str("15").unwrap(),
        )
        .unwrap();
        // 185.00 * 0.94 = 173.90 (aligned to 0.05)
        assert_eq!(px, Decimal::from_str("173.9").unwrap());
        assert!(px < Decimal::from_str("185.00").unwrap());
        // 15 / 173.9 = 0.0862... -> ceil to 0.01 = 0.09
        assert_eq!(qty, Decimal::from_str("0.09").unwrap());
        assert!(px * qty >= Decimal::from_str("15").unwrap());
    }

    #[test]
    fn summarize_latencies_computes_percentiles() {
        let s = summarize_latencies(&[40.0, 10.0, 20.0, 30.0, 50.0]).unwrap();
        assert_eq!(s.n, 5);
        assert_eq!(s.min_ms, 10.0);
        assert_eq!(s.p50_ms, 30.0);
        assert_eq!(s.max_ms, 50.0);
    }
}
