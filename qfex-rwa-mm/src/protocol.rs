use anyhow::{anyhow, bail, Result};
use rust_decimal::prelude::ToPrimitive;
use rust_decimal::Decimal;
use serde_json::{json, Value};
use std::str::FromStr;

/// 从 JSON Value 中宽容解析 Decimal（兼容字符串、整数、浮点数）。
pub fn parse_decimal_value(v: &Value) -> Option<Decimal> {
    match v {
        Value::String(s) => {
            let trimmed = s.trim();
            if trimmed.is_empty() {
                None
            } else {
                Decimal::from_str(trimmed).ok()
            }
        }
        Value::Number(n) => Decimal::from_str(&n.to_string()).ok(),
        _ => None,
    }
}

fn first_decimal(obj: &serde_json::Map<String, Value>, keys: &[&str]) -> Option<Decimal> {
    for k in keys {
        if let Some(v) = obj.get(*k) {
            if let Some(d) = parse_decimal_value(v) {
                return Some(d);
            }
        }
    }
    None
}

fn first_string(obj: &serde_json::Map<String, Value>, keys: &[&str]) -> Option<String> {
    for k in keys {
        if let Some(v) = obj.get(*k) {
            if let Some(s) = v.as_str() {
                let t = s.trim();
                if !t.is_empty() {
                    return Some(t.to_string());
                }
            } else if v.is_number() {
                return Some(v.to_string());
            }
        }
    }
    None
}

#[derive(Debug, Clone)]
pub struct RefDataInstrument {
    pub symbol: String,
    pub clob_pair_id: Option<String>,
    pub tick_size: Decimal,
    pub lot_size: Decimal,
    pub min_quantity: Option<Decimal>,
    pub max_quantity: Option<Decimal>,
    pub min_price: Option<Decimal>,
    pub max_price: Option<Decimal>,
    pub min_notional: Option<Decimal>,
    pub underlier_price: Option<Decimal>,
    pub default_max_leverage: Option<Decimal>,
    pub order_types: Vec<String>,
    pub order_time_in_force: Vec<String>,
}

impl RefDataInstrument {
    pub fn supports_alo(&self) -> bool {
        self.order_types
            .iter()
            .any(|t| t.eq_ignore_ascii_case("ALO"))
    }

    pub fn effective_min_qty(&self) -> Decimal {
        match self.min_quantity {
            Some(q) if q > Decimal::ZERO => q.max(self.lot_size),
            _ => self.lot_size,
        }
    }
}

/// 解析 `GET /refdata` 返回体（兼容顶层数组或 `{"data": [...]}` / `{"instruments": [...]}`）。
pub fn parse_refdata_response(raw: &Value) -> Result<Vec<RefDataInstrument>> {
    let items = if let Some(arr) = raw.as_array() {
        arr
    } else if let Some(obj) = raw.as_object() {
        obj.get("data")
            .or_else(|| obj.get("instruments"))
            .or_else(|| obj.get("symbols"))
            .and_then(Value::as_array)
            .ok_or_else(|| anyhow!("refdata object missing data/instruments/symbols array"))?
    } else {
        bail!("unexpected refdata JSON root type");
    };

    let mut out = Vec::with_capacity(items.len());
    for item in items {
        let Some(obj) = item.as_object() else {
            continue;
        };
        let Some(symbol) = first_string(obj, &["symbol", "name"]) else {
            continue;
        };
        let Some(tick_size) = first_decimal(obj, &["tick_size", "tickSize"]) else {
            continue;
        };
        let Some(lot_size) = first_decimal(obj, &["lot_size", "lotSize", "step_size", "stepSize"])
        else {
            continue;
        };
        if tick_size <= Decimal::ZERO || lot_size <= Decimal::ZERO {
            continue;
        }

        let order_types = obj
            .get("order_types")
            .or_else(|| obj.get("orderTypes"))
            .and_then(Value::as_array)
            .map(|arr| {
                arr.iter()
                    .filter_map(|v| v.as_str().map(|s| s.to_string()))
                    .collect()
            })
            .unwrap_or_default();

        let order_time_in_force = obj
            .get("order_time_in_force")
            .or_else(|| obj.get("orderTimeInForce"))
            .and_then(Value::as_array)
            .map(|arr| {
                arr.iter()
                    .filter_map(|v| v.as_str().map(|s| s.to_string()))
                    .collect()
            })
            .unwrap_or_default();

        out.push(RefDataInstrument {
            symbol,
            clob_pair_id: first_string(obj, &["clobPairId", "clob_pair_id"]),
            tick_size,
            lot_size,
            min_quantity: first_decimal(obj, &["min_quantity", "minQuantity"]),
            max_quantity: first_decimal(obj, &["max_quantity", "maxQuantity"]),
            min_price: first_decimal(obj, &["min_price", "minPrice"]),
            max_price: first_decimal(obj, &["max_price", "maxPrice"]),
            min_notional: first_decimal(obj, &["min_notional", "minNotional"]),
            underlier_price: first_decimal(obj, &["underlier_price", "underlierPrice"]),
            default_max_leverage: first_decimal(
                obj,
                &["default_max_leverage", "defaultMaxLeverage"],
            ),
            order_types,
            order_time_in_force,
        });
    }
    Ok(out)
}

#[derive(Debug, Clone)]
pub struct BboSnapshot {
    pub symbol: String,
    pub best_bid: Decimal,
    pub best_bid_qty: Decimal,
    pub best_ask: Decimal,
    pub best_ask_qty: Decimal,
}

impl BboSnapshot {
    pub fn mid(&self) -> Decimal {
        (self.best_bid + self.best_ask) / Decimal::TWO
    }

    pub fn spread_bps(&self) -> f64 {
        let mid = self.mid();
        if mid <= Decimal::ZERO {
            return 0.0;
        }
        let spread = self.best_ask - self.best_bid;
        (spread / mid).to_f64().unwrap_or(0.0) * 10_000.0
    }
}

fn parse_book_levels(raw: Option<&Value>) -> Vec<(Decimal, Decimal)> {
    let Some(arr) = raw.and_then(Value::as_array) else {
        return Vec::new();
    };
    let mut out = Vec::with_capacity(arr.len());
    for item in arr {
        let (px, sz) = if let Some(obj) = item.as_object() {
            (
                first_decimal(obj, &["price", "px", "p"]),
                first_decimal(obj, &["quantity", "size", "sz", "q"]),
            )
        } else if let Some(pair) = item.as_array() {
            if pair.len() >= 2 {
                (parse_decimal_value(&pair[0]), parse_decimal_value(&pair[1]))
            } else {
                (None, None)
            }
        } else {
            (None, None)
        };
        if let (Some(p), Some(s)) = (px, sz) {
            if p > Decimal::ZERO && s > Decimal::ZERO {
                out.push((p, s));
            }
        }
    }
    out
}

/// 解析 `wss://mds.qfex.com` 推送的 `level2` 快照/增量，提取指定标的 BBO。
pub fn parse_mds_level2_bbo(msg: &Value, expected_symbol: &str) -> Option<BboSnapshot> {
    let snap = parse_mds_level2_any_bbo(msg)?;
    if snap.symbol.eq_ignore_ascii_case(expected_symbol) {
        Some(snap)
    } else {
        None
    }
}

/// 解析任意标的的 `mds.qfex.com` `level2` BBO（供多标的实时行情协程使用）。
pub fn parse_mds_level2_any_bbo(msg: &Value) -> Option<BboSnapshot> {
    let payload = msg
        .get("data")
        .filter(|v| v.is_object())
        .or_else(|| msg.get("level2").filter(|v| v.is_object()))
        .unwrap_or(msg);
    let obj = payload.as_object()?;
    let sym = first_string(obj, &["symbol", "s", "instrument"])
        .or_else(|| msg.as_object().and_then(|m| first_string(m, &["symbol", "s"])))?;

    let bids = parse_book_levels(obj.get("bids").or_else(|| obj.get("bid")));
    let asks = parse_book_levels(obj.get("asks").or_else(|| obj.get("ask")));

    let best_bid = bids.into_iter().max_by_key(|(p, _)| *p)?;
    let best_ask = asks.into_iter().min_by_key(|(p, _)| *p)?;
    if best_bid.0 >= best_ask.0 {
        return None;
    }

    Some(BboSnapshot {
        symbol: sym,
        best_bid: best_bid.0,
        best_bid_qty: best_bid.1,
        best_ask: best_ask.0,
        best_ask_qty: best_ask.1,
    })
}

/// 构造 MDS WS 公共行情订阅消息。
pub fn build_mds_subscribe_msg(channels: &[&str], symbols: &[&str]) -> Value {
    json!({
        "type": "subscribe",
        "channels": channels,
        "symbols": symbols,
    })
}

/// 构造 Trade WS 私有频道订阅消息。
pub fn build_trade_subscribe_msg(channels: &[&str]) -> Value {
    json!({
        "type": "subscribe",
        "params": {
            "channels": channels,
        }
    })
}

/// 构造 Trade WS Cancel-on-Disconnect（死人开关）消息。
pub fn build_cancel_on_disconnect_msg(enabled: bool) -> Value {
    json!({
        "type": "cancel_on_disconnect",
        "params": {
            "cancel_on_disconnect": enabled,
        }
    })
}

/// 构造 Trade WS `add_order`（严格 Post-Only ALO + GTC）请求。
pub fn build_add_alo_order_msg(
    symbol: &str,
    side: &str,
    price: Decimal,
    quantity: Decimal,
    client_order_id: &str,
    reduce_only: bool,
) -> Result<Value> {
    let price_num = serde_json::Number::from_str(&price.normalize().to_string()).or_else(|_| {
        price
            .to_f64()
            .and_then(serde_json::Number::from_f64)
            .ok_or_else(|| anyhow!("cannot convert price {price} to JSON number"))
    })?;
    let qty_num = serde_json::Number::from_str(&quantity.normalize().to_string()).or_else(|_| {
        quantity
            .to_f64()
            .and_then(serde_json::Number::from_f64)
            .ok_or_else(|| anyhow!("cannot convert quantity {quantity} to JSON number"))
    })?;

    Ok(json!({
        "type": "add_order",
        "params": {
            "symbol": symbol,
            "side": side,
            "order_type": "ALO",
            "order_time_in_force": "GTC",
            "quantity": qty_num,
            "price": price_num,
            "client_order_id": client_order_id,
            "reduce_only": reduce_only,
        }
    }))
}

/// 构造 Trade WS `cancel_order` 请求（支持 `client_order_id` 或 `order_id`）。
pub fn build_cancel_order_msg(id: &str, symbol: &str, by_client_order_id: bool) -> Value {
    let id_type = if by_client_order_id {
        "client_order_id"
    } else {
        "order_id"
    };
    json!({
        "type": "cancel_order",
        "params": {
            "order_id": id,
            "symbol": symbol,
            "cancel_order_id_type": id_type,
        }
    })
}

/// 构造 Trade WS `cancel_all_orders` 兜底全撤请求。
pub fn build_cancel_all_orders_msg(symbol: &str) -> Value {
    json!({
        "type": "cancel_all_orders",
        "params": {
            "symbol": symbol,
        }
    })
}

/// 构造 Trade WS `get_user_orders` 查单请求（用于 15s 定时兜底对账）。
pub fn build_get_user_orders_msg(symbol: &str, limit: u32, offset: u32) -> Value {
    json!({
        "type": "get_user_orders",
        "params": {
            "symbol": symbol,
            "limit": limit,
            "offset": offset,
        }
    })
}

#[derive(Debug, Clone)]
pub struct OrderResponseEvent {
    pub order_id: Option<String>,
    pub client_order_id: Option<String>,
    pub symbol: Option<String>,
    pub side: Option<String>,
    pub order_type: Option<String>,
    pub status: String,
    pub price: Option<Decimal>,
    pub quantity: Option<Decimal>,
    pub quantity_remaining: Option<Decimal>,
    pub reduce_only: bool,
    pub trade_id: Option<String>,
    pub rejection_reason: Option<String>,
}

#[derive(Debug, Clone)]
#[allow(dead_code)]
pub struct BalanceResponseEvent {
    pub available_balance: Option<Decimal>,
    pub withdrawable_balance: Option<Decimal>,
    pub deposit: Option<Decimal>,
    pub realised_pnl: Option<Decimal>,
    pub unrealised_pnl: Option<Decimal>,
    pub fees: Option<Decimal>,
    pub net_funding: Option<Decimal>,
    pub order_margin: Option<Decimal>,
    pub position_margin: Option<Decimal>,
}

impl BalanceResponseEvent {
    /// 真实账户权益 = available_balance + order_margin + position_margin
    pub fn total_equity_usd(&self) -> Option<Decimal> {
        let avail = self.available_balance?;
        let om = self.order_margin.unwrap_or(Decimal::ZERO);
        let pm = self.position_margin.unwrap_or(Decimal::ZERO);
        Some(avail + om + pm)
    }
}

#[derive(Debug, Clone)]
#[allow(dead_code)]
pub struct PositionResponseEvent {
    pub symbol: String,
    pub position: Decimal,
    pub average_price: Option<Decimal>,
    pub margin_alloc: Option<Decimal>,
    pub realised_pnl: Option<Decimal>,
    pub unrealised_pnl: Option<Decimal>,
    pub net_funding: Option<Decimal>,
    pub open_orders: Option<u64>,
    pub open_quantity: Option<Decimal>,
}

#[derive(Debug, Clone)]
pub struct ErrorEvent {
    pub code: String,
    pub message: String,
    pub incoming_symbol: Option<String>,
    pub incoming_client_order_id: Option<String>,
}

#[derive(Debug, Clone)]
pub enum TradeWsEvent {
    Authenticated(bool),
    OrderResponse(OrderResponseEvent),
    UserOrdersSnapshot(Vec<OrderResponseEvent>),
    BalanceResponse(BalanceResponseEvent),
    PositionResponse(PositionResponseEvent),
    Subscribed(String),
    Error(ErrorEvent),
    ParseWarning(String),
    Other,
}

fn parse_order_obj(ord: &serde_json::Map<String, Value>) -> OrderResponseEvent {
    let status = first_string(ord, &["status", "order_status"]).unwrap_or_else(|| "UNKNOWN".into());
    let reduce_only = ord
        .get("reduce_only")
        .or_else(|| ord.get("reduceOnly"))
        .and_then(Value::as_bool)
        .unwrap_or(false);
    let trade_id = ord
        .get("trade_id")
        .or_else(|| ord.get("tradeId"))
        .and_then(|v| {
            if v.is_null() {
                None
            } else if let Some(s) = v.as_str() {
                if s.is_empty() {
                    None
                } else {
                    Some(s.to_string())
                }
            } else {
                Some(v.to_string())
            }
        });
    OrderResponseEvent {
        order_id: first_string(ord, &["order_id", "orderId"]),
        client_order_id: first_string(ord, &["client_order_id", "clientOrderId"]),
        symbol: first_string(ord, &["symbol"]),
        side: first_string(ord, &["side"]),
        order_type: first_string(ord, &["type", "order_type", "orderType"]),
        status,
        price: first_decimal(ord, &["price"]),
        quantity: first_decimal(ord, &["quantity"]),
        quantity_remaining: first_decimal(ord, &["quantity_remaining", "quantityRemaining"]),
        reduce_only,
        trade_id,
        rejection_reason: first_string(ord, &["reason", "reject_reason", "message"]),
    }
}

/// 分类解析 QFEX Trade WS 下行 JSON 消息（100% 适配东京 2 实测 Schema）。
pub fn parse_trade_ws_event(msg: &Value) -> TradeWsEvent {
    if let Some(err_obj) = msg
        .get("err")
        .or_else(|| msg.get("error"))
        .and_then(Value::as_object)
    {
        let code =
            first_string(err_obj, &["error_code", "code"]).unwrap_or_else(|| "UNKNOWN".into());
        let message = first_string(err_obj, &["message", "msg"])
            .unwrap_or_else(|| "unknown error".to_string());
        let incoming = err_obj
            .get("incoming_message")
            .and_then(|m| m.get("params"))
            .and_then(Value::as_object);
        let incoming_symbol = incoming.and_then(|p| first_string(p, &["symbol"]));
        let incoming_client_order_id =
            incoming.and_then(|p| first_string(p, &["client_order_id", "order_id"]));
        return TradeWsEvent::Error(ErrorEvent {
            code,
            message,
            incoming_symbol,
            incoming_client_order_id,
        });
    }

    if let Some(auth_ok) = msg.get("authenticated").and_then(Value::as_bool) {
        return TradeWsEvent::Authenticated(auth_ok);
    }

    if let Some(sub) = msg.get("subscribed").and_then(Value::as_str) {
        return TradeWsEvent::Subscribed(sub.to_string());
    }

    if let Some(ord) = msg.get("order_response").and_then(Value::as_object) {
        return TradeWsEvent::OrderResponse(parse_order_obj(ord));
    }

    if let Some(arr) = msg
        .get("user_orders_response")
        .or_else(|| msg.get("orders"))
        .and_then(|v| {
            v.as_array()
                .or_else(|| v.get("orders").and_then(Value::as_array))
        })
    {
        let parsed = arr
            .iter()
            .filter_map(Value::as_object)
            .map(parse_order_obj)
            .collect();
        return TradeWsEvent::UserOrdersSnapshot(parsed);
    }

    if let Some(bal) = msg.get("balance_response").and_then(Value::as_object) {
        return TradeWsEvent::BalanceResponse(BalanceResponseEvent {
            available_balance: first_decimal(bal, &["available_balance", "availableBalance"]),
            withdrawable_balance: first_decimal(
                bal,
                &["withdrawable_balance", "withdrawableBalance"],
            ),
            deposit: first_decimal(bal, &["deposit"]),
            realised_pnl: first_decimal(bal, &["realised_pnl", "realisedPnl"]),
            unrealised_pnl: first_decimal(bal, &["unrealised_pnl", "unrealisedPnl"]),
            fees: first_decimal(bal, &["fees"]),
            net_funding: first_decimal(bal, &["net_funding", "netFunding"]),
            order_margin: first_decimal(bal, &["order_margin", "orderMargin"]),
            position_margin: first_decimal(bal, &["position_margin", "positionMargin"]),
        });
    }

    if let Some(pos) = msg.get("position_response").and_then(Value::as_object) {
        let Some(symbol) = first_string(pos, &["symbol"]) else {
            return TradeWsEvent::ParseWarning(
                "position_response missing symbol field".to_string(),
            );
        };
        let Some(position) = first_decimal(pos, &["position", "size", "quantity"]) else {
            return TradeWsEvent::ParseWarning(format!(
                "position_response for {symbol} missing/unparseable position field"
            ));
        };
        // 实盘 open_orders 为 float（如 0.0），必须用 Decimal 宽容解析再转 u64
        let open_orders =
            first_decimal(pos, &["open_orders", "openOrders"]).and_then(|d| d.to_u64());
        return TradeWsEvent::PositionResponse(PositionResponseEvent {
            symbol,
            position,
            average_price: first_decimal(pos, &["average_price", "averagePrice"]),
            margin_alloc: first_decimal(pos, &["margin_alloc", "marginAlloc"]),
            realised_pnl: first_decimal(pos, &["realised_pnl", "realisedPnl"]),
            unrealised_pnl: first_decimal(pos, &["unrealised_pnl", "unrealisedPnl"]),
            net_funding: first_decimal(pos, &["net_funding", "netFunding"]),
            open_orders,
            open_quantity: first_decimal(pos, &["open_quantity", "openQuantity"]),
        });
    }

    TradeWsEvent::Other
}

/// 递归脱敏敏感字段，防止原始 JSON Schema 落盘泄露任何凭据或签名。
pub fn sanitize_for_schema_log(val: &Value) -> Value {
    match val {
        Value::Object(map) => {
            let mut clean = serde_json::Map::with_capacity(map.len());
            for (k, v) in map {
                let lower = k.to_ascii_lowercase();
                if lower.contains("secret")
                    || lower.contains("signature")
                    || lower.contains("api_key")
                    || lower.contains("public_key")
                    || lower.contains("token")
                    || lower.contains("user_id")
                {
                    clean.insert(k.clone(), Value::String("[REDACTED]".to_string()));
                } else {
                    clean.insert(k.clone(), sanitize_for_schema_log(v));
                }
            }
            Value::Object(clean)
        }
        Value::Array(arr) => Value::Array(arr.iter().map(sanitize_for_schema_log).collect()),
        other => other.clone(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_real_tokyo2_balance_position_and_order_responses() {
        let bal_msg = json!({
            "balance_response": {
                "available_balance": 100.1254042,
                "deposit": 81.950137,
                "fees": 15.5237547,
                "net_funding": 0.495632,
                "order_margin": 0.0,
                "position_margin": 0.0,
                "realised_pnl": 33.2033899,
                "unrealised_pnl": 0.0,
                "withdrawable_balance": 100.1254042
            }
        });
        match parse_trade_ws_event(&bal_msg) {
            TradeWsEvent::BalanceResponse(b) => {
                assert_eq!(
                    b.total_equity_usd().unwrap(),
                    Decimal::from_str("100.1254042").unwrap()
                );
                assert_eq!(b.fees.unwrap(), Decimal::from_str("15.5237547").unwrap());
            }
            other => panic!("expected BalanceResponse, got {other:?}"),
        }

        let pos_msg = json!({
            "position_response": {
                "average_price": 0.0,
                "id": "b8706af3-9c37-415d-8238-b4963272d881",
                "leverage": 10.0,
                "margin_alloc": 0.0,
                "net_funding": 0.495632,
                "open_orders": 0.0,
                "open_quantity": 0.0,
                "position": 0.0,
                "realised_pnl": 104.18572116,
                "symbol": "CRWV-USD",
                "unrealised_pnl": 0.0
            }
        });
        match parse_trade_ws_event(&pos_msg) {
            TradeWsEvent::PositionResponse(p) => {
                assert_eq!(p.symbol, "CRWV-USD");
                assert_eq!(p.position, Decimal::ZERO);
                assert_eq!(p.open_orders, Some(0));
            }
            other => panic!("expected PositionResponse, got {other:?}"),
        }

        let ord_msg = json!({
            "order_response": {
                "client_order_id": "qfex-p1-r01-7365bbb8",
                "order_id": "b9d289a3-4537-4af3-9b22-27b70a0b2e3d",
                "price": 59.09,
                "quantity": 0.26,
                "quantity_remaining": 0.26,
                "reduce_only": false,
                "side": "BUY",
                "status": "ACK",
                "symbol": "MSTR-USD",
                "trade_id": null,
                "type": "ALO"
            }
        });
        match parse_trade_ws_event(&ord_msg) {
            TradeWsEvent::OrderResponse(o) => {
                assert_eq!(o.status, "ACK");
                assert_eq!(o.side.as_deref(), Some("BUY"));
                assert_eq!(o.order_type.as_deref(), Some("ALO"));
                assert_eq!(o.trade_id, None);
                assert!(!o.reduce_only);
            }
            other => panic!("expected OrderResponse, got {other:?}"),
        }
    }

    #[test]
    fn parses_refdata_object_and_checks_alo() {
        let raw = json!({
            "type": "refdata",
            "data": [{
                "clobPairId": "4",
                "symbol": "MSTR-USD",
                "underlier_price": "185.50",
                "tick_size": "0.05",
                "lot_size": "0.001",
                "min_price": "100",
                "max_price": "300",
                "min_quantity": "0.01",
                "max_quantity": "100000",
                "order_time_in_force": ["GTC", "IOC", "FOK"],
                "order_types": ["LIMIT", "MARKET", "ALO"],
                "default_max_leverage": 20
            }]
        });
        let list = parse_refdata_response(&raw).unwrap();
        assert_eq!(list.len(), 1);
        assert_eq!(list[0].symbol, "MSTR-USD");
        assert!(list[0].supports_alo());
    }

    #[test]
    fn parses_mds_level2_bbo_both_formats() {
        let msg = json!({
            "type": "level2",
            "symbol": "MSTR-USD",
            "bids": [["185.10", "10.0"], ["185.05", "20.0"]],
            "asks": [{"price": "185.20", "quantity": "8.0"}]
        });
        let bbo = parse_mds_level2_bbo(&msg, "MSTR-USD").unwrap();
        assert_eq!(bbo.best_bid, Decimal::from_str("185.10").unwrap());
        assert_eq!(bbo.best_ask, Decimal::from_str("185.20").unwrap());
        assert!(bbo.spread_bps() > 5.0 && bbo.spread_bps() < 6.0);
    }

    #[test]
    fn add_alo_order_serializes_exact_numbers() {
        let msg = build_add_alo_order_msg(
            "MSTR-USD",
            "BUY",
            Decimal::from_str("170.05").unwrap(),
            Decimal::from_str("0.10").unwrap(),
            "probe-1",
            false,
        )
        .unwrap();
        assert_eq!(msg["type"], "add_order");
        assert_eq!(msg["params"]["order_type"], "ALO");
        assert_eq!(msg["params"]["order_time_in_force"], "GTC");
        assert_eq!(msg["params"]["price"], json!(170.05));
        assert_eq!(msg["params"]["quantity"], json!(0.1));
    }

    #[test]
    fn sanitize_redacts_secrets_and_user_id() {
        let raw = json!({
            "balance_response": {
                "user_id": "u-12345",
                "deposit": 100.0
            },
            "hmac": {
                "public_key": "qfex_pub_abc",
                "signature": "deadbeef"
            }
        });
        let clean = sanitize_for_schema_log(&raw);
        assert_eq!(clean["balance_response"]["user_id"], "[REDACTED]");
        assert_eq!(clean["balance_response"]["deposit"], json!(100.0));
        assert_eq!(clean["hmac"]["public_key"], "[REDACTED]");
        assert_eq!(clean["hmac"]["signature"], "[REDACTED]");
    }
}
