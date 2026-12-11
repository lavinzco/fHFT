#![allow(dead_code)]

use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::HashMap;

// ============== WS 出站交易信封 ==============

#[derive(Debug, Serialize)]
pub struct WsPostEnvelope<T: Serialize> {
    #[serde(rename = "type")]
    pub msg_type: &'static str, // "get" | "post"
    /// Arcus rejects string ids on type "get" and "post"; this must be a JSON integer.
    pub id: u64,
    pub request: WsSignedRequest<T>,
}

/// Correlate a get/post ack with the integer id we sent.
/// The server echoes `id` as a JSON integer. A decimal string of that same
/// integer still matches, so a stringified echo is not dropped.
pub(crate) fn ws_ack_id_matches(msg: &Value, req_id: u64) -> bool {
    match msg.get("id") {
        Some(Value::Number(n)) => n.as_u64() == Some(req_id),
        Some(Value::String(s)) => s.parse::<u64>().ok() == Some(req_id),
        _ => false,
    }
}

#[derive(Debug, Serialize)]
pub struct WsSignedRequest<T: Serialize> {
    #[serde(rename = "type")]
    pub action: &'static str,
    pub payload: T,
    #[serde(rename = "apiKey")]
    pub api_key: String,
    pub timestamp: String, // Unix ns string
    pub signature: String, // 128-char hex
}

/// 对齐 Arcus websocket-trading.md Step 3
#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct PlaceOrderBody {
    pub address: String,
    pub account_index: u32,
    pub market_id: u32,
    pub order_side: &'static str,    // "BUY" | "SELL"
    pub order_type: &'static str,    // "LIMIT"
    pub quantity: String,            // decimal string
    pub price: String,               // decimal string
    pub time_in_force: &'static str, // "GTT" | "FOK" | "IOC" | "ALO"
    pub good_til_time: String,       // epoch microseconds string
    pub timestamp: u64,              // epoch nanoseconds integer
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reduce_only: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub client_id: Option<String>,
}

/// 对齐 Arcus websocket-trading.md Step 3（含 kind 字段）
#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct CancelOrderBody {
    pub address: String,
    pub account_index: u32,
    pub market_id: u32,
    pub kind: &'static str, // "orderId" | "clientId"
    #[serde(skip_serializing_if = "Option::is_none")]
    pub order_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub client_id: Option<String>,
    pub timestamp: u64,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ScheduleCancelBody {
    pub address: String,
    pub account_index: u32,
    pub time: Option<u64>, // epoch µs when armed; None serializes as null and disarms
}

// ============== REST /v1/time & /v1/markets ==============

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ServerTimeResponse {
    pub time_ns: u64,
}

#[derive(Debug, Deserialize)]
pub struct MarketsResponse {
    pub markets: Vec<MarketInfo>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MarketInfo {
    pub market_id: u32,
    pub market_display_name: String,
    pub status: String,
    pub tick_size: Decimal,
    pub step_size: Decimal,
    pub min_order_size: Option<Decimal>,
    pub min_order_notional: Option<Decimal>,
    pub oracle_price: Option<Decimal>,
    pub mark_price: Option<Decimal>,
    pub is_outside_rth: Option<bool>,
    pub upper_trading_bound: Option<Decimal>,
    pub lower_trading_bound: Option<Decimal>,
    pub is_upper_in_expansion_zone: Option<bool>,
    pub is_lower_in_expansion_zone: Option<bool>,
}

// ============== WS 频道入站模型（对齐 channels.md） ==============

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BboLevel {
    pub price: Decimal,
    pub size: Decimal,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BboContents {
    pub best_bid: Option<BboLevel>,
    pub best_ask: Option<BboLevel>,
    pub timestamp: u64, // Unix microseconds
    pub last_sequence_id: Option<u64>,
    pub global_sequence_id: Option<u64>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MarketAttributeEntry {
    pub market_id: u32,
    pub market_display_name: String,
    pub off_hours_initial_margin_fraction: Option<Decimal>,
    pub is_outside_rth: bool,
    pub current_settlement_price: Option<Decimal>,
    pub upper_trading_bound: Option<Decimal>,
    pub lower_trading_bound: Option<Decimal>,
    pub next_upper_trading_bound: Option<Decimal>,
    pub next_lower_trading_bound: Option<Decimal>,
    pub is_upper_in_expansion_zone: Option<bool>,
    pub is_lower_in_expansion_zone: Option<bool>,
    pub bound_event: Option<String>,
    pub bound_side: Option<String>,
    pub timestamp: Option<u64>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct OrderRecord {
    pub order_id: String,
    pub client_id: Option<String>,
    pub market_id: u32,
    pub market_display_name: Option<String>,
    pub side: String,
    pub status: String,
    pub price: Decimal,
    pub original_size: Decimal,
    pub remaining_size: Decimal,
    pub time_in_force: Option<String>,
    pub rejection_reason: Option<String>,
    pub created_at: Option<u64>,
    pub updated_at: Option<u64>,
    pub sequence_number: Option<u64>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct OrdersSnapshotContents {
    #[serde(default)]
    pub is_snapshot: bool,
    #[serde(default)]
    pub open_orders: Vec<OrderRecord>,
    #[serde(default)]
    pub recent_closed_orders: Vec<OrderRecord>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct UserFillRecord {
    pub trade_id: String,
    pub order_id: String,
    pub market_id: u32,
    pub market_display_name: Option<String>,
    pub client_id: Option<String>,
    pub side: String,
    pub original_size: Decimal,
    pub size: Decimal,
    pub price: Decimal,
    pub fee: Decimal,
    pub closed_pnl: Option<Decimal>,
    pub role: String, // "MAKER" | "TAKER"
    pub remaining_size: Decimal,
    pub position_effect: Option<String>,
    pub created_at: u64,
    pub sequence_number: Option<u64>,
    pub liquidation: Option<Value>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PositionRecord {
    pub market_id: u32,
    pub market_display_name: Option<String>,
    pub side: String, // "LONG" | "SHORT" | "FLAT"
    pub size: Decimal,
    pub average_entry_price: Option<Decimal>,
    pub sequence_number: Option<u64>,
}

/// 兼容 channels.md 中 positions 快照（Map）与流式增量（1-element Vec）
#[derive(Debug, Clone, Deserialize)]
#[serde(untagged)]
pub enum PositionsPayload {
    SnapshotMap(HashMap<String, PositionRecord>),
    StreamList(Vec<PositionRecord>),
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample_envelope(msg_type: &'static str, id: u64) -> WsPostEnvelope<Value> {
        WsPostEnvelope {
            msg_type,
            id,
            request: WsSignedRequest {
                action: "placeOrder",
                payload: serde_json::json!({}),
                api_key: "k".to_owned(),
                timestamp: "1".to_owned(),
                signature: "s".to_owned(),
            },
        }
    }

    #[test]
    fn get_and_post_ids_serialize_as_json_integers() {
        for msg_type in ["get", "post"] {
            let raw = serde_json::to_string(&sample_envelope(msg_type, 42)).unwrap();
            let v: Value = serde_json::from_str(&raw).unwrap();
            assert_eq!(v["type"], msg_type);
            assert!(v["id"].is_u64(), "id must be a JSON integer, got {raw}");
            assert_eq!(v["id"].as_u64(), Some(42));
            assert!(
                !raw.contains("\"id\":\""),
                "id must not be a JSON string: {raw}"
            );
        }
    }

    #[test]
    fn ack_matches_numeric_request_id() {
        let ack: Value = serde_json::from_str(r#"{"id":7,"status":202}"#).unwrap();
        assert!(ws_ack_id_matches(&ack, 7));
        assert!(!ws_ack_id_matches(&ack, 8));
        // The old "p-1" / "c-1" / "sc-arm" labels are not integer ids.
        let legacy: Value = serde_json::json!({"id": "p-1"});
        assert!(!ws_ack_id_matches(&legacy, 1));
        // A stringified echo of the same integer still correlates.
        let echoed: Value = serde_json::json!({"id": "7"});
        assert!(ws_ack_id_matches(&echoed, 7));
        assert!(!ws_ack_id_matches(&serde_json::json!({}), 7));
    }
}
