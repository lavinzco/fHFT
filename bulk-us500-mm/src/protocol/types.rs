use serde::{Deserialize, Serialize};
use serde_json::Value;

/// 统一封装带符号数量，防止将 BULK 卖单负数量误当无符号剩余量做加减
#[derive(Debug, Clone, Copy, Default, PartialEq, Serialize, Deserialize)]
#[serde(transparent)]
pub struct SignedQty(pub f64);

impl SignedQty {
    pub fn abs(self) -> f64 {
        self.0.abs()
    }
    pub fn is_sell(self) -> bool {
        self.0 < 0.0
    }
    pub fn is_buy(self) -> bool {
        self.0 > 0.0
    }
    pub fn raw(self) -> f64 {
        self.0
    }
}

/// 启动时从 /api/v1/exchangeInfo 动态拉取，严禁硬编码
#[derive(Debug, Clone, Copy)]
pub struct MarketRules {
    pub tick_size: f64,
    pub step_size: f64,
    pub min_notional: f64,
}

impl MarketRules {
    pub fn round_bid_px(&self, px: f64) -> f64 {
        ((px / self.tick_size).floor()) * self.tick_size
    }
    pub fn round_ask_px(&self, px: f64) -> f64 {
        ((px / self.tick_size).ceil()) * self.tick_size
    }
    pub fn round_size_up(&self, sz: f64) -> f64 {
        ((sz / self.step_size).ceil()) * self.step_size
    }
    pub fn round_size_down(&self, sz: f64) -> f64 {
        ((sz / self.step_size).floor()) * self.step_size
    }
}

// ============================================================
// 1. 公开行情 WS 类型（兼容 {px, sz, n} 与 [px, sz]）
// ============================================================

#[derive(Debug, Clone, Deserialize)]
#[serde(untagged)]
pub enum RawBookLevel {
    Obj {
        px: f64,
        sz: f64,
        #[serde(default)]
        n: Option<u64>,
    },
    Arr(f64, f64),
}

impl RawBookLevel {
    pub fn px_sz(&self) -> (f64, f64) {
        match *self {
            RawBookLevel::Obj { px, sz, .. } => (px, sz),
            RawBookLevel::Arr(px, sz) => (px, sz),
        }
    }
}

#[derive(Debug, Clone, Deserialize)]
pub struct BookPayload {
    pub symbol: Option<String>,
    /// 19 位纳秒时间戳
    pub timestamp: u64,
    /// [bids, asks]
    pub levels: [Vec<RawBookLevel>; 2],
}

/// 识别 BULK `l2Delta` 首帧或重同步快照帧（`updateType == "snapshot"`，兼容顶层 / `data` / `data.book`）
pub fn is_l2_delta_snapshot_frame(root: &Value, data: Option<&Value>, book: &Value) -> bool {
    let ut = book
        .get("updateType")
        .or_else(|| data.and_then(|d| d.get("updateType")))
        .or_else(|| root.get("updateType"))
        .and_then(Value::as_str);
    ut.map(|s| s.eq_ignore_ascii_case("snapshot"))
        .unwrap_or(false)
}

#[derive(Debug, Clone, Deserialize)]
pub struct PublicTrade {
    pub px: f64,
    pub sz: f64,
    /// 官方布尔极性未 100% 核实，禁止硬编码方向假设，原样记录供实盘核验
    pub side: bool,
    /// 13 位毫秒时间戳 -> 内部统一乘 1_000_000 转纳秒
    pub time: u64,
}

impl PublicTrade {
    pub fn time_ns(&self) -> u64 {
        if self.time < 10_000_000_000_000 {
            self.time.saturating_mul(1_000_000)
        } else {
            self.time
        }
    }
}

// ============================================================
// 2. POST /api/v1/order 响应（OrderResponse）
// ============================================================

#[derive(Debug, Clone, Deserialize)]
pub struct OrderResponse {
    /// "ok" | "error"（注意：鉴权失败也会走 HTTP 200 且 status == "error"）
    pub status: String,
    #[serde(default)]
    pub response: Option<OrderResponseBody>,
    #[serde(default)]
    pub error: Option<Value>,
    #[serde(default)]
    pub message: Option<String>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct OrderResponseBody {
    #[serde(rename = "type")]
    pub kind: Option<String>,
    pub data: OrderResponseData,
}

#[derive(Debug, Clone, Deserialize)]
pub struct OrderResponseData {
    #[serde(default)]
    pub statuses: Vec<Value>,
}

/// 从 statuses 数组中每个外部标记单键对象解析出的强类型状态
#[derive(Debug, Clone)]
pub enum OrderActionStatus {
    Resting {
        oid: String,
        remaining_sz: Option<SignedQty>,
    },
    Working {
        oid: String,
        filled_sz: SignedQty,
        remaining_sz: SignedQty,
        vwap: Option<f64>,
    },
    Modified {
        oid: String,
        old_sz: Option<SignedQty>,
        new_sz: Option<SignedQty>,
    },
    Triggered {
        oid: String,
    },
    /// 终态非在场（撤单确认，或新提交的 reduce_only 单因已无仓可减被交易所直接取消）
    Cancelled {
        oid: String,
    },
    Filled {
        oid: String,
        total_sz: SignedQty,
        avg_px: f64,
    },
    PartiallyFilled {
        oid: String,
        filled_sz: Option<SignedQty>,
        remaining_sz: Option<SignedQty>,
        avg_px: Option<f64>,
    },
    RejectedCrossing {
        oid: String,
    },
    RejectedDuplicate {
        oid: String,
    },
    RejectedRiskLimit {
        oid: String,
        reason: Option<String>,
    },
    RejectedInvalid {
        oid: String,
        reason: Option<String>,
    },
    Error {
        message: String,
    },
    Other {
        tag: String,
        raw: Value,
    },
}

impl OrderActionStatus {
    pub fn parse_value(v: &Value) -> Self {
        let Some(map) = v.as_object() else {
            return Self::Other {
                tag: "non_object".into(),
                raw: v.clone(),
            };
        };
        let Some((tag, body)) = map.iter().next() else {
            return Self::Other {
                tag: "empty".into(),
                raw: v.clone(),
            };
        };
        let s = |k: &str| body.get(k).and_then(Value::as_str).map(str::to_string);
        let f = |k: &str| body.get(k).and_then(Value::as_f64);

        match tag.to_ascii_lowercase().as_str() {
            "resting" => Self::Resting {
                oid: s("oid").unwrap_or_default(),
                remaining_sz: f("remainingSz").map(SignedQty),
            },
            "working" => Self::Working {
                oid: s("oid").unwrap_or_default(),
                filled_sz: SignedQty(f("filledSz").unwrap_or(0.0)),
                remaining_sz: SignedQty(f("remainingSz").unwrap_or(0.0)),
                vwap: f("vwap"),
            },
            "modified" => Self::Modified {
                oid: s("oid").unwrap_or_default(),
                old_sz: f("oldSz").map(SignedQty),
                new_sz: f("newSz").map(SignedQty),
            },
            "triggered" => Self::Triggered {
                oid: s("oid").unwrap_or_default(),
            },
            "cancelled" | "canceled" => Self::Cancelled {
                oid: s("oid").unwrap_or_default(),
            },
            "filled" => Self::Filled {
                oid: s("oid").unwrap_or_default(),
                total_sz: SignedQty(f("totalSz").unwrap_or(0.0)),
                avg_px: f("avgPx").unwrap_or(0.0),
            },
            "partiallyfilled" => Self::PartiallyFilled {
                oid: s("oid").unwrap_or_default(),
                filled_sz: f("filledSz").or_else(|| f("totalSz")).map(SignedQty),
                remaining_sz: f("remainingSz").map(SignedQty),
                avg_px: f("avgPx").or_else(|| f("vwap")),
            },
            "rejectedcrossing" => Self::RejectedCrossing {
                oid: s("oid").unwrap_or_default(),
            },
            "rejectedduplicate" => Self::RejectedDuplicate {
                oid: s("oid").unwrap_or_default(),
            },
            "rejectedrisklimit" => Self::RejectedRiskLimit {
                oid: s("oid").unwrap_or_default(),
                reason: s("reason"),
            },
            "rejectedinvalid" => Self::RejectedInvalid {
                oid: s("oid").unwrap_or_default(),
                reason: s("reason"),
            },
            "error" => Self::Error {
                message: s("message").unwrap_or_else(|| body.to_string()),
            },
            _ => Self::Other {
                tag: tag.to_string(),
                raw: body.clone(),
            },
        }
    }
}

// ============================================================
// 3. Account Stream WS 事件（扁平内标 data.type + 兼容外标嵌套）
// ============================================================

#[derive(Debug, Clone, Deserialize)]
pub struct WsOrderUpdate {
    pub ot: Option<String>,
    /// 字符串形式：resting / working / modified / triggered / filled / partiallyFilled / rejectedCrossing / cancelled 等
    pub status: String,
    pub sym: String,
    /// 注意：WS orderUpdate 用 oid
    pub oid: String,
    pub px: f64,
    /// 带符号（负=卖）
    #[serde(rename = "origSz")]
    pub orig_sz: SignedQty,
    /// 带符号剩余量（负=卖）
    pub sz: SignedQty,
    /// 非负累计成交量
    #[serde(rename = "fillSz")]
    pub fill_sz: f64,
    #[serde(default)]
    pub vwap: Option<f64>,
    #[serde(default)]
    pub tif: Option<String>,
    #[serde(default)]
    pub r: Option<bool>,
    #[serde(default)]
    pub mk: Option<bool>,
    #[serde(default)]
    pub trigger: Option<Value>,
    #[serde(default)]
    pub ts: Option<u64>,
    #[serde(default)]
    pub iso: Option<bool>,
    #[serde(default)]
    pub reason: Option<String>,
}

impl WsOrderUpdate {
    /// 非终结在场状态：resting / working / modified / triggered（大小写不敏感）；
    /// filled / partiallyFilled / cancelled / rejected* 均为终态，须从 live_orders 移除。
    pub fn is_terminal(&self) -> bool {
        !matches!(
            self.status.to_ascii_lowercase().as_str(),
            "resting" | "working" | "modified" | "triggered" | "open"
        )
    }

    pub fn is_buy(&self) -> bool {
        if self.sz.raw() != 0.0 {
            !self.sz.is_sell()
        } else {
            !self.orig_sz.is_sell()
        }
    }
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WsFill {
    /// 形如 "1017846864:5"（slot:sequence），用作双账本幂等去重键
    pub trade_id: String,
    pub symbol: String,
    /// 注意：WS fill 用 orderId（不是 oid）
    pub order_id: String,
    pub price: f64,
    pub size: f64,
    pub fee: f64,
    pub is_buy: bool,
    /// 实盘观测为整型 0，兼容整数与字符串
    #[serde(default)]
    pub reason_code: Option<Value>,
    #[serde(default)]
    pub counterparty_hint: Option<String>,
    pub timestamp: u64,
    pub maker: bool,
    /// 文档未保证必现，必须 Option 兼容
    #[serde(default)]
    pub iso: Option<bool>,
    #[serde(default)]
    pub iso_pubkey: Option<String>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WsPositionUpdate {
    pub symbol: String,
    /// 正多负空
    pub size: SignedQty,
    pub price: f64,
    /// 注意：positionUpdate.notional 带符号（空头为负、多头为正），与 marginUpdate.notional（非负）不同
    #[serde(default)]
    pub notional: Option<f64>,
    #[serde(default)]
    pub iso: bool,
    #[serde(default)]
    pub iso_pubkey: Option<String>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WsMarginUpdate {
    pub total_margin: f64,
    #[serde(default)]
    pub available_margin: f64,
    #[serde(default)]
    pub transferable_balance: f64,
    #[serde(default)]
    pub margin_used: f64,
    /// 非负账户总名义额
    #[serde(default)]
    pub notional: f64,
    #[serde(default)]
    pub realized_pnl: f64,
    #[serde(default)]
    pub unrealized_pnl: f64,
    #[serde(default)]
    pub fees: f64,
    #[serde(default)]
    pub funding: f64,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WsCancelOneRejected {
    /// 注意：cancelOneRejected 用 orderId（不是 oid）
    pub order_id: String,
    #[serde(default)]
    pub symbol: Option<String>,
    #[serde(default)]
    pub reason: String,
    #[serde(default)]
    pub iso: bool,
    #[serde(default)]
    pub timestamp: Option<u64>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WsCancelAllRejected {
    #[serde(default)]
    pub reason: String,
    #[serde(default)]
    pub iso: bool,
    #[serde(default)]
    pub timestamp: Option<u64>,
}

// ============================================================
// 4. POST /api/v1/account (type: "fullAccount") 与 WS accountSnapshot
// ============================================================

#[derive(Debug, Clone, Deserialize)]
pub struct FullAccountEnvelope {
    #[serde(rename = "fullAccount")]
    pub full_account: FullAccountData,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct FullAccountData {
    #[serde(default)]
    pub kind: Option<String>,
    pub margin: AccountMargin,
    #[serde(default)]
    pub positions: Vec<AccountPosition>,
    #[serde(default)]
    pub open_orders: Vec<AccountOpenOrder>,
    #[serde(default)]
    pub leverage_settings: Vec<Value>,
}

#[derive(Debug, Clone, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AccountMargin {
    pub total_margin: f64,
    pub available_margin: f64,
    #[serde(default)]
    pub execution_impact: f64,
    /// 转出资金余额看此字段，不要用 availableMargin
    pub transferable_balance: f64,
    pub margin_used: f64,
    #[serde(default)]
    pub margin_buffer_rate: f64,
    #[serde(default)]
    pub buffered_margin: f64,
    #[serde(default)]
    pub notional: f64,
    #[serde(default)]
    pub realized_pnl: f64,
    #[serde(default)]
    pub unrealized_pnl: f64,
    #[serde(default)]
    pub fees: f64,
    #[serde(default)]
    pub funding: f64,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AccountPosition {
    pub symbol: String,
    /// 正多负空
    pub size: SignedQty,
    pub price: f64,
    #[serde(default)]
    pub iso: bool,
    #[serde(default)]
    pub iso_pubkey: Option<String>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AccountOpenOrder {
    pub symbol: String,
    /// 注意：REST openOrders 用 orderId（不是 oid）
    pub order_id: String,
    pub price: f64,
    pub original_size: SignedQty,
    pub size: SignedQty,
    #[serde(default)]
    pub filled_size: f64,
    #[serde(default)]
    pub order_type: Option<String>,
    #[serde(default)]
    pub tif: Option<String>,
    #[serde(default)]
    pub status: Option<String>,
    #[serde(default)]
    pub iso: bool,
    #[serde(default)]
    pub iso_pubkey: Option<String>,
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn parses_signed_working_resting_and_cancelled_statuses() {
        let raw_working = json!({"working": {"oid": "abc123", "filledSz": -0.05, "remainingSz": -0.05, "vwap": 7350.5}});
        match OrderActionStatus::parse_value(&raw_working) {
            OrderActionStatus::Working {
                oid,
                filled_sz,
                remaining_sz,
                ..
            } => {
                assert_eq!(oid, "abc123");
                assert!(filled_sz.is_sell());
                assert!((remaining_sz.abs() - 0.05).abs() < 1e-12);
            }
            other => panic!("unexpected variant: {:?}", other),
        }

        let raw_resting = json!({"resting": {"oid": "rest123"}});
        match OrderActionStatus::parse_value(&raw_resting) {
            OrderActionStatus::Resting { oid, remaining_sz } => {
                assert_eq!(oid, "rest123");
                assert!(remaining_sz.is_none());
            }
            other => panic!("unexpected variant: {:?}", other),
        }

        // 2026-12-04 脱敏实盘样本：cancelled 回执
        let raw_cancelled = json!({"cancelled": {"oid": "HhxvLXAw7RGNMHKatmdH6gZKwynVYSHe9G45wBnHYTXi"}});
        match OrderActionStatus::parse_value(&raw_cancelled) {
            OrderActionStatus::Cancelled { oid } => {
                assert_eq!(oid, "HhxvLXAw7RGNMHKatmdH6gZKwynVYSHe9G45wBnHYTXi");
            }
            other => panic!("unexpected variant: {:?}", other),
        }
    }

    #[test]
    fn parses_full_account_array_schema() {
        let raw = json!([{
            "fullAccount": {
                "kind": "MasterEOA",
                "margin": {
                    "totalMargin": 500.0,
                    "availableMargin": 490.0,
                    "transferableBalance": 485.0,
                    "marginUsed": 10.0
                },
                "positions": [],
                "openOrders": []
            }
        }]);
        let parsed: Vec<FullAccountEnvelope> = serde_json::from_value(raw).unwrap();
        assert_eq!(parsed.len(), 1);
        assert!((parsed[0].full_account.margin.transferable_balance - 485.0).abs() < 1e-9);
    }

    #[test]
    fn parses_redacted_mainnet_ws_account_fixtures() {
        // 1. fill（实盘 reasonCode 为整型 0）
        let fill: WsFill = serde_json::from_value(json!({
            "counterpartyHint": "<REDACTED>",
            "fee": 0.0,
            "isBuy": true,
            "iso": false,
            "maker": true,
            "orderId": "Aih3SxMQycVaToa1yWHKKmQrjBqCXYKVBxVHESKniDAX",
            "price": 7361.921,
            "reasonCode": 0,
            "size": 0.00815005,
            "symbol": "US500-USD",
            "timestamp": 1796389105048040133_u64,
            "tradeId": "1017846864:5",
            "type": "fill"
        }))
        .unwrap();
        assert_eq!(fill.trade_id, "1017846864:5");
        assert_eq!(fill.order_id, "Aih3SxMQycVaToa1yWHKKmQrjBqCXYKVBxVHESKniDAX");
        assert_eq!(fill.reason_code, Some(json!(0)));
        assert_eq!(fill.iso, Some(false));

        // 2. orderUpdate: resting / working / partiallyFilled / filled / cancelled / rejectedCrossing
        let ou_resting: WsOrderUpdate = serde_json::from_value(json!({
            "fillSz": 0.0, "iso": false, "mk": true,
            "oid": "EKtJJfP689Tc5xbjLyADB4ojFmfd1VX7WtrgAGxquomG",
            "origSz": 0.00814659, "ot": "limit", "px": 7365.045, "r": false,
            "status": "resting", "sym": "US500-USD", "sz": 0.00814659,
            "tif": "postOnly", "trigger": null, "ts": 1796388668632212673_u64,
            "type": "orderUpdate", "vwap": 0.0
        }))
        .unwrap();
        assert!(!ou_resting.is_terminal());
        assert!(ou_resting.is_buy());

        let ou_working: WsOrderUpdate = serde_json::from_value(json!({
            "fillSz": 0.00814675, "iso": false, "mk": true,
            "oid": "3UyFm8NMKRSefobadk3NSZsD3KZ9CP8YMryGuNg44vsE",
            "origSz": -0.00814676, "ot": "limit", "px": 7354.923, "r": true,
            "status": "working", "sym": "US500-USD", "sz": -9.999999999940612e-9,
            "tif": "postOnly", "trigger": null, "ts": 1796390907128057194_u64,
            "type": "orderUpdate", "vwap": 7354.923
        }))
        .unwrap();
        assert!(!ou_working.is_terminal());
        assert!(!ou_working.is_buy());

        let ou_partial: WsOrderUpdate = serde_json::from_value(json!({
            "fillSz": 0.00534173, "iso": false, "mk": true,
            "oid": "FGYor1aR9Fjh4YFUAJegwxBgVUpbwabPUoDBWHnvMDmo",
            "origSz": -0.00814967, "ot": "limit", "px": 7362.264, "r": true,
            "status": "partiallyFilled", "sym": "US500-USD", "sz": -0.0028079399999999992,
            "tif": "postOnly", "trigger": null, "ts": 1796389323104289943_u64,
            "type": "orderUpdate", "vwap": 7362.264
        }))
        .unwrap();
        assert!(ou_partial.is_terminal());

        let ou_rej: WsOrderUpdate = serde_json::from_value(json!({
            "fillSz": 0.0, "iso": false, "mk": true,
            "oid": "Hs6L7UGE6U7jH5jrXSyzxgGPcTm7NwF3YEkoPZwmN2HT",
            "origSz": 0.00814649, "ot": "limit", "px": 7365.138, "r": false,
            "reason": "order is crossing, price 736513800000 >= ask 736509100000",
            "status": "rejectedCrossing", "sym": "US500-USD", "sz": 0.00814649,
            "tif": "postOnly", "trigger": null, "ts": 1796388924136518387_u64,
            "type": "orderUpdate", "vwap": 0.0
        }))
        .unwrap();
        assert!(ou_rej.is_terminal());

        // 3. positionUpdate（notional 带符号）
        let pos: WsPositionUpdate = serde_json::from_value(json!({
            "fairPrice": 7365.0833704, "fees": 0.0, "funding": 0.0, "impact": 13.4199,
            "iso": false, "lambda": 0.04, "leverage": 25.0, "liquidationPrice": 114047.8678982891,
            "maintenanceMargin": 0.8266829687632398, "notional": -20.66716044567944,
            "price": 7361.52492005, "realizedPnl": -0.00024719, "reserve": [65.0, 0.25],
            "riskAllocation": 300.19923, "size": -0.0028061, "symbol": "US500-USD",
            "type": "positionUpdate", "unrealizedPnl": -0.009985367527133528,
            "worstCaseMaintenanceMargin": 0.8266864178271776
        }))
        .unwrap();
        assert_eq!(pos.symbol, "US500-USD");
        assert!(pos.size.is_sell());
        assert!((pos.size.raw() - (-0.0028061)).abs() < 1e-12);
        assert!(!pos.iso);

        // 4. marginUpdate（notional 非负）
        let margin: WsMarginUpdate = serde_json::from_value(json!({
            "availableMargin": 299.37254703123676, "bufferedMargin": 0.8680171172014018,
            "executionImpact": -0.027735, "fees": -0.783347, "funding": -0.041034457,
            "marginBufferRate": 0.05, "marginUsed": 0.8266829687632398,
            "notional": 20.667074219080995, "realizedPnl": 0.363286,
            "totalMargin": 300.19923, "transferableBalance": 299.29350888279856,
            "type": "marginUpdate", "unrealizedPnl": -0.009969
        }))
        .unwrap();
        assert!((margin.total_margin - 300.19923).abs() < 1e-9);
        assert!((margin.notional - 20.667074219080995).abs() < 1e-9);

        // 5. cancelOneRejected & cancelAllRejected
        let c1: WsCancelOneRejected = serde_json::from_value(json!({
            "iso": false,
            "orderId": "EEteX2estRZWHcpimmbNaJuuac1Z6E2iZNUYrFR15Qtf",
            "reason": "order not found: EEteX2estRZWHcpimmbNaJuuac1Z6E2iZNUYrFR15Qtf",
            "symbol": "US500-USD",
            "timestamp": 1796389105384246428_u64,
            "type": "cancelOneRejected"
        }))
        .unwrap();
        assert_eq!(c1.order_id, "EEteX2estRZWHcpimmbNaJuuac1Z6E2iZNUYrFR15Qtf");

        let ca: WsCancelAllRejected = serde_json::from_value(json!({
            "iso": false,
            "reason": "no orders found for symbols: [\"US500-USD\"], for pubkey: <REDACTED>",
            "timestamp": 1796391054136514583_u64,
            "type": "cancelAllRejected"
        }))
        .unwrap();
        assert!(ca.reason.contains("no orders found"));
    }
}
