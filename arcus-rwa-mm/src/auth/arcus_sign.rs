#![allow(dead_code)]

use ed25519_dalek::{Signer, SigningKey};
use rust_decimal::prelude::ToPrimitive;
use rust_decimal::Decimal;
use serde::Serialize;
use serde_json::{Map, Value};
use std::collections::BTreeMap;
use thiserror::Error;

#[derive(Debug, Error)]
pub enum SignError {
    #[error("invalid hex secret key: {0}")]
    InvalidHex(#[from] hex::FromHexError),
    #[error("secret key must be 32 bytes (seed) or 64 bytes (seed+pubkey), got {0} bytes")]
    InvalidKeyLength(usize),
    #[error("64-byte secret key public suffix does not match derived public key")]
    PubkeyMismatch,
    #[error("invalid step/tick unit: {0}")]
    InvalidUnit(Decimal),
    #[error("value {value} must be positive and an exact multiple of {unit}")]
    NotExactMultiple { value: Decimal, unit: Decimal },
    #[error("scaled integer overflow for value {value} / {unit}")]
    ScaleOverflow { value: Decimal, unit: Decimal },
    #[error("cancelOrder requires either id or client_id (c), not both or neither")]
    InvalidCancelIdentifier,
    #[error("canonical json serialization failed: {0}")]
    Serde(#[from] serde_json::Error),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum Side {
    Buy = 0,
    Sell = 1,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum TimeInForce {
    Gtt = 0,
    Fok = 1,
    Ioc = 2,
    Alo = 3,
}

/// 字段声明顺序严格按字母序排列：ad, ai, c, ct, g, m, op, p, q, r, s, t, v
#[derive(Debug, Clone, Serialize)]
pub struct PlaceOrderSignPayload {
    pub ad: String,
    pub ai: u32,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub c: Option<String>,
    pub ct: u64,
    pub g: u64,
    pub m: u32,
    pub op: u8,
    pub p: u64,
    pub q: u64,
    pub r: u8,
    pub s: u8,
    pub t: u8,
    pub v: u8,
}

/// 字段声明顺序严格按字母序排列：ad, ai, c, ct, id, m, op, v
#[derive(Debug, Clone, Serialize)]
pub struct CancelOrderSignPayload {
    pub ad: String,
    pub ai: u32,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub c: Option<String>,
    pub ct: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub id: Option<String>,
    pub m: u32,
    pub op: u8,
    pub v: u8,
}

/// 字段声明顺序严格按字母序排列：ad, ai, c, ct, g, id, m, op, p, q, r, s, t, v
#[derive(Debug, Clone, Serialize)]
pub struct ModifyOrderSignPayload {
    pub ad: String,
    pub ai: u32,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub c: Option<String>,
    pub ct: u64,
    pub g: u64,
    pub id: String,
    pub m: u32,
    pub op: u8,
    pub p: u64,
    pub q: u64,
    pub r: u8,
    pub s: u8,
    pub t: u8,
    pub v: u8,
}

pub struct ArcusSigner {
    signing_key: SigningKey,
    address_lower: String,
    account_index: u32,
}

impl ArcusSigner {
    /// 兼容 32B seed 或 64B expanded (seed || pubkey) 十六进制私钥，可选 0x 前缀
    pub fn from_hex(
        secret_hex: &str,
        address: &str,
        account_index: u32,
    ) -> Result<Self, SignError> {
        let trimmed = secret_hex.trim();
        let stripped = trimmed
            .strip_prefix("0x")
            .or_else(|| trimmed.strip_prefix("0X"))
            .unwrap_or(trimmed);
        let raw = hex::decode(stripped)?;

        let signing_key = match raw.len() {
            32 => {
                let seed: [u8; 32] = raw.try_into().expect("checked length 32");
                SigningKey::from_bytes(&seed)
            }
            64 => {
                let seed: [u8; 32] = raw[..32].try_into().expect("checked slice 32");
                let key = SigningKey::from_bytes(&seed);
                if key.verifying_key().as_bytes() != &raw[32..64] {
                    return Err(SignError::PubkeyMismatch);
                }
                key
            }
            n => return Err(SignError::InvalidKeyLength(n)),
        };

        Ok(Self {
            signing_key,
            address_lower: address.trim().to_ascii_lowercase(),
            account_index,
        })
    }

    pub fn public_key_hex(&self) -> String {
        hex::encode(self.signing_key.verifying_key().as_bytes())
    }

    pub fn address_lower(&self) -> &str {
        &self.address_lower
    }

    pub fn account_index(&self) -> u32 {
        self.account_index
    }

    /// 精确整除缩放：price / tick_size 或 quantity / step_size，严禁浮点
    pub fn scale_exact(value: Decimal, unit: Decimal) -> Result<u64, SignError> {
        if unit <= Decimal::ZERO {
            return Err(SignError::InvalidUnit(unit));
        }
        if value <= Decimal::ZERO {
            return Err(SignError::NotExactMultiple { value, unit });
        }
        let ratio = value / unit;
        if !ratio.fract().is_zero() {
            return Err(SignError::NotExactMultiple { value, unit });
        }
        let scaled = ratio
            .normalize()
            .to_u64()
            .ok_or(SignError::ScaleOverflow { value, unit })?;
        if (Decimal::from(scaled) * unit).normalize() != value.normalize() {
            return Err(SignError::NotExactMultiple { value, unit });
        }
        Ok(scaled)
    }

    fn normalize_client_id(client_id: Option<&str>) -> Option<String> {
        client_id.filter(|s| !s.is_empty()).map(str::to_owned)
    }

    #[allow(clippy::too_many_arguments)]
    pub fn build_place_payload(
        &self,
        market_id: u32,
        price: Decimal,
        quantity: Decimal,
        tick_size: Decimal,
        step_size: Decimal,
        side: Side,
        tif: TimeInForce,
        reduce_only: bool,
        good_til_time_us: u64,
        client_id: Option<&str>,
        timestamp_ns: u64,
    ) -> Result<PlaceOrderSignPayload, SignError> {
        let p = Self::scale_exact(price, tick_size)?;
        let q = Self::scale_exact(quantity, step_size)?;
        let g = good_til_time_us
            .checked_mul(1_000)
            .ok_or(SignError::ScaleOverflow {
                value: Decimal::from(good_til_time_us),
                unit: Decimal::from(1_000),
            })?;

        Ok(PlaceOrderSignPayload {
            ad: self.address_lower.clone(),
            ai: self.account_index,
            c: Self::normalize_client_id(client_id),
            ct: timestamp_ns,
            g,
            m: market_id,
            op: 1,
            p,
            q,
            r: u8::from(reduce_only),
            s: side as u8,
            t: tif as u8,
            v: 1,
        })
    }

    pub fn build_cancel_payload(
        &self,
        market_id: u32,
        order_id: Option<&str>,
        client_id: Option<&str>,
        timestamp_ns: u64,
    ) -> Result<CancelOrderSignPayload, SignError> {
        let id = order_id.filter(|s| !s.is_empty()).map(str::to_owned);
        let c = Self::normalize_client_id(client_id);
        if id.is_some() == c.is_some() {
            return Err(SignError::InvalidCancelIdentifier);
        }
        Ok(CancelOrderSignPayload {
            ad: self.address_lower.clone(),
            ai: self.account_index,
            c,
            ct: timestamp_ns,
            id,
            m: market_id,
            op: 2,
            v: 1,
        })
    }

    #[allow(clippy::too_many_arguments)]
    pub fn build_modify_payload(
        &self,
        market_id: u32,
        order_id: &str,
        price: Decimal,
        quantity: Decimal,
        tick_size: Decimal,
        step_size: Decimal,
        side: Side,
        tif: TimeInForce,
        reduce_only: bool,
        good_til_time_us: u64,
        client_id: Option<&str>,
        timestamp_ns: u64,
    ) -> Result<ModifyOrderSignPayload, SignError> {
        let p = Self::scale_exact(price, tick_size)?;
        let q = Self::scale_exact(quantity, step_size)?;
        let g = good_til_time_us
            .checked_mul(1_000)
            .ok_or(SignError::ScaleOverflow {
                value: Decimal::from(good_til_time_us),
                unit: Decimal::from(1_000),
            })?;

        Ok(ModifyOrderSignPayload {
            ad: self.address_lower.clone(),
            ai: self.account_index,
            c: Self::normalize_client_id(client_id),
            ct: timestamp_ns,
            g,
            id: order_id.to_owned(),
            m: market_id,
            op: 3,
            p,
            q,
            r: u8::from(reduce_only),
            s: side as u8,
            t: tif as u8,
            v: 1,
        })
    }

    /// Scheme 1：签 typed payload 的规范 JSON（无时间戳/action 前缀）
    pub fn sign_scheme1<T: Serialize>(&self, payload: &T) -> Result<(String, String), SignError> {
        let canonical = serde_json::to_string(payload)?;
        let sig = self.sign_raw(&canonical);
        Ok((canonical, sig))
    }

    /// Scheme 2：timestamp + action + canonical_json(body) 直接拼接（无 body 时仅 timestamp + action）
    pub fn sign_scheme2(
        &self,
        timestamp_ns: u64,
        action: &str,
        body: Option<&Value>,
    ) -> Result<(String, String), SignError> {
        let mut preimage = format!("{timestamp_ns}{action}");
        if let Some(val) = body {
            preimage.push_str(&canonical_json_value(val)?);
        }
        let sig = self.sign_raw(&preimage);
        Ok((preimage, sig))
    }

    fn sign_raw(&self, message: &str) -> String {
        let sig = self.signing_key.sign(message.as_bytes());
        hex::encode(sig.to_bytes())
    }
}

/// 强制递归按字母序序列化任意 JSON，免疫 preserve_order feature 污染
pub fn canonical_json_value(val: &Value) -> Result<String, serde_json::Error> {
    fn sort_value(v: &Value) -> Value {
        match v {
            Value::Object(map) => {
                let mut sorted: BTreeMap<&String, Value> = BTreeMap::new();
                for (k, val) in map {
                    sorted.insert(k, sort_value(val));
                }
                let mut out = Map::new();
                for (k, val) in sorted {
                    out.insert(k.clone(), val);
                }
                Value::Object(out)
            }
            Value::Array(arr) => Value::Array(arr.iter().map(sort_value).collect()),
            other => other.clone(),
        }
    }
    serde_json::to_string(&sort_value(val))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::str::FromStr;

    fn dummy_signer() -> ArcusSigner {
        let seed_hex = "01".repeat(32);
        ArcusSigner::from_hex(
            &seed_hex,
            "0x0000000000000000000000000000000000000000",
            0,
        )
        .unwrap()
    }

    #[test]
    fn scheme1_place_order_matches_verified_vector() {
        let signer = dummy_signer();
        let payload = signer
            .build_place_payload(
                19,
                Decimal::from_str("42.43").unwrap(),
                Decimal::from_str("0.2356").unwrap(),
                Decimal::from_str("0.01").unwrap(),
                Decimal::from_str("0.0000001").unwrap(),
                Side::Buy,
                TimeInForce::Alo,
                false,
                1_796_442_312_334_467,
                Some("probe-1af7e1c02de0"),
                1_796_442_252_334_467_019,
            )
            .unwrap();
        let (canonical, sig) = signer.sign_scheme1(&payload).unwrap();
        assert_eq!(
            canonical,
            r#"{"ad":"0x0000000000000000000000000000000000000000","ai":0,"c":"probe-1af7e1c02de0","ct":1796442252334467019,"g":1796442312334467000,"m":19,"op":1,"p":4243,"q":2356000,"r":0,"s":0,"t":3,"v":1}"#
        );
        assert_eq!(sig.len(), 128);
    }

    #[test]
    fn scheme1_cancel_order_matches_verified_vector() {
        let signer = dummy_signer();
        let payload = signer
            .build_cancel_payload(
                19,
                None,
                Some("probe-1af7e1c02de0"),
                1_796_442_252_335_467_019,
            )
            .unwrap();
        let (canonical, sig) = signer.sign_scheme1(&payload).unwrap();
        assert_eq!(
            canonical,
            r#"{"ad":"0x0000000000000000000000000000000000000000","ai":0,"c":"probe-1af7e1c02de0","ct":1796442252335467019,"m":19,"op":2,"v":1}"#
        );
        assert_eq!(sig.len(), 128);
    }

    #[test]
    fn rejects_non_multiple_price() {
        let err = ArcusSigner::scale_exact(
            Decimal::from_str("42.435").unwrap(),
            Decimal::from_str("0.01").unwrap(),
        );
        assert!(err.is_err());
    }

    #[test]
    fn scheme2_sorts_keys_without_spaces() {
        let signer = dummy_signer();
        let body = serde_json::json!({"z": 1, "a": {"d": true, "b": "X"}});
        let (preimage, sig) = signer
            .sign_scheme2(1_700_000_000_000_000_000, "scheduleCancel", Some(&body))
            .unwrap();
        assert_eq!(
            preimage,
            r#"1700000000000000000scheduleCancel{"a":{"b":"X","d":true},"z":1}"#
        );
        assert_eq!(sig.len(), 128);
    }
}
