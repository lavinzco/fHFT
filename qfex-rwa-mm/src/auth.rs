use anyhow::{bail, Result};
use hmac::{Hmac, Mac};
use rand::RngCore;
use serde_json::{json, Value};
use sha2::Sha256;
use std::time::{SystemTime, UNIX_EPOCH};

type HmacSha256 = Hmac<Sha256>;

/// 生成 16 字节 CSPRNG 随机 nonce 并编码为 32 字符小写 hex（满足 <=100 字符规范）。
pub fn generate_nonce() -> String {
    let mut bytes = [0u8; 16];
    rand::thread_rng().fill_bytes(&mut bytes);
    hex::encode(bytes)
}

/// 当前 Unix 时间戳（秒）。
pub fn now_unix_secs() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("system clock before UNIX_EPOCH")
        .as_secs()
}

/// 计算 QFEX Trade WS HMAC-SHA256 签名：
/// payload = "{nonce}:{unix_ts}"，使用 api_secret 作为 HMAC key，输出小写 hex。
pub fn sign_hmac_sha256(api_secret: &str, nonce: &str, unix_ts: u64) -> Result<String> {
    if api_secret.is_empty() {
        bail!("api_secret must not be empty");
    }
    if nonce.is_empty() || nonce.len() > 100 {
        bail!("nonce length must be in 1..=100, got {}", nonce.len());
    }
    let payload = format!("{nonce}:{unix_ts}");
    let mut mac = HmacSha256::new_from_slice(api_secret.as_bytes())
        .map_err(|e| anyhow::anyhow!("invalid HMAC key: {e}"))?;
    mac.update(payload.as_bytes());
    let digest = mac.finalize().into_bytes();
    Ok(hex::encode(digest))
}

/// 构造 QFEX Trade WS `auth` 鉴权消息（连接建立后 1 分钟内必须发送）。
pub fn build_auth_message(
    api_key: &str,
    api_secret: &str,
    nonce: &str,
    unix_ts: u64,
) -> Result<Value> {
    if api_key.is_empty() {
        bail!("api_key must not be empty");
    }
    let signature = sign_hmac_sha256(api_secret, nonce, unix_ts)?;
    Ok(json!({
        "type": "auth",
        "params": {
            "hmac": {
                "public_key": api_key,
                "nonce": nonce,
                "unix_ts": unix_ts,
                "signature": signature,
            }
        }
    }))
}

/// 构造带 `api_key` 查询参数的 QFEX Trade WS 连接 URL。
/// 注意：若无路径部分必须补齐 `/`，避免 tungstenite 发出 `GET ?api_key=... HTTP/1.1` 触发 CloudFront 400。
pub fn build_trade_ws_url(base_url: &str, api_key: &str) -> String {
    let normalized = if let Some(scheme_pos) = base_url.find("://") {
        let after_scheme = &base_url[scheme_pos + 3..];
        let query_pos = after_scheme.find('?');
        let path_part = match query_pos {
            Some(q) => &after_scheme[..q],
            None => after_scheme,
        };
        if !path_part.contains('/') {
            match query_pos {
                Some(q) => {
                    let split = scheme_pos + 3 + q;
                    format!("{}/{}", &base_url[..split], &base_url[split..])
                }
                None => format!("{base_url}/"),
            }
        } else {
            base_url.to_string()
        }
    } else {
        base_url.to_string()
    };
    let sep = if normalized.contains('?') { '&' } else { '?' };
    format!("{normalized}{sep}api_key={api_key}")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn hmac_sha256_matches_known_vector() {
        // Cross-verified with Python:
        // hmac.new(b"qfex_secret_test", b"0123456789abcdef:1760545414", hashlib.sha256).hexdigest()
        let sig = sign_hmac_sha256("qfex_secret_test", "0123456789abcdef", 1760545414).unwrap();
        assert_eq!(
            sig,
            "ba99d421e0bd5e255bc7a10708d534672fe901e48b351bce5601071825e042f7"
        );

        // Cross-verified with Python:
        // hmac.new(b"key", b"nonce:1", hashlib.sha256).hexdigest()
        let known = sign_hmac_sha256("key", "nonce", 1).unwrap();
        assert_eq!(
            known,
            "c6d71f58c87ff31072959e50c8f80bd74769b57c7ae1c0bc83d8ab356cb45004"
        );
    }

    #[test]
    fn auth_message_has_expected_structure() {
        let msg = build_auth_message("qfex_pub_abc", "qfex_secret_xyz", "deadbeef", 1700000000)
            .unwrap();
        assert_eq!(msg["type"], "auth");
        assert_eq!(msg["params"]["hmac"]["public_key"], "qfex_pub_abc");
        assert_eq!(msg["params"]["hmac"]["nonce"], "deadbeef");
        assert_eq!(msg["params"]["hmac"]["unix_ts"], 1700000000);
        assert_eq!(
            msg["params"]["hmac"]["signature"].as_str().unwrap().len(),
            64
        );
    }

    #[test]
    fn trade_ws_url_appends_api_key() {
        assert_eq!(
            build_trade_ws_url("wss://trade.qfex.com", "pub123"),
            "wss://trade.qfex.com/?api_key=pub123"
        );
        assert_eq!(
            build_trade_ws_url("wss://trade.qfex.com/", "pub123"),
            "wss://trade.qfex.com/?api_key=pub123"
        );
        assert_eq!(
            build_trade_ws_url("wss://trade.qfex.com?foo=1", "pub123"),
            "wss://trade.qfex.com/?foo=1&api_key=pub123"
        );
        assert_eq!(
            build_trade_ws_url("wss://trade.qfex.com/?foo=1", "pub123"),
            "wss://trade.qfex.com/?foo=1&api_key=pub123"
        );
    }

    #[test]
    fn generated_nonce_is_valid_hex() {
        let n = generate_nonce();
        assert_eq!(n.len(), 32);
        assert!(n.chars().all(|c| c.is_ascii_hexdigit()));
    }
}
