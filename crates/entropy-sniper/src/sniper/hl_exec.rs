use anyhow::{bail, ensure, Context, Result};
use core_signals::Side;
use k256::ecdsa::SigningKey;
use reqwest::Client;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::HashMap;
use std::env;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, RwLock};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use tiny_keccak::{Hasher, Keccak};

#[inline]
pub fn keccak256(data: &[u8]) -> [u8; 32] {
    let mut k = Keccak::v256();
    let mut out = [0u8; 32];
    k.update(data);
    k.finalize(&mut out);
    out
}

/// 从 `perpDexs` 与 `meta(dex="io")` 动态解析得到的 HIP-3 合约元数据
#[derive(Debug, Clone)]
pub struct Hip3AssetMeta {
    pub coin: String,
    pub perp_dex_index: u32,
    pub index_in_meta: u32,
    /// `100_000 + perp_dex_index * 10_000 + index_in_meta`
    pub asset_id: u32,
    pub sz_decimals: u32,
    pub max_leverage: Option<u32>,
    pub growth_mode_enabled: bool,
    pub raw_growth_mode: String,
}

/// 解析 `POST /info {"type": "perpDexs"}` 中目标 `dex_name`（如 `"io"`）的 `perp_dex_index`。
/// Hyperliquid 主网返回形如 `[null, {"name": "xyz", ...}, {"name": "io", ...}]`：
/// index 0 为 `null`（原生主网永续），index >= 1 为 HIP-3 Builder DEX（首个为 1 -> 110_000）。
pub fn parse_perp_dex_index(perp_dexs_raw: &Value, dex_name: &str) -> Result<u32> {
    let arr = perp_dexs_raw
        .as_array()
        .context("Hyperliquid /info perpDexs response is not a JSON array")?;
    ensure!(!arr.is_empty(), "Hyperliquid /info perpDexs array is empty");

    let has_leading_null = arr.first().map(Value::is_null).unwrap_or(false);
    for (idx, entry) in arr.iter().enumerate() {
        let Some(obj) = entry.as_object() else {
            continue;
        };
        let Some(name) = obj.get("name").and_then(Value::as_str) else {
            continue;
        };
        if name.eq_ignore_ascii_case(dex_name) {
            let perp_dex_index = if has_leading_null {
                idx as u32
            } else {
                (idx as u32) + 1
            };
            ensure!(
                perp_dex_index >= 1,
                "invalid HIP-3 perp_dex_index=0 for dex '{dex_name}'"
            );
            return Ok(perp_dex_index);
        }
    }
    bail!("HIP-3 dex '{dex_name}' not found in /info perpDexs response")
}

fn parse_growth_mode_flag(v: Option<&Value>) -> (bool, String) {
    match v {
        Some(Value::Bool(b)) => (*b, b.to_string()),
        Some(Value::String(s)) => {
            let norm = s.trim().to_ascii_lowercase();
            let on = matches!(norm.as_str(), "enabled" | "active" | "true" | "on" | "1");
            (on, s.clone())
        }
        Some(Value::Number(n)) => {
            let on = n.as_i64().unwrap_or(0) > 0;
            (on, n.to_string())
        }
        Some(other) => (false, other.to_string()),
        None => (false, "missing".to_string()),
    }
}

/// 解析 `POST /info {"type": "meta", "dex": "io"}` 并按公式
/// `asset_id = 100_000 + perp_dex_index * 10_000 + index_in_io_meta` 动态构建映射表。
pub fn parse_hip3_dex_meta(
    meta_raw: &Value,
    dex_name: &str,
    perp_dex_index: u32,
) -> Result<HashMap<String, Hip3AssetMeta>> {
    ensure!(
        perp_dex_index >= 1,
        "HIP-3 perp_dex_index must be >= 1, got {perp_dex_index}"
    );
    let universe = meta_raw
        .get("universe")
        .and_then(Value::as_array)
        .context("missing 'universe' array in Hyperliquid meta(dex) response")?;

    let prefix = format!("{dex_name}:");
    let mut map = HashMap::with_capacity(universe.len());

    for (idx, item) in universe.iter().enumerate() {
        let Some(raw_name) = item.get("name").and_then(Value::as_str) else {
            continue;
        };
        let is_delisted = item
            .get("isDelisted")
            .and_then(Value::as_bool)
            .unwrap_or(false);
        if is_delisted {
            continue;
        }
        let coin = if raw_name.contains(':') {
            raw_name.to_string()
        } else {
            format!("{prefix}{raw_name}")
        };
        let sz_decimals = item
            .get("szDecimals")
            .and_then(Value::as_u64)
            .context("missing szDecimals in HIP-3 universe item")? as u32;
        let max_leverage = item
            .get("maxLeverage")
            .and_then(Value::as_u64)
            .map(|v| v as u32);

        let (growth_on, raw_gm) = parse_growth_mode_flag(
            item.get("growthMode")
                .or_else(|| item.get("growth_mode"))
                .or_else(|| meta_raw.get("growthMode")),
        );

        let index_in_meta = idx as u32;
        let asset_id = 100_000_u32
            .checked_add(perp_dex_index.checked_mul(10_000).context("dex offset overflow")?)
            .and_then(|base| base.checked_add(index_in_meta))
            .context("asset_id overflow")?;

        map.insert(
            coin.clone(),
            Hip3AssetMeta {
                coin,
                perp_dex_index,
                index_in_meta,
                asset_id,
                sz_decimals,
                max_leverage,
                growth_mode_enabled: growth_on,
                raw_growth_mode: raw_gm,
            },
        );
    }

    ensure!(
        !map.is_empty(),
        "parsed 0 active assets from meta(dex='{dex_name}')"
    );
    Ok(map)
}

/// Hyperliquid 永续价格格式化：最多 5 位有效数字且不超过 `6 - sz_decimals` 位小数，去除尾随 0
pub fn format_hl_perp_price(px: f64, sz_decimals: u32, side: Side) -> Result<String> {
    ensure!(px.is_finite() && px > 0.0, "invalid price {px}");
    let max_decimals = 6_i32.saturating_sub(sz_decimals as i32).max(0) as u32;

    // 1. 先按 5 位有效数字向有利吃单方向取整（Buy 向下避免超限，或四舍五入后受小数位钳制）
    let digits = px.log10().floor() as i32;
    let sig_decimals = (4 - digits).max(0) as u32;
    let eff_decimals = sig_decimals.min(max_decimals);
    let factor = 10_f64.powi(eff_decimals as i32);

    let rounded = match side {
        Side::Buy => (px * factor).floor() / factor,
        Side::Sell => (px * factor).ceil() / factor,
    };
    float_to_hl_wire(rounded, eff_decimals as usize)
}

/// Hyperliquid 数量格式化：严格截断到 `sz_decimals` 位小数并去除尾随 0
pub fn format_hl_size(sz: f64, sz_decimals: u32) -> Result<String> {
    ensure!(sz.is_finite() && sz > 0.0, "invalid size {sz}");
    let factor = 10_f64.powi(sz_decimals as i32);
    let rounded = (sz * factor).floor() / factor;
    ensure!(
        rounded > 0.0,
        "rounded size is 0 for raw={sz}, sz_decimals={sz_decimals}"
    );
    float_to_hl_wire(rounded, sz_decimals as usize)
}

pub fn float_to_hl_wire(val: f64, decimals: usize) -> Result<String> {
    ensure!(val.is_finite(), "non-finite float_to_hl_wire input");
    let s = format!("{:.prec$}", val, prec = decimals.min(8));
    let trimmed = if s.contains('.') {
        s.trim_end_matches('0').trim_end_matches('.').to_string()
    } else {
        s
    };
    if trimmed == "-0" || trimmed.is_empty() {
        Ok("0".to_string())
    } else {
        Ok(trimmed)
    }
}

// =====================================================================
// Hyperliquid L1 Action MessagePack + EIP-712 PhantomAgent 原生签名结构
// 注意：字段声明顺序与 rename 必须严格对齐 Python SDK `order_request_to_order_wire`
// 且必须使用 `rmp_serde::to_vec_named` 序列化为命名 Map（绝不可用数组式 `to_vec`）！
// =====================================================================

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HlLimitTifWire {
    pub tif: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HlOrderTypeWire {
    pub limit: HlLimitTifWire,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HlOrderWire {
    #[serde(rename = "a")]
    pub asset: u32,
    #[serde(rename = "b")]
    pub is_buy: bool,
    #[serde(rename = "p")]
    pub limit_px: String,
    #[serde(rename = "s")]
    pub sz: String,
    #[serde(rename = "r")]
    pub reduce_only: bool,
    #[serde(rename = "t")]
    pub order_type: HlOrderTypeWire,
    #[serde(rename = "c", skip_serializing_if = "Option::is_none")]
    pub cloid: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HlOrderAction {
    #[serde(rename = "type")]
    pub action_type: String,
    pub orders: Vec<HlOrderWire>,
    pub grouping: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HlEcdsaSignature {
    pub r: String,
    pub s: String,
    pub v: u8,
}

/// 计算 Hyperliquid L1 `action_hash` (`connectionId`):
/// `keccak256(msgpack_named(action) || nonce_be_u64 || (0x00 | 0x01 + vault_addr_20))`
pub fn compute_l1_action_hash(
    action: &HlOrderAction,
    nonce_ms: u64,
    vault_address: Option<[u8; 20]>,
) -> Result<[u8; 32]> {
    let mut buf = rmp_serde::to_vec_named(action)
        .context("failed to msgpack-encode Hyperliquid L1 action")?;
    buf.extend_from_slice(&nonce_ms.to_be_bytes());
    match vault_address {
        None => buf.push(0x00),
        Some(addr) => {
            buf.push(0x01);
            buf.extend_from_slice(&addr);
        }
    }
    Ok(keccak256(&buf))
}

/// 计算 EIP-712 `PhantomAgent` 最终 32 字节签名摘要：
/// Domain: `{ name: "Exchange", version: "1", chainId: 1337, verifyingContract: 0x0000...0000 }`
/// Struct: `Agent(string source,bytes32 connectionId)`，`source = "a"` (mainnet) / `"b"` (testnet)
pub fn compute_phantom_agent_digest(connection_id: &[u8; 32], is_mainnet: bool) -> [u8; 32] {
    let domain_typehash = keccak256(
        b"EIP712Domain(string name,string version,uint256 chainId,address verifyingContract)",
    );
    let name_hash = keccak256(b"Exchange");
    let version_hash = keccak256(b"1");
    let mut chain_id_u256 = [0u8; 32];
    chain_id_u256[24..32].copy_from_slice(&1337_u64.to_be_bytes());
    let verifying_contract = [0u8; 32];

    let mut domain_enc = Vec::with_capacity(32 * 5);
    domain_enc.extend_from_slice(&domain_typehash);
    domain_enc.extend_from_slice(&name_hash);
    domain_enc.extend_from_slice(&version_hash);
    domain_enc.extend_from_slice(&chain_id_u256);
    domain_enc.extend_from_slice(&verifying_contract);
    let domain_separator = keccak256(&domain_enc);

    let agent_typehash = keccak256(b"Agent(string source,bytes32 connectionId)");
    let source_hash = keccak256(if is_mainnet { b"a" } else { b"b" });

    let mut struct_enc = Vec::with_capacity(32 * 3);
    struct_enc.extend_from_slice(&agent_typehash);
    struct_enc.extend_from_slice(&source_hash);
    struct_enc.extend_from_slice(connection_id);
    let struct_hash = keccak256(&struct_enc);

    let mut eip712_buf = [0u8; 66];
    eip712_buf[0] = 0x19;
    eip712_buf[1] = 0x01;
    eip712_buf[2..34].copy_from_slice(&domain_separator);
    eip712_buf[34..66].copy_from_slice(&struct_hash);
    keccak256(&eip712_buf)
}

/// 纯 Rust Hyperliquid L1 签名器（严禁 Debug 打印私钥）
#[derive(Clone)]
pub struct HlL1Signer {
    signing_key: SigningKey,
    signer_address_hex: String,
    /// 主账户地址（Agent Wallet 代签时用于查 `userFills`，省略时等于 `signer_address_hex`）
    master_user_address_hex: String,
    vault_address: Option<[u8; 20]>,
    is_mainnet: bool,
}

impl std::fmt::Debug for HlL1Signer {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("HlL1Signer")
            .field("signer_address_hex", &self.signer_address_hex)
            .field("master_user_address_hex", &self.master_user_address_hex)
            .field("is_mainnet", &self.is_mainnet)
            .field("signing_key", &"<REDACTED>")
            .finish()
    }
}

pub fn parse_eth_address_20(raw: &str) -> Result<[u8; 20]> {
    let clean = raw.trim().strip_prefix("0x").unwrap_or(raw.trim());
    ensure!(clean.len() == 40, "invalid 20-byte hex address length");
    let bytes = hex::decode(clean).context("invalid hex in Ethereum address")?;
    let mut arr = [0u8; 20];
    arr.copy_from_slice(&bytes);
    Ok(arr)
}

impl HlL1Signer {
    /// 仅从进程环境变量读取私钥：`HL_PRIVATE_KEY`（兼容 `HYPERLIQUID_PRIVATE_KEY`）
    pub fn from_env(is_mainnet: bool) -> Result<Self> {
        let raw_pk = env::var("HL_PRIVATE_KEY")
            .or_else(|_| env::var("HYPERLIQUID_PRIVATE_KEY"))
            .context("missing env HL_PRIVATE_KEY (or HYPERLIQUID_PRIVATE_KEY)")?;
        let master_addr = env::var("HL_ACCOUNT_ADDRESS")
            .or_else(|_| env::var("HYPERLIQUID_ACCOUNT_ADDRESS"))
            .ok()
            .filter(|s| !s.trim().is_empty());
        let vault_addr = env::var("HL_VAULT_ADDRESS")
            .ok()
            .filter(|s| !s.trim().is_empty());
        Self::from_hex_key(&raw_pk, master_addr.as_deref(), vault_addr.as_deref(), is_mainnet)
    }

    pub fn from_hex_key(
        raw_pk_hex: &str,
        master_user_addr: Option<&str>,
        vault_addr: Option<&str>,
        is_mainnet: bool,
    ) -> Result<Self> {
        let clean = raw_pk_hex
            .trim()
            .strip_prefix("0x")
            .unwrap_or(raw_pk_hex.trim());
        let key_bytes = hex::decode(clean).context("HL private key must be 32-byte hex")?;
        ensure!(
            key_bytes.len() == 32,
            "HL private key must be 32 bytes, got {}",
            key_bytes.len()
        );
        let signing_key =
            SigningKey::from_slice(&key_bytes).context("invalid secp256k1 secret key")?;

        let pubkey_uncompressed = signing_key.verifying_key().to_encoded_point(false);
        let pub_bytes = pubkey_uncompressed.as_bytes();
        ensure!(pub_bytes.len() == 65, "unexpected uncompressed pubkey length");
        let addr_hash = keccak256(&pub_bytes[1..65]);
        let signer_address_hex = format!("0x{}", hex::encode(&addr_hash[12..32]));

        let master_user_address_hex = match master_user_addr {
            Some(a) => {
                let parsed = parse_eth_address_20(a)?;
                format!("0x{}", hex::encode(parsed))
            }
            None => signer_address_hex.clone(),
        };
        let vault_address = match vault_addr {
            Some(v) => Some(parse_eth_address_20(v)?),
            None => None,
        };

        Ok(Self {
            signing_key,
            signer_address_hex,
            master_user_address_hex,
            vault_address,
            is_mainnet,
        })
    }

    pub fn signer_address(&self) -> &str {
        &self.signer_address_hex
    }

    pub fn master_user_address(&self) -> &str {
        &self.master_user_address_hex
    }

    pub fn sign_order_action(
        &self,
        action: &HlOrderAction,
        nonce_ms: u64,
    ) -> Result<(HlEcdsaSignature, Value)> {
        let action_hash = compute_l1_action_hash(action, nonce_ms, self.vault_address)?;
        let digest = compute_phantom_agent_digest(&action_hash, self.is_mainnet);
        let (sig, recid) = self
            .signing_key
            .sign_prehash_recoverable(&digest)
            .context("secp256k1 recoverable sign failed")?;
        let sig_bytes = sig.to_bytes();
        let signature = HlEcdsaSignature {
            r: format!("0x{}", hex::encode(&sig_bytes[0..32])),
            s: format!("0x{}", hex::encode(&sig_bytes[32..64])),
            v: 27 + recid.to_byte(),
        };

        let payload = match self.vault_address {
            Some(v) => json!({
                "action": action,
                "nonce": nonce_ms,
                "signature": signature,
                "vaultAddress": format!("0x{}", hex::encode(v)),
            }),
            None => json!({
                "action": action,
                "nonce": nonce_ms,
                "signature": signature,
            }),
        };
        Ok((signature, payload))
    }
}

#[derive(Debug, Clone)]
pub struct HlIocFillResult {
    pub oid: Option<u64>,
    pub filled_sz: f64,
    pub avg_px: f64,
    pub rtt_ms: f64,
    pub raw_status: String,
}

#[derive(Debug, Clone)]
pub struct HlFeeProbeReport {
    pub coin: String,
    pub oid: Option<u64>,
    pub filled_sz: f64,
    pub avg_px: f64,
    pub notional_usd: f64,
    pub fee_usd: f64,
    pub realized_fee_bps: f64,
    pub fee_token: String,
    pub growth_mode_meta: bool,
}

#[derive(Debug, Clone)]
pub struct HlHip3PositionEntry {
    pub coin: String,
    pub signed_szi: f64,
    pub entry_px: f64,
    pub position_value_usd: f64,
    pub unrealized_pnl_usd: f64,
}

#[derive(Debug, Clone, Default)]
pub struct HlHip3AccountSnapshot {
    pub account_value_usd: f64,
    pub withdrawable_usd: f64,
    pub positions: HashMap<String, HlHip3PositionEntry>,
}

impl HlHip3AccountSnapshot {
    pub fn signed_position(&self, coin: &str) -> f64 {
        self.positions
            .get(coin.trim())
            .map(|p| p.signed_szi)
            .unwrap_or(0.0)
    }
}

pub fn parse_hl_clearinghouse_state(raw: &Value, dex_name: &str) -> Result<HlHip3AccountSnapshot> {
    ensure!(
        raw.is_object(),
        "Hyperliquid clearinghouseState response is not a JSON object"
    );
    let account_value_usd = parse_str_or_num(raw.pointer("/marginSummary/accountValue"))
        .or_else(|| parse_str_or_num(raw.pointer("/crossMarginSummary/accountValue")))
        .unwrap_or(0.0);
    let withdrawable_usd = parse_str_or_num(raw.get("withdrawable")).unwrap_or(0.0);
    let prefix = format!("{dex_name}:");
    let mut positions = HashMap::new();

    if let Some(arr) = raw.get("assetPositions").and_then(Value::as_array) {
        for item in arr {
            let pos = item.get("position").unwrap_or(item);
            let Some(raw_coin) = pos.get("coin").and_then(Value::as_str) else {
                continue;
            };
            let coin = if raw_coin.contains(':') {
                raw_coin.trim().to_string()
            } else {
                format!("{prefix}{}", raw_coin.trim())
            };
            let signed_szi = parse_str_or_num(pos.get("szi")).unwrap_or(0.0);
            if signed_szi.abs() < 1e-12 {
                continue;
            }
            let entry_px = parse_str_or_num(pos.get("entryPx")).unwrap_or(0.0);
            let position_value_usd = parse_str_or_num(pos.get("positionValue")).unwrap_or(0.0);
            let unrealized_pnl_usd = parse_str_or_num(pos.get("unrealizedPnl")).unwrap_or(0.0);
            positions.insert(
                coin.clone(),
                HlHip3PositionEntry {
                    coin,
                    signed_szi,
                    entry_px,
                    position_value_usd,
                    unrealized_pnl_usd,
                },
            );
        }
    }

    Ok(HlHip3AccountSnapshot {
        account_value_usd,
        withdrawable_usd,
        positions,
    })
}

/// Hyperliquid HIP-3 异步执行器（内置单调毫秒 Nonce 与动态 `asset_id` 缓存）
pub struct HlHip3Executor {
    http: Client,
    rest_base: String,
    dex_name: String,
    signer: Option<HlL1Signer>,
    assets: Arc<RwLock<HashMap<String, Hip3AssetMeta>>>,
    last_nonce_ms: AtomicU64,
}

impl HlHip3Executor {
    pub fn new(
        rest_base: impl Into<String>,
        dex_name: impl Into<String>,
        signer: Option<HlL1Signer>,
    ) -> Result<Self> {
        let http = Client::builder()
            .tcp_nodelay(true)
            .pool_idle_timeout(Duration::from_secs(90))
            .timeout(Duration::from_secs(8))
            .build()?;
        Ok(Self {
            http,
            rest_base: rest_base.into().trim_end_matches('/').to_string(),
            dex_name: dex_name.into(),
            signer,
            assets: Arc::new(RwLock::new(HashMap::new())),
            last_nonce_ms: AtomicU64::new(0),
        })
    }

    pub fn assets_handle(&self) -> Arc<RwLock<HashMap<String, Hip3AssetMeta>>> {
        Arc::clone(&self.assets)
    }

    pub fn get_asset_meta(&self, coin: &str) -> Option<Hip3AssetMeta> {
        self.assets.read().ok()?.get(coin).cloned()
    }

    fn next_monotonic_nonce_ms(&self) -> u64 {
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis() as u64;
        let mut prev = self.last_nonce_ms.load(Ordering::Relaxed);
        loop {
            let next = now.max(prev + 1);
            match self.last_nonce_ms.compare_exchange_weak(
                prev,
                next,
                Ordering::SeqCst,
                Ordering::Relaxed,
            ) {
                Ok(_) => return next,
                Err(actual) => prev = actual,
            }
        }
    }

    /// 启动及 60s 看门狗调用：拉取 `perpDexs` + `meta(dex="io")` 刷新动态 `asset_id` 与 `growthMode`
    pub async fn refresh_hip3_metadata(&self) -> Result<HashMap<String, Hip3AssetMeta>> {
        let info_url = format!("{}/info", self.rest_base);

        let dexs_raw: Value = self
            .http
            .post(&info_url)
            .json(&json!({ "type": "perpDexs" }))
            .send()
            .await
            .context("POST /info perpDexs failed")?
            .error_for_status()?
            .json()
            .await?;
        let perp_dex_index = parse_perp_dex_index(&dexs_raw, &self.dex_name)?;

        let meta_raw: Value = self
            .http
            .post(&info_url)
            .json(&json!({ "type": "meta", "dex": self.dex_name }))
            .send()
            .await
            .context("POST /info meta(dex) failed")?
            .error_for_status()?
            .json()
            .await?;
        let parsed = parse_hip3_dex_meta(&meta_raw, &self.dex_name, perp_dex_index)?;

        if let Ok(mut guard) = self.assets.write() {
            *guard = parsed.clone();
        }
        Ok(parsed)
    }

    /// 提交 Entropy (`dex="io"`) IOC 狙击单并解析同步成交数量与均价
    pub async fn place_ioc_order(
        &self,
        coin: &str,
        side: Side,
        raw_limit_px: f64,
        raw_sz: f64,
        reduce_only: bool,
    ) -> Result<HlIocFillResult> {
        let signer = self
            .signer
            .as_ref()
            .context("HlHip3Executor has no signer configured (DRY_RUN mode)")?;
        let meta = self
            .get_asset_meta(coin)
            .with_context(|| format!("HIP-3 asset metadata not loaded for '{coin}'"))?;
        ensure!(
            meta.growth_mode_enabled,
            "Growth Mode is DISABLED for '{coin}' (raw='{}'); refusing Taker IOC order",
            meta.raw_growth_mode
        );

        let limit_px = format_hl_perp_price(raw_limit_px, meta.sz_decimals, side)?;
        let sz = format_hl_size(raw_sz, meta.sz_decimals)?;

        let action = HlOrderAction {
            action_type: "order".to_string(),
            orders: vec![HlOrderWire {
                asset: meta.asset_id,
                is_buy: side == Side::Buy,
                limit_px,
                sz,
                reduce_only,
                order_type: HlOrderTypeWire {
                    limit: HlLimitTifWire {
                        tif: "Ioc".to_string(),
                    },
                },
                cloid: None,
            }],
            grouping: "na".to_string(),
        };

        let nonce_ms = self.next_monotonic_nonce_ms();
        let (_, payload) = signer.sign_order_action(&action, nonce_ms)?;

        let ex_url = format!("{}/exchange", self.rest_base);
        let t0 = Instant::now();
        let raw_resp: Value = self
            .http
            .post(&ex_url)
            .json(&payload)
            .send()
            .await
            .context("POST /exchange failed")?
            .json()
            .await
            .context("failed to decode /exchange JSON response")?;
        let rtt_ms = t0.elapsed().as_secs_f64() * 1000.0;

        parse_hl_order_response(&raw_resp, rtt_ms)
    }

    /// 查询最近 `userFillsByTime` / `userFills` 计算指定 `oid`（或最近一笔 `coin` 成交）的真实扣费档位（bps）
    pub async fn fetch_recent_fill_fee(
        &self,
        coin: &str,
        target_oid: Option<u64>,
        min_start_time_ms: u64,
    ) -> Result<HlFeeProbeReport> {
        let signer = self
            .signer
            .as_ref()
            .context("signer required to query userFills")?;
        let info_url = format!("{}/info", self.rest_base);
        let fills_raw: Value = self
            .http
            .post(&info_url)
            .json(&json!({
                "type": "userFillsByTime",
                "user": signer.master_user_address(),
                "startTime": min_start_time_ms,
            }))
            .send()
            .await
            .context("POST /info userFillsByTime failed")?
            .error_for_status()?
            .json()
            .await?;

        let arr = fills_raw
            .as_array()
            .context("userFillsByTime response is not an array")?;

        let mut total_sz = 0.0_f64;
        let mut total_notional = 0.0_f64;
        let mut total_fee_usd = 0.0_f64;
        let mut matched_oid = target_oid;
        let mut fee_token = "USDC".to_string();

        for item in arr {
            let item_coin = item.get("coin").and_then(Value::as_str).unwrap_or("");
            if !item_coin.eq_ignore_ascii_case(coin) {
                continue;
            }
            let oid = item.get("oid").and_then(Value::as_u64);
            if let Some(want_oid) = target_oid {
                if oid != Some(want_oid) {
                    continue;
                }
            }
            let px = parse_str_or_num(item.get("px")).unwrap_or(0.0);
            let sz = parse_str_or_num(item.get("sz")).unwrap_or(0.0);
            let fee = parse_str_or_num(item.get("fee")).unwrap_or(0.0);
            let builder_fee = parse_str_or_num(item.get("builderFee")).unwrap_or(0.0);
            if px > 0.0 && sz > 0.0 {
                total_sz += sz;
                total_notional += px * sz;
                total_fee_usd += fee + builder_fee;
                if matched_oid.is_none() {
                    matched_oid = oid;
                }
                if let Some(ft) = item.get("feeToken").and_then(Value::as_str) {
                    fee_token = ft.to_string();
                }
            }
        }

        ensure!(
            total_notional > 0.0,
            "no matching fill found in userFillsByTime for coin='{coin}', oid={target_oid:?}"
        );
        let avg_px = total_notional / total_sz;
        let realized_fee_bps = (total_fee_usd / total_notional) * 10_000.0;
        let gm = self
            .get_asset_meta(coin)
            .map(|m| m.growth_mode_enabled)
            .unwrap_or(false);

        Ok(HlFeeProbeReport {
            coin: coin.to_string(),
            oid: matched_oid,
            filled_sz: total_sz,
            avg_px,
            notional_usd: total_notional,
            fee_usd: total_fee_usd,
            realized_fee_bps,
            fee_token,
            growth_mode_meta: gm,
        })
    }

    /// 拉取 Hyperliquid HIP-3 (`dex="io"`) 权威账户快照与真实持仓（用于启动对账及 `--probe-positions`）
    pub async fn fetch_hip3_account_snapshot(
        &self,
        explicit_user: Option<&str>,
    ) -> Result<HlHip3AccountSnapshot> {
        let user_addr = if let Some(u) = explicit_user.filter(|s| !s.trim().is_empty()) {
            u.trim().to_string()
        } else if let Some(ref s) = self.signer {
            s.master_user_address().to_string()
        } else {
            env::var("HL_ACCOUNT_ADDRESS")
                .or_else(|_| env::var("HYPERLIQUID_ACCOUNT_ADDRESS"))
                .ok()
                .filter(|s| !s.trim().is_empty())
                .or_else(|| {
                    // DRY_RUN 或只读查仓若仅配了私钥未配显式地址，按私钥推导主地址（绝不打印私钥）
                    env::var("HL_PRIVATE_KEY")
                        .or_else(|_| env::var("HYPERLIQUID_PRIVATE_KEY"))
                        .ok()
                        .and_then(|pk| HlL1Signer::from_hex_key(&pk, None, None, true).ok())
                        .map(|s| s.master_user_address().to_string())
                })
                .context(
                    "missing Hyperliquid user address (set HL_ACCOUNT_ADDRESS or HL_PRIVATE_KEY)",
                )?
        };

        let info_url = format!("{}/info", self.rest_base);
        let raw: Value = self
            .http
            .post(&info_url)
            .json(&json!({
                "type": "clearinghouseState",
                "user": user_addr,
                "dex": self.dex_name,
            }))
            .send()
            .await
            .context("POST /info clearinghouseState(dex) failed")?
            .error_for_status()?
            .json()
            .await?;

        parse_hl_clearinghouse_state(&raw, &self.dex_name)
    }
}

pub fn parse_hl_order_response(raw: &Value, rtt_ms: f64) -> Result<HlIocFillResult> {
    let status = raw.get("status").and_then(Value::as_str).unwrap_or("");
    if status != "ok" {
        bail!("Hyperliquid /exchange returned status != ok: {raw}");
    }
    let first_status = raw
        .pointer("/response/data/statuses/0")
        .context("missing /response/data/statuses/0 in Hyperliquid order response")?;

    if let Some(filled) = first_status.get("filled") {
        let total_sz = parse_str_or_num(filled.get("totalSz"))
            .context("missing filled.totalSz")?;
        let avg_px = parse_str_or_num(filled.get("avgPx"))
            .context("missing filled.avgPx")?;
        let oid = filled.get("oid").and_then(Value::as_u64);
        return Ok(HlIocFillResult {
            oid,
            filled_sz: total_sz,
            avg_px,
            rtt_ms,
            raw_status: "filled".to_string(),
        });
    }

    if let Some(err_msg) = first_status.get("error").and_then(Value::as_str) {
        // IOC 未吃中滞后单（如对方刚撤走）在 HL 会返回 `Order could not immediately match...`，属于正常 MISS（0 成交）
        let lower = err_msg.to_ascii_lowercase();
        if lower.contains("immediately match") || lower.contains("ioc") {
            return Ok(HlIocFillResult {
                oid: None,
                filled_sz: 0.0,
                avg_px: 0.0,
                rtt_ms,
                raw_status: format!("ioc_miss: {err_msg}"),
            });
        }
        bail!("Hyperliquid order rejected: {err_msg}");
    }

    if let Some(resting) = first_status.get("resting") {
        let oid = resting.get("oid").and_then(Value::as_u64);
        return Ok(HlIocFillResult {
            oid,
            filled_sz: 0.0,
            avg_px: 0.0,
            rtt_ms,
            raw_status: "resting".to_string(),
        });
    }

    Ok(HlIocFillResult {
        oid: None,
        filled_sz: 0.0,
        avg_px: 0.0,
        rtt_ms,
        raw_status: first_status.to_string(),
    })
}

fn parse_str_or_num(v: Option<&Value>) -> Option<f64> {
    let val = v?;
    val.as_f64()
        .or_else(|| val.as_str().and_then(|s| s.parse::<f64>().ok()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use k256::ecdsa::{RecoveryId, Signature, VerifyingKey};

    #[test]
    fn computes_hip3_dynamic_asset_id_and_growth_mode() {
        let perp_dexs = json!([
            null,
            { "name": "xyz", "fullName": "TradeXYZ" },
            { "name": "io", "fullName": "Entropy" }
        ]);
        let dex_idx = parse_perp_dex_index(&perp_dexs, "io").unwrap();
        assert_eq!(dex_idx, 2);

        let io_meta = json!({
            "universe": [
                { "name": "io:NVDA", "szDecimals": 2, "maxLeverage": 10, "growthMode": "enabled" },
                { "name": "MU", "szDecimals": 1, "maxLeverage": 10, "growthMode": true },
                { "name": "io:LEGACY", "szDecimals": 2, "growthMode": "disabled" }
            ]
        });
        let map = parse_hip3_dex_meta(&io_meta, "io", dex_idx).unwrap();
        // 100_000 + 2 * 10_000 + 0 = 120_000
        let nvda = &map["io:NVDA"];
        assert_eq!(nvda.asset_id, 120_000);
        assert_eq!(nvda.sz_decimals, 2);
        assert!(nvda.growth_mode_enabled);

        // 100_000 + 2 * 10_000 + 1 = 120_001
        let mu = &map["io:MU"];
        assert_eq!(mu.asset_id, 120_001);
        assert!(mu.growth_mode_enabled);

        let leg = &map["io:LEGACY"];
        assert_eq!(leg.asset_id, 120_002);
        assert!(!leg.growth_mode_enabled);
    }

    #[test]
    fn formats_hl_wire_numbers_with_5_sig_figs_and_no_trailing_zeros() {
        // sz_decimals = 2 => max price decimals = 4，5 位有效数字：138.456 -> 138.45 (Buy floor)
        assert_eq!(
            format_hl_perp_price(138.456, 2, Side::Buy).unwrap(),
            "138.45"
        );
        assert_eq!(
            format_hl_perp_price(138.400, 2, Side::Sell).unwrap(),
            "138.4"
        );
        assert_eq!(format_hl_size(1.239, 2).unwrap(), "1.23");
        assert_eq!(format_hl_size(2.000, 2).unwrap(), "2");
    }

    #[test]
    fn eip712_phantom_agent_signature_recovers_exact_signer_address() {
        // 使用标准测试向量私钥（非任何真实资金密钥）验证 msgpack named map + EIP-712 可恢复签名闭环
        let test_pk = "0x4c0883a69102937d6231471b5dbb6204fe5129617082792ae468d01a3f362318";
        let signer = HlL1Signer::from_hex_key(test_pk, None, None, true).unwrap();
        assert_eq!(
            signer.signer_address().to_ascii_lowercase(),
            "0x2c7536e3605d9c16a7a3d7b1898e529396a65c23"
        );

        let action = HlOrderAction {
            action_type: "order".to_string(),
            orders: vec![HlOrderWire {
                asset: 120_000,
                is_buy: true,
                limit_px: "138.5".to_string(),
                sz: "0.45".to_string(),
                reduce_only: false,
                order_type: HlOrderTypeWire {
                    limit: HlLimitTifWire {
                        tif: "Ioc".to_string(),
                    },
                },
                cloid: None,
            }],
            grouping: "na".to_string(),
        };

        // 验证 rmp_serde::to_vec_named 首字节为 fixmap (0x83 = 3 个键值对: type, orders, grouping) 而非数组！
        let packed = rmp_serde::to_vec_named(&action).unwrap();
        assert_eq!(packed[0], 0x83, "must encode as 3-key msgpack map");

        let nonce = 1_733_650_000_123_u64;
        let (sig_wire, _) = signer.sign_order_action(&action, nonce).unwrap();
        assert!(sig_wire.v == 27 || sig_wire.v == 28);

        // 独立验证服务端公钥恢复地址 == signer_address
        let action_hash = compute_l1_action_hash(&action, nonce, None).unwrap();
        let digest = compute_phantom_agent_digest(&action_hash, true);
        let mut rs = [0u8; 64];
        rs[0..32].copy_from_slice(&hex::decode(&sig_wire.r[2..]).unwrap());
        rs[32..64].copy_from_slice(&hex::decode(&sig_wire.s[2..]).unwrap());
        let sig = Signature::from_slice(&rs).unwrap();
        let recid = RecoveryId::from_byte(sig_wire.v - 27).unwrap();
        let recovered = VerifyingKey::recover_from_prehash(&digest, &sig, recid).unwrap();
        let pub_pt = recovered.to_encoded_point(false);
        let rec_addr = format!("0x{}", hex::encode(&keccak256(&pub_pt.as_bytes()[1..65])[12..32]));
        assert_eq!(rec_addr, signer.signer_address());
    }

    #[test]
    fn parses_hip3_clearinghouse_state_positions() {
        let raw = json!({
            "marginSummary": { "accountValue": "210.45" },
            "withdrawable": "155.12",
            "assetPositions": [
                {
                    "type": "oneWay",
                    "position": {
                        "coin": "io:NVDA",
                        "szi": "1.516",
                        "entryPx": "131.68",
                        "positionValue": "195.28",
                        "unrealizedPnl": "-4.35"
                    }
                },
                {
                    "type": "oneWay",
                    "position": {
                        "coin": "MU",
                        "szi": "0.169",
                        "entryPx": "673.40",
                        "positionValue": "110.30",
                        "unrealizedPnl": "-3.50"
                    }
                }
            ]
        });
        let snap = parse_hl_clearinghouse_state(&raw, "io").unwrap();
        assert!((snap.account_value_usd - 210.45).abs() < 1e-6);
        assert!((snap.signed_position("io:NVDA") - 1.516).abs() < 1e-8);
        assert!((snap.signed_position("io:MU") - 0.169).abs() < 1e-8);
        assert!((snap.signed_position("io:INTC") - 0.0).abs() < 1e-8);
    }
}
