use crate::sniper::strategy::VenueBbo;
use crate::sniper::BANNED_SYMBOLS;
use anyhow::{bail, ensure, Context, Result};
use core_signals::Side;
use libloading::Library;
use reqwest::Client;
use serde_json::Value;
use std::collections::{BTreeMap, HashMap};
use std::env;
use std::ffi::{c_char, c_int, c_longlong, c_uchar, CStr, CString};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicI64, AtomicU64, Ordering};
use std::sync::Mutex;
use std::time::{Duration, Instant};

/// Lighter SDK 硬坑常量：市价/限价 IOC 必须显式传 `order_expiry = 0` (`DEFAULT_IOC_EXPIRY`)
pub const LIGHTER_DEFAULT_IOC_EXPIRY: i64 = 0;
pub const LIGHTER_ORDER_TYPE_LIMIT: i32 = 0;
pub const LIGHTER_ORDER_TYPE_MARKET: i32 = 1;
pub const LIGHTER_TIF_IOC: i32 = 0;
pub const LIGHTER_TX_TYPE_CREATE_ORDER: u8 = 14;
pub const LIGHTER_MAINNET_CHAIN_ID: i32 = 304;

/// 从 Lighter `/api/v1/orderBookDetails` 动态解析的市场规格（严禁硬编码 market_id 或精度）
#[derive(Debug, Clone)]
pub struct LighterMarketSpec {
    pub symbol: String,
    pub market_id: u32,
    pub size_decimals: u32,
    pub price_decimals: u32,
    pub min_base_amount: f64,
    pub min_quote_amount: f64,
}

impl LighterMarketSpec {
    pub fn scale_base_amount(&self, size: f64) -> Result<i64> {
        ensure!(size.is_finite() && size > 0.0, "invalid Lighter base size {size}");
        let mult = 10_f64.powi(self.size_decimals as i32);
        let scaled = (size * mult).round() as i64;
        ensure!(
            scaled > 0,
            "scaled Lighter base_amount == 0 for size={size}, decimals={}",
            self.size_decimals
        );
        Ok(scaled)
    }

    pub fn scale_price(&self, px: f64, side: Side) -> Result<i32> {
        ensure!(px.is_finite() && px > 0.0, "invalid Lighter price {px}");
        let mult = 10_f64.powi(self.price_decimals as i32);
        let scaled_i64 = match side {
            // 买单 IOC 限价向上取整确保吃单，卖单 IOC 限价向下取整确保吃单
            Side::Buy => (px * mult).ceil() as i64,
            Side::Sell => (px * mult).floor() as i64,
        };
        ensure!(
            scaled_i64 > 0 && scaled_i64 <= i32::MAX as i64,
            "scaled Lighter price {scaled_i64} out of i32 range (raw={px}, decimals={})",
            self.price_decimals
        );
        Ok(scaled_i64 as i32)
    }
}

/// 动态解析 `/api/v1/orderBookDetails`，自动剔除 `QNT` / `OPENAI` 与非 `active` 市场
pub fn parse_lighter_order_book_details(raw: &Value) -> Result<HashMap<String, LighterMarketSpec>> {
    let details = raw
        .get("order_book_details")
        .or_else(|| raw.get("orderBookDetails"))
        .or_else(|| raw.get("data"))
        .and_then(Value::as_array)
        .or_else(|| raw.as_array())
        .context("Lighter /api/v1/orderBookDetails missing array")?;

    let mut out = HashMap::new();
    for item in details {
        let status_ok = item
            .get("status")
            .and_then(Value::as_str)
            .map(|s| s.eq_ignore_ascii_case("active"))
            .unwrap_or(true);
        if !status_ok {
            continue;
        }

        let raw_sym = item
            .get("symbol")
            .and_then(Value::as_str)
            .unwrap_or("")
            .trim()
            .to_ascii_uppercase();
        if raw_sym.is_empty() {
            continue;
        }
        let base_sym = raw_sym
            .split(['-', '/', '_'])
            .next()
            .unwrap_or(&raw_sym)
            .to_string();

        if BANNED_SYMBOLS
            .iter()
            .any(|b| raw_sym.contains(b) || base_sym == *b)
        {
            continue;
        }

        let Some(market_id_u64) = parse_u64(item.get("market_id").or_else(|| item.get("marketId")))
        else {
            continue;
        };
        let size_decimals = parse_u64(
            item.get("size_decimals")
                .or_else(|| item.get("supported_size_decimals"))
                .or_else(|| item.get("sizeDecimals")),
        )
        .unwrap_or(4) as u32;
        let price_decimals = parse_u64(
            item.get("price_decimals")
                .or_else(|| item.get("supported_price_decimals"))
                .or_else(|| item.get("priceDecimals")),
        )
        .unwrap_or(2) as u32;
        let min_base_amount = parse_f64(item.get("min_base_amount")).unwrap_or(0.0);
        let min_quote_amount = parse_f64(item.get("min_quote_amount")).unwrap_or(0.0);

        let spec = LighterMarketSpec {
            symbol: base_sym.clone(),
            market_id: market_id_u64 as u32,
            size_decimals,
            price_decimals,
            min_base_amount,
            min_quote_amount,
        };
        out.insert(base_sym, spec.clone());
        if raw_sym != spec.symbol {
            out.insert(raw_sym, spec);
        }
    }

    ensure!(
        !out.is_empty(),
        "parsed 0 active markets from Lighter /api/v1/orderBookDetails"
    );
    Ok(out)
}

/// Lighter 本地增量订单簿（修复旧版 `!synced` 返回 `true` 及缺失 `nonce` 绕过校验的两处隐患）
#[derive(Debug, Default, Clone)]
pub struct LighterIncrementalBook {
    bids: BTreeMap<i64, f64>,
    asks: BTreeMap<i64, f64>,
    nonce: Option<u64>,
    synced: bool,
}

impl LighterIncrementalBook {
    const PX_SCALE: f64 = 1e8;

    #[inline]
    fn to_key(px: f64) -> i64 {
        (px * Self::PX_SCALE).round() as i64
    }

    #[inline]
    fn from_key(k: i64) -> f64 {
        (k as f64) / Self::PX_SCALE
    }

    pub fn reset(&mut self) {
        self.bids.clear();
        self.asks.clear();
        self.nonce = None;
        self.synced = false;
    }

    fn apply_levels(side: &mut BTreeMap<i64, f64>, levels: &[Value], is_snapshot: bool) {
        for lvl in levels {
            let px = parse_f64(lvl.get("price"))
                .or_else(|| parse_f64(lvl.get("px")))
                .or_else(|| lvl.get(0).and_then(|v| parse_f64(Some(v))));
            let sz = parse_f64(lvl.get("size"))
                .or_else(|| parse_f64(lvl.get("sz")))
                .or_else(|| parse_f64(lvl.get("remaining_base_amount")))
                .or_else(|| lvl.get(1).and_then(|v| parse_f64(Some(v))));
            let (Some(p), Some(s)) = (px, sz) else {
                continue;
            };
            if !p.is_finite() || p <= 0.0 || !s.is_finite() {
                continue;
            }
            let k = Self::to_key(p);
            if s <= 0.0 {
                if !is_snapshot {
                    side.remove(&k);
                }
            } else {
                side.insert(k, s);
            }
        }
    }

    /// 应用 `subscribed/order_book` 快照帧；若快照缺少有效 `nonce` 则拒绝标记 synced
    pub fn apply_snapshot(&mut self, ob: &Value) -> bool {
        self.reset();
        let Some(snap_nonce) = parse_u64(ob.get("nonce")) else {
            return false;
        };
        if let Some(bids) = ob.get("bids").and_then(Value::as_array) {
            Self::apply_levels(&mut self.bids, bids, true);
        }
        if let Some(asks) = ob.get("asks").and_then(Value::as_array) {
            Self::apply_levels(&mut self.asks, asks, true);
        }
        self.nonce = Some(snap_nonce);
        self.synced = true;
        true
    }

    /// 应用 `update/order_book` 增量帧：严格要求 `synced == true` 且 `begin_nonce == prev_nonce`
    /// 返回 `false` 时调用方必须立即退订并重订快照！
    pub fn apply_delta(&mut self, ob: &Value) -> bool {
        if !self.synced {
            return false;
        }
        let (Some(prev_nonce), Some(begin_nonce), Some(next_nonce)) = (
            self.nonce,
            parse_u64(ob.get("begin_nonce")),
            parse_u64(ob.get("nonce")),
        ) else {
            self.reset();
            return false;
        };
        if begin_nonce != prev_nonce || next_nonce < begin_nonce {
            self.reset();
            return false;
        }
        if let Some(bids) = ob.get("bids").and_then(Value::as_array) {
            Self::apply_levels(&mut self.bids, bids, false);
        }
        if let Some(asks) = ob.get("asks").and_then(Value::as_array) {
            Self::apply_levels(&mut self.asks, asks, false);
        }
        self.nonce = Some(next_nonce);
        true
    }

    pub fn top_bbo(&self, ts_ms: u64) -> Option<VenueBbo> {
        if !self.synced {
            return None;
        }
        let (&bid_k, &bid_sz) = self.bids.iter().next_back()?;
        let (&ask_k, &ask_sz) = self.asks.iter().next()?;
        if bid_k <= 0 || ask_k <= bid_k {
            return None;
        }
        Some(VenueBbo {
            bid_px: Self::from_key(bid_k),
            bid_sz,
            ask_px: Self::from_key(ask_k),
            ask_sz,
            ts_ms,
        })
    }
}

// =====================================================================
// Lighter 官方 Go Shared Library (`.so`) C-ABI 校验器与 FFI 签名器
// 实盘防段错误核心机制：启动时解析本机 `signer_client.py` 的 `SignCreateOrder.argtypes`
// 与 `restype`，与编译内置 ABI 原型逐项精确比对，失配时在 FFI 调用前直接阻断！
// =====================================================================

#[repr(C)]
#[derive(Debug, Copy, Clone)]
pub struct RawStrOrErr {
    pub str_ptr: *const c_char,
    pub err_ptr: *const c_char,
}

#[repr(C)]
#[derive(Debug, Copy, Clone)]
pub struct RawSignedTxResponse {
    pub tx_type: c_uchar,
    pub tx_info: *const c_char,
    pub tx_hash: *const c_char,
    pub message_to_sign: *const c_char,
    pub err: *const c_char,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LighterAbiVariant {
    /// 旧版 12 参数 -> `StrOrErr`
    /// `(market_idx: i32, client_oid: i64, base_amt: i64, price: i32, is_ask: i32, order_type: i32, tif: i32, reduce_only: i32, trigger_px: i32, expiry: i64, nonce: i64, api_key_idx: i32)`
    V12StrOrErr,
    /// 过渡 13 参数 -> `StrOrErr`（末尾追加 `account_index: i64`）
    V13StrOrErr,
    /// 14 参数 -> `SignedTxResponse`（含 `skip_nonce: u8/i32`, `nonce`, `api_key_index`, `account_index`）
    V14SignedTx,
    /// 17 参数 -> `SignedTxResponse`（含 integrator 3 字段 + `skip_nonce: u8`, `nonce: i64`, `api_key_idx: i32`, `account_idx: i64`）
    V17SignedTx,
    /// 最新 19 参数 -> `SignedTxResponse`
    /// `[i64, i64, i64, i32, i32, i32, i32, i32, i32, i64, i64, i32, i32, u8, u8, u8, i64, i32, i64]`
    V19SignedTx,
}

#[derive(Debug, Clone)]
pub struct SignerPyInspection {
    pub argtypes: Vec<String>,
    pub restype: String,
    pub matched_variant: Option<LighterAbiVariant>,
}

impl LighterAbiVariant {
    pub fn expected_signature(self) -> (&'static [&'static str], &'static str) {
        match self {
            Self::V12StrOrErr => (
                &[
                    "c_int",
                    "c_longlong",
                    "c_longlong",
                    "c_int",
                    "c_int",
                    "c_int",
                    "c_int",
                    "c_int",
                    "c_int",
                    "c_longlong",
                    "c_longlong",
                    "c_int",
                ],
                "StrOrErr",
            ),
            Self::V13StrOrErr => (
                &[
                    "c_int",
                    "c_longlong",
                    "c_longlong",
                    "c_int",
                    "c_int",
                    "c_int",
                    "c_int",
                    "c_int",
                    "c_int",
                    "c_longlong",
                    "c_longlong",
                    "c_int",
                    "c_longlong",
                ],
                "StrOrErr",
            ),
            Self::V14SignedTx => (
                &[
                    "c_int",
                    "c_longlong",
                    "c_longlong",
                    "c_int",
                    "c_int",
                    "c_int",
                    "c_int",
                    "c_int",
                    "c_int",
                    "c_longlong",
                    "c_uint8",
                    "c_longlong",
                    "c_int",
                    "c_longlong",
                ],
                "SignedTxResponse",
            ),
            Self::V17SignedTx => (
                &[
                    "c_int",
                    "c_longlong",
                    "c_longlong",
                    "c_int",
                    "c_int",
                    "c_int",
                    "c_int",
                    "c_int",
                    "c_int",
                    "c_longlong",
                    "c_longlong",
                    "c_int",
                    "c_int",
                    "c_uint8",
                    "c_longlong",
                    "c_int",
                    "c_longlong",
                ],
                "SignedTxResponse",
            ),
            Self::V19SignedTx => (
                &[
                    "c_longlong",
                    "c_longlong",
                    "c_longlong",
                    "c_int",
                    "c_int",
                    "c_int",
                    "c_int",
                    "c_int",
                    "c_int",
                    "c_longlong",
                    "c_longlong",
                    "c_int",
                    "c_int",
                    "c_uint8",
                    "c_uint8",
                    "c_uint8",
                    "c_longlong",
                    "c_int",
                    "c_longlong",
                ],
                "SignedTxResponse",
            ),
        }
    }

    pub fn from_env_name(name: &str) -> Result<Self> {
        match name.trim().to_ascii_lowercase().as_str() {
            "v12" | "v12_str_or_err" => Ok(Self::V12StrOrErr),
            "v13" | "v13_str_or_err" => Ok(Self::V13StrOrErr),
            "v14" | "v14_signed_tx" => Ok(Self::V14SignedTx),
            "v17" | "v17_signed_tx" => Ok(Self::V17SignedTx),
            "v19" | "v19_signed_tx" => Ok(Self::V19SignedTx),
            other => bail!("unknown LIGHTER_ABI_VARIANT '{other}'"),
        }
    }
}

fn normalize_ctype_token(tok: &str) -> String {
    let t = tok
        .trim()
        .trim_end_matches(',')
        .rsplit('.')
        .next()
        .unwrap_or(tok)
        .trim();
    match t {
        "c_int64" | "c_long" => "c_longlong".to_string(),
        "c_int32" => "c_int".to_string(),
        "c_ubyte" | "c_bool" => "c_uint8".to_string(),
        other => other.to_string(),
    }
}

/// 解析本机 `signer_client.py` 源码中的 `SignCreateOrder.argtypes` 与 `SignCreateOrder.restype`
pub fn inspect_signer_client_py_source(py_src: &str) -> Result<SignerPyInspection> {
    let arg_marker = "SignCreateOrder.argtypes";
    let start_idx = py_src
        .find(arg_marker)
        .context("could not find 'SignCreateOrder.argtypes' in signer_client.py")?;
    let after_marker = &py_src[start_idx + arg_marker.len()..];
    let open_bracket = after_marker
        .find('[')
        .context("missing '[' after SignCreateOrder.argtypes")?;
    let inside = &after_marker[open_bracket + 1..];
    let close_bracket = inside
        .find(']')
        .context("missing ']' closing SignCreateOrder.argtypes")?;
    let list_body = &inside[..close_bracket];

    let mut argtypes = Vec::new();
    for line in list_body.lines() {
        let code = line.split('#').next().unwrap_or("").trim();
        for part in code.split(',') {
            let p = part.trim();
            if !p.is_empty() {
                argtypes.push(normalize_ctype_token(p));
            }
        }
    }
    ensure!(
        !argtypes.is_empty(),
        "parsed 0 ctypes from SignCreateOrder.argtypes"
    );

    // 提取 SignCreateOrder.restype
    let res_marker = "SignCreateOrder.restype";
    let restype = if let Some(r_idx) = py_src.find(res_marker) {
        let after_res = &py_src[r_idx + res_marker.len()..];
        let first_line = after_res.lines().next().unwrap_or("");
        let rhs = first_line
            .split('=')
            .nth(1)
            .unwrap_or("")
            .split('#')
            .next()
            .unwrap_or("")
            .trim();
        normalize_ctype_token(rhs)
    } else {
        "Unknown".to_string()
    };

    let candidates = [
        LighterAbiVariant::V12StrOrErr,
        LighterAbiVariant::V13StrOrErr,
        LighterAbiVariant::V14SignedTx,
        LighterAbiVariant::V17SignedTx,
        LighterAbiVariant::V19SignedTx,
    ];
    let matched_variant = candidates.into_iter().find(|v| {
        let (exp_args, exp_res) = v.expected_signature();
        exp_res == restype
            && exp_args.len() == argtypes.len()
            && exp_args
                .iter()
                .zip(argtypes.iter())
                .all(|(e, a)| *e == a.as_str())
    });

    Ok(SignerPyInspection {
        argtypes,
        restype,
        matched_variant,
    })
}

pub fn inspect_signer_client_py_file(path: &Path) -> Result<SignerPyInspection> {
    let content = std::fs::read_to_string(path)
        .with_context(|| format!("failed to read signer_client.py at {}", path.display()))?;
    inspect_signer_client_py_source(&content)
}

#[derive(Debug, Clone)]
pub struct SignedLighterTx {
    pub tx_type: u8,
    pub tx_info: String,
    pub tx_hash: Option<String>,
}

#[derive(Debug, Clone)]
pub struct LighterOrderSignParams {
    pub market_index: u32,
    pub client_order_index: i64,
    pub base_amount: i64,
    pub price: i32,
    pub is_ask: bool,
    pub order_type: i32,
    pub time_in_force: i32,
    pub reduce_only: bool,
    pub trigger_price: i32,
    /// IOC 强制传 0 (`LIGHTER_DEFAULT_IOC_EXPIRY`)
    pub order_expiry: i64,
    pub nonce: i64,
    pub api_key_index: i32,
    pub account_index: i64,
}

/// 零 Python 运行时 Lighter `.so` FFI 签名器
/// Go cgo 运行时非任意并发重入安全，外层加轻量级 `Mutex`（单次微秒级，零阻塞竞争）
pub struct LighterFfiSigner {
    lib: Library,
    ffi_lock: Mutex<()>,
    abi: LighterAbiVariant,
    api_key_index: i32,
    account_index: i64,
}

impl LighterFfiSigner {
    /// 加载 `.so` 并强制校验 `signer_client.py` C-ABI 参数表，杜绝版本错位段错误！
    pub fn load_verified(
        so_path: &Path,
        signer_client_py_path: Option<&Path>,
        rest_url: &str,
        api_private_key: &str,
        chain_id: i32,
        api_key_index: i32,
        account_index: i64,
    ) -> Result<Self> {
        ensure!(
            so_path.exists(),
            "Lighter signer shared library not found at {}",
            so_path.display()
        );

        // 1. 优先从本机 signer_client.py 自动校验并锁定 C-ABI
        let abi = if let Some(py_path) = signer_client_py_path {
            let report = inspect_signer_client_py_file(py_path)?;
            match report.matched_variant {
                Some(v) => v,
                None => bail!(
                    "C-ABI MISMATCH against {}: detected {} args {:?} -> restype='{}', none of compiled Rust trampolines match! Refusing to call FFI to prevent SIGSEGV.",
                    py_path.display(),
                    report.argtypes.len(),
                    report.argtypes,
                    report.restype
                ),
            }
        } else if let Some(auto_py) = discover_sibling_signer_client_py(so_path) {
            let report = inspect_signer_client_py_file(&auto_py)?;
            match report.matched_variant {
                Some(v) => v,
                None => bail!(
                    "C-ABI MISMATCH against auto-discovered {}: detected {} args {:?} -> restype='{}'! Refusing to call FFI.",
                    auto_py.display(),
                    report.argtypes.len(),
                    report.argtypes,
                    report.restype
                ),
            }
        } else if let Ok(explicit) = env::var("LIGHTER_ABI_VARIANT") {
            LighterAbiVariant::from_env_name(&explicit)?
        } else {
            bail!(
                "Mandatory pre-flight safety check: neither LIGHTER_SIGNER_CLIENT_PY (to verify SignCreateOrder C-ABI) nor explicit LIGHTER_ABI_VARIANT was provided"
            );
        };

        // SAFETY: 在通过 C-ABI 参数表强校验后加载官方 Go cshared 动态库并初始化 CreateClient
        let lib = unsafe {
            Library::new(so_path)
                .with_context(|| format!("dlopen failed for {}", so_path.display()))?
        };

        let c_url = CString::new(rest_url).context("invalid NUL in Lighter rest_url")?;
        let clean_pk = api_private_key
            .trim()
            .strip_prefix("0x")
            .unwrap_or(api_private_key.trim());
        let c_pk = CString::new(clean_pk).context("invalid NUL in Lighter private key")?;

        unsafe {
            type CreateClientFn = unsafe extern "C" fn(
                *const c_char,
                *const c_char,
                c_int,
                c_int,
                c_longlong,
            ) -> *const c_char;

            let create_client: libloading::Symbol<CreateClientFn> = lib
                .get(b"CreateClient\0")
                .context("symbol 'CreateClient' not found in Lighter .so")?;
            let err_ptr = create_client(
                c_url.as_ptr(),
                c_pk.as_ptr(),
                chain_id as c_int,
                api_key_index as c_int,
                account_index as c_longlong,
            );
            if let Some(err_str) = ptr_to_opt_string(err_ptr) {
                if !err_str.is_empty() {
                    bail!("Lighter CreateClient FFI error: {err_str}");
                }
            }
        }

        Ok(Self {
            lib,
            ffi_lock: Mutex::new(()),
            abi,
            api_key_index,
            account_index,
        })
    }

    pub fn abi_variant(&self) -> LighterAbiVariant {
        self.abi
    }

    pub fn api_key_index(&self) -> i32 {
        self.api_key_index
    }

    pub fn account_index(&self) -> i64 {
        self.account_index
    }

    /// 微秒级本地 FFI 签名（零网络、零 Python 解释器开销）
    pub fn sign_create_order(&self, p: &LighterOrderSignParams) -> Result<SignedLighterTx> {
        let _guard = self
            .ffi_lock
            .lock()
            .map_err(|_| anyhow::anyhow!("Lighter FFI mutex poisoned"))?;

        let is_ask_i32: c_int = if p.is_ask { 1 } else { 0 };
        let ro_i32: c_int = if p.reduce_only { 1 } else { 0 };

        unsafe {
            match self.abi {
                LighterAbiVariant::V12StrOrErr => {
                    type Fn12 = unsafe extern "C" fn(
                        c_int,
                        c_longlong,
                        c_longlong,
                        c_int,
                        c_int,
                        c_int,
                        c_int,
                        c_int,
                        c_int,
                        c_longlong,
                        c_longlong,
                        c_int,
                    ) -> RawStrOrErr;
                    let func: libloading::Symbol<Fn12> =
                        self.lib.get(b"SignCreateOrder\0")?;
                    let raw = func(
                        p.market_index as c_int,
                        p.client_order_index as c_longlong,
                        p.base_amount as c_longlong,
                        p.price as c_int,
                        is_ask_i32,
                        p.order_type as c_int,
                        p.time_in_force as c_int,
                        ro_i32,
                        p.trigger_price as c_int,
                        p.order_expiry as c_longlong,
                        p.nonce as c_longlong,
                        p.api_key_index as c_int,
                    );
                    decode_str_or_err(raw)
                }
                LighterAbiVariant::V13StrOrErr => {
                    type Fn13 = unsafe extern "C" fn(
                        c_int,
                        c_longlong,
                        c_longlong,
                        c_int,
                        c_int,
                        c_int,
                        c_int,
                        c_int,
                        c_int,
                        c_longlong,
                        c_longlong,
                        c_int,
                        c_longlong,
                    ) -> RawStrOrErr;
                    let func: libloading::Symbol<Fn13> =
                        self.lib.get(b"SignCreateOrder\0")?;
                    let raw = func(
                        p.market_index as c_int,
                        p.client_order_index as c_longlong,
                        p.base_amount as c_longlong,
                        p.price as c_int,
                        is_ask_i32,
                        p.order_type as c_int,
                        p.time_in_force as c_int,
                        ro_i32,
                        p.trigger_price as c_int,
                        p.order_expiry as c_longlong,
                        p.nonce as c_longlong,
                        p.api_key_index as c_int,
                        p.account_index as c_longlong,
                    );
                    decode_str_or_err(raw)
                }
                LighterAbiVariant::V14SignedTx => {
                    type Fn14 = unsafe extern "C" fn(
                        c_int,
                        c_longlong,
                        c_longlong,
                        c_int,
                        c_int,
                        c_int,
                        c_int,
                        c_int,
                        c_int,
                        c_longlong,
                        c_uchar,
                        c_longlong,
                        c_int,
                        c_longlong,
                    ) -> RawSignedTxResponse;
                    let func: libloading::Symbol<Fn14> =
                        self.lib.get(b"SignCreateOrder\0")?;
                    let raw = func(
                        p.market_index as c_int,
                        p.client_order_index as c_longlong,
                        p.base_amount as c_longlong,
                        p.price as c_int,
                        is_ask_i32,
                        p.order_type as c_int,
                        p.time_in_force as c_int,
                        ro_i32,
                        p.trigger_price as c_int,
                        p.order_expiry as c_longlong,
                        0, // skip_nonce = false
                        p.nonce as c_longlong,
                        p.api_key_index as c_int,
                        p.account_index as c_longlong,
                    );
                    decode_signed_tx_response(raw)
                }
                LighterAbiVariant::V17SignedTx => {
                    type Fn17 = unsafe extern "C" fn(
                        c_int,
                        c_longlong,
                        c_longlong,
                        c_int,
                        c_int,
                        c_int,
                        c_int,
                        c_int,
                        c_int,
                        c_longlong,
                        c_longlong,
                        c_int,
                        c_int,
                        c_uchar,
                        c_longlong,
                        c_int,
                        c_longlong,
                    ) -> RawSignedTxResponse;
                    let func: libloading::Symbol<Fn17> =
                        self.lib.get(b"SignCreateOrder\0")?;
                    let raw = func(
                        p.market_index as c_int,
                        p.client_order_index as c_longlong,
                        p.base_amount as c_longlong,
                        p.price as c_int,
                        is_ask_i32,
                        p.order_type as c_int,
                        p.time_in_force as c_int,
                        ro_i32,
                        p.trigger_price as c_int,
                        p.order_expiry as c_longlong,
                        0, // integrator_account_index
                        0, // integrator_taker_fee
                        0, // integrator_maker_fee
                        0, // skip_nonce = false
                        p.nonce as c_longlong,
                        p.api_key_index as c_int,
                        p.account_index as c_longlong,
                    );
                    decode_signed_tx_response(raw)
                }
                LighterAbiVariant::V19SignedTx => {
                    type Fn19 = unsafe extern "C" fn(
                        c_longlong,
                        c_longlong,
                        c_longlong,
                        c_int,
                        c_int,
                        c_int,
                        c_int,
                        c_int,
                        c_int,
                        c_longlong,
                        c_longlong,
                        c_int,
                        c_int,
                        c_uchar,
                        c_uchar,
                        c_uchar,
                        c_longlong,
                        c_int,
                        c_longlong,
                    ) -> RawSignedTxResponse;
                    let func: libloading::Symbol<Fn19> =
                        self.lib.get(b"SignCreateOrder\0")?;
                    let raw = func(
                        p.market_index as c_longlong,
                        p.client_order_index as c_longlong,
                        p.base_amount as c_longlong,
                        p.price as c_int,
                        is_ask_i32,
                        p.order_type as c_int,
                        p.time_in_force as c_int,
                        ro_i32,
                        p.trigger_price as c_int,
                        p.order_expiry as c_longlong,
                        0, // integrator_account_index
                        0, // integrator_taker_fee
                        0, // integrator_maker_fee
                        0,
                        0,
                        0, // skip_nonce = false
                        p.nonce as c_longlong,
                        p.api_key_index as c_int,
                        p.account_index as c_longlong,
                    );
                    decode_signed_tx_response(raw)
                }
            }
        }
    }
}

unsafe fn ptr_to_opt_string(ptr: *const c_char) -> Option<String> {
    if ptr.is_null() {
        None
    } else {
        Some(CStr::from_ptr(ptr).to_string_lossy().into_owned())
    }
}

unsafe fn decode_str_or_err(raw: RawStrOrErr) -> Result<SignedLighterTx> {
    if let Some(err) = ptr_to_opt_string(raw.err_ptr) {
        if !err.is_empty() {
            bail!("Lighter SignCreateOrder error: {err}");
        }
    }
    let tx_info = ptr_to_opt_string(raw.str_ptr)
        .filter(|s| !s.is_empty())
        .context("Lighter SignCreateOrder returned empty tx_info")?;
    Ok(SignedLighterTx {
        tx_type: LIGHTER_TX_TYPE_CREATE_ORDER,
        tx_info,
        tx_hash: None,
    })
}

unsafe fn decode_signed_tx_response(raw: RawSignedTxResponse) -> Result<SignedLighterTx> {
    if let Some(err) = ptr_to_opt_string(raw.err) {
        if !err.is_empty() {
            bail!("Lighter SignCreateOrder error: {err}");
        }
    }
    let tx_info = ptr_to_opt_string(raw.tx_info)
        .filter(|s| !s.is_empty())
        .context("Lighter SignCreateOrder returned empty tx_info")?;
    let tx_type = if raw.tx_type == 0 {
        LIGHTER_TX_TYPE_CREATE_ORDER
    } else {
        raw.tx_type
    };
    Ok(SignedLighterTx {
        tx_type,
        tx_info,
        tx_hash: ptr_to_opt_string(raw.tx_hash).filter(|s| !s.is_empty()),
    })
}

fn discover_sibling_signer_client_py(so_path: &Path) -> Option<PathBuf> {
    let dir = so_path.parent()?;
    let c1 = dir.join("signer_client.py");
    if c1.exists() {
        return Some(c1);
    }
    let c2 = dir.parent()?.join("signer_client.py");
    if c2.exists() {
        return Some(c2);
    }
    None
}

#[derive(Debug, Clone)]
pub struct LighterPositionEntry {
    pub market_id: u32,
    pub symbol: String,
    /// 带符号净仓（多头 > 0，空头 < 0，由 Lighter `sign` * `position` 计算）
    pub signed_position: f64,
    pub avg_entry_price: f64,
    pub position_value_usd: f64,
    pub unrealized_pnl_usd: f64,
    pub pending_order_count: u64,
}

#[derive(Debug, Clone, Default)]
pub struct LighterAccountSnapshot {
    pub account_index: i64,
    pub account_type: i32,
    pub collateral_usd: f64,
    pub available_balance_usd: f64,
    pub total_asset_value_usd: f64,
    pub pending_order_count: u64,
    pub positions: HashMap<String, LighterPositionEntry>,
}

impl LighterAccountSnapshot {
    pub fn signed_position(&self, symbol: &str) -> f64 {
        self.positions
            .get(&symbol.trim().to_ascii_uppercase())
            .map(|p| p.signed_position)
            .unwrap_or(0.0)
    }
}

#[derive(Debug, Clone)]
pub struct LighterTxFillInfo {
    pub status: i64,
    pub fill_px: f64,
    pub filled_sz: f64,
    pub taker_fee_bps: f64,
}

/// 解析 Lighter `/api/v1/account?by=index&value=...` 真实账户快照与各标的带符号持仓
pub fn parse_lighter_account_snapshot(raw: &Value) -> Result<LighterAccountSnapshot> {
    let acct = raw
        .get("accounts")
        .and_then(Value::as_array)
        .and_then(|arr| arr.first())
        .unwrap_or(raw);
    ensure!(
        acct.is_object(),
        "Lighter /api/v1/account response missing account object"
    );

    let account_index = acct
        .get("account_index")
        .or_else(|| acct.get("index"))
        .and_then(Value::as_i64)
        .unwrap_or(0);
    let account_type = acct
        .get("account_type")
        .and_then(Value::as_i64)
        .unwrap_or(0) as i32;
    let collateral_usd = parse_f64(acct.get("collateral")).unwrap_or(0.0);
    let available_balance_usd = parse_f64(acct.get("available_balance")).unwrap_or(0.0);
    let total_asset_value_usd = parse_f64(acct.get("total_asset_value")).unwrap_or(collateral_usd);
    let mut total_pending = parse_u64(acct.get("pending_order_count")).unwrap_or(0);

    let mut positions = HashMap::new();
    if let Some(pos_arr) = acct.get("positions").and_then(Value::as_array) {
        for p in pos_arr {
            let sym = p
                .get("symbol")
                .and_then(Value::as_str)
                .unwrap_or("")
                .trim()
                .to_ascii_uppercase();
            if sym.is_empty() {
                continue;
            }
            let market_id = parse_u64(p.get("market_id")).unwrap_or(0) as u32;
            let sign_num = p.get("sign").and_then(Value::as_i64).unwrap_or(1);
            let abs_pos = parse_f64(p.get("position")).unwrap_or(0.0).abs();
            let signed_position = if sign_num < 0 { -abs_pos } else { abs_pos };
            let avg_entry_price = parse_f64(p.get("avg_entry_price")).unwrap_or(0.0);
            let position_value_usd = parse_f64(p.get("position_value")).unwrap_or(0.0);
            let unrealized_pnl_usd = parse_f64(p.get("unrealized_pnl")).unwrap_or(0.0);
            let pending = parse_u64(p.get("pending_order_count")).unwrap_or(0);
            total_pending = total_pending.max(pending);

            positions.insert(
                sym.clone(),
                LighterPositionEntry {
                    market_id,
                    symbol: sym,
                    signed_position,
                    avg_entry_price,
                    position_value_usd,
                    unrealized_pnl_usd,
                    pending_order_count: pending,
                },
            );
        }
    }

    Ok(LighterAccountSnapshot {
        account_index,
        account_type,
        collateral_usd,
        available_balance_usd,
        total_asset_value_usd,
        pending_order_count: total_pending,
        positions,
    })
}

/// 解析 Lighter `/api/v1/tx?by=hash&value=...` 链上真实撮合均价、数量与实收 Taker 费率（bps）
pub fn parse_lighter_tx_fill(
    raw: &Value,
    price_decimals: u32,
    size_decimals: u32,
) -> Option<LighterTxFillInfo> {
    let code = raw.get("code").and_then(Value::as_i64).unwrap_or(0);
    if code != 200 && code != 0 {
        return None;
    }
    let status = raw.get("status").and_then(Value::as_i64).unwrap_or(0);
    let ev_str = raw.get("event_info").and_then(Value::as_str)?;
    if ev_str.trim().is_empty() {
        return None;
    }
    let ev: Value = serde_json::from_str(ev_str).ok()?;
    let px_div = 10_f64.powi(price_decimals as i32);
    let sz_div = 10_f64.powi(size_decimals as i32);

    // 优先提取 taker order ("to") 的精确总成交量 (is - rs)，以及成交明细 ("t" 或 "ts")
    let to_filled = ev.get("to").and_then(|to| {
        let init_s = parse_f64(to.get("is"))?;
        let rem_s = parse_f64(to.get("rs")).unwrap_or(0.0);
        Some(((init_s - rem_s).max(0.0)) / sz_div)
    });

    if let Some(t) = ev.get("t") {
        let raw_px = parse_f64(t.get("p"))?;
        let raw_sz = parse_f64(t.get("s")).unwrap_or(0.0);
        let tf_raw = parse_f64(t.get("tf")).unwrap_or(0.0);
        let filled_sz = to_filled.unwrap_or(raw_sz / sz_div);
        if raw_px > 0.0 && filled_sz > 0.0 {
            return Some(LighterTxFillInfo {
                status,
                fill_px: raw_px / px_div,
                filled_sz,
                // Lighter event_info 中 tf=280 对应 2.80 bps (0.028%)，tf=0 对应 Standard 0 费率
                taker_fee_bps: tf_raw / 100.0,
            });
        }
    }
    None
}

#[derive(Debug, Clone)]
pub struct LighterHedgeResult {
    pub tx_hash: Option<String>,
    pub submitted_base_amount: i64,
    /// 经 `/api/v1/account` 持仓增量闭环核验的真实已对冲张数（杜绝 sendTx=200 但 IOC 0 成交假阳性！）
    pub verified_filled_size: f64,
    pub remaining_unhedged_size: f64,
    pub fully_hedged: bool,
    pub avg_fill_px: Option<f64>,
    pub realized_taker_fee_bps: Option<f64>,
    pub limit_px: f64,
    pub rtt_ms: f64,
    pub attempts: usize,
}

/// Lighter 0 费率 IOC 对冲执行器（内置原子 Nonce 与残仓重试）
pub struct LighterHedgeExecutor {
    http: Client,
    rest_base: String,
    markets: HashMap<String, LighterMarketSpec>,
    signer: Option<LighterFfiSigner>,
    next_nonce: AtomicI64,
    client_oid_seq: AtomicU64,
}

impl LighterHedgeExecutor {
    pub fn new(
        rest_base: impl Into<String>,
        signer: Option<LighterFfiSigner>,
    ) -> Result<Self> {
        let http = Client::builder()
            .tcp_nodelay(true)
            .pool_idle_timeout(Duration::from_secs(90))
            .timeout(Duration::from_secs(6))
            .build()?;
        let seed_oid = (std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis() as u64)
            & 0x7FFF_FFFF;
        Ok(Self {
            http,
            rest_base: rest_base.into().trim_end_matches('/').to_string(),
            markets: HashMap::new(),
            signer,
            next_nonce: AtomicI64::new(-1),
            client_oid_seq: AtomicU64::new(seed_oid),
        })
    }

    pub fn from_env_if_live(rest_base: &str, dry_run: bool) -> Result<Self> {
        if dry_run {
            return Self::new(rest_base, None);
        }
        let so_raw = env::var("LIGHTER_SIGNER_LIB_PATH")
            .context("missing env LIGHTER_SIGNER_LIB_PATH for live Lighter FFI")?;
        let py_raw = env::var("LIGHTER_SIGNER_CLIENT_PY").ok();
        let api_pk = env::var("LIGHTER_API_PRIVATE_KEY")
            .context("missing env LIGHTER_API_PRIVATE_KEY")?;
        let account_index: i64 = env::var("LIGHTER_ACCOUNT_INDEX")
            .context("missing env LIGHTER_ACCOUNT_INDEX")?
            .trim()
            .parse()
            .context("invalid LIGHTER_ACCOUNT_INDEX")?;
        let api_key_index: i32 = env::var("LIGHTER_API_KEY_INDEX")
            .unwrap_or_else(|_| "0".to_string())
            .trim()
            .parse()
            .context("invalid LIGHTER_API_KEY_INDEX")?;
        let chain_id: i32 = env::var("LIGHTER_CHAIN_ID")
            .ok()
            .and_then(|v| v.trim().parse().ok())
            .unwrap_or(LIGHTER_MAINNET_CHAIN_ID);

        let signer = LighterFfiSigner::load_verified(
            Path::new(so_raw.trim()),
            py_raw.as_deref().map(Path::new),
            rest_base,
            &api_pk,
            chain_id,
            api_key_index,
            account_index,
        )?;
        Self::new(rest_base, Some(signer))
    }

    pub fn market_spec(&self, symbol: &str) -> Option<&LighterMarketSpec> {
        self.markets.get(&symbol.to_ascii_uppercase())
    }

    /// 启动时动态拉取 `/api/v1/orderBookDetails`
    pub async fn refresh_markets(&mut self) -> Result<&HashMap<String, LighterMarketSpec>> {
        let url = format!("{}/api/v1/orderBookDetails", self.rest_base);
        let raw: Value = self
            .http
            .get(&url)
            .send()
            .await
            .context("GET /api/v1/orderBookDetails failed")?
            .error_for_status()?
            .json()
            .await?;
        self.markets = parse_lighter_order_book_details(&raw)?;
        Ok(&self.markets)
    }

    /// 从 `/api/v1/nextNonce` 同步初始或错位后的最新 Nonce
    pub async fn sync_nonce(&self) -> Result<i64> {
        let signer = self
            .signer
            .as_ref()
            .context("no LighterFfiSigner configured")?;
        let url = format!(
            "{}/api/v1/nextNonce?account_index={}&api_key_index={}",
            self.rest_base,
            signer.account_index(),
            signer.api_key_index()
        );
        let raw: Value = self
            .http
            .get(&url)
            .send()
            .await
            .context("GET /api/v1/nextNonce failed")?
            .error_for_status()?
            .json()
            .await?;
        let nonce = raw
            .get("nonce")
            .and_then(Value::as_i64)
            .or_else(|| {
                raw.get("nonce")
                    .and_then(Value::as_str)
                    .and_then(|s| s.parse().ok())
            })
            .with_context(|| format!("missing integer 'nonce' in /api/v1/nextNonce: {raw}"))?;
        self.next_nonce.store(nonce, Ordering::SeqCst);
        Ok(nonce)
    }

    pub fn account_index(&self) -> Option<i64> {
        self.signer
            .as_ref()
            .map(LighterFfiSigner::account_index)
            .or_else(|| {
                env::var("LIGHTER_ACCOUNT_INDEX")
                    .ok()
                    .and_then(|s| s.trim().parse().ok())
            })
    }

    /// 拉取 Lighter `/api/v1/account?by=index&value=...` 权威账户快照与真实持仓
    pub async fn fetch_account_snapshot(&self) -> Result<LighterAccountSnapshot> {
        let acct_idx = self
            .account_index()
            .context("missing Lighter account_index (set LIGHTER_ACCOUNT_INDEX)")?;
        let url = format!(
            "{}/api/v1/account?by=index&value={}",
            self.rest_base, acct_idx
        );
        let raw: Value = self
            .http
            .get(&url)
            .send()
            .await
            .context("GET /api/v1/account failed")?
            .error_for_status()?
            .json()
            .await?;
        parse_lighter_account_snapshot(&raw)
    }

    /// 查询单笔 `tx_hash` 的链上真实成交价格与费率（若 IOC 未成交被丢弃则返回 `Ok(None)`）
    pub async fn fetch_tx_fill_info(
        &self,
        tx_hash: &str,
        spec: &LighterMarketSpec,
    ) -> Result<Option<LighterTxFillInfo>> {
        let url = format!("{}/api/v1/tx?by=hash&value={}", self.rest_base, tx_hash);
        let resp = self
            .http
            .get(&url)
            .send()
            .await
            .context("GET /api/v1/tx failed")?;
        let body = resp.text().await.unwrap_or_default();
        let raw: Value = serde_json::from_str(&body).unwrap_or(Value::Null);
        Ok(parse_lighter_tx_fill(
            &raw,
            spec.price_decimals,
            spec.size_decimals,
        ))
    }

    /// 兼容旧签名入口：内部直接走带真实仓位增量核验的 `hedge_ioc_verified`
    pub async fn hedge_ioc_with_retry(
        &self,
        lighter_symbol: &str,
        hedge_side: Side,
        size: f64,
        touch_px: f64,
        base_slip_bps: f64,
        max_retries: usize,
    ) -> Result<LighterHedgeResult> {
        let res = self
            .hedge_ioc_verified(
                lighter_symbol,
                None,
                hedge_side,
                size,
                touch_px,
                base_slip_bps,
                max_retries,
                None,
                None,
            )
            .await?;
        ensure!(
            res.fully_hedged,
            "Lighter IOC hedge incomplete after {} attempts: filled {:.6} / {:.6} {} (remaining {:.6})",
            res.attempts,
            res.verified_filled_size,
            size,
            lighter_symbol,
            res.remaining_unhedged_size
        );
        Ok(res)
    }

    /// 收到 Entropy 成交后立即触发 Lighter IOC 闭环对冲：
    /// 1) 每次尝试均优先读取 WS 共享 0ms 鲜活 Lighter BBO（淘汰等待 HL 750ms RTT 前的陈旧快照价）；
    /// 2) `/api/v1/sendTx` 返回 `200` 仅代表 Sequencer 入队，必须通过 `/api/v1/account` 核验真实持仓变化 `Δpos`；
    /// 3) 若 IOC 撞空（0 成交）或部分成交，自动阶梯放宽滑点（`+0 -> +25 -> +60 -> +110 bps`）对剩余未对冲量追单！
    #[allow(clippy::too_many_arguments)]
    pub async fn hedge_ioc_verified(
        &self,
        lighter_symbol: &str,
        entropy_coin_key: Option<&str>,
        hedge_side: Side,
        target_size: f64,
        fallback_touch_px: f64,
        base_slip_bps: f64,
        max_retries: usize,
        live_lt_bbos: Option<&std::sync::RwLock<HashMap<String, VenueBbo>>>,
        known_pos_before: Option<f64>,
    ) -> Result<LighterHedgeResult> {
        let signer = self
            .signer
            .as_ref()
            .context("LighterHedgeExecutor has no FFI signer (DRY_RUN)")?;
        let spec = self
            .market_spec(lighter_symbol)
            .with_context(|| format!("Lighter market spec not loaded for '{lighter_symbol}'"))?;

        if self.next_nonce.load(Ordering::SeqCst) < 0 {
            self.sync_nonce().await?;
        }

        let pos_before = match known_pos_before {
            Some(p) if p.is_finite() => p,
            _ => self.fetch_account_snapshot().await?.signed_position(&spec.symbol),
        };

        let min_step_sz = 10_f64.powi(-(spec.size_decimals as i32));
        let done_tol_sz = spec.min_base_amount.max(min_step_sz * 0.5);
        let total_tries = max_retries.max(1);

        let mut confirmed_filled = 0.0_f64;
        let mut last_tx_hash: Option<String> = None;
        let mut last_submitted_base: i64 = 0;
        let mut last_limit_px = fallback_touch_px;
        let mut total_rtt_ms = 0.0_f64;
        let mut attempts_used = 0_usize;
        let mut last_err: Option<anyhow::Error> = None;

        for attempt in 1..=total_tries {
            let remaining_sz = (target_size - confirmed_filled).max(0.0);
            if remaining_sz < done_tol_sz {
                break;
            }

            // 每次尝试动态读取最新 0ms WS 盘口触价，彻底解决 HL 750ms RTT 期间盘口剧震导致的旧价撞空
            let fresh_touch_px = live_lt_bbos
                .and_then(|lock| lock.read().ok())
                .and_then(|map| {
                    entropy_coin_key
                        .and_then(|k| map.get(k).copied())
                        .or_else(|| map.get(&spec.symbol).copied())
                })
                .filter(|b| b.is_valid())
                .map(|b| match hedge_side {
                    Side::Buy => b.ask_px,
                    Side::Sell => b.bid_px,
                })
                .unwrap_or(fallback_touch_px);

            // 若剩余残仓名义额已低于 Lighter 交易所硬门槛 min_quote_amount ($10)，Lighter 必拒单，直接跳出交由上层平残或锁定
            if spec.min_quote_amount > 0.0 && remaining_sz * fresh_touch_px < spec.min_quote_amount {
                tracing::warn!(
                    symbol = %spec.symbol,
                    remaining_sz,
                    est_quote_usd = remaining_sz * fresh_touch_px,
                    min_quote_amount = spec.min_quote_amount,
                    "remaining unhedged leg is below Lighter min_quote_amount; stopping Lighter retry for residual"
                );
                break;
            }

            let base_amount = match spec.scale_base_amount(remaining_sz) {
                Ok(b) => b,
                Err(e) => {
                    last_err = Some(e);
                    break;
                }
            };

            let extra_retry_slip = match attempt {
                1 => 0.0,
                2 => 25.0,
                3 => 60.0,
                _ => 110.0,
            };
            let eff_slip_bps = base_slip_bps.max(5.0) + extra_retry_slip;
            let raw_limit_px = match hedge_side {
                Side::Buy => fresh_touch_px * (1.0 + eff_slip_bps / 10_000.0),
                Side::Sell => fresh_touch_px * (1.0 - eff_slip_bps / 10_000.0),
            };
            let scaled_px = spec.scale_price(raw_limit_px, hedge_side)?;
            let nonce = self.next_nonce.fetch_add(1, Ordering::SeqCst);
            let client_oid = self.client_oid_seq.fetch_add(1, Ordering::Relaxed) as i64;
            attempts_used = attempt;
            last_submitted_base = base_amount;
            last_limit_px = raw_limit_px;

            let signed = signer.sign_create_order(&LighterOrderSignParams {
                market_index: spec.market_id,
                client_order_index: client_oid,
                base_amount,
                price: scaled_px,
                is_ask: hedge_side == Side::Sell,
                order_type: LIGHTER_ORDER_TYPE_LIMIT,
                time_in_force: LIGHTER_TIF_IOC,
                reduce_only: false,
                trigger_price: 0,
                // 硬性约束：IOC 必须显式传 order_expiry = 0
                order_expiry: LIGHTER_DEFAULT_IOC_EXPIRY,
                nonce,
                api_key_index: signer.api_key_index(),
                account_index: signer.account_index(),
            })?;

            // 我们已显式传入精确计算的 `scaled_px` 限价保护；重试时关闭网关额外 `price_protection` 防止开盘巨震误拦对冲单
            let price_prot = if attempt == 1 { "true" } else { "false" };
            let url = format!("{}/api/v1/sendTx", self.rest_base);
            let t0 = Instant::now();
            let send_res = self
                .http
                .post(&url)
                .form(&[
                    ("tx_type", signed.tx_type.to_string()),
                    ("tx_info", signed.tx_info),
                    ("price_protection", price_prot.to_string()),
                ])
                .send()
                .await;

            match send_res {
                Ok(resp) => {
                    let rtt_ms = t0.elapsed().as_secs_f64() * 1000.0;
                    total_rtt_ms += rtt_ms;
                    let status = resp.status();
                    let body_txt = resp.text().await.unwrap_or_default();
                    let parsed_v: Value = serde_json::from_str(&body_txt).unwrap_or(Value::Null);
                    let code = parsed_v.get("code").and_then(Value::as_i64).unwrap_or(200);

                    if status.is_success() && (code == 200 || code == 0) {
                        let tx_hash = parsed_v
                            .get("tx_hash")
                            .and_then(Value::as_str)
                            .map(str::to_string)
                            .or(signed.tx_hash);
                        last_tx_hash = tx_hash;

                        // 关键闭环：等待 L2 撮合落块（实测 ~50-180ms）并轮询 `/api/v1/account` 核验真实仓位变化！
                        for poll_idx in 0..3 {
                            let wait_ms = if poll_idx == 0 { 180 } else { 160 };
                            tokio::time::sleep(Duration::from_millis(wait_ms)).await;
                            match self.fetch_account_snapshot().await {
                                Ok(snap_after) => {
                                    let pos_after = snap_after.signed_position(&spec.symbol);
                                    let delta = pos_after - pos_before;
                                    confirmed_filled = match hedge_side {
                                        Side::Buy => delta.max(0.0),
                                        Side::Sell => (-delta).max(0.0),
                                    };
                                    let rem = (target_size - confirmed_filled).max(0.0);
                                    if rem < done_tol_sz {
                                        break;
                                    }
                                    // 若账户已无 pending 订单且首轮 180ms 已过，说明 IOC 已被撮合引擎撤单（0 或部分成交），立即跳出追单！
                                    if snap_after.pending_order_count == 0 && poll_idx >= 1 {
                                        break;
                                    }
                                }
                                Err(e) => {
                                    tracing::warn!(
                                        error = %e,
                                        symbol = %spec.symbol,
                                        poll_idx,
                                        "Lighter post-sendTx account position poll failed"
                                    );
                                }
                            }
                        }

                        let rem_after = (target_size - confirmed_filled).max(0.0);
                        if rem_after < done_tol_sz {
                            let mut avg_fill_px = None;
                            let mut realized_fee_bps = None;
                            if let Some(ref h) = last_tx_hash {
                                if let Ok(Some(tx_info)) = self.fetch_tx_fill_info(h, spec).await {
                                    avg_fill_px = Some(tx_info.fill_px);
                                    realized_fee_bps = Some(tx_info.taker_fee_bps);
                                }
                            }
                            return Ok(LighterHedgeResult {
                                tx_hash: last_tx_hash,
                                submitted_base_amount: last_submitted_base,
                                verified_filled_size: confirmed_filled,
                                remaining_unhedged_size: 0.0,
                                fully_hedged: true,
                                avg_fill_px,
                                realized_taker_fee_bps: realized_fee_bps,
                                limit_px: last_limit_px,
                                rtt_ms: total_rtt_ms,
                                attempts: attempts_used,
                            });
                        }

                        tracing::warn!(
                            symbol = %spec.symbol,
                            attempt,
                            target_size,
                            confirmed_filled,
                            remaining_unhedged = rem_after,
                            fresh_touch_px,
                            limit_px = raw_limit_px,
                            eff_slip_bps,
                            "Lighter sendTx=200 but IOC did not fully fill on L2! Widening slippage with fresh BBO and retrying"
                        );
                        last_err = Some(anyhow::anyhow!(
                            "Lighter IOC missed/partial on attempt {attempt}: filled {confirmed_filled:.6}/{target_size:.6}"
                        ));
                        continue;
                    }

                    last_err = Some(anyhow::anyhow!(
                        "Lighter /api/v1/sendTx HTTP {status} code={code}: {body_txt}"
                    ));
                }
                Err(e) => {
                    last_err = Some(anyhow::Error::from(e));
                }
            }

            // HTTP / Nonce 异常时立即重同步 Nonce 后快速重试
            let _ = self.sync_nonce().await;
            if attempt < total_tries {
                tokio::time::sleep(Duration::from_millis(25 * (attempt as u64))).await;
            }
        }

        let remaining_unhedged = (target_size - confirmed_filled).max(0.0);
        let fully_hedged = remaining_unhedged < done_tol_sz;
        if confirmed_filled > 0.0 || last_tx_hash.is_some() {
            let mut avg_fill_px = None;
            let mut realized_fee_bps = None;
            if confirmed_filled > 0.0 {
                if let Some(ref h) = last_tx_hash {
                    if let Ok(Some(tx_info)) = self.fetch_tx_fill_info(h, spec).await {
                        avg_fill_px = Some(tx_info.fill_px);
                        realized_fee_bps = Some(tx_info.taker_fee_bps);
                    }
                }
            }
            return Ok(LighterHedgeResult {
                tx_hash: last_tx_hash,
                submitted_base_amount: last_submitted_base,
                verified_filled_size: confirmed_filled,
                remaining_unhedged_size: if fully_hedged { 0.0 } else { remaining_unhedged },
                fully_hedged,
                avg_fill_px,
                realized_taker_fee_bps: realized_fee_bps,
                limit_px: last_limit_px,
                rtt_ms: total_rtt_ms,
                attempts: attempts_used.max(1),
            });
        }

        Err(last_err.unwrap_or_else(|| anyhow::anyhow!("Lighter IOC hedge exhausted retries with 0 fill")))
    }
}

fn parse_f64(v: Option<&Value>) -> Option<f64> {
    let val = v?;
    val.as_f64()
        .or_else(|| val.as_str().and_then(|s| s.parse::<f64>().ok()))
}

fn parse_u64(v: Option<&Value>) -> Option<u64> {
    let val = v?;
    val.as_u64()
        .or_else(|| val.as_str().and_then(|s| s.parse::<u64>().ok()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn parses_lighter_orderbook_details_and_filters_banned_symbols() {
        let raw = json!({
            "order_book_details": [
                {"symbol": "NVDA", "market_id": 42, "size_decimals": 2, "price_decimals": 2, "status": "active"},
                {"symbol": "QNT", "market_id": 99, "size_decimals": 2, "price_decimals": 2, "status": "active"},
                {"symbol": "OPENAI-USD", "market_id": 100, "size_decimals": 2, "price_decimals": 2, "status": "active"},
                {"symbol": "OLD", "market_id": 7, "status": "inactive"}
            ]
        });
        let map = parse_lighter_order_book_details(&raw).unwrap();
        assert_eq!(map["NVDA"].market_id, 42);
        assert!(!map.contains_key("QNT"));
        assert!(!map.contains_key("OPENAI"));
        assert!(!map.contains_key("OLD"));
    }

    #[test]
    fn lighter_incremental_book_rejects_unsynced_or_missing_nonce_deltas() {
        let mut book = LighterIncrementalBook::default();
        // 未收到 snapshot 前 delta 必须返回 false 触发重订（修复旧版返回 true 的静默致盲 bug）
        assert!(!book.apply_delta(&json!({"begin_nonce": 1, "nonce": 2, "bids": [], "asks": []})));

        assert!(book.apply_snapshot(&json!({
            "nonce": 500,
            "bids": [{"price": "138.40", "size": "12.5"}],
            "asks": [{"price": "138.50", "size": "8.0"}]
        })));
        let bbo1 = book.top_bbo(1000).unwrap();
        assert!((bbo1.bid_px - 138.40).abs() < 1e-6);
        assert!((bbo1.ask_px - 138.50).abs() < 1e-6);

        // 连续 begin_nonce == 500 -> 成功推进
        assert!(book.apply_delta(&json!({
            "begin_nonce": "500",
            "nonce": "501",
            "bids": [{"price": "138.45", "size": "5.0"}],
            "asks": []
        })));
        assert!((book.top_bbo(1010).unwrap().bid_px - 138.45).abs() < 1e-6);

        // 缺失 begin_nonce -> 立即判无效并清空簿
        assert!(!book.apply_delta(&json!({
            "nonce": 502,
            "bids": [],
            "asks": []
        })));
        assert!(book.top_bbo(1020).is_none());
    }

    #[test]
    fn inspects_signer_client_py_c_abi_variants_and_catches_mismatch() {
        let py_v19 = r#"
class SignedTxResponse(ctypes.Structure):
    _fields_ = [('txType', ctypes.c_uint8), ('txInfo', ctypes.c_void_p)]

signer.SignCreateOrder.argtypes = [
    ctypes.c_longlong, # 1
    ctypes.c_longlong, # 2
    ctypes.c_longlong, # 3
    ctypes.c_int,      # 4
    ctypes.c_int,      # 5
    ctypes.c_int,      # 6
    ctypes.c_int,      # 7
    ctypes.c_int,      # 8
    ctypes.c_int,      # 9
    ctypes.c_longlong, # 10
    ctypes.c_longlong, # 11
    ctypes.c_int,      # 12
    ctypes.c_int,      # 13
    ctypes.c_uint8,    # 14
    ctypes.c_uint8,    # 15
    ctypes.c_uint8,    # 16
    ctypes.c_longlong, # 17
    ctypes.c_int,      # 18
    ctypes.c_longlong  # 19
]
signer.SignCreateOrder.restype = SignedTxResponse
"#;
        let rep19 = inspect_signer_client_py_source(py_v19).unwrap();
        assert_eq!(rep19.argtypes.len(), 19);
        assert_eq!(rep19.matched_variant, Some(LighterAbiVariant::V19SignedTx));

        let py_v12 = r#"
self.signer.SignCreateOrder.argtypes = [
    c_int, c_longlong, c_longlong, c_int, c_int, c_int,
    c_int, c_int, c_int, c_longlong, c_longlong, c_int,
]
self.signer.SignCreateOrder.restype = StrOrErr
"#;
        let rep12 = inspect_signer_client_py_source(py_v12).unwrap();
        assert_eq!(rep12.matched_variant, Some(LighterAbiVariant::V12StrOrErr));

        // 构造一个未知篡改版参数表 -> matched_variant 必须为 None 以阻断 FFI 段错误
        let py_broken = r#"
signer.SignCreateOrder.argtypes = [ctypes.c_int, ctypes.c_double]
signer.SignCreateOrder.restype = SignedTxResponse
"#;
        let rep_bad = inspect_signer_client_py_source(py_broken).unwrap();
        assert!(rep_bad.matched_variant.is_none());
    }

    #[test]
    fn parses_mainnet_lighter_account_snapshot_and_tx_fill_info() {
        let acct_json = json!({
            "code": 200,
            "accounts": [{
                "account_index": 281474976392832_i64,
                "account_type": 1,
                "collateral": "98.498307",
                "available_balance": "94.701172",
                "total_asset_value": "102.047797",
                "pending_order_count": 0,
                "positions": [{
                    "market_id": 164,
                    "symbol": "MU",
                    "sign": -1,
                    "position": "0.1690",
                    "avg_entry_price": "673.72",
                    "position_value": "110.309680",
                    "unrealized_pnl": "3.549490",
                    "pending_order_count": 0
                }]
            }]
        });
        let snap = parse_lighter_account_snapshot(&acct_json).unwrap();
        assert_eq!(snap.account_type, 1);
        assert!((snap.available_balance_usd - 94.701172).abs() < 1e-6);
        assert!((snap.signed_position("MU") - (-0.1690)).abs() < 1e-8);
        assert!((snap.signed_position("NVDA") - 0.0).abs() < 1e-8);

        let tx_json = json!({
            "code": 200,
            "status": 3,
            "event_info": r#"{"ms":164,"m":164,"t":{"p":67938,"s":760,"tf":280,"mf":28},"to":{"is":760,"p":67763,"rs":0,"st":3}}"#
        });
        let fill = parse_lighter_tx_fill(&tx_json, 2, 4).expect("should parse MU fill");
        assert_eq!(fill.status, 3);
        assert!((fill.fill_px - 679.38).abs() < 1e-6);
        assert!((fill.filled_sz - 0.0760).abs() < 1e-8);
        assert!((fill.taker_fee_bps - 2.80).abs() < 1e-6);

        // IOC 撞空被丢弃的 tx (code=21500) 必须返回 None，绝不误判为成交
        let dropped = json!({"code": 21500, "message": "transaction not found"});
        assert!(parse_lighter_tx_fill(&dropped, 3, 3).is_none());
    }
}
