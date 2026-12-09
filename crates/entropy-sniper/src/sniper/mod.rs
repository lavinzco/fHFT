//! Step 3 全 Rust 实盘模块（方案 B）：
//! - `strategy`: Shadow v2 5 项刚性校准（180s EMA 基差剥离、因果带符号 1s 顺向动量、单价位去重锁、
//!   双腿真实买卖一价滑点预估）+ 实盘库存上限与美股 MOC 收盘前停单门控。
//! - `hl_exec`: Hyperliquid HIP-3 (`dex="io"`) 纯 Rust EIP-712 PhantomAgent + MessagePack L1 Action 签名、
//!   动态 `100_000 + perp_dex_index * 10_000 + index_in_io_meta` 解析与 60s Growth Mode 看门狗。
//! - `lighter_exec`: Lighter 官方 `.so` `libloading` 零 Python 运行时微秒级 FFI 签名、启动期 `signer_client.py`
//!   C-ABI 参数表强校验、动态 `/api/v1/orderBookDetails` 解析、`begin_nonce == prev_nonce` 连续性校验与 0ms IOC 对冲。

pub mod hl_exec;
pub mod lighter_exec;
pub mod strategy;

use anyhow::{bail, ensure, Context, Result};
use chrono::{DateTime, Datelike, FixedOffset, NaiveDate, Timelike, Utc, Weekday};
use std::env;

pub const DEFAULT_HL_REST_BASE: &str = "https://api.hyperliquid.xyz";
pub const DEFAULT_HL_WS_URL: &str = "wss://api.hyperliquid.xyz/ws";
pub const DEFAULT_LIGHTER_REST_BASE: &str = "https://mainnet.zklighter.elliot.ai";
pub const DEFAULT_LIGHTER_WS_URL: &str = "wss://mainnet.zklighter.elliot.ai/stream";
pub const HIP3_DEX_NAME: &str = "io";

/// 跨所分析与实盘严禁触碰规格异常标的
pub const BANNED_SYMBOLS: [&str; 2] = ["QNT", "OPENAI"];

/// 主力狙击标的映射：(Lighter symbol, Entropy HIP-3 coin)
/// GOOGL 样本过小（v2 全场仅 3 hits），默认不纳入主力，仅在显式配置时启用。
pub const DEFAULT_LIVE_PAIRS: [(&str, &str); 3] = [
    ("NVDA", "io:NVDA"),
    ("MU", "io:MU"),
    ("INTC", "io:INTC"),
];

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SymbolPair {
    pub lighter_symbol: String,
    pub entropy_coin: String,
}

impl SymbolPair {
    pub fn new(lighter_symbol: impl Into<String>, entropy_coin: impl Into<String>) -> Result<Self> {
        let lt = lighter_symbol.into().trim().to_ascii_uppercase();
        let ent = entropy_coin.into().trim().to_string();
        ensure!(!lt.is_empty() && !ent.is_empty(), "empty symbol pair");
        for banned in BANNED_SYMBOLS {
            if lt.contains(banned) || ent.to_ascii_uppercase().contains(banned) {
                bail!("symbol '{lt}' / '{ent}' is explicitly banned due to contract spec anomaly");
            }
        }
        ensure!(
            ent.starts_with("io:"),
            "Entropy HIP-3 symbol must start with 'io:', got '{ent}'"
        );
        Ok(Self {
            lighter_symbol: lt,
            entropy_coin: ent,
        })
    }
}

/// 全局运行与风控配置（默认 DRY_RUN = true，实盘须双重显式授权）
#[derive(Debug, Clone)]
pub struct LiveSniperConfig {
    pub dry_run: bool,
    pub hl_rest_base: String,
    pub hl_ws_url: String,
    pub hl_is_mainnet: bool,
    pub lighter_rest_base: String,
    pub lighter_ws_url: String,
    pub pairs: Vec<SymbolPair>,

    // --- v2 信号参数 ---
    /// 剥离常驻基差的时间衰减 EMA 时间常数（默认 180s）
    pub basis_ema_secs: f64,
    /// EMA 预热时长（默认 60s）
    pub basis_warmup_secs: u64,
    /// 最小残差边际（中枢口径，默认 6.0 bps）
    pub min_res_edge_bps: f64,
    /// 剥离常驻基差后的跨所可执行对冲触价最小边际（买看 Lighter bid - Entropy ask，卖看 Entropy bid - Lighter ask，默认 4.8 bps，严格覆盖双腿 ~3.7 bps 费率并拦截 MU 宽点差伪信号）
    pub min_exec_touch_edge_bps: f64,
    /// Entropy 顶档挂单最小名义厚度（USD，默认 $25.0，过滤 <$10~$15 极薄碎单防低于 Lighter min_quote_amount=$10）
    pub min_ent_touch_notional_usd: f64,
    /// 因果带符号 1s 顺向收益率门槛（买 >= +4.0 bps / 卖 <= -4.0 bps）
    pub min_signed_ret_1s_bps: f64,
    /// 单标的同方向冷却时间（默认 1800 ms）
    pub cooldown_ms: u64,
    /// Entropy BBO 最大容忍陈旧度（默认 12_000 ms）
    pub max_ent_bbo_age_ms: u64,
    /// Lighter 公允价最大容忍陈旧度（默认 3_000 ms）
    pub max_lt_bbo_age_ms: u64,

    // --- 执行与资金风控硬上限 ---
    /// 单笔狙击目标名义额（默认 $60，实盘硬上限 <= $100）
    pub order_notional_usd: f64,
    /// 单笔绝对硬上限（红线防呆：默认 $100）
    pub max_single_order_usd: f64,
    /// 单标的最大净对冲持仓名义上限（防单边库存无限漂移，默认 $300）
    pub max_symbol_net_usd: f64,
    /// 全局最大总敞口上限（默认 $600）
    pub max_total_gross_usd: f64,
    /// 最大允许未对冲裸敞口（超过立即锁死新开仓并报警，默认 $25）
    pub max_unhedged_usd: f64,
    /// 日内累计亏损硬熔断（默认 $20.0）
    pub daily_loss_limit_usd: f64,
    /// Entropy Taker IOC 基础限价保护容差（默认 0.5 bps）
    pub ent_ioc_slip_bps: f64,
    /// Entropy Taker IOC 按富余边际动态分配的最大滑点容差（默认 2.5 bps，修复 NVDA $0.01 Tick = 0.76 bps 下 0.5 bps 被取整为 0 Tick 的漏单问题）
    pub max_ent_ioc_slip_bps: f64,
    /// Lighter IOC 对冲首轮限价最大容忍滑点（默认 25.0 bps，叠加重试自动阶梯拓宽以应对 HL 750ms RTT 期间的开盘震荡）
    pub lighter_hedge_slip_bps: f64,
    /// Lighter 残仓闭环追单重试次数（默认 4 次）
    pub lighter_hedge_max_retries: usize,
    /// Growth Mode Taker 费率上限门槛（bps，默认 1.5 bps；首单验费超限即判定 NO-GO）
    pub max_allowed_taker_fee_bps: f64,
    /// Lighter 对冲腿预估 Taker 费率（bps，Premium 账户链上实测 tf=280 即 2.80 bps；若切回 Standard 0 费率账户可配 0.0）
    pub lighter_taker_fee_bps: f64,
    /// 当对冲腿极端失败或部分成交残量低于 Lighter $10 门槛时，是否立即在 Entropy 发 reduce_only IOC 原地平掉裸残仓（默认 true）
    pub emergency_unwind_on_hedge_fail: bool,

    // --- 时段门控 ---
    /// 仅在美股常规交易时段（09:30–16:00 ET）允许开新仓
    pub rth_only: bool,
    /// 美股收盘前 MOC 停单窗口（默认收盘前 15 分钟：15:45–16:00 ET 禁开新仓）
    pub moc_halt_before_close_mins: u32,
    /// 收盘后冷却分钟数（默认 5 分钟）
    pub moc_halt_after_close_mins: u32,

    pub audit_log_path: String,
}

impl Default for LiveSniperConfig {
    fn default() -> Self {
        let pairs = DEFAULT_LIVE_PAIRS
            .iter()
            .map(|(lt, ent)| SymbolPair::new(*lt, *ent).expect("valid default pair"))
            .collect();
        Self {
            dry_run: true,
            hl_rest_base: DEFAULT_HL_REST_BASE.to_string(),
            hl_ws_url: DEFAULT_HL_WS_URL.to_string(),
            hl_is_mainnet: true,
            lighter_rest_base: DEFAULT_LIGHTER_REST_BASE.to_string(),
            lighter_ws_url: DEFAULT_LIGHTER_WS_URL.to_string(),
            pairs,
            basis_ema_secs: 180.0,
            basis_warmup_secs: 60,
            min_res_edge_bps: 6.0,
            min_exec_touch_edge_bps: 4.8,
            min_ent_touch_notional_usd: 25.0,
            min_signed_ret_1s_bps: 4.0,
            cooldown_ms: 1_800,
            max_ent_bbo_age_ms: 12_000,
            max_lt_bbo_age_ms: 3_000,
            order_notional_usd: 60.0,
            max_single_order_usd: 100.0,
            max_symbol_net_usd: 300.0,
            max_total_gross_usd: 600.0,
            max_unhedged_usd: 25.0,
            daily_loss_limit_usd: 20.0,
            ent_ioc_slip_bps: 0.5,
            max_ent_ioc_slip_bps: 2.5,
            lighter_hedge_slip_bps: 25.0,
            lighter_hedge_max_retries: 4,
            max_allowed_taker_fee_bps: 1.5,
            lighter_taker_fee_bps: 2.8,
            emergency_unwind_on_hedge_fail: true,
            rth_only: true,
            moc_halt_before_close_mins: 15,
            moc_halt_after_close_mins: 5,
            audit_log_path: "entropy_live_sniper.jsonl".to_string(),
        }
    }
}

impl LiveSniperConfig {
    pub fn from_env() -> Result<Self> {
        let mut cfg = Self::default();

        // 默认 DRY_RUN=true，只有显式 DRY_RUN=false 才会尝试切换（且仍需 CLI --confirm-live 与 LIVE_TRADING_ARMED 双重校验）
        cfg.dry_run = env::var("DRY_RUN")
            .map(|v| !v.trim().eq_ignore_ascii_case("false"))
            .unwrap_or(true);

        if let Ok(v) = env::var("HL_REST_BASE") {
            cfg.hl_rest_base = v.trim().trim_end_matches('/').to_string();
        }
        if let Ok(v) = env::var("HL_WS_URL") {
            cfg.hl_ws_url = v.trim().to_string();
        }
        if let Ok(v) = env::var("LIGHTER_REST_BASE") {
            cfg.lighter_rest_base = v.trim().trim_end_matches('/').to_string();
        }
        if let Ok(v) = env::var("LIGHTER_WS_URL") {
            cfg.lighter_ws_url = v.trim().to_string();
        }
        if let Ok(raw_pairs) = env::var("SNIPER_PAIRS") {
            let mut parsed = Vec::new();
            for item in raw_pairs.split(',') {
                let item = item.trim();
                if item.is_empty() {
                    continue;
                }
                let (lt, ent) = item
                    .split_once(':')
                    .or_else(|| item.split_once('/'))
                    .with_context(|| {
                        format!("invalid SNIPER_PAIRS item '{item}', expected 'NVDA:io:NVDA' or 'NVDA/io:NVDA'")
                    })?;
                let ent_norm = if ent.starts_with("io:") {
                    ent.to_string()
                } else {
                    format!("io:{ent}")
                };
                parsed.push(SymbolPair::new(lt, ent_norm)?);
            }
            ensure!(!parsed.is_empty(), "SNIPER_PAIRS resolved to empty list");
            cfg.pairs = parsed;
        }

        cfg.basis_ema_secs = env_f64("BASIS_EMA_SECS", cfg.basis_ema_secs);
        cfg.basis_warmup_secs = env_u64("BASIS_WARMUP_SECS", cfg.basis_warmup_secs);
        cfg.min_res_edge_bps = env_f64("MIN_RES_EDGE_BPS", cfg.min_res_edge_bps);
        cfg.min_exec_touch_edge_bps =
            env_f64("MIN_EXEC_TOUCH_EDGE_BPS", cfg.min_exec_touch_edge_bps);
        cfg.min_ent_touch_notional_usd =
            env_f64("MIN_ENT_TOUCH_NOTIONAL_USD", cfg.min_ent_touch_notional_usd);
        cfg.min_signed_ret_1s_bps = env_f64("MIN_SIGNED_RET_1S_BPS", cfg.min_signed_ret_1s_bps);
        cfg.cooldown_ms = env_u64("COOLDOWN_MS", cfg.cooldown_ms);
        cfg.max_ent_bbo_age_ms = env_u64("MAX_ENT_BBO_AGE_MS", cfg.max_ent_bbo_age_ms);
        cfg.max_lt_bbo_age_ms = env_u64("MAX_LT_BBO_AGE_MS", cfg.max_lt_bbo_age_ms);
        cfg.order_notional_usd = env_f64("ORDER_NOTIONAL_USD", cfg.order_notional_usd);
        cfg.max_single_order_usd = env_f64("MAX_SINGLE_ORDER_USD", cfg.max_single_order_usd);
        cfg.max_symbol_net_usd = env_f64("MAX_SYMBOL_NET_USD", cfg.max_symbol_net_usd);
        cfg.max_total_gross_usd = env_f64("MAX_TOTAL_GROSS_USD", cfg.max_total_gross_usd);
        cfg.max_unhedged_usd = env_f64("MAX_UNHEDGED_USD", cfg.max_unhedged_usd);
        cfg.daily_loss_limit_usd = env_f64("DAILY_LOSS_LIMIT_USD", cfg.daily_loss_limit_usd);
        cfg.ent_ioc_slip_bps = env_f64("ENT_IOC_SLIP_BPS", cfg.ent_ioc_slip_bps);
        cfg.max_ent_ioc_slip_bps = env_f64("MAX_ENT_IOC_SLIP_BPS", cfg.max_ent_ioc_slip_bps);
        cfg.lighter_hedge_slip_bps = env_f64("LIGHTER_HEDGE_SLIP_BPS", cfg.lighter_hedge_slip_bps);
        if let Ok(v) = env::var("LIGHTER_HEDGE_MAX_RETRIES") {
            if let Ok(n) = v.trim().parse::<usize>() {
                cfg.lighter_hedge_max_retries = n.max(1);
            }
        }
        cfg.max_allowed_taker_fee_bps =
            env_f64("MAX_ALLOWED_TAKER_FEE_BPS", cfg.max_allowed_taker_fee_bps);
        cfg.lighter_taker_fee_bps = env_f64("LIGHTER_TAKER_FEE_BPS", cfg.lighter_taker_fee_bps);
        if let Ok(v) = env::var("EMERGENCY_UNWIND_ON_HEDGE_FAIL") {
            cfg.emergency_unwind_on_hedge_fail = !v.trim().eq_ignore_ascii_case("false");
        }

        if let Ok(v) = env::var("RTH_ONLY") {
            cfg.rth_only = !v.trim().eq_ignore_ascii_case("false");
        }
        if let Ok(v) = env::var("MOC_HALT_BEFORE_CLOSE_MINS") {
            if let Ok(m) = v.parse::<u32>() {
                cfg.moc_halt_before_close_mins = m;
            }
        }
        if let Ok(v) = env::var("AUDIT_LOG_PATH") {
            if !v.trim().is_empty() {
                cfg.audit_log_path = v.trim().to_string();
            }
        }

        cfg.validate()?;
        Ok(cfg)
    }

    pub fn validate(&self) -> Result<()> {
        ensure!(
            self.order_notional_usd > 0.0 && self.order_notional_usd <= self.max_single_order_usd,
            "order_notional_usd ({}) must be in (0, max_single_order_usd ({})]",
            self.order_notional_usd,
            self.max_single_order_usd
        );
        ensure!(
            self.max_single_order_usd <= 250.0,
            "max_single_order_usd ({}) exceeds safety ceiling $250",
            self.max_single_order_usd
        );
        ensure!(
            self.daily_loss_limit_usd > 0.0 && self.daily_loss_limit_usd <= 50.0,
            "daily_loss_limit_usd ({}) must be in (0, 50]",
            self.daily_loss_limit_usd
        );
        ensure!(
            self.min_res_edge_bps >= 3.0,
            "min_res_edge_bps ({}) too low (< 3.0 bps)",
            self.min_res_edge_bps
        );
        ensure!(
            self.basis_ema_secs >= 10.0,
            "basis_ema_secs ({}) must be >= 10s",
            self.basis_ema_secs
        );
        Ok(())
    }

    /// 实盘双重显式授权门控：
    /// 1) 环境变量 `DRY_RUN=false`
    /// 2) 环境变量 `LIVE_TRADING_ARMED=I_ACCEPT_LIVE_RISK`
    /// 3) CLI 显式传入 `--confirm-live`
    pub fn verify_live_double_authorization(&self, cli_confirm_live: bool) -> Result<()> {
        if self.dry_run {
            return Ok(());
        }
        ensure!(
            cli_confirm_live,
            "DRY_RUN=false requires explicit CLI flag `--confirm-live` (double authorization gate)"
        );
        let armed = env::var("LIVE_TRADING_ARMED").unwrap_or_default();
        ensure!(
            armed.trim() == "I_ACCEPT_LIVE_RISK",
            "DRY_RUN=false requires env LIVE_TRADING_ARMED=I_ACCEPT_LIVE_RISK (double authorization gate)"
        );
        Ok(())
    }
}

/// 美国 2007+ 夏令时判定（3 月第 2 个周日 07:00 UTC 至 11 月第 1 个周日 06:00 UTC 为 EDT UTC-4，其余 EST UTC-5）
pub fn is_us_eastern_dst(now_utc: DateTime<Utc>) -> bool {
    let year = now_utc.year();
    let mar1 = NaiveDate::from_ymd_opt(year, 3, 1).expect("valid March 1");
    let first_sun_mar = 1 + (7 - mar1.weekday().num_days_from_sunday()) % 7;
    let dst_start_utc = NaiveDate::from_ymd_opt(year, 3, first_sun_mar + 7)
        .expect("valid 2nd Sunday of March")
        .and_hms_opt(7, 0, 0)
        .expect("valid time")
        .and_utc();

    let nov1 = NaiveDate::from_ymd_opt(year, 11, 1).expect("valid Nov 1");
    let first_sun_nov = 1 + (7 - nov1.weekday().num_days_from_sunday()) % 7;
    let dst_end_utc = NaiveDate::from_ymd_opt(year, 11, first_sun_nov)
        .expect("valid 1st Sunday of Nov")
        .and_hms_opt(6, 0, 0)
        .expect("valid time")
        .and_utc();

    now_utc >= dst_start_utc && now_utc < dst_end_utc
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SessionGate {
    Open,
    /// 美股收盘前 MOC 跳空高危窗口（如 04:45–05:05 HKT / 15:45–16:05 ET）
    MocCloseHalt,
    /// 非美股常规交易时段（周末或 09:30–16:00 ET 之外）
    OutsideRegularHours,
}

/// 判断当前 UTC 时间是否处于允许开新仓的美股时段（内置 MOC 收盘熔断）
pub fn evaluate_us_equity_session(
    now_utc: DateTime<Utc>,
    rth_only: bool,
    moc_halt_before_close_mins: u32,
    moc_halt_after_close_mins: u32,
) -> SessionGate {
    let offset = if is_us_eastern_dst(now_utc) {
        FixedOffset::west_opt(4 * 3600).expect("EDT")
    } else {
        FixedOffset::west_opt(5 * 3600).expect("EST")
    };
    let et = now_utc.with_timezone(&offset);
    if matches!(et.weekday(), Weekday::Sat | Weekday::Sun) {
        return if rth_only {
            SessionGate::OutsideRegularHours
        } else {
            SessionGate::Open
        };
    }

    let mins_of_day: u32 = et.hour() * 60 + et.minute();
    let rth_open: u32 = 9 * 60 + 30; // 09:30 ET
    let rth_close: u32 = 16 * 60; // 16:00 ET
    let moc_start = rth_close.saturating_sub(moc_halt_before_close_mins);
    let moc_end = rth_close.saturating_add(moc_halt_after_close_mins);

    // 无论是否开启 rth_only，收盘前后 MOC 跳空保护窗一律禁止新开狙击单！
    if mins_of_day >= moc_start && mins_of_day < moc_end {
        return SessionGate::MocCloseHalt;
    }

    if rth_only && (mins_of_day < rth_open || mins_of_day >= rth_close) {
        return SessionGate::OutsideRegularHours;
    }

    SessionGate::Open
}

fn env_f64(key: &str, default: f64) -> f64 {
    env::var(key)
        .ok()
        .and_then(|v| v.trim().parse::<f64>().ok())
        .unwrap_or(default)
}

fn env_u64(key: &str, default: u64) -> u64 {
    env::var(key)
        .ok()
        .and_then(|v| v.trim().parse::<u64>().ok())
        .unwrap_or(default)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn utc(y: i32, m: u32, d: u32, hh: u32, mm: u32) -> DateTime<Utc> {
        NaiveDate::from_ymd_opt(y, m, d)
            .unwrap()
            .and_hms_opt(hh, mm, 0)
            .unwrap()
            .and_utc()
    }

    #[test]
    fn rejects_banned_symbols_qnt_and_openai() {
        assert!(SymbolPair::new("QNT", "io:QNT").is_err());
        assert!(SymbolPair::new("OPENAI", "io:OPENAI").is_err());
        assert!(SymbolPair::new("NVDA", "xyz:NVDA").is_err());
        assert!(SymbolPair::new("NVDA", "io:NVDA").is_ok());
    }

    #[test]
    fn moc_close_halt_blocks_0450_hkt_winter_tail_risk() {
        // 2026-12-08 04:50 HKT = 2026-12-07 20:50 UTC = 2026-12-07 15:50 EST (收盘前 10 分钟)
        let tail_risk_ts = utc(2026, 12, 7, 20, 50);
        assert_eq!(
            evaluate_us_equity_session(tail_risk_ts, true, 15, 5),
            SessionGate::MocCloseHalt
        );
        // 即使关闭 rth_only，MOC 尾盘窗口依然强制拦截
        assert_eq!(
            evaluate_us_equity_session(tail_risk_ts, false, 15, 5),
            SessionGate::MocCloseHalt
        );

        // 2026-12-07 20:30 UTC = 15:30 EST -> 正常交易时段
        assert_eq!(
            evaluate_us_equity_session(utc(2026, 12, 7, 20, 30), true, 15, 5),
            SessionGate::Open
        );
    }

    #[test]
    fn live_double_authorization_rejects_unarmed_live_mode() {
        let mut cfg = LiveSniperConfig::default();
        assert!(cfg.verify_live_double_authorization(false).is_ok());

        cfg.dry_run = false;
        assert!(cfg.verify_live_double_authorization(false).is_err());
    }
}
