use anyhow::{Context, Result};
use chrono::{DateTime, Datelike, FixedOffset, NaiveDate, Timelike, Utc, Weekday};
use serde::Deserialize;
use std::path::Path;

fn default_hard_cap_buffer_ratio() -> f64 {
    1.15
}

fn default_flatten_extra_skew_bps() -> f64 {
    0.30
}

fn default_flatten_timeout_secs() -> u64 {
    120
}

fn default_flatten_log_interval_secs() -> u64 {
    30
}

fn default_max_plausible_notional_to_equity_ratio() -> f64 {
    5.0
}

fn default_lighter_rest_details_url() -> String {
    "https://mainnet.zklighter.elliot.ai/api/v1/orderBookDetails".to_string()
}

fn default_lighter_ws_url() -> String {
    "wss://mainnet.zklighter.elliot.ai/stream".to_string()
}

fn default_lighter_ref_symbol() -> String {
    "US500".to_string()
}

fn default_open_hour_defense_enabled() -> bool {
    true
}

fn default_open_hour_min_spread_bps() -> f64 {
    0.35
}

fn default_open_hour_extra_edge_bps() -> f64 {
    0.0
}

fn default_open_close_reduce_only() -> bool {
    true
}

fn default_asym_retreat_start_ratio() -> f64 {
    0.35
}

fn default_asym_retreat_min_bps() -> f64 {
    0.20
}

fn default_asym_retreat_max_bps() -> f64 {
    0.60
}

fn default_ref_basis_ema_secs() -> f64 {
    120.0
}

fn default_ref_basis_warmup_secs() -> u64 {
    60
}

fn default_ref_basis_deadband_bps() -> f64 {
    0.30
}

fn default_ref_basis_retreat_trigger_bps() -> f64 {
    0.60
}

fn default_ref_basis_retreat_bps() -> f64 {
    0.80
}

fn default_lighter_fast_window_ms() -> u64 {
    200
}

fn default_lighter_fast_cancel_bps() -> f64 {
    0.80
}

fn default_lighter_slow_window_ms() -> u64 {
    1000
}

fn default_lighter_slow_retreat_bps() -> f64 {
    0.60
}

fn default_lighter_slow_retreat_edge_bps() -> f64 {
    0.80
}

fn default_lighter_slow_cancel_bps() -> f64 {
    1.20
}

fn default_lighter_one_sided_cooldown_ms() -> u64 {
    1000
}

fn default_event_naked_expose_bps() -> f64 {
    0.22
}

fn default_spread_exit_ratio() -> f64 {
    0.50
}

fn default_same_px_keep_min_size_ratio() -> f64 {
    0.40
}

fn default_enable_dust_netting() -> bool {
    true
}

fn default_allow_reduce_1tick_improve() -> bool {
    true
}

fn default_reduce_improve_min_spread_bps() -> f64 {
    0.20
}

fn default_short_aging_start_secs() -> u64 {
    900
}

fn default_short_aging_skew_bps_per_min() -> f64 {
    0.04
}

fn default_short_aging_max_extra_skew_bps() -> f64 {
    1.20
}

fn default_post_fill_same_side_cooldown_ms() -> u64 {
    900
}

fn default_post_fill_window_secs() -> u64 {
    20
}

fn default_post_fill_step_back_bps() -> f64 {
    0.25
}

fn default_post_fill_max_step_back_bps() -> f64 {
    0.75
}

fn default_obi_levels() -> usize {
    5
}

fn default_obi_retreat_trigger() -> f64 {
    0.75
}

fn default_obi_max_retreat_bps() -> f64 {
    0.40
}

fn default_obi_pause_trigger() -> f64 {
    0.92
}

fn default_local_vol_widen_start_bps() -> f64 {
    1.20
}

fn default_local_vol_widen_max_bps() -> f64 {
    0.80
}

fn default_trade_sweep_window_ms() -> u64 {
    2000
}

fn default_trade_sweep_pause_notional_usd() -> f64 {
    20_000.0
}

fn default_twap_window_secs() -> u64 {
    60
}

fn default_twap_min_notional_usd() -> f64 {
    30_000.0
}

fn default_twap_imbalance_trigger() -> f64 {
    0.65
}

fn default_twap_retreat_bps() -> f64 {
    0.40
}

/// 美国 2007+ 夏令时：3 月第 2 个周日 07:00 UTC 起至 11 月第 1 个周日 06:00 UTC 止为 EDT。
/// 纯 chrono 计算，不依赖 chrono-tz。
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

/// 美东工作日 09:30–10:30（不含 10:30）为开盘首小时。周末恒为 false。
pub fn is_us_market_open_hour_utc(now_utc: DateTime<Utc>) -> bool {
    let offset = if is_us_eastern_dst(now_utc) {
        FixedOffset::west_opt(4 * 3600).expect("EDT offset")
    } else {
        FixedOffset::west_opt(5 * 3600).expect("EST offset")
    };
    let et = now_utc.with_timezone(&offset);
    if matches!(et.weekday(), Weekday::Sat | Weekday::Sun) {
        return false;
    }
    let mins = et.hour() * 60 + et.minute();
    (9 * 60 + 30..10 * 60 + 30).contains(&mins)
}

/// 美东工作日 15:00–16:00（不含 16:00）为美股尾盘 MOC 毒流高发小时。周末恒为 false。
pub fn is_us_market_close_hour_utc(now_utc: DateTime<Utc>) -> bool {
    let offset = if is_us_eastern_dst(now_utc) {
        FixedOffset::west_opt(4 * 3600).expect("EDT offset")
    } else {
        FixedOffset::west_opt(5 * 3600).expect("EST offset")
    };
    let et = now_utc.with_timezone(&offset);
    if matches!(et.weekday(), Weekday::Sat | Weekday::Sun) {
        return false;
    }
    let mins = et.hour() * 60 + et.minute();
    (15 * 60..16 * 60).contains(&mins)
}

#[derive(Debug, Clone, Deserialize)]
pub struct AppConfig {
    pub exchange: ExchangeConfig,
    pub quote: QuoteConfig,
    pub inventory: InventoryConfig,
    pub risk: RiskConfig,
    pub telemetry: TelemetryConfig,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RefFeedSource {
    Lighter,
    Hyperliquid,
    None,
}

#[derive(Debug, Clone, Deserialize)]
pub struct ExchangeConfig {
    pub symbol: String,
    pub rest_base_url: String,
    pub ws_url: String,
    /// 可选慢参考源；省略时若 enable_hl_ref=true 默认切至 Lighter US500（更稳、P99 ~5.8ms）
    #[serde(default)]
    pub ref_feed_source: Option<RefFeedSource>,
    #[serde(default = "default_lighter_rest_details_url")]
    pub lighter_rest_details_url: String,
    #[serde(default = "default_lighter_ws_url")]
    pub lighter_ws_url: String,
    #[serde(default = "default_lighter_ref_symbol")]
    pub lighter_ref_symbol: String,
    pub enable_hl_ref: bool,
    pub hl_ws_url: String,
    pub hl_ref_coin: String,
}

impl ExchangeConfig {
    pub fn effective_ref_feed(&self) -> RefFeedSource {
        match self.ref_feed_source {
            Some(src) => src,
            None => {
                if self.enable_hl_ref {
                    RefFeedSource::Lighter
                } else {
                    RefFeedSource::None
                }
            }
        }
    }
}

#[derive(Debug, Clone, Deserialize)]
pub struct QuoteConfig {
    pub min_spread_bps: f64,
    pub levels_per_side: usize,
    pub level_notional_usd: f64,
    pub level_step_bps: f64,
    pub base_edge_offset_bps: f64,
    pub price_hysteresis_bps: f64,
    pub size_hysteresis_ratio: f64,
    pub allow_alo_slide: bool,
    /// 常规模式是否允许跨入外部 BBO 内侧报价（默认 false：买单 <= 外部买一，卖单 >= 外部卖一，防止自我抬价螺旋）
    #[serde(default)]
    pub allow_improve_bbo_in_normal: bool,
    pub ref_basis_skew_weight: f64,
    /// 美东开盘首小时防毒：抬高最小点差并加双边额外 edge。旧 config 省略时默认开启。
    #[serde(default = "default_open_hour_defense_enabled")]
    pub open_hour_defense_enabled: bool,
    #[serde(default = "default_open_hour_min_spread_bps")]
    pub open_hour_min_spread_bps: f64,
    #[serde(default = "default_open_hour_extra_edge_bps")]
    pub open_hour_extra_edge_bps: f64,
    /// Phase 2：美东开盘首小时（09:30–10:30 ET）与尾盘（15:00–16:00 ET）切换为只减不加（切除 81% 亏损源）
    #[serde(default = "default_open_close_reduce_only")]
    pub open_close_reduce_only: bool,
    /// 点差门控退出迟滞系数（默认 0.55）：已在场挂单仅在外部点差跌破 `eff_min_spread * spread_exit_ratio` 时才撤单，
    /// 根治点差在 0.38~0.42 bps 临界闪烁导致的 `oo: 0<->2` 频繁撤挂、丢排位与令牌桶耗尽。
    #[serde(default = "default_spread_exit_ratio")]
    pub spread_exit_ratio: f64,
    /// 同 Tick 队列优先级保护：目标价与当前真实在场活单同价且剩余量 >= `new_sz * ratio`（默认 0.40）时保持不动，
    /// 绝不为补齐微小残量而撤单排到 $123k+ 深度队尾去接扫单毒流。
    #[serde(default = "default_same_px_keep_min_size_ratio")]
    pub same_px_keep_min_size_ratio: f64,
    /// 自动清尘对齐：持 ~1 档仓位平仓或存在 < $12.5 碎仓时自动微调对侧挂单量使成交后净仓精确归零。
    #[serde(default = "default_enable_dust_netting")]
    pub enable_dust_netting: bool,
    /// 宽点差下仅允许减仓侧（持仓 >= 1.05 * minNotional 且点差 >= reduce_improve_min_spread_bps）向内贴 1 Tick 抢占队首加速周转；
    /// 加仓侧与空仓态仍严格 <= 外部买一 / >= 外部卖一，且 1 Tick (0.0014 bps) << 0.15 bps 价格死区，数学上免疫 8ms 抢跑机器人追价螺旋。
    #[serde(default = "default_allow_reduce_1tick_improve")]
    pub allow_reduce_1tick_improve: bool,
    #[serde(default = "default_reduce_improve_min_spread_bps")]
    pub reduce_improve_min_spread_bps: f64,
}

#[derive(Debug, Clone, Deserialize)]
pub struct InventoryConfig {
    pub hard_cap_usd: f64,
    #[serde(default = "default_hard_cap_buffer_ratio")]
    pub hard_cap_buffer_ratio: f64,
    pub soft_cap_ratio: f64,
    pub base_skew_bps_at_full: f64,
    #[serde(default = "default_flatten_extra_skew_bps")]
    pub flatten_extra_skew_bps: f64,
    /// 744430 非对称退避：|inv_ratio| 从 start 到 soft_cap 时，只加宽加仓侧。
    #[serde(default = "default_asym_retreat_start_ratio")]
    pub asym_retreat_start_ratio: f64,
    #[serde(default = "default_asym_retreat_min_bps")]
    pub asym_retreat_min_bps: f64,
    #[serde(default = "default_asym_retreat_max_bps")]
    pub asym_retreat_max_bps: f64,
    pub long_aging_start_secs: u64,
    pub long_aging_skew_bps_per_min: f64,
    pub long_aging_max_extra_skew_bps: f64,
    /// 对称空头持仓老化衰减（修复 12-08 亚欧盘空头死扛 25~106 分钟被慢牛抽血 95.7% 亏损的盲区）
    #[serde(default = "default_short_aging_start_secs")]
    pub short_aging_start_secs: u64,
    #[serde(default = "default_short_aging_skew_bps_per_min")]
    pub short_aging_skew_bps_per_min: f64,
    #[serde(default = "default_short_aging_max_extra_skew_bps")]
    pub short_aging_max_extra_skew_bps: f64,
    /// 同侧成交后冷却与阶梯退避（阻断 13:27 HKT 连续 4 笔在 7241.292 原地补单喂给吸筹盘）
    #[serde(default = "default_post_fill_same_side_cooldown_ms")]
    pub post_fill_same_side_cooldown_ms: u64,
    #[serde(default = "default_post_fill_window_secs")]
    pub post_fill_window_secs: u64,
    #[serde(default = "default_post_fill_step_back_bps")]
    pub post_fill_step_back_bps: f64,
    #[serde(default = "default_post_fill_max_step_back_bps")]
    pub post_fill_max_step_back_bps: f64,
}

#[derive(Debug, Clone, Deserialize)]
pub struct RiskConfig {
    pub hourly_loss_limit_usd: f64,
    pub daily_loss_limit_usd: f64,
    pub ws_stale_timeout_ms: u64,
    pub vol_jump_window_ms: u64,
    pub vol_jump_halt_bps: f64,
    pub vol_jump_cooldown_secs: u64,
    #[serde(default = "default_ref_basis_ema_secs")]
    pub ref_basis_ema_secs: f64,
    pub ref_basis_dev_halt_bps: f64,
    #[serde(default = "default_ref_basis_warmup_secs")]
    pub ref_basis_warmup_secs: u64,
    #[serde(default = "default_ref_basis_deadband_bps")]
    pub ref_basis_deadband_bps: f64,
    #[serde(default = "default_ref_basis_retreat_trigger_bps")]
    pub ref_basis_retreat_trigger_bps: f64,
    #[serde(default = "default_ref_basis_retreat_bps")]
    pub ref_basis_retreat_bps: f64,
    #[serde(default = "default_lighter_fast_window_ms")]
    pub lighter_fast_window_ms: u64,
    #[serde(default = "default_lighter_fast_cancel_bps")]
    pub lighter_fast_cancel_bps: f64,
    #[serde(default = "default_lighter_slow_window_ms")]
    pub lighter_slow_window_ms: u64,
    #[serde(default = "default_lighter_slow_retreat_bps")]
    pub lighter_slow_retreat_bps: f64,
    #[serde(default = "default_lighter_slow_retreat_edge_bps")]
    pub lighter_slow_retreat_edge_bps: f64,
    #[serde(default = "default_lighter_slow_cancel_bps")]
    pub lighter_slow_cancel_bps: f64,
    #[serde(default = "default_lighter_one_sided_cooldown_ms")]
    pub lighter_one_sided_cooldown_ms: u64,
    /// Phase 2：0ms 事件驱动挂单裸露快撤门槛（bps；默认 0.22 bps 过滤盘口微抖同时秒撤真实撤退裸单）
    #[serde(default = "default_event_naked_expose_bps")]
    pub event_naked_expose_bps: f64,
    /// BULK 原生盘口前 N 档深度失衡（OBI）与本地 1s 渐进波动退避（解决亚欧盘 Lighter 静默期零防御盲区）
    #[serde(default = "default_obi_levels")]
    pub obi_levels: usize,
    #[serde(default = "default_obi_retreat_trigger")]
    pub obi_retreat_trigger: f64,
    #[serde(default = "default_obi_max_retreat_bps")]
    pub obi_max_retreat_bps: f64,
    #[serde(default = "default_obi_pause_trigger")]
    pub obi_pause_trigger: f64,
    #[serde(default = "default_local_vol_widen_start_bps")]
    pub local_vol_widen_start_bps: f64,
    #[serde(default = "default_local_vol_widen_max_bps")]
    pub local_vol_widen_max_bps: f64,
    /// 基于盘口报价推断方向的成交流毒性检测（2s 突发大单扫单 708424 + 60s 持续单边 TWAP 巨鲸 242）
    #[serde(default = "default_trade_sweep_window_ms")]
    pub trade_sweep_window_ms: u64,
    #[serde(default = "default_trade_sweep_pause_notional_usd")]
    pub trade_sweep_pause_notional_usd: f64,
    #[serde(default = "default_twap_window_secs")]
    pub twap_window_secs: u64,
    #[serde(default = "default_twap_min_notional_usd")]
    pub twap_min_notional_usd: f64,
    #[serde(default = "default_twap_imbalance_trigger")]
    pub twap_imbalance_trigger: f64,
    #[serde(default = "default_twap_retreat_bps")]
    pub twap_retreat_bps: f64,
    #[serde(default = "default_flatten_timeout_secs")]
    pub flatten_timeout_secs: u64,
    #[serde(default = "default_flatten_log_interval_secs")]
    pub flatten_log_interval_secs: u64,
    #[serde(default = "default_max_plausible_notional_to_equity_ratio")]
    pub max_plausible_notional_to_equity_ratio: f64,
    /// 可选开仓挂单硬上限；省略时按 2 * levels_per_side + 2 推导（levels_per_side=1 时为 4）
    #[serde(default)]
    pub max_open_orders: Option<usize>,
    pub quote_actions_per_sec: f64,
    pub quote_burst: f64,
    pub cancel_reserve_actions_per_sec: f64,
    pub cancel_reserve_burst: f64,
}

#[derive(Debug, Clone, Deserialize)]
pub struct TelemetryConfig {
    pub ledger_dir: String,
    pub est_maker_rebate_bps: f64,
}

/// 严禁实现 Deserialize 或直接打印私钥
#[derive(Clone)]
pub struct Credentials {
    /// 主交易账户公钥（base58），Account Stream 与 fullAccount 查询均用它
    pub account_pubkey: String,
    /// Agent Wallet（或主账户）Ed25519 私钥（base58）
    pub signer_secret_b58: String,
}

impl std::fmt::Debug for Credentials {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Credentials")
            .field("account_pubkey", &self.account_pubkey)
            .field("signer_secret_b58", &"<REDACTED>")
            .finish()
    }
}

impl AppConfig {
    /// 挂单数硬上限：默认 2 * levels_per_side + 2（levels_per_side = 1 时为 4）
    pub fn effective_max_open_orders(&self) -> usize {
        self.risk
            .max_open_orders
            .unwrap_or(2 * self.quote.levels_per_side + 2)
    }

    pub fn load(path: &Path) -> Result<Self> {
        let raw = std::fs::read_to_string(path)
            .with_context(|| format!("failed to read config file: {}", path.display()))?;
        let cfg: Self = toml::from_str(&raw).context("failed to parse TOML config")?;
        anyhow::ensure!(
            cfg.risk.quote_actions_per_sec + cfg.risk.cancel_reserve_actions_per_sec <= 4.01,
            "total write rate budget must not exceed 4.0 actions/s"
        );
        anyhow::ensure!(
            cfg.quote.levels_per_side >= 1 && cfg.quote.levels_per_side <= 2,
            "levels_per_side must be 1 or 2 for sandbox"
        );
        anyhow::ensure!(
            cfg.inventory.hard_cap_usd > 0.0 && cfg.inventory.hard_cap_buffer_ratio >= 1.0,
            "hard_cap_usd must be > 0 and hard_cap_buffer_ratio >= 1.0"
        );
        anyhow::ensure!(
            cfg.inventory.soft_cap_ratio > 0.0 && cfg.inventory.soft_cap_ratio < 1.0,
            "soft_cap_ratio must be in (0, 1)"
        );
        anyhow::ensure!(
            cfg.risk.flatten_timeout_secs >= 10 && cfg.risk.flatten_log_interval_secs >= 1,
            "flatten_timeout_secs must be >= 10 and flatten_log_interval_secs >= 1"
        );
        anyhow::ensure!(
            cfg.risk.max_plausible_notional_to_equity_ratio > 0.0,
            "max_plausible_notional_to_equity_ratio must be > 0"
        );
        if let Some(cap) = cfg.risk.max_open_orders {
            anyhow::ensure!(
                cap >= 2 * cfg.quote.levels_per_side,
                "max_open_orders must be >= 2 * levels_per_side"
            );
        }
        Ok(cfg)
    }
}

impl Credentials {
    pub fn from_env() -> Result<Self> {
        let account_pubkey = std::env::var("BULK_ACCOUNT_PUBKEY")
            .context("missing env BULK_ACCOUNT_PUBKEY")?;
        let signer_secret_b58 = std::env::var("BULK_SIGNER_SECRET_KEY")
            .context("missing env BULK_SIGNER_SECRET_KEY")?;
        Ok(Self {
            account_pubkey: account_pubkey.trim().to_string(),
            signer_secret_b58: signer_secret_b58.trim().to_string(),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn effective_max_open_orders_derives_from_levels_per_side() {
        let raw = include_str!("../config.example.toml");
        let cfg: AppConfig = toml::from_str(raw).unwrap();
        assert_eq!(cfg.quote.levels_per_side, 1);
        assert_eq!(cfg.effective_max_open_orders(), 4);
        assert_eq!(cfg.exchange.effective_ref_feed(), RefFeedSource::Lighter);
        assert_eq!(cfg.exchange.lighter_ref_symbol, "US500");
        assert!(!cfg.quote.allow_improve_bbo_in_normal);
        assert!((cfg.quote.level_notional_usd - 140.0).abs() < 1e-9);
        assert!((cfg.quote.price_hysteresis_bps - 0.10).abs() < 1e-9);
        assert!((cfg.inventory.hard_cap_usd - 450.0).abs() < 1e-9);
        assert!((cfg.inventory.hard_cap_buffer_ratio - 1.15).abs() < 1e-9);
        assert!((cfg.risk.max_plausible_notional_to_equity_ratio - 5.0).abs() < 1e-9);
        assert!((cfg.quote.min_spread_bps - 0.12).abs() < 1e-9);
        assert!((cfg.quote.spread_exit_ratio - 0.50).abs() < 1e-9);
        assert!(cfg.quote.open_hour_defense_enabled);
        assert!((cfg.quote.open_hour_min_spread_bps - 0.35).abs() < 1e-9);
        assert!((cfg.quote.open_hour_extra_edge_bps - 0.0).abs() < 1e-9);
        assert!(cfg.quote.open_close_reduce_only);
        assert!(cfg.quote.allow_reduce_1tick_improve);
        assert!((cfg.quote.reduce_improve_min_spread_bps - 0.20).abs() < 1e-9);
        assert!((cfg.inventory.asym_retreat_start_ratio - 0.35).abs() < 1e-9);
        assert!((cfg.inventory.asym_retreat_min_bps - 0.20).abs() < 1e-9);
        assert!((cfg.inventory.asym_retreat_max_bps - 0.60).abs() < 1e-9);
        assert!((cfg.risk.quote_burst - 14.0).abs() < 1e-9);
        assert!((cfg.risk.ref_basis_ema_secs - 120.0).abs() < 1e-9);
        assert_eq!(cfg.risk.ref_basis_warmup_secs, 60);
        assert!((cfg.risk.ref_basis_deadband_bps - 0.30).abs() < 1e-9);
        assert!((cfg.risk.ref_basis_retreat_trigger_bps - 0.60).abs() < 1e-9);
        assert!((cfg.risk.ref_basis_retreat_bps - 0.80).abs() < 1e-9);
        assert!((cfg.risk.ref_basis_dev_halt_bps - 5.0).abs() < 1e-9);
        assert_eq!(cfg.risk.lighter_fast_window_ms, 200);
        assert!((cfg.risk.lighter_fast_cancel_bps - 0.80).abs() < 1e-9);
        assert_eq!(cfg.risk.lighter_slow_window_ms, 1000);
        assert!((cfg.risk.lighter_slow_retreat_bps - 0.60).abs() < 1e-9);
        assert!((cfg.risk.lighter_slow_retreat_edge_bps - 0.80).abs() < 1e-9);
        assert!((cfg.risk.lighter_slow_cancel_bps - 1.20).abs() < 1e-9);
        assert_eq!(cfg.risk.lighter_one_sided_cooldown_ms, 1000);
        assert!((cfg.risk.event_naked_expose_bps - 0.22).abs() < 1e-9);

        let mut cfg2 = cfg.clone();
        cfg2.quote.levels_per_side = 2;
        assert_eq!(cfg2.effective_max_open_orders(), 6);

        cfg2.risk.max_open_orders = Some(8);
        assert_eq!(cfg2.effective_max_open_orders(), 8);
    }

    fn utc(y: i32, m: u32, d: u32, hh: u32, mm: u32) -> DateTime<Utc> {
        NaiveDate::from_ymd_opt(y, m, d)
            .unwrap()
            .and_hms_opt(hh, mm, 0)
            .unwrap()
            .and_utc()
    }

    #[test]
    fn legacy_config_omitting_scheme15_keys_boots_with_code_defaults() {
        let raw = r#"
[exchange]
symbol = "US500-USD"
rest_base_url = "https://mainnet-api1.bulk.trade/api/v1"
ws_url = "wss://mainnet-ws1.bulk.trade"
enable_hl_ref = true
hl_ws_url = "wss://api.hyperliquid.xyz/ws"
hl_ref_coin = "xyz:SP500"

[quote]
min_spread_bps = 0.40
levels_per_side = 1
level_notional_usd = 60.0
level_step_bps = 0.35
base_edge_offset_bps = 0.0
price_hysteresis_bps = 0.15
size_hysteresis_ratio = 0.15
allow_alo_slide = false
ref_basis_skew_weight = 0.0

[inventory]
hard_cap_usd = 250.0
soft_cap_ratio = 0.70
base_skew_bps_at_full = 0.80
long_aging_start_secs = 900
long_aging_skew_bps_per_min = 0.04
long_aging_max_extra_skew_bps = 1.20

[risk]
hourly_loss_limit_usd = 10.0
daily_loss_limit_usd = 20.0
ws_stale_timeout_ms = 1500
vol_jump_window_ms = 1000
vol_jump_halt_bps = 5.0
vol_jump_cooldown_secs = 15
ref_basis_ema_secs = 60.0
ref_basis_dev_halt_bps = 5.0
quote_actions_per_sec = 3.0
quote_burst = 10.0
cancel_reserve_actions_per_sec = 1.0
cancel_reserve_burst = 16.0

[telemetry]
ledger_dir = "logs"
est_maker_rebate_bps = 0.5
"#;
        let cfg: AppConfig = toml::from_str(raw).unwrap();
        assert!((cfg.inventory.hard_cap_usd - 250.0).abs() < 1e-9);
        assert!((cfg.inventory.hard_cap_buffer_ratio - 1.15).abs() < 1e-9);
        assert!((cfg.risk.max_plausible_notional_to_equity_ratio - 5.0).abs() < 1e-9);
        assert!(!cfg.quote.allow_improve_bbo_in_normal);
        assert!(cfg.quote.open_hour_defense_enabled);
        assert!((cfg.quote.open_hour_min_spread_bps - 0.35).abs() < 1e-9);
        assert!((cfg.quote.open_hour_extra_edge_bps - 0.0).abs() < 1e-9);
        assert!(cfg.quote.allow_reduce_1tick_improve);
        assert!((cfg.inventory.asym_retreat_start_ratio - 0.35).abs() < 1e-9);
        assert!((cfg.risk.ref_basis_ema_secs - 60.0).abs() < 1e-9);
        assert_eq!(cfg.risk.ref_basis_warmup_secs, 60);
        assert!((cfg.risk.ref_basis_retreat_bps - 0.8).abs() < 1e-9);
        assert_eq!(cfg.risk.lighter_fast_window_ms, 200);
        assert_eq!(cfg.risk.lighter_one_sided_cooldown_ms, 1000);
        assert!(cfg.exchange.effective_ref_feed() == RefFeedSource::Lighter);
    }

    #[test]
    fn us_open_hour_follows_eastern_dst_and_skips_weekends() {
        assert!(!is_us_eastern_dst(utc(2026, 3, 8, 6, 59)));
        assert!(is_us_eastern_dst(utc(2026, 3, 8, 7, 0)));
        assert!(is_us_eastern_dst(utc(2026, 7, 6, 12, 0)));
        assert!(is_us_eastern_dst(utc(2026, 11, 1, 5, 59)));
        assert!(!is_us_eastern_dst(utc(2026, 11, 1, 6, 0)));
        assert!(!is_us_eastern_dst(utc(2026, 12, 4, 12, 0)));

        // 2026-12-04 Friday EST (UTC-5): 09:30–10:30 ET = 14:30–15:30 UTC
        assert!(!is_us_market_open_hour_utc(utc(2026, 12, 4, 14, 29)));
        assert!(is_us_market_open_hour_utc(utc(2026, 12, 4, 14, 30)));
        assert!(is_us_market_open_hour_utc(utc(2026, 12, 4, 15, 29)));
        assert!(!is_us_market_open_hour_utc(utc(2026, 12, 4, 15, 30)));
        // Saturday
        assert!(!is_us_market_open_hour_utc(utc(2026, 12, 5, 14, 30)));

        // 2026-07-06 Monday EDT (UTC-4): 09:30–10:30 ET = 13:30–14:30 UTC
        assert!(!is_us_market_open_hour_utc(utc(2026, 7, 6, 13, 29)));
        assert!(is_us_market_open_hour_utc(utc(2026, 7, 6, 13, 30)));
        assert!(is_us_market_open_hour_utc(utc(2026, 7, 6, 14, 29)));
        assert!(!is_us_market_open_hour_utc(utc(2026, 7, 6, 14, 30)));

        // Close hour (15:00–16:00 ET):
        // EST (UTC-5): 20:00–21:00 UTC (HKT 04:00–05:00)
        assert!(!is_us_market_close_hour_utc(utc(2026, 12, 4, 19, 59)));
        assert!(is_us_market_close_hour_utc(utc(2026, 12, 4, 20, 0)));
        assert!(is_us_market_close_hour_utc(utc(2026, 12, 4, 20, 59)));
        assert!(!is_us_market_close_hour_utc(utc(2026, 12, 4, 21, 0)));
        assert!(!is_us_market_close_hour_utc(utc(2026, 12, 5, 20, 30)));
        // EDT (UTC-4): 19:00–20:00 UTC (HKT 03:00–04:00)
        assert!(!is_us_market_close_hour_utc(utc(2026, 7, 6, 18, 59)));
        assert!(is_us_market_close_hour_utc(utc(2026, 7, 6, 19, 0)));
        assert!(is_us_market_close_hour_utc(utc(2026, 7, 6, 19, 59)));
        assert!(!is_us_market_close_hour_utc(utc(2026, 7, 6, 20, 0)));
    }
}
