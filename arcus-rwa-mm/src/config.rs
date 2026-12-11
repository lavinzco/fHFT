use anyhow::{bail, Context, Result};
use clap::ValueEnum;
use rust_decimal::Decimal;
use serde::Deserialize;
use std::env;
use std::fs;
use std::path::{Path, PathBuf};

#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
pub enum NetworkEnv {
    Testnet,
    Mainnet,
}

impl NetworkEnv {
    pub fn rest_base(self) -> &'static str {
        match self {
            Self::Testnet => "https://api.testnet.arcus.xyz",
            Self::Mainnet => "https://api.arcus.xyz",
        }
    }

    pub fn ws_url(self) -> &'static str {
        match self {
            Self::Testnet => "wss://api.testnet.arcus.xyz/v1/ws",
            Self::Mainnet => "wss://api.arcus.xyz/v1/ws",
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Testnet => "testnet",
            Self::Mainnet => "mainnet",
        }
    }
}

/// 仅从环境变量加载，不实现 Debug 打印私钥
pub struct Credentials {
    pub address: String,
    pub account_index: u32,
    pub api_key: String,
    pub api_secret: String,
}

impl Credentials {
    pub fn from_env() -> Result<Self> {
        let address = env::var("ARCUS_ADDRESS")
            .context("missing env ARCUS_ADDRESS")?
            .trim()
            .to_owned();
        let account_index: u32 = env::var("ARCUS_ACCOUNT_INDEX")
            .unwrap_or_else(|_| "0".to_owned())
            .trim()
            .parse()
            .context("invalid ARCUS_ACCOUNT_INDEX (must be 0..=9)")?;
        if account_index > 9 {
            bail!("ARCUS_ACCOUNT_INDEX out of range (0..=9): {account_index}");
        }
        let api_key = env::var("ARCUS_API_KEY")
            .context("missing env ARCUS_API_KEY")?
            .trim()
            .to_owned();
        let api_secret = env::var("ARCUS_API_SECRET")
            .context("missing env ARCUS_API_SECRET")?
            .trim()
            .to_owned();

        Ok(Self {
            address,
            account_index,
            api_key,
            api_secret,
        })
    }

    pub fn try_from_env() -> Option<Self> {
        Self::from_env().ok()
    }
}

#[derive(Debug, Clone, Deserialize)]
pub struct AppConfig {
    pub runtime: RuntimeConfig,
    pub risk: RiskConfig,
    pub bulk_filter: BulkFilterConfig,
    pub markets: Vec<MarketStrategyConfig>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct RuntimeConfig {
    pub log_dir: PathBuf,
    pub markets_fallback_poll_secs: u64,
    pub rate_limit_poll_secs: u64,
    pub ws_max_inflight_posts: usize,
    pub ws_rotate_hours: u64,
    pub schedule_cancel_ttl_secs: u64,
    pub schedule_cancel_refresh_secs: u64,
}

#[derive(Debug, Clone, Deserialize)]
pub struct RiskConfig {
    pub total_capital_usdc: Decimal,
    pub max_combined_notional_usd: Decimal,
    pub hourly_stop_loss_usd: Decimal,
    pub daily_stop_loss_usd: Decimal,
    pub trading_bound_min_buffer_pct: Decimal,
    pub arcus_bbo_max_age_ms: u64,
    pub outside_rth_reduce_only: bool,
}

#[derive(Debug, Clone, Deserialize)]
pub struct BulkFilterConfig {
    pub max_age_ms: u64,
    pub max_spread_bps: Decimal,
    pub max_abs_ret_150ms_bps: Decimal,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum StrategyMode {
    MultiTickSkew,
    OneTickCancelGuard,
}

#[derive(Debug, Clone, Deserialize)]
pub struct MarketStrategyConfig {
    pub symbol: String,
    pub market_id: u32,
    pub mode: StrategyMode,
    pub order_notional_usd: Decimal,
    pub max_net_inventory_usd: Decimal,
    pub soft_skew_usd: Decimal,
    pub one_side_halt_usd: Decimal,
    pub min_open_spread_bps: Decimal,
    pub max_abnormal_spread_bps: Decimal,
    pub allow_pennying: bool,
    pub bulk_jump_cancel_bps: Decimal,
    pub bulk_jump_cooldown_ms: u64,
    pub basis_ema_window_secs: u64,
    pub basis_defend_bps: Decimal,
    pub min_requote_ms: u64,
    pub inventory_aging_secs: u64,
}

impl AppConfig {
    pub fn load(path: &Path) -> Result<Self> {
        let raw = fs::read_to_string(path)
            .with_context(|| format!("failed to read config file {}", path.display()))?;
        let cfg: Self = toml::from_str(&raw)
            .with_context(|| format!("failed to parse TOML {}", path.display()))?;
        Ok(cfg)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::str::FromStr;

    #[test]
    fn bundled_configs_parse_and_match_risk_limits() {
        let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("config");

        let w100 = AppConfig::load(&root.join("weekend_100u.toml")).unwrap();
        assert_eq!(w100.runtime.schedule_cancel_ttl_secs, 60);
        assert_eq!(w100.runtime.schedule_cancel_refresh_secs, 20);
        assert_eq!(w100.risk.total_capital_usdc, Decimal::from(100));
        assert_eq!(w100.risk.max_combined_notional_usd, Decimal::from(55));
        assert_eq!(w100.risk.hourly_stop_loss_usd, Decimal::from_str("2.5").unwrap());
        assert_eq!(w100.risk.daily_stop_loss_usd, Decimal::from_str("5.0").unwrap());
        assert!(!w100.risk.outside_rth_reduce_only);
        assert_eq!(w100.markets.len(), 1);
        assert_eq!(w100.markets[0].symbol, "CRCL-USD");
        assert_eq!(w100.markets[0].min_requote_ms, 1500);

        let s300 = AppConfig::load(&root.join("sandbox_300u.toml")).unwrap();
        assert_eq!(s300.runtime.schedule_cancel_ttl_secs, 60);
        assert_eq!(s300.runtime.schedule_cancel_refresh_secs, 20);
        assert_eq!(s300.risk.total_capital_usdc, Decimal::from(300));
        assert_eq!(s300.risk.max_combined_notional_usd, Decimal::from(175));
        assert_eq!(s300.risk.hourly_stop_loss_usd, Decimal::from_str("7.5").unwrap());
        assert_eq!(s300.risk.daily_stop_loss_usd, Decimal::from_str("15.0").unwrap());
        assert_eq!(s300.markets.len(), 2);
    }
}
