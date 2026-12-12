use anyhow::{bail, Context, Result};
use clap::ValueEnum;
use rust_decimal::Decimal;
use serde::Deserialize;
use std::fmt;
use std::fs;
use std::path::{Path, PathBuf};

#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
pub enum NetworkEnv {
    Uat,
    Mainnet,
}

impl NetworkEnv {
    pub fn as_str(&self) -> &'static str {
        match self {
            NetworkEnv::Uat => "uat",
            NetworkEnv::Mainnet => "mainnet",
        }
    }

    pub fn rest_base(&self) -> String {
        if let Ok(override_url) = std::env::var("QFEX_REST_URL") {
            let trimmed = override_url.trim().trim_end_matches('/');
            if !trimmed.is_empty() {
                return trimmed.to_string();
            }
        }
        match self {
            NetworkEnv::Uat => "https://api.qfex.io".to_string(),
            NetworkEnv::Mainnet => "https://api.qfex.com".to_string(),
        }
    }

    pub fn mds_ws_url(&self) -> String {
        if let Ok(override_url) = std::env::var("QFEX_MDS_WS_URL") {
            let trimmed = override_url.trim();
            if !trimmed.is_empty() {
                return trimmed.to_string();
            }
        }
        match self {
            NetworkEnv::Uat => "wss://mds.qfex.io".to_string(),
            NetworkEnv::Mainnet => "wss://mds.qfex.com".to_string(),
        }
    }

    pub fn trade_ws_url(&self) -> String {
        if let Ok(override_url) = std::env::var("QFEX_TRADE_WS_URL") {
            let trimmed = override_url.trim();
            if !trimmed.is_empty() {
                return trimmed.to_string();
            }
        }
        match self {
            NetworkEnv::Uat => "wss://trade.qfex.io/".to_string(),
            NetworkEnv::Mainnet => "wss://trade.qfex.com/".to_string(),
        }
    }
}

#[derive(Clone)]
pub struct Credentials {
    pub api_key: String,
    pub api_secret: String,
}

impl Credentials {
    pub fn try_from_env() -> Option<Self> {
        let api_key = std::env::var("QFEX_API_KEY").ok()?.trim().to_string();
        let api_secret = std::env::var("QFEX_API_SECRET").ok()?.trim().to_string();
        if api_key.is_empty() || api_secret.is_empty() {
            return None;
        }
        Some(Self {
            api_key,
            api_secret,
        })
    }

    pub fn require_from_env() -> Result<Self> {
        Self::try_from_env().ok_or_else(|| {
            anyhow::anyhow!(
                "missing QFEX_API_KEY or QFEX_API_SECRET in environment (never hardcode credentials)"
            )
        })
    }

    /// 脱敏展示公钥前缀与末尾，严禁输出完整公钥或密钥。
    pub fn masked_key(&self) -> String {
        let chars: Vec<char> = self.api_key.chars().collect();
        if chars.len() <= 10 {
            return format!("***(len={})", chars.len());
        }
        let prefix: String = chars.iter().take(6).collect();
        let suffix: String = chars.iter().skip(chars.len() - 4).collect();
        format!("{prefix}***{suffix}")
    }
}

impl fmt::Debug for Credentials {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Credentials")
            .field("api_key", &self.masked_key())
            .field("api_secret", &"[REDACTED]")
            .finish()
    }
}

#[derive(Debug, Clone, Deserialize)]
pub struct ProbeConfig {
    pub schema_log_path: PathBuf,
    pub far_bid_ratio: Decimal,
    pub target_notional_usd: Decimal,
    pub round_interval_ms: u64,
    pub ws_timeout_ms: u64,
    #[serde(default = "default_true")]
    pub enable_cancel_on_disconnect: bool,
}

impl Default for ProbeConfig {
    fn default() -> Self {
        Self {
            schema_log_path: PathBuf::from("logs/qfex_stage1_schema.jsonl"),
            far_bid_ratio: Decimal::new(94, 2),
            target_notional_usd: Decimal::from(15),
            round_interval_ms: 350,
            ws_timeout_ms: 5000,
            enable_cancel_on_disconnect: true,
        }
    }
}

fn default_true() -> bool {
    true
}

#[derive(Debug, Clone, Deserialize)]
pub struct TargetMarketConfig {
    pub symbol: String,
    pub lighter_market_id: Option<u32>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct RuntimeConfig {
    pub log_dir: PathBuf,
    pub reconcile_interval_secs: u64,
    pub summary_interval_secs: u64,
    pub pending_order_timeout_ms: u64,
}

#[derive(Debug, Clone, Deserialize)]
pub struct RiskConfig {
    pub total_capital_usd: Decimal,
    pub max_combined_notional_usd: Decimal,
    pub hourly_stop_loss_usd: Decimal,
    pub daily_stop_loss_usd: Decimal,
    pub qfex_bbo_max_age_ms: u64,
    #[serde(default = "default_true")]
    pub outside_rth_reduce_only: bool,
    #[serde(default)]
    pub require_lighter_online: bool,
}

#[derive(Debug, Clone, Deserialize)]
#[allow(dead_code)]
pub struct LighterFilterConfig {
    /// 单标的盘口安静上限（兼容旧配置，默认用于日志观测；真正断流由 max_ws_age_ms 判定）
    pub max_age_ms: u64,
    /// 整条 Lighter WS 连接无任何消息/心跳的断流阈值（ms，默认 5000ms）
    #[serde(default = "default_lighter_max_ws_age_ms")]
    pub max_ws_age_ms: u64,
    pub max_spread_bps: Decimal,
    pub max_abs_ret_150ms_bps: Decimal,
}

fn default_lighter_max_ws_age_ms() -> u64 {
    5_000
}

#[derive(Debug, Clone, Deserialize)]
pub struct LiveMarketConfig {
    pub symbol: String,
    pub lighter_market_id: u64,
    pub order_notional_usd: Decimal,
    pub max_net_inventory_usd: Decimal,
    pub soft_skew_usd: Decimal,
    pub one_side_halt_usd: Decimal,
    pub min_open_spread_bps: Decimal,
    pub max_abnormal_spread_bps: Decimal,
    pub lighter_jump_cancel_bps: Decimal,
    pub lighter_jump_cooldown_ms: u64,
    pub basis_ema_window_secs: u64,
    pub basis_defend_bps: Decimal,
    pub min_requote_ms: u64,
    pub inventory_aging_secs: u64,
    #[serde(default)]
    pub allow_pennying: bool,
}

#[derive(Debug, Clone, Deserialize)]
pub struct AppConfig {
    #[serde(default)]
    pub probe: ProbeConfig,
    #[serde(default)]
    pub markets: Vec<TargetMarketConfig>,
    pub runtime: Option<RuntimeConfig>,
    pub risk: Option<RiskConfig>,
    pub lighter_filter: Option<LighterFilterConfig>,
    #[serde(default)]
    pub live_markets: Vec<LiveMarketConfig>,
}

impl AppConfig {
    pub fn load(path: &Path) -> Result<Self> {
        let raw = fs::read_to_string(path)
            .with_context(|| format!("failed to read config file {}", path.display()))?;
        let cfg: Self = toml::from_str(&raw)
            .with_context(|| format!("failed to parse TOML config {}", path.display()))?;
        cfg.validate()?;
        Ok(cfg)
    }

    pub fn validate(&self) -> Result<()> {
        if self.probe.far_bid_ratio <= Decimal::ZERO || self.probe.far_bid_ratio >= Decimal::ONE {
            bail!(
                "probe.far_bid_ratio must be in (0, 1) to stay safely below best bid, got {}",
                self.probe.far_bid_ratio
            );
        }
        if self.probe.target_notional_usd <= Decimal::ZERO {
            bail!(
                "probe.target_notional_usd must be positive, got {}",
                self.probe.target_notional_usd
            );
        }
        if self.probe.ws_timeout_ms < 500 {
            bail!(
                "probe.ws_timeout_ms too small (<500ms): {}",
                self.probe.ws_timeout_ms
            );
        }
        Ok(())
    }

    pub fn require_live_sections(
        &self,
    ) -> Result<(&RuntimeConfig, &RiskConfig, &LighterFilterConfig, &[LiveMarketConfig])> {
        let runtime = self
            .runtime
            .as_ref()
            .ok_or_else(|| anyhow::anyhow!("missing [runtime] section in live config"))?;
        let risk = self
            .risk
            .as_ref()
            .ok_or_else(|| anyhow::anyhow!("missing [risk] section in live config"))?;
        let filter = self
            .lighter_filter
            .as_ref()
            .ok_or_else(|| anyhow::anyhow!("missing [lighter_filter] section in live config"))?;
        if self.live_markets.is_empty() {
            bail!("live config must define at least one [[live_markets]] entry");
        }
        if risk.hourly_stop_loss_usd <= Decimal::ZERO || risk.daily_stop_loss_usd <= Decimal::ZERO {
            bail!("stop loss thresholds must be positive");
        }
        Ok((runtime, risk, filter, &self.live_markets))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::str::FromStr;

    #[test]
    fn credentials_debug_redacts_secret() {
        let creds = Credentials {
            api_key: "qfex_pub_1234567890abcd".to_string(),
            api_secret: "qfex_secret_super_sensitive_value".to_string(),
        };
        let dbg = format!("{creds:?}");
        assert!(!dbg.contains("super_sensitive_value"));
        assert!(!dbg.contains("1234567890"));
        assert!(dbg.contains("[REDACTED]"));
        assert_eq!(creds.masked_key(), "qfex_p***abcd");
    }

    #[test]
    fn config_validation_rejects_unsafe_bid_ratio() {
        let cfg = AppConfig {
            probe: ProbeConfig {
                schema_log_path: PathBuf::from("logs/test.jsonl"),
                far_bid_ratio: Decimal::from_str("1.01").unwrap(),
                target_notional_usd: Decimal::from_str("15").unwrap(),
                round_interval_ms: 350,
                ws_timeout_ms: 5000,
                enable_cancel_on_disconnect: true,
            },
            markets: vec![],
            runtime: None,
            risk: None,
            lighter_filter: None,
            live_markets: vec![],
        };
        assert!(cfg.validate().is_err());
    }

    #[test]
    fn loads_stage1_and_sandbox_100u_configs() {
        let p1 = AppConfig::load(Path::new("config/stage1_probe.toml")).unwrap();
        assert!(!p1.markets.is_empty());
        let p2 = AppConfig::load(Path::new("config/sandbox_100u.toml")).unwrap();
        let (_, risk, _, live_mkts) = p2.require_live_sections().unwrap();
        assert_eq!(risk.total_capital_usd, Decimal::from(100));
        assert_eq!(risk.hourly_stop_loss_usd, Decimal::from_str("2.5").unwrap());
        assert_eq!(risk.daily_stop_loss_usd, Decimal::from_str("5.0").unwrap());
        assert!(risk.outside_rth_reduce_only);
        assert_eq!(live_mkts.len(), 2);
        assert_eq!(live_mkts[0].symbol, "MSTR-USD");
        assert_eq!(live_mkts[1].symbol, "NBIS-USD");
    }
}
