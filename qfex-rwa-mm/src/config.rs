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
            NetworkEnv::Uat => "wss://trade.qfex.io".to_string(),
            NetworkEnv::Mainnet => "wss://trade.qfex.com".to_string(),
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

fn default_true() -> bool {
    true
}

#[derive(Debug, Clone, Deserialize)]
pub struct TargetMarketConfig {
    pub symbol: String,
    pub lighter_market_id: Option<u32>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct AppConfig {
    pub probe: ProbeConfig,
    #[serde(default)]
    pub markets: Vec<TargetMarketConfig>,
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
        };
        assert!(cfg.validate().is_err());
    }
}
