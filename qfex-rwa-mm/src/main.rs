mod auth;
mod config;
mod probe;
mod protocol;

use anyhow::{bail, Result};
use clap::Parser;
use config::{AppConfig, NetworkEnv};
use std::path::PathBuf;
use tracing::info;
use tracing_subscriber::EnvFilter;

#[derive(Debug, Parser)]
#[command(
    name = "qfex-rwa-mm",
    about = "QFEX 0 bps ALO US Equities Perp MM (Stage 1: dry-run & matching-engine RTT probe)"
)]
struct Cli {
    /// Target environment (default: uat)
    #[arg(long, value_enum, default_value_t = NetworkEnv::Uat)]
    env: NetworkEnv,

    /// Mandatory safety interlock for any mainnet write operation (--probe-rtt)
    #[arg(long, default_value_t = false)]
    confirm_mainnet: bool,

    /// Path to Stage 1 probe TOML config
    #[arg(long, default_value = "config/stage1_probe.toml")]
    config: PathBuf,

    /// Mode 1: zero-write connectivity, /refdata precision & private auth/balance check
    #[arg(long, conflicts_with = "probe_rtt")]
    dry_run: bool,

    /// Mode 2: far-off Post-Only (ALO) place + cancel RTT & raw JSON Schema probe
    #[arg(long, conflicts_with = "dry_run")]
    probe_rtt: bool,

    /// Target symbol for --probe-rtt
    #[arg(long, default_value = "MSTR-USD")]
    probe_symbol: String,

    /// Number of place+cancel rounds for --probe-rtt
    #[arg(long, default_value_t = 10)]
    probe_rounds: usize,

    /// Cancel by client_order_id instead of exchange order_id during --probe-rtt
    #[arg(long, default_value_t = false)]
    probe_cancel_by_client_id: bool,

    /// Skip cancel_on_disconnect arming during --probe-rtt
    #[arg(long, default_value_t = false)]
    skip_cod: bool,
}

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")),
        )
        .init();

    let cli = Cli::parse();

    // 绝对安全红线：主网任何写操作（--probe-rtt）必须显式双开关 --env mainnet --confirm-mainnet
    if cli.probe_rtt && cli.env == NetworkEnv::Mainnet && !cli.confirm_mainnet {
        bail!("refusing to run mainnet write probe (--probe-rtt) without explicit --confirm-mainnet");
    }

    let cfg = AppConfig::load(&cli.config)?;
    info!(
        env = cli.env.as_str(),
        config = %cli.config.display(),
        "qfex-rwa-mm starting (Stage 1)"
    );

    if cli.dry_run {
        probe::run_dry_run(cli.env, &cfg).await?;
    } else if cli.probe_rtt {
        probe::run_probe_rtt(
            cli.env,
            &cfg,
            &cli.probe_symbol,
            cli.probe_rounds,
            cli.probe_cancel_by_client_id,
            cli.skip_cod,
        )
        .await?;
    } else {
        bail!("must specify either --dry-run or --probe-rtt");
    }

    Ok(())
}
