mod live;
mod telemetry;
mod execution;
mod marketdata;
mod strategy;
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
#[command(name = "arcus-rwa-mm", about = "Arcus RWA Equities 300u Sandbox MM")]
struct Cli {
    /// Target environment (default: testnet)
    #[arg(long, value_enum, default_value_t = NetworkEnv::Testnet)]
    env: NetworkEnv,

    /// Required safety interlock when targeting mainnet
    #[arg(long, default_value_t = false)]
    confirm_mainnet: bool,

    /// Path to strategy TOML config
    #[arg(long, default_value = "config/sandbox_300u.toml")]
    config: PathBuf,

    /// Mode 1: read-only connectivity, market spec, rate limit & local sign check
    #[arg(long, conflicts_with_all = ["probe_rtt", "live"])]
    dry_run: bool,

    /// Mode 2: 10-round far-off ALO place + cancel RTT & schema probe
    #[arg(long, conflicts_with_all = ["dry_run", "live"])]
    probe_rtt: bool,

    /// Mode 3: live dual-venue market making (Stage 2+3)
    #[arg(long, conflicts_with_all = ["dry_run", "probe_rtt"])]
    live: bool,

    /// Symbol used in --probe-rtt
    #[arg(long, default_value = "CRCL-USD")]
    probe_symbol: String,

    /// Rounds used in --probe-rtt
    #[arg(long, default_value_t = 10)]
    probe_rounds: usize,

    /// Cancel by orderId instead of clientId during --probe-rtt
    #[arg(long, default_value_t = false)]
    probe_cancel_by_order_id: bool,

    /// Skip scheduleCancel arm/disarm probe
    #[arg(long, default_value_t = false)]
    skip_schedule_cancel: bool,
}

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")),
        )
        .init();

    let cli = Cli::parse();

    if cli.env == NetworkEnv::Mainnet && !cli.confirm_mainnet {
        bail!("refusing to run on mainnet without explicit --confirm-mainnet flag");
    }

    let cfg = AppConfig::load(&cli.config)?;
    info!(
        env = cli.env.as_str(),
        config = %cli.config.display(),
        "arcus-rwa-mm starting"
    );

    if cli.dry_run {
        probe::run_dry_run(cli.env, &cfg).await?;
    } else if cli.probe_rtt {
        probe::run_probe_rtt(
            cli.env,
            &cfg,
            &cli.probe_symbol,
            cli.probe_rounds,
            !cli.probe_cancel_by_order_id,
            !cli.skip_schedule_cancel,
        )
        .await?;
    } else if cli.live {
        live::run_live(cli.env, &cfg).await?;
    } else {
        bail!("must specify one of --dry-run, --probe-rtt, or --live");
    }

    Ok(())
}
