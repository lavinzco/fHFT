//! Offline Entropy shadow entry.
//!
//! This binary never places orders. It has no exchange client and no live
//! default. `--live` is refused so a later single-file release build cannot
//! be pointed at a market by accident.
//!
//! The 0.8 figure below is only the documented Lighter hedge-slip buffer.
//! It is not an Entropy taker fee and it is not used to send an order.

use entropy_sniper::{EntropyShadowSniper, SniperConfig};

fn main() {
    if std::env::args()
        .skip(1)
        .any(|arg| arg == "--live" || arg.starts_with("--live="))
    {
        eprintln!(
            "refusing --live: entropy-sniper-shadow is dry-run only and does not place orders"
        );
        std::process::exit(2);
    }

    let mut sniper = EntropyShadowSniper::new("io:NVDA", SniperConfig::new(0.8));
    sniper.on_entropy_bbo(0, 100.0, 100.05);
    sniper.on_lighter_fair(0, 100.0);

    println!(
        "entropy-sniper shadow dry-run symbol={} active={} completed={} orders_placed=0",
        sniper.symbol,
        sniper.active_signals.len(),
        sniper.completed.len()
    );
}
