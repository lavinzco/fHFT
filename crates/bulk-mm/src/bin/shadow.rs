//! Offline BULK micro-grid shadow entry.
//!
//! This binary never places orders. It has no exchange client and no live
//! default. `--live` is refused so a later single-file release build cannot
//! be pointed at a market by accident.

use bulk_mm::{BulkGridConfig, BulkShadowEngine};

fn main() {
    if std::env::args()
        .skip(1)
        .any(|arg| arg == "--live" || arg.starts_with("--live="))
    {
        eprintln!("refusing --live: bulk-mm-shadow is dry-run only and does not place orders");
        std::process::exit(2);
    }

    let mut engine = BulkShadowEngine::new(BulkGridConfig::default());
    engine.on_fair_price(0, 100.0);
    let mid = (engine.active_bids[0].price + engine.active_asks[0].price) / 2.0;
    engine.on_bulk_trade(1, mid);

    println!(
        "bulk-mm shadow dry-run bids={} asks={} fills={} inventory_usd={:.2} orders_placed=0",
        engine.active_bids.len(),
        engine.active_asks.len(),
        engine.markout.stats.fills,
        engine.q_usd
    );
}
