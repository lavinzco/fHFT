pub mod lighter_ws;
pub mod qfex_mds_ws;

use std::time::{SystemTime, UNIX_EPOCH};

pub fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("system clock before UNIX_EPOCH")
        .as_millis() as u64
}

#[derive(Debug, Clone)]
pub enum MarketWake {
    QfexBbo { symbol: String },
    LighterTick { symbol: String },
}
