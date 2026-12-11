// arcus-rwa-mm/src/marketdata/mod.rs
#![allow(dead_code)]

pub mod arcus_ws;
pub mod bulk_ws;
pub mod lighter_ws;

use std::time::{SystemTime, UNIX_EPOCH};

/// 跨模块统一的时间戳辅助函数
pub fn now_ns() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("system clock before UNIX_EPOCH")
        .as_nanos() as u64
}

pub fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("system clock before UNIX_EPOCH")
        .as_millis() as u64
}

/// 驱动策略引擎与遥测层即时唤醒的事件枚举
#[derive(Debug, Clone)]
pub enum MarketWake {
    ArcusBbo { market_id: u32 },
    ArcusGuard { market_id: u32, reason: String },
    ArcusTrade { market_id: u32, price: rust_decimal::Decimal, side: String },
    BulkTick { symbol: String },
    LighterTick { symbol: String },
}
