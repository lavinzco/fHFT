// arcus-rwa-mm/src/strategy/quote_engine.rs
#![allow(dead_code)]

use crate::config::{BulkFilterConfig, MarketStrategyConfig, RiskConfig, StrategyMode};
use rust_decimal::{Decimal, RoundingStrategy};
use std::str::FromStr;

/// 交易所合约精度与最小下单约束（启动从 /v1/markets 载入）
#[derive(Debug, Clone)]
pub struct MarketSpec {
    pub market_id: u32,
    pub symbol: String,
    pub tick_size: Decimal,
    pub step_size: Decimal,
    pub min_order_size: Decimal,
    pub min_order_notional: Decimal,
}

/// 来自 Arcus bbo 频道的顶档快照
#[derive(Debug, Clone)]
pub struct ArcusBookTop {
    pub best_bid: Decimal,
    pub best_bid_size: Decimal,
    pub best_ask: Decimal,
    pub best_ask_size: Decimal,
    pub age_ms: u64,
}

impl ArcusBookTop {
    pub fn mid(&self) -> Decimal {
        (self.best_bid + self.best_ask) / Decimal::from(2)
    }

    pub fn spread_bps(&self) -> Decimal {
        let mid = self.mid();
        if mid <= Decimal::ZERO {
            return Decimal::ZERO;
        }
        ((self.best_ask - self.best_bid) / mid) * Decimal::from(10_000)
    }

    pub fn spread_ticks(&self, tick_size: Decimal) -> i64 {
        if tick_size <= Decimal::ZERO {
            return 0;
        }
        let ticks = ((self.best_ask - self.best_bid) / tick_size)
            .round_dp_with_strategy(0, RoundingStrategy::ToZero);
        ticks.to_string().parse::<i64>().unwrap_or(0)
    }
}

/// 来自 Arcus marketAttributes / marketUpdates / /v1/markets 的实时保护状态
#[derive(Debug, Clone)]
pub struct MarketGuardState {
    pub status_online: bool,
    pub is_halted: bool,
    pub is_outside_rth: bool,
    pub is_upper_in_expansion_zone: bool,
    pub is_lower_in_expansion_zone: bool,
    pub upper_trading_bound: Option<Decimal>,
    pub lower_trading_bound: Option<Decimal>,
    pub mark_price: Option<Decimal>,
}

/// 来自 BULK l2Snapshot + l2Delta 自愈簿的快信号快照
#[derive(Debug, Clone)]
pub struct BulkSignal {
    pub mid: Decimal,
    pub spread_bps: Decimal,
    pub ret_150ms_bps: Decimal, // 带符号：(mid_now - mid_150ms_ago) / mid_150ms_ago * 10_000
    pub age_ms: u64,
}

/// 单标的当前持仓与冷却/基差状态
#[derive(Debug, Clone)]
pub struct InventoryAndSignalState {
    /// 正数 = LONG，负数 = SHORT，0 = FLAT
    pub position_qty: Decimal,
    /// 当前非零净仓位已持续持有的秒数（空仓时为 0）
    pub holding_secs: u64,
    /// 其它标的当前绝对名义敞口之和（用于校验双币 $175 总敞口上限）
    pub other_markets_abs_notional_usd: Decimal,
    /// 60s 滚动基差 EMA（单位 bps，basis = (bulk_mid - arcus_mid) / arcus_mid * 10_000）
    pub basis_ema_bps: Option<Decimal>,
    /// 当前时间（毫秒，单调时钟或 epoch ms）
    pub now_ms: u64,
    /// 买/卖侧 BULK 跳价防毒冷却截止时间戳（ms）
    pub bid_cooldown_until_ms: u64,
    pub ask_cooldown_until_ms: u64,
}

/// 单侧目标 ALO 挂单指令
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DesiredOrder {
    pub price: Decimal,
    pub qty: Decimal,
    pub reduce_only: bool,
}

/// 报价引擎输出（纯函数结果，由执行层比对活单并落单/撤单）
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum QuoteAction {
    /// 触发硬熔断（ExpansionZone / TradingBound<0.5% / 断流 / HALTED）：全撤并停挂
    CancelAllHalt { reason: &'static str },
    /// 常规报价指令（None 表示该侧应撤单不挂；emergency_cancel_*=true 时跳过 250ms 死区）
    Quote {
        bid: Option<DesiredOrder>,
        ask: Option<DesiredOrder>,
        emergency_cancel_bid: bool,
        emergency_cancel_ask: bool,
        bulk_jump_triggered: bool,
        lighter_jump_triggered: bool,
        basis_defend_triggered: bool,
        new_bid_cooldown_until_ms: u64,
        new_ask_cooldown_until_ms: u64,
        note: &'static str,
    },
}

/// 时间衰减型 60s 基差 EMA 辅助更新器（供行情回调在 BULK 过滤通过后调用）
pub fn update_basis_ema(
    prev_ema: Option<Decimal>,
    bulk_mid: Decimal,
    arcus_mid: Decimal,
    dt_secs: f64,
    window_secs: u64,
) -> Option<Decimal> {
    if arcus_mid <= Decimal::ZERO || bulk_mid <= Decimal::ZERO {
        return prev_ema;
    }
    let basis_bps = ((bulk_mid - arcus_mid) / arcus_mid) * Decimal::from(10_000);
    let Some(prev) = prev_ema else {
        return Some(basis_bps);
    };
    let tau = (window_secs.max(1)) as f64;
    let alpha_f = 1.0 - (-dt_secs.max(0.0) / tau).exp();
    let alpha = Decimal::from_str(&format!("{alpha_f:.6}")).unwrap_or(Decimal::ZERO);
    Some(prev + alpha * (basis_bps - prev))
}

/// 校验 BULK 快信号是否通过非盘中异常过滤（坑 2：age<=400ms, spread<=6bps, |ret_150ms|<=15bps）
pub fn is_bulk_signal_valid(bulk: &BulkSignal, filter: &BulkFilterConfig) -> bool {
    bulk.mid > Decimal::ZERO
        && bulk.age_ms <= filter.max_age_ms
        && bulk.spread_bps >= Decimal::ZERO
        && bulk.spread_bps <= filter.max_spread_bps
        && bulk.ret_150ms_bps.abs() <= filter.max_abs_ret_150ms_bps
}

/// 校验市场健康度、扩张带与价格带 0.5% 缓冲区（坑 1）
fn check_hard_halt(
    guard: &MarketGuardState,
    book: &ArcusBookTop,
    risk: &RiskConfig,
) -> Option<&'static str> {
    if !guard.status_online {
        return Some("MARKET_NOT_ONLINE");
    }
    if guard.is_halted {
        return Some("MARKET_HALTED");
    }
    if book.age_ms > risk.arcus_bbo_max_age_ms {
        return Some("ARCUS_BBO_STALE");
    }
    if book.best_bid <= Decimal::ZERO || book.best_ask <= book.best_bid {
        return Some("ARCUS_BOOK_CROSSED_OR_EMPTY");
    }
    if guard.is_upper_in_expansion_zone || guard.is_lower_in_expansion_zone {
        return Some("EXPANSION_ZONE_ACTIVE");
    }

    let ref_px = guard.mark_price.unwrap_or_else(|| book.mid());
    if ref_px <= Decimal::ZERO {
        return Some("INVALID_REF_PRICE");
    }
    if let Some(ub) = guard.upper_trading_bound {
        let dist_pct = (ub - ref_px) / ref_px;
        if dist_pct < risk.trading_bound_min_buffer_pct {
            return Some("NEAR_UPPER_TRADING_BOUND");
        }
    }
    if let Some(lb) = guard.lower_trading_bound {
        let dist_pct = (ref_px - lb) / ref_px;
        if dist_pct < risk.trading_bound_min_buffer_pct {
            return Some("NEAR_LOWER_TRADING_BOUND");
        }
    }
    None
}

/// 按 0.0001（stepSize=1e-7 整数倍）量化下单量，并强校验 min_order_size 与 min_order_notional。
/// 当 is_reducing_side=true 且当前仓位在单笔目标量 1.25x 以内时，直接对齐 abs_pos_qty 一次性平干净防灰尘仓。
fn compute_order_qty(
    price: Decimal,
    target_notional_usd: Decimal,
    reduce_only: bool,
    is_reducing_side: bool,
    abs_pos_qty: Decimal,
    spec: &MarketSpec,
) -> Option<Decimal> {
    if price <= Decimal::ZERO {
        return None;
    }
    let qty_unit = Decimal::from_str("0.0001")
        .unwrap()
        .max(spec.step_size);

    let mut qty = if reduce_only {
        if abs_pos_qty <= Decimal::ZERO {
            return None;
        }
        // 减仓单优先不超过当前持仓，避免反手；若仓位接近单笔目标量（<=1.25x）则一次性对齐平干净
        let raw_target_qty = target_notional_usd / price;
        let close_all_thresh = raw_target_qty * Decimal::from_str("1.25").unwrap();
        if abs_pos_qty <= close_all_thresh {
            let full_steps =
                (abs_pos_qty / spec.step_size).round_dp_with_strategy(0, RoundingStrategy::ToZero);
            let full_q = (full_steps * spec.step_size).normalize();
            if full_q >= spec.min_order_size && full_q * price >= spec.min_order_notional {
                return Some(full_q);
            }
            return None;
        }
        let desired_raw = raw_target_qty.min(abs_pos_qty);
        let steps = (desired_raw / qty_unit).round_dp_with_strategy(0, RoundingStrategy::ToZero);
        let q = (steps * qty_unit).normalize();
        if q >= spec.min_order_size && q * price >= spec.min_order_notional {
            q
        } else {
            // 若切片后不足最小下单额，但整笔剩余仓位满足交易所下限，则一次性挂满平仓
            let full_steps =
                (abs_pos_qty / spec.step_size).round_dp_with_strategy(0, RoundingStrategy::ToZero);
            let full_q = (full_steps * spec.step_size).normalize();
            if full_q >= spec.min_order_size && full_q * price >= spec.min_order_notional {
                full_q
            } else {
                return None; // 残余灰尘仓位低于 $5 最小名义值
            }
        }
    } else {
        let raw = target_notional_usd / price;
        // 反向挂单且当前净持仓在 1.25x 单笔目标量以内：直接对齐 |pos| 一次性平干净，防每轮残留灰尘仓
        if is_reducing_side && abs_pos_qty > Decimal::ZERO {
            let close_all_thresh = raw * Decimal::from_str("1.25").unwrap();
            if abs_pos_qty <= close_all_thresh {
                let full_steps = (abs_pos_qty / spec.step_size)
                    .round_dp_with_strategy(0, RoundingStrategy::ToZero);
                let full_q = (full_steps * spec.step_size).normalize();
                if full_q >= spec.min_order_size && full_q * price >= spec.min_order_notional {
                    return Some(full_q);
                }
            }
        }
        let steps = (raw / qty_unit).round_dp_with_strategy(0, RoundingStrategy::AwayFromZero);
        let mut q = (steps * qty_unit).normalize();
        if q < spec.min_order_size {
            q = spec.min_order_size.normalize();
        }
        if q * price < spec.min_order_notional {
            let min_steps = ((spec.min_order_notional / price) / qty_unit)
                .round_dp_with_strategy(0, RoundingStrategy::AwayFromZero);
            q = (min_steps * qty_unit).normalize();
        }
        q
    };

    // 最终兜底：确保是 step_size 的精确整数倍
    let step_ratio = qty / spec.step_size;
    if !step_ratio.fract().is_zero() {
        let snapped = step_ratio.round_dp_with_strategy(0, RoundingStrategy::ToZero);
        qty = (snapped * spec.step_size).normalize();
    }
    if qty < spec.min_order_size || qty * price < spec.min_order_notional {
        return None;
    }
    Some(qty)
}

/// 纯函数报价器（兼容单快锚 BULK 调用）
pub fn compute_quotes(
    spec: &MarketSpec,
    mkt_cfg: &MarketStrategyConfig,
    risk_cfg: &RiskConfig,
    bulk_filter: &BulkFilterConfig,
    guard: &MarketGuardState,
    book: &ArcusBookTop,
    bulk: Option<&BulkSignal>,
    state: &InventoryAndSignalState,
) -> QuoteAction {
    compute_quotes_dual_anchor(spec, mkt_cfg, risk_cfg, bulk_filter, guard, book, bulk, None, state)
}

/// 纯函数报价器（双快锚 BULK || Lighter OR 紧急撤单）：输入行情、保护状态与仓位，输出严格满足 ALO 不变量的报价决策
#[allow(clippy::too_many_arguments)]
pub fn compute_quotes_dual_anchor(
    spec: &MarketSpec,
    mkt_cfg: &MarketStrategyConfig,
    risk_cfg: &RiskConfig,
    bulk_filter: &BulkFilterConfig,
    guard: &MarketGuardState,
    book: &ArcusBookTop,
    bulk: Option<&BulkSignal>,
    lighter: Option<&BulkSignal>,
    state: &InventoryAndSignalState,
) -> QuoteAction {
    // 1. 最高优先级：ExpansionZone / TradingBound < 0.5% / 断流 / 停牌硬熔断
    if let Some(reason) = check_hard_halt(guard, book, risk_cfg) {
        return QuoteAction::CancelAllHalt { reason };
    }

    let spread_bps = book.spread_bps();
    let spread_ticks = book.spread_ticks(spec.tick_size);
    let mid = book.mid();
    let tick = spec.tick_size;

    // 2. 盘口异常宽点差（> 15 bps）暂停挂单
    if spread_bps > mkt_cfg.max_abnormal_spread_bps {
        return QuoteAction::Quote {
            bid: None,
            ask: None,
            emergency_cancel_bid: true,
            emergency_cancel_ask: true,
            bulk_jump_triggered: false,
            lighter_jump_triggered: false,
            basis_defend_triggered: false,
            new_bid_cooldown_until_ms: state.bid_cooldown_until_ms,
            new_ask_cooldown_until_ms: state.ask_cooldown_until_ms,
            note: "ABNORMAL_WIDE_SPREAD",
        };
    }

    // 3. BULK || Lighter 双快锚过滤 + 150ms 跳价防毒流 OR 撤单与冷却
    let valid_bulk = bulk.filter(|b| is_bulk_signal_valid(b, bulk_filter));
    let valid_lighter = lighter.filter(|l| is_bulk_signal_valid(l, bulk_filter));
    let mut new_bid_cd = state.bid_cooldown_until_ms;
    let mut new_ask_cd = state.ask_cooldown_until_ms;
    let mut emergency_cancel_bid = false;
    let mut emergency_cancel_ask = false;
    let mut bulk_jump_triggered = false;
    let mut lighter_jump_triggered = false;

    if let Some(b) = valid_bulk {
        if b.ret_150ms_bps >= mkt_cfg.bulk_jump_cancel_bps {
            emergency_cancel_ask = true;
            bulk_jump_triggered = true;
            new_ask_cd = new_ask_cd.max(state.now_ms.saturating_add(mkt_cfg.bulk_jump_cooldown_ms));
        }
        if b.ret_150ms_bps <= -mkt_cfg.bulk_jump_cancel_bps {
            emergency_cancel_bid = true;
            bulk_jump_triggered = true;
            new_bid_cd = new_bid_cd.max(state.now_ms.saturating_add(mkt_cfg.bulk_jump_cooldown_ms));
        }
    }
    if let Some(l) = valid_lighter {
        if l.ret_150ms_bps >= mkt_cfg.bulk_jump_cancel_bps {
            emergency_cancel_ask = true;
            lighter_jump_triggered = true;
            new_ask_cd = new_ask_cd.max(state.now_ms.saturating_add(mkt_cfg.bulk_jump_cooldown_ms));
        }
        if l.ret_150ms_bps <= -mkt_cfg.bulk_jump_cancel_bps {
            emergency_cancel_bid = true;
            lighter_jump_triggered = true;
            new_bid_cd = new_bid_cd.max(state.now_ms.saturating_add(mkt_cfg.bulk_jump_cooldown_ms));
        }
    }

    let bid_in_cooldown = state.now_ms < new_bid_cd;
    let ask_in_cooldown = state.now_ms < new_ask_cd;

    // 4. 仓位方向、软偏斜、单边停挂、老化减仓与双币总敞口硬上限
    let inv_notional = state.position_qty * mid; // >0 LONG, <0 SHORT
    let abs_inv_notional = inv_notional.abs();
    let is_long = state.position_qty > Decimal::ZERO;
    let is_short = state.position_qty < Decimal::ZERO;
    let is_aged = !state.position_qty.is_zero() && state.holding_secs >= mkt_cfg.inventory_aging_secs;

    let outside_rth_lock = guard.is_outside_rth && risk_cfg.outside_rth_reduce_only;
    let narrow_spread_no_open = spread_bps < mkt_cfg.min_open_spread_bps;

    let combined_would_exceed = state.other_markets_abs_notional_usd
        + abs_inv_notional
        + mkt_cfg.order_notional_usd
        > risk_cfg.max_combined_notional_usd;

    // 计算买卖两侧是否允许挂单及是否强制 reduce_only
    let mut allow_bid = !bid_in_cooldown;
    let mut allow_ask = !ask_in_cooldown;
    let mut bid_reduce_only = false;
    let mut ask_reduce_only = false;

    // 买侧属于“加仓/开仓”当且仅当当前非空头（>= 0）；卖侧属于“加仓/开仓”当且仅当当前非多头（<= 0）
    let bid_is_opening = !is_short;
    let ask_is_opening = !is_long;

    if outside_rth_lock || is_aged || narrow_spread_no_open {
        if bid_is_opening {
            allow_bid = false;
        } else {
            bid_reduce_only = true;
        }
        if ask_is_opening {
            allow_ask = false;
        } else {
            ask_reduce_only = true;
        }
    }

    // 单币 70% 单边停挂 / 100% 上限 / 双币 $175 上限
    let single_halt = abs_inv_notional >= mkt_cfg.one_side_halt_usd
        || abs_inv_notional >= mkt_cfg.max_net_inventory_usd;
    if is_long && (single_halt || combined_would_exceed) {
        allow_bid = false;
        ask_reduce_only = true;
    } else if is_short && (single_halt || combined_would_exceed) {
        allow_ask = false;
        bid_reduce_only = true;
    } else if state.position_qty.is_zero() && combined_would_exceed {
        allow_bid = false;
        allow_ask = false;
    }

    // 5. 基础报价定价（MSTR 多 Tick 插队偏斜 vs CRCL 严格 BBO 不插队）
    let mut bid_px = book.best_bid;
    let mut ask_px = book.best_ask;

    if mkt_cfg.mode == StrategyMode::MultiTickSkew && mkt_cfg.allow_pennying {
        if spread_ticks >= 3 {
            bid_px += tick;
            ask_px -= tick;
        } else if spread_ticks == 2 {
            // 2 ticks 时仅减仓侧插 1 tick
            if is_short {
                bid_px += tick;
            } else if is_long {
                ask_px -= tick;
            }
        }
    }

    // 6. 30% 软偏斜：加仓侧退 1 tick 防继续堆库存
    if is_long && abs_inv_notional >= mkt_cfg.soft_skew_usd {
        bid_px -= tick;
    } else if is_short && abs_inv_notional >= mkt_cfg.soft_skew_usd {
        ask_px += tick;
    }

    // 7. 持仓老化（>15min）：多 Tick 标的允许在 >=2 ticks 时给减仓侧贴进 1 tick 加速去库
    if is_aged && mkt_cfg.mode == StrategyMode::MultiTickSkew && mkt_cfg.allow_pennying && spread_ticks >= 2 {
        if is_long {
            ask_px = (book.best_ask - tick).max(book.best_bid + tick);
        } else if is_short {
            bid_px = (book.best_bid + tick).min(book.best_ask - tick);
        }
    }

    // 8. 60s 基差 EMA 残差防御偏斜（优先 BULK，BULK 缺席时回退 Lighter；>= basis_defend_bps 时受威胁侧退 1 tick）
    let mut basis_defend_triggered = false;
    if let (Some(anchor), Some(ema_bps)) = (valid_bulk.or(valid_lighter), state.basis_ema_bps) {
        let basis_bps = ((anchor.mid - mid) / mid) * Decimal::from(10_000);
        let residual_bps = basis_bps - ema_bps;
        if residual_bps >= mkt_cfg.basis_defend_bps {
            // 快锚相对偏强，卖侧受威胁
            ask_px += tick;
            basis_defend_triggered = true;
        } else if residual_bps <= -mkt_cfg.basis_defend_bps {
            // 快锚相对偏弱，买侧受威胁
            bid_px -= tick;
            basis_defend_triggered = true;
        }
    }

    // 9. 严格 ALO 不交叉不变量裁剪（bid < arcus.ask, ask > arcus.bid, bid < ask, 整除 tick）
    bid_px = bid_px.normalize();
    ask_px = ask_px.normalize();

    if bid_px >= book.best_ask {
        bid_px = (book.best_ask - tick).normalize();
    }
    if ask_px <= book.best_bid {
        ask_px = (book.best_bid + tick).normalize();
    }
    if bid_px >= ask_px {
        // 极端情况下退回各自 BBO，绝不允许交叉
        bid_px = book.best_bid.normalize();
        ask_px = book.best_ask.normalize();
    }

    // 二次断言：任一不变量不满足直接丢弃该侧
    if bid_px <= Decimal::ZERO || bid_px >= book.best_ask {
        allow_bid = false;
    }
    if ask_px <= Decimal::ZERO || ask_px <= book.best_bid {
        allow_ask = false;
    }
    if allow_bid && allow_ask && bid_px >= ask_px {
        allow_bid = false;
        allow_ask = false;
    }

    // 10. 量化数量并生成最终 DesiredOrder
    let abs_pos = state.position_qty.abs();
    let bid_order = if allow_bid {
        compute_order_qty(
            bid_px,
            mkt_cfg.order_notional_usd,
            bid_reduce_only,
            !bid_is_opening,
            abs_pos,
            spec,
        )
        .map(|qty| DesiredOrder {
            price: bid_px,
            qty,
            reduce_only: bid_reduce_only,
        })
    } else {
        None
    };

    let ask_order = if allow_ask {
        compute_order_qty(
            ask_px,
            mkt_cfg.order_notional_usd,
            ask_reduce_only,
            !ask_is_opening,
            abs_pos,
            spec,
        )
        .map(|qty| DesiredOrder {
            price: ask_px,
            qty,
            reduce_only: ask_reduce_only,
        })
    } else {
        None
    };

    let note = if outside_rth_lock {
        "OUTSIDE_RTH_REDUCE_ONLY"
    } else if is_aged {
        "INVENTORY_AGED_REDUCE"
    } else if emergency_cancel_bid || emergency_cancel_ask {
        "BULK_JUMP_TOXIC_CANCEL"
    } else if narrow_spread_no_open {
        "NARROW_SPREAD_REDUCE_ONLY"
    } else {
        "NORMAL"
    };

    QuoteAction::Quote {
        bid: bid_order,
        ask: ask_order,
        emergency_cancel_bid,
        emergency_cancel_ask,
        bulk_jump_triggered,
        lighter_jump_triggered,
        basis_defend_triggered,
        new_bid_cooldown_until_ms: new_bid_cd,
        new_ask_cooldown_until_ms: new_ask_cd,
        note,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn dec(s: &str) -> Decimal {
        Decimal::from_str(s).unwrap()
    }

    fn risk_cfg() -> RiskConfig {
        RiskConfig {
            total_capital_usdc: dec("300"),
            max_combined_notional_usd: dec("175"),
            hourly_stop_loss_usd: dec("7.5"),
            daily_stop_loss_usd: dec("15.0"),
            trading_bound_min_buffer_pct: dec("0.005"),
            arcus_bbo_max_age_ms: 800,
            outside_rth_reduce_only: true,
        }
    }

    fn bulk_filter() -> BulkFilterConfig {
        BulkFilterConfig {
            max_age_ms: 400,
            max_spread_bps: dec("6.0"),
            max_abs_ret_150ms_bps: dec("15.0"),
        }
    }

    fn mstr_spec() -> MarketSpec {
        MarketSpec {
            market_id: 47,
            symbol: "MSTR-USD".into(),
            tick_size: dec("0.01"),
            step_size: dec("0.0000001"),
            min_order_size: dec("0.01"),
            min_order_notional: dec("5"),
        }
    }

    fn mstr_cfg() -> MarketStrategyConfig {
        MarketStrategyConfig {
            symbol: "MSTR-USD".into(),
            market_id: 47,
            mode: StrategyMode::MultiTickSkew,
            order_notional_usd: dec("20"),
            max_net_inventory_usd: dec("100"),
            soft_skew_usd: dec("30"),
            one_side_halt_usd: dec("70"),
            min_open_spread_bps: dec("1.80"),
            max_abnormal_spread_bps: dec("15.0"),
            allow_pennying: true,
            bulk_jump_cancel_bps: dec("1.50"),
            bulk_jump_cooldown_ms: 600,
            basis_ema_window_secs: 60,
            basis_defend_bps: dec("1.0"),
            min_requote_ms: 250,
            inventory_aging_secs: 900,
        }
    }

    fn crcl_spec() -> MarketSpec {
        MarketSpec {
            market_id: 19,
            symbol: "CRCL-USD".into(),
            tick_size: dec("0.01"),
            step_size: dec("0.0000001"),
            min_order_size: dec("0.01"),
            min_order_notional: dec("5"),
        }
    }

    fn crcl_cfg() -> MarketStrategyConfig {
        MarketStrategyConfig {
            symbol: "CRCL-USD".into(),
            market_id: 19,
            mode: StrategyMode::OneTickCancelGuard,
            order_notional_usd: dec("15"),
            max_net_inventory_usd: dec("75"),
            soft_skew_usd: dec("22"),
            one_side_halt_usd: dec("52"),
            min_open_spread_bps: dec("2.00"),
            max_abnormal_spread_bps: dec("15.0"),
            allow_pennying: false,
            bulk_jump_cancel_bps: dec("1.20"),
            bulk_jump_cooldown_ms: 600,
            basis_ema_window_secs: 60,
            basis_defend_bps: dec("1.0"),
            min_requote_ms: 250,
            inventory_aging_secs: 900,
        }
    }

    fn healthy_rth_guard() -> MarketGuardState {
        MarketGuardState {
            status_online: true,
            is_halted: false,
            is_outside_rth: false,
            is_upper_in_expansion_zone: false,
            is_lower_in_expansion_zone: false,
            upper_trading_bound: None,
            lower_trading_bound: None,
            mark_price: Some(dec("60.00")),
        }
    }

    fn flat_state() -> InventoryAndSignalState {
        InventoryAndSignalState {
            position_qty: Decimal::ZERO,
            holding_secs: 0,
            other_markets_abs_notional_usd: Decimal::ZERO,
            basis_ema_bps: Some(Decimal::ZERO),
            now_ms: 10_000,
            bid_cooldown_until_ms: 0,
            ask_cooldown_until_ms: 0,
        }
    }

    #[test]
    fn halts_on_expansion_zone_or_near_trading_bound() {
        let book = ArcusBookTop {
            best_bid: dec("58.34"),
            best_ask: dec("58.36"),
            best_bid_size: dec("10"),
            best_ask_size: dec("10"),
            age_ms: 10,
        };
        // 复现坑 1：markPrice=58.35 距 lowerTradingBound=58.19 仅 +0.27% < 0.5%
        let guard = MarketGuardState {
            is_outside_rth: true,
            lower_trading_bound: Some(dec("58.19")),
            mark_price: Some(dec("58.35")),
            ..healthy_rth_guard()
        };
        let act = compute_quotes(
            &mstr_spec(),
            &mstr_cfg(),
            &risk_cfg(),
            &bulk_filter(),
            &guard,
            &book,
            None,
            &flat_state(),
        );
        assert_eq!(
            act,
            QuoteAction::CancelAllHalt {
                reason: "NEAR_LOWER_TRADING_BOUND"
            }
        );
    }

    #[test]
    fn mstr_pennies_inside_on_3_ticks_and_respects_alo_invariant() {
        // 3 ticks spread: 60.00 / 60.03 (~5 bps)
        let book = ArcusBookTop {
            best_bid: dec("60.00"),
            best_ask: dec("60.03"),
            best_bid_size: dec("10"),
            best_ask_size: dec("10"),
            age_ms: 12,
        };
        let act = compute_quotes(
            &mstr_spec(),
            &mstr_cfg(),
            &risk_cfg(),
            &bulk_filter(),
            &healthy_rth_guard(),
            &book,
            None,
            &flat_state(),
        );
        match act {
            QuoteAction::Quote { bid, ask, .. } => {
                let b = bid.unwrap();
                let a = ask.unwrap();
                assert_eq!(b.price, dec("60.01"));
                assert_eq!(a.price, dec("60.02"));
                assert!(b.price < book.best_ask);
                assert!(a.price > book.best_bid);
                assert!(b.price < a.price);
                assert!(b.qty * b.price >= dec("20"));
            }
            other => panic!("unexpected action: {other:?}"),
        }
    }

    #[test]
    fn crcl_cancels_ask_on_bulk_up_jump_and_ignores_bulk_spike_glitch() {
        // 1 tick spread on CRCL: 43.80 / 43.81 (~2.28 bps)
        let book = ArcusBookTop {
            best_bid: dec("43.80"),
            best_ask: dec("43.81"),
            best_bid_size: dec("50"),
            best_ask_size: dec("50"),
            age_ms: 8,
        };
        // 合法 BULK 急涨 +1.4 bps (>= 1.2 bps) -> 紧急撤卖并进入 600ms 冷却
        let bulk_jump = BulkSignal {
            mid: dec("43.81"),
            spread_bps: dec("2.0"),
            ret_150ms_bps: dec("1.40"),
            age_ms: 20,
        };
        let act = compute_quotes(
            &crcl_spec(),
            &crcl_cfg(),
            &risk_cfg(),
            &bulk_filter(),
            &healthy_rth_guard(),
            &book,
            Some(&bulk_jump),
            &flat_state(),
        );
        match act {
            QuoteAction::Quote {
                bid,
                ask,
                emergency_cancel_bid,
                emergency_cancel_ask,
                new_ask_cooldown_until_ms,
                ..
            } => {
                assert!(bid.is_some());
                assert_eq!(bid.unwrap().price, dec("43.80")); // CRCL 严禁插队
                assert!(ask.is_none());
                assert!(!emergency_cancel_bid);
                assert!(emergency_cancel_ask);
                assert_eq!(new_ask_cooldown_until_ms, 10_600);
            }
            other => panic!("unexpected action: {other:?}"),
        }

        // 坑 2：BULK 非盘中极端插针（ret_150ms = +35 bps > 15 bps）-> 必须忽略，不触发误撤
        let bulk_glitch = BulkSignal {
            mid: dec("43.95"),
            spread_bps: dec("3.0"),
            ret_150ms_bps: dec("35.0"),
            age_ms: 20,
        };
        let act2 = compute_quotes(
            &crcl_spec(),
            &crcl_cfg(),
            &risk_cfg(),
            &bulk_filter(),
            &healthy_rth_guard(),
            &book,
            Some(&bulk_glitch),
            &flat_state(),
        );
        match act2 {
            QuoteAction::Quote {
                bid,
                ask,
                emergency_cancel_ask,
                ..
            } => {
                assert!(bid.is_some());
                assert!(ask.is_some());
                assert!(!emergency_cancel_ask);
            }
            other => panic!("unexpected action: {other:?}"),
        }
    }

    #[test]
    fn outside_rth_forces_reduce_only() {
        let book = ArcusBookTop {
            best_bid: dec("60.00"),
            best_ask: dec("60.03"),
            best_bid_size: dec("10"),
            best_ask_size: dec("10"),
            age_ms: 10,
        };
        let guard = MarketGuardState {
            is_outside_rth: true,
            lower_trading_bound: Some(dec("55.00")),
            upper_trading_bound: Some(dec("65.00")),
            mark_price: Some(dec("60.01")),
            ..healthy_rth_guard()
        };
        let mut st = flat_state();
        st.position_qty = dec("0.5"); // 持有多头 $30
        let act = compute_quotes(
            &mstr_spec(),
            &mstr_cfg(),
            &risk_cfg(),
            &bulk_filter(),
            &guard,
            &book,
            None,
            &st,
        );
        match act {
            QuoteAction::Quote { bid, ask, .. } => {
                assert!(bid.is_none());
                let a = ask.unwrap();
                assert!(a.reduce_only);
                assert!(a.qty <= dec("0.5"));
            }
            other => panic!("unexpected action: {other:?}"),
        }
    }

    #[test]
    fn respects_combined_175_usd_exposure_cap() {
        let book = ArcusBookTop {
            best_bid: dec("43.80"),
            best_ask: dec("43.81"),
            best_bid_size: dec("50"),
            best_ask_size: dec("50"),
            age_ms: 10,
        };
        let mut st = flat_state();
        st.other_markets_abs_notional_usd = dec("165"); // +$15 = $180 > $175
        let act = compute_quotes(
            &crcl_spec(),
            &crcl_cfg(),
            &risk_cfg(),
            &bulk_filter(),
            &healthy_rth_guard(),
            &book,
            None,
            &st,
        );
        match act {
            QuoteAction::Quote { bid, ask, .. } => {
                assert!(bid.is_none());
                assert!(ask.is_none());
            }
            other => panic!("unexpected action: {other:?}"),
        }
    }

    #[test]
    fn reducing_side_snaps_to_exact_position_to_prevent_dust() {
        let book = ArcusBookTop {
            best_bid: dec("45.00"),
            best_ask: dec("45.01"),
            best_bid_size: dec("50"),
            best_ask_size: dec("50"),
            age_ms: 10,
        };
        let mut cfg = crcl_cfg();
        cfg.order_notional_usd = dec("8"); // target qty ~= 0.1778
        let mut st = flat_state();
        // 持有多头 0.1791（价格上涨前开仓），<= 1.25 * 0.1778，卖侧应直接对齐 0.1791 一次平干净
        st.position_qty = dec("0.1791");

        let act = compute_quotes(
            &crcl_spec(),
            &cfg,
            &risk_cfg(),
            &bulk_filter(),
            &healthy_rth_guard(),
            &book,
            None,
            &st,
        );
        match act {
            QuoteAction::Quote { ask, .. } => {
                let a = ask.unwrap();
                assert_eq!(a.qty, dec("0.1791"));
            }
            other => panic!("unexpected action: {other:?}"),
        }

        // 若持仓远大于 1.25x 单笔目标量（例如 0.50），则仍按单笔切片不一次性全挂
        st.position_qty = dec("0.50");
        let act_large = compute_quotes(
            &crcl_spec(),
            &cfg,
            &risk_cfg(),
            &bulk_filter(),
            &healthy_rth_guard(),
            &book,
            None,
            &st,
        );
        match act_large {
            QuoteAction::Quote { ask, .. } => {
                let a = ask.unwrap();
                assert!(a.qty < dec("0.20"));
            }
            other => panic!("unexpected action: {other:?}"),
        }
    }

    #[test]
    fn lighter_fast_anchor_triggers_or_cancel_when_bulk_is_silent() {
        let book = ArcusBookTop {
            best_bid: dec("45.00"),
            best_ask: dec("45.01"),
            best_bid_size: dec("50"),
            best_ask_size: dec("50"),
            age_ms: 10,
        };
        let lighter_down = BulkSignal {
            mid: dec("44.99"),
            spread_bps: dec("2.0"),
            ret_150ms_bps: dec("-1.50"), // 跌超 1.20bp -> 立刻撤买单
            age_ms: 3,
        };
        let act = compute_quotes_dual_anchor(
            &crcl_spec(),
            &crcl_cfg(),
            &risk_cfg(),
            &bulk_filter(),
            &healthy_rth_guard(),
            &book,
            None, // BULK 静默/攒包未到
            Some(&lighter_down),
            &flat_state(),
        );
        match act {
            QuoteAction::Quote {
                bid,
                ask,
                emergency_cancel_bid,
                emergency_cancel_ask,
                bulk_jump_triggered,
                lighter_jump_triggered,
                ..
            } => {
                assert!(bid.is_none());
                assert!(ask.is_some());
                assert!(emergency_cancel_bid);
                assert!(!emergency_cancel_ask);
                assert!(!bulk_jump_triggered);
                assert!(lighter_jump_triggered);
            }
            other => panic!("unexpected action: {other:?}"),
        }
    }
}
