use crate::config::{LighterFilterConfig, LiveMarketConfig, RiskConfig};
use crate::marketdata::lighter_ws::FastAnchorSignal;
use crate::marketdata::qfex_mds_ws::QfexBookTop;
use crate::protocol::RefDataInstrument;
use rust_decimal::{Decimal, RoundingStrategy};
use std::str::FromStr;

/// 单侧目标 ALO 挂单指令
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DesiredOrder {
    pub price: Decimal,
    pub qty: Decimal,
    pub reduce_only: bool,
}

/// 单标的当前持仓、冷却与基差状态
#[derive(Debug, Clone)]
pub struct MarketRuntimeState {
    pub position_qty: Decimal,
    pub holding_secs: u64,
    pub other_markets_abs_notional_usd: Decimal,
    pub basis_ema_bps: Option<Decimal>,
    pub now_ms: u64,
    pub bid_cooldown_until_ms: u64,
    pub ask_cooldown_until_ms: u64,
}

/// 报价引擎输出
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum QuoteAction {
    CancelAllHalt { reason: &'static str },
    Quote {
        bid: Option<DesiredOrder>,
        ask: Option<DesiredOrder>,
        emergency_cancel_bid: bool,
        emergency_cancel_ask: bool,
        lighter_valid: bool,
        lighter_jump_triggered: bool,
        basis_defend_triggered: bool,
        new_bid_cooldown_until_ms: u64,
        new_ask_cooldown_until_ms: u64,
        note: &'static str,
    },
}

/// 精确判定指定 Unix 秒是否处于美股常规交易时段（US RTH: 周一至周五 09:30–16:00 America/New_York，自动处理 DST）。
pub fn is_us_rth_epoch_secs(unix_secs: i64) -> bool {
    // Civil date from days since 1970-01-01 (Howard Hinnant algorithm)
    let days = unix_secs.div_euclid(86_400);
    let secs_of_day = unix_secs.rem_euclid(86_400);
    // 1970-01-01 is Thursday (weekday 3 if Mon=0..Sun=6)
    let (year, month, day) = civil_from_days(days);
    let offset_secs = us_eastern_utc_offset_secs(year, month, day, secs_of_day);
    let et_secs = unix_secs + offset_secs;
    let et_days = et_secs.div_euclid(86_400);
    let et_sod = et_secs.rem_euclid(86_400);
    let dow = (et_days + 3).rem_euclid(7); // 0=Mon .. 4=Fri, 5=Sat, 6=Sun
    if dow >= 5 {
        return false;
    }
    let et_min = et_sod / 60;
    (9 * 60 + 30) <= et_min && et_min < (16 * 60)
}

fn civil_from_days(z: i64) -> (i64, u32, u32) {
    let z = z + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = (z - era * 146_097) as u64;
    let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146_096) / 365;
    let y = yoe as i64 + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = y + if m <= 2 { 1 } else { 0 };
    (year, m as u32, d as u32)
}

fn days_from_civil(y: i64, m: u32, d: u32) -> i64 {
    let y = y - if m <= 2 { 1 } else { 0 };
    let era = if y >= 0 { y } else { y - 399 } / 400;
    let yoe = (y - era * 400) as u64;
    let m_adj = if m > 2 { m - 3 } else { m + 9 } as u64;
    let doy = (153 * m_adj + 2) / 5 + d as u64 - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + doe as i64 - 719_468
}

/// 计算某月第 N 个周日是几号（n=1 表示第 1 个周日，n=2 表示第 2 个周日）
fn nth_sunday_of_month(year: i64, month: u32, n: u32) -> u32 {
    let first_days = days_from_civil(year, month, 1);
    let first_dow = (first_days + 3).rem_euclid(7) as u32; // 0=Mon..6=Sun
    let offset_to_sun = (6 + 7 - first_dow) % 7;
    1 + offset_to_sun + (n - 1) * 7
}

/// 返回 US Eastern 相对 UTC 的偏移秒数（EST=-18000, EDT=-14400）
fn us_eastern_utc_offset_secs(year: i64, month: u32, day: u32, utc_secs_of_day: i64) -> i64 {
    let dst_start_day = nth_sunday_of_month(year, 3, 2); // 3月第2个周日 02:00 EST = 07:00 UTC
    let dst_end_day = nth_sunday_of_month(year, 11, 1); // 11月第1个周日 02:00 EDT = 06:00 UTC

    let cur_key = (month, day, utc_secs_of_day);
    let start_key = (3u32, dst_start_day, 7 * 3600);
    let end_key = (11u32, dst_end_day, 6 * 3600);

    if cur_key >= start_key && cur_key < end_key {
        -4 * 3600 // EDT
    } else {
        -5 * 3600 // EST
    }
}

/// 更新时间衰减型 60s 基差 EMA（basis = (lighter_mid - qfex_mid) / qfex_mid * 10_000）
pub fn update_basis_ema(
    prev_ema: Option<Decimal>,
    lighter_mid: Decimal,
    qfex_mid: Decimal,
    dt_secs: f64,
    window_secs: u64,
) -> Option<Decimal> {
    if qfex_mid <= Decimal::ZERO || lighter_mid <= Decimal::ZERO {
        return prev_ema;
    }
    let basis_bps = ((lighter_mid - qfex_mid) / qfex_mid) * Decimal::from(10_000);
    let Some(prev) = prev_ema else {
        return Some(basis_bps);
    };
    let tau = (window_secs.max(1)) as f64;
    let alpha_f = 1.0 - (-dt_secs.max(0.0) / tau).exp();
    let alpha = Decimal::from_str(&format!("{alpha_f:.6}")).unwrap_or(Decimal::ZERO);
    Some(prev + alpha * (basis_bps - prev))
}

/// 校验 Lighter 快锚健康度并给出细化原因：
/// 1. 链路断流或未初始化由 ws_age_ms <= max_ws_age_ms 判定（单标的盘口安静不误判为离线）
/// 2. 自身点差过宽或 150ms 极端跳变单独归因
pub fn check_lighter_signal(
    sig: Option<&FastAnchorSignal>,
    filter: &LighterFilterConfig,
) -> Result<(), &'static str> {
    let Some(s) = sig else {
        return Err("LIGHTER_WS_OFFLINE");
    };
    if s.mid <= Decimal::ZERO || s.ws_age_ms > filter.max_ws_age_ms {
        return Err("LIGHTER_WS_OFFLINE");
    }
    if s.spread_bps < Decimal::ZERO || s.spread_bps > filter.max_spread_bps {
        return Err("LIGHTER_SPREAD_ABNORMAL");
    }
    if s.ret_150ms_bps.abs() > filter.max_abs_ret_150ms_bps {
        return Err("LIGHTER_RET_EXTREME");
    }
    Ok(())
}

fn floor_to_tick(px: Decimal, tick: Decimal) -> Decimal {
    ((px / tick).round_dp_with_strategy(0, RoundingStrategy::ToZero) * tick).normalize()
}

fn ceil_to_tick(px: Decimal, tick: Decimal) -> Decimal {
    ((px / tick).round_dp_with_strategy(0, RoundingStrategy::AwayFromZero) * tick).normalize()
}

/// 红线 3：计算下单数量，反向平仓在 |pos| <= 1.25 * target_qty 时直接对齐 |pos| 一次性平干净防灰尘仓。
fn compute_order_qty(
    price: Decimal,
    target_notional_usd: Decimal,
    reduce_only: bool,
    is_reducing_side: bool,
    abs_pos_qty: Decimal,
    spec: &RefDataInstrument,
) -> Option<Decimal> {
    if price <= Decimal::ZERO {
        return None;
    }
    let min_qty = spec.effective_min_qty();
    let min_notional = spec.min_notional.unwrap_or(Decimal::ZERO);
    let lot = spec.lot_size;

    let close_all_qty = |pos: Decimal| -> Option<Decimal> {
        let steps = (pos / lot).round_dp_with_strategy(0, RoundingStrategy::ToZero);
        let q = (steps * lot).normalize();
        if q >= min_qty && q * price >= min_notional {
            Some(q)
        } else {
            None
        }
    };

    if reduce_only {
        if abs_pos_qty <= Decimal::ZERO {
            return None;
        }
        let raw_target_qty = target_notional_usd / price;
        let close_all_thresh = raw_target_qty * Decimal::from_str("1.25").unwrap();
        if abs_pos_qty <= close_all_thresh {
            return close_all_qty(abs_pos_qty);
        }
        let desired_raw = raw_target_qty.min(abs_pos_qty);
        let steps = (desired_raw / lot).round_dp_with_strategy(0, RoundingStrategy::ToZero);
        let q = (steps * lot).normalize();
        if q >= min_qty && q * price >= min_notional {
            Some(q)
        } else {
            close_all_qty(abs_pos_qty)
        }
    } else {
        let raw = target_notional_usd / price;
        if is_reducing_side && abs_pos_qty > Decimal::ZERO {
            let close_all_thresh = raw * Decimal::from_str("1.25").unwrap();
            if abs_pos_qty <= close_all_thresh {
                if let Some(full_q) = close_all_qty(abs_pos_qty) {
                    return Some(full_q);
                }
            }
        }
        let steps = (raw / lot).round_dp_with_strategy(0, RoundingStrategy::AwayFromZero);
        let mut q = (steps * lot).normalize();
        if q < min_qty {
            q = min_qty.normalize();
        }
        if q * price < min_notional {
            let min_steps =
                ((min_notional / price) / lot).round_dp_with_strategy(0, RoundingStrategy::AwayFromZero);
            q = (min_steps * lot).normalize();
        }
        if q > Decimal::ZERO {
            Some(q)
        } else {
            None
        }
    }
}

/// 纯函数严格 0 bps ALO 报价决策器（QFEX 2Hz BBO + Lighter 2.84ms 快锚驱动）
pub fn evaluate_quote(
    spec: &RefDataInstrument,
    mcfg: &LiveMarketConfig,
    risk: &RiskConfig,
    filter: &LighterFilterConfig,
    book: &QfexBookTop,
    lighter: Option<&FastAnchorSignal>,
    state: &MarketRuntimeState,
    is_rth: bool,
) -> QuoteAction {
    if !spec.supports_alo() {
        return QuoteAction::CancelAllHalt {
            reason: "ALO_NOT_SUPPORTED",
        };
    }
    if book.age_ms(state.now_ms) > risk.qfex_bbo_max_age_ms {
        return QuoteAction::CancelAllHalt {
            reason: "QFEX_BBO_STALE",
        };
    }
    if book.best_bid <= Decimal::ZERO || book.best_ask <= book.best_bid {
        return QuoteAction::CancelAllHalt {
            reason: "QFEX_BOOK_INVALID",
        };
    }

    let spread_bps = book.spread_bps();
    if spread_bps > mcfg.max_abnormal_spread_bps {
        return QuoteAction::CancelAllHalt {
            reason: "ABNORMAL_WIDE_SPREAD",
        };
    }

    let lighter_check = check_lighter_signal(lighter, filter);
    let lighter_valid = lighter_check.is_ok();
    if let Err(reason) = lighter_check {
        if risk.require_lighter_online {
            return QuoteAction::CancelAllHalt { reason };
        }
    }

    let mid = book.mid();
    let pos_qty = state.position_qty;
    let abs_pos_qty = pos_qty.abs();
    let pos_notional_usd = pos_qty * mid; // 正=多，负=空
    let abs_pos_notional = pos_notional_usd.abs();
    let total_combined_notional = state.other_markets_abs_notional_usd + abs_pos_notional;

    let mut bid_cd = state.bid_cooldown_until_ms;
    let mut ask_cd = state.ask_cooldown_until_ms;
    let mut emerg_bid = false;
    let mut emerg_ask = false;
    let mut lighter_jump = false;
    let mut basis_defend = false;

    // 1. Lighter 2.84ms 快锚跳价撤单 + 基差偏离防御（核心护城河：5ms 撤单 vs 500ms Speed Bump）
    if let (true, Some(sig)) = (lighter_valid, lighter) {
        if sig.ret_150ms_bps <= -mcfg.lighter_jump_cancel_bps {
            emerg_bid = true;
            lighter_jump = true;
            bid_cd = bid_cd.max(state.now_ms.saturating_add(mcfg.lighter_jump_cooldown_ms));
        } else if sig.ret_150ms_bps >= mcfg.lighter_jump_cancel_bps {
            emerg_ask = true;
            lighter_jump = true;
            ask_cd = ask_cd.max(state.now_ms.saturating_add(mcfg.lighter_jump_cooldown_ms));
        }

        if let Some(ema) = state.basis_ema_bps {
            let cur_basis = ((sig.mid - mid) / mid) * Decimal::from(10_000);
            let dev = cur_basis - ema;
            if dev <= -mcfg.basis_defend_bps {
                emerg_bid = true;
                basis_defend = true;
            } else if dev >= mcfg.basis_defend_bps {
                emerg_ask = true;
                basis_defend = true;
            }
        }
    }

    // 2. 盘外只减仓门控（红线 3）
    let outside_rth_ro = !is_rth && risk.outside_rth_reduce_only;
    let spread_too_tight = spread_bps < mcfg.min_open_spread_bps;

    let can_open_long = !outside_rth_ro
        && !spread_too_tight
        && pos_notional_usd < mcfg.one_side_halt_usd
        && pos_notional_usd < mcfg.max_net_inventory_usd
        && (pos_qty < Decimal::ZERO
            || total_combined_notional + mcfg.order_notional_usd <= risk.max_combined_notional_usd);
    let can_open_short = !outside_rth_ro
        && !spread_too_tight
        && (-pos_notional_usd) < mcfg.one_side_halt_usd
        && (-pos_notional_usd) < mcfg.max_net_inventory_usd
        && (pos_qty > Decimal::ZERO
            || total_combined_notional + mcfg.order_notional_usd <= risk.max_combined_notional_usd);

    let need_reduce_short = pos_qty < Decimal::ZERO;
    let need_reduce_long = pos_qty > Decimal::ZERO;

    let tick = spec.tick_size;
    let spread_ticks = ((book.best_ask - book.best_bid) / tick)
        .round_dp_with_strategy(0, RoundingStrategy::ToZero);

    // 3. 买侧定价与数量（严格 ALO 不跨盘）
    let bid_order = if emerg_bid || state.now_ms < bid_cd {
        None
    } else if !can_open_long && !need_reduce_short {
        None
    } else {
        let reduce_only = outside_rth_ro || !can_open_long;
        let is_reducing = need_reduce_short;
        let mut px = book.best_bid;
        if mcfg.allow_pennying && spread_ticks >= Decimal::from(3) && (!is_reducing || state.holding_secs >= mcfg.inventory_aging_secs) {
            px += tick;
        }
        // 多头软偏斜：持多超过 soft_skew_usd 时买单后退 1~2 tick
        if pos_notional_usd > mcfg.soft_skew_usd && !is_reducing {
            let steps = if pos_notional_usd > mcfg.soft_skew_usd * Decimal::TWO {
                Decimal::TWO
            } else {
                Decimal::ONE
            };
            px -= tick * steps;
        }
        // 严格 Post-Only 安全钳位：买单绝不可 >= best_ask
        let max_safe_bid = book.best_ask - tick;
        px = floor_to_tick(px.min(max_safe_bid), tick);
        if px > Decimal::ZERO && px < book.best_ask {
            compute_order_qty(
                px,
                mcfg.order_notional_usd,
                reduce_only,
                is_reducing,
                abs_pos_qty,
                spec,
            )
            .map(|qty| DesiredOrder {
                price: px,
                qty,
                reduce_only,
            })
        } else {
            None
        }
    };

    // 4. 卖侧定价与数量（严格 ALO 不跨盘）
    let ask_order = if emerg_ask || state.now_ms < ask_cd {
        None
    } else if !can_open_short && !need_reduce_long {
        None
    } else {
        let reduce_only = outside_rth_ro || !can_open_short;
        let is_reducing = need_reduce_long;
        let mut px = book.best_ask;
        if mcfg.allow_pennying && spread_ticks >= Decimal::from(3) && (!is_reducing || state.holding_secs >= mcfg.inventory_aging_secs) {
            px -= tick;
        }
        // 空头软偏斜：持空超过 soft_skew_usd 时卖单后退 1~2 tick
        if (-pos_notional_usd) > mcfg.soft_skew_usd && !is_reducing {
            let steps = if (-pos_notional_usd) > mcfg.soft_skew_usd * Decimal::TWO {
                Decimal::TWO
            } else {
                Decimal::ONE
            };
            px += tick * steps;
        }
        // 严格 Post-Only 安全钳位：卖单绝不可 <= best_bid
        let min_safe_ask = book.best_bid + tick;
        px = ceil_to_tick(px.max(min_safe_ask), tick);
        if px > book.best_bid {
            compute_order_qty(
                px,
                mcfg.order_notional_usd,
                reduce_only,
                is_reducing,
                abs_pos_qty,
                spec,
            )
            .map(|qty| DesiredOrder {
                price: px,
                qty,
                reduce_only,
            })
        } else {
            None
        }
    };

    let note = if outside_rth_ro {
        "OUTSIDE_RTH_REDUCE_ONLY"
    } else if lighter_jump {
        "LIGHTER_JUMP_DEFEND"
    } else if basis_defend {
        "BASIS_DEFEND"
    } else if spread_too_tight {
        "SPREAD_TOO_TIGHT"
    } else {
        "NORMAL_ALO_QUOTE"
    };

    QuoteAction::Quote {
        bid: bid_order,
        ask: ask_order,
        emergency_cancel_bid: emerg_bid,
        emergency_cancel_ask: emerg_ask,
        lighter_valid,
        lighter_jump_triggered: lighter_jump,
        basis_defend_triggered: basis_defend,
        new_bid_cooldown_until_ms: bid_cd,
        new_ask_cooldown_until_ms: ask_cd,
        note,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn mock_spec() -> RefDataInstrument {
        RefDataInstrument {
            symbol: "MSTR-USD".into(),
            clob_pair_id: Some("10".into()),
            tick_size: Decimal::from_str("0.01").unwrap(),
            lot_size: Decimal::from_str("0.01").unwrap(),
            min_quantity: Some(Decimal::from_str("0.01").unwrap()),
            max_quantity: Some(Decimal::from(100_000)),
            min_price: Some(Decimal::from(1)),
            max_price: Some(Decimal::from(1000)),
            min_notional: Some(Decimal::from(5)),
            underlier_price: Some(Decimal::from_str("62.16").unwrap()),
            default_max_leverage: Some(Decimal::from(10)),
            order_types: vec!["LIMIT".into(), "ALO".into()],
            order_time_in_force: vec!["GTC".into()],
        }
    }

    fn mock_mcfg() -> LiveMarketConfig {
        LiveMarketConfig {
            symbol: "MSTR-USD".into(),
            lighter_market_id: 122,
            order_notional_usd: Decimal::from(15),
            max_net_inventory_usd: Decimal::from(45),
            soft_skew_usd: Decimal::from(18),
            one_side_halt_usd: Decimal::from(35),
            min_open_spread_bps: Decimal::from_str("2.0").unwrap(),
            max_abnormal_spread_bps: Decimal::from(25),
            lighter_jump_cancel_bps: Decimal::from_str("1.5").unwrap(),
            lighter_jump_cooldown_ms: 600,
            basis_ema_window_secs: 60,
            basis_defend_bps: Decimal::from_str("2.5").unwrap(),
            min_requote_ms: 500,
            inventory_aging_secs: 600,
            allow_pennying: false,
        }
    }

    fn mock_risk() -> RiskConfig {
        RiskConfig {
            total_capital_usd: Decimal::from(100),
            max_combined_notional_usd: Decimal::from(70),
            hourly_stop_loss_usd: Decimal::from_str("2.5").unwrap(),
            daily_stop_loss_usd: Decimal::from_str("5.0").unwrap(),
            qfex_bbo_max_age_ms: 2500,
            outside_rth_reduce_only: true,
            require_lighter_online: false,
        }
    }

    fn mock_filter() -> LighterFilterConfig {
        LighterFilterConfig {
            max_age_ms: 500,
            max_ws_age_ms: 5000,
            max_spread_bps: Decimal::from(8),
            max_abs_ret_150ms_bps: Decimal::from(25),
        }
    }

    #[test]
    fn rth_clock_checks_est_and_edt_correctly() {
        // 2026-12-11 (Friday, EST=UTC-5): 15:00 UTC = 10:00 EST -> RTH
        let fri_rth = days_from_civil(2026, 12, 11) * 86_400 + 15 * 3600;
        assert!(is_us_rth_epoch_secs(fri_rth));

        // 2026-12-11 21:05 UTC = 16:05 EST -> outside RTH
        let fri_after = days_from_civil(2026, 12, 11) * 86_400 + 21 * 3600 + 300;
        assert!(!is_us_rth_epoch_secs(fri_after));

        // 2026-12-12 (Saturday) -> outside RTH
        let sat = days_from_civil(2026, 12, 12) * 86_400 + 15 * 3600;
        assert!(!is_us_rth_epoch_secs(sat));

        // 2026-07-15 (Wednesday, EDT=UTC-4): 13:35 UTC = 09:35 EDT -> RTH
        let summer_rth = days_from_civil(2026, 7, 15) * 86_400 + 13 * 3600 + 35 * 60;
        assert!(is_us_rth_epoch_secs(summer_rth));
    }

    #[test]
    fn outside_rth_blocks_opening_and_closes_dust_cleanly() {
        let spec = mock_spec();
        let mcfg = mock_mcfg();
        let risk = mock_risk();
        let filter = mock_filter();
        let book = QfexBookTop {
            best_bid: Decimal::from_str("62.15").unwrap(),
            best_bid_qty: Decimal::from(10),
            best_ask: Decimal::from_str("62.18").unwrap(),
            best_ask_qty: Decimal::from(10),
            recv_ms: 10_000,
        };
        // 盘外空仓：双侧不挂
        let st_flat = MarketRuntimeState {
            position_qty: Decimal::ZERO,
            holding_secs: 0,
            other_markets_abs_notional_usd: Decimal::ZERO,
            basis_ema_bps: None,
            now_ms: 10_100,
            bid_cooldown_until_ms: 0,
            ask_cooldown_until_ms: 0,
        };
        match evaluate_quote(&spec, &mcfg, &risk, &filter, &book, None, &st_flat, false) {
            QuoteAction::Quote { bid, ask, note, .. } => {
                assert!(bid.is_none());
                assert!(ask.is_none());
                assert_eq!(note, "OUTSIDE_RTH_REDUCE_ONLY");
            }
            other => panic!("unexpected {other:?}"),
        }

        // 盘外持多 0.28（<= 1.25 * 0.24）：只挂 SELL reduce_only 且一次性对齐 0.28 防灰尘仓
        let st_long = MarketRuntimeState {
            position_qty: Decimal::from_str("0.28").unwrap(),
            ..st_flat
        };
        match evaluate_quote(&spec, &mcfg, &risk, &filter, &book, None, &st_long, false) {
            QuoteAction::Quote { bid, ask, .. } => {
                assert!(bid.is_none());
                let a = ask.expect("expected reduce-only ask");
                assert!(a.reduce_only);
                assert_eq!(a.qty, Decimal::from_str("0.28").unwrap());
            }
            other => panic!("unexpected {other:?}"),
        }
    }

    #[test]
    fn lighter_jump_triggers_emergency_cancel_on_toxic_side() {
        let spec = mock_spec();
        let mcfg = mock_mcfg();
        let risk = mock_risk();
        let filter = mock_filter();
        let book = QfexBookTop {
            best_bid: Decimal::from_str("62.15").unwrap(),
            best_bid_qty: Decimal::from(10),
            best_ask: Decimal::from_str("62.18").unwrap(),
            best_ask_qty: Decimal::from(10),
            recv_ms: 10_000,
        };
        let lighter_drop = FastAnchorSignal {
            mid: Decimal::from_str("62.10").unwrap(),
            spread_bps: Decimal::from(2),
            ret_150ms_bps: Decimal::from_str("-2.5").unwrap(),
            age_ms: 5,
            ws_age_ms: 5,
        };
        let st = MarketRuntimeState {
            position_qty: Decimal::ZERO,
            holding_secs: 0,
            other_markets_abs_notional_usd: Decimal::ZERO,
            basis_ema_bps: None,
            now_ms: 10_100,
            bid_cooldown_until_ms: 0,
            ask_cooldown_until_ms: 0,
        };
        match evaluate_quote(&spec, &mcfg, &risk, &filter, &book, Some(&lighter_drop), &st, true) {
            QuoteAction::Quote {
                bid,
                ask,
                emergency_cancel_bid,
                lighter_jump_triggered,
                ..
            } => {
                assert!(emergency_cancel_bid);
                assert!(lighter_jump_triggered);
                assert!(bid.is_none());
                assert!(ask.is_some());
            }
            other => panic!("unexpected {other:?}"),
        }
    }

    #[test]
    fn quiet_lighter_book_with_live_ws_does_not_halt() {
        let spec = mock_spec();
        let mcfg = mock_mcfg();
        let mut risk = mock_risk();
        risk.require_lighter_online = true;
        let filter = mock_filter();
        let book = QfexBookTop {
            best_bid: Decimal::from_str("62.15").unwrap(),
            best_bid_qty: Decimal::from(10),
            best_ask: Decimal::from_str("62.18").unwrap(),
            best_ask_qty: Decimal::from(10),
            recv_ms: 10_000,
        };
        // 单标的安静 1200ms (>500ms)，但 WS 刚收到心跳 (ws_age_ms=100ms <= 5000ms) -> 正常报价不熔断
        let quiet_live = FastAnchorSignal {
            mid: Decimal::from_str("62.165").unwrap(),
            spread_bps: Decimal::from(2),
            ret_150ms_bps: Decimal::ZERO,
            age_ms: 1200,
            ws_age_ms: 100,
        };
        let st = MarketRuntimeState {
            position_qty: Decimal::ZERO,
            holding_secs: 0,
            other_markets_abs_notional_usd: Decimal::ZERO,
            basis_ema_bps: None,
            now_ms: 10_100,
            bid_cooldown_until_ms: 0,
            ask_cooldown_until_ms: 0,
        };
        match evaluate_quote(&spec, &mcfg, &risk, &filter, &book, Some(&quiet_live), &st, true) {
            QuoteAction::Quote { bid, ask, lighter_valid, .. } => {
                assert!(lighter_valid);
                assert!(bid.is_some());
                assert!(ask.is_some());
            }
            other => panic!("expected Quote, got {other:?}"),
        }

        // WS 真断流 (ws_age_ms=6000 > 5000) -> 精准报 LIGHTER_WS_OFFLINE
        let ws_dead = FastAnchorSignal {
            ws_age_ms: 6000,
            ..quiet_live
        };
        match evaluate_quote(&spec, &mcfg, &risk, &filter, &book, Some(&ws_dead), &st, true) {
            QuoteAction::CancelAllHalt { reason } => assert_eq!(reason, "LIGHTER_WS_OFFLINE"),
            other => panic!("expected CancelAllHalt, got {other:?}"),
        }
    }
}
