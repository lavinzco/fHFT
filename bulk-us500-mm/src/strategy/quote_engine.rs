use crate::config::{InventoryConfig, QuoteConfig};
use crate::marketdata::orderbook::TopOfBook;
use crate::protocol::types::MarketRules;

#[derive(Debug, Clone, Copy, Default)]
pub struct RefBasisState {
    pub ref_mid: Option<f64>,
    /// raw_basis_bps = (ref_mid - bulk_mid) / bulk_mid * 10_000
    /// residual > 0 表示参考公允相对 EMA 偏高
    pub raw_basis_bps: f64,
    pub ema_basis_bps: f64,
    pub residual_bps: f64,
    pub healthy: bool,
}

#[derive(Debug, Clone, Copy, Default)]
pub struct InventoryState {
    /// 正多负空（合约张数）
    pub net_size: f64,
    pub avg_entry_px: f64,
    /// 当前净多头连续持有起始时间（Unix 纳秒）；空仓/碎仓或空头时为 None
    pub long_held_since_ns: Option<u64>,
    /// 当前净空头连续持有起始时间（Unix 纳秒）；空仓/碎仓或多头时为 None
    pub short_held_since_ns: Option<u64>,
    /// 最近一次权威账户快照的账户总权益（margin.total_margin），用于合理性校验
    pub account_equity_usd: Option<f64>,
    /// 最近一次权威账户快照上报的账户总名义额（margin.notional），用于交叉核对
    pub snapshot_margin_notional_usd: Option<f64>,
    /// 最近一次权威账户快照中的本标的净仓
    pub snapshot_net_size: Option<f64>,
    /// 账户快照中是否存在其他标的或逐仓仓位
    pub has_other_positions: bool,
    /// 当前 net_size 是否刚与权威账户快照对齐（中间未叠加未对账的增量 fill）
    pub snapshot_synced: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum QuoteMode {
    /// 正常模式：受点差门控与 70% 软上限约束
    Normal,
    /// 硬上限强制只减仓模式：忽略加仓侧与窄点差门控，仅允许 reduce_only 减仓侧，
    /// 报价更主动但严格 ALO / post-only（永不跨盘吃单）
    ForceReduceOnly,
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub struct DesiredQuote {
    pub is_buy: bool,
    pub price: f64,
    pub size: f64,
    pub reduce_only: bool,
}

#[derive(Debug, Clone, Default)]
pub struct HysteresisState {
    pub last_bid_px: Option<f64>,
    pub last_bid_sz: Option<f64>,
    pub last_ask_px: Option<f64>,
    pub last_ask_sz: Option<f64>,
}

#[derive(Debug, Clone)]
pub struct QuoteDecision {
    pub bid_action: SideAction,
    pub ask_action: SideAction,
    pub reason: &'static str,
}

#[derive(Debug, Clone)]
pub enum SideAction {
    /// 保持现有挂单不动（未越过死区，省限频）
    Keep,
    /// 撤掉本侧所有挂单（门控/软上限暂停）
    CancelSide,
    /// 撤旧挂新（1–2 档）
    Replace(Vec<DesiredQuote>),
}

/// 开盘防毒、Lighter 单侧暂停与基差退避参数。`Default` 关闭开盘标记与暂停，基差退避用方案 1.5 默认阈值。
#[derive(Debug, Clone, Copy)]
pub struct QuoteDefense {
    pub is_open_hour: bool,
    pub is_close_hour: bool,
    pub pause_bid: bool,
    pub pause_ask: bool,
    /// 当前买/卖侧是否已有真实在场活单（用于点差退出迟滞，避免 0.39<->0.41 bps 临界闪烁撤挂）
    pub has_resting_bid: bool,
    pub has_resting_ask: bool,
    pub lighter_extra_bid_edge_bps: f64,
    pub lighter_extra_ask_edge_bps: f64,
    /// BULK 原生微结构退避（OBI + 1s 渐进波动 + 同侧成交阶梯退避 + 60s TWAP 巨鲸），仅作用于加仓侧
    pub local_extra_bid_edge_bps: f64,
    pub local_extra_ask_edge_bps: f64,
    pub basis_deadband_bps: f64,
    pub basis_retreat_trigger_bps: f64,
    pub basis_retreat_bps: f64,
}

impl Default for QuoteDefense {
    fn default() -> Self {
        Self {
            is_open_hour: false,
            is_close_hour: false,
            pause_bid: false,
            pause_ask: false,
            has_resting_bid: false,
            has_resting_ask: false,
            lighter_extra_bid_edge_bps: 0.0,
            lighter_extra_ask_edge_bps: 0.0,
            local_extra_bid_edge_bps: 0.0,
            local_extra_ask_edge_bps: 0.0,
            basis_deadband_bps: 0.30,
            basis_retreat_trigger_bps: 0.60,
            basis_retreat_bps: 0.80,
        }
    }
}

/// residual > 0 退卖侧，residual < 0 退买侧。未预热、死区内或未达触发阈值时为 (0, 0)。
pub fn residual_retreat_edges(
    state: &RefBasisState,
    deadband_bps: f64,
    retreat_trigger_bps: f64,
    retreat_bps: f64,
) -> (f64, f64) {
    if !state.healthy || retreat_bps <= 0.0 {
        return (0.0, 0.0);
    }
    let res = state.residual_bps;
    if res.abs() < deadband_bps || res.abs() < retreat_trigger_bps {
        return (0.0, 0.0);
    }
    if res > 0.0 {
        (0.0, retreat_bps)
    } else {
        (retreat_bps, 0.0)
    }
}

/// 纯函数报价器：零副作用、强校验永不交叉盘口
#[allow(clippy::too_many_arguments)]
pub fn compute_quotes(
    tob: &TopOfBook,
    ref_basis: &RefBasisState,
    inv: &InventoryState,
    rules: &MarketRules,
    hyst: &HysteresisState,
    q_cfg: &QuoteConfig,
    i_cfg: &InventoryConfig,
    mode: QuoteMode,
    now_ns: u64,
) -> (QuoteDecision, HysteresisState) {
    compute_quotes_with_defense(
        tob,
        ref_basis,
        inv,
        rules,
        hyst,
        q_cfg,
        i_cfg,
        mode,
        &QuoteDefense::default(),
        now_ns,
    )
}

/// 方案 1.5：开盘首小时防毒 + 744430 非对称库存退避 + 基差残差单侧退避 + Lighter 慢窗退边。
/// 常规模式硬钳位仍不跨入外部 BBO 内侧。
#[allow(clippy::too_many_arguments)]
pub fn compute_quotes_with_defense(
    tob: &TopOfBook,
    ref_basis: &RefBasisState,
    inv: &InventoryState,
    rules: &MarketRules,
    hyst: &HysteresisState,
    q_cfg: &QuoteConfig,
    i_cfg: &InventoryConfig,
    mode: QuoteMode,
    defense: &QuoteDefense,
    now_ns: u64,
) -> (QuoteDecision, HysteresisState) {
    let mut next_hyst = hyst.clone();
    let net_notional = inv.net_size * tob.mid_px;
    let inv_ratio = (net_notional / i_cfg.hard_cap_usd).clamp(-1.5, 1.5);
    let force_flatten = mode == QuoteMode::ForceReduceOnly;
    let open_hour_active = defense.is_open_hour && q_cfg.open_hour_defense_enabled;
    let session_reduce_only = !force_flatten
        && q_cfg.open_close_reduce_only
        && (defense.is_open_hour || defense.is_close_hour);
    let eff_min_spread_bps = if open_hour_active {
        q_cfg.min_spread_bps.max(q_cfg.open_hour_min_spread_bps)
    } else {
        q_cfg.min_spread_bps
    };
    let exit_ratio = if q_cfg.spread_exit_ratio > 0.0 && q_cfg.spread_exit_ratio <= 1.0 {
        q_cfg.spread_exit_ratio
    } else {
        1.0
    };
    let exit_min_spread_bps = eff_min_spread_bps * exit_ratio;
    let dust_cutoff_usd = (rules.min_notional * 0.25).max(10.0);

    // 1. 决定允许挂单的方向与 reduce_only 标记（带点差进出迟滞，根治临界闪烁耗尽令牌桶）
    let enter_spread_ok = tob.spread_bps >= eff_min_spread_bps;
    let bid_spread_ok = if defense.has_resting_bid {
        tob.spread_bps >= exit_min_spread_bps
    } else {
        enter_spread_ok
    };
    let ask_spread_ok = if defense.has_resting_ask {
        tob.spread_bps >= exit_min_spread_bps
    } else {
        enter_spread_ok
    };
    let spread_ok = bid_spread_ok || ask_spread_ok;
    let mut allow_bid;
    let mut allow_ask;
    let mut bid_reduce_only = false;
    let mut ask_reduce_only = false;

    if force_flatten {
        // 硬上限强制减仓：严禁加仓侧，忽略窄点差门控，只挂能减小 |net_size| 的一侧
        if inv.net_size > 1e-12 {
            allow_bid = false;
            allow_ask = true;
            ask_reduce_only = true;
        } else if inv.net_size < -1e-12 {
            allow_bid = true;
            bid_reduce_only = true;
            allow_ask = false;
        } else {
            allow_bid = false;
            allow_ask = false;
        }
    } else {
        allow_bid = bid_spread_ok;
        allow_ask = ask_spread_ok;

        // 窄点差时仅在真实持仓 >= minNotional（非 $0.05 残渣碎仓）时开启 reduce_only 减仓侧
        if !bid_spread_ok && net_notional <= -rules.min_notional {
            allow_bid = true;
            bid_reduce_only = true;
        }
        if !ask_spread_ok && net_notional >= rules.min_notional {
            allow_ask = true;
            ask_reduce_only = true;
        }

        // 2. 70% 软上限单边保护：超限后只允许减仓侧报价
        if inv_ratio >= i_cfg.soft_cap_ratio {
            allow_bid = false;
            allow_ask = true;
            ask_reduce_only = true;
        } else if inv_ratio <= -i_cfg.soft_cap_ratio {
            allow_ask = false;
            allow_bid = true;
            bid_reduce_only = true;
        }

        // Phase 2: 美东开盘首小时（09:30-10:30 ET）与尾盘（15:00-16:00 ET）切换为只减不加，
        // 精准切除占 81% 亏损的 2 小时毒流，同时保留完整减仓（含 1-Tick 插队）通道。
        if session_reduce_only {
            if net_notional >= rules.min_notional {
                allow_bid = false;
                allow_ask = true;
                ask_reduce_only = true;
            } else if net_notional <= -rules.min_notional {
                allow_ask = false;
                allow_bid = true;
                bid_reduce_only = true;
            } else {
                allow_bid = false;
                allow_ask = false;
            }
        }

        // Lighter 快/慢窗或本地微结构极端毒性：只停毒侧（加仓侧），不阻断强制减仓。
        if defense.pause_bid && !bid_reduce_only {
            allow_bid = false;
        }
        if defense.pause_ask && !ask_reduce_only {
            allow_ask = false;
        }
    }

    // 3. 库存偏斜 + 多空对称持仓老化衰减：
    // - 微尘（< $12.50）：基础线性 skew 与老化全部归零，防止 +$0.05 微偏移经 floor/ceil 踢退 1 Tick。
    // - 不可直平碎仓（< minNotional = $50.0，如 12-09 凌晨卡死 5 小时的 +$15.4 / +$37.9 残仓）：
    //   物理上无法直接挂单平掉，必须 100% 豁免 15 分钟 `aging_skew`（否则保底 0.35 * 1.20 = 0.42 bps = $3.40
    //   会把接单侧踢到盘口下方 3400 ticks 导致长达数小时单边假死），交由下方两步净额归零机制快速消化！
    let aging_cutoff_usd = rules.min_notional.max(dust_cutoff_usd);
    let abs_q = inv_ratio.abs();
    let aging_scale = (abs_q / i_cfg.soft_cap_ratio.max(0.10)).clamp(0.35, 1.0);
    let eff_skew_ratio = if !force_flatten && net_notional.abs() < dust_cutoff_usd {
        0.0
    } else {
        inv_ratio
    };
    let mut skew_bps = eff_skew_ratio * i_cfg.base_skew_bps_at_full;
    if net_notional >= aging_cutoff_usd {
        if let Some(since_ns) = inv.long_held_since_ns {
            let held_secs = now_ns.saturating_sub(since_ns) / 1_000_000_000;
            if held_secs > i_cfg.long_aging_start_secs {
                let extra_mins = (held_secs - i_cfg.long_aging_start_secs) as f64 / 60.0;
                let aging_skew = (extra_mins * i_cfg.long_aging_skew_bps_per_min)
                    .min(i_cfg.long_aging_max_extra_skew_bps)
                    * aging_scale;
                skew_bps += aging_skew;
            }
        }
    } else if net_notional <= -aging_cutoff_usd {
        if let Some(since_ns) = inv.short_held_since_ns {
            let held_secs = now_ns.saturating_sub(since_ns) / 1_000_000_000;
            if held_secs > i_cfg.short_aging_start_secs && i_cfg.short_aging_max_extra_skew_bps > 0.0
            {
                let extra_mins = (held_secs - i_cfg.short_aging_start_secs) as f64 / 60.0;
                let aging_skew = (extra_mins * i_cfg.short_aging_skew_bps_per_min)
                    .min(i_cfg.short_aging_max_extra_skew_bps)
                    * aging_scale;
                skew_bps -= aging_skew;
            }
        }
    }
    if force_flatten {
        if inv.net_size > 1e-12 {
            skew_bps += i_cfg.flatten_extra_skew_bps.max(0.0);
        } else if inv.net_size < -1e-12 {
            skew_bps -= i_cfg.flatten_extra_skew_bps.max(0.0);
        }
    }

    // 统一 (ref - bulk)/bulk：residual > 0 时公允偏高，正向平移报价。
    // 默认 ref_basis_skew_weight = 0，只走下面的单侧残差退避。
    let basis_offset_bps = if ref_basis.healthy && q_cfg.ref_basis_skew_weight > 0.0 {
        ref_basis.residual_bps * q_cfg.ref_basis_skew_weight
    } else {
        0.0
    };

    // 744430：只退加仓侧，从 asym_retreat_start_ratio 线性映射到 soft_cap_ratio。
    let asym_retreat_bps = if !force_flatten
        && abs_q >= i_cfg.asym_retreat_start_ratio
        && i_cfg.asym_retreat_max_bps > 0.0
    {
        let span = (i_cfg.soft_cap_ratio - i_cfg.asym_retreat_start_ratio).max(1e-6);
        let prog = ((abs_q - i_cfg.asym_retreat_start_ratio) / span).clamp(0.0, 1.0);
        i_cfg.asym_retreat_min_bps.max(0.0)
            + prog * (i_cfg.asym_retreat_max_bps - i_cfg.asym_retreat_min_bps).max(0.0)
    } else {
        0.0
    };
    let asym_bid_retreat = if inv_ratio > 0.0 { asym_retreat_bps } else { 0.0 };
    let asym_ask_retreat = if inv_ratio < 0.0 { asym_retreat_bps } else { 0.0 };
    let open_hour_edge = if open_hour_active {
        q_cfg.open_hour_extra_edge_bps.max(0.0)
    } else {
        0.0
    };
    let (raw_basis_bid_retreat, raw_basis_ask_retreat) = if force_flatten {
        (0.0, 0.0)
    } else {
        residual_retreat_edges(
            ref_basis,
            defense.basis_deadband_bps,
            defense.basis_retreat_trigger_bps,
            defense.basis_retreat_bps,
        )
    };
    // Phase 2：Lighter 基差残差退避与慢窗退边同样仅作用于非减仓侧（Exit 已验证为正 Markout，绝不拖慢出清！）
    let basis_bid_retreat = if net_notional <= -dust_cutoff_usd {
        0.0
    } else {
        raw_basis_bid_retreat
    };
    let basis_ask_retreat = if net_notional >= dust_cutoff_usd {
        0.0
    } else {
        raw_basis_ask_retreat
    };
    let lighter_bid = if force_flatten || net_notional <= -dust_cutoff_usd {
        0.0
    } else {
        defense.lighter_extra_bid_edge_bps.max(0.0)
    };
    let lighter_ask = if force_flatten || net_notional >= dust_cutoff_usd {
        0.0
    } else {
        defense.lighter_extra_ask_edge_bps.max(0.0)
    };
    // 本地微结构退避仅加在非减仓侧（空仓双边生效；持多时只退买侧不拖慢卖侧平仓；持空时只退卖侧不拖慢买侧回补）
    let local_bid = if force_flatten || net_notional <= -dust_cutoff_usd {
        0.0
    } else {
        defense.local_extra_bid_edge_bps.max(0.0)
    };
    let local_ask = if force_flatten || net_notional >= dust_cutoff_usd {
        0.0
    } else {
        defense.local_extra_ask_edge_bps.max(0.0)
    };

    // skew_bps > 0 表示净多头，需要下移买价与卖价以加速出清多头
    let total_shift_bps = -skew_bps + basis_offset_bps;
    let bid_edge_bps = if force_flatten && bid_reduce_only {
        0.0
    } else if force_flatten {
        q_cfg.base_edge_offset_bps
    } else {
        q_cfg.base_edge_offset_bps
            + open_hour_edge
            + asym_bid_retreat
            + basis_bid_retreat
            + lighter_bid
            + local_bid
    };
    let ask_edge_bps = if force_flatten && ask_reduce_only {
        0.0
    } else if force_flatten {
        q_cfg.base_edge_offset_bps
    } else {
        q_cfg.base_edge_offset_bps
            + open_hour_edge
            + asym_ask_retreat
            + basis_ask_retreat
            + lighter_ask
            + local_ask
    };

    let raw_bid_l1 = tob.bid_px * (1.0 + (total_shift_bps - bid_edge_bps) / 10_000.0);
    let raw_ask_l1 = tob.ask_px * (1.0 + (total_shift_bps + ask_edge_bps) / 10_000.0);

    // 4. 严格 Post-Only (ALO) 限位 + 常规模式防自我抬价螺旋钳位 + 方案 B 减仓侧 1-Tick 抢队首：
    // - 加仓侧 / 空仓态（非 ForceReduceOnly 且 !allow_improve_bbo_in_normal）：
    //   严格硬钳位 `买单 <= tob.bid_px`、`卖单 >= tob.ask_px`，绝不抬价螺旋。
    // - 方案 B 减仓侧快速周转（`allow_reduce_1tick_improve`）：
    //   当且仅当持有至少 1 整档真实仓位（`|net_notional| >= minNotional * 1.05`，如 >= $52.5）且外部点差 >= `reduce_improve_min_spread_bps`
    //   （且点差至少 >= 3 ticks 保证绝不撞盘）时，唯独减仓侧上限放宽 **至多 1 Tick**（`tob.bid_px + tick` 或 `tob.ask_px - tick`）：
    //   1) 仅花 0.0014 bps 即可跳过 $123k+ 被动深度排到全市场 #1 优先出清存量仓位，大幅缩短持仓半衰期并提升双边周转；
    //   2) 因为至多进 1 Tick (0.0014 bps) << `price_hysteresis_bps` (0.15 bps ≈ 109 ticks)，即便 8ms 抢跑机器人顶高 1 Tick，
    //      下一周期价差仅 2 Ticks (0.0028 bps < 0.15 bps)，`within_hysteresis` 强制返回 `Keep` 锁死不动，数学上 100% 杜绝追价螺旋！
    let min_reduce_lot_usd = rules.min_notional * 1.05;
    let wide_enough_for_1tick = tob.spread_bps >= q_cfg.reduce_improve_min_spread_bps
        && (tob.ask_px - tob.bid_px) >= rules.tick_size * 3.0;
    let can_bid_reduce_1tick = q_cfg.allow_reduce_1tick_improve
        && wide_enough_for_1tick
        && net_notional <= -min_reduce_lot_usd;
    let can_ask_reduce_1tick = q_cfg.allow_reduce_1tick_improve
        && wide_enough_for_1tick
        && net_notional >= min_reduce_lot_usd;

    let bid_upper_bound = if force_flatten || q_cfg.allow_improve_bbo_in_normal {
        tob.ask_px - rules.tick_size
    } else if can_bid_reduce_1tick {
        (tob.bid_px + rules.tick_size).min(tob.ask_px - rules.tick_size)
    } else {
        tob.bid_px.min(tob.ask_px - rules.tick_size)
    };
    let ask_lower_bound = if force_flatten || q_cfg.allow_improve_bbo_in_normal {
        tob.bid_px + rules.tick_size
    } else if can_ask_reduce_1tick {
        (tob.ask_px - rules.tick_size).max(tob.bid_px + rules.tick_size)
    } else {
        tob.ask_px.max(tob.bid_px + rules.tick_size)
    };

    let mut bid_l1 = rules.round_bid_px(raw_bid_l1.min(bid_upper_bound));
    if bid_l1 >= tob.ask_px - 1e-12 {
        bid_l1 = rules.round_bid_px(tob.ask_px - rules.tick_size);
    }
    let mut ask_l1 = rules.round_ask_px(raw_ask_l1.max(ask_lower_bound));
    if ask_l1 <= tob.bid_px + 1e-12 {
        ask_l1 = rules.round_ask_px(tob.bid_px + rules.tick_size);
    }

    // 仅在双边同时报价时检查自身双边交叉；单边减仓已由严格贴顶限位保证不撞盘
    if allow_bid && allow_ask && bid_l1 >= ask_l1 {
        bid_l1 = rules.round_bid_px(tob.bid_px);
        ask_l1 = rules.round_ask_px(tob.ask_px);
        if bid_l1 >= ask_l1 {
            next_hyst = HysteresisState::default();
            return (
                QuoteDecision {
                    bid_action: SideAction::CancelSide,
                    ask_action: SideAction::CancelSide,
                    reason: "cannot_form_non_crossing_quote",
                },
                next_hyst,
            );
        }
    }

    // 5. 计算合法单档数量（保证名义额严格 >= minNotional，减仓数量永不超过 |net_size|，并实现全区间碎仓两步必归零）：
    // - 当 |net_notional| ∈ [1.02 * minNotional, 1.70 * target_notional]（如 $51..$238 或旧版 $51..$102，覆盖 1 整手 + 碎仓）：
    //   减仓侧直接挂精确 `|net_size|`，一笔成交 100% 归零（终结 +$97.88 卖 $60 剩 +$37.88 的无限残留）；
    // - 当 |net_notional| ∈ (0, 1.02 * minNotional)（消除旧版 [$12.5, $51) 跨零乒乓盲区）：
    //   减仓侧挂 `target_notional + |net_size|`，一笔先翻成精确 1 标准整手（-target_notional / +target_notional），
    //   紧接着下一笔落在上方精确归零区间（且自动激活 1-tick 抢队）一步清回 `0.00000000`！
    let target_notional = q_cfg.level_notional_usd.max(rules.min_notional * 1.08);
    let exact_close_min_usd = rules.min_notional * 1.02;
    let exact_close_max_usd = target_notional * 1.70;
    let mut base_sz_bid = rules.round_size_up(target_notional / bid_l1);
    let mut base_sz_ask = rules.round_size_up(target_notional / ask_l1);

    if q_cfg.enable_dust_netting {
        if inv.net_size < 0.0 {
            let short_abs = inv.net_size.abs();
            let short_notional_at_bid = short_abs * bid_l1;
            if short_notional_at_bid >= exact_close_min_usd
                && short_notional_at_bid <= exact_close_max_usd
            {
                let exact = rules.round_size_down(short_abs);
                if exact * bid_l1 >= rules.min_notional {
                    base_sz_bid = exact;
                }
            } else if short_notional_at_bid > 0.0 && short_notional_at_bid < exact_close_min_usd {
                base_sz_bid = rules.round_size_up((target_notional / bid_l1) + short_abs);
            }
        } else if inv.net_size > 0.0 {
            let long_abs = inv.net_size;
            let long_notional_at_ask = long_abs * ask_l1;
            if long_notional_at_ask >= exact_close_min_usd
                && long_notional_at_ask <= exact_close_max_usd
            {
                let exact = rules.round_size_down(long_abs);
                if exact * ask_l1 >= rules.min_notional {
                    base_sz_ask = exact;
                }
            } else if long_notional_at_ask > 0.0 && long_notional_at_ask < exact_close_min_usd {
                base_sz_ask = rules.round_size_up((target_notional / ask_l1) + long_abs);
            }
        }
    }

    let mut reduce_below_min_notional = false;

    let bid_sz = if bid_reduce_only {
        let cap = rules.round_size_down(inv.net_size.abs());
        if cap <= 0.0 || cap * bid_l1 < rules.min_notional {
            reduce_below_min_notional = allow_bid;
            0.0
        } else {
            let sz = base_sz_bid.min(cap);
            if sz * bid_l1 < rules.min_notional {
                reduce_below_min_notional = allow_bid;
                0.0
            } else {
                sz
            }
        }
    } else {
        base_sz_bid
    };

    let ask_sz = if ask_reduce_only {
        let cap = rules.round_size_down(inv.net_size.abs());
        if cap <= 0.0 || cap * ask_l1 < rules.min_notional {
            reduce_below_min_notional = allow_ask;
            0.0
        } else {
            let sz = base_sz_ask.min(cap);
            if sz * ask_l1 < rules.min_notional {
                reduce_below_min_notional = allow_ask;
                0.0
            } else {
                sz
            }
        }
    } else {
        base_sz_ask
    };

    // reduce_only 单侧集中在 1 档，确保总挂单减仓量严格 <= |net_size| 且不把尺寸拆碎低于 minNotional
    let bid_levels = if bid_reduce_only {
        1
    } else {
        q_cfg.levels_per_side
    };
    let ask_levels = if ask_reduce_only {
        1
    } else {
        q_cfg.levels_per_side
    };

    // 6. 按边独立死区、同 Tick 排位保护与外部流动性撤空防裸露检查：
    // 若外部支撑撤退导致我方旧活单孤立裸露在合法上限内侧 > 0.065 bps（约 $0.047 / 47 ticks），立即豁免死区向外撤回（绝不向内追价），
    // 根治开盘外部买一闪撤后我方旧买单停留在原地被趋势单在 SC=0.0007 bps 处贴脸白吃的亏损！
    let bid_naked_exposed = !force_flatten
        && hyst
            .last_bid_px
            .map(|opx| opx > bid_upper_bound + (opx * 6.5e-6).max(rules.tick_size * 45.0))
            .unwrap_or(false);
    let ask_naked_exposed = !force_flatten
        && hyst
            .last_ask_px
            .map(|opx| opx < ask_lower_bound - (opx * 6.5e-6).max(rules.tick_size * 45.0))
            .unwrap_or(false);

    let bid_action = if !allow_bid || bid_sz <= 0.0 || bid_l1 >= tob.ask_px - 1e-12 {
        next_hyst.last_bid_px = None;
        next_hyst.last_bid_sz = None;
        SideAction::CancelSide
    } else if !bid_naked_exposed
        && within_hysteresis(
            hyst.last_bid_px,
            hyst.last_bid_sz,
            bid_l1,
            bid_sz,
            q_cfg.price_hysteresis_bps,
            q_cfg.size_hysteresis_ratio,
            rules.tick_size,
            q_cfg.same_px_keep_min_size_ratio,
            bid_reduce_only,
        )
    {
        SideAction::Keep
    } else {
        next_hyst.last_bid_px = Some(bid_l1);
        next_hyst.last_bid_sz = Some(bid_sz);
        SideAction::Replace(build_levels(
            true,
            bid_l1,
            bid_sz,
            bid_reduce_only,
            bid_levels,
            q_cfg.level_step_bps,
            rules,
        ))
    };

    let ask_action = if !allow_ask || ask_sz <= 0.0 || ask_l1 <= tob.bid_px + 1e-12 {
        next_hyst.last_ask_px = None;
        next_hyst.last_ask_sz = None;
        SideAction::CancelSide
    } else if !ask_naked_exposed
        && within_hysteresis(
            hyst.last_ask_px,
            hyst.last_ask_sz,
            ask_l1,
            ask_sz,
            q_cfg.price_hysteresis_bps,
            q_cfg.size_hysteresis_ratio,
            rules.tick_size,
            q_cfg.same_px_keep_min_size_ratio,
            ask_reduce_only,
        )
    {
        SideAction::Keep
    } else {
        next_hyst.last_ask_px = Some(ask_l1);
        next_hyst.last_ask_sz = Some(ask_sz);
        SideAction::Replace(build_levels(
            false,
            ask_l1,
            ask_sz,
            ask_reduce_only,
            ask_levels,
            q_cfg.level_step_bps,
            rules,
        ))
    };

    let reason = if force_flatten {
        if reduce_below_min_notional {
            "hard_cap_flatten_below_min_notional"
        } else {
            "hard_cap_force_reduce_only"
        }
    } else if session_reduce_only {
        "open_close_reduce_only"
    } else if !spread_ok {
        "spread_gate_reduce_only"
    } else if inv_ratio.abs() >= i_cfg.soft_cap_ratio {
        "soft_inventory_cap"
    } else if defense.pause_bid || defense.pause_ask {
        "lighter_momentum_one_sided"
    } else {
        "normal_two_sided"
    };

    (
        QuoteDecision {
            bid_action,
            ask_action,
            reason,
        },
        next_hyst,
    )
}

#[allow(clippy::too_many_arguments)]
fn within_hysteresis(
    prev_px: Option<f64>,
    prev_sz: Option<f64>,
    new_px: f64,
    new_sz: f64,
    px_hyst_bps: f64,
    sz_hyst_ratio: f64,
    tick_size: f64,
    same_px_keep_min_size_ratio: f64,
    reduce_only: bool,
) -> bool {
    let (Some(opx), Some(osz)) = (prev_px, prev_sz) else {
        return false;
    };
    // 同 Tick 排位优先保护：若目标价与真实在场挂单分毫不差（< 0.5 tick），且非超仓裁剪的 reduce_only 单，
    // 只要在场剩余量仍 >= 目标量的 40%（例如部分成交剩 $45/$60），坚决保留队首位置，不撤重挂排到 $123k 队尾！
    if !reduce_only
        && same_px_keep_min_size_ratio > 0.0
        && (new_px - opx).abs() < tick_size * 0.5
        && osz >= new_sz * same_px_keep_min_size_ratio
        && osz <= new_sz * 1.35
    {
        return true;
    }
    let px_diff_bps = ((new_px - opx).abs() / opx) * 10_000.0;
    let sz_diff_ratio = (new_sz - osz).abs() / osz.max(1e-9);
    px_diff_bps < px_hyst_bps && sz_diff_ratio < sz_hyst_ratio
}

fn build_levels(
    is_buy: bool,
    l1_px: f64,
    sz: f64,
    reduce_only: bool,
    levels: usize,
    step_bps: f64,
    rules: &MarketRules,
) -> Vec<DesiredQuote> {
    let mut out = Vec::with_capacity(levels);
    for i in 0..levels {
        let px = if i == 0 {
            l1_px
        } else if is_buy {
            rules.round_bid_px(l1_px * (1.0 - (i as f64) * step_bps / 10_000.0))
        } else {
            rules.round_ask_px(l1_px * (1.0 + (i as f64) * step_bps / 10_000.0))
        };
        out.push(DesiredQuote {
            is_buy,
            price: px,
            size: sz,
            reduce_only,
        });
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    fn test_cfgs() -> (QuoteConfig, InventoryConfig, MarketRules) {
        (
            QuoteConfig {
                min_spread_bps: 0.40,
                levels_per_side: 2,
                level_notional_usd: 60.0,
                level_step_bps: 0.35,
                base_edge_offset_bps: 0.0,
                price_hysteresis_bps: 0.15,
                size_hysteresis_ratio: 0.15,
                allow_alo_slide: false,
                allow_improve_bbo_in_normal: false,
                ref_basis_skew_weight: 0.0,
                open_hour_defense_enabled: true,
                open_hour_min_spread_bps: 0.80,
                open_hour_extra_edge_bps: 0.20,
                open_close_reduce_only: false,
                spread_exit_ratio: 0.55,
                same_px_keep_min_size_ratio: 0.40,
                enable_dust_netting: true,
                allow_reduce_1tick_improve: true,
                reduce_improve_min_spread_bps: 0.38,
            },
            InventoryConfig {
                hard_cap_usd: 250.0,
                hard_cap_buffer_ratio: 1.15,
                soft_cap_ratio: 0.70,
                base_skew_bps_at_full: 0.80,
                flatten_extra_skew_bps: 0.30,
                asym_retreat_start_ratio: 0.20,
                asym_retreat_min_bps: 0.20,
                asym_retreat_max_bps: 0.60,
                long_aging_start_secs: 900,
                long_aging_skew_bps_per_min: 0.04,
                long_aging_max_extra_skew_bps: 1.20,
                short_aging_start_secs: 900,
                short_aging_skew_bps_per_min: 0.04,
                short_aging_max_extra_skew_bps: 1.20,
                post_fill_same_side_cooldown_ms: 1500,
                post_fill_window_secs: 20,
                post_fill_step_back_bps: 0.25,
                post_fill_max_step_back_bps: 0.75,
            },
            MarketRules {
                tick_size: 0.001,
                step_size: 0.001,
                min_notional: 50.0,
            },
        )
    }

    #[test]
    fn spread_gate_pauses_new_risk_when_flat() {
        let (q_cfg, i_cfg, rules) = test_cfgs();
        let tob = TopOfBook {
            bid_px: 7350.0,
            bid_sz: 1.0,
            ask_px: 7350.1,
            ask_sz: 1.0,
            mid_px: 7350.05,
            spread_bps: 0.136,
        };
        let (dec, _) = compute_quotes(
            &tob,
            &RefBasisState::default(),
            &InventoryState::default(),
            &rules,
            &HysteresisState::default(),
            &q_cfg,
            &i_cfg,
            QuoteMode::Normal,
            0,
        );
        assert!(matches!(dec.bid_action, SideAction::CancelSide));
        assert!(matches!(dec.ask_action, SideAction::CancelSide));
    }

    #[test]
    fn hysteresis_keeps_quotes_within_deadband() {
        let (q_cfg, i_cfg, rules) = test_cfgs();
        let tob = TopOfBook {
            bid_px: 7350.0,
            bid_sz: 1.0,
            ask_px: 7350.5,
            ask_sz: 1.0,
            mid_px: 7350.25,
            spread_bps: 0.68,
        };
        let (d1, h1) = compute_quotes(
            &tob,
            &RefBasisState::default(),
            &InventoryState::default(),
            &rules,
            &HysteresisState::default(),
            &q_cfg,
            &i_cfg,
            QuoteMode::Normal,
            0,
        );
        assert!(matches!(d1.bid_action, SideAction::Replace(_)));
        assert!(matches!(d1.ask_action, SideAction::Replace(_)));

        // 0.05 bps 微动小于 0.15 bps 死区 -> 保持不动
        let tob2 = TopOfBook {
            bid_px: 7350.03,
            ask_px: 7350.53,
            mid_px: 7350.28,
            ..tob
        };
        let (d2, _) = compute_quotes(
            &tob2,
            &RefBasisState::default(),
            &InventoryState::default(),
            &rules,
            &h1,
            &q_cfg,
            &i_cfg,
            QuoteMode::Normal,
            0,
        );
        assert!(matches!(d2.bid_action, SideAction::Keep));
        assert!(matches!(d2.ask_action, SideAction::Keep));
    }

    #[test]
    fn force_reduce_only_long_emits_only_post_only_reduce_ask() {
        let (q_cfg, i_cfg, rules) = test_cfgs();
        // 即使点差极窄（< 0.40 bps），强制减仓仍须挂出严格 post-only 减仓卖单
        let tob = TopOfBook {
            bid_px: 7350.0,
            bid_sz: 1.0,
            ask_px: 7350.10,
            ask_sz: 1.0,
            mid_px: 7350.05,
            spread_bps: 0.136,
        };
        let inv = InventoryState {
            net_size: 0.040, // ~294 USD (> 287.5 USD)
            avg_entry_px: 7350.0,
            ..Default::default()
        };

        let (dec, _) = compute_quotes(
            &tob,
            &RefBasisState::default(),
            &inv,
            &rules,
            &HysteresisState::default(),
            &q_cfg,
            &i_cfg,
            QuoteMode::ForceReduceOnly,
            0,
        );
        assert_eq!(dec.reason, "hard_cap_force_reduce_only");
        assert!(matches!(dec.bid_action, SideAction::CancelSide));
        match dec.ask_action {
            SideAction::Replace(qs) => {
                assert_eq!(qs.len(), 1);
                let q = qs[0];
                assert!(!q.is_buy);
                assert!(q.reduce_only);
                assert!(q.price > tob.bid_px, "must remain strictly post-only (ALO)");
                assert!(q.size <= inv.net_size.abs());
                assert!(q.size * q.price >= rules.min_notional);
            }
            other => panic!("expected Replace on ask side, got {:?}", other),
        }
    }

    #[test]
    fn force_reduce_only_short_caps_size_to_position_and_stays_post_only() {
        let (q_cfg, i_cfg, rules) = test_cfgs();
        let tob = TopOfBook {
            bid_px: 7350.0,
            bid_sz: 1.0,
            ask_px: 7350.60,
            ask_sz: 1.0,
            mid_px: 7350.30,
            spread_bps: 0.816,
        };
        // 仓位 0.0075 (~55.1 USD)：>= minNotional(50)，但小于单档目标 60 USD -> 不得超过 |net_size|
        let inv = InventoryState {
            net_size: -0.0075,
            avg_entry_px: 7350.0,
            ..Default::default()
        };

        let (dec, _) = compute_quotes(
            &tob,
            &RefBasisState::default(),
            &inv,
            &rules,
            &HysteresisState::default(),
            &q_cfg,
            &i_cfg,
            QuoteMode::ForceReduceOnly,
            0,
        );
        assert!(matches!(dec.ask_action, SideAction::CancelSide));
        match dec.bid_action {
            SideAction::Replace(qs) => {
                assert_eq!(qs.len(), 1);
                let q = qs[0];
                assert!(q.is_buy);
                assert!(q.reduce_only);
                assert!(q.price < tob.ask_px, "must remain strictly post-only (ALO)");
                assert!(q.size <= inv.net_size.abs() + 1e-12);
                assert!(q.size * q.price >= rules.min_notional);
            }
            other => panic!("expected Replace on bid side, got {:?}", other),
        }
    }

    #[test]
    fn force_reduce_only_cancels_instead_of_emitting_below_min_notional() {
        let (q_cfg, i_cfg, rules) = test_cfgs();
        let tob = TopOfBook {
            bid_px: 7350.0,
            bid_sz: 1.0,
            ask_px: 7350.60,
            ask_sz: 1.0,
            mid_px: 7350.30,
            spread_bps: 0.816,
        };
        // 剩余仓位约 29.4 USD < minNotional (50 USD) -> 不得生成违规小单，直接撤单
        let inv = InventoryState {
            net_size: 0.004,
            avg_entry_px: 7350.0,
            ..Default::default()
        };

        let (dec, _) = compute_quotes(
            &tob,
            &RefBasisState::default(),
            &inv,
            &rules,
            &HysteresisState::default(),
            &q_cfg,
            &i_cfg,
            QuoteMode::ForceReduceOnly,
            0,
        );
        assert_eq!(dec.reason, "hard_cap_flatten_below_min_notional");
        assert!(matches!(dec.bid_action, SideAction::CancelSide));
        assert!(matches!(dec.ask_action, SideAction::CancelSide));
    }

    #[test]
    fn normal_mode_restores_two_sided_quotes_below_soft_cap() {
        let (q_cfg, i_cfg, rules) = test_cfgs();
        let tob = TopOfBook {
            bid_px: 7350.0,
            bid_sz: 1.0,
            ask_px: 7350.50,
            ask_sz: 1.0,
            mid_px: 7350.25,
            spread_bps: 0.68,
        };
        // ~147 USD -> inv_ratio ~0.59 < 0.70 -> 恢复双边正常报价
        let inv = InventoryState {
            net_size: 0.020,
            avg_entry_px: 7350.0,
            ..Default::default()
        };

        let (dec, _) = compute_quotes(
            &tob,
            &RefBasisState::default(),
            &inv,
            &rules,
            &HysteresisState::default(),
            &q_cfg,
            &i_cfg,
            QuoteMode::Normal,
            0,
        );
        assert_eq!(dec.reason, "normal_two_sided");
        assert!(matches!(dec.bid_action, SideAction::Replace(_)));
        assert!(matches!(dec.ask_action, SideAction::Replace(_)));
    }

    #[test]
    fn normal_mode_never_steps_inside_external_bbo_preventing_ladder_spiral() {
        let (q_cfg, i_cfg, rules) = test_cfgs();
        // 复现 2026-12-07 12:53:44 现场：盘口 [7265.961, 7266.859] (1.236 bps)，持空仓 -$50 (q = -0.20 -> +0.16 bps skew)
        let tob1 = TopOfBook {
            bid_px: 7265.961,
            bid_sz: 0.0749,
            ask_px: 7266.859,
            ask_sz: 0.2558,
            mid_px: 7266.410,
            spread_bps: 1.236,
        };
        let short_inv = InventoryState {
            net_size: -50.0 / 7266.410,
            avg_entry_px: 7266.410,
            ..Default::default()
        };

        let (d1, h1) = compute_quotes(
            &tob1,
            &RefBasisState::default(),
            &short_inv,
            &rules,
            &HysteresisState::default(),
            &q_cfg,
            &i_cfg,
            QuoteMode::Normal,
            0,
        );

        // 买单（减仓侧）硬钳位在外部真买一 7265.961，绝不跳到 7266.077 触发螺旋；
        // 卖单（加仓侧）按库存偏斜上移外退 > 7266.859
        match d1.bid_action {
            SideAction::Replace(qs) => {
                assert!((qs[0].price - 7265.961).abs() < 1e-9);
            }
            other => panic!("expected Replace on bid, got {:?}", other),
        }
        match d1.ask_action {
            SideAction::Replace(qs) => {
                assert!(qs[0].price > tob1.ask_px, "increasing side should retreat above ask BBO");
            }
            other => panic!("expected Replace on ask, got {:?}", other),
        }

        // 即使 8ms 抢跑机器人顶高 1 tick 到 7265.962，死区校验保持 Keep，彻底杜绝追价内卷
        let tob2 = TopOfBook {
            bid_px: 7265.962,
            ..tob1
        };
        let (d2, _) = compute_quotes(
            &tob2,
            &RefBasisState::default(),
            &short_inv,
            &rules,
            &h1,
            &q_cfg,
            &i_cfg,
            QuoteMode::Normal,
            0,
        );
        assert!(matches!(d2.bid_action, SideAction::Keep));
    }

    fn l1_px(action: &SideAction) -> f64 {
        match action {
            SideAction::Replace(qs) => qs[0].price,
            other => panic!("expected Replace, got {:?}", other),
        }
    }

    #[test]
    fn open_hour_defense_raises_min_spread_and_widens_both_sides() {
        let (q_cfg, i_cfg, rules) = test_cfgs();
        let tob = TopOfBook {
            bid_px: 7350.0,
            bid_sz: 1.0,
            ask_px: 7350.40,
            ask_sz: 1.0,
            mid_px: 7350.20,
            spread_bps: 0.544,
        };
        let defense = QuoteDefense {
            is_open_hour: true,
            ..QuoteDefense::default()
        };
        let (gated, _) = compute_quotes_with_defense(
            &tob,
            &RefBasisState::default(),
            &InventoryState::default(),
            &rules,
            &HysteresisState::default(),
            &q_cfg,
            &i_cfg,
            QuoteMode::Normal,
            &defense,
            0,
        );
        assert_eq!(gated.reason, "spread_gate_reduce_only");
        assert!(matches!(gated.bid_action, SideAction::CancelSide));
        assert!(matches!(gated.ask_action, SideAction::CancelSide));

        let wide = TopOfBook {
            bid_px: 7350.0,
            bid_sz: 1.0,
            ask_px: 7351.0,
            ask_sz: 1.0,
            mid_px: 7350.5,
            spread_bps: 1.36,
        };
        let (plain, _) = compute_quotes(
            &wide,
            &RefBasisState::default(),
            &InventoryState::default(),
            &rules,
            &HysteresisState::default(),
            &q_cfg,
            &i_cfg,
            QuoteMode::Normal,
            0,
        );
        let (defended, _) = compute_quotes_with_defense(
            &wide,
            &RefBasisState::default(),
            &InventoryState::default(),
            &rules,
            &HysteresisState::default(),
            &q_cfg,
            &i_cfg,
            QuoteMode::Normal,
            &defense,
            0,
        );
        assert!(l1_px(&defended.bid_action) < l1_px(&plain.bid_action));
        assert!(l1_px(&defended.ask_action) > l1_px(&plain.ask_action));
        assert!(l1_px(&defended.bid_action) <= wide.bid_px + 1e-9);
        assert!(l1_px(&defended.ask_action) >= wide.ask_px - 1e-9);
    }

    #[test]
    fn asym_retreat_widens_only_the_increasing_side() {
        let (q_cfg, mut i_cfg, rules) = test_cfgs();
        let tob = TopOfBook {
            bid_px: 7350.0,
            bid_sz: 1.0,
            ask_px: 7350.50,
            ask_sz: 1.0,
            mid_px: 7350.25,
            spread_bps: 0.68,
        };
        let inv = InventoryState {
            net_size: 125.0 / tob.mid_px,
            avg_entry_px: tob.mid_px,
            ..Default::default()
        };
        i_cfg.asym_retreat_max_bps = 0.0;
        let (no_asym, _) = compute_quotes(
            &tob,
            &RefBasisState::default(),
            &inv,
            &rules,
            &HysteresisState::default(),
            &q_cfg,
            &i_cfg,
            QuoteMode::Normal,
            0,
        );
        i_cfg.asym_retreat_max_bps = 0.60;
        let (with_asym, _) = compute_quotes(
            &tob,
            &RefBasisState::default(),
            &inv,
            &rules,
            &HysteresisState::default(),
            &q_cfg,
            &i_cfg,
            QuoteMode::Normal,
            0,
        );
        assert!(l1_px(&with_asym.bid_action) < l1_px(&no_asym.bid_action));
        assert!((l1_px(&with_asym.ask_action) - l1_px(&no_asym.ask_action)).abs() < 1e-9);
        assert!(l1_px(&with_asym.bid_action) <= tob.bid_px + 1e-9);
        assert!((l1_px(&with_asym.ask_action) - (tob.ask_px - rules.tick_size)).abs() < 1e-9);
    }

    #[test]
    fn basis_shift_and_residual_retreat_never_step_inside_external_bbo() {
        let (mut q_cfg, i_cfg, rules) = test_cfgs();
        q_cfg.ref_basis_skew_weight = 1.0;
        let tob = TopOfBook {
            bid_px: 7350.0,
            bid_sz: 1.0,
            ask_px: 7352.0,
            ask_sz: 1.0,
            mid_px: 7351.0,
            spread_bps: 2.72,
        };
        let rich = RefBasisState {
            ref_mid: Some(7358.0),
            raw_basis_bps: 10.0,
            ema_basis_bps: 8.0,
            residual_bps: 2.0,
            healthy: true,
        };
        let defense = QuoteDefense::default();
        let (dec, _) = compute_quotes_with_defense(
            &tob,
            &rich,
            &InventoryState::default(),
            &rules,
            &HysteresisState::default(),
            &q_cfg,
            &i_cfg,
            QuoteMode::Normal,
            &defense,
            0,
        );
        let bid = l1_px(&dec.bid_action);
        let ask = l1_px(&dec.ask_action);
        assert!(bid <= tob.bid_px + 1e-9, "bid stepped inside BBO: {bid}");
        assert!(ask >= tob.ask_px - 1e-9, "ask stepped inside BBO: {ask}");
        assert!(ask > tob.ask_px, "positive residual should retreat the ask");
    }

    #[test]
    fn pause_bid_cancels_only_that_side() {
        let (q_cfg, i_cfg, rules) = test_cfgs();
        let tob = TopOfBook {
            bid_px: 7350.0,
            bid_sz: 1.0,
            ask_px: 7350.80,
            ask_sz: 1.0,
            mid_px: 7350.40,
            spread_bps: 1.09,
        };
        let defense = QuoteDefense {
            pause_bid: true,
            ..QuoteDefense::default()
        };
        let (dec, _) = compute_quotes_with_defense(
            &tob,
            &RefBasisState::default(),
            &InventoryState::default(),
            &rules,
            &HysteresisState::default(),
            &q_cfg,
            &i_cfg,
            QuoteMode::Normal,
            &defense,
            0,
        );
        assert_eq!(dec.reason, "lighter_momentum_one_sided");
        assert!(matches!(dec.bid_action, SideAction::CancelSide));
        assert!(matches!(dec.ask_action, SideAction::Replace(_)));
        assert!(l1_px(&dec.ask_action) >= tob.ask_px - 1e-9);
    }

    #[test]
    fn spread_exit_hysteresis_and_same_tick_conservation_preserve_resting_queue_priority() {
        let (mut q_cfg, i_cfg, rules) = test_cfgs();
        q_cfg.levels_per_side = 1;
        // 1. 初始点差 0.48 bps >= 0.40 bps -> 挂单入场 (bid=7350.0, sz ≈ 0.008164)
        let tob_enter = TopOfBook {
            bid_px: 7350.0,
            bid_sz: 5.0,
            ask_px: 7350.35,
            ask_sz: 5.0,
            mid_px: 7350.175,
            spread_bps: 0.476,
        };
        let (d1, mut h1) = compute_quotes(
            &tob_enter,
            &RefBasisState::default(),
            &InventoryState::default(),
            &rules,
            &HysteresisState::default(),
            &q_cfg,
            &i_cfg,
            QuoteMode::Normal,
            0,
        );
        assert!(matches!(d1.bid_action, SideAction::Replace(_)));

        // 2. 模拟部分成交后买单剩余 $45 (~75% 量 > 40% 阈值，超出常规 15% size_hysteresis)，
        // 且外部卖一被对手压低 1 tick 使点差微缩至 0.38 bps (< 0.40 但 >= 0.40*0.55=0.22)：
        // 买单已在场且目标价同为 7350.0 -> 必须 Keep 守住队首排位，绝不撤单触发 oo: 2<->0 震荡！
        h1.last_bid_sz = Some(0.00610); // ~$44.8 剩余在场
        let tob_flicker = TopOfBook {
            bid_px: 7350.0,
            bid_sz: 5.0,
            ask_px: 7350.28,
            ask_sz: 5.0,
            mid_px: 7350.14,
            spread_bps: 0.381,
        };
        let def_resting = QuoteDefense {
            has_resting_bid: true,
            has_resting_ask: true,
            ..QuoteDefense::default()
        };
        let (d2, _) = compute_quotes_with_defense(
            &tob_flicker,
            &RefBasisState::default(),
            &InventoryState::default(),
            &rules,
            &h1,
            &q_cfg,
            &i_cfg,
            QuoteMode::Normal,
            &def_resting,
            0,
        );
        assert!(matches!(d2.bid_action, SideAction::Keep), "must preserve resting bid queue priority");
    }

    #[test]
    fn dust_is_immune_to_aging_skew_while_real_short_ages_symmetrically() {
        let (q_cfg, i_cfg, rules) = test_cfgs();
        let tob = TopOfBook {
            bid_px: 7250.0,
            bid_sz: 5.0,
            ask_px: 7251.0,
            ask_sz: 5.0,
            mid_px: 7250.5,
            spread_bps: 1.38,
        };
        let two_hours_ns = 7_200 * 1_000_000_000_u64;

        // 1. +$0.24 正向碎仓挂了 2 小时：严禁触发 +1.20 bps 多头老化偏斜（买价应保持贴顶 7250.0）
        let dust_long = InventoryState {
            net_size: 0.24 / 7250.5,
            long_held_since_ns: Some(1_000),
            ..Default::default()
        };
        let (d_dust, _) = compute_quotes(
            &tob,
            &RefBasisState::default(),
            &dust_long,
            &rules,
            &HysteresisState::default(),
            &q_cfg,
            &i_cfg,
            QuoteMode::Normal,
            two_hours_ns,
        );
        assert!((l1_px(&d_dust.bid_action) - 7250.0).abs() < 1e-6, "dust must not trigger aging skew");

        // 2. -$120 真实空头死扛 45 分钟（复现 12-08 13:28-15:13 HKT 现场）：空头老化必须显著进一步推高卖单退避价！
        let short_fresh = InventoryState {
            net_size: -120.0 / 7250.5,
            short_held_since_ns: Some(two_hours_ns),
            ..Default::default()
        };
        let short_aged = InventoryState {
            net_size: -120.0 / 7250.5,
            short_held_since_ns: Some(1_000),
            ..Default::default()
        };
        let (d_fresh, _) = compute_quotes(
            &tob,
            &RefBasisState::default(),
            &short_fresh,
            &rules,
            &HysteresisState::default(),
            &q_cfg,
            &i_cfg,
            QuoteMode::Normal,
            two_hours_ns,
        );
        let (d_aged, _) = compute_quotes(
            &tob,
            &RefBasisState::default(),
            &short_aged,
            &rules,
            &HysteresisState::default(),
            &q_cfg,
            &i_cfg,
            QuoteMode::Normal,
            two_hours_ns,
        );
        assert!(
            l1_px(&d_aged.ask_action) > l1_px(&d_fresh.ask_action),
            "aged short must push ask higher to stop adding short risk"
        );
    }

    #[test]
    fn reduce_1tick_improve_jumps_queue_for_full_lot_and_stays_immune_to_penny_bot_spiral() {
        let (mut q_cfg, i_cfg, rules) = test_cfgs();
        q_cfg.levels_per_side = 1;
        // 外部宽点差盘口 [7265.961, 7266.859] (1.236 bps)，持有整 1 档 -$60 空仓 (>= $52.5 门槛)
        let tob1 = TopOfBook {
            bid_px: 7265.961,
            bid_sz: 15.0, // ~$109k 深买盘
            ask_px: 7266.859,
            ask_sz: 15.0,
            mid_px: 7266.410,
            spread_bps: 1.236,
        };
        let short_1lot = InventoryState {
            net_size: -60.0 / 7266.410,
            avg_entry_px: 7266.410,
            ..Default::default()
        };

        let (d1, h1) = compute_quotes(
            &tob1,
            &RefBasisState::default(),
            &short_1lot,
            &rules,
            &HysteresisState::default(),
            &q_cfg,
            &i_cfg,
            QuoteMode::Normal,
            0,
        );
        // 1. 减仓买单精确只进 1 Tick 到 7265.962（抢到 $109k 买一队首），绝不多跳；加仓卖单严格 > 外部卖一
        assert!((l1_px(&d1.bid_action) - 7265.962).abs() < 1e-9);
        assert!(l1_px(&d1.ask_action) > tob1.ask_px);

        // 2. 模拟 8ms 抢跑机器人立刻顶高 1 Tick 到 7265.963：
        // 因为 7265.964 与我方在场 7265.962 仅差 2 Ticks (0.0028 bps << 0.15 bps 死区)，必须返回 Keep 拒绝追价螺旋！
        let tob_pennied = TopOfBook {
            bid_px: 7265.963,
            ..tob1
        };
        let (d2, _) = compute_quotes(
            &tob_pennied,
            &RefBasisState::default(),
            &short_1lot,
            &rules,
            &h1,
            &q_cfg,
            &i_cfg,
            QuoteMode::Normal,
            0,
        );
        assert!(
            matches!(d2.bid_action, SideAction::Keep),
            "must lock in place and never spiral-chase an 8ms penny-jumping bot"
        );
    }

    #[test]
    fn uncloseable_sub_lot_is_immune_to_aging_freeze_and_zeros_deterministically_in_two_fills() {
        let (mut q_cfg, mut i_cfg, mut rules) = test_cfgs();
        // 对齐 BULK US500-USD 主网真实 1e-8 数量步进（实盘成交如 0.00829008）
        rules.step_size = 1e-8;
        q_cfg.level_notional_usd = 140.0;
        i_cfg.hard_cap_usd = 450.0;
        i_cfg.asym_retreat_start_ratio = 0.35;

        let tob = TopOfBook {
            bid_px: 7230.000,
            bid_sz: 10.0,
            ask_px: 7230.400,
            ask_sz: 10.0,
            mid_px: 7230.200,
            spread_bps: 0.553,
        };
        let two_hours_ns = 7_200 * 1_000_000_000_u64;

        // 1. 复现 12-09 04:50–07:51 HKT 冻结 5 小时的 +$15.4 碎多仓（> $12.50 但 < $50 minNotional）：
        // 即使挂了 2 小时，也绝不可触发 15 分钟 aging_skew 把买单踢飞 $3.40；且卖侧自动挂 ($140 + $15.4) 一步翻成标准整手！
        let trapped_15_fresh = InventoryState {
            net_size: 0.002135, // ~$15.44
            long_held_since_ns: Some(two_hours_ns),
            ..Default::default()
        };
        let trapped_15_aged = InventoryState {
            net_size: 0.002135,
            long_held_since_ns: Some(1_000),
            ..Default::default()
        };
        let (d_fresh, _) = compute_quotes(
            &tob,
            &RefBasisState::default(),
            &trapped_15_fresh,
            &rules,
            &HysteresisState::default(),
            &q_cfg,
            &i_cfg,
            QuoteMode::Normal,
            two_hours_ns,
        );
        let (d_aged, _) = compute_quotes(
            &tob,
            &RefBasisState::default(),
            &trapped_15_aged,
            &rules,
            &HysteresisState::default(),
            &q_cfg,
            &i_cfg,
            QuoteMode::Normal,
            two_hours_ns,
        );
        assert!(
            (l1_px(&d_aged.bid_action) - l1_px(&d_fresh.bid_action)).abs() < 1e-9,
            "uncloseable <$50 sub-lot must be 100% immune to aging_skew freeze"
        );

        // 第 1 步卖出后：净仓从 +0.002135 翻为精确 -1 整手 (~-$140)
        let ask_sz_step1 = match &d_aged.ask_action {
            SideAction::Replace(qs) => qs[0].size,
            other => panic!("expected Replace on ask, got {:?}", other),
        };
        let net_after_step1 = trapped_15_aged.net_size - ask_sz_step1;
        assert!(
            (net_after_step1.abs() * tob.mid_px - 140.0).abs() < 0.20,
            "step 1 must flip sub-lot cleanly into ~1 full standard lot (-$140)"
        );

        // 第 2 步买入：持 -$140（处于 [$51, $238] 精确归零区间），买单不仅享 1-tick 抢队，而且成交后净仓精确 == 0！
        let inv_step2 = InventoryState {
            net_size: net_after_step1,
            ..Default::default()
        };
        let (d_step2, _) = compute_quotes(
            &tob,
            &RefBasisState::default(),
            &inv_step2,
            &rules,
            &HysteresisState::default(),
            &q_cfg,
            &i_cfg,
            QuoteMode::Normal,
            two_hours_ns,
        );
        let bid_q_step2 = match &d_step2.bid_action {
            SideAction::Replace(qs) => qs[0],
            other => panic!("expected Replace on bid, got {:?}", other),
        };
        assert!((bid_q_step2.price - (tob.bid_px + rules.tick_size)).abs() < 1e-9);
        let final_residual = inv_step2.net_size + bid_q_step2.size;
        assert!(
            final_residual.abs() < 1e-9,
            "2-step netting must converge to exact 0.00000000, got {final_residual}"
        );
    }

    #[test]
    fn naked_stranded_quote_evacuates_immediately_when_external_bbo_retreats_behind_it() {
        let (q_cfg, i_cfg, rules) = test_cfgs();
        // 复现开盘外部买一闪撤 $0.07 (0.097 bps < 0.15 bps 价格死区，但 > 0.065 bps 裸露上限)：
        // 旧买单 7233.393 孤立裸露在外部买一 7233.323 内侧 70 ticks，必须立即豁免死区撤回 7233.323！
        let tob1 = TopOfBook {
            bid_px: 7233.393,
            bid_sz: 5.0,
            ask_px: 7234.000,
            ask_sz: 5.0,
            mid_px: 7233.6965,
            spread_bps: 0.839,
        };
        let (_, h1) = compute_quotes(
            &tob1,
            &RefBasisState::default(),
            &InventoryState::default(),
            &rules,
            &HysteresisState::default(),
            &q_cfg,
            &i_cfg,
            QuoteMode::Normal,
            0,
        );

        let tob_evaporated = TopOfBook {
            bid_px: 7233.323,
            bid_sz: 5.0,
            ask_px: 7233.750,
            ask_sz: 5.0,
            mid_px: 7233.5365,
            spread_bps: 0.590,
        };
        let (d_evac, _) = compute_quotes(
            &tob_evaporated,
            &RefBasisState::default(),
            &InventoryState::default(),
            &rules,
            &h1,
            &q_cfg,
            &i_cfg,
            QuoteMode::Normal,
            0,
        );
        assert!(
            (l1_px(&d_evac.bid_action) - 7233.323).abs() < 1e-9,
            "naked stranded bid (0.097 bps < 0.15 bps hyst) must immediately retreat back to external BBO"
        );
    }

    #[test]
    fn open_and_close_hour_reduce_only_blocks_entries_while_preserving_exits() {
        let (mut q_cfg, i_cfg, rules) = test_cfgs();
        q_cfg.open_close_reduce_only = true;
        let tob = TopOfBook {
            bid_px: 7350.0,
            bid_sz: 5.0,
            ask_px: 7350.80,
            ask_sz: 5.0,
            mid_px: 7350.40,
            spread_bps: 1.09,
        };

        // 1. 空仓进入美股开盘首小时或尾盘 -> 双边暂停不开新仓
        for defense in [
            QuoteDefense {
                is_open_hour: true,
                ..QuoteDefense::default()
            },
            QuoteDefense {
                is_close_hour: true,
                ..QuoteDefense::default()
            },
        ] {
            let (dec_flat, _) = compute_quotes_with_defense(
                &tob,
                &RefBasisState::default(),
                &InventoryState::default(),
                &rules,
                &HysteresisState::default(),
                &q_cfg,
                &i_cfg,
                QuoteMode::Normal,
                &defense,
                0,
            );
            assert_eq!(dec_flat.reason, "open_close_reduce_only");
            assert!(matches!(dec_flat.bid_action, SideAction::CancelSide));
            assert!(matches!(dec_flat.ask_action, SideAction::CancelSide));

            // 2. 持有多头整仓（$140）进入高毒时段 -> 禁止买单加仓，但卖单减仓正常放行且保留 1-Tick 抢队首！
            let long_inv = InventoryState {
                net_size: 140.0 / tob.mid_px,
                avg_entry_px: tob.mid_px,
                ..Default::default()
            };
            let (dec_long, _) = compute_quotes_with_defense(
                &tob,
                &RefBasisState::default(),
                &long_inv,
                &rules,
                &HysteresisState::default(),
                &q_cfg,
                &i_cfg,
                QuoteMode::Normal,
                &defense,
                0,
            );
            assert_eq!(dec_long.reason, "open_close_reduce_only");
            assert!(matches!(dec_long.bid_action, SideAction::CancelSide));
            match &dec_long.ask_action {
                SideAction::Replace(qs) => {
                    assert!(qs[0].reduce_only);
                    assert!((qs[0].price - (tob.ask_px - rules.tick_size)).abs() < 1e-9);
                }
                other => panic!("expected reduce-only Replace on ask, got {:?}", other),
            }
        }
    }
}
