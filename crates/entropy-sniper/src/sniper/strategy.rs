use crate::sniper::{evaluate_us_equity_session, LiveSniperConfig, SessionGate};
use chrono::{DateTime, TimeZone, Utc};
use core_signals::Side;
use std::collections::{HashMap, VecDeque};

const PX_KEY_SCALE: f64 = 1e8;

#[inline]
pub fn px_to_key(px: f64) -> i64 {
    (px * PX_KEY_SCALE).round() as i64
}

/// 严格因果的连续时间阶跃函数（càdlàg）带符号窗口收益率追踪器。
/// 修复旧 `VolTracker` 在 >1s 静默期后首帧突破返回 0.0 bps、以及丢弃正负方向的重大缺陷：
/// - 保留最多 1 个 `ts <= now - window_ms` 的最近历史状态锚点（代表 `t - window` 时刻仍在盘口生效的公允价）；
/// - 若该锚点距今超过 `max_anchor_age_ms`（如断流重连 > 10s），自动失效归零，绝不用跨断流旧价误触发；
/// - 同时计算相对于窗口锚点的带符号收益率，使上涨突破只触发买单、下跌突破只触发卖单。
#[derive(Debug, Clone)]
pub struct SignedReturnTracker {
    window_ms: u64,
    max_anchor_age_ms: u64,
    samples: VecDeque<(u64, f64)>,
}

impl SignedReturnTracker {
    pub fn new(window_ms: u64, max_anchor_age_ms: u64) -> Self {
        Self {
            window_ms,
            max_anchor_age_ms: max_anchor_age_ms.max(window_ms + 1_000),
            samples: VecDeque::with_capacity(256),
        }
    }

    pub fn clear(&mut self) {
        self.samples.clear();
    }

    /// 喂入 `(ts_ms, fair_px)`，返回相对于 `t - window_ms` 生效公允价的带符号收益率（bps）
    pub fn update(&mut self, ts_ms: u64, fair_px: f64) -> f64 {
        if !fair_px.is_finite() || fair_px <= 0.0 {
            return 0.0;
        }
        // 若与上一帧间隔超过 max_anchor_age_ms（如 WS 断流重连），清空陈旧历史
        if let Some(&(last_ts, _)) = self.samples.back() {
            if ts_ms.saturating_sub(last_ts) > self.max_anchor_age_ms {
                self.samples.clear();
            } else if ts_ms < last_ts {
                return 0.0;
            }
        }

        if let Some(back) = self.samples.back_mut() {
            if back.0 == ts_ms {
                back.1 = fair_px;
            } else {
                self.samples.push_back((ts_ms, fair_px));
            }
        } else {
            self.samples.push_back((ts_ms, fair_px));
        }

        // 保留 1 个 <= cutoff 的锚点，确保静默期后首帧跳变也能精确测出 1s 突破幅度
        let cutoff = ts_ms.saturating_sub(self.window_ms);
        while self.samples.len() >= 2 {
            let second_ts = self.samples[1].0;
            if second_ts <= cutoff {
                self.samples.pop_front();
            } else {
                break;
            }
        }

        let Some(&(anchor_ts, anchor_px)) = self.samples.front() else {
            return 0.0;
        };
        if anchor_px <= 0.0 || anchor_ts == ts_ms {
            return 0.0;
        }
        // 必须至少积累一定时间跨度或已有 <= cutoff 锚点；若刚启动 < 100ms 内的首两帧抖动，仍可真实反映毫秒级突跳
        if ts_ms.saturating_sub(anchor_ts) > self.max_anchor_age_ms {
            return 0.0;
        }
        ((fair_px - anchor_px) / anchor_px) * 10_000.0
    }
}

/// 180 秒时间衰减 EMA 常驻基差剥离器（预热 60 秒）
/// `raw_basis_bps = ((lighter_mid - ent_mid) / lighter_mid) * 10_000.0`
#[derive(Debug, Clone)]
pub struct EmaBasisTracker {
    tau_secs: f64,
    warmup_ms: u64,
    first_ts_ms: Option<u64>,
    last_ts_ms: Option<u64>,
    ema_bps: Option<f64>,
}

#[derive(Debug, Clone, Copy, Default)]
pub struct BasisSnapshot {
    pub raw_basis_bps: f64,
    pub ema_basis_bps: f64,
    /// 剥离常驻基差后的 Entropy 等效公允价：`lighter_mid * (1.0 - ema_basis_bps / 10_000.0)`
    pub basis_adjusted_fair_px: f64,
    pub warmed_up: bool,
}

impl EmaBasisTracker {
    pub fn new(tau_secs: f64, warmup_secs: u64) -> Self {
        Self {
            tau_secs: tau_secs.max(5.0),
            warmup_ms: warmup_secs.saturating_mul(1_000),
            first_ts_ms: None,
            last_ts_ms: None,
            ema_bps: None,
        }
    }

    pub fn reset(&mut self) {
        self.first_ts_ms = None;
        self.last_ts_ms = None;
        self.ema_bps = None;
    }

    pub fn update(&mut self, ts_ms: u64, lighter_mid: f64, ent_mid: f64) -> BasisSnapshot {
        if !lighter_mid.is_finite()
            || lighter_mid <= 0.0
            || !ent_mid.is_finite()
            || ent_mid <= 0.0
        {
            return BasisSnapshot::default();
        }
        // 若超过 max(180s, 3 * warmup) 无任何双所行情更新（如长断流跨时段重连），重置预热防止隔夜跳空污染 EMA；
        // 严禁设为 30s，否则美股午盘 35s 静默期后首笔突破会误触发重新 60s 预热致盲！
        let max_gap_ms = ((self.tau_secs * 1_000.0) as u64).max(self.warmup_ms * 3);
        if let Some(prev_ts) = self.last_ts_ms {
            if ts_ms.saturating_sub(prev_ts) > max_gap_ms {
                self.reset();
            }
        }

        let raw_basis_bps = ((lighter_mid - ent_mid) / lighter_mid) * 10_000.0;
        let first = *self.first_ts_ms.get_or_insert(ts_ms);
        let ema = match (self.ema_bps, self.last_ts_ms) {
            (Some(prev), Some(prev_ts)) if ts_ms >= prev_ts => {
                let dt_secs = (ts_ms - prev_ts) as f64 / 1_000.0;
                let alpha = 1.0 - (-dt_secs / self.tau_secs).exp();
                prev + alpha * (raw_basis_bps - prev)
            }
            (Some(prev), _) => prev,
            _ => raw_basis_bps,
        };
        self.ema_bps = Some(ema);
        self.last_ts_ms = Some(ts_ms);

        let warmed_up = ts_ms.saturating_sub(first) >= self.warmup_ms;
        let basis_adjusted_fair_px = lighter_mid * (1.0 - ema / 10_000.0);
        BasisSnapshot {
            raw_basis_bps,
            ema_basis_bps: ema,
            basis_adjusted_fair_px,
            warmed_up,
        }
    }
}

#[derive(Debug, Clone, Copy, Default)]
pub struct VenueBbo {
    pub bid_px: f64,
    pub bid_sz: f64,
    pub ask_px: f64,
    pub ask_sz: f64,
    pub ts_ms: u64,
}

impl VenueBbo {
    pub fn is_valid(&self) -> bool {
        self.bid_px.is_finite()
            && self.ask_px.is_finite()
            && self.bid_px > 0.0
            && self.ask_px > self.bid_px
            && self.ts_ms > 0
    }

    pub fn mid_px(&self) -> f64 {
        0.5 * (self.bid_px + self.ask_px)
    }
}

/// 策略触发输出的狙击意图
#[derive(Debug, Clone)]
pub struct SnipeIntent {
    pub ts_ms: u64,
    pub entropy_coin: String,
    pub lighter_symbol: String,
    /// Entropy Taker 狙击方向（Buy = 吃 Entropy 滞后卖一，随后在 Lighter 卖一 IOC 对冲）
    pub ent_side: Side,
    pub ent_trigger_px: f64,
    pub ent_ioc_limit_px: f64,
    pub target_size: f64,
    pub notional_usd: f64,
    pub lighter_mid: f64,
    /// 对冲腿真实对手盘一价（买 Entropy 对冲看 Lighter `bid_px`，卖 Entropy 对冲看 Lighter `ask_px`）
    pub lighter_hedge_touch_px: f64,
    pub ema_basis_bps: f64,
    pub res_edge_bps: f64,
    /// 剥离基差后的真实对冲盘口可执行触价边际（买看 Lighter bid，卖看 Lighter ask）
    pub exec_touch_edge_bps: f64,
    pub signed_ret_1s_bps: f64,
    pub ent_bbo_age_ms: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RejectReason {
    GrowthModeDisabled,
    DailyLossCircuitBreaker,
    UnhedgedExposureActive,
    SessionBlocked(SessionGate),
    MissingOrInvalidBbo,
    EntropyBboStale,
    LighterBboStale,
    BasisWarmingUp,
    InsufficientMomentum,
    InsufficientResidualEdge,
    InsufficientExecutableTouchEdge,
    InsufficientTopLiquidity,
    SamePriceDeduplicated,
    CooldownActive,
    SymbolInventoryCap,
    TotalGrossExposureCap,
}

#[derive(Debug, Clone)]
struct SymbolStrategyState {
    lighter_symbol: String,
    ent_bbo: VenueBbo,
    lt_bbo: VenueBbo,
    basis: EmaBasisTracker,
    ret_1s: SignedReturnTracker,
    latest_ret_1s_bps: f64,
    last_buy_ts_ms: u64,
    last_sell_ts_ms: u64,
    /// 单价位去重锁：同一滞后盘口价格仅允许狙击 1 次，直到 Entropy 该侧顶档价格变动才解锁
    locked_ent_ask_key: Option<i64>,
    locked_ent_bid_key: Option<i64>,
    growth_mode_enabled: bool,
    /// Entropy 腿已成交净仓（张数，正=多 Entropy / 空 Lighter）
    ent_net_units: f64,
    /// Lighter 对冲腿已成交净仓（张数，正常完全对冲时 `ent_net_units + lt_net_units == 0`）
    lt_net_units: f64,
    /// 启动对账参考价格（尚未收到首帧 WS BBO 前也能准确核算既有未对冲敞口 USD）
    bootstrap_ref_px: f64,
}

/// 全局多标的策略与风控状态机（纯内存无 IO，方便确定性回放与单测）
pub struct SniperStrategyEngine {
    cfg: LiveSniperConfig,
    symbols: HashMap<String, SymbolStrategyState>,
    realized_daily_pnl_usd: f64,
    daily_halted: bool,
}

impl SniperStrategyEngine {
    pub fn new(cfg: LiveSniperConfig) -> Self {
        let mut symbols = HashMap::new();
        for pair in &cfg.pairs {
            symbols.insert(
                pair.entropy_coin.clone(),
                SymbolStrategyState {
                    lighter_symbol: pair.lighter_symbol.clone(),
                    ent_bbo: VenueBbo::default(),
                    lt_bbo: VenueBbo::default(),
                    basis: EmaBasisTracker::new(cfg.basis_ema_secs, cfg.basis_warmup_secs),
                    ret_1s: SignedReturnTracker::new(1_000, 10_000),
                    latest_ret_1s_bps: 0.0,
                    last_buy_ts_ms: 0,
                    last_sell_ts_ms: 0,
                    locked_ent_ask_key: None,
                    locked_ent_bid_key: None,
                    // 默认 false，必须由启动拉取 meta(dex="io") 显式确认 growthMode 开启后才放行！
                    growth_mode_enabled: false,
                    ent_net_units: 0.0,
                    lt_net_units: 0.0,
                    bootstrap_ref_px: 0.0,
                },
            );
        }
        Self {
            cfg,
            symbols,
            realized_daily_pnl_usd: 0.0,
            daily_halted: false,
        }
    }

    pub fn set_growth_mode(&mut self, entropy_coin: &str, enabled: bool) {
        if let Some(st) = self.symbols.get_mut(entropy_coin) {
            st.growth_mode_enabled = enabled;
        }
    }

    pub fn is_growth_mode_enabled(&self, entropy_coin: &str) -> bool {
        self.symbols
            .get(entropy_coin)
            .map(|s| s.growth_mode_enabled)
            .unwrap_or(false)
    }

    pub fn record_realized_pnl(&mut self, pnl_delta_usd: f64) {
        if pnl_delta_usd.is_finite() {
            self.realized_daily_pnl_usd += pnl_delta_usd;
            if self.realized_daily_pnl_usd <= -self.cfg.daily_loss_limit_usd {
                self.daily_halted = true;
            }
        }
    }

    pub fn realized_daily_pnl_usd(&self) -> f64 {
        self.realized_daily_pnl_usd
    }

    pub fn is_daily_halted(&self) -> bool {
        self.daily_halted
    }

    /// 记录双腿真实成交库存（`ent_signed_units`: Buy 为正、Sell 为负；`lt_signed_units`: Buy 为正、Sell 为负）
    pub fn record_leg_fills(
        &mut self,
        entropy_coin: &str,
        ent_signed_units: f64,
        lt_signed_units: f64,
    ) {
        if let Some(st) = self.symbols.get_mut(entropy_coin) {
            st.ent_net_units += ent_signed_units;
            st.lt_net_units += lt_signed_units;
        }
    }

    /// 用双所权威账户快照覆盖对齐某标的当前真实净仓（用于启动期恢复或异常对账）
    pub fn set_authoritative_positions(
        &mut self,
        entropy_coin: &str,
        ent_signed_units: f64,
        lt_signed_units: f64,
        ref_px: f64,
    ) {
        if let Some(st) = self.symbols.get_mut(entropy_coin) {
            st.ent_net_units = ent_signed_units;
            st.lt_net_units = lt_signed_units;
            if ref_px.is_finite() && ref_px > 0.0 {
                st.bootstrap_ref_px = ref_px;
            }
        }
    }

    pub fn symbol_positions(&self, entropy_coin: &str) -> Option<(f64, f64)> {
        self.symbols
            .get(entropy_coin)
            .map(|s| (s.ent_net_units, s.lt_net_units))
    }

    pub fn total_unhedged_usd(&self) -> f64 {
        self.symbols
            .values()
            .map(|s| {
                let px = if s.lt_bbo.is_valid() {
                    s.lt_bbo.mid_px()
                } else if s.ent_bbo.is_valid() {
                    s.ent_bbo.mid_px()
                } else {
                    s.bootstrap_ref_px
                };
                (s.ent_net_units + s.lt_net_units).abs() * px
            })
            .sum()
    }

    pub fn total_gross_hedged_usd(&self) -> f64 {
        self.symbols
            .values()
            .map(|s| {
                let px = if s.lt_bbo.is_valid() {
                    s.lt_bbo.mid_px()
                } else if s.ent_bbo.is_valid() {
                    s.ent_bbo.mid_px()
                } else {
                    s.bootstrap_ref_px
                };
                s.ent_net_units.abs() * px
            })
            .sum()
    }

        // 仅更新双所盘口、EMA 与 1s 收益率状态（用于阻塞下单返回后快速排空积压 WS 帧而不误触发陈旧信号）
    pub fn ingest_lighter_bbo_passive(&mut self, entropy_coin: &str, bbo: VenueBbo) {
        let Some(st) = self.symbols.get_mut(entropy_coin) else {
            return;
        };
        if !bbo.is_valid() {
            return;
        }
        st.lt_bbo = bbo;
        let lt_mid = bbo.mid_px();
        st.latest_ret_1s_bps = st.ret_1s.update(bbo.ts_ms, lt_mid);
        if st.ent_bbo.is_valid() {
            let _ = st.basis.update(bbo.ts_ms, lt_mid, st.ent_bbo.mid_px());
        }
    }

    /// 更新 Entropy BBO：若挂单价已变化则自动解除对应方向的单价位去重锁
    pub fn on_entropy_bbo(&mut self, entropy_coin: &str, bbo: VenueBbo) {
        let Some(st) = self.symbols.get_mut(entropy_coin) else {
            return;
        };
        if !bbo.is_valid() {
            return;
        }
        let ask_k = px_to_key(bbo.ask_px);
        let bid_k = px_to_key(bbo.bid_px);
        if st.locked_ent_ask_key.is_some() && st.locked_ent_ask_key != Some(ask_k) {
            st.locked_ent_ask_key = None;
        }
        if st.locked_ent_bid_key.is_some() && st.locked_ent_bid_key != Some(bid_k) {
            st.locked_ent_bid_key = None;
        }
        st.ent_bbo = bbo;
        if st.lt_bbo.is_valid() {
            let ts = bbo.ts_ms.max(st.lt_bbo.ts_ms);
            let _ = st.basis.update(ts, st.lt_bbo.mid_px(), bbo.mid_px());
        }
    }

    /// 更新 Lighter BBO 并评估是否触发 Taker 狙击意图
    pub fn on_lighter_bbo(
        &mut self,
        entropy_coin: &str,
        bbo: VenueBbo,
    ) -> std::result::Result<SnipeIntent, RejectReason> {
        if self.daily_halted {
            return Err(RejectReason::DailyLossCircuitBreaker);
        }
        if self.total_unhedged_usd() > self.cfg.max_unhedged_usd {
            return Err(RejectReason::UnhedgedExposureActive);
        }

        let now_utc: DateTime<Utc> = Utc
            .timestamp_millis_opt(bbo.ts_ms as i64)
            .single()
            .unwrap_or_else(Utc::now);
        let session = evaluate_us_equity_session(
            now_utc,
            self.cfg.rth_only,
            self.cfg.moc_halt_before_close_mins,
            self.cfg.moc_halt_after_close_mins,
        );
        // 即使在非交易时段，仍推进 EMA 与收益率状态，但在发单前拦截
        let total_gross_before = self.total_gross_hedged_usd();

        let Some(st) = self.symbols.get_mut(entropy_coin) else {
            return Err(RejectReason::MissingOrInvalidBbo);
        };
        if !bbo.is_valid() {
            return Err(RejectReason::MissingOrInvalidBbo);
        }

        st.lt_bbo = bbo;
        let lt_mid = bbo.mid_px();
        st.latest_ret_1s_bps = st.ret_1s.update(bbo.ts_ms, lt_mid);

        if !st.ent_bbo.is_valid() {
            return Err(RejectReason::MissingOrInvalidBbo);
        }
        let basis_snap = st.basis.update(bbo.ts_ms, lt_mid, st.ent_bbo.mid_px());

        if !st.growth_mode_enabled {
            return Err(RejectReason::GrowthModeDisabled);
        }
        if session != SessionGate::Open {
            return Err(RejectReason::SessionBlocked(session));
        }

        let ent_age_ms = bbo.ts_ms.saturating_sub(st.ent_bbo.ts_ms);
        if ent_age_ms > self.cfg.max_ent_bbo_age_ms {
            return Err(RejectReason::EntropyBboStale);
        }
        if !basis_snap.warmed_up || basis_snap.basis_adjusted_fair_px <= 0.0 {
            return Err(RejectReason::BasisWarmingUp);
        }

        let adj_fair = basis_snap.basis_adjusted_fair_px;
        let basis_mult = 1.0 - basis_snap.ema_basis_bps / 10_000.0;
        let adj_lt_bid = (bbo.bid_px * basis_mult).max(1e-9);
        let adj_lt_ask = (bbo.ask_px * basis_mult).max(1e-9);
        let ret_1s = st.latest_ret_1s_bps;

        // 1) 中枢残差边际（bps）
        let res_buy_edge_bps = ((adj_fair - st.ent_bbo.ask_px) / adj_fair) * 10_000.0;
        let res_sell_edge_bps = ((st.ent_bbo.bid_px - adj_fair) / adj_fair) * 10_000.0;
        // 2) 剥离基差后的真实跨所对冲盘口可执行触价边际（扣除 Lighter 自身半点差！根治 MU 宽点差伪信号与 NVDA Sell 318x 虚发）
        let exec_buy_edge_bps = ((adj_lt_bid - st.ent_bbo.ask_px) / adj_lt_bid) * 10_000.0;
        let exec_sell_edge_bps = ((st.ent_bbo.bid_px - adj_lt_ask) / adj_lt_ask) * 10_000.0;

        // 决定候选方向：严格要求顺向 1s 收益率 + 中枢残差达标 + 对冲真实触价边际达标 + 顶档挂单厚度 >= $25
        let candidate = if ret_1s >= self.cfg.min_signed_ret_1s_bps {
            if res_buy_edge_bps < self.cfg.min_res_edge_bps {
                return Err(RejectReason::InsufficientResidualEdge);
            }
            if exec_buy_edge_bps < self.cfg.min_exec_touch_edge_bps {
                return Err(RejectReason::InsufficientExecutableTouchEdge);
            }
            if st.ent_bbo.ask_sz > 0.0
                && st.ent_bbo.ask_sz * st.ent_bbo.ask_px < self.cfg.min_ent_touch_notional_usd
            {
                return Err(RejectReason::InsufficientTopLiquidity);
            }
            Some((
                Side::Buy,
                st.ent_bbo.ask_px,
                bbo.bid_px,
                res_buy_edge_bps,
                exec_buy_edge_bps,
            ))
        } else if ret_1s <= -self.cfg.min_signed_ret_1s_bps {
            if res_sell_edge_bps < self.cfg.min_res_edge_bps {
                return Err(RejectReason::InsufficientResidualEdge);
            }
            if exec_sell_edge_bps < self.cfg.min_exec_touch_edge_bps {
                return Err(RejectReason::InsufficientExecutableTouchEdge);
            }
            if st.ent_bbo.bid_sz > 0.0
                && st.ent_bbo.bid_sz * st.ent_bbo.bid_px < self.cfg.min_ent_touch_notional_usd
            {
                return Err(RejectReason::InsufficientTopLiquidity);
            }
            Some((
                Side::Sell,
                st.ent_bbo.bid_px,
                bbo.ask_px,
                res_sell_edge_bps,
                exec_sell_edge_bps,
            ))
        } else {
            None
        };

        let Some((side, trigger_px, hedge_touch_px, res_edge_bps, exec_touch_edge_bps)) = candidate
        else {
            return Err(RejectReason::InsufficientMomentum);
        };

        // 单价位去重锁与冷却检查
        let trigger_key = px_to_key(trigger_px);
        match side {
            Side::Buy => {
                if st.locked_ent_ask_key == Some(trigger_key) {
                    return Err(RejectReason::SamePriceDeduplicated);
                }
                if st.last_buy_ts_ms > 0 && bbo.ts_ms < st.last_buy_ts_ms + self.cfg.cooldown_ms {
                    return Err(RejectReason::CooldownActive);
                }
            }
            Side::Sell => {
                if st.locked_ent_bid_key == Some(trigger_key) {
                    return Err(RejectReason::SamePriceDeduplicated);
                }
                if st.last_sell_ts_ms > 0 && bbo.ts_ms < st.last_sell_ts_ms + self.cfg.cooldown_ms {
                    return Err(RejectReason::CooldownActive);
                }
            }
        }

        // 名义额与单边库存上限检查（防止 v2 观测到的单边多头无限累积）
        let notional_usd = self
            .cfg
            .order_notional_usd
            .min(self.cfg.max_single_order_usd);
        let target_size = notional_usd / trigger_px;
        let signed_delta = match side {
            Side::Buy => target_size,
            Side::Sell => -target_size,
        };
        let projected_sym_net_usd = (st.ent_net_units + signed_delta).abs() * lt_mid;
        if projected_sym_net_usd > self.cfg.max_symbol_net_usd {
            return Err(RejectReason::SymbolInventoryCap);
        }
        let current_sym_gross = st.ent_net_units.abs() * lt_mid;
        let projected_total_gross =
            total_gross_before - current_sym_gross + projected_sym_net_usd;
        if projected_total_gross > self.cfg.max_total_gross_usd {
            return Err(RejectReason::TotalGrossExposureCap);
        }

        // 通过全部门控：上锁并按富余边际动态分配吃单保护滑点（修复 NVDA $0.01 Tick = 0.76 bps 下固定 0.5 bps 被取整为 0 Tick 的问题）
        let min_slip = self.cfg.ent_ioc_slip_bps.max(0.0);
        let max_slip = self.cfg.max_ent_ioc_slip_bps.max(min_slip);
        let surplus_edge_bps = (exec_touch_edge_bps - self.cfg.min_exec_touch_edge_bps).max(0.0);
        let dyn_slip_bps = (min_slip + surplus_edge_bps).clamp(min_slip, max_slip);
        let slip_mult = dyn_slip_bps / 10_000.0;
        let ent_ioc_limit_px = match side {
            Side::Buy => {
                st.locked_ent_ask_key = Some(trigger_key);
                st.last_buy_ts_ms = bbo.ts_ms;
                trigger_px * (1.0 + slip_mult)
            }
            Side::Sell => {
                st.locked_ent_bid_key = Some(trigger_key);
                st.last_sell_ts_ms = bbo.ts_ms;
                trigger_px * (1.0 - slip_mult)
            }
        };

        Ok(SnipeIntent {
            ts_ms: bbo.ts_ms,
            entropy_coin: entropy_coin.to_string(),
            lighter_symbol: st.lighter_symbol.clone(),
            ent_side: side,
            ent_trigger_px: trigger_px,
            ent_ioc_limit_px,
            target_size,
            notional_usd,
            lighter_mid: lt_mid,
            lighter_hedge_touch_px: hedge_touch_px,
            ema_basis_bps: basis_snap.ema_basis_bps,
            res_edge_bps,
            exec_touch_edge_bps,
            signed_ret_1s_bps: ret_1s,
            ent_bbo_age_ms: ent_age_ms,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn mk_bbo(ts_ms: u64, bid: f64, ask: f64) -> VenueBbo {
        VenueBbo {
            bid_px: bid,
            bid_sz: 10.0,
            ask_px: ask,
            ask_sz: 10.0,
            ts_ms,
        }
    }

    #[test]
    fn signed_return_tracker_preserves_anchor_across_quiet_gap() {
        let mut tr = SignedReturnTracker::new(1_000, 10_000);
        assert_eq!(tr.update(1_000, 100.0), 0.0);
        // 静默 2.5s 后第一帧突跳 +8 bps：旧 VolTracker 会误算为 0.0 bps，新实现必须精准捕获 +8.0 bps
        let ret = tr.update(3_500, 100.08);
        assert!((ret - 8.0).abs() < 1e-6, "got {ret}");

        // 下跌突破返回负值
        let mut tr_dn = SignedReturnTracker::new(1_000, 10_000);
        tr_dn.update(1_000, 100.0);
        let ret_dn = tr_dn.update(2_200, 99.94);
        assert!((ret_dn - (-6.0)).abs() < 1e-6, "got {ret_dn}");
    }

    #[test]
    fn v2_ema_basis_strips_static_7bps_premium_and_locks_same_price() {
        let mut cfg = LiveSniperConfig::default();
        cfg.rth_only = false; // 单测独立于固定 UTC 时钟测试核心信号数学
        cfg.moc_halt_before_close_mins = 0;
        cfg.moc_halt_after_close_mins = 0;
        cfg.order_notional_usd = 60.0;
        cfg.max_symbol_net_usd = 100.0; // 允许 1 笔 $60，阻断第 2 笔同向累加至 $120

        let mut eng = SniperStrategyEngine::new(cfg);
        eng.set_growth_mode("io:NVDA", true);

        // 模拟 v1 排雷发现的静态基差：Entropy mid = 100.00 (99.975 / 100.025, 5 bps spread)
        // Lighter mid = 100.075 (+7.5 bps 静态升水)。未剥离基差时 raw_buy_edge = +5.0 bps，剥离后应为 -2.5 bps！
        let t0 = 1_700_000_000_000_u64;
        eng.on_entropy_bbo("io:NVDA", mk_bbo(t0, 99.975, 100.025));
        assert_eq!(
            eng.on_lighter_bbo("io:NVDA", mk_bbo(t0, 100.065, 100.085))
                .unwrap_err(),
            RejectReason::BasisWarmingUp
        );

        // 推进 61s 完成 EMA 预热，常驻基差锁定在 ~+7.5 bps
        let t_warm = t0 + 61_000;
        eng.on_entropy_bbo("io:NVDA", mk_bbo(t_warm, 99.975, 100.025));
        let _ = eng.on_lighter_bbo("io:NVDA", mk_bbo(t_warm, 100.065, 100.085));

        // 若 Lighter 仅微涨 +4.5 bps（残差仅 +2.0 bps < 6.0 bps），必须拒绝！
        let t_small = t_warm + 500;
        assert_eq!(
            eng.on_lighter_bbo("io:NVDA", mk_bbo(t_small, 100.110, 100.130))
                .unwrap_err(),
            RejectReason::InsufficientResidualEdge
        );

        // Lighter 在 1s 内真实拉升 +9.5 bps -> mid = 100.170，剥离 +7.5 bps 基差后 adj_fair ≈ 100.095，
        // 相对滞后 ent_ask (100.025) 残差 edge ≈ +7.0 bps >= 6.0 bps -> 触发做多狙击！
        let t_jump = t_warm + 800;
        let intent = eng
            .on_lighter_bbo("io:NVDA", mk_bbo(t_jump, 100.160, 100.180))
            .expect("should fire BUY snipe");
        assert_eq!(intent.ent_side, Side::Buy);
        assert!(intent.res_edge_bps >= 6.0);
        assert!(intent.signed_ret_1s_bps >= 4.0);

        // 过了 cooldown (2.5s) 但 Entropy 卖一仍停在 100.025 -> 单价位去重锁必须拦截重复触发！
        // 先在 t_dup - 1200ms 回落至 100.110 作为 1s 前锚点，再拉升至 100.180 (+7 bps 动量)
        let t_dup = t_jump + 2_500;
        let _ = eng.on_lighter_bbo("io:NVDA", mk_bbo(t_dup - 1_200, 100.100, 100.120));
        assert_eq!(
            eng.on_lighter_bbo("io:NVDA", mk_bbo(t_dup, 100.170, 100.190))
                .unwrap_err(),
            RejectReason::SamePriceDeduplicated
        );

        // 记录第 1 笔双腿成交 (+0.6 张 Entropy, -0.6 张 Lighter)，刷新 Entropy BBO 解锁单价位锁，
        // 再次同向触发应被单标的净仓上限 ($100) 拦截！
        eng.record_leg_fills("io:NVDA", intent.target_size, -intent.target_size);
        let t_cap = t_dup + 2_500;
        eng.on_entropy_bbo("io:NVDA", mk_bbo(t_cap, 99.980, 100.030));
        let _ = eng.on_lighter_bbo("io:NVDA", mk_bbo(t_cap - 1_200, 100.080, 100.100));
        assert_eq!(
            eng.on_lighter_bbo("io:NVDA", mk_bbo(t_cap, 100.180, 100.200))
                .unwrap_err(),
            RejectReason::SymbolInventoryCap
        );
    }

    #[test]
    fn blocks_wide_lighter_spread_false_edge_thin_dust_and_startup_unhedged_inventory() {
        let mut cfg = LiveSniperConfig::default();
        cfg.rth_only = false;
        cfg.moc_halt_before_close_mins = 0;
        cfg.moc_halt_after_close_mins = 0;

        let mut eng = SniperStrategyEngine::new(cfg);
        eng.set_growth_mode("io:MU", true);
        eng.set_growth_mode("io:NVDA", true);

        let t0 = 1_700_000_000_000_u64;
        eng.on_entropy_bbo("io:MU", mk_bbo(t0, 678.00, 678.46));
        let _ = eng.on_lighter_bbo("io:MU", mk_bbo(t0, 678.10, 678.36));
        let t_warm = t0 + 61_000;
        eng.on_entropy_bbo("io:MU", mk_bbo(t_warm, 678.00, 678.46));
        let _ = eng.on_lighter_bbo("io:MU", mk_bbo(t_warm, 678.10, 678.36));

        // 1. 复现昨晚 22:50:12 MU 伪信号：Lighter 卖一跳高拉动 mid 产生 >6.0 bps 中枢残差，
        // 但真实对冲买一仅 678.65（较 ent_ask 678.46 仅 +2.80 bps < 4.8 bps 费后门槛）-> 必须拦截！
        let t_fake = t_warm + 500;
        assert_eq!(
            eng.on_lighter_bbo("io:MU", mk_bbo(t_fake, 678.65, 679.25))
                .unwrap_err(),
            RejectReason::InsufficientExecutableTouchEdge
        );

        // 2. 顶档只有 $12 残渣挂单 (< $25 min_ent_touch_notional_usd) -> 必须拦截防触发 <$10 Lighter 拒单！
        let t_thin = t_fake + 2_500;
        eng.on_entropy_bbo(
            "io:MU",
            VenueBbo {
                bid_px: 678.00,
                bid_sz: 5.0,
                ask_px: 678.46,
                ask_sz: 0.015, // ~$10.17 < $25
                ts_ms: t_thin,
            },
        );
        let _ = eng.on_lighter_bbo("io:MU", mk_bbo(t_thin - 1_100, 678.10, 678.36));
        assert_eq!(
            eng.on_lighter_bbo("io:MU", mk_bbo(t_thin, 679.00, 679.20))
                .unwrap_err(),
            RejectReason::InsufficientTopLiquidity
        );

        // 3. 启动对账发现 +1.516 io:NVDA 裸多仓 (~$195 > $25 max_unhedged_usd) -> 即使尚未收到 WS 行情也立即锁死新开仓！
        eng.set_authoritative_positions("io:NVDA", 1.516, 0.0, 128.81);
        assert!(eng.total_unhedged_usd() > 190.0);
        assert_eq!(
            eng.on_lighter_bbo("io:MU", mk_bbo(t_thin + 500, 679.00, 679.20))
                .unwrap_err(),
            RejectReason::UnhedgedExposureActive
        );
    }
}
