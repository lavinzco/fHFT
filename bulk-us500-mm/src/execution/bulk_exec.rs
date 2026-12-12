use crate::config::{ExchangeConfig, RiskConfig};
use crate::execution::signer::BulkSigner;
use crate::protocol::types::{
    FullAccountData, FullAccountEnvelope, MarketRules, OrderActionStatus, OrderResponse,
};
use crate::strategy::quote_engine::DesiredQuote;
use anyhow::{Context, Result};
use reqwest::Client;
use serde_json::{json, Value};
use std::collections::{HashMap, VecDeque};
use std::sync::Arc;
use std::time::{Duration, Instant};

const MAX_RECENT_QUOTE_MIDS: usize = 1024;

#[derive(Debug, Clone, Copy)]
pub struct OrderQuoteMeta {
    pub mid_at_quote: Option<f64>,
    pub placed_at: Instant,
    pub was_1tick_improved: bool,
}

#[derive(Debug, Clone)]
pub struct LiveOrder {
    pub oid: String,
    pub is_buy: bool,
    pub price: f64,
    pub remaining_abs_sz: f64,
    /// 下单报价时的本地盘口中价（用于消除 l2Delta 抢跑 fill 的 SC 测量误差）
    pub mid_at_quote: Option<f64>,
}

pub struct TokenBucket {
    rate: f64,
    burst: f64,
    tokens: f64,
    last: Instant,
}

impl TokenBucket {
    pub fn new(rate: f64, burst: f64) -> Self {
        Self {
            rate,
            burst,
            tokens: burst,
            last: Instant::now(),
        }
    }

    pub fn available_tokens(&mut self) -> f64 {
        let now = Instant::now();
        let elapsed = now.saturating_duration_since(self.last).as_secs_f64();
        self.tokens = (self.tokens + elapsed * self.rate).min(self.burst);
        self.last = now;
        self.tokens
    }

    pub fn try_acquire(&mut self, cost: f64) -> bool {
        let avail = self.available_tokens();
        if avail >= cost {
            self.tokens -= cost;
            true
        } else {
            false
        }
    }
}

/// 脱敏字符串中的 `for pubkey: <base58>`（如 cancelAllRejected.reason），避免日志泄露账户公钥
pub fn redact_pubkey_in_text(input: &str) -> String {
    const MARKER: &str = "for pubkey: ";
    let mut out = String::with_capacity(input.len());
    let mut rest = input;
    while let Some(idx) = rest.find(MARKER) {
        let prefix_end = idx + MARKER.len();
        out.push_str(&rest[..prefix_end]);
        let after = &rest[prefix_end..];
        let token_len = after
            .bytes()
            .take_while(|b| b.is_ascii_alphanumeric())
            .count();
        if token_len > 0 {
            out.push_str("<REDACTED>");
            rest = &after[token_len..];
        } else {
            rest = after;
        }
    }
    out.push_str(rest);
    out
}

fn sanitize_value_in_place(v: &mut Value) {
    match v {
        Value::Object(map) => {
            for (k, val) in map.iter_mut() {
                if matches!(
                    k.as_str(),
                    "signature"
                        | "signer"
                        | "secret"
                        | "privateKey"
                        | "user"
                        | "account"
                        | "pubkey"
                        | "isoPubkey"
                        | "owner"
                        | "masterAccount"
                        | "counterpartyHint"
                ) {
                    *val = Value::String("<REDACTED>".to_string());
                } else {
                    sanitize_value_in_place(val);
                }
            }
        }
        Value::Array(arr) => {
            for item in arr.iter_mut() {
                sanitize_value_in_place(item);
            }
        }
        Value::String(s) => {
            if s.contains("for pubkey: ") {
                *s = redact_pubkey_in_text(s);
            }
        }
        _ => {}
    }
}

/// 生成不包含密钥/签名/明文公钥的回执摘要（限长 512 字节）用于 warn 日志排查
pub fn summarize_response_redacted(raw: &Value) -> String {
    let mut sanitized = raw.clone();
    sanitize_value_in_place(&mut sanitized);
    let s = sanitized.to_string();
    const MAX_LEN: usize = 512;
    if s.len() <= MAX_LEN {
        s
    } else {
        let mut end = MAX_LEN;
        while !s.is_char_boundary(end) && end > 0 {
            end -= 1;
        }
        format!("{}...(truncated)", &s[..end])
    }
}

pub struct BulkExecutor {
    http: Client,
    rest_base: String,
    symbol: String,
    signer: Arc<BulkSigner>,
    quote_bucket: TokenBucket,
    cancel_bucket: TokenBucket,
    pub live_orders: HashMap<String, LiveOrder>,
    /// 有界 ring：最近 1024 笔本引擎订单的 mid_at_quote 与归因元数据（placed_at / was_1tick_improved）
    recent_quote_mids: HashMap<String, f64>,
    recent_order_meta: HashMap<String, OrderQuoteMeta>,
    recent_quote_mid_order: VecDeque<String>,
    /// 挂单状态是否未与交易所同步（为 true 时禁止发送新的普通报价，仅允许 cancel_all 与 REST 对账）
    orders_unsynced: bool,
    unsynced_reason: Option<&'static str>,
    /// 最近一次从 REST fullAccount 或 WS accountSnapshot 观测到的交易所本标的活单数
    observed_exchange_open_orders: usize,
    /// 开仓挂单数硬上限（默认 2 * levels_per_side + 2）
    max_open_orders: usize,
}

impl BulkExecutor {
    pub fn new(
        ex_cfg: &ExchangeConfig,
        risk_cfg: &RiskConfig,
        max_open_orders: usize,
        signer: Arc<BulkSigner>,
    ) -> Result<Self> {
        let http = Client::builder()
            .pool_idle_timeout(Duration::from_secs(90))
            .tcp_nodelay(true)
            .timeout(Duration::from_secs(5))
            .build()?;

        Ok(Self {
            http,
            rest_base: ex_cfg.rest_base_url.trim_end_matches('/').to_string(),
            symbol: ex_cfg.symbol.clone(),
            signer,
            quote_bucket: TokenBucket::new(risk_cfg.quote_actions_per_sec, risk_cfg.quote_burst),
            cancel_bucket: TokenBucket::new(
                risk_cfg.cancel_reserve_actions_per_sec,
                risk_cfg.cancel_reserve_burst,
            ),
            live_orders: HashMap::new(),
            recent_quote_mids: HashMap::with_capacity(MAX_RECENT_QUOTE_MIDS),
            recent_order_meta: HashMap::with_capacity(MAX_RECENT_QUOTE_MIDS),
            recent_quote_mid_order: VecDeque::with_capacity(MAX_RECENT_QUOTE_MIDS),
            orders_unsynced: false,
            unsynced_reason: None,
            observed_exchange_open_orders: 0,
            max_open_orders,
        })
    }

    pub fn is_orders_unsynced(&self) -> bool {
        self.orders_unsynced
    }

    pub fn unsynced_reason(&self) -> Option<&'static str> {
        self.unsynced_reason
    }

    pub fn mark_orders_unsynced(&mut self, reason: &'static str) {
        self.orders_unsynced = true;
        self.unsynced_reason = Some(reason);
    }

    pub fn max_open_orders(&self) -> usize {
        self.max_open_orders
    }

    pub fn observed_exchange_open_orders(&self) -> usize {
        self.observed_exchange_open_orders
    }

    /// 挂单统计口径：取本地 live_orders 与最近一次观测到的 REST/WS 交易所挂单数中的较大值
    pub fn effective_open_orders(&self) -> usize {
        self.live_orders.len().max(self.observed_exchange_open_orders)
    }

    pub fn is_open_order_cap_exceeded(&self) -> bool {
        self.effective_open_orders() > self.max_open_orders
    }

    /// 未同步或挂单超限时严格禁止新挂单
    pub fn can_submit_new_quotes(&self) -> bool {
        !self.orders_unsynced && !self.is_open_order_cap_exceeded()
    }

    pub fn quote_bucket_available_tokens(&mut self) -> f64 {
        self.quote_bucket.available_tokens()
    }

    pub fn record_quote_mid(&mut self, oid: &str, mid_at_quote: f64) {
        self.record_order_meta(oid, Some(mid_at_quote), false, Instant::now());
    }

    pub fn record_order_meta(
        &mut self,
        oid: &str,
        mid_at_quote: Option<f64>,
        was_1tick_improved: bool,
        placed_at: Instant,
    ) {
        if oid.is_empty() {
            return;
        }
        let valid_mid = mid_at_quote.filter(|m| m.is_finite() && *m > 0.0);
        if !self.recent_order_meta.contains_key(oid) && !self.recent_quote_mids.contains_key(oid) {
            self.recent_quote_mid_order.push_back(oid.to_string());
        }
        if let Some(m) = valid_mid {
            self.recent_quote_mids.insert(oid.to_string(), m);
        }
        self.recent_order_meta.insert(
            oid.to_string(),
            OrderQuoteMeta {
                mid_at_quote: valid_mid,
                placed_at,
                was_1tick_improved,
            },
        );
        while self.recent_quote_mid_order.len() > MAX_RECENT_QUOTE_MIDS {
            if let Some(evicted) = self.recent_quote_mid_order.pop_front() {
                self.recent_quote_mids.remove(&evicted);
                self.recent_order_meta.remove(&evicted);
            }
        }
    }

    /// 查询订单对应的报价时盘口中价（优先活单缓存，其次最近 1024 笔有界历史缓存）
    pub fn quote_mid_for_order(&self, oid: &str) -> Option<f64> {
        self.live_orders
            .get(oid)
            .and_then(|o| o.mid_at_quote)
            .or_else(|| self.recent_quote_mids.get(oid).copied())
    }

    /// 查询订单报价元数据（报价时中价、下单时间戳、是否 1-tick 抢队单）
    pub fn order_meta_for_order(&self, oid: &str) -> Option<OrderQuoteMeta> {
        self.recent_order_meta.get(oid).copied()
    }

    /// 启动时动态获取 /exchangeInfo 合约精度，禁止写死 tickSize / stepSize / minNotional
    pub async fn fetch_market_rules(&self) -> Result<(MarketRules, Value)> {
        let url = format!("{}/exchangeInfo", self.rest_base);
        let raw: Value = self.http.get(&url).send().await?.json().await?;

        let list = raw
            .as_array()
            .or_else(|| raw.get("markets").and_then(Value::as_array))
            .or_else(|| raw.get("symbols").and_then(Value::as_array))
            .context("unexpected /exchangeInfo structure")?;

        let entry = list
            .iter()
            .find(|m| {
                m.get("symbol")
                    .and_then(Value::as_str)
                    .map(|s| s == self.symbol)
                    .unwrap_or(false)
            })
            .with_context(|| format!("symbol {} not found in /exchangeInfo", self.symbol))?;

        let tick_size = entry
            .get("tickSize")
            .and_then(Value::as_f64)
            .context("missing tickSize")?;
        let step_size = entry
            .get("lotSize")
            .or_else(|| entry.get("stepSize"))
            .or_else(|| entry.get("sizeIncrement"))
            .and_then(Value::as_f64)
            .context("missing lotSize/stepSize/sizeIncrement")?;
        let min_notional = entry
            .get("minNotional")
            .and_then(Value::as_f64)
            .unwrap_or(50.0);

        Ok((
            MarketRules {
                tick_size,
                step_size,
                min_notional,
            },
            entry.clone(),
        ))
    }

    /// 无签名全量账户对账：POST /api/v1/account (type: "fullAccount")
    pub async fn fetch_full_account(&self) -> Result<(FullAccountData, Value)> {
        let url = format!("{}/account", self.rest_base);
        let body = json!({
            "type": "fullAccount",
            "user": self.signer.account_pubkey(),
        });
        let raw: Value = self.http.post(&url).json(&body).send().await?.json().await?;
        let envelopes: Vec<FullAccountEnvelope> = serde_json::from_value(raw.clone())
            .with_context(|| format!("failed to parse fullAccount array: {}", raw))?;
        let first = envelopes
            .into_iter()
            .next()
            .context("empty fullAccount response array")?;
        Ok((first.full_account, raw))
    }

    /// 权威重建本地活单缓存（统一将 openOrders[].orderId 映射为内部 oid 键）。
    /// 重要约束：仅允许由 REST `fetch_full_account()` 调用，严禁由 WS `accountSnapshot` 调用！
    pub fn reconcile_open_orders(&mut self, account: &FullAccountData) {
        self.live_orders.clear();
        for o in &account.open_orders {
            if o.symbol == self.symbol {
                let mid_at_quote = self.recent_quote_mids.get(&o.order_id).copied();
                self.live_orders.insert(
                    o.order_id.clone(),
                    LiveOrder {
                        oid: o.order_id.clone(),
                        is_buy: !o.size.is_sell(),
                        price: o.price,
                        remaining_abs_sz: o.size.abs(),
                        mid_at_quote,
                    },
                );
            }
        }
        self.observed_exchange_open_orders = self.live_orders.len();
        if self.live_orders.len() > self.max_open_orders {
            self.mark_orders_unsynced("open_orders_cap_exceeded_after_reconcile");
        } else {
            self.orders_unsynced = false;
            self.unsynced_reason = None;
        }
    }

    /// 仅观测 WS `accountSnapshot` 中的 openOrders（绝不 `clear()` 本地 `live_orders`）。
    /// 若 WS 快照空/少于本地、多于本地、ID 不一致或超挂单上限，则标记 `orders_unsynced` 阻止新挂并等待 REST 对账。
    pub fn observe_ws_open_orders(&mut self, account: &FullAccountData) -> usize {
        let ws_orders: Vec<&crate::protocol::types::AccountOpenOrder> = account
            .open_orders
            .iter()
            .filter(|o| o.symbol == self.symbol)
            .collect();
        let ws_count = ws_orders.len();
        self.observed_exchange_open_orders = ws_count;

        if ws_count > self.max_open_orders {
            self.mark_orders_unsynced("ws_open_orders_cap_exceeded");
            tracing::warn!(
                local_live_orders = self.live_orders.len(),
                exchange_open_orders = ws_count,
                cap = self.max_open_orders,
                "WS accountSnapshot openOrders exceeded cap; marking orders_unsynced"
            );
        } else if !self.live_orders.is_empty() && ws_count < self.live_orders.len() {
            // 严禁 clear() 本地活单，改为标记 unsynced 并暂停新挂，交由 REST fullAccount 对账
            self.mark_orders_unsynced("ws_snapshot_fewer_open_orders");
            tracing::warn!(
                local_live_orders = self.live_orders.len(),
                exchange_open_orders = ws_count,
                cap = self.max_open_orders,
                "WS accountSnapshot reported fewer/empty openOrders than local live_orders; preserving local cache and marking orders_unsynced"
            );
        } else if ws_count > self.live_orders.len() {
            self.mark_orders_unsynced("ws_snapshot_more_open_orders");
            tracing::warn!(
                local_live_orders = self.live_orders.len(),
                exchange_open_orders = ws_count,
                cap = self.max_open_orders,
                "WS accountSnapshot reported more openOrders than local live_orders; marking orders_unsynced"
            );
        } else if !self.live_orders.is_empty()
            && ws_orders
                .iter()
                .any(|o| !self.live_orders.contains_key(&o.order_id))
        {
            self.mark_orders_unsynced("ws_snapshot_open_order_id_mismatch");
            tracing::warn!(
                local_live_orders = self.live_orders.len(),
                exchange_open_orders = ws_count,
                "WS accountSnapshot openOrders IDs differ from local live_orders; marking orders_unsynced"
            );
        }

        ws_count
    }

    /// 解析并应用批量下撤单回执。
    /// 若已发送 new_quotes 但回执非预期/缺少 Working oid，则标记 orders_unsynced 并记录不含密钥的摘要。
    pub fn apply_batch_order_response(
        &mut self,
        cancel_oids: &[String],
        new_quotes: &[DesiredQuote],
        resp: &OrderResponse,
        raw: &Value,
    ) {
        self.apply_batch_order_response_with_mid(cancel_oids, new_quotes, None, resp, raw);
    }

    pub fn apply_batch_order_response_with_mid(
        &mut self,
        cancel_oids: &[String],
        new_quotes: &[DesiredQuote],
        mid_at_quote: Option<f64>,
        resp: &OrderResponse,
        raw: &Value,
    ) {
        self.apply_batch_order_response_with_meta(
            cancel_oids,
            new_quotes,
            mid_at_quote,
            false,
            false,
            resp,
            raw,
        );
    }

    #[allow(clippy::too_many_arguments)]
    pub fn apply_batch_order_response_with_meta(
        &mut self,
        cancel_oids: &[String],
        new_quotes: &[DesiredQuote],
        mid_at_quote: Option<f64>,
        bid_improved_1tick: bool,
        ask_improved_1tick: bool,
        resp: &OrderResponse,
        raw: &Value,
    ) {
        let now_placed = Instant::now();
        let summary = summarize_response_redacted(raw);

        // 鉴权/协议级错误在 HTTP 200 时也会通过 status == "error" 返回
        if resp.status != "ok" {
            self.mark_orders_unsynced("order_response_status_not_ok");
            tracing::warn!(
                status = %resp.status,
                summary = %summary,
                "POST /order returned status != ok; marking orders_unsynced"
            );
            return;
        }

        let Some(body) = &resp.response else {
            if !new_quotes.is_empty() || !cancel_oids.is_empty() {
                self.mark_orders_unsynced("order_response_missing_body");
                tracing::warn!(
                    summary = %summary,
                    "POST /order status=ok but missing response body; marking orders_unsynced"
                );
            }
            return;
        };

        let expected = cancel_oids.len() + new_quotes.len();
        if body.data.statuses.len() < expected {
            self.mark_orders_unsynced("order_response_statuses_short");
            tracing::warn!(
                expected,
                actual = body.data.statuses.len(),
                summary = %summary,
                "POST /order statuses count shorter than submitted actions; marking orders_unsynced"
            );
            return;
        }

        // 1. 处理撤单回执
        for (oid, st_val) in cancel_oids.iter().zip(body.data.statuses.iter()) {
            match OrderActionStatus::parse_value(st_val) {
                OrderActionStatus::Error { message } => {
                    self.mark_orders_unsynced("cancel_action_error");
                    tracing::warn!(
                        %oid,
                        %message,
                        summary = %summary,
                        "cancel action returned error; keeping oid and marking orders_unsynced"
                    );
                }
                OrderActionStatus::Cancelled { oid: ack_oid } => {
                    self.live_orders.remove(oid);
                    if !ack_oid.is_empty() {
                        self.live_orders.remove(&ack_oid);
                    }
                }
                _ => {
                    self.live_orders.remove(oid);
                }
            }
        }

        // 2. 处理新报价回执：必须明确解析到带非空 oid 的在场状态（resting/working/modified/triggered），否则标记 unsynced
        let mut live_parsed = 0usize;
        let mut known_non_resting = 0usize;
        let mut unexpected_or_missing_oid = false;

        for (q, st_val) in new_quotes
            .iter()
            .zip(body.data.statuses[cancel_oids.len()..expected].iter())
        {
            match OrderActionStatus::parse_value(st_val) {
                OrderActionStatus::Resting { oid, remaining_sz } => {
                    if oid.is_empty() {
                        unexpected_or_missing_oid = true;
                    } else {
                        live_parsed += 1;
                        let (is_buy, remaining_abs_sz) = match remaining_sz {
                            Some(rsz) if rsz.abs() > 0.0 => (!rsz.is_sell(), rsz.abs()),
                            _ => (q.is_buy, q.size),
                        };
                        let improved = if is_buy {
                            bid_improved_1tick
                        } else {
                            ask_improved_1tick
                        };
                        self.record_order_meta(&oid, mid_at_quote, improved, now_placed);
                        self.live_orders.insert(
                            oid.clone(),
                            LiveOrder {
                                oid,
                                is_buy,
                                price: q.price,
                                remaining_abs_sz,
                                mid_at_quote,
                            },
                        );
                    }
                }
                OrderActionStatus::Working {
                    oid,
                    remaining_sz,
                    ..
                } => {
                    if oid.is_empty() {
                        unexpected_or_missing_oid = true;
                    } else {
                        live_parsed += 1;
                        let (is_buy, remaining_abs_sz) = if remaining_sz.abs() > 0.0 {
                            (!remaining_sz.is_sell(), remaining_sz.abs())
                        } else {
                            (q.is_buy, q.size)
                        };
                        let improved = if is_buy {
                            bid_improved_1tick
                        } else {
                            ask_improved_1tick
                        };
                        self.record_order_meta(&oid, mid_at_quote, improved, now_placed);
                        self.live_orders.insert(
                            oid.clone(),
                            LiveOrder {
                                oid,
                                is_buy,
                                price: q.price,
                                remaining_abs_sz,
                                mid_at_quote,
                            },
                        );
                    }
                }
                OrderActionStatus::Modified { oid, new_sz, .. } => {
                    if oid.is_empty() {
                        unexpected_or_missing_oid = true;
                    } else {
                        live_parsed += 1;
                        let (is_buy, remaining_abs_sz) = match new_sz {
                            Some(nsz) if nsz.abs() > 0.0 => (!nsz.is_sell(), nsz.abs()),
                            _ => (q.is_buy, q.size),
                        };
                        let improved = if is_buy {
                            bid_improved_1tick
                        } else {
                            ask_improved_1tick
                        };
                        self.record_order_meta(&oid, mid_at_quote, improved, now_placed);
                        self.live_orders.insert(
                            oid.clone(),
                            LiveOrder {
                                oid,
                                is_buy,
                                price: q.price,
                                remaining_abs_sz,
                                mid_at_quote,
                            },
                        );
                    }
                }
                OrderActionStatus::Triggered { oid } => {
                    if oid.is_empty() {
                        unexpected_or_missing_oid = true;
                    } else {
                        live_parsed += 1;
                        let improved = if q.is_buy {
                            bid_improved_1tick
                        } else {
                            ask_improved_1tick
                        };
                        self.record_order_meta(&oid, mid_at_quote, improved, now_placed);
                        self.live_orders.insert(
                            oid.clone(),
                            LiveOrder {
                                oid,
                                is_buy: q.is_buy,
                                price: q.price,
                                remaining_abs_sz: q.size,
                                mid_at_quote,
                            },
                        );
                    }
                }
                OrderActionStatus::Cancelled { oid } => {
                    // 明确终态非在场（如过时 reduce_only 新单被交易所直接取消）：严禁记入 live_orders
                    if !oid.is_empty() {
                        self.live_orders.remove(&oid);
                    }
                    known_non_resting += 1;
                    tracing::warn!(
                        %oid,
                        is_buy = q.is_buy,
                        px = q.price,
                        sz = q.size,
                        reduce_only = q.reduce_only,
                        "submitted quote returned cancelled status in OrderResponse (not resting)"
                    );
                }
                OrderActionStatus::RejectedCrossing { oid } => {
                    known_non_resting += 1;
                    tracing::debug!(%oid, "ALO rejectedCrossing");
                }
                OrderActionStatus::RejectedDuplicate { oid } => {
                    known_non_resting += 1;
                    tracing::warn!(%oid, "order rejectedDuplicate");
                }
                OrderActionStatus::RejectedRiskLimit { oid, reason }
                | OrderActionStatus::RejectedInvalid { oid, reason } => {
                    known_non_resting += 1;
                    tracing::warn!(%oid, ?reason, "order rejected by exchange");
                }
                OrderActionStatus::Filled { oid, .. } => {
                    let improved = if q.is_buy {
                        bid_improved_1tick
                    } else {
                        ask_improved_1tick
                    };
                    self.record_order_meta(&oid, mid_at_quote, improved, now_placed);
                    known_non_resting += 1;
                    tracing::debug!(%oid, "order filled immediately");
                }
                OrderActionStatus::PartiallyFilled { .. } => {
                    unexpected_or_missing_oid = true;
                }
                OrderActionStatus::Error { message } => {
                    unexpected_or_missing_oid = true;
                    tracing::warn!(%message, summary = %summary, "action-level error in OrderResponse");
                }
                OrderActionStatus::Other { tag, .. } => {
                    unexpected_or_missing_oid = true;
                    tracing::warn!(%tag, summary = %summary, "unexpected status tag in OrderResponse");
                }
            }
        }

        if !new_quotes.is_empty()
            && (unexpected_or_missing_oid
                || live_parsed + known_non_resting != new_quotes.len())
        {
            self.mark_orders_unsynced("order_response_missing_live_oid");
            tracing::warn!(
                submitted_quotes = new_quotes.len(),
                live_parsed,
                known_non_resting,
                summary = %summary,
                "POST /order did not parse expected live oids (resting/working/modified/triggered) for submitted quotes; marking orders_unsynced"
            );
        }

        if self.live_orders.len() > self.observed_exchange_open_orders {
            self.observed_exchange_open_orders = self.live_orders.len();
        }
    }

    /// 带报价瞬时中价与 1-tick 元数据的批量改单：
    /// - 纯撤单批次（`new_quotes.is_empty()`）自动走专享 `cancel_bucket`，绝不被 `quote_bucket` 限流卡死！
    /// - 含新报价批次走 `quote_bucket`；未同步/超上限时拒绝发新单。
    pub async fn execute_batch_quote_with_mid(
        &mut self,
        cancel_oids: Vec<String>,
        new_quotes: Vec<DesiredQuote>,
        allow_alo_slide: bool,
        mid_at_quote: Option<f64>,
    ) -> Result<Option<(OrderResponse, Value, f64)>> {
        self.execute_batch_quote_with_meta(
            cancel_oids,
            new_quotes,
            allow_alo_slide,
            mid_at_quote,
            false,
            false,
        )
        .await
    }

    pub async fn execute_batch_quote_with_meta(
        &mut self,
        cancel_oids: Vec<String>,
        new_quotes: Vec<DesiredQuote>,
        allow_alo_slide: bool,
        mid_at_quote: Option<f64>,
        bid_improved_1tick: bool,
        ask_improved_1tick: bool,
    ) -> Result<Option<(OrderResponse, Value, f64)>> {
        if !new_quotes.is_empty() && !self.can_submit_new_quotes() {
            tracing::warn!(
                orders_unsynced = self.orders_unsynced,
                unsynced_reason = ?self.unsynced_reason,
                local_live_orders = self.live_orders.len(),
                exchange_open_orders = self.observed_exchange_open_orders,
                cap = self.max_open_orders,
                "refusing to submit new_quotes while orders_unsynced or open-order cap exceeded"
            );
            return Ok(None);
        }

        let projected_open = self.live_orders.len().saturating_sub(cancel_oids.len()) + new_quotes.len();
        if !new_quotes.is_empty() && projected_open > self.max_open_orders {
            self.mark_orders_unsynced("projected_open_orders_exceed_cap");
            tracing::warn!(
                projected_open,
                local_live_orders = self.live_orders.len(),
                cap = self.max_open_orders,
                "refusing to submit new_quotes because projected open orders exceed cap"
            );
            return Ok(None);
        }

        let action_cost = (cancel_oids.len() + new_quotes.len()) as f64;
        if action_cost == 0.0 {
            return Ok(None);
        }
        if new_quotes.is_empty() {
            // 纯防御撤单走专享 cancel_bucket，即使 quote_bucket 耗尽也不卡死撤单！
            if !self.cancel_bucket.try_acquire(action_cost) {
                tracing::warn!(
                    cost = action_cost,
                    "cancel reserve token bucket throttled pure-cancel batch"
                );
                return Ok(None);
            }
        } else if !self.quote_bucket.try_acquire(action_cost) {
            tracing::warn!(cost = action_cost, "quote token bucket throttled, skipping cycle");
            return Ok(None);
        }

        let payload = self.signer.sign_batch_cancel_and_quote(
            &self.symbol,
            &cancel_oids,
            &new_quotes,
            allow_alo_slide,
        )?;
        let (resp, raw, rtt_ms) = match self.post_order_raw(&payload).await {
            Ok(res) => res,
            Err(e) => {
                self.mark_orders_unsynced("post_order_transport_or_parse_error");
                tracing::warn!(
                    error = %e,
                    "POST /order transport/parse failed; marking orders_unsynced until REST reconcile"
                );
                return Err(e);
            }
        };

        self.apply_batch_order_response_with_meta(
            &cancel_oids,
            &new_quotes,
            mid_at_quote,
            bid_improved_1tick,
            ask_improved_1tick,
            &resp,
            &raw,
        );
        Ok(Some((resp, raw, rtt_ms)))
    }

    /// 常规批量改单。不带报价中价时 mid_at_quote 记为 None。
    pub async fn execute_batch_quote(
        &mut self,
        cancel_oids: Vec<String>,
        new_quotes: Vec<DesiredQuote>,
        allow_alo_slide: bool,
    ) -> Result<Option<(OrderResponse, Value, f64)>> {
        self.execute_batch_quote_with_mid(cancel_oids, new_quotes, allow_alo_slide, None)
            .await
    }

    /// 独立 REST 逃生舱全撤（走专享 cancel_bucket，用于风控/断流/超挂单上限/优雅退出）
    pub async fn cancel_all_rest(&mut self, reason: &str) -> Result<(OrderResponse, Value, f64)> {
        let _ = self.cancel_bucket.try_acquire(1.0);
        tracing::warn!(
            reason,
            symbol = %self.symbol,
            local_live_orders = self.live_orders.len(),
            exchange_open_orders = self.observed_exchange_open_orders,
            "triggering REST cancel_all escape hatch"
        );
        let payload = self.signer.sign_cancel_all(&self.symbol)?;
        let (resp, raw, rtt_ms) = self.post_order_raw(&payload).await?;
        if resp.status == "ok" {
            self.live_orders.clear();
            self.observed_exchange_open_orders = 0;
        } else {
            self.mark_orders_unsynced("cancel_all_status_not_ok");
            tracing::error!(
                reason,
                status = %resp.status,
                summary = %summarize_response_redacted(&raw),
                "REST cancel_all returned status != ok; keeping orders_unsynced"
            );
        }
        Ok((resp, raw, rtt_ms))
    }

    async fn post_order_raw(&self, payload: &Value) -> Result<(OrderResponse, Value, f64)> {
        let url = format!("{}/order", self.rest_base);
        let t0 = Instant::now();
        let raw: Value = self.http.post(&url).json(payload).send().await?.json().await?;
        let rtt_ms = t0.elapsed().as_secs_f64() * 1000.0;
        let parsed: OrderResponse = serde_json::from_value(raw.clone())
            .with_context(|| format!("failed to parse OrderResponse: {}", raw))?;
        Ok((parsed, raw, rtt_ms))
    }

    pub fn oids_by_side(&self, is_buy: bool) -> Vec<String> {
        self.live_orders
            .values()
            .filter(|o| o.is_buy == is_buy)
            .map(|o| o.oid.clone())
            .collect()
    }

    /// 只撤一侧活单。复用 sign_batch_cancel_and_quote 与 cancel_bucket，不改另一侧。
    /// 日志文案固定为 "triggering one-sided REST toxicity cancel"，供复盘计数。
    pub async fn cancel_side_rest(
        &mut self,
        is_buy: bool,
        reason: &str,
    ) -> Result<Option<(OrderResponse, Value, f64)>> {
        let oids = self.oids_by_side(is_buy);
        if oids.is_empty() {
            return Ok(None);
        }
        let side_label = if is_buy { "BUY" } else { "SELL" };
        let _ = self.cancel_bucket.try_acquire(oids.len() as f64);
        tracing::warn!(
            reason,
            side = side_label,
            symbol = %self.symbol,
            cancel_count = oids.len(),
            "triggering one-sided REST toxicity cancel"
        );
        let payload = self
            .signer
            .sign_batch_cancel_and_quote(&self.symbol, &oids, &[], false)?;
        let (resp, raw, rtt_ms) = match self.post_order_raw(&payload).await {
            Ok(res) => res,
            Err(e) => {
                self.mark_orders_unsynced("cancel_side_transport_or_parse_error");
                tracing::warn!(
                    error = %e,
                    reason,
                    side = side_label,
                    "one-sided REST cancel failed; marking orders_unsynced"
                );
                return Err(e);
            }
        };
        self.apply_batch_order_response(&oids, &[], &resp, &raw);
        Ok(Some((resp, raw, rtt_ms)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::{Credentials, RefFeedSource};
    use crate::protocol::types::{AccountMargin, AccountOpenOrder, SignedQty};

    fn test_executor(max_open_orders: usize) -> BulkExecutor {
        let ex_cfg = ExchangeConfig {
            symbol: "US500-USD".into(),
            rest_base_url: "http://127.0.0.1:9".into(),
            ws_url: "ws://127.0.0.1:9".into(),
            ref_feed_source: Some(RefFeedSource::None),
            lighter_rest_details_url: "http://127.0.0.1:9".into(),
            lighter_ws_url: "ws://127.0.0.1:9".into(),
            lighter_ref_symbol: "US500".into(),
            enable_hl_ref: false,
            hl_ws_url: "ws://127.0.0.1:9".into(),
            hl_ref_coin: "xyz:SP500".into(),
        };
        let risk_cfg = RiskConfig {
            hourly_loss_limit_usd: 10.0,
            daily_loss_limit_usd: 20.0,
            ws_stale_timeout_ms: 1500,
            vol_jump_window_ms: 1000,
            vol_jump_halt_bps: 5.0,
            vol_jump_cooldown_secs: 15,
            ref_basis_ema_secs: 60.0,
            ref_basis_dev_halt_bps: 5.0,
            ref_basis_warmup_secs: 60,
            ref_basis_deadband_bps: 0.6,
            ref_basis_retreat_trigger_bps: 1.5,
            ref_basis_retreat_bps: 0.8,
            lighter_fast_window_ms: 200,
            lighter_fast_cancel_bps: 2.0,
            lighter_slow_window_ms: 1000,
            lighter_slow_retreat_bps: 2.0,
            lighter_slow_retreat_edge_bps: 1.0,
            lighter_slow_cancel_bps: 3.0,
            lighter_one_sided_cooldown_ms: 1000,
            event_naked_expose_bps: 0.22,
            obi_levels: 5,
            obi_retreat_trigger: 0.60,
            obi_max_retreat_bps: 0.45,
            obi_pause_trigger: 0.90,
            local_vol_widen_start_bps: 1.20,
            local_vol_widen_max_bps: 0.80,
            trade_sweep_window_ms: 2000,
            trade_sweep_pause_notional_usd: 20_000.0,
            twap_window_secs: 60,
            twap_min_notional_usd: 30_000.0,
            twap_imbalance_trigger: 0.65,
            twap_retreat_bps: 0.40,
            flatten_timeout_secs: 120,
            flatten_log_interval_secs: 30,
            max_plausible_notional_to_equity_ratio: 5.0,
            max_open_orders: Some(max_open_orders),
            quote_actions_per_sec: 3.0,
            quote_burst: 10.0,
            cancel_reserve_actions_per_sec: 1.0,
            cancel_reserve_burst: 16.0,
        };
        let creds = Credentials {
            account_pubkey: "TestAccountPubkey".into(),
            signer_secret_b58: "TestSecretKey".into(),
        };
        let signer = Arc::new(BulkSigner::new(&creds).unwrap());
        BulkExecutor::new(&ex_cfg, &risk_cfg, max_open_orders, signer).unwrap()
    }

    fn mk_open_order(oid: &str, signed_sz: f64, px: f64) -> AccountOpenOrder {
        AccountOpenOrder {
            symbol: "US500-USD".into(),
            order_id: oid.into(),
            price: px,
            original_size: SignedQty(signed_sz),
            size: SignedQty(signed_sz),
            filled_size: 0.0,
            order_type: Some("limit".into()),
            tif: Some("ALO".into()),
            status: Some("working".into()),
            iso: false,
            iso_pubkey: None,
        }
    }

    fn mk_account(orders: Vec<AccountOpenOrder>) -> FullAccountData {
        FullAccountData {
            kind: Some("MasterEOA".into()),
            margin: AccountMargin::default(),
            positions: vec![],
            open_orders: orders,
            leverage_settings: vec![],
        }
    }

    fn sample_quote(is_buy: bool) -> DesiredQuote {
        DesiredQuote {
            is_buy,
            price: if is_buy { 7350.0 } else { 7350.5 },
            size: 0.01,
            reduce_only: false,
        }
    }

    #[tokio::test]
    async fn empty_or_fewer_ws_snapshot_preserves_live_orders_and_blocks_new_quotes() {
        let mut exec = test_executor(4);
        let rest_acct = mk_account(vec![
            mk_open_order("oid_bid_1", 0.01, 7350.0),
            mk_open_order("oid_ask_1", -0.01, 7350.5),
        ]);
        exec.reconcile_open_orders(&rest_acct);
        assert_eq!(exec.live_orders.len(), 2);
        assert!(exec.can_submit_new_quotes());

        // 空的 WS accountSnapshot 不得 clear 本地 live_orders，且必须标为 unsynced 阻止新挂
        exec.observe_ws_open_orders(&mk_account(vec![]));
        assert_eq!(exec.live_orders.len(), 2);
        assert!(exec.is_orders_unsynced());
        assert!(!exec.can_submit_new_quotes());

        // 未完成 REST 对账前，execute_batch_quote 不得发送新单
        let res = exec
            .execute_batch_quote(vec![], vec![sample_quote(true)], false)
            .await
            .unwrap();
        assert!(res.is_none());

        // 少于本地数量的 WS accountSnapshot 同样不得 clear，且保持 unsynced
        exec.observe_ws_open_orders(&mk_account(vec![mk_open_order("oid_bid_1", 0.01, 7350.0)]));
        assert_eq!(exec.live_orders.len(), 2);
        assert!(exec.is_orders_unsynced());
    }

    #[test]
    fn rest_full_account_authoritatively_rebuilds_live_orders_and_clears_unsynced() {
        let mut exec = test_executor(4);
        exec.live_orders.insert(
            "stale_oid".into(),
            LiveOrder {
                oid: "stale_oid".into(),
                is_buy: true,
                price: 7349.0,
                remaining_abs_sz: 0.01,
                mid_at_quote: None,
            },
        );
        exec.mark_orders_unsynced("ws_snapshot_fewer_open_orders");
        assert!(!exec.can_submit_new_quotes());

        let rest_acct = mk_account(vec![mk_open_order("rest_oid_1", -0.01, 7351.0)]);
        exec.reconcile_open_orders(&rest_acct);
        assert_eq!(exec.live_orders.len(), 1);
        assert!(exec.live_orders.contains_key("rest_oid_1"));
        assert!(!exec.live_orders.contains_key("stale_oid"));
        assert!(!exec.is_orders_unsynced());
        assert!(exec.can_submit_new_quotes());
    }

    #[tokio::test]
    async fn open_orders_exceeding_cap_blocks_new_quotes() {
        // levels_per_side = 1 -> cap = 2 * 1 + 2 = 4
        let mut exec = test_executor(4);
        let five_orders: Vec<AccountOpenOrder> = (0..5)
            .map(|i| mk_open_order(&format!("oid_{i}"), 0.01, 7350.0 - i as f64 * 0.1))
            .collect();

        // WS 观测到 5 个挂单 > cap(4) -> 触发超限并禁止新挂
        exec.observe_ws_open_orders(&mk_account(five_orders.clone()));
        assert!(exec.is_open_order_cap_exceeded());
        assert!(!exec.can_submit_new_quotes());

        let res = exec
            .execute_batch_quote(vec![], vec![sample_quote(true)], false)
            .await
            .unwrap();
        assert!(res.is_none());

        // REST 对账后若仍超过 cap(4)，保持停止新挂
        exec.reconcile_open_orders(&mk_account(five_orders));
        assert!(exec.is_open_order_cap_exceeded());
        assert!(exec.is_orders_unsynced());
        assert!(!exec.can_submit_new_quotes());
    }

    #[tokio::test]
    async fn missing_working_oid_in_response_marks_unsynced_and_blocks_new_quotes() {
        let mut exec = test_executor(4);
        let quotes = vec![sample_quote(true)];

        // 场景 A: 顶层 ok，但 statuses 里是非预期变体（解析不到 Working oid）
        let raw_unexpected = json!({
            "status": "ok",
            "response": {
                "type": "order",
                "data": { "statuses": [ { "accepted": { "seq": 1 } } ] }
            }
        });
        let resp_unexpected: OrderResponse = serde_json::from_value(raw_unexpected.clone()).unwrap();
        exec.apply_batch_order_response(&[], &quotes, &resp_unexpected, &raw_unexpected);
        assert!(exec.is_orders_unsynced());
        assert!(!exec.can_submit_new_quotes());
        assert!(exec
            .execute_batch_quote(vec![], quotes.clone(), false)
            .await
            .unwrap()
            .is_none());

        // REST 对账恢复后可继续；再测场景 B：working 缺少 oid
        exec.reconcile_open_orders(&mk_account(vec![]));
        assert!(exec.can_submit_new_quotes());

        let raw_missing_oid = json!({
            "status": "ok",
            "response": {
                "type": "order",
                "data": { "statuses": [ { "working": { "filledSz": 0.0, "remainingSz": 0.01 } } ] }
            }
        });
        let resp_missing_oid: OrderResponse =
            serde_json::from_value(raw_missing_oid.clone()).unwrap();
        exec.apply_batch_order_response(&[], &quotes, &resp_missing_oid, &raw_missing_oid);
        assert!(exec.is_orders_unsynced());
        assert!(!exec.can_submit_new_quotes());
    }

    #[test]
    fn order_response_cancelled_ack_is_non_resting_and_does_not_mark_unsynced() {
        let mut exec = test_executor(4);
        let oid_c1 = "HhxvLXAw7RGNMHKatmdH6gZKwynVYSHe9G45wBnHYTXi".to_string();
        let oid_c2 = "3bY9foQmN6Lh7PzGFYthpsXduUGxka5Jd4PuAkqxhsED".to_string();
        exec.reconcile_open_orders(&mk_account(vec![
            mk_open_order(&oid_c1, 0.00815, 7362.0),
            mk_open_order(&oid_c2, -0.00815, 7362.5),
        ]));
        assert_eq!(exec.live_orders.len(), 2);

        // 复现 2026-12-04 L718/L719：2 笔撤单 + 1 笔过时 reduce_only 报价 -> 3 条 cancelled
        let raw = json!({
            "response": {
                "data": {
                    "statuses": [
                        {"cancelled": {"oid": "HhxvLXAw7RGNMHKatmdH6gZKwynVYSHe9G45wBnHYTXi"}},
                        {"cancelled": {"oid": "3bY9foQmN6Lh7PzGFYthpsXduUGxka5Jd4PuAkqxhsED"}},
                        {"cancelled": {"oid": "7hsiomHydcY6jH9BMDao9NxHEQqSPmMREcJaJa4SK3Ew"}}
                    ]
                },
                "type": "order"
            },
            "status": "ok"
        });
        let resp: OrderResponse = serde_json::from_value(raw.clone()).unwrap();
        let ro_quote = DesiredQuote {
            is_buy: false,
            price: 7362.264,
            size: 0.00815,
            reduce_only: true,
        };
        exec.apply_batch_order_response(&[oid_c1, oid_c2], &[ro_quote], &resp, &raw);

        // 绝不把 cancelled oid 记为 live_orders，也不再误报 unexpected tag 标 unsynced
        assert!(exec.live_orders.is_empty());
        assert!(!exec.is_orders_unsynced());
        assert!(exec.can_submit_new_quotes());
    }

    #[test]
    fn summarize_response_redacts_pubkey_in_cancel_all_rejected_reason() {
        let raw = json!({
            "iso": false,
            "reason": "no orders found for symbols: [\"US500-USD\"], for pubkey: FakeBase58Pubkey1234567890abcdef",
            "timestamp": 1796391054136514583_u64,
            "type": "cancelAllRejected"
        });
        let s = summarize_response_redacted(&raw);
        assert!(!s.contains("FakeBase58Pubkey1234567890abcdef"));
        assert!(s.contains("for pubkey: <REDACTED>"));
    }

    #[test]
    fn mid_at_quote_persists_across_live_order_removal_and_is_bounded() {
        let mut exec = test_executor(4);
        let q = sample_quote(true);
        let raw = json!({
            "status": "ok",
            "response": {
                "type": "order",
                "data": { "statuses": [ { "resting": { "oid": "oid_mid_test" } } ] }
            }
        });
        let resp: OrderResponse = serde_json::from_value(raw.clone()).unwrap();
        exec.apply_batch_order_response_with_mid(&[], &[q], Some(7350.25), &resp, &raw);
        assert_eq!(exec.quote_mid_for_order("oid_mid_test"), Some(7350.25));

        exec.live_orders.remove("oid_mid_test");
        assert_eq!(exec.quote_mid_for_order("oid_mid_test"), Some(7350.25));

        for i in 0..(MAX_RECENT_QUOTE_MIDS + 10) {
            exec.record_quote_mid(&format!("ring_{i}"), 7350.0 + i as f64 * 0.01);
        }
        assert_eq!(exec.recent_quote_mids.len(), MAX_RECENT_QUOTE_MIDS);
        assert!(exec.quote_mid_for_order("oid_mid_test").is_none());
    }

    #[tokio::test]
    async fn cancel_side_rest_is_noop_when_that_side_has_no_orders() {
        let mut exec = test_executor(4);
        exec.live_orders.insert(
            "ask_only".into(),
            LiveOrder {
                oid: "ask_only".into(),
                is_buy: false,
                price: 7351.0,
                remaining_abs_sz: 0.01,
                mid_at_quote: Some(7350.5),
            },
        );
        let res = exec.cancel_side_rest(true, "lighter_fast_window").await.unwrap();
        assert!(res.is_none());
        assert!(exec.live_orders.contains_key("ask_only"));
    }

    #[test]
    fn order_meta_tracks_1tick_improve_and_placed_at_across_removal() {
        let mut exec = test_executor(4);
        let q = sample_quote(true);
        let raw = json!({
            "status": "ok",
            "response": {
                "type": "order",
                "data": { "statuses": [ { "resting": { "oid": "oid_meta_1tick" } } ] }
            }
        });
        let resp: OrderResponse = serde_json::from_value(raw.clone()).unwrap();
        exec.apply_batch_order_response_with_meta(&[], &[q], Some(7350.25), true, false, &resp, &raw);
        exec.live_orders.remove("oid_meta_1tick");
        let meta = exec.order_meta_for_order("oid_meta_1tick").expect("meta retained");
        assert_eq!(meta.mid_at_quote, Some(7350.25));
        assert!(meta.was_1tick_improved);
    }
}
