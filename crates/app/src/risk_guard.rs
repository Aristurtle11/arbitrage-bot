// @Input 依赖: [domain 机会/执行事件模型]
// @Output 提供: [执行前风险检查与风险拒单执行事件构造]
// @Pos 【身份】 应用层风险守卫模块。
//      【权力】 在执行前根据硬约束判定允许或拒绝，并产出可持久化拒单事件。
//      【约束】 仅做本地规则判定，不访问外部系统，不触发真实交易行为。

use domain::{ExecutionEvent, ExecutionStatus, OpportunityEvent};
use rust_decimal::Decimal;
use serde_json::Value;
use std::collections::{HashMap, HashSet};

#[derive(Debug, Clone)]
pub struct RiskGuardConfig {
    pub initial_capital: Decimal,
    pub max_order_size: Decimal,
    pub max_total_exposure: Decimal,
    pub cooldown_ms: u64,
    pub market_reentry_lock_ms: u64,
    pub circuit_breaker_rejections: u32,
}

#[derive(Debug, Clone)]
pub enum RiskDecision {
    Allow {
        order_size: Decimal,
    },
    Reject {
        code: &'static str,
        reason: String,
        order_size: Decimal,
    },
}

#[derive(Debug, Clone)]
pub struct BundleRiskLeg {
    pub market_id: String,
    pub order_size: Decimal,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum OrderSide {
    Buy,
    Sell,
}

impl OrderSide {
    fn parse(raw: &str) -> Option<Self> {
        match raw {
            "buy" => Some(Self::Buy),
            "sell" => Some(Self::Sell),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, Copy)]
struct PendingOrderContext {
    side: OrderSide,
}

#[derive(Debug)]
pub struct RiskGuard {
    total_exposure: Decimal,
    available_capital: Decimal,
    last_submit_by_market: HashMap<String, i64>,
    last_buy_by_market: HashMap<String, i64>,
    pending_orders: HashMap<String, PendingOrderContext>,
    consecutive_rejections: u32,
}

impl RiskGuard {
    pub fn new(initial_capital: Decimal) -> Self {
        Self {
            total_exposure: Decimal::ZERO,
            available_capital: initial_capital.max(Decimal::ZERO),
            last_submit_by_market: HashMap::new(),
            last_buy_by_market: HashMap::new(),
            pending_orders: HashMap::new(),
            consecutive_rejections: 0,
        }
    }

    fn parse_single_side(opp: &OpportunityEvent) -> OrderSide {
        opp.inputs
            .get("signal")
            .and_then(|signal| signal.get("side"))
            .and_then(Value::as_str)
            .and_then(OrderSide::parse)
            .unwrap_or(OrderSide::Buy)
    }

    fn parse_bundle_leg_side(opp: &OpportunityEvent, idx: usize) -> OrderSide {
        opp.inputs
            .get("signal")
            .and_then(|signal| signal.get("bundle_legs"))
            .and_then(Value::as_array)
            .and_then(|legs| legs.get(idx))
            .and_then(|leg| leg.get("side"))
            .and_then(Value::as_str)
            .and_then(OrderSide::parse)
            .unwrap_or(OrderSide::Buy)
    }

    fn parse_i64_from_json(value: &Value) -> Option<i64> {
        if let Some(raw) = value.as_i64() {
            return Some(raw);
        }
        if let Some(raw) = value.as_u64() {
            return i64::try_from(raw).ok();
        }
        value.as_str().and_then(|raw| raw.parse::<i64>().ok())
    }

    fn market_close_ts_ms(opp: &OpportunityEvent, market_id: &str) -> Option<i64> {
        let market_id = market_id.trim();
        if market_id.is_empty() {
            return None;
        }

        if let Some(end_ts_ms) = opp
            .inputs
            .get("pair")
            .and_then(|pair| pair.get("end_ts_ms"))
            .and_then(Self::parse_i64_from_json)
            .filter(|value| *value > 0)
        {
            return Some(end_ts_ms);
        }

        opp.inputs
            .get("runtime")
            .and_then(|runtime| runtime.get("active_market_end_ts_ms"))
            .and_then(|map| map.get(market_id))
            .and_then(Self::parse_i64_from_json)
            .filter(|value| *value > 0)
    }

    fn reject_closed_market_if_needed(
        opp: &OpportunityEvent,
        market_id: &str,
        side: OrderSide,
        now_ms: i64,
        order_size: Decimal,
    ) -> Option<RiskDecision> {
        if !matches!(side, OrderSide::Buy) {
            return None;
        }
        let end_ts_ms = Self::market_close_ts_ms(opp, market_id)?;
        if now_ms < end_ts_ms {
            return None;
        }

        Some(RiskDecision::Reject {
            code: "RISK_MARKET_CLOSED",
            reason: format!(
                "market={market_id} is closed for buy (end_ts_ms={end_ts_ms}, now_ms={now_ms})"
            ),
            order_size,
        })
    }

    pub fn evaluate(
        &mut self,
        cfg: &RiskGuardConfig,
        opp: &OpportunityEvent,
        order_size: Decimal,
        now_ms: i64,
    ) -> RiskDecision {
        let side = Self::parse_single_side(opp);
        if let Some(decision) =
            Self::reject_closed_market_if_needed(opp, &opp.market_id, side, now_ms, order_size)
        {
            return decision;
        }
        if cfg.circuit_breaker_rejections > 0
            && self.consecutive_rejections >= cfg.circuit_breaker_rejections
        {
            return RiskDecision::Reject {
                code: "RISK_CIRCUIT_OPEN",
                reason: format!(
                    "consecutive_rejections={} reached threshold={}",
                    self.consecutive_rejections, cfg.circuit_breaker_rejections
                ),
                order_size,
            };
        }

        if order_size <= Decimal::ZERO {
            return RiskDecision::Reject {
                code: "RISK_INVALID_ORDER_SIZE",
                reason: "order_size must be positive".to_string(),
                order_size,
            };
        }

        if order_size > cfg.max_order_size {
            return RiskDecision::Reject {
                code: "RISK_MAX_ORDER_SIZE",
                reason: format!(
                    "order_size={} exceeds max_order_size={}",
                    order_size, cfg.max_order_size
                ),
                order_size,
            };
        }

        if matches!(side, OrderSide::Buy) && cfg.market_reentry_lock_ms > 0 {
            if let Some(last_buy_ms) = self.last_buy_by_market.get(&opp.market_id) {
                if now_ms - *last_buy_ms < cfg.market_reentry_lock_ms as i64 {
                    return RiskDecision::Reject {
                        code: "RISK_MARKET_REENTRY_LOCK",
                        reason: format!(
                            "market={} reentry lock active, wait_ms={}",
                            opp.market_id,
                            cfg.market_reentry_lock_ms as i64 - (now_ms - *last_buy_ms)
                        ),
                        order_size,
                    };
                }
            }
        }

        let projected_exposure = if matches!(side, OrderSide::Buy) {
            self.total_exposure + order_size
        } else {
            self.total_exposure
        };
        if projected_exposure > cfg.max_total_exposure {
            return RiskDecision::Reject {
                code: "RISK_MAX_TOTAL_EXPOSURE",
                reason: format!(
                    "projected_exposure={} exceeds max_total_exposure={}",
                    projected_exposure, cfg.max_total_exposure
                ),
                order_size,
            };
        }

        if matches!(side, OrderSide::Buy) && order_size > self.available_capital {
            return RiskDecision::Reject {
                code: "RISK_INSUFFICIENT_CAPITAL",
                reason: format!(
                    "required_capital={} exceeds available_capital={}",
                    order_size, self.available_capital
                ),
                order_size,
            };
        }

        if cfg.cooldown_ms > 0 {
            if let Some(last_submit_ms) = self.last_submit_by_market.get(&opp.market_id) {
                if now_ms - *last_submit_ms < cfg.cooldown_ms as i64 {
                    return RiskDecision::Reject {
                        code: "RISK_COOLDOWN_ACTIVE",
                        reason: format!(
                            "market={} cooldown active, wait_ms={}",
                            opp.market_id,
                            cfg.cooldown_ms as i64 - (now_ms - *last_submit_ms)
                        ),
                        order_size,
                    };
                }
            }
        }

        self.last_submit_by_market
            .insert(opp.market_id.clone(), now_ms);
        if matches!(side, OrderSide::Buy) {
            self.last_buy_by_market
                .insert(opp.market_id.clone(), now_ms);
        }
        self.pending_orders.insert(
            format!("order-{}", opp.opportunity_id),
            PendingOrderContext { side },
        );
        RiskDecision::Allow { order_size }
    }

    pub fn evaluate_bundle(
        &mut self,
        cfg: &RiskGuardConfig,
        opp: &OpportunityEvent,
        legs: &[BundleRiskLeg],
        now_ms: i64,
    ) -> RiskDecision {
        if cfg.circuit_breaker_rejections > 0
            && self.consecutive_rejections >= cfg.circuit_breaker_rejections
        {
            return RiskDecision::Reject {
                code: "RISK_CIRCUIT_OPEN",
                reason: format!(
                    "consecutive_rejections={} reached threshold={}",
                    self.consecutive_rejections, cfg.circuit_breaker_rejections
                ),
                order_size: Decimal::ZERO,
            };
        }

        if legs.is_empty() {
            return RiskDecision::Reject {
                code: "RISK_INVALID_ORDER_SIZE",
                reason: "bundle legs must not be empty".to_string(),
                order_size: Decimal::ZERO,
            };
        }

        let mut bundle_total_order_size = Decimal::ZERO;
        let mut bundle_total_buy_order_size = Decimal::ZERO;
        let mut touched_markets = HashSet::new();
        for (idx, leg) in legs.iter().enumerate() {
            if leg.market_id.trim().is_empty() {
                return RiskDecision::Reject {
                    code: "RISK_INVALID_ORDER_SIZE",
                    reason: "bundle leg market_id must not be empty".to_string(),
                    order_size: bundle_total_order_size,
                };
            }
            if leg.order_size <= Decimal::ZERO {
                return RiskDecision::Reject {
                    code: "RISK_INVALID_ORDER_SIZE",
                    reason: format!(
                        "bundle leg order_size must be positive for market={}",
                        leg.market_id
                    ),
                    order_size: bundle_total_order_size,
                };
            }
            if leg.order_size > cfg.max_order_size {
                return RiskDecision::Reject {
                    code: "RISK_MAX_ORDER_SIZE",
                    reason: format!(
                        "bundle leg order_size={} exceeds max_order_size={} for market={}",
                        leg.order_size, cfg.max_order_size, leg.market_id
                    ),
                    order_size: bundle_total_order_size + leg.order_size,
                };
            }
            bundle_total_order_size += leg.order_size;
            touched_markets.insert(leg.market_id.clone());

            let side = Self::parse_bundle_leg_side(opp, idx);
            if matches!(side, OrderSide::Buy) {
                if let Some(decision) = Self::reject_closed_market_if_needed(
                    opp,
                    &leg.market_id,
                    side,
                    now_ms,
                    bundle_total_order_size,
                ) {
                    return decision;
                }
                if cfg.market_reentry_lock_ms > 0 {
                    if let Some(last_buy_ms) = self.last_buy_by_market.get(&leg.market_id) {
                        if now_ms - *last_buy_ms < cfg.market_reentry_lock_ms as i64 {
                            return RiskDecision::Reject {
                                code: "RISK_MARKET_REENTRY_LOCK",
                                reason: format!(
                                    "market={} reentry lock active for bundle, wait_ms={}",
                                    leg.market_id,
                                    cfg.market_reentry_lock_ms as i64 - (now_ms - *last_buy_ms)
                                ),
                                order_size: bundle_total_order_size,
                            };
                        }
                    }
                }
                bundle_total_buy_order_size += leg.order_size;
            }
        }

        let projected_exposure = self.total_exposure + bundle_total_buy_order_size;
        if projected_exposure > cfg.max_total_exposure {
            return RiskDecision::Reject {
                code: "RISK_MAX_TOTAL_EXPOSURE",
                reason: format!(
                    "projected_exposure={} exceeds max_total_exposure={} (bundle_total_order_size={})",
                    projected_exposure, cfg.max_total_exposure, bundle_total_buy_order_size
                ),
                order_size: bundle_total_buy_order_size,
            };
        }

        if bundle_total_buy_order_size > self.available_capital {
            return RiskDecision::Reject {
                code: "RISK_INSUFFICIENT_CAPITAL",
                reason: format!(
                    "required_capital={} exceeds available_capital={} (bundle)",
                    bundle_total_buy_order_size, self.available_capital
                ),
                order_size: bundle_total_buy_order_size,
            };
        }

        if cfg.cooldown_ms > 0 {
            for market_id in &touched_markets {
                if let Some(last_submit_ms) = self.last_submit_by_market.get(market_id) {
                    if now_ms - *last_submit_ms < cfg.cooldown_ms as i64 {
                        return RiskDecision::Reject {
                            code: "RISK_COOLDOWN_ACTIVE",
                            reason: format!(
                                "market={} cooldown active for bundle, wait_ms={}",
                                market_id,
                                cfg.cooldown_ms as i64 - (now_ms - *last_submit_ms)
                            ),
                            order_size: bundle_total_order_size,
                        };
                    }
                }
            }
        }

        for market_id in &touched_markets {
            self.last_submit_by_market.insert(market_id.clone(), now_ms);
        }
        for (idx, leg) in legs.iter().enumerate() {
            let side = Self::parse_bundle_leg_side(opp, idx);
            if matches!(side, OrderSide::Buy) {
                self.last_buy_by_market
                    .insert(leg.market_id.clone(), now_ms);
            }
            self.pending_orders.insert(
                format!(
                    "order-{}:leg-{}:{}",
                    opp.opportunity_id,
                    idx + 1,
                    leg.market_id
                ),
                PendingOrderContext { side },
            );
        }
        RiskDecision::Allow {
            order_size: bundle_total_order_size,
        }
    }

    pub fn on_execution_outcome(&mut self, events: &[ExecutionEvent]) {
        #[derive(Default)]
        struct AggregatedOutcome {
            filled_size: Decimal,
            pnl_estimate: Decimal,
            terminal_rejected: bool,
        }

        let mut outcomes: HashMap<&str, AggregatedOutcome> = HashMap::new();
        for event in events {
            if event.order_id.ends_with(":bundle") {
                continue;
            }

            let outcome = outcomes.entry(event.order_id.as_str()).or_default();
            if event.filled_size > outcome.filled_size {
                outcome.filled_size = event.filled_size;
                outcome.pnl_estimate = event.pnl_estimate;
            }

            if matches!(
                event.status,
                ExecutionStatus::Rejected | ExecutionStatus::Cancelled | ExecutionStatus::Expired
            ) {
                outcome.terminal_rejected = true;
            }
        }

        let mut any_fill = false;
        let mut any_terminal_reject = false;
        for (order_id, outcome) in outcomes {
            let side = self
                .pending_orders
                .remove(order_id)
                .map(|context| context.side)
                .unwrap_or(OrderSide::Buy);

            if outcome.filled_size > Decimal::ZERO {
                any_fill = true;
                match side {
                    OrderSide::Buy => {
                        self.total_exposure += outcome.filled_size;
                        self.available_capital -= outcome.filled_size;
                        if self.available_capital < Decimal::ZERO {
                            self.available_capital = Decimal::ZERO;
                        }
                    }
                    OrderSide::Sell => {
                        let released_capital =
                            (outcome.filled_size + outcome.pnl_estimate).max(Decimal::ZERO);
                        self.total_exposure =
                            (self.total_exposure - outcome.filled_size).max(Decimal::ZERO);
                        self.available_capital += released_capital;
                    }
                }
                continue;
            }

            if outcome.terminal_rejected {
                any_terminal_reject = true;
            }
        }

        if any_fill {
            self.consecutive_rejections = 0;
        } else if any_terminal_reject {
            self.consecutive_rejections = self.consecutive_rejections.saturating_add(1);
        } else {
            self.consecutive_rejections = 0;
        }
    }

    pub fn total_exposure(&self) -> Decimal {
        self.total_exposure
    }

    pub fn available_capital(&self) -> Decimal {
        self.available_capital
    }

    pub fn consecutive_rejections(&self) -> u32 {
        self.consecutive_rejections
    }
}

pub fn build_risk_rejection_event(
    opp: &OpportunityEvent,
    order_size: Decimal,
    error_code: &'static str,
    ts_execution_ms: i64,
) -> ExecutionEvent {
    let market_slug = [
        ["runtime", "market_slug"].as_slice(),
        ["pair", "slug"].as_slice(),
        ["market", "slug"].as_slice(),
    ]
    .into_iter()
    .find_map(|path| {
        let mut cursor = &opp.inputs;
        for segment in path {
            cursor = cursor.get(*segment)?;
        }
        cursor
            .as_str()
            .map(str::trim)
            .filter(|value| !value.is_empty())
            .map(ToString::to_string)
    });
    let order_id = format!("order-{}", opp.opportunity_id);
    ExecutionEvent {
        execution_event_id: format!("exec:{order_id}:rejected"),
        opportunity_id: opp.opportunity_id.clone(),
        strategy_id: opp.strategy_id.clone(),
        market_id: opp.market_id.clone(),
        market_slug,
        order_id,
        order_size,
        status: ExecutionStatus::Rejected,
        filled_size: Decimal::ZERO,
        avg_fill_price: None,
        fee: Decimal::ZERO,
        pnl_estimate: Decimal::ZERO,
        error_code: Some(error_code.to_string()),
        ts_execution_ms,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use domain::OpportunityEvent;

    fn sample_opp(market_id: &str) -> OpportunityEvent {
        sample_opp_with("opp-1", market_id, "buy")
    }

    fn sample_opp_with(opportunity_id: &str, market_id: &str, side: &str) -> OpportunityEvent {
        OpportunityEvent {
            opportunity_id: opportunity_id.to_string(),
            run_id: "run-1".to_string(),
            strategy_id: "book_edge_v1".to_string(),
            market_id: market_id.to_string(),
            edge_bps: 10,
            confidence: Decimal::new(75, 2),
            reason: "test".to_string(),
            inputs: serde_json::json!({
                "signal": {
                    "side": side,
                }
            }),
            ts_decision_ms: 1,
        }
    }

    fn cfg() -> RiskGuardConfig {
        RiskGuardConfig {
            initial_capital: Decimal::new(100, 0),
            max_order_size: Decimal::new(10, 0),
            max_total_exposure: Decimal::new(20, 0),
            cooldown_ms: 1_000,
            market_reentry_lock_ms: 0,
            circuit_breaker_rejections: 3,
        }
    }

    fn execution_event(
        order_id: &str,
        status: ExecutionStatus,
        filled_size: Decimal,
        pnl_estimate: Decimal,
    ) -> ExecutionEvent {
        ExecutionEvent {
            execution_event_id: format!("exec:{order_id}:{status:?}"),
            opportunity_id: "opp-test".to_string(),
            strategy_id: "book_edge_v1".to_string(),
            market_id: "market-test".to_string(),
            market_slug: None,
            order_id: order_id.to_string(),
            order_size: filled_size,
            status,
            filled_size,
            avg_fill_price: None,
            fee: Decimal::ZERO,
            pnl_estimate,
            error_code: None,
            ts_execution_ms: 1,
        }
    }

    #[test]
    fn rejects_oversized_order() {
        let cfg = cfg();
        let mut guard = RiskGuard::new(cfg.initial_capital);
        let decision = guard.evaluate(&cfg, &sample_opp("m1"), Decimal::new(11, 0), 10_000);
        match decision {
            RiskDecision::Reject { code, .. } => assert_eq!(code, "RISK_MAX_ORDER_SIZE"),
            RiskDecision::Allow { .. } => panic!("must reject oversized order"),
        }
    }

    #[test]
    fn rejects_non_positive_order_size() {
        let cfg = cfg();
        let mut guard = RiskGuard::new(cfg.initial_capital);
        let decision = guard.evaluate(&cfg, &sample_opp("m1"), Decimal::ZERO, 10_000);
        match decision {
            RiskDecision::Reject { code, .. } => assert_eq!(code, "RISK_INVALID_ORDER_SIZE"),
            RiskDecision::Allow { .. } => panic!("must reject non-positive order size"),
        }
    }

    #[test]
    fn rejects_cooldown_active() {
        let cfg = cfg();
        let mut guard = RiskGuard::new(cfg.initial_capital);
        let first = guard.evaluate(&cfg, &sample_opp("m1"), Decimal::new(5, 0), 10_000);
        assert!(matches!(first, RiskDecision::Allow { .. }));

        let second = guard.evaluate(&cfg, &sample_opp("m1"), Decimal::new(5, 0), 10_100);
        match second {
            RiskDecision::Reject { code, .. } => assert_eq!(code, "RISK_COOLDOWN_ACTIVE"),
            RiskDecision::Allow { .. } => panic!("must reject cooldown-active order"),
        }
    }

    #[test]
    fn rejects_total_exposure_limit() {
        let cfg = cfg();
        let mut guard = RiskGuard::new(cfg.initial_capital);
        guard.on_execution_outcome(&[ExecutionEvent {
            execution_event_id: "e1".to_string(),
            opportunity_id: "opp-e1".to_string(),
            strategy_id: "book_edge_v1".to_string(),
            market_id: "m1".to_string(),
            market_slug: None,
            order_id: "o1".to_string(),
            order_size: Decimal::new(10, 0),
            status: ExecutionStatus::Filled,
            filled_size: Decimal::new(10, 0),
            avg_fill_price: None,
            fee: Decimal::ZERO,
            pnl_estimate: Decimal::ZERO,
            error_code: None,
            ts_execution_ms: 1,
        }]);
        guard.on_execution_outcome(&[ExecutionEvent {
            execution_event_id: "e2".to_string(),
            opportunity_id: "opp-e2".to_string(),
            strategy_id: "book_edge_v1".to_string(),
            market_id: "m1".to_string(),
            market_slug: None,
            order_id: "o2".to_string(),
            order_size: Decimal::new(10, 0),
            status: ExecutionStatus::Filled,
            filled_size: Decimal::new(10, 0),
            avg_fill_price: None,
            fee: Decimal::ZERO,
            pnl_estimate: Decimal::ZERO,
            error_code: None,
            ts_execution_ms: 2,
        }]);

        let decision = guard.evaluate(&cfg, &sample_opp("m2"), Decimal::new(1, 0), 20_000);
        match decision {
            RiskDecision::Reject { code, .. } => assert_eq!(code, "RISK_MAX_TOTAL_EXPOSURE"),
            RiskDecision::Allow { .. } => panic!("must reject exposure overflow"),
        }
    }

    #[test]
    fn rejects_when_circuit_open() {
        let cfg = cfg();
        let mut guard = RiskGuard::new(cfg.initial_capital);
        for idx in 0..3 {
            let opp = sample_opp("m1");
            let ts = 10_000 + idx as i64;
            let rejected = match guard.evaluate(&cfg, &opp, Decimal::new(11, 0), ts) {
                RiskDecision::Reject {
                    code, order_size, ..
                } => build_risk_rejection_event(&opp, order_size, code, ts),
                RiskDecision::Allow { .. } => panic!("must reject oversized order"),
            };
            guard.on_execution_outcome(&[rejected]);
        }
        let decision = guard.evaluate(&cfg, &sample_opp("m1"), Decimal::new(1, 0), 10_000);
        match decision {
            RiskDecision::Reject { code, .. } => assert_eq!(code, "RISK_CIRCUIT_OPEN"),
            RiskDecision::Allow { .. } => panic!("must reject when circuit is open"),
        }
    }

    #[test]
    fn bundle_risk_checks_leg_and_total_limits() {
        let cfg = cfg();
        let mut guard = RiskGuard::new(cfg.initial_capital);
        let decision = guard.evaluate_bundle(
            &cfg,
            &sample_opp("m1"),
            &[
                BundleRiskLeg {
                    market_id: "m1".to_string(),
                    order_size: Decimal::new(6, 0),
                },
                BundleRiskLeg {
                    market_id: "m2".to_string(),
                    order_size: Decimal::new(6, 0),
                },
            ],
            10_000,
        );
        match decision {
            RiskDecision::Allow { order_size } => assert_eq!(order_size, Decimal::new(12, 0)),
            RiskDecision::Reject { code, .. } => panic!("must allow bundle, got {code}"),
        }

        let overflow = guard.evaluate_bundle(
            &cfg,
            &sample_opp("m1"),
            &[BundleRiskLeg {
                market_id: "m3".to_string(),
                order_size: Decimal::new(11, 0),
            }],
            11_000,
        );
        match overflow {
            RiskDecision::Reject { code, .. } => assert_eq!(code, "RISK_MAX_ORDER_SIZE"),
            RiskDecision::Allow { .. } => panic!("must reject oversized bundle leg"),
        }
    }

    #[test]
    fn exposure_tracks_sum_of_distinct_orders() {
        let cfg = cfg();
        let mut guard = RiskGuard::new(cfg.initial_capital);
        guard.on_execution_outcome(&[
            ExecutionEvent {
                execution_event_id: "e1".to_string(),
                opportunity_id: "opp-e1".to_string(),
                strategy_id: "book_edge_v1".to_string(),
                market_id: "m1".to_string(),
                market_slug: None,
                order_id: "o1".to_string(),
                order_size: Decimal::new(5, 0),
                status: ExecutionStatus::PartialFill,
                filled_size: Decimal::new(2, 0),
                avg_fill_price: None,
                fee: Decimal::ZERO,
                pnl_estimate: Decimal::ZERO,
                error_code: None,
                ts_execution_ms: 1,
            },
            ExecutionEvent {
                execution_event_id: "e2".to_string(),
                opportunity_id: "opp-e2".to_string(),
                strategy_id: "book_edge_v1".to_string(),
                market_id: "m1".to_string(),
                market_slug: None,
                order_id: "o1".to_string(),
                order_size: Decimal::new(5, 0),
                status: ExecutionStatus::Filled,
                filled_size: Decimal::new(5, 0),
                avg_fill_price: None,
                fee: Decimal::ZERO,
                pnl_estimate: Decimal::ZERO,
                error_code: None,
                ts_execution_ms: 2,
            },
            ExecutionEvent {
                execution_event_id: "e3".to_string(),
                opportunity_id: "opp-e3".to_string(),
                strategy_id: "book_edge_v1".to_string(),
                market_id: "m2".to_string(),
                market_slug: None,
                order_id: "o2".to_string(),
                order_size: Decimal::new(7, 0),
                status: ExecutionStatus::Filled,
                filled_size: Decimal::new(7, 0),
                avg_fill_price: None,
                fee: Decimal::ZERO,
                pnl_estimate: Decimal::ZERO,
                error_code: None,
                ts_execution_ms: 3,
            },
        ]);
        assert_eq!(guard.total_exposure(), Decimal::new(12, 0));
    }

    #[test]
    fn rejects_insufficient_capital_on_buy_order() {
        let mut cfg = cfg();
        cfg.initial_capital = Decimal::new(1, 0);
        cfg.max_order_size = Decimal::new(10, 0);
        cfg.max_total_exposure = Decimal::new(10, 0);

        let mut guard = RiskGuard::new(cfg.initial_capital);
        let decision = guard.evaluate(&cfg, &sample_opp("m1"), Decimal::new(2, 0), 10_000);
        match decision {
            RiskDecision::Reject { code, .. } => assert_eq!(code, "RISK_INSUFFICIENT_CAPITAL"),
            RiskDecision::Allow { .. } => panic!("must reject insufficient capital"),
        }
    }

    #[test]
    fn rejects_market_reentry_lock_for_repeated_buy_orders() {
        let mut cfg = cfg();
        cfg.cooldown_ms = 0;
        cfg.market_reentry_lock_ms = 2 * 60 * 60 * 1_000;

        let mut guard = RiskGuard::new(cfg.initial_capital);
        let first = guard.evaluate(
            &cfg,
            &sample_opp_with("opp-buy-1", "m1", "buy"),
            Decimal::new(1, 0),
            10_000,
        );
        assert!(matches!(first, RiskDecision::Allow { .. }));

        let second = guard.evaluate(
            &cfg,
            &sample_opp_with("opp-buy-2", "m1", "buy"),
            Decimal::new(1, 0),
            10_100,
        );
        match second {
            RiskDecision::Reject { code, .. } => assert_eq!(code, "RISK_MARKET_REENTRY_LOCK"),
            RiskDecision::Allow { .. } => panic!("must reject market reentry lock"),
        }
    }

    #[test]
    fn rejects_buy_when_market_is_closed_by_end_ts() {
        let cfg = cfg();
        let mut guard = RiskGuard::new(cfg.initial_capital);
        let opp = OpportunityEvent {
            opportunity_id: "opp-closed".to_string(),
            run_id: "run-1".to_string(),
            strategy_id: "closeout_prob_v1".to_string(),
            market_id: "m1".to_string(),
            edge_bps: 12,
            confidence: Decimal::new(85, 2),
            reason: "closed market test".to_string(),
            inputs: serde_json::json!({
                "signal": {
                    "side": "buy"
                },
                "pair": {
                    "end_ts_ms": 10_000
                }
            }),
            ts_decision_ms: 1,
        };

        let decision = guard.evaluate(&cfg, &opp, Decimal::new(1, 0), 10_001);
        match decision {
            RiskDecision::Reject { code, .. } => assert_eq!(code, "RISK_MARKET_CLOSED"),
            RiskDecision::Allow { .. } => panic!("must reject closed market buy"),
        }
    }

    #[test]
    fn allows_sell_even_if_market_passed_end_ts() {
        let cfg = cfg();
        let mut guard = RiskGuard::new(cfg.initial_capital);
        let opp = OpportunityEvent {
            opportunity_id: "opp-sell".to_string(),
            run_id: "run-1".to_string(),
            strategy_id: "closeout_prob_v1".to_string(),
            market_id: "m1".to_string(),
            edge_bps: 8,
            confidence: Decimal::new(90, 2),
            reason: "sell unwind test".to_string(),
            inputs: serde_json::json!({
                "signal": {
                    "side": "sell"
                },
                "pair": {
                    "end_ts_ms": 10_000
                }
            }),
            ts_decision_ms: 1,
        };

        let decision = guard.evaluate(&cfg, &opp, Decimal::new(1, 0), 10_500);
        assert!(
            matches!(decision, RiskDecision::Allow { .. }),
            "sell should remain allowed for unwind semantics"
        );
    }

    #[test]
    fn sell_fill_releases_capital_and_exposure() {
        let mut cfg = cfg();
        cfg.initial_capital = Decimal::new(50, 0);
        cfg.max_order_size = Decimal::new(20, 0);
        cfg.max_total_exposure = Decimal::new(50, 0);
        cfg.cooldown_ms = 0;
        cfg.market_reentry_lock_ms = 2 * 60 * 60 * 1_000;

        let mut guard = RiskGuard::new(cfg.initial_capital);
        let buy_decision = guard.evaluate(
            &cfg,
            &sample_opp_with("opp-buy", "m1", "buy"),
            Decimal::new(10, 0),
            10_000,
        );
        assert!(matches!(buy_decision, RiskDecision::Allow { .. }));
        guard.on_execution_outcome(&[execution_event(
            "order-opp-buy",
            ExecutionStatus::Filled,
            Decimal::new(10, 0),
            Decimal::ZERO,
        )]);
        assert_eq!(guard.available_capital(), Decimal::new(40, 0));
        assert_eq!(guard.total_exposure(), Decimal::new(10, 0));

        let sell_decision = guard.evaluate(
            &cfg,
            &sample_opp_with("opp-sell", "m1", "sell"),
            Decimal::new(10, 0),
            11_000,
        );
        assert!(matches!(sell_decision, RiskDecision::Allow { .. }));
        guard.on_execution_outcome(&[execution_event(
            "order-opp-sell",
            ExecutionStatus::Filled,
            Decimal::new(10, 0),
            Decimal::new(2, 0),
        )]);
        assert_eq!(guard.total_exposure(), Decimal::ZERO);
        assert_eq!(guard.available_capital(), Decimal::new(52, 0));
    }
}
