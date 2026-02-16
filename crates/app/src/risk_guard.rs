// @Input 依赖: [domain 机会/执行事件模型]
// @Output 提供: [执行前风险检查与风险拒单执行事件构造]
// @Pos 【身份】 应用层风险守卫模块。
//      【权力】 在执行前根据硬约束判定允许或拒绝，并产出可持久化拒单事件。
//      【约束】 仅做本地规则判定，不访问外部系统，不触发真实交易行为。

use domain::{ExecutionEvent, ExecutionStatus, OpportunityEvent};
use rust_decimal::Decimal;
use std::collections::{HashMap, HashSet};

#[derive(Debug, Clone)]
pub struct RiskGuardConfig {
    pub max_order_size: Decimal,
    pub max_total_exposure: Decimal,
    pub cooldown_ms: u64,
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

#[derive(Debug, Default)]
pub struct RiskGuard {
    total_exposure: Decimal,
    last_submit_by_market: HashMap<String, i64>,
    consecutive_rejections: u32,
}

impl RiskGuard {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn evaluate(
        &mut self,
        cfg: &RiskGuardConfig,
        opp: &OpportunityEvent,
        order_size: Decimal,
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

        let projected_exposure = self.total_exposure + order_size;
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
        RiskDecision::Allow { order_size }
    }

    pub fn evaluate_bundle(
        &mut self,
        cfg: &RiskGuardConfig,
        _opp: &OpportunityEvent,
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
        let mut touched_markets = HashSet::new();
        for leg in legs {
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
        }

        let projected_exposure = self.total_exposure + bundle_total_order_size;
        if projected_exposure > cfg.max_total_exposure {
            return RiskDecision::Reject {
                code: "RISK_MAX_TOTAL_EXPOSURE",
                reason: format!(
                    "projected_exposure={} exceeds max_total_exposure={} (bundle_total_order_size={})",
                    projected_exposure, cfg.max_total_exposure, bundle_total_order_size
                ),
                order_size: bundle_total_order_size,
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

        for market_id in touched_markets {
            self.last_submit_by_market.insert(market_id, now_ms);
        }
        RiskDecision::Allow {
            order_size: bundle_total_order_size,
        }
    }

    pub fn on_execution_outcome(&mut self, events: &[ExecutionEvent]) {
        let mut filled_by_order: HashMap<&str, Decimal> = HashMap::new();
        let mut terminal_rejected = false;

        for event in events {
            let current = filled_by_order
                .entry(event.order_id.as_str())
                .or_insert(Decimal::ZERO);
            if event.filled_size > *current {
                *current = event.filled_size;
            }

            if matches!(
                event.status,
                ExecutionStatus::Rejected | ExecutionStatus::Cancelled | ExecutionStatus::Expired
            ) {
                terminal_rejected = true;
            }
        }
        let total_filled: Decimal = filled_by_order.values().copied().sum();

        if total_filled > Decimal::ZERO {
            self.total_exposure += total_filled;
            self.consecutive_rejections = 0;
            return;
        }

        if terminal_rejected {
            self.consecutive_rejections = self.consecutive_rejections.saturating_add(1);
            return;
        }

        self.consecutive_rejections = 0;
    }

    pub fn total_exposure(&self) -> Decimal {
        self.total_exposure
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
    let order_id = format!("order-{}", opp.opportunity_id);
    ExecutionEvent {
        execution_event_id: format!("exec:{order_id}:rejected"),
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
        OpportunityEvent {
            opportunity_id: "opp-1".to_string(),
            run_id: "run-1".to_string(),
            strategy_id: "book_edge_v1".to_string(),
            market_id: market_id.to_string(),
            edge_bps: 10,
            confidence: Decimal::new(75, 2),
            reason: "test".to_string(),
            inputs: serde_json::json!({}),
            ts_decision_ms: 1,
        }
    }

    fn cfg() -> RiskGuardConfig {
        RiskGuardConfig {
            max_order_size: Decimal::new(10, 0),
            max_total_exposure: Decimal::new(20, 0),
            cooldown_ms: 1_000,
            circuit_breaker_rejections: 3,
        }
    }

    #[test]
    fn rejects_oversized_order() {
        let mut guard = RiskGuard::new();
        let decision = guard.evaluate(&cfg(), &sample_opp("m1"), Decimal::new(11, 0), 10_000);
        match decision {
            RiskDecision::Reject { code, .. } => assert_eq!(code, "RISK_MAX_ORDER_SIZE"),
            RiskDecision::Allow { .. } => panic!("must reject oversized order"),
        }
    }

    #[test]
    fn rejects_non_positive_order_size() {
        let mut guard = RiskGuard::new();
        let decision = guard.evaluate(&cfg(), &sample_opp("m1"), Decimal::ZERO, 10_000);
        match decision {
            RiskDecision::Reject { code, .. } => assert_eq!(code, "RISK_INVALID_ORDER_SIZE"),
            RiskDecision::Allow { .. } => panic!("must reject non-positive order size"),
        }
    }

    #[test]
    fn rejects_cooldown_active() {
        let mut guard = RiskGuard::new();
        let first = guard.evaluate(&cfg(), &sample_opp("m1"), Decimal::new(5, 0), 10_000);
        assert!(matches!(first, RiskDecision::Allow { .. }));

        let second = guard.evaluate(&cfg(), &sample_opp("m1"), Decimal::new(5, 0), 10_100);
        match second {
            RiskDecision::Reject { code, .. } => assert_eq!(code, "RISK_COOLDOWN_ACTIVE"),
            RiskDecision::Allow { .. } => panic!("must reject cooldown-active order"),
        }
    }

    #[test]
    fn rejects_total_exposure_limit() {
        let mut guard = RiskGuard::new();
        guard.on_execution_outcome(&[ExecutionEvent {
            execution_event_id: "e1".to_string(),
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

        let decision = guard.evaluate(&cfg(), &sample_opp("m2"), Decimal::new(1, 0), 20_000);
        match decision {
            RiskDecision::Reject { code, .. } => assert_eq!(code, "RISK_MAX_TOTAL_EXPOSURE"),
            RiskDecision::Allow { .. } => panic!("must reject exposure overflow"),
        }
    }

    #[test]
    fn rejects_when_circuit_open() {
        let mut guard = RiskGuard::new();
        for idx in 0..3 {
            let opp = sample_opp("m1");
            let ts = 10_000 + idx as i64;
            let rejected = match guard.evaluate(&cfg(), &opp, Decimal::new(11, 0), ts) {
                RiskDecision::Reject {
                    code, order_size, ..
                } => build_risk_rejection_event(&opp, order_size, code, ts),
                RiskDecision::Allow { .. } => panic!("must reject oversized order"),
            };
            guard.on_execution_outcome(&[rejected]);
        }
        let decision = guard.evaluate(&cfg(), &sample_opp("m1"), Decimal::new(1, 0), 10_000);
        match decision {
            RiskDecision::Reject { code, .. } => assert_eq!(code, "RISK_CIRCUIT_OPEN"),
            RiskDecision::Allow { .. } => panic!("must reject when circuit is open"),
        }
    }

    #[test]
    fn bundle_risk_checks_leg_and_total_limits() {
        let mut guard = RiskGuard::new();
        let decision = guard.evaluate_bundle(
            &cfg(),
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
            &cfg(),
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
        let mut guard = RiskGuard::new();
        guard.on_execution_outcome(&[
            ExecutionEvent {
                execution_event_id: "e1".to_string(),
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
}
