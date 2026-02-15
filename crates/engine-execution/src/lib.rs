// @Input 依赖: [domain 执行契约与机会事件]
// @Output 提供: [paper trading 执行引擎]
// @Pos 【身份】 执行层 MVP 模拟引擎。
//      【权力】 将机会事件转换为模拟执行事件。
//      【约束】 严格限制为 paper 模式，不触发真实下单。

use async_trait::async_trait;
use domain::{
    ExecutionContext, ExecutionEngine, ExecutionError, ExecutionEvent, ExecutionStatus,
    OpportunityEvent,
};
use rust_decimal::Decimal;
use tracing::{debug, info};

pub struct PaperExecutionEngine {
    fee_bps: i64,
    order_size: Decimal,
    running: bool,
}

impl PaperExecutionEngine {
    pub fn new(fee_bps: i64, order_size: Decimal) -> Self {
        Self {
            fee_bps,
            order_size,
            running: true,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum FillDecision {
    Rejected,
    Cancelled,
    PartialFill,
    Filled,
}

fn build_execution_event_id(order_id: &str, status: &ExecutionStatus) -> String {
    let suffix = match status {
        ExecutionStatus::Accepted => "accepted",
        ExecutionStatus::PartialFill => "partial_fill",
        ExecutionStatus::Filled => "filled",
        ExecutionStatus::Cancelled => "cancelled",
        ExecutionStatus::Rejected => "rejected",
        ExecutionStatus::Expired => "expired",
    };
    format!("exec:{order_id}:{suffix}")
}

struct ExecutionEventArgs<'a> {
    order_id: &'a str,
    status: ExecutionStatus,
    order_size: Decimal,
    filled_size: Decimal,
    fee: Decimal,
    pnl_estimate: Decimal,
    error_code: Option<&'a str>,
    ts_execution_ms: i64,
}

fn decide_fill_path(opp: &OpportunityEvent) -> FillDecision {
    if opp.edge_bps <= 0 {
        return FillDecision::Rejected;
    }

    if opp.confidence < Decimal::new(60, 2) {
        return FillDecision::Cancelled;
    }

    if opp.confidence < Decimal::new(85, 2) {
        return FillDecision::PartialFill;
    }

    FillDecision::Filled
}

fn build_execution_event(args: ExecutionEventArgs<'_>) -> ExecutionEvent {
    ExecutionEvent {
        execution_event_id: build_execution_event_id(args.order_id, &args.status),
        order_id: args.order_id.to_string(),
        order_size: args.order_size,
        status: args.status,
        filled_size: args.filled_size,
        avg_fill_price: None,
        fee: args.fee,
        pnl_estimate: args.pnl_estimate,
        error_code: args.error_code.map(ToString::to_string),
        ts_execution_ms: args.ts_execution_ms,
    }
}

#[async_trait]
impl ExecutionEngine for PaperExecutionEngine {
    async fn on_opportunity(
        &mut self,
        opp: &OpportunityEvent,
        _ctx: &ExecutionContext,
    ) -> Result<Vec<ExecutionEvent>, ExecutionError> {
        if !self.running {
            return Err(ExecutionError::InvalidOrder(
                "execution engine has been shutdown".to_string(),
            ));
        }

        if self.order_size <= Decimal::ZERO {
            return Err(ExecutionError::InvalidOrder(
                "order_size must be positive".to_string(),
            ));
        }

        let order_id = format!("order-{}", opp.opportunity_id);
        let fill_decision = decide_fill_path(opp);
        let ts = domain::now_ms();
        let fee_rate = Decimal::from(self.fee_bps) / Decimal::new(10_000, 0);
        let mut events = Vec::new();

        if fill_decision == FillDecision::Rejected {
            let rejected = build_execution_event(ExecutionEventArgs {
                order_id: &order_id,
                status: ExecutionStatus::Rejected,
                order_size: self.order_size,
                filled_size: Decimal::ZERO,
                fee: Decimal::ZERO,
                pnl_estimate: Decimal::ZERO,
                error_code: Some("EXECUTION_INVALID_EDGE"),
                ts_execution_ms: ts,
            });
            info!(
                opportunity_id = %opp.opportunity_id,
                order_id = %rejected.order_id,
                execution_event_id = %rejected.execution_event_id,
                status = ?rejected.status,
                "paper order rejected"
            );
            return Ok(vec![rejected]);
        }

        let accepted = build_execution_event(ExecutionEventArgs {
            order_id: &order_id,
            status: ExecutionStatus::Accepted,
            order_size: self.order_size,
            filled_size: Decimal::ZERO,
            fee: Decimal::ZERO,
            pnl_estimate: Decimal::ZERO,
            error_code: None,
            ts_execution_ms: ts,
        });
        events.push(accepted);

        let filled_size = match fill_decision {
            FillDecision::Filled => self.order_size,
            FillDecision::PartialFill => self.order_size / Decimal::new(2, 0),
            FillDecision::Cancelled | FillDecision::Rejected => Decimal::ZERO,
        };
        let fee = fee_rate * filled_size;
        let pnl = (Decimal::from(opp.edge_bps) / Decimal::new(10_000, 0)) * filled_size - fee;
        let final_status = match fill_decision {
            FillDecision::Filled => ExecutionStatus::Filled,
            FillDecision::PartialFill => ExecutionStatus::PartialFill,
            FillDecision::Cancelled => ExecutionStatus::Cancelled,
            FillDecision::Rejected => ExecutionStatus::Rejected,
        };
        let final_error = if matches!(fill_decision, FillDecision::Cancelled) {
            Some("EXECUTION_CONFIDENCE_LOW")
        } else {
            None
        };
        let terminal = build_execution_event(ExecutionEventArgs {
            order_id: &order_id,
            status: final_status,
            order_size: self.order_size,
            filled_size,
            fee,
            pnl_estimate: pnl,
            error_code: final_error,
            ts_execution_ms: ts + 1,
        });
        events.push(terminal);

        debug!(
            opportunity_id = %opp.opportunity_id,
            order_id = %order_id,
            decision = ?fill_decision,
            fee = %fee,
            pnl = %pnl,
            "paper execution completed"
        );

        Ok(events)
    }

    async fn shutdown(&mut self, _deadline_ms: u64) -> Result<(), ExecutionError> {
        self.running = false;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use domain::OpportunityEvent;

    fn sample_opp(edge_bps: i64, confidence: Decimal) -> OpportunityEvent {
        OpportunityEvent {
            opportunity_id: "opp-1".to_string(),
            run_id: "run-1".to_string(),
            strategy_id: "s".to_string(),
            market_id: "m".to_string(),
            edge_bps,
            confidence,
            reason: "test".to_string(),
            inputs: serde_json::json!({}),
            ts_decision_ms: 0,
        }
    }

    #[tokio::test]
    async fn emits_accept_then_partial_fill_for_mid_confidence() {
        let mut engine = PaperExecutionEngine::new(0, Decimal::new(10, 0));
        let opp = sample_opp(100, Decimal::new(75, 2));
        let out = engine
            .on_opportunity(
                &opp,
                &ExecutionContext {
                    run_id: "run-1".to_string(),
                },
            )
            .await
            .expect("execution should pass");

        assert_eq!(out.len(), 2);
        assert_eq!(out[0].status, ExecutionStatus::Accepted);
        assert_eq!(out[1].status, ExecutionStatus::PartialFill);
        assert_eq!(out[1].filled_size, Decimal::new(5, 0));
    }

    #[tokio::test]
    async fn emits_accept_then_filled_for_high_confidence() {
        let mut engine = PaperExecutionEngine::new(0, Decimal::new(10, 0));
        let opp = sample_opp(100, Decimal::new(95, 2));
        let out = engine
            .on_opportunity(
                &opp,
                &ExecutionContext {
                    run_id: "run-1".to_string(),
                },
            )
            .await
            .expect("execution should pass");

        assert_eq!(out.len(), 2);
        assert_eq!(out[0].status, ExecutionStatus::Accepted);
        assert_eq!(out[1].status, ExecutionStatus::Filled);
        assert_eq!(out[1].filled_size, Decimal::new(10, 0));
    }

    #[tokio::test]
    async fn emits_rejected_for_non_positive_edge() {
        let mut engine = PaperExecutionEngine::new(0, Decimal::new(10, 0));
        let opp = sample_opp(0, Decimal::new(90, 2));
        let out = engine
            .on_opportunity(
                &opp,
                &ExecutionContext {
                    run_id: "run-1".to_string(),
                },
            )
            .await
            .expect("execution should pass");

        assert_eq!(out.len(), 1);
        assert_eq!(out[0].status, ExecutionStatus::Rejected);
        assert_eq!(out[0].error_code.as_deref(), Some("EXECUTION_INVALID_EDGE"));
    }

    #[tokio::test]
    async fn deterministic_event_ids_for_same_opportunity() {
        let mut engine = PaperExecutionEngine::new(0, Decimal::new(10, 0));
        let opp = sample_opp(100, Decimal::new(95, 2));

        let first = engine
            .on_opportunity(
                &opp,
                &ExecutionContext {
                    run_id: "run-1".to_string(),
                },
            )
            .await
            .expect("first execution should pass");

        let second = engine
            .on_opportunity(
                &opp,
                &ExecutionContext {
                    run_id: "run-1".to_string(),
                },
            )
            .await
            .expect("second execution should pass");

        assert_eq!(first.len(), second.len());
        for (a, b) in first.iter().zip(second.iter()) {
            assert_eq!(a.execution_event_id, b.execution_event_id);
            assert_eq!(a.status, b.status);
            assert_eq!(a.order_id, b.order_id);
        }
    }

    #[tokio::test]
    async fn returns_error_after_shutdown() {
        let mut engine = PaperExecutionEngine::new(0, Decimal::new(10, 0));
        engine.shutdown(1_000).await.expect("shutdown should pass");

        let err = engine
            .on_opportunity(
                &sample_opp(100, Decimal::new(95, 2)),
                &ExecutionContext {
                    run_id: "run-1".to_string(),
                },
            )
            .await
            .expect_err("must fail after shutdown");
        assert!(err
            .to_string()
            .contains("execution engine has been shutdown"));
    }
}
