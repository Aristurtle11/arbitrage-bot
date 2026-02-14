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
use tracing::debug;

pub struct PaperExecutionEngine {
    fee_bps: i64,
    order_size: Decimal,
    next_id: u64,
    running: bool,
}

impl PaperExecutionEngine {
    pub fn new(fee_bps: i64, order_size: Decimal) -> Self {
        Self {
            fee_bps,
            order_size,
            next_id: 1,
            running: true,
        }
    }

    fn next_execution_id(&mut self) -> String {
        let id = self.next_id;
        self.next_id += 1;
        format!("exec-{id}")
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

        let fee_rate = Decimal::from(self.fee_bps) / Decimal::new(10_000, 0);
        let fee = fee_rate * self.order_size;
        let pnl = (Decimal::from(opp.edge_bps) / Decimal::new(10_000, 0)) * self.order_size - fee;
        let execution = ExecutionEvent {
            execution_event_id: self.next_execution_id(),
            order_id: format!("order-{}", opp.opportunity_id),
            order_size: self.order_size,
            status: ExecutionStatus::Filled,
            filled_size: self.order_size,
            avg_fill_price: None,
            fee,
            pnl_estimate: pnl,
            error_code: None,
            ts_execution_ms: domain::now_ms(),
        };

        debug!(
            opportunity_id = %opp.opportunity_id,
            execution_event_id = %execution.execution_event_id,
            fee = %execution.fee,
            pnl = %execution.pnl_estimate,
            "paper execution completed"
        );

        Ok(vec![execution])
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

    #[tokio::test]
    async fn returns_execution_event() {
        let mut engine = PaperExecutionEngine::new(0, Decimal::new(10, 0));
        let opp = OpportunityEvent {
            opportunity_id: "opp-1".to_string(),
            run_id: "run-1".to_string(),
            strategy_id: "s".to_string(),
            market_id: "m".to_string(),
            edge_bps: 100,
            confidence: Decimal::new(80, 2),
            reason: "test".to_string(),
            inputs: serde_json::json!({}),
            ts_decision_ms: 0,
        };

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
    }
}
