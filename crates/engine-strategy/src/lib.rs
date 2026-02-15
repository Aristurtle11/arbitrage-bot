// @Input 依赖: [domain 事件模型与 Strategy trait]
// @Output 提供: [占位机会检测策略实现]
// @Pos 【身份】 策略引擎层 MVP 占位实现。
//      【权力】 从行情事件生成机会事件。
//      【约束】 当前仅用于流程打通，不代表真实套利逻辑。

use domain::{now_ms, MarketEvent, OpportunityEvent, Strategy, StrategyContext, StrategyError};
use num_traits::ToPrimitive;
use rust_decimal::Decimal;
use tracing::debug;

pub struct PlaceholderStrategy {
    strategy_id: String,
    min_edge_bps: i64,
    next_id: u64,
}

impl PlaceholderStrategy {
    pub fn new(strategy_id: impl Into<String>, min_edge_bps: i64) -> Self {
        Self {
            strategy_id: strategy_id.into(),
            min_edge_bps,
            next_id: 1,
        }
    }

    fn next_opportunity_id(&mut self) -> String {
        let id = self.next_id;
        self.next_id += 1;
        format!("opp-{id}")
    }
}

impl Strategy for PlaceholderStrategy {
    fn on_market_event(
        &mut self,
        event: &MarketEvent,
        _ctx: &StrategyContext,
    ) -> Result<Vec<OpportunityEvent>, StrategyError> {
        let bid = event.best_bid.ok_or_else(|| {
            StrategyError::InvalidInput("best_bid missing for strategy decision".to_string())
        })?;
        let ask = event.best_ask.ok_or_else(|| {
            StrategyError::InvalidInput("best_ask missing for strategy decision".to_string())
        })?;

        if ask <= Decimal::ZERO {
            return Err(StrategyError::InvalidInput(
                "best_ask must be positive".to_string(),
            ));
        }

        let edge = ((bid - ask) / ask) * Decimal::new(10_000, 0);
        let edge_bps = edge.round_dp(0).to_i64().unwrap_or(0);

        debug!(
            event_id = %event.event_id,
            best_bid = %bid,
            best_ask = %ask,
            edge_bps,
            "strategy evaluated market event"
        );

        if edge_bps < self.min_edge_bps {
            return Ok(Vec::new());
        }

        let opp = OpportunityEvent {
            opportunity_id: self.next_opportunity_id(),
            run_id: event.run_id.clone(),
            strategy_id: self.strategy_id.clone(),
            market_id: event.market_id.clone(),
            edge_bps,
            confidence: Decimal::new(75, 2),
            reason: format!("edge {edge_bps} bps >= threshold {}", self.min_edge_bps),
            inputs: serde_json::json!({
                "event_id": event.event_id,
                "best_bid": bid,
                "best_ask": ask,
                "source_seq": event.source_seq,
            }),
            ts_decision_ms: now_ms(),
        };

        Ok(vec![opp])
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use domain::{DataSource, MarketEvent};

    #[test]
    fn emits_opportunity_on_positive_edge() {
        let mut strategy = PlaceholderStrategy::new("placeholder_v1", 1);
        let event = MarketEvent {
            event_id: "e1".to_string(),
            run_id: "run1".to_string(),
            source: DataSource::Ws,
            market_id: "m1".to_string(),
            outcome_id: None,
            best_bid: Some(Decimal::new(55, 2)),
            best_ask: Some(Decimal::new(50, 2)),
            last_trade: None,
            bid_size: None,
            ask_size: None,
            book_bids: vec![],
            book_asks: vec![],
            source_seq: Some(1),
            recovery_applied: false,
            ts_event_ms: 1,
            ts_ingest_ms: 2,
        };

        let out = strategy
            .on_market_event(
                &event,
                &StrategyContext {
                    run_id: "run1".to_string(),
                },
            )
            .expect("strategy should succeed");

        assert_eq!(out.len(), 1);
    }
}
