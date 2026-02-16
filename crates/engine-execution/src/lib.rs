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
use serde_json::Value;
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
    Filled,
    PartialThenCancelled,
    PartialThenExpired,
    Cancelled,
    Expired,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Side {
    Buy,
    Sell,
}

impl Side {
    fn parse(raw: &str) -> Option<Self> {
        match raw {
            "buy" => Some(Self::Buy),
            "sell" => Some(Self::Sell),
            _ => None,
        }
    }
}

#[derive(Debug, Clone)]
struct BookExecutionInput {
    side: Side,
    order_size: Decimal,
    entry_price: Decimal,
    ttl_ms: u64,
    edge_after_fee_bps: i64,
    gross_edge_bps: i64,
    bid_size: Decimal,
    ask_size: Decimal,
}

#[derive(Debug, Clone)]
struct FillPlan {
    decision: FillDecision,
    filled_size: Decimal,
    error_code: Option<&'static str>,
    liquidity_ratio: Decimal,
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
    avg_fill_price: Option<Decimal>,
    fee: Decimal,
    pnl_estimate: Decimal,
    error_code: Option<&'a str>,
    ts_execution_ms: i64,
}

fn json_path<'a>(value: &'a Value, path: &[&str]) -> Option<&'a Value> {
    let mut current = value;
    for segment in path {
        current = current.get(*segment)?;
    }
    Some(current)
}

fn parse_decimal(value: &Value) -> Option<Decimal> {
    if let Some(raw) = value.as_str() {
        return raw.parse::<Decimal>().ok();
    }
    if let Some(raw) = value.as_i64() {
        return Some(Decimal::from(raw));
    }
    if let Some(raw) = value.as_u64() {
        return Some(Decimal::from(raw));
    }
    value.as_f64().and_then(Decimal::from_f64_retain)
}

fn parse_i64(value: &Value) -> Option<i64> {
    if let Some(raw) = value.as_i64() {
        return Some(raw);
    }
    if let Some(raw) = value.as_u64() {
        return i64::try_from(raw).ok();
    }
    if let Some(raw) = value.as_str() {
        return raw.parse::<i64>().ok();
    }
    None
}

fn parse_u64(value: &Value) -> Option<u64> {
    if let Some(raw) = value.as_u64() {
        return Some(raw);
    }
    if let Some(raw) = value.as_i64() {
        return u64::try_from(raw).ok();
    }
    if let Some(raw) = value.as_str() {
        return raw.parse::<u64>().ok();
    }
    None
}

fn read_decimal(value: &Value, path: &[&str], default: Decimal) -> Decimal {
    json_path(value, path)
        .and_then(parse_decimal)
        .unwrap_or(default)
}

fn parse_book_execution_input(
    opp: &OpportunityEvent,
    configured_order_size: Decimal,
    fee_bps: i64,
) -> Result<BookExecutionInput, ExecutionError> {
    let side_raw = json_path(&opp.inputs, &["signal", "side"])
        .and_then(Value::as_str)
        .unwrap_or("buy");
    let side = Side::parse(side_raw)
        .ok_or_else(|| ExecutionError::InvalidOrder(format!("unsupported side: {side_raw}")))?;

    let entry_price = json_path(&opp.inputs, &["signal", "entry_price"])
        .and_then(parse_decimal)
        .or_else(|| match side {
            Side::Buy => {
                json_path(&opp.inputs, &["market_snapshot", "best_bid"]).and_then(parse_decimal)
            }
            Side::Sell => {
                json_path(&opp.inputs, &["market_snapshot", "best_ask"]).and_then(parse_decimal)
            }
        })
        .ok_or_else(|| {
            ExecutionError::InvalidOrder("missing signal.entry_price for execution".to_string())
        })?;
    if entry_price <= Decimal::ZERO {
        return Err(ExecutionError::InvalidOrder(
            "entry_price must be positive".to_string(),
        ));
    }

    let suggested_size =
        json_path(&opp.inputs, &["signal", "suggested_size"]).and_then(parse_decimal);
    let order_size = match suggested_size {
        Some(size) if size > Decimal::ZERO => configured_order_size.min(size),
        _ => configured_order_size,
    };
    if order_size <= Decimal::ZERO {
        return Err(ExecutionError::InvalidOrder(
            "effective order_size must be positive".to_string(),
        ));
    }

    let ttl_ms = json_path(&opp.inputs, &["signal", "ttl_ms"])
        .and_then(parse_u64)
        .unwrap_or(3_000);
    let edge_after_fee_bps = json_path(&opp.inputs, &["signal", "edge_after_fee_bps"])
        .and_then(parse_i64)
        .unwrap_or(opp.edge_bps);
    let gross_edge_bps = json_path(&opp.inputs, &["signal", "gross_edge_bps"])
        .and_then(parse_i64)
        .unwrap_or(edge_after_fee_bps + fee_bps);

    let bid_size = read_decimal(&opp.inputs, &["market_snapshot", "bid_size"], Decimal::ZERO);
    let ask_size = read_decimal(&opp.inputs, &["market_snapshot", "ask_size"], Decimal::ZERO);
    if bid_size < Decimal::ZERO || ask_size < Decimal::ZERO {
        return Err(ExecutionError::InvalidOrder(
            "market_snapshot size must be non-negative".to_string(),
        ));
    }

    Ok(BookExecutionInput {
        side,
        order_size,
        entry_price,
        ttl_ms,
        edge_after_fee_bps,
        gross_edge_bps,
        bid_size,
        ask_size,
    })
}

fn decide_fill_plan(input: &BookExecutionInput) -> FillPlan {
    if input.edge_after_fee_bps <= 0 {
        return FillPlan {
            decision: FillDecision::Rejected,
            filled_size: Decimal::ZERO,
            error_code: Some("EXECUTION_INVALID_EDGE"),
            liquidity_ratio: Decimal::ZERO,
        };
    }

    let same_side_size = match input.side {
        Side::Buy => input.bid_size,
        Side::Sell => input.ask_size,
    };
    let opposite_side_size = match input.side {
        Side::Buy => input.ask_size,
        Side::Sell => input.bid_size,
    };

    let denominator = opposite_side_size + same_side_size + input.order_size;
    let liquidity_ratio = if denominator > Decimal::ZERO {
        ((opposite_side_size / denominator) * Decimal::new(2, 0)).min(Decimal::ONE)
    } else {
        Decimal::ZERO
    };

    if liquidity_ratio >= Decimal::new(95, 2) {
        return FillPlan {
            decision: FillDecision::Filled,
            filled_size: input.order_size,
            error_code: None,
            liquidity_ratio,
        };
    }

    if liquidity_ratio > Decimal::ZERO {
        let mut filled_size = (input.order_size * liquidity_ratio).round_dp(4);
        if filled_size <= Decimal::ZERO {
            filled_size = Decimal::new(1, 4).min(input.order_size);
        }
        let decision = if input.ttl_ms < 1_500 {
            FillDecision::PartialThenExpired
        } else {
            FillDecision::PartialThenCancelled
        };
        let error_code = if matches!(decision, FillDecision::PartialThenExpired) {
            Some("EXECUTION_TIMEOUT")
        } else {
            Some("EXECUTION_UNFILLED_REMAINDER")
        };
        return FillPlan {
            decision,
            filled_size,
            error_code,
            liquidity_ratio,
        };
    }

    let decision = if input.ttl_ms < 1_500 {
        FillDecision::Expired
    } else {
        FillDecision::Cancelled
    };
    let error_code = if matches!(decision, FillDecision::Expired) {
        Some("EXECUTION_TIMEOUT")
    } else {
        Some("EXECUTION_LIQUIDITY_UNAVAILABLE")
    };
    FillPlan {
        decision,
        filled_size: Decimal::ZERO,
        error_code,
        liquidity_ratio,
    }
}

fn build_execution_event(args: ExecutionEventArgs<'_>) -> ExecutionEvent {
    ExecutionEvent {
        execution_event_id: build_execution_event_id(args.order_id, &args.status),
        order_id: args.order_id.to_string(),
        order_size: args.order_size,
        status: args.status,
        filled_size: args.filled_size,
        avg_fill_price: args.avg_fill_price,
        fee: args.fee,
        pnl_estimate: args.pnl_estimate,
        error_code: args.error_code.map(ToString::to_string),
        ts_execution_ms: args.ts_execution_ms,
    }
}

fn compute_fee_and_pnl(
    fee_rate: Decimal,
    gross_edge_bps: i64,
    filled_size: Decimal,
) -> (Decimal, Decimal) {
    if filled_size <= Decimal::ZERO {
        return (Decimal::ZERO, Decimal::ZERO);
    }
    let fee = fee_rate * filled_size;
    let gross_edge_rate = Decimal::from(gross_edge_bps) / Decimal::new(10_000, 0);
    let pnl = gross_edge_rate * filled_size - fee;
    (fee, pnl)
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
        let input = parse_book_execution_input(opp, self.order_size, self.fee_bps)?;
        let fill_plan = decide_fill_plan(&input);
        let ts = domain::now_ms();
        let fee_rate = Decimal::from(self.fee_bps) / Decimal::new(10_000, 0);
        let mut events = Vec::new();

        if matches!(fill_plan.decision, FillDecision::Rejected) {
            let rejected = build_execution_event(ExecutionEventArgs {
                order_id: &order_id,
                status: ExecutionStatus::Rejected,
                order_size: input.order_size,
                filled_size: Decimal::ZERO,
                avg_fill_price: None,
                fee: Decimal::ZERO,
                pnl_estimate: Decimal::ZERO,
                error_code: fill_plan.error_code,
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
            order_size: input.order_size,
            filled_size: Decimal::ZERO,
            avg_fill_price: None,
            fee: Decimal::ZERO,
            pnl_estimate: Decimal::ZERO,
            error_code: None,
            ts_execution_ms: ts,
        });
        events.push(accepted);

        match fill_plan.decision {
            FillDecision::Filled => {
                let (fee, pnl) =
                    compute_fee_and_pnl(fee_rate, input.gross_edge_bps, fill_plan.filled_size);
                events.push(build_execution_event(ExecutionEventArgs {
                    order_id: &order_id,
                    status: ExecutionStatus::Filled,
                    order_size: input.order_size,
                    filled_size: fill_plan.filled_size,
                    avg_fill_price: Some(input.entry_price),
                    fee,
                    pnl_estimate: pnl,
                    error_code: None,
                    ts_execution_ms: ts + 1,
                }));
            }
            FillDecision::PartialThenCancelled | FillDecision::PartialThenExpired => {
                let (fee, pnl) =
                    compute_fee_and_pnl(fee_rate, input.gross_edge_bps, fill_plan.filled_size);
                events.push(build_execution_event(ExecutionEventArgs {
                    order_id: &order_id,
                    status: ExecutionStatus::PartialFill,
                    order_size: input.order_size,
                    filled_size: fill_plan.filled_size,
                    avg_fill_price: Some(input.entry_price),
                    fee,
                    pnl_estimate: pnl,
                    error_code: None,
                    ts_execution_ms: ts + 1,
                }));

                let terminal_status =
                    if matches!(fill_plan.decision, FillDecision::PartialThenExpired) {
                        ExecutionStatus::Expired
                    } else {
                        ExecutionStatus::Cancelled
                    };
                events.push(build_execution_event(ExecutionEventArgs {
                    order_id: &order_id,
                    status: terminal_status,
                    order_size: input.order_size,
                    filled_size: fill_plan.filled_size,
                    avg_fill_price: Some(input.entry_price),
                    fee,
                    pnl_estimate: pnl,
                    error_code: fill_plan.error_code,
                    ts_execution_ms: ts + 2,
                }));
            }
            FillDecision::Cancelled | FillDecision::Expired => {
                let terminal_status = if matches!(fill_plan.decision, FillDecision::Expired) {
                    ExecutionStatus::Expired
                } else {
                    ExecutionStatus::Cancelled
                };
                events.push(build_execution_event(ExecutionEventArgs {
                    order_id: &order_id,
                    status: terminal_status,
                    order_size: input.order_size,
                    filled_size: Decimal::ZERO,
                    avg_fill_price: None,
                    fee: Decimal::ZERO,
                    pnl_estimate: Decimal::ZERO,
                    error_code: fill_plan.error_code,
                    ts_execution_ms: ts + 1,
                }));
            }
            FillDecision::Rejected => {}
        }

        debug!(
            opportunity_id = %opp.opportunity_id,
            order_id = %order_id,
            side = ?input.side,
            order_size = %input.order_size,
            filled_size = %fill_plan.filled_size,
            decision = ?fill_plan.decision,
            liquidity_ratio = %fill_plan.liquidity_ratio.round_dp(4),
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

    fn sample_opp(
        edge_after_fee_bps: i64,
        side: &str,
        bid_size: Decimal,
        ask_size: Decimal,
        ttl_ms: u64,
    ) -> OpportunityEvent {
        OpportunityEvent {
            opportunity_id: "opp-1".to_string(),
            run_id: "run-1".to_string(),
            strategy_id: "book_edge_v1".to_string(),
            market_id: "market-1".to_string(),
            edge_bps: edge_after_fee_bps,
            confidence: Decimal::new(80, 2),
            reason: "test".to_string(),
            inputs: serde_json::json!({
                "signal": {
                    "side": side,
                    "entry_price": "0.50",
                    "target_price": "0.52",
                    "gross_edge_bps": edge_after_fee_bps + 10,
                    "edge_after_fee_bps": edge_after_fee_bps,
                    "suggested_size": "10",
                    "ttl_ms": ttl_ms
                },
                "market_snapshot": {
                    "best_bid": "0.50",
                    "best_ask": "0.52",
                    "bid_size": bid_size.to_string(),
                    "ask_size": ask_size.to_string()
                }
            }),
            ts_decision_ms: 0,
        }
    }

    #[tokio::test]
    async fn emits_accept_then_filled_on_strong_book_liquidity() {
        let mut engine = PaperExecutionEngine::new(0, Decimal::new(10, 0));
        let opp = sample_opp(100, "buy", Decimal::new(1, 0), Decimal::new(100, 0), 3_000);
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
    async fn emits_partial_fill_then_cancelled_on_moderate_liquidity() {
        let mut engine = PaperExecutionEngine::new(0, Decimal::new(10, 0));
        let opp = sample_opp(100, "buy", Decimal::new(20, 0), Decimal::new(10, 0), 3_000);
        let out = engine
            .on_opportunity(
                &opp,
                &ExecutionContext {
                    run_id: "run-1".to_string(),
                },
            )
            .await
            .expect("execution should pass");

        assert_eq!(out.len(), 3);
        assert_eq!(out[0].status, ExecutionStatus::Accepted);
        assert_eq!(out[1].status, ExecutionStatus::PartialFill);
        assert!(out[1].filled_size > Decimal::ZERO);
        assert!(out[1].filled_size < Decimal::new(10, 0));
        assert_eq!(out[2].status, ExecutionStatus::Cancelled);
        assert_eq!(
            out[2].error_code.as_deref(),
            Some("EXECUTION_UNFILLED_REMAINDER")
        );
        assert_eq!(out[2].filled_size, out[1].filled_size);
    }

    #[tokio::test]
    async fn emits_timeout_when_no_liquidity_and_short_ttl() {
        let mut engine = PaperExecutionEngine::new(0, Decimal::new(10, 0));
        let opp = sample_opp(100, "buy", Decimal::new(20, 0), Decimal::ZERO, 500);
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
        assert_eq!(out[1].status, ExecutionStatus::Expired);
        assert_eq!(out[1].error_code.as_deref(), Some("EXECUTION_TIMEOUT"));
    }

    #[tokio::test]
    async fn emits_rejected_for_non_positive_edge() {
        let mut engine = PaperExecutionEngine::new(0, Decimal::new(10, 0));
        let opp = sample_opp(0, "buy", Decimal::new(20, 0), Decimal::new(10, 0), 3_000);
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
        let opp = sample_opp(100, "buy", Decimal::new(20, 0), Decimal::new(10, 0), 3_000);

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
                &sample_opp(100, "buy", Decimal::new(1, 0), Decimal::new(100, 0), 3_000),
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
