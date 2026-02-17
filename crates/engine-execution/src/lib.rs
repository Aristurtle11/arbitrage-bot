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
    market_id: String,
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
struct BundleExecutionInput {
    bundle_id: String,
    legs: Vec<BookExecutionInput>,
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
    trace: &'a ExecutionTraceContext,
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

#[derive(Debug, Clone)]
struct ExecutionTraceContext {
    opportunity_id: String,
    strategy_id: String,
    market_id: String,
    market_slug: Option<String>,
}

impl ExecutionTraceContext {
    fn from_opportunity(opp: &OpportunityEvent) -> Self {
        Self {
            opportunity_id: opp.opportunity_id.clone(),
            strategy_id: opp.strategy_id.clone(),
            market_id: opp.market_id.clone(),
            market_slug: extract_market_slug(opp),
        }
    }

    fn with_market_id(&self, market_id: impl Into<String>) -> Self {
        let mut next = self.clone();
        next.market_id = market_id.into();
        next
    }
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

fn extract_market_slug(opp: &OpportunityEvent) -> Option<String> {
    [
        ["runtime", "market_slug"].as_slice(),
        ["pair", "slug"].as_slice(),
        ["market", "slug"].as_slice(),
    ]
    .into_iter()
    .find_map(|path| {
        json_path(&opp.inputs, path)
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|value| !value.is_empty())
            .map(ToString::to_string)
    })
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
        market_id: opp.market_id.clone(),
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

fn parse_bundle_leg_execution_input(
    opp: &OpportunityEvent,
    leg: &Value,
    configured_order_size: Decimal,
    fee_bps: i64,
) -> Result<BookExecutionInput, ExecutionError> {
    let market_id = leg
        .get("market_id")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .unwrap_or(opp.market_id.as_str())
        .to_string();
    let side_raw = leg.get("side").and_then(Value::as_str).unwrap_or("buy");
    let side = Side::parse(side_raw)
        .ok_or_else(|| ExecutionError::InvalidOrder(format!("unsupported side: {side_raw}")))?;

    let entry_price = leg
        .get("entry_price")
        .and_then(parse_decimal)
        .or_else(|| match side {
            Side::Buy => leg
                .get("market_snapshot")
                .and_then(|v| v.get("best_ask"))
                .and_then(parse_decimal),
            Side::Sell => leg
                .get("market_snapshot")
                .and_then(|v| v.get("best_bid"))
                .and_then(parse_decimal),
        })
        .ok_or_else(|| {
            ExecutionError::InvalidOrder(format!(
                "missing entry_price in bundle leg for market_id={market_id}"
            ))
        })?;
    if entry_price <= Decimal::ZERO {
        return Err(ExecutionError::InvalidOrder(format!(
            "entry_price must be positive for bundle leg market_id={market_id}"
        )));
    }

    let suggested_size = leg.get("suggested_size").and_then(parse_decimal);
    let order_size = match suggested_size {
        Some(size) if size > Decimal::ZERO => configured_order_size.min(size),
        _ => configured_order_size,
    };
    if order_size <= Decimal::ZERO {
        return Err(ExecutionError::InvalidOrder(format!(
            "effective order_size must be positive for bundle leg market_id={market_id}"
        )));
    }

    let ttl_ms = leg
        .get("ttl_ms")
        .and_then(parse_u64)
        .or_else(|| json_path(&opp.inputs, &["signal", "ttl_ms"]).and_then(parse_u64))
        .unwrap_or(3_000);
    let edge_after_fee_bps = leg
        .get("edge_after_fee_bps")
        .and_then(parse_i64)
        .or_else(|| json_path(&opp.inputs, &["signal", "edge_after_fee_bps"]).and_then(parse_i64))
        .unwrap_or(opp.edge_bps);
    let gross_edge_bps = leg
        .get("gross_edge_bps")
        .and_then(parse_i64)
        .or_else(|| json_path(&opp.inputs, &["signal", "gross_edge_bps"]).and_then(parse_i64))
        .unwrap_or(edge_after_fee_bps + fee_bps);

    let leg_snapshot = leg.get("market_snapshot").unwrap_or(&Value::Null);
    let fallback_snapshot = json_path(&opp.inputs, &["market_snapshot"]).unwrap_or(&Value::Null);
    let bid_size = leg_snapshot
        .get("bid_size")
        .and_then(parse_decimal)
        .or_else(|| fallback_snapshot.get("bid_size").and_then(parse_decimal))
        .unwrap_or(Decimal::ZERO);
    let ask_size = leg_snapshot
        .get("ask_size")
        .and_then(parse_decimal)
        .or_else(|| fallback_snapshot.get("ask_size").and_then(parse_decimal))
        .unwrap_or(Decimal::ZERO);
    if bid_size < Decimal::ZERO || ask_size < Decimal::ZERO {
        return Err(ExecutionError::InvalidOrder(format!(
            "bundle leg market_snapshot size must be non-negative for market_id={market_id}"
        )));
    }

    Ok(BookExecutionInput {
        market_id,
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

fn parse_bundle_execution_input(
    opp: &OpportunityEvent,
    configured_order_size: Decimal,
    fee_bps: i64,
) -> Result<Option<BundleExecutionInput>, ExecutionError> {
    let Some(bundle_legs) = json_path(&opp.inputs, &["signal", "bundle_legs"]) else {
        return Ok(None);
    };
    let legs = bundle_legs.as_array().ok_or_else(|| {
        ExecutionError::InvalidOrder("signal.bundle_legs must be array".to_string())
    })?;
    if legs.len() < 2 {
        return Err(ExecutionError::InvalidOrder(
            "signal.bundle_legs must contain at least two legs".to_string(),
        ));
    }

    let bundle_id = json_path(&opp.inputs, &["bundle", "bundle_id"])
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(ToString::to_string)
        .unwrap_or_else(|| format!("bundle-{}", opp.opportunity_id));
    let mut parsed_legs = Vec::with_capacity(legs.len());
    for leg in legs {
        parsed_legs.push(parse_bundle_leg_execution_input(
            opp,
            leg,
            configured_order_size,
            fee_bps,
        )?);
    }

    Ok(Some(BundleExecutionInput {
        bundle_id,
        legs: parsed_legs,
    }))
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
        opportunity_id: args.trace.opportunity_id.clone(),
        strategy_id: args.trace.strategy_id.clone(),
        market_id: args.trace.market_id.clone(),
        market_slug: args.trace.market_slug.clone(),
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

#[derive(Debug, Clone)]
struct LegExecutionResult {
    events: Vec<ExecutionEvent>,
    terminal_status: ExecutionStatus,
    terminal_error_code: Option<&'static str>,
    order_size: Decimal,
    filled_size: Decimal,
    fee: Decimal,
    pnl_estimate: Decimal,
}

fn execute_single_leg(
    order_id: &str,
    input: &BookExecutionInput,
    trace: &ExecutionTraceContext,
    ts_base: i64,
    fee_rate: Decimal,
) -> LegExecutionResult {
    let fill_plan = decide_fill_plan(input);

    if matches!(fill_plan.decision, FillDecision::Rejected) {
        let rejected = build_execution_event(ExecutionEventArgs {
            trace,
            order_id,
            status: ExecutionStatus::Rejected,
            order_size: input.order_size,
            filled_size: Decimal::ZERO,
            avg_fill_price: None,
            fee: Decimal::ZERO,
            pnl_estimate: Decimal::ZERO,
            error_code: fill_plan.error_code,
            ts_execution_ms: ts_base,
        });
        return LegExecutionResult {
            events: vec![rejected],
            terminal_status: ExecutionStatus::Rejected,
            terminal_error_code: fill_plan.error_code,
            order_size: input.order_size,
            filled_size: Decimal::ZERO,
            fee: Decimal::ZERO,
            pnl_estimate: Decimal::ZERO,
        };
    }

    let mut events = Vec::new();
    events.push(build_execution_event(ExecutionEventArgs {
        trace,
        order_id,
        status: ExecutionStatus::Accepted,
        order_size: input.order_size,
        filled_size: Decimal::ZERO,
        avg_fill_price: None,
        fee: Decimal::ZERO,
        pnl_estimate: Decimal::ZERO,
        error_code: None,
        ts_execution_ms: ts_base,
    }));

    match fill_plan.decision {
        FillDecision::Filled => {
            let (fee, pnl) =
                compute_fee_and_pnl(fee_rate, input.gross_edge_bps, fill_plan.filled_size);
            events.push(build_execution_event(ExecutionEventArgs {
                trace,
                order_id,
                status: ExecutionStatus::Filled,
                order_size: input.order_size,
                filled_size: fill_plan.filled_size,
                avg_fill_price: Some(input.entry_price),
                fee,
                pnl_estimate: pnl,
                error_code: None,
                ts_execution_ms: ts_base + 1,
            }));
            LegExecutionResult {
                events,
                terminal_status: ExecutionStatus::Filled,
                terminal_error_code: None,
                order_size: input.order_size,
                filled_size: fill_plan.filled_size,
                fee,
                pnl_estimate: pnl,
            }
        }
        FillDecision::PartialThenCancelled | FillDecision::PartialThenExpired => {
            let (fee, pnl) =
                compute_fee_and_pnl(fee_rate, input.gross_edge_bps, fill_plan.filled_size);
            events.push(build_execution_event(ExecutionEventArgs {
                trace,
                order_id,
                status: ExecutionStatus::PartialFill,
                order_size: input.order_size,
                filled_size: fill_plan.filled_size,
                avg_fill_price: Some(input.entry_price),
                fee,
                pnl_estimate: pnl,
                error_code: None,
                ts_execution_ms: ts_base + 1,
            }));

            let terminal_status = if matches!(fill_plan.decision, FillDecision::PartialThenExpired)
            {
                ExecutionStatus::Expired
            } else {
                ExecutionStatus::Cancelled
            };
            events.push(build_execution_event(ExecutionEventArgs {
                trace,
                order_id,
                status: terminal_status.clone(),
                order_size: input.order_size,
                filled_size: fill_plan.filled_size,
                avg_fill_price: Some(input.entry_price),
                fee,
                pnl_estimate: pnl,
                error_code: fill_plan.error_code,
                ts_execution_ms: ts_base + 2,
            }));
            LegExecutionResult {
                events,
                terminal_status,
                terminal_error_code: fill_plan.error_code,
                order_size: input.order_size,
                filled_size: fill_plan.filled_size,
                fee,
                pnl_estimate: pnl,
            }
        }
        FillDecision::Cancelled | FillDecision::Expired => {
            let terminal_status = if matches!(fill_plan.decision, FillDecision::Expired) {
                ExecutionStatus::Expired
            } else {
                ExecutionStatus::Cancelled
            };
            events.push(build_execution_event(ExecutionEventArgs {
                trace,
                order_id,
                status: terminal_status.clone(),
                order_size: input.order_size,
                filled_size: Decimal::ZERO,
                avg_fill_price: None,
                fee: Decimal::ZERO,
                pnl_estimate: Decimal::ZERO,
                error_code: fill_plan.error_code,
                ts_execution_ms: ts_base + 1,
            }));
            LegExecutionResult {
                events,
                terminal_status,
                terminal_error_code: fill_plan.error_code,
                order_size: input.order_size,
                filled_size: Decimal::ZERO,
                fee: Decimal::ZERO,
                pnl_estimate: Decimal::ZERO,
            }
        }
        FillDecision::Rejected => unreachable!("rejected branch is handled before match"),
    }
}

fn execute_bundle(
    opp: &OpportunityEvent,
    input: &BundleExecutionInput,
    ts_base: i64,
    fee_rate: Decimal,
) -> Vec<ExecutionEvent> {
    let mut events = Vec::new();
    let mut leg_results = Vec::with_capacity(input.legs.len());
    let trace = ExecutionTraceContext::from_opportunity(opp);

    for (idx, leg) in input.legs.iter().enumerate() {
        let order_id = format!(
            "order-{}:leg-{}:{}",
            opp.opportunity_id,
            idx + 1,
            leg.market_id
        );
        let leg_trace = trace.with_market_id(leg.market_id.clone());
        let leg_result = execute_single_leg(
            &order_id,
            leg,
            &leg_trace,
            ts_base + (idx as i64 * 10),
            fee_rate,
        );
        events.extend(leg_result.events.clone());
        leg_results.push(leg_result);
    }

    let bundle_order_id = format!("order-{}:bundle", input.bundle_id);
    let bundle_order_size: Decimal = leg_results.iter().map(|leg| leg.order_size).sum();
    let bundle_filled_size: Decimal = leg_results.iter().map(|leg| leg.filled_size).sum();
    let bundle_fee: Decimal = leg_results.iter().map(|leg| leg.fee).sum();
    let bundle_pnl: Decimal = leg_results.iter().map(|leg| leg.pnl_estimate).sum();
    let any_rejected = leg_results
        .iter()
        .any(|leg| matches!(leg.terminal_status, ExecutionStatus::Rejected));
    let any_expired = leg_results
        .iter()
        .any(|leg| matches!(leg.terminal_status, ExecutionStatus::Expired));
    let all_filled = leg_results
        .iter()
        .all(|leg| matches!(leg.terminal_status, ExecutionStatus::Filled));
    let all_have_fill = leg_results
        .iter()
        .all(|leg| leg.filled_size > Decimal::ZERO);
    let bundle_ts_base = ts_base + (input.legs.len() as i64 * 10) + 1;

    events.push(build_execution_event(ExecutionEventArgs {
        trace: &trace,
        order_id: &bundle_order_id,
        status: ExecutionStatus::Accepted,
        order_size: bundle_order_size,
        filled_size: Decimal::ZERO,
        avg_fill_price: None,
        fee: Decimal::ZERO,
        pnl_estimate: Decimal::ZERO,
        error_code: None,
        ts_execution_ms: bundle_ts_base,
    }));

    if any_rejected {
        events.push(build_execution_event(ExecutionEventArgs {
            trace: &trace,
            order_id: &bundle_order_id,
            status: ExecutionStatus::Rejected,
            order_size: bundle_order_size,
            filled_size: bundle_filled_size,
            avg_fill_price: None,
            fee: bundle_fee,
            pnl_estimate: bundle_pnl,
            error_code: Some("EXECUTION_BUNDLE_LEG_REJECTED"),
            ts_execution_ms: bundle_ts_base + 1,
        }));
        return events;
    }

    if all_filled {
        events.push(build_execution_event(ExecutionEventArgs {
            trace: &trace,
            order_id: &bundle_order_id,
            status: ExecutionStatus::Filled,
            order_size: bundle_order_size,
            filled_size: bundle_filled_size,
            avg_fill_price: None,
            fee: bundle_fee,
            pnl_estimate: bundle_pnl,
            error_code: None,
            ts_execution_ms: bundle_ts_base + 1,
        }));
        return events;
    }

    if bundle_filled_size > Decimal::ZERO {
        events.push(build_execution_event(ExecutionEventArgs {
            trace: &trace,
            order_id: &bundle_order_id,
            status: ExecutionStatus::PartialFill,
            order_size: bundle_order_size,
            filled_size: bundle_filled_size,
            avg_fill_price: None,
            fee: bundle_fee,
            pnl_estimate: bundle_pnl,
            error_code: None,
            ts_execution_ms: bundle_ts_base + 1,
        }));
    }

    let terminal_status = if any_expired {
        ExecutionStatus::Expired
    } else {
        ExecutionStatus::Cancelled
    };
    let terminal_error = if any_expired {
        Some("EXECUTION_BUNDLE_TIMEOUT")
    } else if all_have_fill {
        Some("EXECUTION_BUNDLE_UNFILLED_REMAINDER")
    } else {
        leg_results
            .iter()
            .find_map(|leg| leg.terminal_error_code)
            .or(Some("EXECUTION_BUNDLE_UNFILLED_REMAINDER"))
    };

    events.push(build_execution_event(ExecutionEventArgs {
        trace: &trace,
        order_id: &bundle_order_id,
        status: terminal_status,
        order_size: bundle_order_size,
        filled_size: bundle_filled_size,
        avg_fill_price: None,
        fee: bundle_fee,
        pnl_estimate: bundle_pnl,
        error_code: terminal_error,
        ts_execution_ms: bundle_ts_base + 2,
    }));

    events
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

        let ts = domain::now_ms();
        let fee_rate = Decimal::from(self.fee_bps) / Decimal::new(10_000, 0);
        if let Some(bundle_input) =
            parse_bundle_execution_input(opp, self.order_size, self.fee_bps)?
        {
            let events = execute_bundle(opp, &bundle_input, ts, fee_rate);
            debug!(
                opportunity_id = %opp.opportunity_id,
                bundle_id = %bundle_input.bundle_id,
                legs = bundle_input.legs.len(),
                execution_events = events.len(),
                "paper bundle execution completed"
            );
            return Ok(events);
        }

        let input = parse_book_execution_input(opp, self.order_size, self.fee_bps)?;
        let order_id = format!("order-{}", opp.opportunity_id);
        let trace =
            ExecutionTraceContext::from_opportunity(opp).with_market_id(input.market_id.clone());
        let result = execute_single_leg(&order_id, &input, &trace, ts, fee_rate);
        let fill_plan = decide_fill_plan(&input);
        if matches!(result.terminal_status, ExecutionStatus::Rejected) {
            info!(
                opportunity_id = %opp.opportunity_id,
                order_id = %order_id,
                status = ?result.terminal_status,
                "paper order rejected"
            );
        }

        debug!(
            opportunity_id = %opp.opportunity_id,
            order_id = %order_id,
            market_id = %input.market_id,
            side = ?input.side,
            order_size = %input.order_size,
            filled_size = %result.filled_size,
            decision = ?fill_plan.decision,
            liquidity_ratio = %fill_plan.liquidity_ratio.round_dp(4),
            "paper execution completed"
        );

        Ok(result.events)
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

    fn sample_bundle_opp(
        leg_a_edge_bps: i64,
        leg_b_edge_bps: i64,
        bid_size: Decimal,
        ask_size: Decimal,
    ) -> OpportunityEvent {
        OpportunityEvent {
            opportunity_id: "bundle-opp-1".to_string(),
            run_id: "run-1".to_string(),
            strategy_id: "complement_arb_v1".to_string(),
            market_id: "leg-a".to_string(),
            edge_bps: leg_a_edge_bps.min(leg_b_edge_bps),
            confidence: Decimal::new(80, 2),
            reason: "bundle test".to_string(),
            inputs: serde_json::json!({
                "bundle": {
                    "bundle_id": "bundle-bundle-opp-1",
                    "atomicity": "all_or_cancel"
                },
                "signal": {
                    "bundle_legs": [
                        {
                            "market_id": "leg-a",
                            "side": "buy",
                            "entry_price": "0.43",
                            "gross_edge_bps": leg_a_edge_bps + 10,
                            "edge_after_fee_bps": leg_a_edge_bps,
                            "suggested_size": "5",
                            "ttl_ms": 3000,
                            "market_snapshot": {
                                "best_bid": "0.42",
                                "best_ask": "0.43",
                                "bid_size": bid_size.to_string(),
                                "ask_size": ask_size.to_string()
                            }
                        },
                        {
                            "market_id": "leg-b",
                            "side": "buy",
                            "entry_price": "0.55",
                            "gross_edge_bps": leg_b_edge_bps + 10,
                            "edge_after_fee_bps": leg_b_edge_bps,
                            "suggested_size": "5",
                            "ttl_ms": 3000,
                            "market_snapshot": {
                                "best_bid": "0.54",
                                "best_ask": "0.55",
                                "bid_size": bid_size.to_string(),
                                "ask_size": ask_size.to_string()
                            }
                        }
                    ]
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
    async fn execution_event_carries_market_trace_fields() {
        let mut engine = PaperExecutionEngine::new(0, Decimal::new(10, 0));
        let mut opp = sample_opp(100, "buy", Decimal::new(1, 0), Decimal::new(100, 0), 3_000);
        opp.inputs["runtime"] = serde_json::json!({
            "market_slug": "btc-updown-5m-1771305600"
        });
        let out = engine
            .on_opportunity(
                &opp,
                &ExecutionContext {
                    run_id: "run-1".to_string(),
                },
            )
            .await
            .expect("execution should pass");
        let terminal = out.last().expect("must emit terminal event");

        assert_eq!(terminal.opportunity_id, opp.opportunity_id);
        assert_eq!(terminal.strategy_id, opp.strategy_id);
        assert_eq!(terminal.market_id, opp.market_id);
        assert_eq!(
            terminal.market_slug.as_deref(),
            Some("btc-updown-5m-1771305600")
        );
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

    #[tokio::test]
    async fn emits_bundle_execution_timeline_for_two_legs() {
        let mut engine = PaperExecutionEngine::new(0, Decimal::new(10, 0));
        let opp = sample_bundle_opp(120, 90, Decimal::new(200, 0), Decimal::new(200, 0));
        let out = engine
            .on_opportunity(
                &opp,
                &ExecutionContext {
                    run_id: "run-1".to_string(),
                },
            )
            .await
            .expect("bundle execution should pass");

        let bundle_events: Vec<&ExecutionEvent> = out
            .iter()
            .filter(|event| event.order_id.ends_with(":bundle"))
            .collect();
        assert_eq!(bundle_events.len(), 2);
        assert_eq!(bundle_events[0].status, ExecutionStatus::Accepted);
        assert_eq!(bundle_events[1].status, ExecutionStatus::Filled);

        let leg_terminal = out
            .iter()
            .filter(|event| {
                event.order_id.contains(":leg-") && matches!(event.status, ExecutionStatus::Filled)
            })
            .count();
        assert_eq!(leg_terminal, 2, "both legs should be terminal filled");
    }

    #[tokio::test]
    async fn rejects_bundle_when_any_leg_is_rejected() {
        let mut engine = PaperExecutionEngine::new(0, Decimal::new(10, 0));
        let opp = sample_bundle_opp(120, 0, Decimal::new(20, 0), Decimal::new(20, 0));
        let out = engine
            .on_opportunity(
                &opp,
                &ExecutionContext {
                    run_id: "run-1".to_string(),
                },
            )
            .await
            .expect("bundle execution should complete with rejection");

        let bundle_rejected = out.iter().find(|event| {
            event.order_id.ends_with(":bundle") && event.status == ExecutionStatus::Rejected
        });
        assert!(bundle_rejected.is_some(), "bundle should be rejected");
        assert_eq!(
            bundle_rejected.and_then(|event| event.error_code.as_deref()),
            Some("EXECUTION_BUNDLE_LEG_REJECTED")
        );
    }
}
