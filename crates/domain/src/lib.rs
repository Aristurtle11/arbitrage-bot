// @Input 依赖: [Rust core libs, serde, async-trait]
// @Output 提供: [领域模型、错误模型、核心 trait 契约]
// @Pos 【身份】 领域层核心定义文件，约束跨 crate 的共享语义。
//      【权力】 定义事件模型、接口契约与标准错误类型。
//      【约束】 不包含外部基础设施实现，仅提供抽象与通用模型。

use async_trait::async_trait;
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::HashMap;
use std::time::{SystemTime, UNIX_EPOCH};
use thiserror::Error;

pub type RunId = String;
pub type EventId = String;
pub type MarketId = String;
pub type OutcomeId = String;
pub type SourceSeq = u64;
pub type IdempotencyKey = String;

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct OrderBookLevel {
    pub price: Decimal,
    pub size: Decimal,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DataSource {
    Ws,
    Rest,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RawMarketMessage {
    pub event_id: EventId,
    pub run_id: RunId,
    pub source: DataSource,
    pub market_id: MarketId,
    pub outcome_id: Option<OutcomeId>,
    pub best_bid: Option<Decimal>,
    pub best_ask: Option<Decimal>,
    pub last_trade: Option<Decimal>,
    pub bid_size: Option<Decimal>,
    pub ask_size: Option<Decimal>,
    pub book_bids: Vec<OrderBookLevel>,
    pub book_asks: Vec<OrderBookLevel>,
    pub source_seq: Option<SourceSeq>,
    pub recovery_applied: bool,
    pub ts_event_ms: i64,
    pub ts_ingest_ms: i64,
}

pub type OrderedRawMessage = RawMarketMessage;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MarketEvent {
    pub event_id: EventId,
    pub run_id: RunId,
    pub source: DataSource,
    pub market_id: MarketId,
    pub outcome_id: Option<OutcomeId>,
    pub best_bid: Option<Decimal>,
    pub best_ask: Option<Decimal>,
    pub last_trade: Option<Decimal>,
    pub bid_size: Option<Decimal>,
    pub ask_size: Option<Decimal>,
    pub book_bids: Vec<OrderBookLevel>,
    pub book_asks: Vec<OrderBookLevel>,
    pub source_seq: Option<SourceSeq>,
    pub recovery_applied: bool,
    pub ts_event_ms: i64,
    pub ts_ingest_ms: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OpportunityEvent {
    pub opportunity_id: String,
    pub run_id: RunId,
    pub strategy_id: String,
    pub market_id: MarketId,
    pub edge_bps: i64,
    pub confidence: Decimal,
    pub reason: String,
    pub inputs: Value,
    pub ts_decision_ms: i64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OpportunitySide {
    Buy,
    Sell,
}

impl OpportunitySide {
    pub fn parse(raw: &str) -> Option<Self> {
        match raw {
            "buy" => Some(Self::Buy),
            "sell" => Some(Self::Sell),
            _ => None,
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Buy => "buy",
            Self::Sell => "sell",
        }
    }
}

#[derive(Debug, Clone, Default)]
pub struct OpportunityMarketSnapshot {
    pub best_bid: Option<Decimal>,
    pub best_ask: Option<Decimal>,
    pub bid_size: Option<Decimal>,
    pub ask_size: Option<Decimal>,
}

#[derive(Debug, Clone, Default)]
pub struct OpportunityBundleLeg {
    pub market_id: Option<String>,
    pub side: Option<OpportunitySide>,
    pub entry_price: Option<Decimal>,
    pub gross_edge_bps: Option<i64>,
    pub edge_after_fee_bps: Option<i64>,
    pub suggested_size: Option<Decimal>,
    pub ttl_ms: Option<u64>,
    pub market_snapshot: OpportunityMarketSnapshot,
}

#[derive(Debug, Clone, Default)]
pub struct OpportunitySignal {
    pub side: Option<OpportunitySide>,
    pub force_exit: bool,
    pub entry_price: Option<Decimal>,
    pub target_price: Option<Decimal>,
    pub gross_edge_bps: Option<i64>,
    pub edge_after_fee_bps: Option<i64>,
    pub suggested_size: Option<Decimal>,
    pub ttl_ms: Option<u64>,
    pub bundle_legs_present: bool,
    pub bundle_legs_invalid_type: bool,
    pub bundle_legs: Vec<OpportunityBundleLeg>,
}

#[derive(Debug, Clone, Default)]
pub struct OpportunityRuntime {
    pub market_slug: Option<String>,
    pub active_market_option_labels: HashMap<String, String>,
    pub active_market_end_ts_ms: HashMap<String, i64>,
}

#[derive(Debug, Clone, Default)]
pub struct OpportunityPair {
    pub slug: Option<String>,
    pub dominant_market_id: Option<String>,
    pub hedge_market_id: Option<String>,
    pub dominant_outcome_id: Option<String>,
    pub hedge_outcome_id: Option<String>,
    pub dominant_label: Option<String>,
    pub hedge_label: Option<String>,
    pub end_ts_ms: Option<i64>,
}

#[derive(Debug, Clone, Default)]
pub struct OpportunityBundle {
    pub bundle_id: Option<String>,
}

#[derive(Debug, Clone, Default)]
pub struct OpportunityLeg {
    pub market_id: Option<String>,
    pub outcome_id: Option<String>,
    pub option_label: Option<String>,
}

#[derive(Debug, Clone, Default)]
pub struct OpportunityPayload {
    pub strategy_version: Option<String>,
    pub signal: OpportunitySignal,
    pub runtime: OpportunityRuntime,
    pub pair: OpportunityPair,
    pub bundle: OpportunityBundle,
    pub market_snapshot: OpportunityMarketSnapshot,
    pub legs: Vec<OpportunityLeg>,
}

impl OpportunityPayload {
    pub fn from_inputs(inputs: &Value) -> Self {
        let strategy_version = json_string_at(inputs, &["strategy_version"]);
        let signal = OpportunitySignal::from_value(json_value_at(inputs, &["signal"]));
        let runtime = OpportunityRuntime::from_value(json_value_at(inputs, &["runtime"]));
        let pair = OpportunityPair::from_value(json_value_at(inputs, &["pair"]));
        let bundle = OpportunityBundle::from_value(json_value_at(inputs, &["bundle"]));
        let market_snapshot =
            OpportunityMarketSnapshot::from_value(json_value_at(inputs, &["market_snapshot"]));
        let legs = json_value_at(inputs, &["legs"])
            .and_then(Value::as_array)
            .map(|items| items.iter().map(OpportunityLeg::from_value).collect())
            .unwrap_or_default();

        Self {
            strategy_version,
            signal,
            runtime,
            pair,
            bundle,
            market_snapshot,
            legs,
        }
    }

    pub fn market_slug(&self) -> Option<String> {
        self.runtime
            .market_slug
            .clone()
            .or_else(|| self.pair.slug.clone())
    }
}

impl OpportunitySignal {
    fn from_value(value: Option<&Value>) -> Self {
        let bundle_legs_raw = value.and_then(|v| json_value_at(v, &["bundle_legs"]));
        let bundle_legs_present = bundle_legs_raw.is_some();
        let (bundle_legs_invalid_type, bundle_legs) = match bundle_legs_raw {
            Some(Value::Array(items)) => (
                false,
                items.iter().map(OpportunityBundleLeg::from_value).collect(),
            ),
            Some(_) => (true, Vec::new()),
            None => (false, Vec::new()),
        };

        Self {
            side: value
                .and_then(|v| json_string_at(v, &["side"]))
                .and_then(|v| OpportunitySide::parse(v.as_str())),
            force_exit: value
                .and_then(|v| json_value_at(v, &["force_exit"]))
                .and_then(json_bool)
                .unwrap_or(false),
            entry_price: value
                .and_then(|v| json_value_at(v, &["entry_price"]))
                .and_then(json_decimal),
            target_price: value
                .and_then(|v| json_value_at(v, &["target_price"]))
                .and_then(json_decimal),
            gross_edge_bps: value
                .and_then(|v| json_value_at(v, &["gross_edge_bps"]))
                .and_then(json_i64),
            edge_after_fee_bps: value
                .and_then(|v| json_value_at(v, &["edge_after_fee_bps"]))
                .and_then(json_i64),
            suggested_size: value
                .and_then(|v| json_value_at(v, &["suggested_size"]))
                .and_then(json_decimal),
            ttl_ms: value
                .and_then(|v| json_value_at(v, &["ttl_ms"]))
                .and_then(json_u64),
            bundle_legs_present,
            bundle_legs_invalid_type,
            bundle_legs,
        }
    }
}

impl OpportunityBundleLeg {
    fn from_value(value: &Value) -> Self {
        Self {
            market_id: json_string_at(value, &["market_id"]),
            side: json_string_at(value, &["side"]).and_then(|v| OpportunitySide::parse(v.as_str())),
            entry_price: json_value_at(value, &["entry_price"]).and_then(json_decimal),
            gross_edge_bps: json_value_at(value, &["gross_edge_bps"]).and_then(json_i64),
            edge_after_fee_bps: json_value_at(value, &["edge_after_fee_bps"]).and_then(json_i64),
            suggested_size: json_value_at(value, &["suggested_size"]).and_then(json_decimal),
            ttl_ms: json_value_at(value, &["ttl_ms"]).and_then(json_u64),
            market_snapshot: OpportunityMarketSnapshot::from_value(json_value_at(
                value,
                &["market_snapshot"],
            )),
        }
    }
}

impl OpportunityRuntime {
    fn from_value(value: Option<&Value>) -> Self {
        Self {
            market_slug: value.and_then(|v| json_string_at(v, &["market_slug"])),
            active_market_option_labels: value
                .and_then(|v| json_value_at(v, &["active_market_option_labels"]))
                .and_then(Value::as_object)
                .map(|map| {
                    map.iter()
                        .filter_map(|(k, v)| {
                            v.as_str()
                                .map(str::trim)
                                .filter(|raw| !raw.is_empty())
                                .map(|raw| (k.clone(), raw.to_string()))
                        })
                        .collect()
                })
                .unwrap_or_default(),
            active_market_end_ts_ms: value
                .and_then(|v| json_value_at(v, &["active_market_end_ts_ms"]))
                .and_then(Value::as_object)
                .map(|map| {
                    map.iter()
                        .filter_map(|(k, v)| json_i64(v).map(|ts| (k.clone(), ts)))
                        .collect()
                })
                .unwrap_or_default(),
        }
    }
}

impl OpportunityPair {
    fn from_value(value: Option<&Value>) -> Self {
        let Some(value) = value else {
            return Self::default();
        };

        Self {
            slug: json_string_at(value, &["slug"]),
            dominant_market_id: json_string_at(value, &["dominant_market_id"]),
            hedge_market_id: json_string_at(value, &["hedge_market_id"]),
            dominant_outcome_id: json_string_at(value, &["dominant_outcome_id"]),
            hedge_outcome_id: json_string_at(value, &["hedge_outcome_id"]),
            dominant_label: json_string_at(value, &["dominant_label"]),
            hedge_label: json_string_at(value, &["hedge_label"]),
            end_ts_ms: json_value_at(value, &["end_ts_ms"]).and_then(json_i64),
        }
    }
}

impl OpportunityBundle {
    fn from_value(value: Option<&Value>) -> Self {
        Self {
            bundle_id: value.and_then(|v| json_string_at(v, &["bundle_id"])),
        }
    }
}

impl OpportunityLeg {
    fn from_value(value: &Value) -> Self {
        Self {
            market_id: json_string_at(value, &["market_id"]),
            outcome_id: json_string_at(value, &["outcome_id"]),
            option_label: json_string_at(value, &["option_label"]),
        }
    }
}

impl OpportunityMarketSnapshot {
    fn from_value(value: Option<&Value>) -> Self {
        let Some(value) = value else {
            return Self::default();
        };

        Self {
            best_bid: json_value_at(value, &["best_bid"]).and_then(json_decimal),
            best_ask: json_value_at(value, &["best_ask"]).and_then(json_decimal),
            bid_size: json_value_at(value, &["bid_size"]).and_then(json_decimal),
            ask_size: json_value_at(value, &["ask_size"]).and_then(json_decimal),
        }
    }
}

impl OpportunityEvent {
    pub fn typed_payload(&self) -> OpportunityPayload {
        OpportunityPayload::from_inputs(&self.inputs)
    }
}

fn json_value_at<'a>(value: &'a Value, path: &[&str]) -> Option<&'a Value> {
    let mut cursor = value;
    for segment in path {
        cursor = cursor.get(*segment)?;
    }
    Some(cursor)
}

fn json_string_at(value: &Value, path: &[&str]) -> Option<String> {
    json_value_at(value, path)
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|raw| !raw.is_empty())
        .map(ToString::to_string)
}

fn json_decimal(value: &Value) -> Option<Decimal> {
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

fn json_i64(value: &Value) -> Option<i64> {
    if let Some(raw) = value.as_i64() {
        return Some(raw);
    }
    if let Some(raw) = value.as_u64() {
        return i64::try_from(raw).ok();
    }
    value.as_str().and_then(|raw| raw.parse::<i64>().ok())
}

fn json_u64(value: &Value) -> Option<u64> {
    if let Some(raw) = value.as_u64() {
        return Some(raw);
    }
    if let Some(raw) = value.as_i64() {
        return u64::try_from(raw).ok();
    }
    value.as_str().and_then(|raw| raw.parse::<u64>().ok())
}

fn json_bool(value: &Value) -> Option<bool> {
    if let Some(raw) = value.as_bool() {
        return Some(raw);
    }
    value
        .as_str()
        .and_then(|raw| match raw.trim().to_ascii_lowercase().as_str() {
            "true" | "1" => Some(true),
            "false" | "0" => Some(false),
            _ => None,
        })
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SimOrderIntent {
    pub order_id: String,
    pub run_id: RunId,
    pub opportunity_id: String,
    pub market_id: MarketId,
    pub side: String,
    pub price: Decimal,
    pub size: Decimal,
    pub max_slippage_bps: i64,
    pub ts_submit_ms: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum ExecutionStatus {
    Accepted,
    PartialFill,
    Filled,
    Cancelled,
    Rejected,
    Expired,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ExecutionEvent {
    pub execution_event_id: String,
    #[serde(default)]
    pub opportunity_id: String,
    #[serde(default)]
    pub strategy_id: String,
    #[serde(default)]
    pub market_id: MarketId,
    #[serde(default)]
    pub market_slug: Option<String>,
    pub order_id: String,
    pub order_size: Decimal,
    pub status: ExecutionStatus,
    pub filled_size: Decimal,
    pub avg_fill_price: Option<Decimal>,
    pub fee: Decimal,
    pub pnl_estimate: Decimal,
    pub error_code: Option<String>,
    pub ts_execution_ms: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum EventType {
    Market,
    Opportunity,
    Execution,
    System,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StoredEvent {
    pub stored_event_id: String,
    pub run_id: RunId,
    pub event_type: EventType,
    pub idempotency_key: IdempotencyKey,
    pub payload: Value,
    pub ts_persist_ms: i64,
}

impl StoredEvent {
    pub fn from_market(run_id: &str, event: &MarketEvent) -> Self {
        Self {
            stored_event_id: format!("market:{}", event.event_id),
            run_id: run_id.to_string(),
            event_type: EventType::Market,
            idempotency_key: format!("market:{}", event.event_id),
            payload: serde_json::json!(event),
            ts_persist_ms: now_ms(),
        }
    }

    pub fn from_opportunity(run_id: &str, event: &OpportunityEvent) -> Self {
        Self {
            stored_event_id: format!("opportunity:{}", event.opportunity_id),
            run_id: run_id.to_string(),
            event_type: EventType::Opportunity,
            idempotency_key: format!("opportunity:{}", event.opportunity_id),
            payload: serde_json::json!(event),
            ts_persist_ms: now_ms(),
        }
    }

    pub fn from_execution(run_id: &str, event: &ExecutionEvent) -> Self {
        Self {
            stored_event_id: format!("execution:{}", event.execution_event_id),
            run_id: run_id.to_string(),
            event_type: EventType::Execution,
            idempotency_key: format!("execution:{}", event.execution_event_id),
            payload: serde_json::json!(event),
            ts_persist_ms: now_ms(),
        }
    }
}

#[derive(Debug, Clone)]
pub struct NormalizeContext {
    pub run_id: RunId,
}

#[derive(Debug, Clone)]
pub struct StrategyContext {
    pub run_id: RunId,
}

#[derive(Debug, Clone)]
pub struct ExecutionContext {
    pub run_id: RunId,
}

#[derive(Debug, Clone)]
pub struct ReplayQuery {
    pub run_id: RunId,
    pub start_ts_ms: Option<i64>,
    pub end_ts_ms: Option<i64>,
}

#[derive(Debug, Clone)]
pub struct RawSnapshot {
    pub market_id: MarketId,
    pub ts_snapshot_ms: i64,
    pub best_bid: Option<Decimal>,
    pub best_ask: Option<Decimal>,
    pub bid_size: Option<Decimal>,
    pub ask_size: Option<Decimal>,
    pub book_bids: Vec<OrderBookLevel>,
    pub book_asks: Vec<OrderBookLevel>,
}

#[derive(Debug, Error)]
pub enum IngestionError {
    #[error("connection error: {0}")]
    Connection(String),
    #[error("read error: {0}")]
    Read(String),
    #[error("shutdown timeout after {0}ms")]
    ShutdownTimeout(u64),
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum DataIntegrityKind {
    Schema,
    Invariant,
}

#[derive(Debug, Error)]
pub enum NormalizeError {
    #[error("invalid data [{kind:?}/{code}]: {detail}")]
    InvalidData {
        kind: DataIntegrityKind,
        code: &'static str,
        detail: String,
    },
}

impl NormalizeError {
    pub fn schema(code: &'static str, detail: impl Into<String>) -> Self {
        Self::InvalidData {
            kind: DataIntegrityKind::Schema,
            code,
            detail: detail.into(),
        }
    }

    pub fn invariant(code: &'static str, detail: impl Into<String>) -> Self {
        Self::InvalidData {
            kind: DataIntegrityKind::Invariant,
            code,
            detail: detail.into(),
        }
    }

    pub fn kind(&self) -> DataIntegrityKind {
        match self {
            Self::InvalidData { kind, .. } => *kind,
        }
    }

    pub fn code(&self) -> &'static str {
        match self {
            Self::InvalidData { code, .. } => code,
        }
    }

    pub fn detail(&self) -> &str {
        match self {
            Self::InvalidData { detail, .. } => detail.as_str(),
        }
    }
}

#[derive(Debug, Error)]
pub enum StrategyError {
    #[error("strategy invalid input: {0}")]
    InvalidInput(String),
}

#[derive(Debug, Error)]
pub enum ExecutionError {
    #[error("execution invalid order: {0}")]
    InvalidOrder(String),
    #[error("execution timeout")]
    Timeout,
}

#[derive(Debug, Error)]
pub enum StorageError {
    #[error("storage io error: {0}")]
    Io(String),
    #[error("storage serialization error: {0}")]
    Serialization(String),
    #[error("storage query error: {0}")]
    Query(String),
    #[error("storage flush error: {0}")]
    Flush(String),
}

#[async_trait]
pub trait MarketStream {
    async fn connect(&mut self) -> Result<(), IngestionError>;
    async fn next_message(&mut self) -> Result<Option<RawMarketMessage>, IngestionError>;
    async fn shutdown(&mut self, deadline_ms: u64) -> Result<(), IngestionError>;
}

#[async_trait]
pub trait SnapshotClient {
    async fn fetch_snapshot(&self, market_id: &str) -> Result<RawSnapshot, IngestionError>;
}

pub trait EventNormalizer {
    fn normalize(
        &self,
        raw: OrderedRawMessage,
        ctx: &NormalizeContext,
    ) -> Result<Vec<MarketEvent>, NormalizeError>;
}

pub trait Strategy {
    fn on_market_event(
        &mut self,
        event: &MarketEvent,
        ctx: &StrategyContext,
    ) -> Result<Vec<OpportunityEvent>, StrategyError>;
}

#[async_trait]
pub trait ExecutionEngine {
    async fn on_opportunity(
        &mut self,
        opp: &OpportunityEvent,
        ctx: &ExecutionContext,
    ) -> Result<Vec<ExecutionEvent>, ExecutionError>;
    async fn shutdown(&mut self, deadline_ms: u64) -> Result<(), ExecutionError>;
}

#[async_trait]
pub trait EventStore {
    async fn append(&self, event: &StoredEvent) -> Result<(), StorageError>;
    async fn load_range(&self, query: ReplayQuery) -> Result<Vec<StoredEvent>, StorageError>;
    async fn flush(&self, deadline_ms: u64) -> Result<(), StorageError>;
}

pub fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or_default()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn typed_payload_parses_signal_runtime_pair_and_bundle() {
        let opp = OpportunityEvent {
            opportunity_id: "opp-1".to_string(),
            run_id: "run-1".to_string(),
            strategy_id: "closeout_prob_v1".to_string(),
            market_id: "m1".to_string(),
            edge_bps: 12,
            confidence: Decimal::new(80, 2),
            reason: "test".to_string(),
            inputs: serde_json::json!({
                "strategy_version": "closeout_prob_v1",
                "signal": {
                    "side": "sell",
                    "force_exit": true,
                    "entry_price": "0.73",
                    "suggested_size": 2,
                    "ttl_ms": "2500",
                    "bundle_legs": [
                        {
                            "market_id": "m1",
                            "side": "sell",
                            "entry_price": "0.73",
                            "suggested_size": "1.5",
                            "ttl_ms": 2000,
                            "market_snapshot": {
                                "bid_size": "3.0",
                                "ask_size": "4.0"
                            }
                        }
                    ]
                },
                "runtime": {
                    "market_slug": "slug-1",
                    "active_market_option_labels": {
                        "m1": "YES"
                    },
                    "active_market_end_ts_ms": {
                        "m1": "1700000000000"
                    }
                },
                "pair": {
                    "dominant_market_id": "m1",
                    "hedge_market_id": "m2",
                    "end_ts_ms": 1700000000001_i64
                },
                "bundle": {
                    "bundle_id": "bundle-1"
                },
                "legs": [
                    {
                        "market_id": "m1",
                        "outcome_id": "yes",
                        "option_label": "YES"
                    }
                ]
            }),
            ts_decision_ms: 1,
        };

        let payload = opp.typed_payload();
        assert_eq!(
            payload.strategy_version.as_deref(),
            Some("closeout_prob_v1")
        );
        assert_eq!(payload.signal.side, Some(OpportunitySide::Sell));
        assert!(payload.signal.force_exit);
        assert_eq!(payload.signal.entry_price, Some(Decimal::new(73, 2)));
        assert_eq!(payload.signal.suggested_size, Some(Decimal::new(2, 0)));
        assert_eq!(payload.signal.ttl_ms, Some(2_500));
        assert_eq!(payload.signal.bundle_legs.len(), 1);
        assert_eq!(
            payload.signal.bundle_legs[0].market_id.as_deref(),
            Some("m1")
        );
        assert_eq!(
            payload.signal.bundle_legs[0].suggested_size,
            Some(Decimal::new(15, 1))
        );
        assert_eq!(payload.runtime.market_slug.as_deref(), Some("slug-1"));
        assert_eq!(
            payload.runtime.active_market_option_labels.get("m1"),
            Some(&"YES".to_string())
        );
        assert_eq!(
            payload.runtime.active_market_end_ts_ms.get("m1").copied(),
            Some(1_700_000_000_000)
        );
        assert_eq!(payload.pair.dominant_market_id.as_deref(), Some("m1"));
        assert_eq!(payload.pair.hedge_market_id.as_deref(), Some("m2"));
        assert_eq!(payload.pair.end_ts_ms, Some(1_700_000_000_001));
        assert_eq!(payload.bundle.bundle_id.as_deref(), Some("bundle-1"));
        assert_eq!(payload.legs.len(), 1);
        assert_eq!(payload.legs[0].option_label.as_deref(), Some("YES"));
        assert_eq!(payload.market_slug().as_deref(), Some("slug-1"));
    }

    #[test]
    fn typed_payload_defaults_for_missing_sections() {
        let opp = OpportunityEvent {
            opportunity_id: "opp-2".to_string(),
            run_id: "run-1".to_string(),
            strategy_id: "book_edge_v1".to_string(),
            market_id: "m1".to_string(),
            edge_bps: 10,
            confidence: Decimal::new(90, 2),
            reason: "test".to_string(),
            inputs: serde_json::json!({
                "signal": {
                    "side": "buy"
                }
            }),
            ts_decision_ms: 1,
        };

        let payload = opp.typed_payload();
        assert_eq!(payload.signal.side, Some(OpportunitySide::Buy));
        assert!(!payload.signal.force_exit);
        assert!(payload.signal.bundle_legs.is_empty());
        assert!(payload.runtime.active_market_option_labels.is_empty());
        assert!(payload.runtime.active_market_end_ts_ms.is_empty());
        assert_eq!(payload.market_slug(), None);
    }
}
