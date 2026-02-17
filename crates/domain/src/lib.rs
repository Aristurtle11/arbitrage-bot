// @Input 依赖: [Rust core libs, serde, async-trait]
// @Output 提供: [领域模型、错误模型、核心 trait 契约]
// @Pos 【身份】 领域层核心定义文件，约束跨 crate 的共享语义。
//      【权力】 定义事件模型、接口契约与标准错误类型。
//      【约束】 不包含外部基础设施实现，仅提供抽象与通用模型。

use async_trait::async_trait;
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use serde_json::Value;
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
