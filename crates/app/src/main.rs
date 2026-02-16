// @Input 依赖: [workspace 各层 crate, 运行参数, 环境变量 RUST_LOG]
// @Output 提供: [可执行 MVP 端到端流程（含市场状态聚合/候选池自动选市）与结构化运行日志]
// @Pos 【身份】 应用编排入口，负责生命周期、管道调度、候选池自动选市与汇总输出。
//      【权力】 连接 mock/real 行情源、策略、执行、存储四层并驱动运行。
//      【约束】 当前仅运行公开行情与 paper 模式，不接入私有交易权限。

mod risk_guard;

use adapters_market::{
    MockMarketStream, MockSnapshotClient, PolymarketRestSnapshotClient, PolymarketWsMarketStream,
    ResilientIngestion, SimpleEventNormalizer,
};
use adapters_storage::JsonlEventStore;
use anyhow::{anyhow, Result};
use domain::{
    DataIntegrityKind, EventNormalizer, EventStore, ExecutionContext, ExecutionEngine,
    NormalizeContext, StoredEvent, Strategy, StrategyContext,
};
use engine_execution::PaperExecutionEngine;
use engine_strategy::{MarketStateStore, StrategyEngine};
use reqwest::Client;
use risk_guard::{
    build_risk_rejection_event, BundleRiskLeg, RiskDecision, RiskGuard, RiskGuardConfig,
};
use rust_decimal::Decimal;
use serde::Deserialize;
use serde_json::Value;
use std::collections::{HashSet, VecDeque};
use std::time::Duration;
use tokio::sync::mpsc;
use tokio::task::JoinSet;
use tokio::time::sleep;
use tracing::{debug, error, info, warn};
use tracing_appender::non_blocking::WorkerGuard;
use tracing_subscriber::EnvFilter;
use uuid::Uuid;

const GAMMA_MARKETS_URL: &str = "https://gamma-api.polymarket.com/markets";
const HEARTBEAT_WINDOW_MS: i64 = 60_000;
const DEGRADED_RECOVER_WINDOW_MS: i64 = 30_000;
const DEFAULT_DATA_INTEGRITY_ALERT_RATE: f64 = 0.01;
const DEFAULT_DATA_INTEGRITY_ALERT_MIN_SAMPLES: usize = 20;
const DEFAULT_DATA_INTEGRITY_ALERT_CONSECUTIVE: usize = 3;
const DEFAULT_SCAN_MARKET_LIMIT: usize = 500;
const DEFAULT_SCAN_TOP_VOLUME: usize = 120;
const DEFAULT_SCAN_MAX_WORKERS: usize = 16;
const DEFAULT_SCAN_INTERVAL_MS: u64 = 15_000;
const DEFAULT_SCAN_MIN_EDGE_BPS: i64 = -20;
const DEFAULT_SCAN_CANDIDATE_POOL_SIZE: usize = 20;
const DEFAULT_SCAN_SWITCH_MIN_IMPROVEMENT_BPS: i64 = 2;
const DEFAULT_SCAN_REQUEST_TIMEOUT_MS: u64 = 3_000;
const GAMMA_FETCH_MAX_ATTEMPTS: usize = 3;
const GAMMA_FETCH_RETRY_BASE_DELAY_MS: u64 = 250;

#[derive(Debug, Clone, Copy)]
struct DataIntegrityAlertPolicy {
    error_rate: f64,
    min_samples: usize,
    consecutive_errors: usize,
}

#[derive(Debug, Clone)]
enum MarketSource {
    Mock,
    Polymarket,
}

impl MarketSource {
    fn parse(raw: &str) -> Result<Self> {
        match raw {
            "mock" => Ok(Self::Mock),
            "polymarket" => Ok(Self::Polymarket),
            _ => Err(anyhow!("invalid --source value: {raw}")),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum MarketSelectMode {
    Manual,
    Auto,
}

impl MarketSelectMode {
    fn parse(raw: &str) -> Result<Self> {
        match raw {
            "manual" => Ok(Self::Manual),
            "auto" => Ok(Self::Auto),
            _ => Err(anyhow!("invalid --market-select-mode value: {raw}")),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RunMode {
    LowLatency,
    DebugReplay,
}

impl RunMode {
    fn parse(raw: &str) -> Result<Self> {
        match raw {
            "low-latency" => Ok(Self::LowLatency),
            "debug-replay" => Ok(Self::DebugReplay),
            _ => Err(anyhow!("invalid --run-mode value: {raw}")),
        }
    }

    fn persist_full_events(self) -> bool {
        matches!(self, Self::DebugReplay)
    }

    fn persist_execution_event(self, status: &domain::ExecutionStatus) -> bool {
        if self.persist_full_events() {
            return true;
        }

        matches!(
            status,
            domain::ExecutionStatus::Filled
                | domain::ExecutionStatus::Cancelled
                | domain::ExecutionStatus::Rejected
                | domain::ExecutionStatus::Expired
        )
    }
}

#[derive(Debug, Clone)]
struct AppConfig {
    run_mode: RunMode,
    source: MarketSource,
    market_select_mode: MarketSelectMode,
    market_ids: Vec<String>,
    strategies: Vec<String>,
    market_slug: Option<String>,
    market_ws_url: String,
    market_rest_url: String,
    max_events: i64,
    event_delay_ms: u64,
    heartbeat_interval_ms: u64,
    emit_business_logs: bool,
    simulate_disconnect_every: usize,
    min_edge_bps: i64,
    order_size: Decimal,
    fee_bps: i64,
    risk_max_order_size: Decimal,
    risk_max_total_exposure: Decimal,
    risk_cooldown_ms: u64,
    risk_circuit_breaker_rejections: u32,
    data_integrity_alert_rate: f64,
    data_integrity_alert_min_samples: usize,
    data_integrity_alert_consecutive: usize,
    scan_market_limit: usize,
    scan_top_volume: usize,
    scan_max_workers: usize,
    scan_interval_ms: u64,
    scan_min_edge_bps: i64,
    scan_candidate_pool_size: usize,
    scan_switch_min_improvement_bps: i64,
    scan_request_timeout_ms: u64,
    output_path: String,
}

impl Default for AppConfig {
    fn default() -> Self {
        Self {
            run_mode: RunMode::LowLatency,
            source: MarketSource::Mock,
            market_select_mode: MarketSelectMode::Manual,
            market_ids: vec!["market-1".to_string()],
            strategies: vec!["book_edge_v1".to_string()],
            market_slug: None,
            market_ws_url: "wss://ws-subscriptions-clob.polymarket.com/ws/market".to_string(),
            market_rest_url: "https://clob.polymarket.com".to_string(),
            max_events: 20,
            event_delay_ms: 50,
            heartbeat_interval_ms: 5_000,
            emit_business_logs: false,
            simulate_disconnect_every: 0,
            min_edge_bps: 5,
            order_size: Decimal::new(10, 0),
            fee_bps: 0,
            risk_max_order_size: Decimal::new(50, 0),
            risk_max_total_exposure: Decimal::new(500, 0),
            risk_cooldown_ms: 0,
            risk_circuit_breaker_rejections: 5,
            data_integrity_alert_rate: DEFAULT_DATA_INTEGRITY_ALERT_RATE,
            data_integrity_alert_min_samples: DEFAULT_DATA_INTEGRITY_ALERT_MIN_SAMPLES,
            data_integrity_alert_consecutive: DEFAULT_DATA_INTEGRITY_ALERT_CONSECUTIVE,
            scan_market_limit: DEFAULT_SCAN_MARKET_LIMIT,
            scan_top_volume: DEFAULT_SCAN_TOP_VOLUME,
            scan_max_workers: DEFAULT_SCAN_MAX_WORKERS,
            scan_interval_ms: DEFAULT_SCAN_INTERVAL_MS,
            scan_min_edge_bps: DEFAULT_SCAN_MIN_EDGE_BPS,
            scan_candidate_pool_size: DEFAULT_SCAN_CANDIDATE_POOL_SIZE,
            scan_switch_min_improvement_bps: DEFAULT_SCAN_SWITCH_MIN_IMPROVEMENT_BPS,
            scan_request_timeout_ms: DEFAULT_SCAN_REQUEST_TIMEOUT_MS,
            output_path: "data/events.jsonl".to_string(),
        }
    }
}

#[derive(Debug, Deserialize)]
struct GammaMarketRecord {
    #[serde(default)]
    slug: Option<Value>,
    #[serde(default)]
    question: Option<Value>,
    #[serde(default)]
    outcomes: Option<Value>,
    #[serde(rename = "clobTokenIds", default)]
    clob_token_ids: Option<Value>,
    #[serde(rename = "volume24hr", default)]
    volume_24h: Option<Value>,
}

#[derive(Debug)]
struct ResolvedMarket {
    question: String,
    outcomes: Vec<String>,
    market_ids: Vec<String>,
}

#[derive(Debug, Clone)]
struct ScanSeed {
    slug: String,
    question: String,
    volume_24h: f64,
    token_leg_a: String,
    token_leg_b: String,
}

#[derive(Debug, Clone)]
struct ComplementScanCandidate {
    slug: String,
    question: String,
    volume_24h: f64,
    token_leg_a: String,
    token_leg_b: String,
    ask_leg_a: Decimal,
    ask_leg_b: Decimal,
    implied_cost: Decimal,
    edge_bps: i64,
}

#[derive(Debug, Clone)]
struct ComplementScanSnapshot {
    ts_ms: i64,
    scanned_markets: usize,
    candidates: Vec<ComplementScanCandidate>,
}

#[derive(Debug, Clone)]
struct ActiveMarketSelection {
    market_ids: Vec<String>,
    market_slug: Option<String>,
    edge_bps: Option<i64>,
    implied_cost: Option<Decimal>,
}

impl ActiveMarketSelection {
    fn from_manual(market_ids: Vec<String>, market_slug: Option<String>) -> Self {
        Self {
            market_ids,
            market_slug,
            edge_bps: None,
            implied_cost: None,
        }
    }

    fn from_candidate(candidate: &ComplementScanCandidate) -> Self {
        Self {
            market_ids: vec![candidate.token_leg_a.clone(), candidate.token_leg_b.clone()],
            market_slug: Some(candidate.slug.clone()),
            edge_bps: Some(candidate.edge_bps),
            implied_cost: Some(candidate.implied_cost),
        }
    }
}

#[derive(Default)]
struct RunStats {
    raw_messages: usize,
    market_events: usize,
    opportunities: usize,
    execution_events: usize,
    persisted_events: usize,
    risk_rejections: usize,
    data_integrity_errors: usize,
    data_integrity_schema_errors: usize,
    data_integrity_invariant_errors: usize,
    candidate_pool_updates: usize,
    candidate_pool_switches: usize,
}

struct RuntimeHealth {
    degraded: bool,
    last_data_integrity_error_ts_ms: Option<i64>,
    last_heartbeat_ts_ms: i64,
    raw_message_times: VecDeque<i64>,
    market_event_times: VecDeque<i64>,
    data_integrity_error_times: VecDeque<i64>,
    consecutive_data_integrity_errors: usize,
    data_integrity_alert_policy: DataIntegrityAlertPolicy,
}

impl RuntimeHealth {
    fn new(now_ms: i64, data_integrity_alert_policy: DataIntegrityAlertPolicy) -> Self {
        Self {
            degraded: false,
            last_data_integrity_error_ts_ms: None,
            last_heartbeat_ts_ms: now_ms,
            raw_message_times: VecDeque::new(),
            market_event_times: VecDeque::new(),
            data_integrity_error_times: VecDeque::new(),
            consecutive_data_integrity_errors: 0,
            data_integrity_alert_policy,
        }
    }

    fn record_raw_message(&mut self, ts_ms: i64) {
        self.raw_message_times.push_back(ts_ms);
        self.prune_old(ts_ms);
    }

    fn record_market_event(&mut self, ts_ms: i64) {
        self.market_event_times.push_back(ts_ms);
        self.prune_old(ts_ms);
    }

    fn mark_data_integrity_success(&mut self) {
        self.consecutive_data_integrity_errors = 0;
    }

    fn mark_data_integrity_error(&mut self, run_id: &str, ts_ms: i64) {
        self.last_data_integrity_error_ts_ms = Some(ts_ms);
        self.data_integrity_error_times.push_back(ts_ms);
        self.consecutive_data_integrity_errors += 1;
        self.prune_old(ts_ms);

        let raw_1m = self.raw_message_times.len();
        let errors_1m = self.data_integrity_error_times.len();
        let error_rate_1m = if raw_1m == 0 {
            0.0
        } else {
            errors_1m as f64 / raw_1m as f64
        };

        let alert_triggered = should_raise_data_integrity_alert(
            raw_1m,
            errors_1m,
            self.consecutive_data_integrity_errors,
            self.data_integrity_alert_policy,
        );
        if !alert_triggered {
            return;
        }

        error!(
            event_name = "data_integrity_alert_threshold_exceeded",
            run_id = %run_id,
            raw_messages_1m = raw_1m,
            data_integrity_errors_1m = errors_1m,
            data_integrity_error_rate_1m = error_rate_1m,
            consecutive_data_integrity_errors = self.consecutive_data_integrity_errors,
            threshold_error_rate = self.data_integrity_alert_policy.error_rate,
            threshold_min_samples = self.data_integrity_alert_policy.min_samples,
            threshold_consecutive_errors = self.data_integrity_alert_policy.consecutive_errors,
            "data_integrity_alert_threshold_exceeded"
        );

        if !self.degraded {
            self.degraded = true;
            warn!(
                event_name = "degraded_mode_entered",
                run_id = %run_id,
                reason = "data_integrity_alert_threshold_exceeded",
                "degraded_mode_entered"
            );
        }
    }

    fn maybe_recover_degraded(&mut self, run_id: &str, now_ms: i64) {
        if !self.degraded {
            return;
        }

        if let Some(last_error_ts_ms) = self.last_data_integrity_error_ts_ms {
            if now_ms - last_error_ts_ms >= DEGRADED_RECOVER_WINDOW_MS {
                self.degraded = false;
                self.last_data_integrity_error_ts_ms = None;
                info!(
                    event_name = "degraded_mode_exited",
                    run_id = %run_id,
                    quiet_window_ms = DEGRADED_RECOVER_WINDOW_MS,
                    "degraded_mode_exited"
                );
            }
        }
    }

    fn maybe_emit_heartbeat(
        &mut self,
        run_id: &str,
        stats: &RunStats,
        now_ms: i64,
        heartbeat_interval_ms: u64,
    ) {
        if now_ms - self.last_heartbeat_ts_ms < heartbeat_interval_ms as i64 {
            return;
        }

        self.emit_heartbeat(run_id, stats, now_ms);
    }

    fn emit_heartbeat(&mut self, run_id: &str, stats: &RunStats, now_ms: i64) {
        self.prune_old(now_ms);

        info!(
            event_name = "process_heartbeat",
            run_id = %run_id,
            raw_messages = stats.raw_messages,
            market_events = stats.market_events,
            opportunities = stats.opportunities,
            execution_events = stats.execution_events,
            risk_rejections = stats.risk_rejections,
            raw_messages_1m = self.raw_message_times.len(),
            market_events_1m = self.market_event_times.len(),
            data_integrity_errors_1m = self.data_integrity_error_times.len(),
            data_integrity_error_rate_1m = self.data_integrity_error_rate_1m(),
            consecutive_data_integrity_errors = self.consecutive_data_integrity_errors,
            degraded_mode = self.degraded,
            pipeline_backlog = 0usize,
            "process_heartbeat"
        );

        self.last_heartbeat_ts_ms = now_ms;
    }

    fn prune_old(&mut self, now_ms: i64) {
        while matches!(
            self.raw_message_times.front(),
            Some(ts_ms) if now_ms - *ts_ms > HEARTBEAT_WINDOW_MS
        ) {
            self.raw_message_times.pop_front();
        }

        while matches!(
            self.market_event_times.front(),
            Some(ts_ms) if now_ms - *ts_ms > HEARTBEAT_WINDOW_MS
        ) {
            self.market_event_times.pop_front();
        }

        while matches!(
            self.data_integrity_error_times.front(),
            Some(ts_ms) if now_ms - *ts_ms > HEARTBEAT_WINDOW_MS
        ) {
            self.data_integrity_error_times.pop_front();
        }
    }

    fn data_integrity_error_rate_1m(&self) -> f64 {
        if self.raw_message_times.is_empty() {
            return 0.0;
        }
        self.data_integrity_error_times.len() as f64 / self.raw_message_times.len() as f64
    }
}

fn should_raise_data_integrity_alert(
    raw_messages_1m: usize,
    data_integrity_errors_1m: usize,
    consecutive_data_integrity_errors: usize,
    policy: DataIntegrityAlertPolicy,
) -> bool {
    if consecutive_data_integrity_errors >= policy.consecutive_errors {
        return true;
    }
    if raw_messages_1m < policy.min_samples {
        return false;
    }
    if raw_messages_1m == 0 {
        return false;
    }

    let error_rate = data_integrity_errors_1m as f64 / raw_messages_1m as f64;
    error_rate >= policy.error_rate
}

enum IngestionRuntime {
    Mock(Box<ResilientIngestion<MockMarketStream, MockSnapshotClient>>),
    Polymarket(Box<ResilientIngestion<PolymarketWsMarketStream, PolymarketRestSnapshotClient>>),
}

impl IngestionRuntime {
    async fn connect(&mut self) -> Result<()> {
        match self {
            Self::Mock(inner) => inner.connect().await.map_err(Into::into),
            Self::Polymarket(inner) => inner.connect().await.map_err(Into::into),
        }
    }

    async fn next_ordered(&mut self) -> Result<Option<domain::OrderedRawMessage>> {
        match self {
            Self::Mock(inner) => inner.next_ordered().await.map_err(Into::into),
            Self::Polymarket(inner) => inner.next_ordered().await.map_err(Into::into),
        }
    }

    async fn shutdown(&mut self, deadline_ms: u64) -> Result<()> {
        match self {
            Self::Mock(inner) => inner.shutdown(deadline_ms).await.map_err(Into::into),
            Self::Polymarket(inner) => inner.shutdown(deadline_ms).await.map_err(Into::into),
        }
    }
}

fn parse_ids(value: &str) -> Vec<String> {
    value
        .split(',')
        .map(str::trim)
        .filter(|v| !v.is_empty())
        .map(ToString::to_string)
        .collect()
}

fn parse_embedded_json_string_array(raw: &str, field_name: &str) -> Result<Vec<String>> {
    let parsed: Vec<String> = serde_json::from_str(raw)
        .map_err(|e| anyhow!("invalid {field_name} json string array: {e}"))?;

    let values: Vec<String> = parsed
        .into_iter()
        .map(|v| v.trim().to_string())
        .filter(|v| !v.is_empty())
        .collect();

    if values.is_empty() {
        return Err(anyhow!("{field_name} is empty"));
    }

    Ok(values)
}

fn parse_string_array_field(value: Option<&Value>, field_name: &str) -> Result<Vec<String>> {
    let Some(value) = value else {
        return Err(anyhow!("missing {field_name}"));
    };

    match value {
        Value::String(raw) => parse_embedded_json_string_array(raw, field_name),
        Value::Array(items) => {
            let values: Vec<String> = items
                .iter()
                .filter_map(Value::as_str)
                .map(str::trim)
                .filter(|item| !item.is_empty())
                .map(ToString::to_string)
                .collect();
            if values.is_empty() {
                return Err(anyhow!("{field_name} is empty"));
            }
            Ok(values)
        }
        other => Err(anyhow!(
            "invalid {field_name} type for string array: {}",
            other
        )),
    }
}

fn parse_optional_string_field(value: Option<&Value>) -> Option<String> {
    match value {
        Some(Value::String(raw)) => {
            let trimmed = raw.trim();
            if trimmed.is_empty() {
                None
            } else {
                Some(trimmed.to_string())
            }
        }
        Some(Value::Number(raw)) => Some(raw.to_string()),
        _ => None,
    }
}

fn parse_decimal_from_json(value: &Value) -> Option<Decimal> {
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

fn parse_bundle_risk_legs(
    opp: &domain::OpportunityEvent,
    configured_order_size: Decimal,
) -> Result<Option<Vec<BundleRiskLeg>>> {
    let Some(bundle_legs) = opp
        .inputs
        .get("signal")
        .and_then(|signal| signal.get("bundle_legs"))
    else {
        return Ok(None);
    };
    let legs = bundle_legs
        .as_array()
        .ok_or_else(|| anyhow!("signal.bundle_legs must be array"))?;
    if legs.is_empty() {
        return Err(anyhow!("signal.bundle_legs must not be empty"));
    }

    let mut out = Vec::with_capacity(legs.len());
    for leg in legs {
        let market_id = leg
            .get("market_id")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|value| !value.is_empty())
            .ok_or_else(|| anyhow!("bundle leg market_id must not be empty"))?
            .to_string();
        let order_size = leg
            .get("suggested_size")
            .and_then(parse_decimal_from_json)
            .filter(|value| *value > Decimal::ZERO)
            .map(|value| configured_order_size.min(value))
            .unwrap_or(configured_order_size);
        if order_size <= Decimal::ZERO {
            return Err(anyhow!(
                "bundle leg order_size must be positive for market_id={market_id}"
            ));
        }
        out.push(BundleRiskLeg {
            market_id,
            order_size,
        });
    }

    Ok(Some(out))
}

fn resolve_market_from_records(
    records: &[GammaMarketRecord],
    slug: &str,
) -> Result<ResolvedMarket> {
    let selected = records
        .iter()
        .find(|record| parse_optional_string_field(record.slug.as_ref()).as_deref() == Some(slug))
        .ok_or_else(|| anyhow!("market slug not found: {slug}"))?;

    let mut token_ids = parse_string_array_field(selected.clob_token_ids.as_ref(), "clobTokenIds")
        .map_err(|e| anyhow!("market {slug} missing or invalid clobTokenIds: {e}"))?;

    let outcomes =
        parse_string_array_field(selected.outcomes.as_ref(), "outcomes").unwrap_or_default();

    let mut seen = HashSet::new();
    token_ids.retain(|id| seen.insert(id.clone()));

    if token_ids.is_empty() {
        return Err(anyhow!("market {slug} has no valid token ids"));
    }

    let question =
        parse_optional_string_field(selected.question.as_ref()).unwrap_or_else(|| slug.to_string());

    Ok(ResolvedMarket {
        question,
        outcomes,
        market_ids: token_ids,
    })
}

fn parse_gamma_market_records(
    payload_bytes: &[u8],
    context: &str,
) -> Result<Vec<GammaMarketRecord>> {
    let payload: Value = serde_json::from_slice(payload_bytes).map_err(|e| {
        let prefix_len = payload_bytes.len().min(120);
        let prefix = String::from_utf8_lossy(&payload_bytes[..prefix_len]);
        anyhow!("invalid gamma response for {context}: {e}; body_prefix={prefix:?}")
    })?;

    let records_raw = if let Some(records) = payload.as_array() {
        records.clone()
    } else if let Some(records) = payload.get("data").and_then(Value::as_array) {
        records.clone()
    } else {
        return Err(anyhow!(
            "invalid gamma response for {context}: expected array or object.data array"
        ));
    };

    Ok(records_raw
        .iter()
        .filter_map(|item| serde_json::from_value::<GammaMarketRecord>(item.clone()).ok())
        .collect())
}

async fn fetch_gamma_market_records(
    client: &Client,
    query: &[(&str, String)],
    timeout_ms: u64,
    context: &str,
) -> Result<Vec<GammaMarketRecord>> {
    let mut last_error = anyhow!("unknown gamma fetch error");
    for attempt in 1..=GAMMA_FETCH_MAX_ATTEMPTS {
        let fetch_result: Result<Vec<GammaMarketRecord>> = async {
            let response = client
                .get(GAMMA_MARKETS_URL)
                .header("Accept-Encoding", "identity")
                .query(query)
                .timeout(Duration::from_millis(timeout_ms))
                .send()
                .await
                .map_err(|e| anyhow!("gamma request failed for {context}: {e}"))?;

            if !response.status().is_success() {
                return Err(anyhow!(
                    "gamma request failed for {context} with status {}",
                    response.status()
                ));
            }

            let payload_bytes = response
                .bytes()
                .await
                .map_err(|e| anyhow!("failed reading gamma response for {context}: {e}"))?;
            parse_gamma_market_records(&payload_bytes, context)
        }
        .await;

        match fetch_result {
            Ok(records) => return Ok(records),
            Err(err) => {
                last_error = err;
                if attempt < GAMMA_FETCH_MAX_ATTEMPTS {
                    let delay_ms = GAMMA_FETCH_RETRY_BASE_DELAY_MS * attempt as u64;
                    warn!(
                        event_name = "gamma_market_fetch_retry",
                        gamma_context = %context,
                        attempt,
                        max_attempts = GAMMA_FETCH_MAX_ATTEMPTS,
                        retry_delay_ms = delay_ms,
                        error = %last_error,
                        "gamma_market_fetch_retry"
                    );
                    sleep(Duration::from_millis(delay_ms)).await;
                }
            }
        }
    }

    Err(anyhow!(
        "gamma request failed for {context} after {} attempts: {last_error}",
        GAMMA_FETCH_MAX_ATTEMPTS
    ))
}

async fn resolve_market_ids_from_slug(slug: &str) -> Result<ResolvedMarket> {
    let client = Client::new();
    let query = vec![
        ("slug", slug.to_string()),
        ("limit", "20".to_string()),
        ("active", "true".to_string()),
        ("closed", "false".to_string()),
    ];
    let records =
        fetch_gamma_market_records(&client, &query, 10_000, &format!("slug={slug}")).await?;

    resolve_market_from_records(&records, slug)
}

fn parse_scan_seed(record: &GammaMarketRecord) -> Option<ScanSeed> {
    let slug = parse_optional_string_field(record.slug.as_ref())?;
    let slug = slug.trim();
    if slug.is_empty() {
        return None;
    }

    let mut token_ids =
        parse_string_array_field(record.clob_token_ids.as_ref(), "clobTokenIds").ok()?;
    let mut seen = HashSet::new();
    token_ids.retain(|id| seen.insert(id.clone()));
    if token_ids.len() < 2 {
        return None;
    }

    let volume_24h = match record.volume_24h.as_ref() {
        Some(Value::String(raw)) => raw.parse::<f64>().unwrap_or(0.0),
        Some(Value::Number(raw)) => raw.as_f64().unwrap_or(0.0),
        _ => 0.0,
    };

    Some(ScanSeed {
        slug: slug.to_string(),
        question: parse_optional_string_field(record.question.as_ref())
            .unwrap_or_else(|| slug.to_string()),
        volume_24h,
        token_leg_a: token_ids[0].clone(),
        token_leg_b: token_ids[1].clone(),
    })
}

fn edge_bps_from_implied_cost(implied_cost: Decimal) -> i64 {
    let edge = ((Decimal::ONE - implied_cost) * Decimal::new(10_000, 0)).round_dp(0);
    edge.to_string().parse::<i64>().unwrap_or(0)
}

async fn fetch_best_ask_price(
    client: &Client,
    rest_url: &str,
    token_id: &str,
    timeout_ms: u64,
) -> Result<Option<Decimal>> {
    let request_url = format!("{}/book", rest_url.trim_end_matches('/'));
    let response = client
        .get(request_url)
        .query(&[("token_id", token_id)])
        .timeout(Duration::from_millis(timeout_ms))
        .send()
        .await
        .map_err(|e| anyhow!("book request failed for token_id={token_id}: {e}"))?;

    if !response.status().is_success() {
        return Err(anyhow!(
            "book request failed for token_id={token_id} with status {}",
            response.status()
        ));
    }

    let body: Value = response
        .json()
        .await
        .map_err(|e| anyhow!("invalid /book payload for token_id={token_id}: {e}"))?;

    let asks = body
        .get("asks")
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default();

    let mut best_ask: Option<Decimal> = None;
    for ask in asks {
        let Some(price) = ask.get("price").and_then(parse_decimal_from_json) else {
            continue;
        };
        if price <= Decimal::ZERO {
            continue;
        }
        best_ask = Some(match best_ask {
            Some(current) => current.min(price),
            None => price,
        });
    }

    Ok(best_ask)
}

async fn evaluate_scan_seed(
    client: &Client,
    rest_url: &str,
    timeout_ms: u64,
    seed: ScanSeed,
) -> Result<Option<ComplementScanCandidate>> {
    let (ask_a_res, ask_b_res) = tokio::join!(
        fetch_best_ask_price(client, rest_url, &seed.token_leg_a, timeout_ms),
        fetch_best_ask_price(client, rest_url, &seed.token_leg_b, timeout_ms)
    );

    let ask_leg_a = match ask_a_res? {
        Some(value) => value,
        None => return Ok(None),
    };
    let ask_leg_b = match ask_b_res? {
        Some(value) => value,
        None => return Ok(None),
    };

    let implied_cost = ask_leg_a + ask_leg_b;
    let edge_bps = edge_bps_from_implied_cost(implied_cost);

    Ok(Some(ComplementScanCandidate {
        slug: seed.slug,
        question: seed.question,
        volume_24h: seed.volume_24h,
        token_leg_a: seed.token_leg_a,
        token_leg_b: seed.token_leg_b,
        ask_leg_a,
        ask_leg_b,
        implied_cost,
        edge_bps,
    }))
}

async fn scan_complement_candidates(cfg: &AppConfig) -> Result<ComplementScanSnapshot> {
    let client = Client::new();
    let gamma_timeout_ms = (cfg.scan_request_timeout_ms.saturating_mul(4)).max(10_000);
    let query = vec![
        ("active", "true".to_string()),
        ("closed", "false".to_string()),
        ("limit", cfg.scan_market_limit.to_string()),
    ];
    let records = fetch_gamma_market_records(
        &client,
        &query,
        gamma_timeout_ms,
        &format!(
            "market-scan(active=true,closed=false,limit={})",
            cfg.scan_market_limit
        ),
    )
    .await?;

    let mut seeds: Vec<ScanSeed> = records.iter().filter_map(parse_scan_seed).collect();
    seeds.sort_by(|a, b| b.volume_24h.total_cmp(&a.volume_24h));
    seeds.truncate(cfg.scan_top_volume);

    let scanned_markets = seeds.len();
    if scanned_markets == 0 {
        return Ok(ComplementScanSnapshot {
            ts_ms: domain::now_ms(),
            scanned_markets: 0,
            candidates: Vec::new(),
        });
    }

    let mut candidates = Vec::new();
    let mut join_set = JoinSet::new();
    let worker_limit = cfg.scan_max_workers.max(1);
    let mut in_flight = 0usize;
    let mut seed_iter = seeds.into_iter();

    while in_flight < worker_limit {
        let Some(seed) = seed_iter.next() else {
            break;
        };
        let client_for_task = client.clone();
        let rest_url = cfg.market_rest_url.clone();
        let timeout_ms = cfg.scan_request_timeout_ms;
        join_set.spawn(async move {
            evaluate_scan_seed(&client_for_task, &rest_url, timeout_ms, seed).await
        });
        in_flight += 1;
    }

    while in_flight > 0 {
        let joined = join_set
            .join_next()
            .await
            .ok_or_else(|| anyhow!("scan worker set unexpectedly empty"))?;
        in_flight -= 1;

        match joined {
            Ok(Ok(Some(candidate))) => candidates.push(candidate),
            Ok(Ok(None)) => {}
            Ok(Err(err)) => {
                warn!(error = %err, event_name = "candidate_scan_seed_failed", "candidate_scan_seed_failed");
            }
            Err(err) => {
                warn!(error = %err, event_name = "candidate_scan_worker_join_failed", "candidate_scan_worker_join_failed");
            }
        }

        while in_flight < worker_limit {
            let Some(seed) = seed_iter.next() else {
                break;
            };
            let client_for_task = client.clone();
            let rest_url = cfg.market_rest_url.clone();
            let timeout_ms = cfg.scan_request_timeout_ms;
            join_set.spawn(async move {
                evaluate_scan_seed(&client_for_task, &rest_url, timeout_ms, seed).await
            });
            in_flight += 1;
        }
    }

    candidates.sort_by(|a, b| {
        b.edge_bps
            .cmp(&a.edge_bps)
            .then_with(|| a.implied_cost.cmp(&b.implied_cost))
            .then_with(|| b.volume_24h.total_cmp(&a.volume_24h))
    });
    candidates.retain(|candidate| candidate.edge_bps >= cfg.scan_min_edge_bps);
    candidates.truncate(cfg.scan_candidate_pool_size);

    Ok(ComplementScanSnapshot {
        ts_ms: domain::now_ms(),
        scanned_markets,
        candidates,
    })
}

fn should_switch_candidate(
    active: &ActiveMarketSelection,
    best: &ComplementScanCandidate,
    min_improvement_bps: i64,
) -> bool {
    let target_market_ids = vec![best.token_leg_a.clone(), best.token_leg_b.clone()];
    if active.market_ids == target_market_ids {
        return false;
    }

    let Some(active_edge_bps) = active.edge_bps else {
        return true;
    };
    best.edge_bps - active_edge_bps >= min_improvement_bps
}

async fn apply_candidate_snapshot(
    run_id: &str,
    cfg: &mut AppConfig,
    snapshot: ComplementScanSnapshot,
    active_selection: &mut ActiveMarketSelection,
    ingestion: &mut IngestionRuntime,
    strategy: &mut StrategyEngine,
    market_state: &mut MarketStateStore,
) -> Result<bool> {
    let top_slug = snapshot
        .candidates
        .first()
        .map(|candidate| candidate.slug.as_str())
        .unwrap_or("none");
    let top_edge_bps = snapshot
        .candidates
        .first()
        .map(|candidate| candidate.edge_bps);

    info!(
        event_name = "candidate_pool_updated",
        run_id = %run_id,
        scanned_markets = snapshot.scanned_markets,
        candidate_count = snapshot.candidates.len(),
        top_slug = %top_slug,
        top_edge_bps = ?top_edge_bps,
        ts_ms = snapshot.ts_ms,
        "candidate_pool_updated"
    );

    let Some(best) = snapshot.candidates.first() else {
        return Ok(false);
    };
    if !should_switch_candidate(active_selection, best, cfg.scan_switch_min_improvement_bps) {
        return Ok(false);
    }

    info!(
        event_name = "candidate_pool_switch_triggered",
        run_id = %run_id,
        from_market_ids = ?active_selection.market_ids,
        to_market_ids = ?vec![best.token_leg_a.clone(), best.token_leg_b.clone()],
        from_slug = ?active_selection.market_slug,
        to_slug = %best.slug,
        from_edge_bps = ?active_selection.edge_bps,
        to_edge_bps = best.edge_bps,
        to_ask_leg_a = %best.ask_leg_a,
        to_ask_leg_b = %best.ask_leg_b,
        from_implied_cost = ?active_selection.implied_cost,
        to_implied_cost = %best.implied_cost,
        "candidate_pool_switch_triggered"
    );

    ingestion.shutdown(2_000).await?;
    cfg.market_ids = vec![best.token_leg_a.clone(), best.token_leg_b.clone()];
    cfg.market_slug = Some(best.slug.clone());
    *ingestion = build_runtime(run_id, cfg);
    ingestion.connect().await?;

    *strategy = StrategyEngine::from_builtin_ids(
        &cfg.strategies,
        cfg.min_edge_bps,
        cfg.fee_bps,
        &cfg.market_ids,
    )?;
    *market_state = MarketStateStore::new();
    *active_selection = ActiveMarketSelection::from_candidate(best);

    info!(
        event_name = "candidate_pool_switch_applied",
        run_id = %run_id,
        active_slug = ?active_selection.market_slug,
        active_market_ids = ?active_selection.market_ids,
        active_edge_bps = ?active_selection.edge_bps,
        active_implied_cost = ?active_selection.implied_cost,
        "candidate_pool_switch_applied"
    );

    Ok(true)
}

fn spawn_candidate_scanner(
    run_id: String,
    cfg: AppConfig,
) -> mpsc::Receiver<ComplementScanSnapshot> {
    let (tx, rx) = mpsc::channel(4);
    tokio::spawn(async move {
        loop {
            sleep(Duration::from_millis(cfg.scan_interval_ms)).await;
            match scan_complement_candidates(&cfg).await {
                Ok(snapshot) => {
                    if tx.send(snapshot).await.is_err() {
                        break;
                    }
                }
                Err(err) => {
                    warn!(
                        event_name = "candidate_pool_scan_failed",
                        run_id = %run_id,
                        error = %err,
                        "candidate_pool_scan_failed"
                    );
                }
            }
        }
    });

    rx
}

fn parse_args() -> Result<AppConfig> {
    let mut cfg = AppConfig::default();
    let mut args = std::env::args().skip(1);
    let mut market_ids_set = false;
    let mut market_slug_set = false;

    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--run-mode" => {
                let value = args
                    .next()
                    .ok_or_else(|| anyhow!("--run-mode requires a value"))?;
                cfg.run_mode = RunMode::parse(&value)?;
            }
            "--source" => {
                let value = args
                    .next()
                    .ok_or_else(|| anyhow!("--source requires a value"))?;
                cfg.source = MarketSource::parse(&value)?;
            }
            "--market-select-mode" => {
                let value = args
                    .next()
                    .ok_or_else(|| anyhow!("--market-select-mode requires a value"))?;
                cfg.market_select_mode = MarketSelectMode::parse(&value)?;
            }
            "--market-ids" => {
                let value = args
                    .next()
                    .ok_or_else(|| anyhow!("--market-ids requires a value"))?;
                let parsed = parse_ids(&value);
                if parsed.is_empty() {
                    return Err(anyhow!("--market-ids must not be empty"));
                }
                cfg.market_ids = parsed;
                market_ids_set = true;
            }
            "--strategies" => {
                let value = args
                    .next()
                    .ok_or_else(|| anyhow!("--strategies requires a value"))?;
                let parsed = parse_ids(&value);
                if parsed.is_empty() {
                    return Err(anyhow!("--strategies must not be empty"));
                }
                cfg.strategies = parsed;
            }
            "--market-slug" => {
                cfg.market_slug = Some(
                    args.next()
                        .ok_or_else(|| anyhow!("--market-slug requires a value"))?,
                );
                market_slug_set = true;
            }
            "--ws-url" => {
                cfg.market_ws_url = args
                    .next()
                    .ok_or_else(|| anyhow!("--ws-url requires a value"))?;
            }
            "--rest-url" => {
                cfg.market_rest_url = args
                    .next()
                    .ok_or_else(|| anyhow!("--rest-url requires a value"))?;
            }
            "--max-events" => {
                let value = args
                    .next()
                    .ok_or_else(|| anyhow!("--max-events requires a value"))?;
                cfg.max_events = value.parse::<i64>()?;
            }
            "--event-delay-ms" => {
                let value = args
                    .next()
                    .ok_or_else(|| anyhow!("--event-delay-ms requires a value"))?;
                cfg.event_delay_ms = value.parse::<u64>()?;
            }
            "--heartbeat-interval-ms" => {
                let value = args
                    .next()
                    .ok_or_else(|| anyhow!("--heartbeat-interval-ms requires a value"))?;
                cfg.heartbeat_interval_ms = value.parse::<u64>()?;
            }
            "--emit-business-logs" => {
                cfg.emit_business_logs = true;
            }
            "--simulate-disconnect-every" => {
                let value = args
                    .next()
                    .ok_or_else(|| anyhow!("--simulate-disconnect-every requires a value"))?;
                cfg.simulate_disconnect_every = value.parse::<usize>()?;
            }
            "--min-edge-bps" => {
                let value = args
                    .next()
                    .ok_or_else(|| anyhow!("--min-edge-bps requires a value"))?;
                cfg.min_edge_bps = value.parse::<i64>()?;
            }
            "--order-size" => {
                let value = args
                    .next()
                    .ok_or_else(|| anyhow!("--order-size requires a value"))?;
                cfg.order_size = value.parse::<Decimal>()?;
            }
            "--fee-bps" => {
                let value = args
                    .next()
                    .ok_or_else(|| anyhow!("--fee-bps requires a value"))?;
                cfg.fee_bps = value.parse::<i64>()?;
            }
            "--risk-max-order-size" => {
                let value = args
                    .next()
                    .ok_or_else(|| anyhow!("--risk-max-order-size requires a value"))?;
                cfg.risk_max_order_size = value.parse::<Decimal>()?;
            }
            "--risk-max-total-exposure" => {
                let value = args
                    .next()
                    .ok_or_else(|| anyhow!("--risk-max-total-exposure requires a value"))?;
                cfg.risk_max_total_exposure = value.parse::<Decimal>()?;
            }
            "--risk-cooldown-ms" => {
                let value = args
                    .next()
                    .ok_or_else(|| anyhow!("--risk-cooldown-ms requires a value"))?;
                cfg.risk_cooldown_ms = value.parse::<u64>()?;
            }
            "--risk-circuit-breaker-rejections" => {
                let value = args
                    .next()
                    .ok_or_else(|| anyhow!("--risk-circuit-breaker-rejections requires a value"))?;
                cfg.risk_circuit_breaker_rejections = value.parse::<u32>()?;
            }
            "--data-integrity-alert-rate" => {
                let value = args
                    .next()
                    .ok_or_else(|| anyhow!("--data-integrity-alert-rate requires a value"))?;
                cfg.data_integrity_alert_rate = value.parse::<f64>()?;
            }
            "--data-integrity-alert-min-samples" => {
                let value = args.next().ok_or_else(|| {
                    anyhow!("--data-integrity-alert-min-samples requires a value")
                })?;
                cfg.data_integrity_alert_min_samples = value.parse::<usize>()?;
            }
            "--data-integrity-alert-consecutive" => {
                let value = args.next().ok_or_else(|| {
                    anyhow!("--data-integrity-alert-consecutive requires a value")
                })?;
                cfg.data_integrity_alert_consecutive = value.parse::<usize>()?;
            }
            "--scan-market-limit" => {
                let value = args
                    .next()
                    .ok_or_else(|| anyhow!("--scan-market-limit requires a value"))?;
                cfg.scan_market_limit = value.parse::<usize>()?;
            }
            "--scan-top-volume" => {
                let value = args
                    .next()
                    .ok_or_else(|| anyhow!("--scan-top-volume requires a value"))?;
                cfg.scan_top_volume = value.parse::<usize>()?;
            }
            "--scan-max-workers" => {
                let value = args
                    .next()
                    .ok_or_else(|| anyhow!("--scan-max-workers requires a value"))?;
                cfg.scan_max_workers = value.parse::<usize>()?;
            }
            "--scan-interval-ms" => {
                let value = args
                    .next()
                    .ok_or_else(|| anyhow!("--scan-interval-ms requires a value"))?;
                cfg.scan_interval_ms = value.parse::<u64>()?;
            }
            "--scan-min-edge-bps" => {
                let value = args
                    .next()
                    .ok_or_else(|| anyhow!("--scan-min-edge-bps requires a value"))?;
                cfg.scan_min_edge_bps = value.parse::<i64>()?;
            }
            "--scan-candidate-pool-size" => {
                let value = args
                    .next()
                    .ok_or_else(|| anyhow!("--scan-candidate-pool-size requires a value"))?;
                cfg.scan_candidate_pool_size = value.parse::<usize>()?;
            }
            "--scan-switch-min-improvement-bps" => {
                let value = args
                    .next()
                    .ok_or_else(|| anyhow!("--scan-switch-min-improvement-bps requires a value"))?;
                cfg.scan_switch_min_improvement_bps = value.parse::<i64>()?;
            }
            "--scan-request-timeout-ms" => {
                let value = args
                    .next()
                    .ok_or_else(|| anyhow!("--scan-request-timeout-ms requires a value"))?;
                cfg.scan_request_timeout_ms = value.parse::<u64>()?;
            }
            "--output" => {
                cfg.output_path = args
                    .next()
                    .ok_or_else(|| anyhow!("--output requires a value"))?;
            }
            "--help" | "-h" => {
                print_help();
                std::process::exit(0);
            }
            other => {
                return Err(anyhow!("unknown argument: {other}"));
            }
        }
    }

    if matches!(cfg.source, MarketSource::Mock) && cfg.market_slug.is_some() {
        return Err(anyhow!("--market-slug requires --source polymarket"));
    }

    if matches!(cfg.market_select_mode, MarketSelectMode::Auto)
        && !matches!(cfg.source, MarketSource::Polymarket)
    {
        return Err(anyhow!(
            "--market-select-mode auto requires --source polymarket"
        ));
    }

    if matches!(cfg.source, MarketSource::Polymarket) {
        match cfg.market_select_mode {
            MarketSelectMode::Manual => {
                if market_slug_set && market_ids_set {
                    return Err(anyhow!(
                        "use either --market-ids or --market-slug for polymarket source"
                    ));
                }
                if !market_slug_set && !market_ids_set {
                    return Err(anyhow!(
                        "--source polymarket requires --market-ids or --market-slug when market-select-mode=manual"
                    ));
                }
            }
            MarketSelectMode::Auto => {
                if market_slug_set || market_ids_set {
                    return Err(anyhow!(
                        "--market-select-mode auto does not accept --market-ids/--market-slug; selection is handled by scanner"
                    ));
                }
            }
        }
    }

    if cfg.heartbeat_interval_ms == 0 {
        return Err(anyhow!("--heartbeat-interval-ms must be > 0"));
    }
    if cfg.max_events == 0 || cfg.max_events < -1 {
        return Err(anyhow!("--max-events must be -1 or > 0"));
    }
    if cfg.order_size <= Decimal::ZERO {
        return Err(anyhow!("--order-size must be > 0"));
    }
    if cfg.risk_max_order_size <= Decimal::ZERO {
        return Err(anyhow!("--risk-max-order-size must be > 0"));
    }
    if cfg.risk_max_total_exposure <= Decimal::ZERO {
        return Err(anyhow!("--risk-max-total-exposure must be > 0"));
    }
    if !(cfg.data_integrity_alert_rate > 0.0 && cfg.data_integrity_alert_rate <= 1.0) {
        return Err(anyhow!("--data-integrity-alert-rate must be within (0, 1]"));
    }
    if cfg.data_integrity_alert_min_samples == 0 {
        return Err(anyhow!("--data-integrity-alert-min-samples must be > 0"));
    }
    if cfg.data_integrity_alert_consecutive == 0 {
        return Err(anyhow!("--data-integrity-alert-consecutive must be > 0"));
    }
    if cfg.scan_market_limit == 0 {
        return Err(anyhow!("--scan-market-limit must be > 0"));
    }
    if cfg.scan_top_volume == 0 {
        return Err(anyhow!("--scan-top-volume must be > 0"));
    }
    if cfg.scan_max_workers == 0 {
        return Err(anyhow!("--scan-max-workers must be > 0"));
    }
    if cfg.scan_interval_ms == 0 {
        return Err(anyhow!("--scan-interval-ms must be > 0"));
    }
    if cfg.scan_candidate_pool_size == 0 {
        return Err(anyhow!("--scan-candidate-pool-size must be > 0"));
    }
    if cfg.scan_request_timeout_ms == 0 {
        return Err(anyhow!("--scan-request-timeout-ms must be > 0"));
    }

    Ok(cfg)
}

fn print_help() {
    println!(
        "Usage: cargo run -p app -- [options]\n\n\
         Options:\n\
           --run-mode <low-latency|debug-replay>\n\
                                         Runtime profile (default: low-latency)\n\
           --source <mock|polymarket>    Data source (default: mock)\n\
           --market-select-mode <manual|auto>\n\
                                         Market selection mode (default: manual)\n\
           --market-ids <id1,id2>        Subscribed token/market ids\n\
           --strategies <s1,s2>          Enabled strategy plugins (default: book_edge_v1)\n\
           --market-slug <slug>          Resolve slug to all outcome token ids (polymarket)\n\
           --ws-url <URL>                Market websocket url\n\
           --rest-url <URL>              REST snapshot base url\n\
           --max-events <-1|N>           Number of events to process before exit; -1 means unlimited (default: 20)\n\
           --event-delay-ms <MS>         Mock delay between messages (default: 50)\n\
           --heartbeat-interval-ms <MS>  Heartbeat interval for process health log (default: 5000)\n\
           --emit-business-logs          Emit high-frequency opportunity/order lifecycle logs (default: off)\n\
           --simulate-disconnect-every <N>\n\
                                         Mock-only: inject a disconnect every N events (default: 0)\n\
           --min-edge-bps <BPS>          Strategy threshold (default: 5)\n\
           --order-size <SIZE>           Paper execution order size (default: 10)\n\
           --fee-bps <BPS>               Paper fee in bps (default: 0)\n\
           --risk-max-order-size <SIZE>  Risk cap: max single order size (default: 50)\n\
           --risk-max-total-exposure <SIZE>\n\
                                         Risk cap: max cumulative filled exposure (default: 500)\n\
           --risk-cooldown-ms <MS>       Risk rule: per-market cooldown window (default: 0)\n\
           --risk-circuit-breaker-rejections <N>\n\
                                         Risk rule: consecutive rejection threshold for circuit open (default: 5)\n\
           --data-integrity-alert-rate <RATIO>\n\
                                         Alert rule: integrity error ratio threshold in 1m window (default: 0.01)\n\
           --data-integrity-alert-min-samples <N>\n\
                                         Alert rule: minimum raw samples before ratio alert (default: 20)\n\
           --data-integrity-alert-consecutive <N>\n\
                                         Alert rule: consecutive integrity errors threshold (default: 3)\n\
           --scan-market-limit <N>       Auto-mode scanner: gamma fetch size (default: 500)\n\
           --scan-top-volume <N>         Auto-mode scanner: top N by volume to inspect (default: 120)\n\
           --scan-max-workers <N>        Auto-mode scanner: max concurrent /book workers (default: 16)\n\
           --scan-interval-ms <MS>       Auto-mode scanner: refresh interval (default: 15000)\n\
           --scan-min-edge-bps <BPS>     Auto-mode scanner: candidate filter threshold (default: -20)\n\
           --scan-candidate-pool-size <N>\n\
                                         Auto-mode scanner: retained candidate pool size (default: 20)\n\
           --scan-switch-min-improvement-bps <BPS>\n\
                                         Auto-mode scanner: min edge improvement to switch market (default: 2)\n\
           --scan-request-timeout-ms <MS>\n\
                                         Auto-mode scanner: per-request timeout (default: 3000)\n\
           --output <PATH>               JSONL output path (default: data/events.jsonl)\n"
    );
}

fn init_tracing() -> WorkerGuard {
    let filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("warn"));
    let (non_blocking, guard) = tracing_appender::non_blocking(std::io::stdout());

    tracing_subscriber::fmt()
        .with_env_filter(filter)
        .json()
        .with_target(true)
        .with_writer(non_blocking)
        .init();

    guard
}

fn build_runtime(run_id: &str, cfg: &AppConfig) -> IngestionRuntime {
    match cfg.source {
        MarketSource::Mock => {
            let stream = match max_events_limit(cfg.max_events) {
                Some(limit) => MockMarketStream::new(run_id.to_string(), cfg.event_delay_ms, limit),
                None => MockMarketStream::unlimited(run_id.to_string(), cfg.event_delay_ms),
            }
            .with_disconnect_every(cfg.simulate_disconnect_every);
            let snapshot = MockSnapshotClient;
            let ingestion = ResilientIngestion::new(
                stream,
                snapshot,
                run_id.to_string(),
                cfg.market_ids.clone(),
                100,
            );
            IngestionRuntime::Mock(Box::new(ingestion))
        }
        MarketSource::Polymarket => {
            let stream = PolymarketWsMarketStream::new(
                run_id.to_string(),
                cfg.market_ws_url.clone(),
                cfg.market_ids.clone(),
            );
            let snapshot = PolymarketRestSnapshotClient::new(cfg.market_rest_url.clone());
            let ingestion = ResilientIngestion::new(
                stream,
                snapshot,
                run_id.to_string(),
                cfg.market_ids.clone(),
                500,
            );
            IngestionRuntime::Polymarket(Box::new(ingestion))
        }
    }
}

fn max_events_limit(max_events: i64) -> Option<usize> {
    if max_events == -1 {
        None
    } else {
        Some(max_events as usize)
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    let _guard = init_tracing();
    let mut cfg = parse_args()?;
    let run_id = Uuid::new_v4().to_string();
    let persist_full_events = cfg.run_mode.persist_full_events();
    let business_logs_enabled = cfg.emit_business_logs && persist_full_events;

    if cfg.emit_business_logs && !business_logs_enabled {
        warn!(
            requested_emit_business_logs = cfg.emit_business_logs,
            run_mode = ?cfg.run_mode,
            "emit_business_logs ignored in low-latency mode; use --run-mode debug-replay to enable"
        );
    }

    let mut candidate_updates: Option<mpsc::Receiver<ComplementScanSnapshot>> = None;
    let mut active_selection =
        ActiveMarketSelection::from_manual(cfg.market_ids.clone(), cfg.market_slug.clone());

    if matches!(cfg.source, MarketSource::Polymarket) {
        match cfg.market_select_mode {
            MarketSelectMode::Manual => {
                if let Some(slug) = cfg.market_slug.clone() {
                    let resolved = resolve_market_ids_from_slug(&slug).await?;
                    info!(
                        market_slug = %slug,
                        question = %resolved.question,
                        outcomes = ?resolved.outcomes,
                        resolved_market_ids = ?resolved.market_ids,
                        "market slug resolved"
                    );
                    cfg.market_ids = resolved.market_ids;
                    active_selection =
                        ActiveMarketSelection::from_manual(cfg.market_ids.clone(), Some(slug));
                } else {
                    active_selection = ActiveMarketSelection::from_manual(
                        cfg.market_ids.clone(),
                        cfg.market_slug.clone(),
                    );
                }
            }
            MarketSelectMode::Auto => {
                let initial_snapshot = scan_complement_candidates(&cfg).await?;
                let best = initial_snapshot.candidates.first().ok_or_else(|| {
                    anyhow!(
                        "auto market selection found no candidates (scan_top_volume={}, scan_min_edge_bps={})",
                        cfg.scan_top_volume,
                        cfg.scan_min_edge_bps
                    )
                })?;

                info!(
                    event_name = "candidate_pool_bootstrap",
                    run_id = %run_id,
                    scanned_markets = initial_snapshot.scanned_markets,
                    candidate_count = initial_snapshot.candidates.len(),
                    selected_slug = %best.slug,
                    selected_question = %best.question,
                    selected_ask_leg_a = %best.ask_leg_a,
                    selected_ask_leg_b = %best.ask_leg_b,
                    selected_edge_bps = best.edge_bps,
                    selected_implied_cost = %best.implied_cost,
                    selected_market_ids = ?vec![best.token_leg_a.clone(), best.token_leg_b.clone()],
                    "candidate_pool_bootstrap"
                );

                cfg.market_ids = vec![best.token_leg_a.clone(), best.token_leg_b.clone()];
                cfg.market_slug = Some(best.slug.clone());
                active_selection = ActiveMarketSelection::from_candidate(best);
                candidate_updates = Some(spawn_candidate_scanner(run_id.clone(), cfg.clone()));
            }
        }
    }

    info!(
        run_id = %run_id,
        run_mode = ?cfg.run_mode,
        source = ?cfg.source,
        market_select_mode = ?cfg.market_select_mode,
        market_slug = ?cfg.market_slug,
        market_ids = ?cfg.market_ids,
        active_market_ids = ?active_selection.market_ids,
        strategies = ?cfg.strategies,
        max_events = cfg.max_events,
        max_events_unlimited = cfg.max_events == -1,
        event_delay_ms = cfg.event_delay_ms,
        heartbeat_interval_ms = cfg.heartbeat_interval_ms,
        emit_business_logs = business_logs_enabled,
        persist_full_events,
        simulate_disconnect_every = cfg.simulate_disconnect_every,
        min_edge_bps = cfg.min_edge_bps,
        order_size = %cfg.order_size,
        fee_bps = cfg.fee_bps,
        risk_max_order_size = %cfg.risk_max_order_size,
        risk_max_total_exposure = %cfg.risk_max_total_exposure,
        risk_cooldown_ms = cfg.risk_cooldown_ms,
        risk_circuit_breaker_rejections = cfg.risk_circuit_breaker_rejections,
        data_integrity_alert_rate = cfg.data_integrity_alert_rate,
        data_integrity_alert_min_samples = cfg.data_integrity_alert_min_samples,
        data_integrity_alert_consecutive = cfg.data_integrity_alert_consecutive,
        scan_market_limit = cfg.scan_market_limit,
        scan_top_volume = cfg.scan_top_volume,
        scan_max_workers = cfg.scan_max_workers,
        scan_interval_ms = cfg.scan_interval_ms,
        scan_min_edge_bps = cfg.scan_min_edge_bps,
        scan_candidate_pool_size = cfg.scan_candidate_pool_size,
        scan_switch_min_improvement_bps = cfg.scan_switch_min_improvement_bps,
        scan_request_timeout_ms = cfg.scan_request_timeout_ms,
        ws_url = %cfg.market_ws_url,
        rest_url = %cfg.market_rest_url,
        output = %cfg.output_path,
        event_name = "process_started",
        "process_started"
    );

    let mut ingestion = build_runtime(&run_id, &cfg);
    let normalizer = SimpleEventNormalizer;
    let mut strategy = StrategyEngine::from_builtin_ids(
        &cfg.strategies,
        cfg.min_edge_bps,
        cfg.fee_bps,
        &cfg.market_ids,
    )?;
    let mut market_state = MarketStateStore::new();
    let mut execution = PaperExecutionEngine::new(cfg.fee_bps, cfg.order_size);
    let mut risk_guard = RiskGuard::new();
    let risk_cfg = RiskGuardConfig {
        max_order_size: cfg.risk_max_order_size,
        max_total_exposure: cfg.risk_max_total_exposure,
        cooldown_ms: cfg.risk_cooldown_ms,
        circuit_breaker_rejections: cfg.risk_circuit_breaker_rejections,
    };
    let store = JsonlEventStore::new(&cfg.output_path).await?;

    let normalize_ctx = NormalizeContext {
        run_id: run_id.clone(),
    };
    let strategy_ctx = StrategyContext {
        run_id: run_id.clone(),
    };
    let execution_ctx = ExecutionContext {
        run_id: run_id.clone(),
    };

    let data_integrity_alert_policy = DataIntegrityAlertPolicy {
        error_rate: cfg.data_integrity_alert_rate,
        min_samples: cfg.data_integrity_alert_min_samples,
        consecutive_errors: cfg.data_integrity_alert_consecutive,
    };
    let mut stats = RunStats::default();
    let mut health = RuntimeHealth::new(domain::now_ms(), data_integrity_alert_policy);

    ingestion.connect().await?;

    'run: loop {
        let maybe_raw = if let Some(candidate_rx) = candidate_updates.as_mut() {
            tokio::select! {
                candidate_snapshot = candidate_rx.recv() => {
                    match candidate_snapshot {
                        Some(snapshot) => {
                            stats.candidate_pool_updates += 1;
                            if apply_candidate_snapshot(
                                &run_id,
                                &mut cfg,
                                snapshot,
                                &mut active_selection,
                                &mut ingestion,
                                &mut strategy,
                                &mut market_state,
                            )
                            .await?
                            {
                                stats.candidate_pool_switches += 1;
                            }
                            continue 'run;
                        }
                        None => {
                            warn!(
                                event_name = "candidate_pool_scanner_stopped",
                                run_id = %run_id,
                                "candidate_pool_scanner_stopped"
                            );
                            candidate_updates = None;
                            ingestion.next_ordered().await?
                        }
                    }
                }
                raw = ingestion.next_ordered() => raw?,
            }
        } else {
            ingestion.next_ordered().await?
        };

        let Some(raw) = maybe_raw else {
            break;
        };

        health.record_raw_message(domain::now_ms());
        stats.raw_messages += 1;
        debug!(
            event_id = %raw.event_id,
            source = ?raw.source,
            source_seq = ?raw.source_seq,
            bid_levels = raw.book_bids.len(),
            ask_levels = raw.book_asks.len(),
            "raw message received"
        );

        let market_events = match normalizer.normalize(raw, &normalize_ctx) {
            Ok(events) => events,
            Err(err) => {
                stats.data_integrity_errors += 1;
                match err.kind() {
                    DataIntegrityKind::Schema => stats.data_integrity_schema_errors += 1,
                    DataIntegrityKind::Invariant => stats.data_integrity_invariant_errors += 1,
                }
                warn!(
                    event_name = "data_integrity_error",
                    error_kind = ?err.kind(),
                    error_code = %err.code(),
                    error_detail = %err.detail(),
                    "data_integrity_error"
                );
                health.mark_data_integrity_error(&run_id, domain::now_ms());
                continue;
            }
        };
        health.mark_data_integrity_success();
        for market_event in market_events {
            stats.market_events += 1;
            health.record_market_event(domain::now_ms());
            if persist_full_events {
                store
                    .append(&StoredEvent::from_market(&run_id, &market_event))
                    .await?;
                stats.persisted_events += 1;
            }

            let strategy_event = market_state.apply_event(&market_event);
            debug!(
                event_id = %strategy_event.event_id,
                market_id = %strategy_event.market_id,
                state_bid_levels = strategy_event.book_bids.len(),
                state_ask_levels = strategy_event.book_asks.len(),
                state_best_bid = ?strategy_event.best_bid,
                state_best_ask = ?strategy_event.best_ask,
                "market state updated"
            );

            let opportunities = strategy.on_market_event(&strategy_event, &strategy_ctx)?;
            for opp in opportunities {
                stats.opportunities += 1;
                if business_logs_enabled {
                    info!(
                        event_name = "opportunity_emitted",
                        opportunity_id = %opp.opportunity_id,
                        edge_bps = opp.edge_bps,
                        market_id = %opp.market_id,
                        "opportunity_emitted"
                    );
                }

                if persist_full_events {
                    store
                        .append(&StoredEvent::from_opportunity(&run_id, &opp))
                        .await?;
                    stats.persisted_events += 1;
                }

                let risk_check_ts = domain::now_ms();
                let risk_decision = match parse_bundle_risk_legs(&opp, cfg.order_size) {
                    Ok(Some(bundle_legs)) => {
                        risk_guard.evaluate_bundle(&risk_cfg, &opp, &bundle_legs, risk_check_ts)
                    }
                    Ok(None) => risk_guard.evaluate(&risk_cfg, &opp, cfg.order_size, risk_check_ts),
                    Err(err) => RiskDecision::Reject {
                        code: "RISK_INVALID_ORDER_SIZE",
                        reason: format!("invalid bundle risk input: {err}"),
                        order_size: cfg.order_size,
                    },
                };
                let executions = match risk_decision {
                    RiskDecision::Allow { order_size } => {
                        debug!(
                            event_name = "risk_order_approved",
                            opportunity_id = %opp.opportunity_id,
                            order_size = %order_size,
                            "risk_order_approved"
                        );
                        execution.on_opportunity(&opp, &execution_ctx).await?
                    }
                    RiskDecision::Reject {
                        code,
                        reason,
                        order_size,
                    } => {
                        stats.risk_rejections += 1;
                        warn!(
                            event_name = "risk_order_rejected",
                            opportunity_id = %opp.opportunity_id,
                            market_id = %opp.market_id,
                            order_size = %order_size,
                            error_code = code,
                            reason = %reason,
                            "risk_order_rejected"
                        );
                        vec![build_risk_rejection_event(
                            &opp,
                            order_size,
                            code,
                            risk_check_ts,
                        )]
                    }
                };
                risk_guard.on_execution_outcome(&executions);
                for exec in executions {
                    stats.execution_events += 1;
                    if business_logs_enabled {
                        if matches!(exec.status, domain::ExecutionStatus::Accepted) {
                            info!(
                                event_name = "paper_order_submitted",
                                execution_event_id = %exec.execution_event_id,
                                order_id = %exec.order_id,
                                status = ?exec.status,
                                "paper_order_submitted"
                            );
                        } else {
                            info!(
                                event_name = "paper_order_updated",
                                execution_event_id = %exec.execution_event_id,
                                order_id = %exec.order_id,
                                status = ?exec.status,
                                pnl = %exec.pnl_estimate,
                                "paper_order_updated"
                            );
                        }
                    }

                    if cfg.run_mode.persist_execution_event(&exec.status) {
                        store
                            .append(&StoredEvent::from_execution(&run_id, &exec))
                            .await?;
                        stats.persisted_events += 1;
                    }
                }
            }
        }

        let now_ms = domain::now_ms();
        health.maybe_recover_degraded(&run_id, now_ms);
        health.maybe_emit_heartbeat(&run_id, &stats, now_ms, cfg.heartbeat_interval_ms);

        if let Some(limit) = max_events_limit(cfg.max_events) {
            if stats.raw_messages >= limit {
                info!(max_events = cfg.max_events, "max event threshold reached");
                break;
            }
        }
    }

    let final_health_now_ms = domain::now_ms();
    health.maybe_recover_degraded(&run_id, final_health_now_ms);
    health.emit_heartbeat(&run_id, &stats, final_health_now_ms);

    ingestion.shutdown(2_000).await?;
    execution.shutdown(2_000).await?;
    store.flush(5_000).await?;

    let persisted_events = stats.persisted_events;

    info!(
        run_id = %run_id,
        run_mode = ?cfg.run_mode,
        market_select_mode = ?cfg.market_select_mode,
        active_market_ids = ?active_selection.market_ids,
        active_market_slug = ?active_selection.market_slug,
        raw_messages = stats.raw_messages,
        market_events = stats.market_events,
        opportunities = stats.opportunities,
        execution_events = stats.execution_events,
        candidate_pool_updates = stats.candidate_pool_updates,
        candidate_pool_switches = stats.candidate_pool_switches,
        risk_rejections = stats.risk_rejections,
        data_integrity_errors = stats.data_integrity_errors,
        data_integrity_schema_errors = stats.data_integrity_schema_errors,
        data_integrity_invariant_errors = stats.data_integrity_invariant_errors,
        risk_total_exposure = %risk_guard.total_exposure(),
        risk_consecutive_rejections = risk_guard.consecutive_rejections(),
        degraded_mode = health.degraded,
        persisted_events,
        event_name = "process_terminating",
        "process_terminating"
    );

    println!(
        "Run finished. run_id={run_id} mode={:?} select_mode={:?} raw={} market={} opp={} exec={} pool_updates={} pool_switches={} risk_reject={} exposure={} data_integrity={} persisted={} output={}",
        cfg.run_mode,
        cfg.market_select_mode,
        stats.raw_messages,
        stats.market_events,
        stats.opportunities,
        stats.execution_events,
        stats.candidate_pool_updates,
        stats.candidate_pool_switches,
        stats.risk_rejections,
        risk_guard.total_exposure(),
        stats.data_integrity_errors,
        persisted_events,
        cfg.output_path
    );

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use domain::{DataSource, EventType, ExecutionStatus, MarketEvent, ReplayQuery};

    #[test]
    fn low_latency_persists_terminal_execution_only() {
        assert!(!RunMode::LowLatency.persist_execution_event(&ExecutionStatus::Accepted));
        assert!(!RunMode::LowLatency.persist_execution_event(&ExecutionStatus::PartialFill));
        assert!(RunMode::LowLatency.persist_execution_event(&ExecutionStatus::Filled));
        assert!(RunMode::LowLatency.persist_execution_event(&ExecutionStatus::Cancelled));
        assert!(RunMode::LowLatency.persist_execution_event(&ExecutionStatus::Rejected));
        assert!(RunMode::LowLatency.persist_execution_event(&ExecutionStatus::Expired));
    }

    #[test]
    fn debug_replay_persists_all_execution_events() {
        assert!(RunMode::DebugReplay.persist_execution_event(&ExecutionStatus::Accepted));
        assert!(RunMode::DebugReplay.persist_execution_event(&ExecutionStatus::PartialFill));
        assert!(RunMode::DebugReplay.persist_execution_event(&ExecutionStatus::Filled));
        assert!(RunMode::DebugReplay.persist_execution_event(&ExecutionStatus::Cancelled));
        assert!(RunMode::DebugReplay.persist_execution_event(&ExecutionStatus::Rejected));
        assert!(RunMode::DebugReplay.persist_execution_event(&ExecutionStatus::Expired));
    }

    #[test]
    fn data_integrity_alert_triggers_on_consecutive_errors() {
        let policy = DataIntegrityAlertPolicy {
            error_rate: 0.5,
            min_samples: 100,
            consecutive_errors: 3,
        };
        assert!(!should_raise_data_integrity_alert(10, 2, 2, policy));
        assert!(should_raise_data_integrity_alert(10, 2, 3, policy));
    }

    #[test]
    fn data_integrity_alert_rate_requires_min_samples() {
        let policy = DataIntegrityAlertPolicy {
            error_rate: 0.1,
            min_samples: 20,
            consecutive_errors: 5,
        };
        assert!(!should_raise_data_integrity_alert(10, 5, 1, policy));
        assert!(should_raise_data_integrity_alert(20, 2, 1, policy));
    }

    #[test]
    fn resolve_market_from_records_extracts_token_ids() {
        let records = vec![GammaMarketRecord {
            slug: Some(serde_json::json!("my-market")),
            question: Some(serde_json::json!("Q")),
            outcomes: Some(serde_json::json!("[\"Yes\",\"No\"]")),
            clob_token_ids: Some(serde_json::json!("[\"id-yes\",\"id-no\"]")),
            volume_24h: Some(serde_json::json!(123.0)),
        }];

        let resolved = resolve_market_from_records(&records, "my-market").expect("must resolve");
        assert_eq!(
            resolved.market_ids,
            vec!["id-yes".to_string(), "id-no".to_string()]
        );
        assert_eq!(resolved.outcomes, vec!["Yes".to_string(), "No".to_string()]);
    }

    #[test]
    fn resolve_market_from_records_rejects_unknown_slug() {
        let records = vec![GammaMarketRecord {
            slug: Some(serde_json::json!("other-market")),
            question: None,
            outcomes: Some(serde_json::json!("[\"Yes\",\"No\"]")),
            clob_token_ids: Some(serde_json::json!("[\"id-yes\",\"id-no\"]")),
            volume_24h: None,
        }];

        let err = resolve_market_from_records(&records, "missing-market")
            .expect_err("should fail on unknown slug");
        assert!(err.to_string().contains("market slug not found"));
    }

    #[test]
    fn parse_scan_seed_extracts_first_two_unique_legs() {
        let record = GammaMarketRecord {
            slug: Some(serde_json::json!("scan-market")),
            question: Some(serde_json::json!("Scan Question")),
            outcomes: Some(serde_json::json!("[\"Yes\",\"No\"]")),
            clob_token_ids: Some(serde_json::json!("[\"id-a\",\"id-a\",\"id-b\"]")),
            volume_24h: Some(serde_json::json!("77.0")),
        };

        let seed = parse_scan_seed(&record).expect("seed should parse");
        assert_eq!(seed.token_leg_a, "id-a");
        assert_eq!(seed.token_leg_b, "id-b");
        assert_eq!(seed.volume_24h, 77.0);
    }

    #[test]
    fn parse_gamma_market_records_accepts_data_wrapped_payload() {
        let payload = serde_json::json!({
            "data": [
                {
                    "slug": "wrapped-market",
                    "question": "Wrapped",
                    "clobTokenIds": "[\"id-a\",\"id-b\"]",
                    "outcomes": "[\"Yes\",\"No\"]"
                }
            ]
        });
        let payload_bytes = serde_json::to_vec(&payload).expect("json");
        let records = parse_gamma_market_records(&payload_bytes, "test-context")
            .expect("wrapped payload should parse");

        assert_eq!(records.len(), 1);
        assert_eq!(
            parse_optional_string_field(records[0].slug.as_ref()).as_deref(),
            Some("wrapped-market")
        );
    }

    #[test]
    fn should_switch_candidate_respects_improvement_threshold() {
        let active = ActiveMarketSelection {
            market_ids: vec!["id-a".to_string(), "id-b".to_string()],
            market_slug: Some("active".to_string()),
            edge_bps: Some(-9),
            implied_cost: Some(Decimal::new(1001, 3)),
        };
        let better = ComplementScanCandidate {
            slug: "next".to_string(),
            question: "next".to_string(),
            volume_24h: 1000.0,
            token_leg_a: "id-c".to_string(),
            token_leg_b: "id-d".to_string(),
            ask_leg_a: Decimal::new(5, 2),
            ask_leg_b: Decimal::new(94, 2),
            implied_cost: Decimal::new(99, 2),
            edge_bps: 100,
        };
        let slightly_better = ComplementScanCandidate {
            edge_bps: -8,
            ..better.clone()
        };

        assert!(should_switch_candidate(&active, &better, 2));
        assert!(!should_switch_candidate(&active, &slightly_better, 2));
    }

    #[tokio::test]
    async fn market_to_execution_pipeline_persists_replayable_timeline() {
        let run_id = format!("run-{}", Uuid::new_v4());
        let mut output_path = std::env::temp_dir();
        output_path.push(format!("ab004_pipeline_{run_id}.jsonl"));

        let store = JsonlEventStore::new(&output_path)
            .await
            .expect("store should be created");
        let mut state_store = MarketStateStore::new();
        let mut strategy = StrategyEngine::from_builtin_ids(
            &["placeholder_v1".to_string()],
            1,
            0,
            &["market-1".to_string()],
        )
        .expect("strategy engine should be created");
        let mut execution = PaperExecutionEngine::new(0, Decimal::new(10, 0));

        let market_event = MarketEvent {
            event_id: "test-market-1".to_string(),
            run_id: run_id.clone(),
            source: DataSource::Ws,
            market_id: "market-1".to_string(),
            outcome_id: Some("yes".to_string()),
            best_bid: Some(Decimal::new(50, 2)),
            best_ask: Some(Decimal::new(51, 2)),
            last_trade: Some(Decimal::new(50, 2)),
            bid_size: Some(Decimal::new(10, 0)),
            ask_size: Some(Decimal::new(10, 0)),
            book_bids: vec![],
            book_asks: vec![],
            source_seq: Some(1),
            recovery_applied: false,
            ts_event_ms: domain::now_ms(),
            ts_ingest_ms: domain::now_ms(),
        };

        store
            .append(&StoredEvent::from_market(&run_id, &market_event))
            .await
            .expect("market event should be persisted");

        let hydrated = state_store.apply_event(&market_event);
        let opportunities = strategy
            .on_market_event(
                &hydrated,
                &StrategyContext {
                    run_id: run_id.clone(),
                },
            )
            .expect("strategy should emit opportunities");
        assert_eq!(opportunities.len(), 1);

        let opp = &opportunities[0];
        store
            .append(&StoredEvent::from_opportunity(&run_id, opp))
            .await
            .expect("opportunity should be persisted");

        let executions = execution
            .on_opportunity(
                opp,
                &ExecutionContext {
                    run_id: run_id.clone(),
                },
            )
            .await
            .expect("execution should run");
        assert!(
            !executions.is_empty(),
            "should produce at least one execution event"
        );
        for exec in &executions {
            store
                .append(&StoredEvent::from_execution(&run_id, exec))
                .await
                .expect("execution event should be persisted");
        }

        store.flush(1_000).await.expect("flush should succeed");
        let replay = store
            .load_range(ReplayQuery {
                run_id: run_id.clone(),
                start_ts_ms: None,
                end_ts_ms: None,
            })
            .await
            .expect("replay should load");

        let market_count = replay
            .iter()
            .filter(|event| matches!(event.event_type, EventType::Market))
            .count();
        let opportunity_count = replay
            .iter()
            .filter(|event| matches!(event.event_type, EventType::Opportunity))
            .count();
        let execution_count = replay
            .iter()
            .filter(|event| matches!(event.event_type, EventType::Execution))
            .count();

        assert_eq!(market_count, 1);
        assert_eq!(opportunity_count, 1);
        assert!(
            execution_count >= 1,
            "replay must contain execution timeline events"
        );

        let _ = tokio::fs::remove_file(&output_path).await;
    }

    #[tokio::test]
    async fn risk_guard_pass_and_reject_paths_are_persisted() {
        let run_id = format!("run-{}", Uuid::new_v4());
        let mut output_path = std::env::temp_dir();
        output_path.push(format!("ab016_risk_guard_{run_id}.jsonl"));

        let store = JsonlEventStore::new(&output_path)
            .await
            .expect("store should be created");
        let mut state_store = MarketStateStore::new();
        let mut strategy = StrategyEngine::from_builtin_ids(
            &["book_edge_v1".to_string()],
            1,
            0,
            &["market-1".to_string()],
        )
        .expect("strategy engine should be created");
        let mut execution = PaperExecutionEngine::new(0, Decimal::new(10, 0));
        let mut risk_guard = RiskGuard::new();
        let reject_cfg = RiskGuardConfig {
            max_order_size: Decimal::new(5, 0),
            max_total_exposure: Decimal::new(500, 0),
            cooldown_ms: 0,
            circuit_breaker_rejections: 10,
        };
        let allow_cfg = RiskGuardConfig {
            max_order_size: Decimal::new(50, 0),
            max_total_exposure: Decimal::new(500, 0),
            cooldown_ms: 0,
            circuit_breaker_rejections: 10,
        };

        let market_event = MarketEvent {
            event_id: "risk-market-1".to_string(),
            run_id: run_id.clone(),
            source: DataSource::Ws,
            market_id: "market-1".to_string(),
            outcome_id: Some("yes".to_string()),
            best_bid: Some(Decimal::new(50, 2)),
            best_ask: Some(Decimal::new(55, 2)),
            last_trade: Some(Decimal::new(52, 2)),
            bid_size: Some(Decimal::new(20, 0)),
            ask_size: Some(Decimal::new(10, 0)),
            book_bids: vec![],
            book_asks: vec![],
            source_seq: Some(1),
            recovery_applied: false,
            ts_event_ms: domain::now_ms(),
            ts_ingest_ms: domain::now_ms(),
        };

        store
            .append(&StoredEvent::from_market(&run_id, &market_event))
            .await
            .expect("market event should be persisted");

        let hydrated = state_store.apply_event(&market_event);
        let opportunities = strategy
            .on_market_event(
                &hydrated,
                &StrategyContext {
                    run_id: run_id.clone(),
                },
            )
            .expect("strategy should emit opportunities");
        assert_eq!(opportunities.len(), 1);
        let opp = opportunities[0].clone();

        store
            .append(&StoredEvent::from_opportunity(&run_id, &opp))
            .await
            .expect("opportunity should be persisted");

        let reject_ts = domain::now_ms();
        let rejected = match risk_guard.evaluate(&reject_cfg, &opp, Decimal::new(10, 0), reject_ts)
        {
            RiskDecision::Reject {
                code, order_size, ..
            } => build_risk_rejection_event(&opp, order_size, code, reject_ts),
            RiskDecision::Allow { .. } => panic!("risk guard should reject oversized order"),
        };
        assert_eq!(rejected.status, ExecutionStatus::Rejected);
        assert_eq!(rejected.error_code.as_deref(), Some("RISK_MAX_ORDER_SIZE"));
        risk_guard.on_execution_outcome(std::slice::from_ref(&rejected));
        store
            .append(&StoredEvent::from_execution(&run_id, &rejected))
            .await
            .expect("risk rejection event should be persisted");

        let allowed =
            match risk_guard.evaluate(&allow_cfg, &opp, Decimal::new(10, 0), reject_ts + 1_000) {
                RiskDecision::Allow { .. } => execution
                    .on_opportunity(
                        &opp,
                        &ExecutionContext {
                            run_id: run_id.clone(),
                        },
                    )
                    .await
                    .expect("execution should run on allowed opportunity"),
                RiskDecision::Reject { code, .. } => {
                    panic!("risk guard should allow this order but rejected with {code}")
                }
            };
        assert!(
            !allowed.is_empty(),
            "allowed path should emit execution events"
        );
        risk_guard.on_execution_outcome(&allowed);
        for exec in &allowed {
            store
                .append(&StoredEvent::from_execution(&run_id, exec))
                .await
                .expect("execution events should be persisted");
        }

        store.flush(1_000).await.expect("flush should succeed");
        let replay = store
            .load_range(ReplayQuery {
                run_id: run_id.clone(),
                start_ts_ms: None,
                end_ts_ms: None,
            })
            .await
            .expect("replay should load");

        let execution_events: Vec<domain::ExecutionEvent> = replay
            .iter()
            .filter(|event| matches!(event.event_type, EventType::Execution))
            .map(|event| {
                serde_json::from_value(event.payload.clone())
                    .expect("execution payload should deserialize")
            })
            .collect();
        let risk_rejected_count = execution_events
            .iter()
            .filter(|exec| exec.error_code.as_deref() == Some("RISK_MAX_ORDER_SIZE"))
            .count();
        let accepted_count = execution_events
            .iter()
            .filter(|exec| exec.status == ExecutionStatus::Accepted)
            .count();

        assert_eq!(risk_rejected_count, 1);
        assert!(
            accepted_count >= 1,
            "allowed branch should produce accepted execution event"
        );

        let _ = tokio::fs::remove_file(&output_path).await;
    }

    #[tokio::test]
    async fn execution_replay_is_deterministic_for_same_market_input() {
        async fn run_once(
            run_id: String,
            output_path: &std::path::Path,
        ) -> Vec<domain::ExecutionEvent> {
            let store = JsonlEventStore::new(output_path)
                .await
                .expect("store should be created");
            let mut state_store = MarketStateStore::new();
            let mut strategy = StrategyEngine::from_builtin_ids(
                &["book_edge_v1".to_string()],
                1,
                0,
                &["market-1".to_string()],
            )
            .expect("strategy engine should be created");
            let mut execution = PaperExecutionEngine::new(0, Decimal::new(10, 0));

            let market_event = MarketEvent {
                event_id: "deterministic-market-1".to_string(),
                run_id: run_id.clone(),
                source: DataSource::Ws,
                market_id: "market-1".to_string(),
                outcome_id: Some("yes".to_string()),
                best_bid: Some(Decimal::new(50, 2)),
                best_ask: Some(Decimal::new(55, 2)),
                last_trade: Some(Decimal::new(52, 2)),
                bid_size: Some(Decimal::new(20, 0)),
                ask_size: Some(Decimal::new(10, 0)),
                book_bids: vec![],
                book_asks: vec![],
                source_seq: Some(1),
                recovery_applied: false,
                ts_event_ms: domain::now_ms(),
                ts_ingest_ms: domain::now_ms(),
            };

            store
                .append(&StoredEvent::from_market(&run_id, &market_event))
                .await
                .expect("market event should be persisted");

            let hydrated = state_store.apply_event(&market_event);
            let opportunities = strategy
                .on_market_event(
                    &hydrated,
                    &StrategyContext {
                        run_id: run_id.clone(),
                    },
                )
                .expect("strategy should emit opportunities");
            assert_eq!(opportunities.len(), 1);

            let opp = opportunities[0].clone();
            store
                .append(&StoredEvent::from_opportunity(&run_id, &opp))
                .await
                .expect("opportunity should be persisted");

            let executions = execution
                .on_opportunity(
                    &opp,
                    &ExecutionContext {
                        run_id: run_id.clone(),
                    },
                )
                .await
                .expect("execution should run");
            for exec in &executions {
                store
                    .append(&StoredEvent::from_execution(&run_id, exec))
                    .await
                    .expect("execution event should be persisted");
            }

            store.flush(1_000).await.expect("flush should pass");
            let replay = store
                .load_range(ReplayQuery {
                    run_id: run_id.clone(),
                    start_ts_ms: None,
                    end_ts_ms: None,
                })
                .await
                .expect("replay should load");

            replay
                .iter()
                .filter(|event| matches!(event.event_type, EventType::Execution))
                .map(|event| {
                    serde_json::from_value(event.payload.clone())
                        .expect("execution payload should deserialize")
                })
                .collect()
        }

        let run_id_a = format!("run-{}", Uuid::new_v4());
        let run_id_b = format!("run-{}", Uuid::new_v4());

        let mut path_a = std::env::temp_dir();
        path_a.push(format!("ab017_replay_a_{run_id_a}.jsonl"));
        let mut path_b = std::env::temp_dir();
        path_b.push(format!("ab017_replay_b_{run_id_b}.jsonl"));

        let first = run_once(run_id_a.clone(), &path_a).await;
        let second = run_once(run_id_b.clone(), &path_b).await;

        assert_eq!(first.len(), second.len());
        for (a, b) in first.iter().zip(second.iter()) {
            assert_eq!(a.execution_event_id, b.execution_event_id);
            assert_eq!(a.order_id, b.order_id);
            assert_eq!(a.status, b.status);
            assert_eq!(a.filled_size, b.filled_size);
            assert_eq!(a.error_code, b.error_code);
            assert_eq!(a.order_size, b.order_size);
        }

        let _ = tokio::fs::remove_file(path_a).await;
        let _ = tokio::fs::remove_file(path_b).await;
    }
}
