// @Input 依赖: [AppConfig 参数、workspace 各层 crate 能力、环境变量 RUST_LOG]
// @Output 提供: [应用编排运行主流程（ingestion->strategy->execution->risk->persistence）与结构化生命周期日志]
// @Pos 【身份】 app 编排模块，承载运行时调度、候选扫描、complement/closeout 监控与主循环编排。
//      【权力】 连接行情源、策略、执行、风控、存储并执行完整 paper trading 主链路。
//      【约束】 仅支持 paper 模式；不包含真实下单路径。

use crate::risk_guard::{
    build_risk_rejection_event, BundleRiskLeg, RiskDecision, RiskGuard, RiskGuardConfig,
};
use crate::runtime_health::{DataIntegrityAlertPolicy, RunStats, RuntimeHealth};
use adapters_market::{
    fetch_polymarket_top_of_book_with_policy_and_telemetry,
    fetch_polymarket_top_of_book_with_telemetry, MockMarketStream, MockSnapshotClient,
    PolymarketRestSnapshotClient, PolymarketWsMarketStream, RecoveryPolicy, RequestBudgetConfig,
    RequestBudgetGovernor, ResilientIngestion, SimpleEventNormalizer, TopOfBook,
    TopOfBookFetchPolicy, TopOfBookFetchTelemetry,
};
use adapters_storage::JsonlEventStore;
use anyhow::{anyhow, Result};
use domain::{
    DataIntegrityKind, EventNormalizer, EventStore, ExecutionContext, ExecutionEngine,
    NormalizeContext, OpportunityPayload, OpportunitySide, StoredEvent, Strategy, StrategyContext,
};
use engine_execution::PaperExecutionEngine;
use engine_strategy::{MarketStateStore, StrategyBuildOptions, StrategyEngine};
use reqwest::{header::RETRY_AFTER, Client, StatusCode};
use rust_decimal::prelude::ToPrimitive;
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::{HashMap, HashSet};
use std::hash::{Hash, Hasher};
use std::path::{Path, PathBuf};
use std::time::Duration;
use tokio::sync::mpsc;
use tokio::task::{JoinHandle, JoinSet};
use tokio::time::{sleep, sleep_until, Instant};
use tracing::{debug, info, warn};
use tracing_appender::non_blocking::WorkerGuard;
use tracing_subscriber::EnvFilter;
use uuid::Uuid;

mod monitor_state;
mod monitor_sync;

use monitor_state::{
    closeout_state_snapshot_path, complement_state_snapshot_path, load_closeout_positions_state,
    load_complement_positions_state, persist_closeout_positions_state,
    persist_complement_positions_state, rebuild_closeout_open_positions,
    rebuild_complement_open_positions,
};
#[cfg(test)]
use monitor_state::{CloseoutPositionStateSnapshot, ComplementPositionStateSnapshot};
use monitor_sync::{
    parse_closeout_pending_order, parse_complement_pending_order, send_closeout_monitor_command,
    send_complement_monitor_command, summarize_closeout_order_execution,
    sync_closeout_monitor_with_executions, sync_complement_monitor_with_executions,
};

const GAMMA_MARKETS_URL: &str = "https://gamma-api.polymarket.com/markets";
const DEFAULT_DATA_INTEGRITY_ALERT_RATE: f64 = 0.01;
const DEFAULT_DATA_INTEGRITY_ALERT_MIN_SAMPLES: usize = 20;
const DEFAULT_DATA_INTEGRITY_ALERT_CONSECUTIVE: usize = 3;
const DEFAULT_DEGRADED_RECOVER_HEALTHY_HEARTBEATS: usize = 3;
const DEFAULT_SCAN_MARKET_LIMIT: usize = 500;
const DEFAULT_SCAN_TOP_VOLUME: usize = 80;
const DEFAULT_SCAN_MAX_WORKERS: usize = 8;
const DEFAULT_SCAN_INTERVAL_MS: u64 = 20_000;
const DEFAULT_SCAN_ADAPTIVE_MAX_INTERVAL_MS: u64 = 60_000;
const DEFAULT_SCAN_MIN_EDGE_BPS: i64 = -20;
const DEFAULT_SCAN_CANDIDATE_POOL_SIZE: usize = 20;
const DEFAULT_SCAN_SWITCH_MIN_IMPROVEMENT_BPS: i64 = 2;
const DEFAULT_SCAN_REQUEST_TIMEOUT_MS: u64 = 3_000;
const DEFAULT_BOOK_REQUEST_BUDGET_RPS: usize = 40;
const DEFAULT_BOOK_REQUEST_BUDGET_BURST: usize = 40;
const SHORT_CYCLE_WINDOW_MS: i64 = 60 * 60 * 1_000;
const SHORT_CYCLE_5M_BASELINE_INTERVAL_MS: u64 = 120_000;
const SHORT_CYCLE_MID_BASELINE_INTERVAL_MS: u64 = 600_000;
const CLOSEOUT_WINDOW_MS: i64 = 2 * 60 * 60 * 1_000;
const CLOSEOUT_SCAN_MAX_PAGES: usize = 8;
const CLOSEOUT_SCAN_WORKER_CAP: usize = 4;
const SHORT_CYCLE_SCAN_WORKER_CAP: usize = 4;
const SHORT_CYCLE_BOUNDARY_OFFSETS_MS: [i64; 5] = [-90_000, -45_000, -10_000, 5_000, 15_000];
const SHORT_CYCLE_BOUNDARY_FAILURE_FALLBACK_OFFSET_MS: i64 = 30_000;
const FIVE_MINUTE_BOUNDARY_PERIOD_MS: i64 = 5 * 60 * 1_000;
const FIFTEEN_MINUTE_BOUNDARY_PERIOD_MS: i64 = 15 * 60 * 1_000;
const SCAN_ADAPTIVE_MAX_PRESSURE_LEVEL: u8 = 3;
const GAMMA_FETCH_MAX_ATTEMPTS: usize = 3;
const GAMMA_FETCH_RETRY_BASE_DELAY_MS: u64 = 250;
const GAMMA_FETCH_RETRY_MAX_DELAY_MS: u64 = 4_000;
const GAMMA_FETCH_RETRY_JITTER_MS: u64 = 250;
const SHORT_CYCLE_5M_SCAN_TIMEOUT_MS: u64 = 600;
const SHORT_CYCLE_MID_SCAN_TIMEOUT_MS: u64 = 1_000;
const SHORT_CYCLE_5M_SCAN_MAX_ATTEMPTS: usize = 2;
const SHORT_CYCLE_MID_SCAN_MAX_ATTEMPTS: usize = 3;
const CLOSEOUT_MONITOR_MIN_REFRESH_INTERVAL_MS: u64 = 1_000;
const CLOSEOUT_MONITOR_SCHEDULER_TICK_MS: u64 = 200;
const CLOSEOUT_MONITOR_MAX_WORKERS: usize = 8;
const CLOSEOUT_MONITOR_COMMAND_BUFFER: usize = 128;
const CLOSEOUT_MONITOR_OPPORTUNITY_BUFFER: usize = 64;
const COMPLEMENT_MONITOR_MIN_REFRESH_INTERVAL_MS: u64 = 1_000;
const COMPLEMENT_MONITOR_SCHEDULER_TICK_MS: u64 = 200;
const COMPLEMENT_MONITOR_MAX_WORKERS: usize = 8;
const COMPLEMENT_MONITOR_COMMAND_BUFFER: usize = 128;
const COMPLEMENT_MONITOR_OPPORTUNITY_BUFFER: usize = 64;
const SHORT_CYCLE_5M_MONITOR_MIN_REFRESH_INTERVAL_MS: u64 = 300;
const SHORT_CYCLE_MID_MONITOR_MIN_REFRESH_INTERVAL_MS: u64 = 700;
const SHORT_CYCLE_5M_MONITOR_TIMEOUT_MS: u64 = 500;
const SHORT_CYCLE_MID_MONITOR_TIMEOUT_MS: u64 = 1_000;
const SHORT_CYCLE_5M_MONITOR_MAX_ATTEMPTS: usize = 2;
const SHORT_CYCLE_MID_MONITOR_MAX_ATTEMPTS: usize = 2;
const DEFAULT_COMPLEMENT_EXIT_TARGET_SUM: &str = "1.0";
const DEFAULT_COMPLEMENT_EXIT_MAX_HOLD_MS: u64 = 60 * 60 * 1_000;
const DEFAULT_BACKGROUND_TASK_RESTART_BASE_DELAY_MS: u64 = 500;
const DEFAULT_BACKGROUND_TASK_RESTART_MAX_DELAY_MS: u64 = 10_000;
const INGESTION_CONNECT_TIMEOUT_MS: u64 = 12_000;
const CLOSEOUT_POSITIONS_SNAPSHOT_SUFFIX: &str = "closeout_positions.json";
const COMPLEMENT_POSITIONS_SNAPSHOT_SUFFIX: &str = "complement_positions.json";
const COMPLEMENT_REPAIR_CODE_UNBALANCED_BUY_FILL: &str = "COMPLEMENT_REPAIR_UNBALANCED_BUY_FILL";
const COMPLEMENT_REPAIR_CODE_UNBALANCED_SELL_FILL: &str = "COMPLEMENT_REPAIR_UNBALANCED_SELL_FILL";
const COMPLEMENT_REPAIR_CODE_FROZEN_PAIR: &str = "COMPLEMENT_REPAIR_FROZEN_PAIR";
const ERROR_CODE_CONNECTIVITY: &str = "CONNECTIVITY_ERROR";
const ERROR_CODE_RATE_LIMIT: &str = "RATE_LIMIT_ERROR";
const ERROR_CODE_READ: &str = "READ_ERROR";

const SHORT_CYCLE_5M_RECOVERY_CONNECT_TIMEOUT_MS: u64 = 1_200;
const SHORT_CYCLE_5M_RECOVERY_SNAPSHOT_TIMEOUT_MS: u64 = 1_500;
const SHORT_CYCLE_5M_RECOVERY_MAX_ELAPSED_MS: u64 = 3_000;
const SHORT_CYCLE_5M_RECONNECT_BACKOFF_BASE_MS: u64 = 100;
const SHORT_CYCLE_5M_RECONNECT_BACKOFF_CAP_MS: u64 = 800;
const SHORT_CYCLE_5M_STREAM_IDLE_TIMEOUT_MS: u64 = 1_200;
const SHORT_CYCLE_MID_RECOVERY_CONNECT_TIMEOUT_MS: u64 = 2_000;
const SHORT_CYCLE_MID_RECOVERY_SNAPSHOT_TIMEOUT_MS: u64 = 3_000;
const SHORT_CYCLE_MID_RECOVERY_MAX_ELAPSED_MS: u64 = 6_000;
const SHORT_CYCLE_MID_RECONNECT_BACKOFF_BASE_MS: u64 = 200;
const SHORT_CYCLE_MID_RECONNECT_BACKOFF_CAP_MS: u64 = 1_000;
const SHORT_CYCLE_MID_STREAM_IDLE_TIMEOUT_MS: u64 = 1_200;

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
    risk_initial_capital: Decimal,
    risk_max_order_size: Decimal,
    risk_max_total_exposure: Decimal,
    risk_cooldown_ms: u64,
    risk_market_reentry_lock_ms: u64,
    risk_circuit_breaker_rejections: u32,
    data_integrity_alert_rate: f64,
    data_integrity_alert_min_samples: usize,
    data_integrity_alert_consecutive: usize,
    scan_market_limit: usize,
    scan_top_volume: usize,
    scan_max_workers: usize,
    scan_interval_ms: u64,
    scan_adaptive_max_interval_ms: u64,
    scan_min_edge_bps: i64,
    scan_candidate_pool_size: usize,
    scan_switch_min_improvement_bps: i64,
    scan_request_timeout_ms: u64,
    book_request_budget_rps: usize,
    book_request_budget_burst: usize,
    complement_exit_target_sum: Decimal,
    complement_exit_max_hold_ms: u64,
    background_task_restart_base_delay_ms: u64,
    background_task_restart_max_delay_ms: u64,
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
            order_size: Decimal::ONE,
            fee_bps: 0,
            risk_initial_capital: Decimal::new(50, 0),
            risk_max_order_size: Decimal::ONE,
            risk_max_total_exposure: Decimal::new(50, 0),
            risk_cooldown_ms: 0,
            risk_market_reentry_lock_ms: 2 * 60 * 60 * 1_000,
            risk_circuit_breaker_rejections: 5,
            data_integrity_alert_rate: DEFAULT_DATA_INTEGRITY_ALERT_RATE,
            data_integrity_alert_min_samples: DEFAULT_DATA_INTEGRITY_ALERT_MIN_SAMPLES,
            data_integrity_alert_consecutive: DEFAULT_DATA_INTEGRITY_ALERT_CONSECUTIVE,
            scan_market_limit: DEFAULT_SCAN_MARKET_LIMIT,
            scan_top_volume: DEFAULT_SCAN_TOP_VOLUME,
            scan_max_workers: DEFAULT_SCAN_MAX_WORKERS,
            scan_interval_ms: DEFAULT_SCAN_INTERVAL_MS,
            scan_adaptive_max_interval_ms: DEFAULT_SCAN_ADAPTIVE_MAX_INTERVAL_MS,
            scan_min_edge_bps: DEFAULT_SCAN_MIN_EDGE_BPS,
            scan_candidate_pool_size: DEFAULT_SCAN_CANDIDATE_POOL_SIZE,
            scan_switch_min_improvement_bps: DEFAULT_SCAN_SWITCH_MIN_IMPROVEMENT_BPS,
            scan_request_timeout_ms: DEFAULT_SCAN_REQUEST_TIMEOUT_MS,
            book_request_budget_rps: DEFAULT_BOOK_REQUEST_BUDGET_RPS,
            book_request_budget_burst: DEFAULT_BOOK_REQUEST_BUDGET_BURST,
            complement_exit_target_sum: DEFAULT_COMPLEMENT_EXIT_TARGET_SUM
                .parse::<Decimal>()
                .expect("default complement exit target sum must be valid decimal"),
            complement_exit_max_hold_ms: DEFAULT_COMPLEMENT_EXIT_MAX_HOLD_MS,
            background_task_restart_base_delay_ms: DEFAULT_BACKGROUND_TASK_RESTART_BASE_DELAY_MS,
            background_task_restart_max_delay_ms: DEFAULT_BACKGROUND_TASK_RESTART_MAX_DELAY_MS,
            output_path: "data/events.jsonl".to_string(),
        }
    }
}

#[derive(Debug, Deserialize, Clone)]
struct GammaMarketRecord {
    #[serde(default)]
    id: Option<Value>,
    #[serde(default)]
    slug: Option<Value>,
    #[serde(default)]
    question: Option<Value>,
    #[serde(default)]
    description: Option<Value>,
    #[serde(default)]
    outcomes: Option<Value>,
    #[serde(rename = "clobTokenIds", default)]
    clob_token_ids: Option<Value>,
    #[serde(default)]
    events: Option<Value>,
    #[serde(rename = "endDate", default)]
    end_date: Option<Value>,
    #[serde(rename = "acceptingOrders", default)]
    accepting_orders: Option<Value>,
    #[serde(default)]
    closed: Option<Value>,
    #[serde(rename = "volume24hr", default)]
    volume_24h: Option<Value>,
}

#[derive(Debug)]
struct ResolvedMarket {
    question: String,
    outcomes: Vec<String>,
    market_ids: Vec<String>,
}

type MarketOptionLabelMap = HashMap<String, String>;

#[derive(Debug, Clone)]
struct ScanSeed {
    slug: String,
    question: String,
    volume_24h: f64,
    token_leg_a: String,
    token_leg_b: String,
    outcome_leg_a: Option<String>,
    outcome_leg_b: Option<String>,
    end_ts_ms: Option<i64>,
}

#[derive(Debug, Clone)]
struct ComplementScanCandidate {
    slug: String,
    question: String,
    volume_24h: f64,
    token_leg_a: String,
    token_leg_b: String,
    outcome_leg_a: Option<String>,
    outcome_leg_b: Option<String>,
    ask_leg_a: Decimal,
    ask_leg_b: Decimal,
    implied_cost: Decimal,
    edge_bps: i64,
    dominant_token_id: Option<String>,
    dominant_prob: Option<Decimal>,
    time_to_end_ms: Option<i64>,
}

#[derive(Debug, Clone)]
struct ComplementScanSnapshot {
    ts_ms: i64,
    scanned_markets: usize,
    candidates: Vec<ComplementScanCandidate>,
}

#[derive(Debug, Clone)]
struct AppliedCandidateUpdate {
    candidate: ComplementScanCandidate,
    market_end_ts_ms: HashMap<String, i64>,
}

struct CandidateApplyEnv<'a> {
    run_id: &'a str,
    book_request_budget: &'a RequestBudgetGovernor,
}

#[derive(Debug, Clone)]
struct ActiveMarketSelection {
    market_ids: Vec<String>,
    market_slug: Option<String>,
    edge_bps: Option<i64>,
    implied_cost: Option<Decimal>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum AutoScanMode {
    ComplementArb,
    ComplementArbMid,
    ComplementArb5m,
    CloseoutProb,
}

impl AutoScanMode {
    fn is_complement(self) -> bool {
        matches!(
            self,
            Self::ComplementArb | Self::ComplementArbMid | Self::ComplementArb5m
        )
    }

    fn is_short_cycle_complement(self) -> bool {
        matches!(self, Self::ComplementArbMid | Self::ComplementArb5m)
    }
}

#[derive(Debug, Clone, Default)]
struct ScanCycleStats {
    scanned_markets: usize,
    unique_token_fetches: usize,
    reused_token_lookups: usize,
    candidate_count: usize,
    token_fetch_failures: usize,
    rate_limit_failures: usize,
    timeout_failures: usize,
    join_failures: usize,
    request_attempts_total: usize,
    retry_attempts_total: usize,
    rate_limit_attempts_total: usize,
    budget_denied_total: usize,
    budget_wait_ms_total: u64,
    scan_cycle_latency_ms: u64,
    retry_amplification: f64,
    rate_limit_ratio: f64,
    budget_denied_ratio: f64,
}

#[derive(Debug, Clone)]
struct ScanCandidatesResult {
    snapshot: ComplementScanSnapshot,
    stats: ScanCycleStats,
}

#[derive(Debug, Clone, Copy)]
struct ScanCadenceProfile {
    pressure_level: u8,
    effective_workers: usize,
    effective_interval_ms: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ScanTriggerKind {
    Baseline,
    Boundary,
    BoundaryFailureFallback,
}

impl ScanTriggerKind {
    fn as_str(self) -> &'static str {
        match self {
            Self::Baseline => "baseline",
            Self::Boundary => "boundary",
            Self::BoundaryFailureFallback => "boundary_failure_fallback",
        }
    }
}

#[derive(Debug, Clone, Copy)]
struct BoundaryScanPlan {
    period_ms: i64,
    offsets_ms: [i64; 5],
    failure_fallback_offset_ms: i64,
}

#[derive(Debug, Clone, Copy)]
struct BoundaryScanState {
    plan: BoundaryScanPlan,
    boundary_ts_ms: i64,
    next_offset_idx: usize,
    shot_attempts: usize,
    shot_failures: usize,
    fallback_due_ts_ms: Option<i64>,
}

#[derive(Debug, Clone, Copy)]
struct ScanTrigger {
    kind: ScanTriggerKind,
    boundary_ts_ms: Option<i64>,
    offset_ms: Option<i64>,
}

#[derive(Debug, Clone, Copy)]
struct ComplementMonitorSettings {
    scheduler_tick_ms: u64,
    min_refresh_interval_ms: u64,
    max_workers: usize,
    fetch_policy: TopOfBookFetchPolicy,
}

#[derive(Debug, Clone, Copy)]
struct IngestionRecoveryProfile {
    reconnect_backoff_ms: u64,
    recovery_policy: RecoveryPolicy,
}

#[derive(Debug, Clone)]
struct AdaptiveScanState {
    mode: AutoScanMode,
    base_workers: usize,
    base_interval_ms: u64,
    max_interval_ms: u64,
    pressure_level: u8,
}

impl AdaptiveScanState {
    fn new(cfg: &AppConfig, mode: AutoScanMode) -> Self {
        Self {
            mode,
            base_workers: scan_base_worker_limit(cfg, mode),
            base_interval_ms: cfg.scan_interval_ms,
            max_interval_ms: cfg.scan_adaptive_max_interval_ms.max(cfg.scan_interval_ms),
            pressure_level: 0,
        }
    }

    fn profile(&self) -> ScanCadenceProfile {
        ScanCadenceProfile {
            pressure_level: self.pressure_level,
            effective_workers: scan_effective_worker_limit(self.base_workers, self.pressure_level),
            effective_interval_ms: scan_effective_interval_ms(
                self.base_interval_ms,
                self.max_interval_ms,
                self.pressure_level,
            ),
        }
    }

    fn register_success(&mut self, run_id: &str, stats: &ScanCycleStats) {
        if stats.rate_limit_failures > 0 {
            self.adjust_pressure_level(run_id, "book_rate_limit", 1, stats, Option::<&str>::None);
            return;
        }
        if stats.timeout_failures > 0 {
            self.adjust_pressure_level(run_id, "book_timeout", 1, stats, Option::<&str>::None);
            return;
        }
        if stats.token_fetch_failures > 0 || stats.join_failures > 0 {
            self.adjust_pressure_level(
                run_id,
                "book_fetch_failure",
                1,
                stats,
                Option::<&str>::None,
            );
            return;
        }
        if self.pressure_level > 0 {
            self.adjust_pressure_level(run_id, "recovery", -1, stats, Option::<&str>::None);
        }
    }

    fn register_failure(&mut self, run_id: &str, err: &str) {
        let stats = ScanCycleStats::default();
        if scan_error_is_rate_limit(err) {
            self.adjust_pressure_level(run_id, "scan_rate_limit", 1, &stats, Some(err));
            return;
        }
        if scan_error_is_timeout(err) {
            self.adjust_pressure_level(run_id, "scan_timeout", 1, &stats, Some(err));
            return;
        }
        self.adjust_pressure_level(run_id, "scan_failure", 1, &stats, Some(err));
    }

    fn adjust_pressure_level(
        &mut self,
        run_id: &str,
        reason: &str,
        delta: i8,
        stats: &ScanCycleStats,
        error: Option<&str>,
    ) {
        let prev = self.pressure_level;
        let next = (self.pressure_level as i16 + delta as i16)
            .clamp(0, SCAN_ADAPTIVE_MAX_PRESSURE_LEVEL as i16) as u8;
        self.pressure_level = next;

        if prev == next {
            return;
        }

        let profile = self.profile();
        let change = if next > prev { "up" } else { "down" };
        let event_name = "candidate_scan_pressure_changed";
        if next > prev {
            warn!(
                event_name,
                run_id = %run_id,
                auto_scan_mode = ?self.mode,
                reason,
                change,
                previous_pressure_level = prev,
                pressure_level = profile.pressure_level,
                effective_scan_max_workers = profile.effective_workers,
                effective_scan_interval_ms = profile.effective_interval_ms,
                base_scan_max_workers = self.base_workers,
                base_scan_interval_ms = self.base_interval_ms,
                max_scan_interval_ms = self.max_interval_ms,
                scanned_markets = stats.scanned_markets,
                candidate_count = stats.candidate_count,
                unique_token_fetches = stats.unique_token_fetches,
                reused_token_lookups = stats.reused_token_lookups,
                token_fetch_failures = stats.token_fetch_failures,
                rate_limit_failures = stats.rate_limit_failures,
                timeout_failures = stats.timeout_failures,
                join_failures = stats.join_failures,
                request_attempts_total = stats.request_attempts_total,
                retry_attempts_total = stats.retry_attempts_total,
                retry_amplification = stats.retry_amplification,
                rate_limit_attempts_total = stats.rate_limit_attempts_total,
                rate_limit_ratio = stats.rate_limit_ratio,
                budget_denied_total = stats.budget_denied_total,
                budget_denied_ratio = stats.budget_denied_ratio,
                budget_wait_ms_total = stats.budget_wait_ms_total,
                scan_cycle_latency_ms = stats.scan_cycle_latency_ms,
                error = ?error,
                "candidate_scan_pressure_changed"
            );
        } else {
            info!(
                event_name,
                run_id = %run_id,
                auto_scan_mode = ?self.mode,
                reason,
                change,
                previous_pressure_level = prev,
                pressure_level = profile.pressure_level,
                effective_scan_max_workers = profile.effective_workers,
                effective_scan_interval_ms = profile.effective_interval_ms,
                base_scan_max_workers = self.base_workers,
                base_scan_interval_ms = self.base_interval_ms,
                max_scan_interval_ms = self.max_interval_ms,
                scanned_markets = stats.scanned_markets,
                candidate_count = stats.candidate_count,
                unique_token_fetches = stats.unique_token_fetches,
                reused_token_lookups = stats.reused_token_lookups,
                token_fetch_failures = stats.token_fetch_failures,
                rate_limit_failures = stats.rate_limit_failures,
                timeout_failures = stats.timeout_failures,
                join_failures = stats.join_failures,
                request_attempts_total = stats.request_attempts_total,
                retry_attempts_total = stats.retry_attempts_total,
                retry_amplification = stats.retry_amplification,
                rate_limit_attempts_total = stats.rate_limit_attempts_total,
                rate_limit_ratio = stats.rate_limit_ratio,
                budget_denied_total = stats.budget_denied_total,
                budget_denied_ratio = stats.budget_denied_ratio,
                budget_wait_ms_total = stats.budget_wait_ms_total,
                scan_cycle_latency_ms = stats.scan_cycle_latency_ms,
                "candidate_scan_pressure_changed"
            );
        }
    }
}

fn scan_base_worker_limit(cfg: &AppConfig, mode: AutoScanMode) -> usize {
    match mode {
        AutoScanMode::CloseoutProb => cfg.scan_max_workers.clamp(1, CLOSEOUT_SCAN_WORKER_CAP),
        AutoScanMode::ComplementArbMid | AutoScanMode::ComplementArb5m => {
            cfg.scan_max_workers.clamp(1, SHORT_CYCLE_SCAN_WORKER_CAP)
        }
        AutoScanMode::ComplementArb => cfg.scan_max_workers.max(1),
    }
}

fn scan_effective_worker_limit(base_workers: usize, pressure_level: u8) -> usize {
    let shift = (pressure_level.min(SCAN_ADAPTIVE_MAX_PRESSURE_LEVEL)) as u32;
    let divisor = 1usize.checked_shl(shift).unwrap_or(usize::MAX).max(1);
    (base_workers / divisor).max(1)
}

fn scan_effective_interval_ms(
    base_interval_ms: u64,
    max_interval_ms: u64,
    pressure_level: u8,
) -> u64 {
    let shift = (pressure_level.min(SCAN_ADAPTIVE_MAX_PRESSURE_LEVEL)) as u32;
    let multiplier = 1u64.checked_shl(shift).unwrap_or(u64::MAX);
    base_interval_ms
        .max(1)
        .saturating_mul(multiplier)
        .min(max_interval_ms.max(base_interval_ms))
}

fn short_cycle_boundary_scan_plan(mode: AutoScanMode) -> Option<BoundaryScanPlan> {
    match mode {
        AutoScanMode::ComplementArbMid => Some(BoundaryScanPlan {
            period_ms: FIFTEEN_MINUTE_BOUNDARY_PERIOD_MS,
            offsets_ms: SHORT_CYCLE_BOUNDARY_OFFSETS_MS,
            failure_fallback_offset_ms: SHORT_CYCLE_BOUNDARY_FAILURE_FALLBACK_OFFSET_MS,
        }),
        AutoScanMode::ComplementArb5m => Some(BoundaryScanPlan {
            period_ms: FIVE_MINUTE_BOUNDARY_PERIOD_MS,
            offsets_ms: SHORT_CYCLE_BOUNDARY_OFFSETS_MS,
            failure_fallback_offset_ms: SHORT_CYCLE_BOUNDARY_FAILURE_FALLBACK_OFFSET_MS,
        }),
        _ => None,
    }
}

fn first_pending_boundary_offset_idx(
    plan: BoundaryScanPlan,
    boundary_ts_ms: i64,
    now_ms: i64,
) -> usize {
    for (idx, offset_ms) in plan.offsets_ms.iter().enumerate() {
        if boundary_ts_ms.saturating_add(*offset_ms) >= now_ms {
            return idx;
        }
    }
    plan.offsets_ms.len()
}

fn next_boundary_ts_ms(now_ms: i64, period_ms: i64) -> i64 {
    let period_ms = period_ms.max(1);
    let remainder = now_ms.rem_euclid(period_ms);
    if remainder == 0 {
        now_ms
    } else {
        now_ms.saturating_add(period_ms.saturating_sub(remainder))
    }
}

impl BoundaryScanState {
    fn new(mode: AutoScanMode, now_ms: i64) -> Option<Self> {
        let plan = short_cycle_boundary_scan_plan(mode)?;
        let mut boundary_ts_ms = next_boundary_ts_ms(now_ms, plan.period_ms);
        let mut next_offset_idx = first_pending_boundary_offset_idx(plan, boundary_ts_ms, now_ms);
        while next_offset_idx >= plan.offsets_ms.len() {
            boundary_ts_ms = boundary_ts_ms.saturating_add(plan.period_ms);
            next_offset_idx = first_pending_boundary_offset_idx(plan, boundary_ts_ms, now_ms);
        }

        Some(Self {
            plan,
            boundary_ts_ms,
            next_offset_idx,
            shot_attempts: 0,
            shot_failures: 0,
            fallback_due_ts_ms: None,
        })
    }

    fn next_due_ts_ms(&self) -> Option<i64> {
        if self.next_offset_idx < self.plan.offsets_ms.len() {
            return Some(
                self.boundary_ts_ms
                    .saturating_add(self.plan.offsets_ms[self.next_offset_idx]),
            );
        }
        self.fallback_due_ts_ms
    }

    fn next_trigger(&self) -> Option<ScanTrigger> {
        if self.next_offset_idx < self.plan.offsets_ms.len() {
            let offset_ms = self.plan.offsets_ms[self.next_offset_idx];
            return Some(ScanTrigger {
                kind: ScanTriggerKind::Boundary,
                boundary_ts_ms: Some(self.boundary_ts_ms),
                offset_ms: Some(offset_ms),
            });
        }
        self.fallback_due_ts_ms.map(|_| ScanTrigger {
            kind: ScanTriggerKind::BoundaryFailureFallback,
            boundary_ts_ms: Some(self.boundary_ts_ms),
            offset_ms: Some(self.plan.failure_fallback_offset_ms),
        })
    }

    fn roll_to_next_boundary(&mut self, now_ms: i64) {
        let mut boundary_ts_ms = self.boundary_ts_ms.saturating_add(self.plan.period_ms);
        let mut next_offset_idx =
            first_pending_boundary_offset_idx(self.plan, boundary_ts_ms, now_ms);
        while next_offset_idx >= self.plan.offsets_ms.len() {
            boundary_ts_ms = boundary_ts_ms.saturating_add(self.plan.period_ms);
            next_offset_idx = first_pending_boundary_offset_idx(self.plan, boundary_ts_ms, now_ms);
        }
        self.boundary_ts_ms = boundary_ts_ms;
        self.next_offset_idx = next_offset_idx;
        self.shot_attempts = 0;
        self.shot_failures = 0;
        self.fallback_due_ts_ms = None;
    }

    fn mark_trigger_result(&mut self, trigger_kind: ScanTriggerKind, success: bool, now_ms: i64) {
        match trigger_kind {
            ScanTriggerKind::Boundary => {
                self.shot_attempts = self.shot_attempts.saturating_add(1);
                if !success {
                    self.shot_failures = self.shot_failures.saturating_add(1);
                }
                self.next_offset_idx = self.next_offset_idx.saturating_add(1);
                if self.next_offset_idx >= self.plan.offsets_ms.len() {
                    if self.shot_attempts > 0 && self.shot_failures == self.shot_attempts {
                        self.fallback_due_ts_ms = Some(
                            self.boundary_ts_ms
                                .saturating_add(self.plan.failure_fallback_offset_ms),
                        );
                    } else {
                        self.roll_to_next_boundary(now_ms);
                    }
                }
            }
            ScanTriggerKind::BoundaryFailureFallback => {
                self.roll_to_next_boundary(now_ms);
            }
            ScanTriggerKind::Baseline => {}
        }
    }
}

fn next_scan_wake_deadline_ms(
    baseline_due_ts_ms: i64,
    boundary_state: Option<&BoundaryScanState>,
) -> i64 {
    match boundary_state.and_then(BoundaryScanState::next_due_ts_ms) {
        Some(boundary_due_ts_ms) => baseline_due_ts_ms.min(boundary_due_ts_ms),
        None => baseline_due_ts_ms,
    }
}

fn next_scan_trigger_due(
    now_ms: i64,
    baseline_due_ts_ms: i64,
    boundary_state: Option<&BoundaryScanState>,
) -> Option<ScanTrigger> {
    if let Some(state) = boundary_state {
        if let Some(boundary_due_ts_ms) = state.next_due_ts_ms() {
            if boundary_due_ts_ms <= now_ms {
                return state.next_trigger();
            }
        }
    }
    if baseline_due_ts_ms <= now_ms {
        return Some(ScanTrigger {
            kind: ScanTriggerKind::Baseline,
            boundary_ts_ms: None,
            offset_ms: None,
        });
    }
    None
}

fn scan_error_is_rate_limit(raw: &str) -> bool {
    raw.contains(ERROR_CODE_RATE_LIMIT) || raw.contains("status 429")
}

fn scan_error_is_timeout(raw: &str) -> bool {
    let normalized = raw.to_ascii_lowercase();
    normalized.contains("timed out")
        || normalized.contains("timeout")
        || normalized.contains("deadline has elapsed")
}

#[derive(Debug, Clone, Copy, Default)]
struct RequestHealthMetrics {
    request_attempts_total: usize,
    retry_attempts_total: usize,
    rate_limit_attempts_total: usize,
    budget_denied_total: usize,
    budget_wait_ms_total: u64,
    retry_amplification: f64,
    rate_limit_ratio: f64,
    budget_denied_ratio: f64,
}

fn compute_request_health_metrics(
    base_requests: usize,
    request_attempts_total: usize,
    retry_attempts_total: usize,
    rate_limit_attempts_total: usize,
    budget_denied_total: usize,
    budget_wait_ms_total: u64,
) -> RequestHealthMetrics {
    let retry_amplification = if base_requests == 0 {
        0.0
    } else {
        request_attempts_total as f64 / base_requests as f64
    };
    let rate_limit_ratio = if request_attempts_total == 0 {
        0.0
    } else {
        rate_limit_attempts_total as f64 / request_attempts_total as f64
    };
    let budget_denied_ratio = if request_attempts_total == 0 {
        0.0
    } else {
        budget_denied_total as f64 / request_attempts_total as f64
    };

    RequestHealthMetrics {
        request_attempts_total,
        retry_attempts_total,
        rate_limit_attempts_total,
        budget_denied_total,
        budget_wait_ms_total,
        retry_amplification,
        rate_limit_ratio,
        budget_denied_ratio,
    }
}

fn merge_top_of_book_fetch_telemetry(
    metrics: &mut RequestHealthMetrics,
    telemetry: TopOfBookFetchTelemetry,
) {
    metrics.request_attempts_total = metrics
        .request_attempts_total
        .saturating_add(telemetry.attempts);
    metrics.retry_attempts_total = metrics
        .retry_attempts_total
        .saturating_add(telemetry.retry_attempts);
    metrics.rate_limit_attempts_total = metrics
        .rate_limit_attempts_total
        .saturating_add(telemetry.rate_limit_attempts);
    metrics.budget_denied_total = metrics
        .budget_denied_total
        .saturating_add(telemetry.budget_denied_attempts);
    metrics.budget_wait_ms_total = metrics
        .budget_wait_ms_total
        .saturating_add(telemetry.budget_wait_ms_total);
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CloseoutOrderSide {
    Buy,
    Sell,
}

impl CloseoutOrderSide {
    fn parse(raw: &str) -> Option<Self> {
        match raw {
            "buy" => Some(Self::Buy),
            "sell" => Some(Self::Sell),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ComplementOrderSide {
    Buy,
    Sell,
}

impl ComplementOrderSide {
    fn parse(raw: &str) -> Option<Self> {
        match raw {
            "buy" => Some(Self::Buy),
            "sell" => Some(Self::Sell),
            _ => None,
        }
    }
}

#[derive(Debug, Clone)]
struct ComplementPendingOrder {
    pair_key: String,
    strategy_id: String,
    market_slug: Option<String>,
    side: ComplementOrderSide,
    leg_a_market_id: String,
    leg_b_market_id: String,
    leg_a_entry_price: Decimal,
    leg_b_entry_price: Decimal,
    order_size: Decimal,
    pair_end_ts_ms: Option<i64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct ComplementTrackedPosition {
    pair_key: String,
    strategy_id: String,
    market_slug: Option<String>,
    leg_a_market_id: String,
    leg_b_market_id: String,
    entry_cost: Decimal,
    remaining_size: Decimal,
    opened_ts_ms: i64,
    pair_end_ts_ms: Option<i64>,
    pending_exit: bool,
}

#[derive(Debug, Clone)]
enum ComplementMonitorCommand {
    RegisterBuyFill {
        pair_key: String,
        strategy_id: String,
        market_slug: Option<String>,
        leg_a_market_id: String,
        leg_b_market_id: String,
        entry_cost: Decimal,
        filled_size: Decimal,
        opened_ts_ms: i64,
        pair_end_ts_ms: Option<i64>,
    },
    MarkSellPending {
        pair_key: String,
    },
    ApplySellFill {
        pair_key: String,
        filled_size: Decimal,
    },
    MarkSellUnfilled {
        pair_key: String,
    },
    Shutdown,
}

#[derive(Debug, Clone)]
struct CloseoutPendingOrder {
    market_id: String,
    hedge_market_id: String,
    strategy_id: String,
    market_slug: Option<String>,
    side: CloseoutOrderSide,
    entry_price: Decimal,
    order_size: Decimal,
    closeout_end_ts_ms: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct CloseoutTrackedPosition {
    market_id: String,
    hedge_market_id: String,
    strategy_id: String,
    market_slug: Option<String>,
    entry_price: Decimal,
    remaining_size: Decimal,
    opened_ts_ms: i64,
    closeout_end_ts_ms: i64,
    pending_exit: bool,
}

#[derive(Debug, Clone)]
enum CloseoutMonitorCommand {
    RegisterBuyFill {
        market_id: String,
        hedge_market_id: String,
        strategy_id: String,
        market_slug: Option<String>,
        entry_price: Decimal,
        filled_size: Decimal,
        opened_ts_ms: i64,
        closeout_end_ts_ms: i64,
    },
    MarkSellPending {
        market_id: String,
    },
    ApplySellFill {
        market_id: String,
        filled_size: Decimal,
    },
    MarkSellUnfilled {
        market_id: String,
    },
    Shutdown,
}

#[derive(Debug, Clone, Copy)]
enum BackgroundTaskControl {
    Shutdown,
}

struct CandidateScannerRuntime {
    updates_rx: mpsc::Receiver<ComplementScanSnapshot>,
    control_tx: mpsc::Sender<BackgroundTaskControl>,
    join_handle: JoinHandle<()>,
}

struct CloseoutMonitorRuntime {
    command_tx: mpsc::Sender<CloseoutMonitorCommand>,
    opportunities_rx: mpsc::Receiver<domain::OpportunityEvent>,
    join_handle: JoinHandle<()>,
}

struct ComplementMonitorRuntime {
    command_tx: mpsc::Sender<ComplementMonitorCommand>,
    opportunities_rx: mpsc::Receiver<domain::OpportunityEvent>,
    join_handle: JoinHandle<()>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ComplementRepairTrigger {
    UnbalancedBuyFill,
    UnbalancedSellFill,
}

impl ComplementRepairTrigger {
    fn reason_code(self) -> &'static str {
        match self {
            Self::UnbalancedBuyFill => COMPLEMENT_REPAIR_CODE_UNBALANCED_BUY_FILL,
            Self::UnbalancedSellFill => COMPLEMENT_REPAIR_CODE_UNBALANCED_SELL_FILL,
        }
    }

    fn as_str(self) -> &'static str {
        match self {
            Self::UnbalancedBuyFill => "unbalanced_buy_fill",
            Self::UnbalancedSellFill => "unbalanced_sell_fill",
        }
    }
}

#[derive(Debug, Clone)]
struct ComplementRepairPlan {
    pair_key: String,
    strategy_id: String,
    market_slug: Option<String>,
    source_opportunity_id: String,
    exposed_market_id: String,
    exposed_size: Decimal,
    reference_price: Decimal,
    trigger: ComplementRepairTrigger,
}

#[derive(Debug, Clone)]
struct ComplementFrozenPairState {
    pair_key: String,
    reason_code: String,
    exposed_market_id: String,
    remaining_exposed_size: Decimal,
    source_opportunity_id: String,
    frozen_ts_ms: i64,
    terminal_error_code: Option<String>,
}

#[derive(Debug, Clone)]
struct ComplementExitSignalMeta {
    trigger: &'static str,
    force_exit: bool,
    implied_bid_sum: Decimal,
    hold_ms: i64,
    raw_edge_after_fee_bps: i64,
}

#[derive(Debug, Clone, Copy)]
struct ComplementExitPolicy {
    fee_bps: i64,
    exit_target_sum: Decimal,
    exit_max_hold_ms: u64,
    monitor_poll_interval_ms: u64,
}

enum LoopAction {
    Continue,
    ProcessRaw(Option<domain::OrderedRawMessage>),
    ProcessOpportunity(domain::OpportunityEvent),
}

fn background_task_restart_delay_ms(base_delay_ms: u64, max_delay_ms: u64, attempt: usize) -> u64 {
    let exp = attempt.saturating_sub(1).min(20) as u32;
    let multiplier = 1_u64.checked_shl(exp).unwrap_or(u64::MAX);
    base_delay_ms.saturating_mul(multiplier).min(max_delay_ms)
}

fn schedule_background_task_restart(
    run_id: &str,
    task_name: &str,
    attempt: usize,
    base_delay_ms: u64,
    max_delay_ms: u64,
) -> Instant {
    let delay_ms = background_task_restart_delay_ms(base_delay_ms, max_delay_ms, attempt);
    warn!(
        event_name = "background_task_restart_scheduled",
        run_id = %run_id,
        task_name,
        restart_attempt = attempt,
        restart_delay_ms = delay_ms,
        "background_task_restart_scheduled"
    );
    Instant::now() + Duration::from_millis(delay_ms)
}

async fn wait_for_restart(deadline: Option<Instant>) {
    match deadline {
        Some(value) => sleep_until(value).await,
        None => std::future::pending::<()>().await,
    }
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

fn normalize_market_ids(market_ids: &[String]) -> Vec<String> {
    let mut normalized = Vec::new();
    let mut seen = HashSet::new();
    for market_id in market_ids {
        let trimmed = market_id.trim();
        if trimmed.is_empty() {
            continue;
        }
        if seen.insert(trimmed.to_string()) {
            normalized.push(trimmed.to_string());
        }
    }
    normalized
}

fn remaining_market_ids_after_close(
    subscribed_market_ids: &[String],
    closed_market_id: &str,
) -> Vec<String> {
    let closed_market_id = closed_market_id.trim();
    if closed_market_id.is_empty() {
        return normalize_market_ids(subscribed_market_ids);
    }
    subscribed_market_ids
        .iter()
        .map(String::as_str)
        .map(str::trim)
        .filter(|market_id| !market_id.is_empty() && *market_id != closed_market_id)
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

fn parse_optional_bool_field(value: Option<&Value>) -> Option<bool> {
    match value {
        Some(Value::Bool(raw)) => Some(*raw),
        Some(Value::String(raw)) => match raw.trim().to_ascii_lowercase().as_str() {
            "true" => Some(true),
            "false" => Some(false),
            _ => None,
        },
        Some(Value::Number(raw)) => raw.as_i64().map(|number| number != 0),
        _ => None,
    }
}

fn normalize_option_label(raw: &str) -> Option<String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        None
    } else {
        Some(trimmed.to_string())
    }
}

fn merge_market_option_labels(
    labels: &mut MarketOptionLabelMap,
    market_ids: &[String],
    outcomes: &[String],
) {
    for (market_id, outcome) in market_ids.iter().zip(outcomes.iter()) {
        let market_id = market_id.trim();
        if market_id.is_empty() {
            continue;
        }
        let Some(option_label) = normalize_option_label(outcome) else {
            continue;
        };
        labels.insert(market_id.to_string(), option_label);
    }
}

fn merge_candidate_option_labels(
    labels: &mut MarketOptionLabelMap,
    candidate: &ComplementScanCandidate,
) {
    if let Some(label) = candidate
        .outcome_leg_a
        .as_deref()
        .and_then(normalize_option_label)
    {
        labels.insert(candidate.token_leg_a.clone(), label);
    }
    if let Some(label) = candidate
        .outcome_leg_b
        .as_deref()
        .and_then(normalize_option_label)
    {
        labels.insert(candidate.token_leg_b.clone(), label);
    }
}

fn build_active_market_option_labels_value(
    active_selection: &ActiveMarketSelection,
    market_option_labels: &MarketOptionLabelMap,
) -> Value {
    let mut option_labels = serde_json::Map::new();
    for market_id in &active_selection.market_ids {
        let value = market_option_labels
            .get(market_id)
            .cloned()
            .map(Value::String)
            .unwrap_or(Value::Null);
        option_labels.insert(market_id.clone(), value);
    }
    Value::Object(option_labels)
}

fn build_active_market_end_ts_value(
    active_selection: &ActiveMarketSelection,
    market_end_ts_ms: &HashMap<String, i64>,
) -> Value {
    let mut end_ts_values = serde_json::Map::new();
    for market_id in &active_selection.market_ids {
        let value = market_end_ts_ms
            .get(market_id)
            .copied()
            .map(serde_json::Number::from)
            .map(Value::Number)
            .unwrap_or(Value::Null);
        end_ts_values.insert(market_id.clone(), value);
    }
    Value::Object(end_ts_values)
}

fn active_pair_leg_for_market(
    active_selection: &ActiveMarketSelection,
    market_id: &str,
) -> Option<&'static str> {
    let market_id = market_id.trim();
    if market_id.is_empty() {
        return None;
    }

    let first_leg = active_selection
        .market_ids
        .first()
        .map(String::as_str)
        .map(str::trim)
        .filter(|value| !value.is_empty());
    if first_leg == Some(market_id) {
        return Some("leg_a");
    }

    let second_leg = active_selection
        .market_ids
        .get(1)
        .map(String::as_str)
        .map(str::trim)
        .filter(|value| !value.is_empty());
    if second_leg == Some(market_id) {
        return Some("leg_b");
    }

    None
}

fn active_market_slug_for_market<'a>(
    active_selection: &'a ActiveMarketSelection,
    market_id: &str,
) -> Option<&'a str> {
    let market_id = market_id.trim();
    if market_id.is_empty() {
        return None;
    }
    if active_selection
        .market_ids
        .iter()
        .any(|active_market_id| active_market_id.trim() == market_id)
    {
        return active_selection.market_slug.as_deref();
    }
    None
}

fn missing_field_from_error_code(code: &str) -> Option<&str> {
    code.strip_prefix("missing_")
}

fn days_from_civil(year: i64, month: i64, day: i64) -> i64 {
    let adjusted_year = year - if month <= 2 { 1 } else { 0 };
    let era = if adjusted_year >= 0 {
        adjusted_year / 400
    } else {
        (adjusted_year - 399) / 400
    };
    let year_of_era = adjusted_year - era * 400;
    let month_of_year = month + if month > 2 { -3 } else { 9 };
    let day_of_year = (153 * month_of_year + 2) / 5 + day - 1;
    let day_of_era = year_of_era * 365 + year_of_era / 4 - year_of_era / 100 + day_of_year;
    era * 146_097 + day_of_era - 719_468
}

fn civil_from_days(days: i64) -> (i64, i64, i64) {
    let adjusted_days = days + 719_468;
    let era = if adjusted_days >= 0 {
        adjusted_days / 146_097
    } else {
        (adjusted_days - 146_096) / 146_097
    };
    let day_of_era = adjusted_days - era * 146_097;
    let year_of_era =
        (day_of_era - day_of_era / 1_460 + day_of_era / 36_524 - day_of_era / 146_096) / 365;
    let mut year = year_of_era + era * 400;
    let day_of_year = day_of_era - (365 * year_of_era + year_of_era / 4 - year_of_era / 100);
    let month_partial = (5 * day_of_year + 2) / 153;
    let day = day_of_year - (153 * month_partial + 2) / 5 + 1;
    let month = month_partial + if month_partial < 10 { 3 } else { -9 };
    year += if month <= 2 { 1 } else { 0 };
    (year, month, day)
}

fn parse_utc_timestamp_ms(raw: &str) -> Option<i64> {
    if !raw.ends_with('Z') {
        return None;
    }

    let trimmed = raw.trim_end_matches('Z');
    let (date_part, time_part) = trimmed.split_once('T')?;
    let mut date_iter = date_part.split('-');
    let year = date_iter.next()?.parse::<i64>().ok()?;
    let month = date_iter.next()?.parse::<i64>().ok()?;
    let day = date_iter.next()?.parse::<i64>().ok()?;
    if date_iter.next().is_some() {
        return None;
    }
    if !(1..=12).contains(&month) || !(1..=31).contains(&day) {
        return None;
    }

    let mut time_iter = time_part.split(':');
    let hour = time_iter.next()?.parse::<i64>().ok()?;
    let minute = time_iter.next()?.parse::<i64>().ok()?;
    let second_part = time_iter.next()?;
    if time_iter.next().is_some() {
        return None;
    }

    let (second_raw, millis_raw) = match second_part.split_once('.') {
        Some((second, frac)) => (second, Some(frac)),
        None => (second_part, None),
    };
    let second = second_raw.parse::<i64>().ok()?;
    let millis = match millis_raw {
        Some(frac) => {
            let mut digits = frac.chars().take(3).collect::<String>();
            while digits.len() < 3 {
                digits.push('0');
            }
            digits.parse::<i64>().ok()?
        }
        None => 0,
    };

    if !(0..=23).contains(&hour) || !(0..=59).contains(&minute) || !(0..=59).contains(&second) {
        return None;
    }

    let days = days_from_civil(year, month, day);
    let seconds = days
        .saturating_mul(86_400)
        .saturating_add(hour.saturating_mul(3_600))
        .saturating_add(minute.saturating_mul(60))
        .saturating_add(second);
    Some(seconds.saturating_mul(1_000).saturating_add(millis))
}

fn format_utc_timestamp_ms(ts_ms: i64) -> Option<String> {
    let seconds = ts_ms.div_euclid(1_000);
    let millis = ts_ms.rem_euclid(1_000);
    let days = seconds.div_euclid(86_400);
    let seconds_of_day = seconds.rem_euclid(86_400);

    let (year, month, day) = civil_from_days(days);
    if !(0..=23).contains(&(seconds_of_day / 3_600)) {
        return None;
    }
    let hour = seconds_of_day / 3_600;
    let minute = (seconds_of_day % 3_600) / 60;
    let second = seconds_of_day % 60;

    Some(format!(
        "{year:04}-{month:02}-{day:02}T{hour:02}:{minute:02}:{second:02}.{millis:03}Z"
    ))
}

fn extract_market_slug_from_payload(payload: &OpportunityPayload) -> Option<String> {
    payload.market_slug()
}

fn extract_signal_side_from_payload(payload: &OpportunityPayload) -> Option<String> {
    payload.signal.side.and_then(|side| match side {
        OpportunitySide::Buy => normalize_option_label("buy"),
        OpportunitySide::Sell => normalize_option_label("sell"),
    })
}

fn extract_pair_leg_for_market(
    payload: &OpportunityPayload,
    market_id: &str,
) -> Option<&'static str> {
    let market_id = market_id.trim();
    if payload.pair.dominant_market_id.as_deref() == Some(market_id) {
        return Some("dominant");
    }
    if payload.pair.hedge_market_id.as_deref() == Some(market_id) {
        return Some("hedge");
    }
    None
}

fn extract_option_label_from_payload(
    payload: &OpportunityPayload,
    market_id: &str,
) -> Option<String> {
    let market_id = market_id.trim();
    if market_id.is_empty() {
        return None;
    }

    if let Some(label) = payload
        .runtime
        .active_market_option_labels
        .get(market_id)
        .and_then(|raw| normalize_option_label(raw))
    {
        return Some(label);
    }

    if payload.pair.dominant_market_id.as_deref() == Some(market_id) {
        if let Some(label) = payload
            .pair
            .dominant_outcome_id
            .as_deref()
            .and_then(normalize_option_label)
        {
            return Some(label);
        }
        if let Some(label) = payload
            .pair
            .dominant_label
            .as_deref()
            .and_then(normalize_option_label)
        {
            return Some(label);
        }
    }
    if payload.pair.hedge_market_id.as_deref() == Some(market_id) {
        if let Some(label) = payload
            .pair
            .hedge_outcome_id
            .as_deref()
            .and_then(normalize_option_label)
        {
            return Some(label);
        }
        if let Some(label) = payload
            .pair
            .hedge_label
            .as_deref()
            .and_then(normalize_option_label)
        {
            return Some(label);
        }
    }

    for leg in &payload.legs {
        if leg.market_id.as_deref() != Some(market_id) {
            continue;
        }
        if let Some(label) = leg.outcome_id.as_deref().and_then(normalize_option_label) {
            return Some(label);
        }
        if let Some(label) = leg.option_label.as_deref().and_then(normalize_option_label) {
            return Some(label);
        }
    }

    None
}

fn resolve_option_label_for_execution(
    exec: &domain::ExecutionEvent,
    payload: &OpportunityPayload,
    market_option_labels: &MarketOptionLabelMap,
) -> Option<String> {
    extract_option_label_from_payload(payload, &exec.market_id)
        .or_else(|| market_option_labels.get(exec.market_id.as_str()).cloned())
}

fn enrich_execution_stored_event_payload(
    stored_event: &mut StoredEvent,
    signal_side: Option<&str>,
    pair_leg: Option<&str>,
    option_label: Option<&str>,
) {
    let Some(payload_obj) = stored_event.payload.as_object_mut() else {
        return;
    };
    payload_obj.insert(
        "signal_side".to_string(),
        signal_side
            .map(|value| Value::String(value.to_string()))
            .unwrap_or(Value::Null),
    );
    payload_obj.insert(
        "pair_leg".to_string(),
        pair_leg
            .map(|value| Value::String(value.to_string()))
            .unwrap_or(Value::Null),
    );
    payload_obj.insert(
        "option_label".to_string(),
        option_label
            .map(|value| Value::String(value.to_string()))
            .unwrap_or(Value::Null),
    );
}

fn is_complement_strategy_id(strategy_id: &str) -> bool {
    matches!(
        strategy_id.trim(),
        "complement_arb_v1" | "complement_arb_mid_v1" | "complement_arb_5m_v1"
    )
}

fn complement_pair_key(leg_a_market_id: &str, leg_b_market_id: &str) -> Option<String> {
    let leg_a = leg_a_market_id.trim();
    let leg_b = leg_b_market_id.trim();
    if leg_a.is_empty() || leg_b.is_empty() || leg_a == leg_b {
        return None;
    }

    if leg_a <= leg_b {
        Some(format!("{leg_a}|{leg_b}"))
    } else {
        Some(format!("{leg_b}|{leg_a}"))
    }
}

async fn recv_candidate_snapshot(
    task: &mut Option<CandidateScannerRuntime>,
) -> Option<ComplementScanSnapshot> {
    match task.as_mut() {
        Some(runtime) => runtime.updates_rx.recv().await,
        None => std::future::pending::<Option<ComplementScanSnapshot>>().await,
    }
}

async fn recv_closeout_monitor_opportunity(
    task: &mut Option<CloseoutMonitorRuntime>,
) -> Option<domain::OpportunityEvent> {
    match task.as_mut() {
        Some(runtime) => runtime.opportunities_rx.recv().await,
        None => std::future::pending::<Option<domain::OpportunityEvent>>().await,
    }
}

async fn recv_complement_monitor_opportunity(
    task: &mut Option<ComplementMonitorRuntime>,
) -> Option<domain::OpportunityEvent> {
    match task.as_mut() {
        Some(runtime) => runtime.opportunities_rx.recv().await,
        None => std::future::pending::<Option<domain::OpportunityEvent>>().await,
    }
}

fn parse_bundle_risk_legs(
    payload: &OpportunityPayload,
    configured_order_size: Decimal,
) -> Result<Option<Vec<BundleRiskLeg>>> {
    if !payload.signal.bundle_legs_present {
        return Ok(None);
    }
    if payload.signal.bundle_legs_invalid_type {
        return Err(anyhow!("signal.bundle_legs must be array"));
    }
    if payload.signal.bundle_legs.is_empty() {
        return Err(anyhow!("signal.bundle_legs must not be empty"));
    }

    let mut out = Vec::with_capacity(payload.signal.bundle_legs.len());
    for leg in &payload.signal.bundle_legs {
        let market_id = leg
            .market_id
            .as_deref()
            .map(str::trim)
            .filter(|value| !value.is_empty())
            .ok_or_else(|| anyhow!("bundle leg market_id must not be empty"))?
            .to_string();
        let order_size = leg
            .suggested_size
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

fn with_single_order_size_override(
    opp: &domain::OpportunityEvent,
    approved_order_size: Decimal,
) -> domain::OpportunityEvent {
    let mut overridden = opp.clone();
    if let Some(signal) = overridden
        .inputs
        .get_mut("signal")
        .and_then(Value::as_object_mut)
    {
        signal.insert(
            "suggested_size".to_string(),
            Value::String(approved_order_size.normalize().to_string()),
        );
    }
    overridden
}

fn with_runtime_market_context(
    opp: &domain::OpportunityEvent,
    active_selection: &ActiveMarketSelection,
    market_option_labels: &MarketOptionLabelMap,
    market_end_ts_ms: &HashMap<String, i64>,
) -> domain::OpportunityEvent {
    let mut enriched = opp.clone();
    let Some(inputs) = enriched.inputs.as_object_mut() else {
        return enriched;
    };

    let runtime = inputs
        .entry("runtime".to_string())
        .or_insert_with(|| Value::Object(serde_json::Map::new()));
    if let Some(runtime_obj) = runtime.as_object_mut() {
        if let Some(slug) = active_selection.market_slug.as_deref() {
            runtime_obj.insert("market_slug".to_string(), Value::String(slug.to_string()));
        } else {
            runtime_obj.insert("market_slug".to_string(), Value::Null);
        }
        runtime_obj.insert(
            "active_market_ids".to_string(),
            Value::Array(
                active_selection
                    .market_ids
                    .iter()
                    .map(|market_id| Value::String(market_id.clone()))
                    .collect(),
            ),
        );
        runtime_obj.insert(
            "active_market_option_labels".to_string(),
            build_active_market_option_labels_value(active_selection, market_option_labels),
        );
        runtime_obj.insert(
            "active_market_end_ts_ms".to_string(),
            build_active_market_end_ts_value(active_selection, market_end_ts_ms),
        );
    }

    enriched
}

fn build_complement_monitor_exit_opportunity(
    run_id: &str,
    position: &ComplementTrackedPosition,
    leg_a_book: &TopOfBook,
    leg_b_book: &TopOfBook,
    policy: ComplementExitPolicy,
    opportunity_seq: u64,
    now_ms: i64,
) -> Option<(domain::OpportunityEvent, ComplementExitSignalMeta)> {
    if position.remaining_size <= Decimal::ZERO {
        return None;
    }
    if leg_a_book.best_bid <= Decimal::ZERO || leg_a_book.best_ask <= Decimal::ZERO {
        return None;
    }
    if leg_b_book.best_bid <= Decimal::ZERO || leg_b_book.best_ask <= Decimal::ZERO {
        return None;
    }
    if position.entry_cost <= Decimal::ZERO {
        return None;
    }

    let implied_bid_sum = leg_a_book.best_bid + leg_b_book.best_bid;
    let hold_ms = now_ms.saturating_sub(position.opened_ts_ms);
    let reached_target = implied_bid_sum >= policy.exit_target_sum;
    let reached_max_hold = policy.exit_max_hold_ms > 0 && hold_ms >= policy.exit_max_hold_ms as i64;
    let reached_market_end = position
        .pair_end_ts_ms
        .map(|value| now_ms >= value)
        .unwrap_or(false);
    let trigger = if reached_target {
        "implied_bid_target"
    } else if reached_market_end {
        "market_end"
    } else if reached_max_hold {
        "max_hold"
    } else {
        return None;
    };

    let gross_edge = implied_bid_sum - position.entry_cost;
    let gross_edge_bps = ((gross_edge / position.entry_cost) * Decimal::new(10_000, 0))
        .round_dp(0)
        .to_i64()
        .unwrap_or(0);
    let raw_edge_after_fee_bps = gross_edge_bps - policy.fee_bps;
    let force_exit = matches!(trigger, "market_end" | "max_hold");

    let opportunity = domain::OpportunityEvent {
        opportunity_id: format!("{}-monitor-exit-{opportunity_seq}", position.strategy_id),
        run_id: run_id.to_string(),
        strategy_id: position.strategy_id.clone(),
        market_id: position.leg_a_market_id.clone(),
        edge_bps: raw_edge_after_fee_bps,
        confidence: Decimal::new(90, 2),
        reason: format!(
            "complement-monitor exit trigger={} implied_bid_sum={} target_sum={} entry_cost={} raw_edge_after_fee={}bps",
            trigger,
            implied_bid_sum.round_dp(6),
            policy.exit_target_sum.round_dp(6),
            position.entry_cost.round_dp(6),
            raw_edge_after_fee_bps
        ),
        inputs: serde_json::json!({
            "run_id": run_id,
            "strategy_version": position.strategy_id.clone(),
            "runtime": {
                "market_slug": position.market_slug.clone(),
                "source": "complement_position_monitor",
            },
            "pair": {
                "market_ids": [position.leg_a_market_id.clone(), position.leg_b_market_id.clone()],
                "entry_implied_cost": position.entry_cost,
                "exit_implied_bid_sum": implied_bid_sum,
                "exit_target_sum": policy.exit_target_sum,
                "pair_end_ts_ms": position.pair_end_ts_ms,
                "hold_ms": hold_ms,
                "trigger": trigger,
            },
            "position": {
                "pair_key": position.pair_key.clone(),
                "opened_ts_ms": position.opened_ts_ms,
                "remaining_size": position.remaining_size,
                "entry_implied_cost": position.entry_cost,
                "pair_end_ts_ms": position.pair_end_ts_ms,
            },
            "signal": {
                "side": "sell",
                "force_exit": force_exit,
                "entry_price": leg_a_book.best_bid,
                "target_price": policy.exit_target_sum,
                "gross_edge_bps": gross_edge_bps,
                "edge_after_fee_bps": raw_edge_after_fee_bps,
                "suggested_size": position.remaining_size,
                "ttl_ms": 2_000,
                "bundle_legs": [
                    {
                        "market_id": position.leg_a_market_id.clone(),
                        "side": "sell",
                        "entry_price": leg_a_book.best_bid,
                        "gross_edge_bps": gross_edge_bps,
                        "edge_after_fee_bps": raw_edge_after_fee_bps,
                        "suggested_size": position.remaining_size,
                        "ttl_ms": 2_000,
                        "market_snapshot": {
                            "best_bid": leg_a_book.best_bid,
                            "best_ask": leg_a_book.best_ask,
                            "bid_size": leg_a_book.best_bid_size,
                            "ask_size": leg_a_book.best_ask_size,
                        }
                    },
                    {
                        "market_id": position.leg_b_market_id.clone(),
                        "side": "sell",
                        "entry_price": leg_b_book.best_bid,
                        "gross_edge_bps": gross_edge_bps,
                        "edge_after_fee_bps": raw_edge_after_fee_bps,
                        "suggested_size": position.remaining_size,
                        "ttl_ms": 2_000,
                        "market_snapshot": {
                            "best_bid": leg_b_book.best_bid,
                            "best_ask": leg_b_book.best_ask,
                            "bid_size": leg_b_book.best_bid_size,
                            "ask_size": leg_b_book.best_ask_size,
                        }
                    }
                ],
            },
            "strategy_params": {
                "fee_bps": policy.fee_bps,
                "exit_target_sum": policy.exit_target_sum,
                "exit_max_hold_ms": policy.exit_max_hold_ms,
                "force_exit": force_exit,
                "raw_edge_after_fee_bps": raw_edge_after_fee_bps,
                "monitor_poll_interval_ms": policy.monitor_poll_interval_ms,
            },
            "bundle": {
                "bundle_id": format!("bundle-complement-monitor-exit-{opportunity_seq}"),
                "atomicity": "all_or_cancel",
            },
        }),
        ts_decision_ms: now_ms,
    };

    Some((
        opportunity,
        ComplementExitSignalMeta {
            trigger,
            force_exit,
            implied_bid_sum,
            hold_ms,
            raw_edge_after_fee_bps,
        },
    ))
}

fn apply_complement_monitor_command(
    positions: &mut HashMap<String, ComplementTrackedPosition>,
    command: ComplementMonitorCommand,
) -> bool {
    match command {
        ComplementMonitorCommand::RegisterBuyFill {
            pair_key,
            strategy_id,
            market_slug,
            leg_a_market_id,
            leg_b_market_id,
            entry_cost,
            filled_size,
            opened_ts_ms,
            pair_end_ts_ms,
        } => {
            if filled_size <= Decimal::ZERO || entry_cost <= Decimal::ZERO {
                return false;
            }

            let next =
                positions
                    .entry(pair_key.clone())
                    .or_insert_with(|| ComplementTrackedPosition {
                        pair_key: pair_key.clone(),
                        strategy_id: strategy_id.clone(),
                        market_slug: market_slug.clone(),
                        leg_a_market_id: leg_a_market_id.clone(),
                        leg_b_market_id: leg_b_market_id.clone(),
                        entry_cost,
                        remaining_size: Decimal::ZERO,
                        opened_ts_ms,
                        pair_end_ts_ms,
                        pending_exit: false,
                    });

            let total_size = next.remaining_size + filled_size;
            if total_size > Decimal::ZERO {
                next.entry_cost = ((next.entry_cost * next.remaining_size)
                    + (entry_cost * filled_size))
                    / total_size;
            }
            next.remaining_size = total_size;
            next.strategy_id = strategy_id;
            if next.market_slug.is_none() {
                next.market_slug = market_slug;
            }
            next.leg_a_market_id = leg_a_market_id;
            next.leg_b_market_id = leg_b_market_id;
            next.opened_ts_ms = opened_ts_ms;
            next.pair_end_ts_ms = pair_end_ts_ms;
            next.pending_exit = false;
            true
        }
        ComplementMonitorCommand::MarkSellPending { pair_key } => {
            if let Some(position) = positions.get_mut(&pair_key) {
                if position.pending_exit {
                    return false;
                }
                position.pending_exit = true;
                return true;
            }
            false
        }
        ComplementMonitorCommand::ApplySellFill {
            pair_key,
            filled_size,
        } => {
            if filled_size <= Decimal::ZERO {
                return false;
            }
            if let Some(position) = positions.get_mut(&pair_key) {
                position.remaining_size =
                    (position.remaining_size - filled_size).max(Decimal::ZERO);
                position.pending_exit = false;
                if position.remaining_size <= Decimal::ZERO {
                    positions.remove(&pair_key);
                }
                return true;
            }
            false
        }
        ComplementMonitorCommand::MarkSellUnfilled { pair_key } => {
            if let Some(position) = positions.get_mut(&pair_key) {
                if !position.pending_exit {
                    return false;
                }
                position.pending_exit = false;
                return true;
            }
            false
        }
        ComplementMonitorCommand::Shutdown => false,
    }
}

fn saturating_add_ms(base_ms: i64, delta_ms: u64) -> i64 {
    match i64::try_from(delta_ms) {
        Ok(delta) => base_ms.saturating_add(delta),
        Err(_) => i64::MAX,
    }
}

fn reserve_next_monitor_refresh(
    schedule: &mut HashMap<String, i64>,
    key: &str,
    now_ms: i64,
    min_refresh_interval_ms: u64,
) {
    schedule.insert(
        key.to_string(),
        saturating_add_ms(now_ms, min_refresh_interval_ms),
    );
}

fn complement_monitor_exit_deadline_ts_ms(
    position: &ComplementTrackedPosition,
    exit_policy: ComplementExitPolicy,
) -> i64 {
    let max_hold_deadline = saturating_add_ms(position.opened_ts_ms, exit_policy.exit_max_hold_ms);
    match position.pair_end_ts_ms {
        Some(end_ts_ms) if end_ts_ms > 0 => end_ts_ms.min(max_hold_deadline),
        _ => max_hold_deadline,
    }
}

fn reconcile_complement_monitor_schedule(
    positions: &HashMap<String, ComplementTrackedPosition>,
    schedule: &mut HashMap<String, i64>,
    now_ms: i64,
) {
    schedule.retain(|pair_key, _| positions.contains_key(pair_key));
    for (pair_key, position) in positions {
        if position.pending_exit || position.remaining_size <= Decimal::ZERO {
            schedule.remove(pair_key);
        } else {
            schedule.entry(pair_key.clone()).or_insert(now_ms);
        }
    }
}

fn select_due_complement_positions(
    positions: &HashMap<String, ComplementTrackedPosition>,
    schedule: &HashMap<String, i64>,
    now_ms: i64,
    exit_policy: ComplementExitPolicy,
    max_workers: usize,
) -> (Vec<String>, usize) {
    let mut due_positions = Vec::new();
    for (pair_key, position) in positions {
        if position.pending_exit || position.remaining_size <= Decimal::ZERO {
            continue;
        }
        let next_refresh_ts_ms = schedule.get(pair_key).copied().unwrap_or(0);
        if next_refresh_ts_ms > now_ms {
            continue;
        }
        due_positions.push((
            pair_key.clone(),
            complement_monitor_exit_deadline_ts_ms(position, exit_policy),
        ));
    }
    due_positions.sort_by(|a, b| a.1.cmp(&b.1).then_with(|| a.0.cmp(&b.0)));
    let total_due = due_positions.len();
    let selected = due_positions
        .into_iter()
        .take(max_workers.max(1))
        .map(|(pair_key, _)| pair_key)
        .collect();
    (selected, total_due)
}

fn spawn_complement_position_monitor(
    run_id: String,
    rest_url: String,
    request_budget: RequestBudgetGovernor,
    monitor_settings: ComplementMonitorSettings,
    exit_policy: ComplementExitPolicy,
    snapshot_path: PathBuf,
    initial_positions: Option<HashMap<String, ComplementTrackedPosition>>,
) -> ComplementMonitorRuntime {
    let (command_tx, mut command_rx) = mpsc::channel(COMPLEMENT_MONITOR_COMMAND_BUFFER);
    let (opportunity_tx, opportunity_rx) = mpsc::channel(COMPLEMENT_MONITOR_OPPORTUNITY_BUFFER);
    let join_handle = tokio::spawn(async move {
        let client = Client::new();
        let mut positions: HashMap<String, ComplementTrackedPosition> = match initial_positions {
            Some(positions) => {
                info!(
                    event_name = "complement_state_recovery_loaded",
                    run_id = %run_id,
                    phase = "startup_cached",
                    snapshot_path = %snapshot_path.display(),
                    snapshot_found = true,
                    loaded_records = positions.len(),
                    restored_positions = positions.len(),
                    skipped_invalid = 0usize,
                    skipped_duplicate = 0usize,
                    pending_reset = 0usize,
                    "complement_state_recovery_loaded"
                );
                positions
            }
            None => {
                load_complement_positions_state(&run_id, snapshot_path.as_path(), "monitor_restart")
                    .await
            }
        };
        let mut next_opportunity_seq = 1_u64;
        let mut next_refresh_schedule_ms: HashMap<String, i64> = HashMap::new();
        reconcile_complement_monitor_schedule(
            &positions,
            &mut next_refresh_schedule_ms,
            domain::now_ms(),
        );

        info!(
            event_name = "complement_monitor_started",
            run_id = %run_id,
            scheduler_tick_ms = monitor_settings.scheduler_tick_ms,
            min_refresh_interval_ms = monitor_settings.min_refresh_interval_ms,
            max_workers = monitor_settings.max_workers,
            fetch_timeout_ms = monitor_settings.fetch_policy.timeout_ms,
            fetch_max_attempts = monitor_settings.fetch_policy.max_attempts,
            exit_target_sum = %exit_policy.exit_target_sum,
            exit_max_hold_ms = exit_policy.exit_max_hold_ms,
            "complement_monitor_started"
        );

        loop {
            tokio::select! {
                maybe_command = command_rx.recv() => {
                    let Some(command) = maybe_command else {
                        info!(
                            event_name = "complement_monitor_shutdown_channel_closed",
                            run_id = %run_id,
                            "complement_monitor_shutdown_channel_closed"
                        );
                        break;
                    };
                    if matches!(command, ComplementMonitorCommand::Shutdown) {
                        info!(
                            event_name = "complement_monitor_shutdown_requested",
                            run_id = %run_id,
                            tracked_positions = positions.len(),
                            "complement_monitor_shutdown_requested"
                        );
                        break;
                    }
                    if apply_complement_monitor_command(&mut positions, command) {
                        if let Err(err) = persist_complement_positions_state(
                            snapshot_path.as_path(),
                            &run_id,
                            &positions,
                        )
                        .await
                        {
                            warn!(
                                event_name = "complement_state_persist_failed",
                                run_id = %run_id,
                                snapshot_path = %snapshot_path.display(),
                                tracked_positions = positions.len(),
                                error = %err,
                                "complement_state_persist_failed"
                            );
                        }
                        reconcile_complement_monitor_schedule(
                            &positions,
                            &mut next_refresh_schedule_ms,
                            domain::now_ms(),
                        );
                    }
                }
                _ = sleep(Duration::from_millis(monitor_settings.scheduler_tick_ms)) => {
                    if positions.is_empty() {
                        continue;
                    }

                    let now_ms = domain::now_ms();
                    reconcile_complement_monitor_schedule(
                        &positions,
                        &mut next_refresh_schedule_ms,
                        now_ms,
                    );
                    let (scheduled_pair_keys, total_due) = select_due_complement_positions(
                        &positions,
                        &next_refresh_schedule_ms,
                        now_ms,
                        exit_policy,
                        monitor_settings.max_workers,
                    );
                    if scheduled_pair_keys.is_empty() {
                        continue;
                    }

                    let cycle_started = std::time::Instant::now();
                    let scheduled_positions = scheduled_pair_keys.len();
                    let mut request_metrics = RequestHealthMetrics::default();
                    let mut fetch_failures = 0usize;
                    let mut rate_limit_failures = 0usize;
                    let mut timeout_failures = 0usize;
                    let mut join_failures = 0usize;
                    let mut processed_positions = 0usize;

                    let mut probes = JoinSet::new();
                    for pair_key in scheduled_pair_keys {
                        let Some(position) = positions.get(&pair_key).cloned() else {
                            continue;
                        };
                        reserve_next_monitor_refresh(
                            &mut next_refresh_schedule_ms,
                            &pair_key,
                            now_ms,
                            monitor_settings.min_refresh_interval_ms,
                        );

                        let client = client.clone();
                        let rest_url = rest_url.clone();
                        let fetch_policy = monitor_settings.fetch_policy;
                        let request_budget = request_budget.clone();
                        probes.spawn(async move {
                            let eval_now_ms = domain::now_ms();
                            let (leg_a_outcome, leg_b_outcome) = tokio::join!(
                                fetch_polymarket_top_of_book_with_policy_and_telemetry(
                                    &client,
                                    &rest_url,
                                    &position.leg_a_market_id,
                                    fetch_policy,
                                    Some(&request_budget),
                                ),
                                fetch_polymarket_top_of_book_with_policy_and_telemetry(
                                    &client,
                                    &rest_url,
                                    &position.leg_b_market_id,
                                    fetch_policy,
                                    Some(&request_budget),
                                )
                            );
                            (
                                pair_key,
                                position,
                                eval_now_ms,
                                leg_a_outcome,
                                leg_b_outcome,
                            )
                        });
                    }

                    while let Some(probe_result) = probes.join_next().await {
                        let Ok((pair_key, position, eval_now_ms, leg_a_outcome, leg_b_outcome)) = probe_result else {
                            join_failures = join_failures.saturating_add(1);
                            continue;
                        };
                        processed_positions = processed_positions.saturating_add(1);
                        merge_top_of_book_fetch_telemetry(&mut request_metrics, leg_a_outcome.telemetry);
                        merge_top_of_book_fetch_telemetry(&mut request_metrics, leg_b_outcome.telemetry);

                        let leg_a_book = match leg_a_outcome.result {
                            Ok(Some(book)) => book,
                            Ok(None) => continue,
                            Err(err) => {
                                fetch_failures = fetch_failures.saturating_add(1);
                                let error_text = err.to_string();
                                if scan_error_is_rate_limit(&error_text) {
                                    rate_limit_failures = rate_limit_failures.saturating_add(1);
                                }
                                if scan_error_is_timeout(&error_text) {
                                    timeout_failures = timeout_failures.saturating_add(1);
                                }
                                warn!(
                                    event_name = "complement_monitor_book_fetch_failed",
                                    run_id = %run_id,
                                    pair_key = %pair_key,
                                    market_id = %position.leg_a_market_id,
                                    error = %err,
                                    "complement_monitor_book_fetch_failed"
                                );
                                continue;
                            }
                        };
                        let leg_b_book = match leg_b_outcome.result {
                            Ok(Some(book)) => book,
                            Ok(None) => continue,
                            Err(err) => {
                                fetch_failures = fetch_failures.saturating_add(1);
                                let error_text = err.to_string();
                                if scan_error_is_rate_limit(&error_text) {
                                    rate_limit_failures = rate_limit_failures.saturating_add(1);
                                }
                                if scan_error_is_timeout(&error_text) {
                                    timeout_failures = timeout_failures.saturating_add(1);
                                }
                                warn!(
                                    event_name = "complement_monitor_book_fetch_failed",
                                    run_id = %run_id,
                                    pair_key = %pair_key,
                                    market_id = %position.leg_b_market_id,
                                    error = %err,
                                    "complement_monitor_book_fetch_failed"
                                );
                                continue;
                            }
                        };

                        let Some((opportunity, signal_meta)) = build_complement_monitor_exit_opportunity(
                            &run_id,
                            &position,
                            &leg_a_book,
                            &leg_b_book,
                            exit_policy,
                            next_opportunity_seq,
                            eval_now_ms,
                        ) else {
                            continue;
                        };
                        next_opportunity_seq = next_opportunity_seq.saturating_add(1);

                        if opportunity_tx.send(opportunity).await.is_err() {
                            return;
                        }

                        if let Some(tracked) = positions.get_mut(&pair_key) {
                            tracked.pending_exit = true;
                        }
                        next_refresh_schedule_ms.remove(&pair_key);
                        if let Err(err) = persist_complement_positions_state(
                            snapshot_path.as_path(),
                            &run_id,
                            &positions,
                        )
                        .await
                        {
                            warn!(
                                event_name = "complement_state_persist_failed",
                                run_id = %run_id,
                                snapshot_path = %snapshot_path.display(),
                                tracked_positions = positions.len(),
                                error = %err,
                                "complement_state_persist_failed"
                            );
                        }

                        info!(
                            event_name = "complement_monitor_exit_signal_emitted",
                            run_id = %run_id,
                            pair_key = %pair_key,
                            strategy_id = %position.strategy_id,
                            market_slug = ?position.market_slug,
                            trigger = signal_meta.trigger,
                            force_exit = signal_meta.force_exit,
                            implied_bid_sum = %signal_meta.implied_bid_sum.round_dp(6),
                            entry_cost = %position.entry_cost.round_dp(6),
                            remaining_size = %position.remaining_size,
                            hold_ms = signal_meta.hold_ms,
                            raw_edge_after_fee_bps = signal_meta.raw_edge_after_fee_bps,
                            "complement_monitor_exit_signal_emitted"
                        );
                    }

                    let request_health = compute_request_health_metrics(
                        scheduled_positions.saturating_mul(2),
                        request_metrics.request_attempts_total,
                        request_metrics.retry_attempts_total,
                        request_metrics.rate_limit_attempts_total,
                        request_metrics.budget_denied_total,
                        request_metrics.budget_wait_ms_total,
                    );
                    let monitor_loop_latency_ms = cycle_started.elapsed().as_millis() as u64;
                    debug!(
                        event_name = "complement_monitor_cycle_completed",
                        run_id = %run_id,
                        tracked_positions = positions.len(),
                        due_positions = total_due,
                        scheduled_positions,
                        processed_positions,
                        monitor_loop_latency_ms,
                        fetch_failures,
                        rate_limit_failures,
                        timeout_failures,
                        join_failures,
                        request_attempts_total = request_health.request_attempts_total,
                        retry_attempts_total = request_health.retry_attempts_total,
                        retry_amplification = request_health.retry_amplification,
                        rate_limit_attempts_total = request_health.rate_limit_attempts_total,
                        rate_limit_ratio = request_health.rate_limit_ratio,
                        budget_denied_total = request_health.budget_denied_total,
                        budget_denied_ratio = request_health.budget_denied_ratio,
                        budget_wait_ms_total = request_health.budget_wait_ms_total,
                        "complement_monitor_cycle_completed"
                    );
                }
            }
        }

        info!(
            event_name = "complement_monitor_stopped",
            run_id = %run_id,
            tracked_positions = positions.len(),
            "complement_monitor_stopped"
        );
    });

    ComplementMonitorRuntime {
        command_tx,
        opportunities_rx: opportunity_rx,
        join_handle,
    }
}

fn build_closeout_monitor_exit_opportunity(
    run_id: &str,
    position: &CloseoutTrackedPosition,
    held_book: &TopOfBook,
    hedge_book: &TopOfBook,
    fee_bps: i64,
    opportunity_seq: u64,
    now_ms: i64,
) -> Option<(domain::OpportunityEvent, Decimal)> {
    if position.remaining_size <= Decimal::ZERO {
        return None;
    }
    if held_book.best_bid <= Decimal::ZERO || held_book.best_ask <= Decimal::ZERO {
        return None;
    }
    if hedge_book.best_bid <= Decimal::ZERO || hedge_book.best_ask <= Decimal::ZERO {
        return None;
    }

    let mid_held = (held_book.best_bid + held_book.best_ask) / Decimal::new(2, 0);
    let mid_hedge = (hedge_book.best_bid + hedge_book.best_ask) / Decimal::new(2, 0);
    let denominator = mid_held + mid_hedge;
    if denominator <= Decimal::ZERO {
        return None;
    }

    let held_prob = mid_held / denominator;
    let should_exit = held_prob >= Decimal::new(99, 2) || now_ms >= position.closeout_end_ts_ms;
    if !should_exit {
        return None;
    }

    let exit_price = held_book.best_bid;
    if exit_price <= Decimal::ZERO || position.entry_price <= Decimal::ZERO {
        return None;
    }

    let gross_edge = exit_price - position.entry_price;
    let gross_edge_bps = ((gross_edge / position.entry_price) * Decimal::new(10_000, 0))
        .round_dp(0)
        .to_i64()
        .unwrap_or(0);
    let edge_after_fee_bps = gross_edge_bps - fee_bps;
    let closeout_time_to_end_ms = position.closeout_end_ts_ms - now_ms;
    let confidence = held_prob.min(Decimal::ONE);
    let opportunity = domain::OpportunityEvent {
        opportunity_id: format!("closeout_prob_v1-monitor-exit-{opportunity_seq}"),
        run_id: run_id.to_string(),
        strategy_id: position.strategy_id.clone(),
        market_id: position.market_id.clone(),
        edge_bps: edge_after_fee_bps,
        confidence,
        reason: if held_prob >= Decimal::new(99, 2) {
            format!(
                "closeout-monitor exit dominant_prob={} threshold=0.99 entry={} exit={} edge_after_fee={}bps",
                held_prob.round_dp(6),
                position.entry_price.round_dp(6),
                exit_price.round_dp(6),
                edge_after_fee_bps
            )
        } else {
            format!(
                "closeout-monitor force-exit closeout_end reached entry={} exit={} edge_after_fee={}bps",
                position.entry_price.round_dp(6),
                exit_price.round_dp(6),
                edge_after_fee_bps
            )
        },
        inputs: serde_json::json!({
            "run_id": run_id,
            "strategy_version": "closeout_prob_v1",
            "runtime": {
                "market_slug": position.market_slug.clone(),
                "source": "closeout_position_monitor",
            },
            "pair": {
                "market_ids": [position.market_id.clone(), position.hedge_market_id.clone()],
                "dominant_market_id": position.market_id.clone(),
                "hedge_market_id": position.hedge_market_id.clone(),
                "dominant_prob": held_prob,
                "end_ts_ms": position.closeout_end_ts_ms,
                "time_to_end_ms": closeout_time_to_end_ms,
            },
            "position": {
                "opened_ts_ms": position.opened_ts_ms,
                "entry_price": position.entry_price,
                "remaining_size": position.remaining_size,
                "closeout_end_ts_ms": position.closeout_end_ts_ms,
            },
            "market_snapshot": {
                "best_bid": held_book.best_bid,
                "best_ask": held_book.best_ask,
                "bid_size": held_book.best_bid_size,
                "ask_size": held_book.best_ask_size,
            },
            "signal": {
                "side": "sell",
                "entry_price": exit_price,
                "target_price": Decimal::ONE,
                "gross_edge_bps": gross_edge_bps,
                "edge_after_fee_bps": edge_after_fee_bps,
                "suggested_size": position.remaining_size,
                "ttl_ms": 2_000,
            },
            "strategy_params": {
                "exit_probability": Decimal::new(99, 2),
                "fee_bps": fee_bps,
                "closeout_window_ms": CLOSEOUT_WINDOW_MS,
                "monitor_poll_interval_ms": CLOSEOUT_MONITOR_MIN_REFRESH_INTERVAL_MS,
            },
        }),
        ts_decision_ms: now_ms,
    };

    Some((opportunity, held_prob))
}

fn apply_closeout_monitor_command(
    positions: &mut HashMap<String, CloseoutTrackedPosition>,
    command: CloseoutMonitorCommand,
) -> bool {
    match command {
        CloseoutMonitorCommand::RegisterBuyFill {
            market_id,
            hedge_market_id,
            strategy_id,
            market_slug,
            entry_price,
            filled_size,
            opened_ts_ms,
            closeout_end_ts_ms,
        } => {
            if filled_size <= Decimal::ZERO || entry_price <= Decimal::ZERO {
                return false;
            }

            let next =
                positions
                    .entry(market_id.clone())
                    .or_insert_with(|| CloseoutTrackedPosition {
                        market_id: market_id.clone(),
                        hedge_market_id: hedge_market_id.clone(),
                        strategy_id: strategy_id.clone(),
                        market_slug: market_slug.clone(),
                        entry_price,
                        remaining_size: Decimal::ZERO,
                        opened_ts_ms,
                        closeout_end_ts_ms,
                        pending_exit: false,
                    });

            let total_size = next.remaining_size + filled_size;
            if total_size > Decimal::ZERO {
                next.entry_price = ((next.entry_price * next.remaining_size)
                    + (entry_price * filled_size))
                    / total_size;
            }
            next.remaining_size = total_size;
            next.hedge_market_id = hedge_market_id;
            next.strategy_id = strategy_id;
            if next.market_slug.is_none() {
                next.market_slug = market_slug;
            }
            next.closeout_end_ts_ms = closeout_end_ts_ms;
            next.opened_ts_ms = opened_ts_ms;
            next.pending_exit = false;
            true
        }
        CloseoutMonitorCommand::MarkSellPending { market_id } => {
            if let Some(position) = positions.get_mut(&market_id) {
                if position.pending_exit {
                    return false;
                }
                position.pending_exit = true;
                return true;
            }
            false
        }
        CloseoutMonitorCommand::ApplySellFill {
            market_id,
            filled_size,
        } => {
            if filled_size <= Decimal::ZERO {
                return false;
            }
            if let Some(position) = positions.get_mut(&market_id) {
                position.remaining_size =
                    (position.remaining_size - filled_size).max(Decimal::ZERO);
                position.pending_exit = false;
                if position.remaining_size <= Decimal::ZERO {
                    positions.remove(&market_id);
                }
                return true;
            }
            false
        }
        CloseoutMonitorCommand::MarkSellUnfilled { market_id } => {
            if let Some(position) = positions.get_mut(&market_id) {
                if !position.pending_exit {
                    return false;
                }
                position.pending_exit = false;
                return true;
            }
            false
        }
        CloseoutMonitorCommand::Shutdown => false,
    }
}

fn closeout_monitor_exit_deadline_ts_ms(position: &CloseoutTrackedPosition) -> i64 {
    if position.closeout_end_ts_ms > 0 {
        position.closeout_end_ts_ms
    } else {
        i64::MAX
    }
}

fn reconcile_closeout_monitor_schedule(
    positions: &HashMap<String, CloseoutTrackedPosition>,
    schedule: &mut HashMap<String, i64>,
    now_ms: i64,
) {
    schedule.retain(|market_id, _| positions.contains_key(market_id));
    for (market_id, position) in positions {
        if position.pending_exit || position.remaining_size <= Decimal::ZERO {
            schedule.remove(market_id);
        } else {
            schedule.entry(market_id.clone()).or_insert(now_ms);
        }
    }
}

fn select_due_closeout_positions(
    positions: &HashMap<String, CloseoutTrackedPosition>,
    schedule: &HashMap<String, i64>,
    now_ms: i64,
) -> (Vec<String>, usize) {
    let mut due_positions = Vec::new();
    for (market_id, position) in positions {
        if position.pending_exit || position.remaining_size <= Decimal::ZERO {
            continue;
        }
        let next_refresh_ts_ms = schedule.get(market_id).copied().unwrap_or(0);
        if next_refresh_ts_ms > now_ms {
            continue;
        }
        due_positions.push((
            market_id.clone(),
            closeout_monitor_exit_deadline_ts_ms(position),
        ));
    }
    due_positions.sort_by(|a, b| a.1.cmp(&b.1).then_with(|| a.0.cmp(&b.0)));
    let total_due = due_positions.len();
    let selected = due_positions
        .into_iter()
        .take(CLOSEOUT_MONITOR_MAX_WORKERS)
        .map(|(market_id, _)| market_id)
        .collect();
    (selected, total_due)
}

fn spawn_closeout_position_monitor(
    run_id: String,
    rest_url: String,
    request_timeout_ms: u64,
    request_budget: RequestBudgetGovernor,
    fee_bps: i64,
    snapshot_path: PathBuf,
    initial_positions: Option<HashMap<String, CloseoutTrackedPosition>>,
) -> CloseoutMonitorRuntime {
    let (command_tx, mut command_rx) = mpsc::channel(CLOSEOUT_MONITOR_COMMAND_BUFFER);
    let (opportunity_tx, opportunity_rx) = mpsc::channel(CLOSEOUT_MONITOR_OPPORTUNITY_BUFFER);
    let join_handle = tokio::spawn(async move {
        let client = Client::new();
        let mut positions: HashMap<String, CloseoutTrackedPosition> = match initial_positions {
            Some(positions) => {
                info!(
                    event_name = "closeout_state_recovery_loaded",
                    run_id = %run_id,
                    phase = "startup_cached",
                    snapshot_path = %snapshot_path.display(),
                    snapshot_found = true,
                    loaded_records = positions.len(),
                    restored_positions = positions.len(),
                    skipped_invalid = 0usize,
                    skipped_duplicate = 0usize,
                    pending_reset = 0usize,
                    "closeout_state_recovery_loaded"
                );
                positions
            }
            None => {
                load_closeout_positions_state(&run_id, snapshot_path.as_path(), "monitor_restart")
                    .await
            }
        };
        let mut next_opportunity_seq = 1_u64;
        let mut next_refresh_schedule_ms: HashMap<String, i64> = HashMap::new();
        reconcile_closeout_monitor_schedule(
            &positions,
            &mut next_refresh_schedule_ms,
            domain::now_ms(),
        );

        info!(
            event_name = "closeout_monitor_started",
            run_id = %run_id,
            scheduler_tick_ms = CLOSEOUT_MONITOR_SCHEDULER_TICK_MS,
            min_refresh_interval_ms = CLOSEOUT_MONITOR_MIN_REFRESH_INTERVAL_MS,
            max_workers = CLOSEOUT_MONITOR_MAX_WORKERS,
            "closeout_monitor_started"
        );

        loop {
            tokio::select! {
                maybe_command = command_rx.recv() => {
                    let Some(command) = maybe_command else {
                        info!(
                            event_name = "closeout_monitor_shutdown_channel_closed",
                            run_id = %run_id,
                            "closeout_monitor_shutdown_channel_closed"
                        );
                        break;
                    };
                    if matches!(command, CloseoutMonitorCommand::Shutdown) {
                        info!(
                            event_name = "closeout_monitor_shutdown_requested",
                            run_id = %run_id,
                            tracked_positions = positions.len(),
                            "closeout_monitor_shutdown_requested"
                        );
                        break;
                    }
                    if apply_closeout_monitor_command(&mut positions, command) {
                        if let Err(err) = persist_closeout_positions_state(
                            snapshot_path.as_path(),
                            &run_id,
                            &positions,
                        )
                        .await
                        {
                            warn!(
                                event_name = "closeout_state_persist_failed",
                                run_id = %run_id,
                                snapshot_path = %snapshot_path.display(),
                                tracked_positions = positions.len(),
                                error = %err,
                                "closeout_state_persist_failed"
                            );
                        }
                        reconcile_closeout_monitor_schedule(
                            &positions,
                            &mut next_refresh_schedule_ms,
                            domain::now_ms(),
                        );
                    }
                }
                _ = sleep(Duration::from_millis(CLOSEOUT_MONITOR_SCHEDULER_TICK_MS)) => {
                    if positions.is_empty() {
                        continue;
                    }

                    let now_ms = domain::now_ms();
                    reconcile_closeout_monitor_schedule(
                        &positions,
                        &mut next_refresh_schedule_ms,
                        now_ms,
                    );
                    let (scheduled_market_ids, total_due) = select_due_closeout_positions(
                        &positions,
                        &next_refresh_schedule_ms,
                        now_ms,
                    );
                    if scheduled_market_ids.is_empty() {
                        continue;
                    }

                    let cycle_started = std::time::Instant::now();
                    let scheduled_positions = scheduled_market_ids.len();
                    let mut request_metrics = RequestHealthMetrics::default();
                    let mut fetch_failures = 0usize;
                    let mut rate_limit_failures = 0usize;
                    let mut timeout_failures = 0usize;
                    let mut join_failures = 0usize;
                    let mut processed_positions = 0usize;

                    let mut probes = JoinSet::new();
                    for market_id in scheduled_market_ids {
                        let Some(position) = positions.get(&market_id).cloned() else {
                            continue;
                        };
                        reserve_next_monitor_refresh(
                            &mut next_refresh_schedule_ms,
                            &market_id,
                            now_ms,
                            CLOSEOUT_MONITOR_MIN_REFRESH_INTERVAL_MS,
                        );

                        let client = client.clone();
                        let rest_url = rest_url.clone();
                        let request_budget = request_budget.clone();
                        probes.spawn(async move {
                            let eval_now_ms = domain::now_ms();
                            let (held_outcome, hedge_outcome) = tokio::join!(
                                fetch_polymarket_top_of_book_with_telemetry(
                                    &client,
                                    &rest_url,
                                    &position.market_id,
                                    request_timeout_ms,
                                    Some(&request_budget),
                                ),
                                fetch_polymarket_top_of_book_with_telemetry(
                                    &client,
                                    &rest_url,
                                    &position.hedge_market_id,
                                    request_timeout_ms,
                                    Some(&request_budget),
                                )
                            );
                            (
                                market_id,
                                position,
                                eval_now_ms,
                                held_outcome,
                                hedge_outcome,
                            )
                        });
                    }

                    while let Some(probe_result) = probes.join_next().await {
                        let Ok((market_id, position, eval_now_ms, held_outcome, hedge_outcome)) = probe_result else {
                            join_failures = join_failures.saturating_add(1);
                            continue;
                        };
                        processed_positions = processed_positions.saturating_add(1);
                        merge_top_of_book_fetch_telemetry(&mut request_metrics, held_outcome.telemetry);
                        merge_top_of_book_fetch_telemetry(&mut request_metrics, hedge_outcome.telemetry);

                        let held_book = match held_outcome.result {
                            Ok(Some(book)) => book,
                            Ok(None) => continue,
                            Err(err) => {
                                fetch_failures = fetch_failures.saturating_add(1);
                                let error_text = err.to_string();
                                if scan_error_is_rate_limit(&error_text) {
                                    rate_limit_failures = rate_limit_failures.saturating_add(1);
                                }
                                if scan_error_is_timeout(&error_text) {
                                    timeout_failures = timeout_failures.saturating_add(1);
                                }
                                warn!(
                                    event_name = "closeout_monitor_book_fetch_failed",
                                    run_id = %run_id,
                                    market_id = %position.market_id,
                                    error = %err,
                                    "closeout_monitor_book_fetch_failed"
                                );
                                continue;
                            }
                        };
                        let hedge_book = match hedge_outcome.result {
                            Ok(Some(book)) => book,
                            Ok(None) => continue,
                            Err(err) => {
                                fetch_failures = fetch_failures.saturating_add(1);
                                let error_text = err.to_string();
                                if scan_error_is_rate_limit(&error_text) {
                                    rate_limit_failures = rate_limit_failures.saturating_add(1);
                                }
                                if scan_error_is_timeout(&error_text) {
                                    timeout_failures = timeout_failures.saturating_add(1);
                                }
                                warn!(
                                    event_name = "closeout_monitor_book_fetch_failed",
                                    run_id = %run_id,
                                    market_id = %position.hedge_market_id,
                                    error = %err,
                                    "closeout_monitor_book_fetch_failed"
                                );
                                continue;
                            }
                        };

                        let Some((opportunity, held_prob)) = build_closeout_monitor_exit_opportunity(
                            &run_id,
                            &position,
                            &held_book,
                            &hedge_book,
                            fee_bps,
                            next_opportunity_seq,
                            eval_now_ms,
                        ) else {
                            continue;
                        };
                        next_opportunity_seq = next_opportunity_seq.saturating_add(1);

                        if opportunity_tx.send(opportunity).await.is_err() {
                            return;
                        }

                        if let Some(tracked) = positions.get_mut(&market_id) {
                            tracked.pending_exit = true;
                        }
                        next_refresh_schedule_ms.remove(&market_id);
                        if let Err(err) = persist_closeout_positions_state(
                            snapshot_path.as_path(),
                            &run_id,
                            &positions,
                        )
                        .await
                        {
                            warn!(
                                event_name = "closeout_state_persist_failed",
                                run_id = %run_id,
                                snapshot_path = %snapshot_path.display(),
                                tracked_positions = positions.len(),
                                error = %err,
                                "closeout_state_persist_failed"
                            );
                        }

                        info!(
                            event_name = "closeout_monitor_exit_signal_emitted",
                            run_id = %run_id,
                            market_id = %market_id,
                            market_slug = ?position.market_slug,
                            held_probability = %held_prob.round_dp(6),
                            closeout_end_ts_ms = position.closeout_end_ts_ms,
                            "closeout_monitor_exit_signal_emitted"
                        );
                    }

                    let request_health = compute_request_health_metrics(
                        scheduled_positions.saturating_mul(2),
                        request_metrics.request_attempts_total,
                        request_metrics.retry_attempts_total,
                        request_metrics.rate_limit_attempts_total,
                        request_metrics.budget_denied_total,
                        request_metrics.budget_wait_ms_total,
                    );
                    let monitor_loop_latency_ms = cycle_started.elapsed().as_millis() as u64;
                    debug!(
                        event_name = "closeout_monitor_cycle_completed",
                        run_id = %run_id,
                        tracked_positions = positions.len(),
                        due_positions = total_due,
                        scheduled_positions,
                        processed_positions,
                        monitor_loop_latency_ms,
                        fetch_failures,
                        rate_limit_failures,
                        timeout_failures,
                        join_failures,
                        request_attempts_total = request_health.request_attempts_total,
                        retry_attempts_total = request_health.retry_attempts_total,
                        retry_amplification = request_health.retry_amplification,
                        rate_limit_attempts_total = request_health.rate_limit_attempts_total,
                        rate_limit_ratio = request_health.rate_limit_ratio,
                        budget_denied_total = request_health.budget_denied_total,
                        budget_denied_ratio = request_health.budget_denied_ratio,
                        budget_wait_ms_total = request_health.budget_wait_ms_total,
                        "closeout_monitor_cycle_completed"
                    );
                }
            }
        }

        info!(
            event_name = "closeout_monitor_stopped",
            run_id = %run_id,
            tracked_positions = positions.len(),
            "closeout_monitor_stopped"
        );
    });

    CloseoutMonitorRuntime {
        command_tx,
        opportunities_rx: opportunity_rx,
        join_handle,
    }
}

async fn observe_background_task_exit(run_id: &str, task_name: &str, join_handle: JoinHandle<()>) {
    match join_handle.await {
        Ok(()) => {
            warn!(
                event_name = "background_task_exited",
                run_id = %run_id,
                task_name,
                "background_task_exited"
            );
        }
        Err(err) => {
            warn!(
                event_name = "background_task_join_failed",
                run_id = %run_id,
                task_name,
                is_cancelled = err.is_cancelled(),
                is_panic = err.is_panic(),
                error = %err,
                "background_task_join_failed"
            );
        }
    }
}

async fn shutdown_candidate_scanner(run_id: &str, task: CandidateScannerRuntime) {
    let _ = task.control_tx.send(BackgroundTaskControl::Shutdown).await;
    match tokio::time::timeout(Duration::from_millis(2_000), task.join_handle).await {
        Ok(Ok(())) => {
            info!(
                event_name = "candidate_pool_scanner_shutdown_completed",
                run_id = %run_id,
                "candidate_pool_scanner_shutdown_completed"
            );
        }
        Ok(Err(err)) => {
            warn!(
                event_name = "candidate_pool_scanner_shutdown_failed",
                run_id = %run_id,
                is_cancelled = err.is_cancelled(),
                is_panic = err.is_panic(),
                error = %err,
                "candidate_pool_scanner_shutdown_failed"
            );
        }
        Err(_) => {
            warn!(
                event_name = "graceful_shutdown_timeout",
                run_id = %run_id,
                component = "candidate_pool_scanner",
                timeout_ms = 2_000,
                "graceful_shutdown_timeout"
            );
        }
    }
}

async fn shutdown_closeout_monitor(run_id: &str, task: CloseoutMonitorRuntime) {
    let _ = task.command_tx.send(CloseoutMonitorCommand::Shutdown).await;
    match tokio::time::timeout(Duration::from_millis(2_000), task.join_handle).await {
        Ok(Ok(())) => {
            info!(
                event_name = "closeout_monitor_shutdown_completed",
                run_id = %run_id,
                "closeout_monitor_shutdown_completed"
            );
        }
        Ok(Err(err)) => {
            warn!(
                event_name = "closeout_monitor_shutdown_failed",
                run_id = %run_id,
                is_cancelled = err.is_cancelled(),
                is_panic = err.is_panic(),
                error = %err,
                "closeout_monitor_shutdown_failed"
            );
        }
        Err(_) => {
            warn!(
                event_name = "graceful_shutdown_timeout",
                run_id = %run_id,
                component = "closeout_monitor",
                timeout_ms = 2_000,
                "graceful_shutdown_timeout"
            );
        }
    }
}

async fn shutdown_complement_monitor(run_id: &str, task: ComplementMonitorRuntime) {
    let _ = task
        .command_tx
        .send(ComplementMonitorCommand::Shutdown)
        .await;
    match tokio::time::timeout(Duration::from_millis(2_000), task.join_handle).await {
        Ok(Ok(())) => {
            info!(
                event_name = "complement_monitor_shutdown_completed",
                run_id = %run_id,
                "complement_monitor_shutdown_completed"
            );
        }
        Ok(Err(err)) => {
            warn!(
                event_name = "complement_monitor_shutdown_failed",
                run_id = %run_id,
                is_cancelled = err.is_cancelled(),
                is_panic = err.is_panic(),
                error = %err,
                "complement_monitor_shutdown_failed"
            );
        }
        Err(_) => {
            warn!(
                event_name = "graceful_shutdown_timeout",
                run_id = %run_id,
                component = "complement_monitor",
                timeout_ms = 2_000,
                "graceful_shutdown_timeout"
            );
        }
    }
}

struct OpportunityProcessEnv<'a> {
    run_id: &'a str,
    cfg: &'a AppConfig,
    market_option_labels: &'a MarketOptionLabelMap,
    persist_full_events: bool,
    business_logs_enabled: bool,
    store: &'a JsonlEventStore,
    execution_ctx: &'a ExecutionContext,
    risk_cfg: &'a RiskGuardConfig,
    closeout_monitor_command_tx: Option<&'a mpsc::Sender<CloseoutMonitorCommand>>,
    complement_monitor_command_tx: Option<&'a mpsc::Sender<ComplementMonitorCommand>>,
}

struct OpportunityProcessState<'a> {
    closeout_pending_orders: &'a mut HashMap<String, CloseoutPendingOrder>,
    closeout_open_positions: &'a mut HashMap<String, Decimal>,
    complement_open_positions: &'a mut HashMap<String, Decimal>,
    complement_frozen_pairs: &'a mut HashMap<String, ComplementFrozenPairState>,
}

fn build_complement_repair_opportunity(
    run_id: &str,
    plan: &ComplementRepairPlan,
    repair_order_size: Decimal,
    attempt: usize,
) -> domain::OpportunityEvent {
    let opportunity_id = format!(
        "complement-repair-{}-{attempt}-{}",
        plan.source_opportunity_id,
        Uuid::new_v4().simple()
    );
    let bid_size = (repair_order_size * Decimal::new(20, 0)).max(repair_order_size);
    let edge_after_fee_bps = -1_i64;
    domain::OpportunityEvent {
        opportunity_id,
        run_id: run_id.to_string(),
        strategy_id: "complement_repair_v1".to_string(),
        market_id: plan.exposed_market_id.clone(),
        edge_bps: edge_after_fee_bps,
        confidence: Decimal::ONE,
        reason: format!(
            "complement repair trigger={} pair_key={} exposed_market={} exposed_size={}",
            plan.trigger.as_str(),
            plan.pair_key,
            plan.exposed_market_id,
            plan.exposed_size
        ),
        inputs: serde_json::json!({
            "strategy_version": "complement_repair_v1",
            "runtime": {
                "source": "complement_repair_workflow",
                "market_slug": plan.market_slug.clone(),
                "parent_opportunity_id": plan.source_opportunity_id,
                "repair_attempt": attempt,
            },
            "repair": {
                "pair_key": plan.pair_key,
                "trigger": plan.trigger.as_str(),
                "reason_code": plan.trigger.reason_code(),
                "source_strategy_id": plan.strategy_id,
                "exposed_market_id": plan.exposed_market_id,
                "exposed_size": plan.exposed_size,
            },
            "signal": {
                "side": "sell",
                "force_exit": true,
                "entry_price": plan.reference_price,
                "target_price": plan.reference_price,
                "gross_edge_bps": edge_after_fee_bps,
                "edge_after_fee_bps": edge_after_fee_bps,
                "suggested_size": repair_order_size,
                "ttl_ms": 2_000,
            },
            "market_snapshot": {
                "best_bid": plan.reference_price,
                "best_ask": plan.reference_price,
                "bid_size": bid_size,
                "ask_size": Decimal::ZERO,
            },
        }),
        ts_decision_ms: domain::now_ms(),
    }
}

async fn persist_execution_events_for_opportunity(
    env: &OpportunityProcessEnv<'_>,
    opp_payload: &OpportunityPayload,
    executions: &[domain::ExecutionEvent],
    stats: &mut RunStats,
) -> Result<()> {
    for exec in executions {
        stats.execution_events += 1;
        let signal_side = extract_signal_side_from_payload(opp_payload);
        let pair_leg = extract_pair_leg_for_market(opp_payload, &exec.market_id);
        let option_label =
            resolve_option_label_for_execution(exec, opp_payload, env.market_option_labels);
        if env.business_logs_enabled {
            if matches!(exec.status, domain::ExecutionStatus::Accepted) {
                info!(
                    event_name = "paper_order_submitted",
                    execution_event_id = %exec.execution_event_id,
                    order_id = %exec.order_id,
                    status = ?exec.status,
                    market_id = %exec.market_id,
                    market_slug = ?exec.market_slug,
                    signal_side = ?signal_side,
                    pair_leg = ?pair_leg,
                    option_label = ?option_label,
                    "paper_order_submitted"
                );
            } else {
                info!(
                    event_name = "paper_order_updated",
                    execution_event_id = %exec.execution_event_id,
                    order_id = %exec.order_id,
                    status = ?exec.status,
                    market_id = %exec.market_id,
                    market_slug = ?exec.market_slug,
                    signal_side = ?signal_side,
                    pair_leg = ?pair_leg,
                    option_label = ?option_label,
                    pnl = %exec.pnl_estimate,
                    "paper_order_updated"
                );
            }
        }

        if env.cfg.run_mode.persist_execution_event(&exec.status) {
            let mut stored_event = StoredEvent::from_execution(env.run_id, exec);
            enrich_execution_stored_event_payload(
                &mut stored_event,
                signal_side.as_deref(),
                pair_leg,
                option_label.as_deref(),
            );
            env.store.append(&stored_event).await?;
            stats.persisted_events += 1;
        }
    }
    Ok(())
}

async fn execute_complement_repair_plan(
    env: &OpportunityProcessEnv<'_>,
    execution: &mut PaperExecutionEngine,
    risk_guard: &mut RiskGuard,
    stats: &mut RunStats,
    plan: &ComplementRepairPlan,
) -> Result<Option<ComplementFrozenPairState>> {
    let mut remaining = plan.exposed_size.max(Decimal::ZERO);
    let mut last_error_code: Option<String> = None;
    let mut attempt = 1usize;
    info!(
        event_name = "complement_repair_requested",
        run_id = %env.run_id,
        pair_key = %plan.pair_key,
        source_opportunity_id = %plan.source_opportunity_id,
        repair_reason_code = plan.trigger.reason_code(),
        repair_trigger = plan.trigger.as_str(),
        exposed_market_id = %plan.exposed_market_id,
        exposed_size = %plan.exposed_size,
        "complement_repair_requested"
    );

    while remaining > Decimal::ZERO {
        let repair_order_size = remaining.min(env.cfg.order_size);
        if repair_order_size <= Decimal::ZERO {
            break;
        }

        let repair_opp =
            build_complement_repair_opportunity(env.run_id, plan, repair_order_size, attempt);
        let repair_payload = repair_opp.typed_payload();
        stats.opportunities += 1;
        if env.persist_full_events {
            env.store
                .append(&StoredEvent::from_opportunity(env.run_id, &repair_opp))
                .await?;
            stats.persisted_events += 1;
        }

        let risk_check_ts = domain::now_ms();
        let risk_decision =
            risk_guard.evaluate(env.risk_cfg, &repair_opp, repair_order_size, risk_check_ts);
        let repair_executions = match risk_decision {
            RiskDecision::Allow { order_size } => {
                let execution_opp = with_single_order_size_override(&repair_opp, order_size);
                execution
                    .on_opportunity(&execution_opp, env.execution_ctx)
                    .await?
            }
            RiskDecision::Reject {
                code,
                reason,
                order_size,
            } => {
                stats.risk_rejections += 1;
                warn!(
                    event_name = "risk_order_rejected",
                    opportunity_id = %repair_opp.opportunity_id,
                    market_id = %repair_opp.market_id,
                    order_size = %order_size,
                    error_code = code,
                    reason = %reason,
                    "risk_order_rejected"
                );
                vec![build_risk_rejection_event(
                    &repair_opp,
                    order_size,
                    code,
                    risk_check_ts,
                )]
            }
        };
        risk_guard.on_execution_outcome(&repair_executions);
        persist_execution_events_for_opportunity(env, &repair_payload, &repair_executions, stats)
            .await?;

        let order_id = format!("order-{}", repair_opp.opportunity_id);
        let summary = summarize_closeout_order_execution(&repair_executions, &order_id);
        let filled_size = summary.filled_size.min(repair_order_size);
        remaining = (remaining - filled_size).max(Decimal::ZERO);
        if let Some(code) = summary.terminal_error_code.clone() {
            last_error_code = Some(code);
        }

        let filled_terminal = matches!(
            summary.terminal_status,
            Some(domain::ExecutionStatus::Filled)
        ) && filled_size >= repair_order_size;
        if remaining <= Decimal::ZERO {
            info!(
                event_name = "complement_repair_completed",
                run_id = %env.run_id,
                pair_key = %plan.pair_key,
                source_opportunity_id = %plan.source_opportunity_id,
                repair_reason_code = plan.trigger.reason_code(),
                repair_status = "resolved",
                attempts = attempt,
                "complement_repair_completed"
            );
            return Ok(None);
        }
        if !filled_terminal {
            break;
        }
        attempt = attempt.saturating_add(1);
    }

    warn!(
        event_name = "complement_repair_frozen",
        run_id = %env.run_id,
        pair_key = %plan.pair_key,
        source_opportunity_id = %plan.source_opportunity_id,
        repair_reason_code = plan.trigger.reason_code(),
        freeze_reason_code = COMPLEMENT_REPAIR_CODE_FROZEN_PAIR,
        exposed_market_id = %plan.exposed_market_id,
        remaining_exposed_size = %remaining,
        terminal_error_code = ?last_error_code,
        "complement_repair_frozen"
    );
    Ok(Some(ComplementFrozenPairState {
        pair_key: plan.pair_key.clone(),
        reason_code: COMPLEMENT_REPAIR_CODE_FROZEN_PAIR.to_string(),
        exposed_market_id: plan.exposed_market_id.clone(),
        remaining_exposed_size: remaining,
        source_opportunity_id: plan.source_opportunity_id.clone(),
        frozen_ts_ms: domain::now_ms(),
        terminal_error_code: last_error_code,
    }))
}

async fn process_opportunity_event(
    env: &OpportunityProcessEnv<'_>,
    opp: domain::OpportunityEvent,
    execution: &mut PaperExecutionEngine,
    risk_guard: &mut RiskGuard,
    stats: &mut RunStats,
    state: &mut OpportunityProcessState<'_>,
) -> Result<()> {
    let opp_payload = opp.typed_payload();
    let pending_closeout_order =
        parse_closeout_pending_order(&opp, &opp_payload, env.cfg.order_size);
    let pending_complement_order =
        parse_complement_pending_order(&opp, &opp_payload, env.cfg.order_size);
    if matches!(
        pending_closeout_order.as_ref().map(|order| order.side),
        Some(CloseoutOrderSide::Sell)
    ) && state
        .closeout_open_positions
        .get(&opp.market_id)
        .copied()
        .unwrap_or(Decimal::ZERO)
        <= Decimal::ZERO
    {
        warn!(
            event_name = "closeout_exit_skipped_no_position",
            run_id = %env.run_id,
            opportunity_id = %opp.opportunity_id,
            market_id = %opp.market_id,
            "closeout_exit_skipped_no_position"
        );
        return Ok(());
    }
    if matches!(
        pending_complement_order.as_ref().map(|order| order.side),
        Some(ComplementOrderSide::Sell)
    ) && state
        .complement_open_positions
        .get(
            pending_complement_order
                .as_ref()
                .map(|order| order.pair_key.as_str())
                .unwrap_or_default(),
        )
        .copied()
        .unwrap_or(Decimal::ZERO)
        <= Decimal::ZERO
    {
        warn!(
            event_name = "complement_exit_skipped_no_position",
            run_id = %env.run_id,
            opportunity_id = %opp.opportunity_id,
            market_id = %opp.market_id,
            "complement_exit_skipped_no_position"
        );
        return Ok(());
    }
    if matches!(
        pending_complement_order.as_ref().map(|order| order.side),
        Some(ComplementOrderSide::Buy)
    ) {
        if let Some(pending) = pending_complement_order.as_ref() {
            if let Some(frozen_state) = state.complement_frozen_pairs.get(&pending.pair_key) {
                warn!(
                    event_name = "complement_repair_frozen_pair_skipped",
                    run_id = %env.run_id,
                    opportunity_id = %opp.opportunity_id,
                    pair_key = %pending.pair_key,
                    freeze_reason_code = %frozen_state.reason_code,
                    frozen_pair_key = %frozen_state.pair_key,
                    frozen_exposed_market_id = %frozen_state.exposed_market_id,
                    frozen_remaining_exposed_size = %frozen_state.remaining_exposed_size,
                    frozen_source_opportunity_id = %frozen_state.source_opportunity_id,
                    frozen_ts_ms = frozen_state.frozen_ts_ms,
                    frozen_terminal_error_code = ?frozen_state.terminal_error_code,
                    "complement_repair_frozen_pair_skipped"
                );
                return Ok(());
            }
        }
    }

    stats.opportunities += 1;
    if env.business_logs_enabled {
        info!(
            event_name = "opportunity_emitted",
            opportunity_id = %opp.opportunity_id,
            edge_bps = opp.edge_bps,
            market_id = %opp.market_id,
            "opportunity_emitted"
        );
    }

    if env.persist_full_events {
        env.store
            .append(&StoredEvent::from_opportunity(env.run_id, &opp))
            .await?;
        stats.persisted_events += 1;
    }

    let risk_check_ts = domain::now_ms();
    let bundle_risk_legs = parse_bundle_risk_legs(&opp_payload, env.cfg.order_size);
    let bundle_mode = matches!(&bundle_risk_legs, Ok(Some(_)));
    let risk_decision = match bundle_risk_legs {
        Ok(Some(bundle_legs)) => {
            risk_guard.evaluate_bundle(env.risk_cfg, &opp, &bundle_legs, risk_check_ts)
        }
        Ok(None) => risk_guard.evaluate(env.risk_cfg, &opp, env.cfg.order_size, risk_check_ts),
        Err(err) => RiskDecision::Reject {
            code: "RISK_INVALID_ORDER_SIZE",
            reason: format!("invalid bundle risk input: {err}"),
            order_size: env.cfg.order_size,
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
            if let Some(pending) = pending_closeout_order.clone() {
                if matches!(pending.side, CloseoutOrderSide::Sell) {
                    send_closeout_monitor_command(
                        env.run_id,
                        env.closeout_monitor_command_tx,
                        CloseoutMonitorCommand::MarkSellPending {
                            market_id: pending.market_id.clone(),
                        },
                    )
                    .await;
                }
                state
                    .closeout_pending_orders
                    .insert(format!("order-{}", opp.opportunity_id), pending);
            }
            if matches!(
                pending_complement_order.as_ref().map(|order| order.side),
                Some(ComplementOrderSide::Sell)
            ) {
                if let Some(pending) = pending_complement_order.as_ref() {
                    send_complement_monitor_command(
                        env.run_id,
                        env.complement_monitor_command_tx,
                        ComplementMonitorCommand::MarkSellPending {
                            pair_key: pending.pair_key.clone(),
                        },
                    )
                    .await;
                }
            }

            if bundle_mode {
                execution.on_opportunity(&opp, env.execution_ctx).await?
            } else {
                let execution_opp = with_single_order_size_override(&opp, order_size);
                execution
                    .on_opportunity(&execution_opp, env.execution_ctx)
                    .await?
            }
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
            if matches!(
                pending_closeout_order.as_ref().map(|order| order.side),
                Some(CloseoutOrderSide::Sell)
            ) {
                send_closeout_monitor_command(
                    env.run_id,
                    env.closeout_monitor_command_tx,
                    CloseoutMonitorCommand::MarkSellUnfilled {
                        market_id: opp.market_id.clone(),
                    },
                )
                .await;
            }
            if matches!(
                pending_complement_order.as_ref().map(|order| order.side),
                Some(ComplementOrderSide::Sell)
            ) {
                if let Some(pending) = pending_complement_order.as_ref() {
                    send_complement_monitor_command(
                        env.run_id,
                        env.complement_monitor_command_tx,
                        ComplementMonitorCommand::MarkSellUnfilled {
                            pair_key: pending.pair_key.clone(),
                        },
                    )
                    .await;
                }
            }
            vec![build_risk_rejection_event(
                &opp,
                order_size,
                code,
                risk_check_ts,
            )]
        }
    };

    risk_guard.on_execution_outcome(&executions);
    if pending_closeout_order.is_some() {
        sync_closeout_monitor_with_executions(
            env.run_id,
            &executions,
            state.closeout_pending_orders,
            state.closeout_open_positions,
            env.closeout_monitor_command_tx,
        )
        .await;
    }
    let complement_repair_plans = if let Some(pending) = pending_complement_order.as_ref() {
        sync_complement_monitor_with_executions(
            env.run_id,
            &executions,
            &opp.opportunity_id,
            pending,
            state.complement_open_positions,
            env.complement_monitor_command_tx,
        )
        .await
    } else {
        Vec::new()
    };

    persist_execution_events_for_opportunity(env, &opp_payload, &executions, stats).await?;

    for repair_plan in complement_repair_plans {
        let maybe_frozen =
            execute_complement_repair_plan(env, execution, risk_guard, stats, &repair_plan).await?;
        if let Some(frozen_state) = maybe_frozen {
            state
                .complement_frozen_pairs
                .insert(repair_plan.pair_key.clone(), frozen_state);
        }
    }

    Ok(())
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

#[derive(Debug, Clone, Copy)]
enum GammaFetchFailureKind {
    RateLimit,
    Connectivity,
    Read,
}

impl GammaFetchFailureKind {
    fn error_code(self) -> &'static str {
        match self {
            Self::RateLimit => ERROR_CODE_RATE_LIMIT,
            Self::Connectivity => ERROR_CODE_CONNECTIVITY,
            Self::Read => ERROR_CODE_READ,
        }
    }
}

fn parse_retry_after_ms(header_value: Option<&reqwest::header::HeaderValue>) -> Option<u64> {
    let raw = header_value?.to_str().ok()?.trim();
    if raw.is_empty() {
        return None;
    }
    let secs = raw.parse::<u64>().ok()?;
    Some(secs.saturating_mul(1_000).clamp(100, 60_000))
}

fn deterministic_jitter_ms(key: &str, attempt: usize, max_jitter_ms: u64) -> u64 {
    if max_jitter_ms == 0 {
        return 0;
    }
    let mut hasher = std::collections::hash_map::DefaultHasher::new();
    key.hash(&mut hasher);
    attempt.hash(&mut hasher);
    hasher.finish() % (max_jitter_ms + 1)
}

fn gamma_retry_backoff_with_jitter_ms(base_delay_ms: u64, attempt: usize, jitter_key: &str) -> u64 {
    let shift = (attempt.saturating_sub(1).min(6)) as u32;
    let multiplier = 1_u64.checked_shl(shift).unwrap_or(u64::MAX);
    let exponential = base_delay_ms
        .max(1)
        .saturating_mul(multiplier)
        .min(GAMMA_FETCH_RETRY_MAX_DELAY_MS);
    let jitter = deterministic_jitter_ms(
        jitter_key,
        attempt,
        GAMMA_FETCH_RETRY_JITTER_MS.min(exponential.max(1)),
    );
    exponential.saturating_add(jitter)
}

async fn fetch_gamma_market_records(
    client: &Client,
    query: &[(&str, String)],
    timeout_ms: u64,
    context: &str,
) -> Result<Vec<GammaMarketRecord>> {
    let mut last_error = anyhow!("unknown gamma fetch error");
    let mut last_error_code = ERROR_CODE_CONNECTIVITY;
    for attempt in 1..=GAMMA_FETCH_MAX_ATTEMPTS {
        let response = match client
            .get(GAMMA_MARKETS_URL)
            .header("Accept-Encoding", "identity")
            .query(query)
            .timeout(Duration::from_millis(timeout_ms))
            .send()
            .await
        {
            Ok(value) => value,
            Err(err) => {
                last_error = anyhow!("gamma request failed for {context}: {err}");
                last_error_code = GammaFetchFailureKind::Connectivity.error_code();
                if attempt < GAMMA_FETCH_MAX_ATTEMPTS {
                    let delay_ms = gamma_retry_backoff_with_jitter_ms(
                        GAMMA_FETCH_RETRY_BASE_DELAY_MS,
                        attempt,
                        context,
                    );
                    warn!(
                        event_name = "gamma_market_fetch_retry",
                        gamma_context = %context,
                        error_code = last_error_code,
                        status_code = Option::<u16>::None,
                        retry_after_ms = Option::<u64>::None,
                        attempt,
                        max_attempts = GAMMA_FETCH_MAX_ATTEMPTS,
                        retry_delay_ms = delay_ms,
                        error = %last_error,
                        "gamma_market_fetch_retry"
                    );
                    sleep(Duration::from_millis(delay_ms)).await;
                    continue;
                }
                break;
            }
        };

        let status = response.status();
        if !status.is_success() {
            let retry_after_ms = parse_retry_after_ms(response.headers().get(RETRY_AFTER));
            if status == StatusCode::TOO_MANY_REQUESTS {
                last_error =
                    anyhow!("gamma request rate-limited for {context} with status {status}");
                last_error_code = GammaFetchFailureKind::RateLimit.error_code();
                if attempt < GAMMA_FETCH_MAX_ATTEMPTS {
                    let fallback_delay_ms = gamma_retry_backoff_with_jitter_ms(
                        GAMMA_FETCH_RETRY_BASE_DELAY_MS,
                        attempt,
                        context,
                    );
                    let delay_ms = retry_after_ms.unwrap_or(fallback_delay_ms);
                    warn!(
                        event_name = "gamma_market_fetch_retry",
                        gamma_context = %context,
                        error_code = last_error_code,
                        status_code = status.as_u16(),
                        retry_after_ms,
                        attempt,
                        max_attempts = GAMMA_FETCH_MAX_ATTEMPTS,
                        retry_delay_ms = delay_ms,
                        error = %last_error,
                        "gamma_market_fetch_retry"
                    );
                    sleep(Duration::from_millis(delay_ms)).await;
                    continue;
                }
                break;
            }

            last_error = anyhow!("gamma request failed for {context} with status {status}");
            last_error_code = GammaFetchFailureKind::Connectivity.error_code();
            if status.is_server_error() && attempt < GAMMA_FETCH_MAX_ATTEMPTS {
                let fallback_delay_ms = gamma_retry_backoff_with_jitter_ms(
                    GAMMA_FETCH_RETRY_BASE_DELAY_MS,
                    attempt,
                    context,
                );
                let delay_ms = retry_after_ms.unwrap_or(fallback_delay_ms);
                warn!(
                    event_name = "gamma_market_fetch_retry",
                    gamma_context = %context,
                    error_code = last_error_code,
                    status_code = status.as_u16(),
                    retry_after_ms,
                    attempt,
                    max_attempts = GAMMA_FETCH_MAX_ATTEMPTS,
                    retry_delay_ms = delay_ms,
                    error = %last_error,
                    "gamma_market_fetch_retry"
                );
                sleep(Duration::from_millis(delay_ms)).await;
                continue;
            }
            break;
        }

        let payload_bytes = match response.bytes().await {
            Ok(payload) => payload,
            Err(err) => {
                last_error = anyhow!("failed reading gamma response for {context}: {err}");
                last_error_code = GammaFetchFailureKind::Read.error_code();
                if attempt < GAMMA_FETCH_MAX_ATTEMPTS {
                    let delay_ms = gamma_retry_backoff_with_jitter_ms(
                        GAMMA_FETCH_RETRY_BASE_DELAY_MS,
                        attempt,
                        context,
                    );
                    warn!(
                        event_name = "gamma_market_fetch_retry",
                        gamma_context = %context,
                        error_code = last_error_code,
                        status_code = Option::<u16>::None,
                        retry_after_ms = Option::<u64>::None,
                        attempt,
                        max_attempts = GAMMA_FETCH_MAX_ATTEMPTS,
                        retry_delay_ms = delay_ms,
                        error = %last_error,
                        "gamma_market_fetch_retry"
                    );
                    sleep(Duration::from_millis(delay_ms)).await;
                    continue;
                }
                break;
            }
        };

        match parse_gamma_market_records(&payload_bytes, context) {
            Ok(records) => return Ok(records),
            Err(err) => {
                last_error = err;
                last_error_code = GammaFetchFailureKind::Read.error_code();
                if attempt < GAMMA_FETCH_MAX_ATTEMPTS {
                    let delay_ms = gamma_retry_backoff_with_jitter_ms(
                        GAMMA_FETCH_RETRY_BASE_DELAY_MS,
                        attempt,
                        context,
                    );
                    warn!(
                        event_name = "gamma_market_fetch_retry",
                        gamma_context = %context,
                        error_code = last_error_code,
                        status_code = Option::<u16>::None,
                        retry_after_ms = Option::<u64>::None,
                        attempt,
                        max_attempts = GAMMA_FETCH_MAX_ATTEMPTS,
                        retry_delay_ms = delay_ms,
                        error = %last_error,
                        "gamma_market_fetch_retry"
                    );
                    sleep(Duration::from_millis(delay_ms)).await;
                    continue;
                }
                break;
            }
        }
    }

    Err(anyhow!(
        "gamma request failed for {context} after {} attempts: error_code={last_error_code}; {last_error}",
        GAMMA_FETCH_MAX_ATTEMPTS,
    ))
}

fn parse_query_limit(query: &[(&str, String)], default_limit: usize) -> usize {
    query
        .iter()
        .find(|(key, _)| *key == "limit")
        .and_then(|(_, value)| value.parse::<usize>().ok())
        .filter(|value| *value > 0)
        .unwrap_or(default_limit.max(1))
}

async fn fetch_gamma_market_records_paginated(
    client: &Client,
    base_query: &[(&str, String)],
    timeout_ms: u64,
    context: &str,
    max_pages: usize,
) -> Result<Vec<GammaMarketRecord>> {
    let page_limit = parse_query_limit(base_query, DEFAULT_SCAN_MARKET_LIMIT);
    let max_pages = max_pages.max(1);

    let mut all_records = Vec::new();
    let mut offset = 0usize;
    for _ in 0..max_pages {
        let mut query = base_query.to_vec();
        query.push(("offset", offset.to_string()));
        let page_context = format!("{context}:offset={offset}");
        let mut page_records =
            fetch_gamma_market_records(client, &query, timeout_ms, &page_context).await?;
        let page_len = page_records.len();
        if page_len == 0 {
            break;
        }

        offset = offset.saturating_add(page_len);
        all_records.append(&mut page_records);
        if page_len < page_limit {
            break;
        }
    }

    Ok(all_records)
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

fn record_contains_market_id(record: &GammaMarketRecord, market_id: &str) -> bool {
    parse_string_array_field(record.clob_token_ids.as_ref(), "clobTokenIds")
        .ok()
        .map(|ids| ids.iter().any(|id| id == market_id))
        .unwrap_or(false)
}

async fn resolve_closeout_end_ts_ms(market_ids: &[String]) -> Result<HashMap<String, i64>> {
    let client = Client::new();
    let mut unique_market_ids = Vec::new();
    let mut seen = HashSet::new();
    for market_id in market_ids {
        let trimmed = market_id.trim();
        if trimmed.is_empty() {
            continue;
        }
        if seen.insert(trimmed.to_string()) {
            unique_market_ids.push(trimmed.to_string());
        }
    }

    let mut closeout_end_ts_ms = HashMap::new();
    for market_id in unique_market_ids {
        let query = vec![
            ("limit", "5".to_string()),
            ("clob_token_ids", market_id.clone()),
        ];
        let context = format!("closeout-meta token_id={market_id}");
        let records = fetch_gamma_market_records(&client, &query, 10_000, &context).await?;
        let selected = records
            .iter()
            .find(|record| record_contains_market_id(record, &market_id))
            .ok_or_else(|| {
                anyhow!("no gamma market record matched clob_token_ids for token_id={market_id}")
            })?;
        let selected_slug = parse_optional_string_field(selected.slug.as_ref())
            .unwrap_or_else(|| "unknown".to_string());
        let selected_question = parse_optional_string_field(selected.question.as_ref())
            .unwrap_or_else(|| selected_slug.clone());
        if should_exclude_closeout_seed(selected, &selected_slug, &selected_question) {
            return Err(anyhow!(
                "closeout_prob_v1 excludes crypto/stock markets: token_id={market_id}, slug={selected_slug}, question={selected_question}"
            ));
        }

        let end_date = parse_optional_string_field(selected.end_date.as_ref())
            .ok_or_else(|| anyhow!("missing endDate for token_id={market_id}"))?;
        let end_ts_ms = parse_utc_timestamp_ms(&end_date).ok_or_else(|| {
            anyhow!("invalid endDate format for token_id={market_id}: {end_date}")
        })?;
        closeout_end_ts_ms.insert(market_id.clone(), end_ts_ms);

        info!(
            event_name = "closeout_market_metadata_resolved",
            token_id = %market_id,
            gamma_market_id = ?parse_optional_string_field(selected.id.as_ref()),
            end_date = %end_date,
            end_ts_ms,
            accepting_orders = ?parse_optional_bool_field(selected.accepting_orders.as_ref()),
            closed = ?parse_optional_bool_field(selected.closed.as_ref()),
            "closeout_market_metadata_resolved"
        );
    }

    Ok(closeout_end_ts_ms)
}

async fn build_strategy_build_options(cfg: &AppConfig) -> Result<StrategyBuildOptions> {
    let requires_closeout_metadata = cfg
        .strategies
        .iter()
        .any(|strategy_id| strategy_id.trim() == "closeout_prob_v1");
    if !requires_closeout_metadata {
        return Ok(StrategyBuildOptions::default());
    }

    if !matches!(cfg.source, MarketSource::Polymarket) {
        return Err(anyhow!("closeout_prob_v1 requires --source polymarket"));
    }

    if cfg.market_ids.len() < 2 {
        return Err(anyhow!("closeout_prob_v1 requires at least two market ids"));
    }

    let closeout_end_ts_ms = resolve_closeout_end_ts_ms(&cfg.market_ids).await?;
    Ok(StrategyBuildOptions { closeout_end_ts_ms })
}

fn detect_auto_scan_mode(strategies: &[String]) -> Result<AutoScanMode> {
    let has_complement_legacy = strategies
        .iter()
        .any(|strategy_id| strategy_id.trim() == "complement_arb_v1");
    let has_complement_mid = strategies
        .iter()
        .any(|strategy_id| strategy_id.trim() == "complement_arb_mid_v1");
    let has_complement_5m = strategies
        .iter()
        .any(|strategy_id| strategy_id.trim() == "complement_arb_5m_v1");
    let has_closeout = strategies
        .iter()
        .any(|strategy_id| strategy_id.trim() == "closeout_prob_v1");

    let auto_strategy_count = [
        has_complement_legacy,
        has_complement_mid,
        has_complement_5m,
        has_closeout,
    ]
    .into_iter()
    .filter(|enabled| *enabled)
    .count();
    if auto_strategy_count > 1 {
        return Err(anyhow!(
            "market-select-mode auto supports only one of complement_arb_v1, complement_arb_mid_v1, complement_arb_5m_v1, closeout_prob_v1"
        ));
    }
    if has_closeout {
        return Ok(AutoScanMode::CloseoutProb);
    }
    if has_complement_mid {
        return Ok(AutoScanMode::ComplementArbMid);
    }
    if has_complement_5m {
        return Ok(AutoScanMode::ComplementArb5m);
    }
    if has_complement_legacy {
        return Ok(AutoScanMode::ComplementArb);
    }

    Err(anyhow!(
        "market-select-mode auto requires strategy complement_arb_v1, complement_arb_mid_v1, complement_arb_5m_v1, or closeout_prob_v1"
    ))
}

fn detect_primary_complement_mode(strategies: &[String]) -> Option<AutoScanMode> {
    let has_complement_5m = strategies
        .iter()
        .any(|strategy_id| strategy_id.trim() == "complement_arb_5m_v1");
    if has_complement_5m {
        return Some(AutoScanMode::ComplementArb5m);
    }
    let has_complement_mid = strategies
        .iter()
        .any(|strategy_id| strategy_id.trim() == "complement_arb_mid_v1");
    if has_complement_mid {
        return Some(AutoScanMode::ComplementArbMid);
    }
    let has_complement_legacy = strategies
        .iter()
        .any(|strategy_id| strategy_id.trim() == "complement_arb_v1");
    if has_complement_legacy {
        return Some(AutoScanMode::ComplementArb);
    }
    None
}

fn short_cycle_scan_contract_interval_ms(mode: AutoScanMode) -> Option<u64> {
    match mode {
        AutoScanMode::ComplementArbMid => Some(SHORT_CYCLE_MID_BASELINE_INTERVAL_MS),
        AutoScanMode::ComplementArb5m => Some(SHORT_CYCLE_5M_BASELINE_INTERVAL_MS),
        _ => None,
    }
}

fn short_cycle_scan_timeout_ms(mode: AutoScanMode) -> Option<u64> {
    match mode {
        AutoScanMode::ComplementArbMid => Some(SHORT_CYCLE_MID_SCAN_TIMEOUT_MS),
        AutoScanMode::ComplementArb5m => Some(SHORT_CYCLE_5M_SCAN_TIMEOUT_MS),
        _ => None,
    }
}

fn scan_fetch_policy_for_mode(cfg: &AppConfig, mode: AutoScanMode) -> TopOfBookFetchPolicy {
    let default_timeout_ms = cfg.scan_request_timeout_ms.max(1);
    match mode {
        AutoScanMode::ComplementArbMid => TopOfBookFetchPolicy {
            timeout_ms: SHORT_CYCLE_MID_SCAN_TIMEOUT_MS,
            max_attempts: SHORT_CYCLE_MID_SCAN_MAX_ATTEMPTS,
            retry_base_delay_ms: 150,
        },
        AutoScanMode::ComplementArb5m => TopOfBookFetchPolicy {
            timeout_ms: SHORT_CYCLE_5M_SCAN_TIMEOUT_MS,
            max_attempts: SHORT_CYCLE_5M_SCAN_MAX_ATTEMPTS,
            retry_base_delay_ms: 120,
        },
        _ => TopOfBookFetchPolicy::with_defaults(default_timeout_ms),
    }
}

fn complement_monitor_settings_for_mode(
    mode: Option<AutoScanMode>,
    request_timeout_ms: u64,
) -> ComplementMonitorSettings {
    match mode {
        Some(AutoScanMode::ComplementArb5m) => ComplementMonitorSettings {
            scheduler_tick_ms: COMPLEMENT_MONITOR_SCHEDULER_TICK_MS,
            min_refresh_interval_ms: SHORT_CYCLE_5M_MONITOR_MIN_REFRESH_INTERVAL_MS,
            max_workers: COMPLEMENT_MONITOR_MAX_WORKERS,
            fetch_policy: TopOfBookFetchPolicy {
                timeout_ms: SHORT_CYCLE_5M_MONITOR_TIMEOUT_MS.min(request_timeout_ms.max(1)),
                max_attempts: SHORT_CYCLE_5M_MONITOR_MAX_ATTEMPTS,
                retry_base_delay_ms: 100,
            },
        },
        Some(AutoScanMode::ComplementArbMid) => ComplementMonitorSettings {
            scheduler_tick_ms: COMPLEMENT_MONITOR_SCHEDULER_TICK_MS,
            min_refresh_interval_ms: SHORT_CYCLE_MID_MONITOR_MIN_REFRESH_INTERVAL_MS,
            max_workers: COMPLEMENT_MONITOR_MAX_WORKERS,
            fetch_policy: TopOfBookFetchPolicy {
                timeout_ms: SHORT_CYCLE_MID_MONITOR_TIMEOUT_MS.min(request_timeout_ms.max(1)),
                max_attempts: SHORT_CYCLE_MID_MONITOR_MAX_ATTEMPTS,
                retry_base_delay_ms: 150,
            },
        },
        _ => ComplementMonitorSettings {
            scheduler_tick_ms: COMPLEMENT_MONITOR_SCHEDULER_TICK_MS,
            min_refresh_interval_ms: COMPLEMENT_MONITOR_MIN_REFRESH_INTERVAL_MS,
            max_workers: COMPLEMENT_MONITOR_MAX_WORKERS,
            fetch_policy: TopOfBookFetchPolicy::with_defaults(request_timeout_ms),
        },
    }
}

fn ingestion_recovery_profile_for_mode(mode: Option<AutoScanMode>) -> IngestionRecoveryProfile {
    match mode {
        Some(AutoScanMode::ComplementArb5m) => IngestionRecoveryProfile {
            reconnect_backoff_ms: SHORT_CYCLE_5M_RECONNECT_BACKOFF_BASE_MS,
            recovery_policy: RecoveryPolicy {
                connect_timeout_ms: SHORT_CYCLE_5M_RECOVERY_CONNECT_TIMEOUT_MS,
                snapshot_phase_timeout_ms: SHORT_CYCLE_5M_RECOVERY_SNAPSHOT_TIMEOUT_MS,
                reconnect_max_elapsed_ms: SHORT_CYCLE_5M_RECOVERY_MAX_ELAPSED_MS,
                reconnect_backoff_cap_ms: SHORT_CYCLE_5M_RECONNECT_BACKOFF_CAP_MS,
                stream_idle_timeout_ms: SHORT_CYCLE_5M_STREAM_IDLE_TIMEOUT_MS,
            },
        },
        Some(AutoScanMode::ComplementArbMid) => IngestionRecoveryProfile {
            reconnect_backoff_ms: SHORT_CYCLE_MID_RECONNECT_BACKOFF_BASE_MS,
            recovery_policy: RecoveryPolicy {
                connect_timeout_ms: SHORT_CYCLE_MID_RECOVERY_CONNECT_TIMEOUT_MS,
                snapshot_phase_timeout_ms: SHORT_CYCLE_MID_RECOVERY_SNAPSHOT_TIMEOUT_MS,
                reconnect_max_elapsed_ms: SHORT_CYCLE_MID_RECOVERY_MAX_ELAPSED_MS,
                reconnect_backoff_cap_ms: SHORT_CYCLE_MID_RECONNECT_BACKOFF_CAP_MS,
                stream_idle_timeout_ms: SHORT_CYCLE_MID_STREAM_IDLE_TIMEOUT_MS,
            },
        },
        _ => IngestionRecoveryProfile {
            reconnect_backoff_ms: 500,
            recovery_policy: RecoveryPolicy::default(),
        },
    }
}

fn apply_short_cycle_scan_contract(run_id: &str, cfg: &mut AppConfig, mode: AutoScanMode) {
    let Some(contract_interval_ms) = short_cycle_scan_contract_interval_ms(mode) else {
        return;
    };
    let Some(contract_timeout_ms) = short_cycle_scan_timeout_ms(mode) else {
        return;
    };

    let prev_interval_ms = cfg.scan_interval_ms;
    let prev_timeout_ms = cfg.scan_request_timeout_ms;
    let prev_adaptive_max_interval_ms = cfg.scan_adaptive_max_interval_ms;

    cfg.scan_interval_ms = contract_interval_ms;
    cfg.scan_request_timeout_ms = contract_timeout_ms;
    cfg.scan_adaptive_max_interval_ms = cfg.scan_adaptive_max_interval_ms.max(cfg.scan_interval_ms);

    let changed = prev_interval_ms != cfg.scan_interval_ms
        || prev_timeout_ms != cfg.scan_request_timeout_ms
        || prev_adaptive_max_interval_ms != cfg.scan_adaptive_max_interval_ms;
    if changed {
        info!(
            event_name = "scan_cadence_contract_applied",
            run_id = %run_id,
            auto_scan_mode = ?mode,
            previous_scan_interval_ms = prev_interval_ms,
            scan_interval_ms = cfg.scan_interval_ms,
            previous_scan_request_timeout_ms = prev_timeout_ms,
            scan_request_timeout_ms = cfg.scan_request_timeout_ms,
            previous_scan_adaptive_max_interval_ms = prev_adaptive_max_interval_ms,
            scan_adaptive_max_interval_ms = cfg.scan_adaptive_max_interval_ms,
            "scan_cadence_contract_applied"
        );
    }
}

fn closeout_probability_threshold() -> Decimal {
    Decimal::new(80, 2)
}

fn closeout_probability_entry_ceiling() -> Decimal {
    Decimal::new(98, 2)
}

fn build_market_scan_query(
    cfg: &AppConfig,
    mode: AutoScanMode,
    now_ms: i64,
) -> Result<(Vec<(&'static str, String)>, String)> {
    let mut query = vec![
        ("active", "true".to_string()),
        ("closed", "false".to_string()),
        ("limit", cfg.scan_market_limit.to_string()),
    ];

    match mode {
        AutoScanMode::ComplementArb => Ok((
            query,
            format!(
                "market-scan(active=true,closed=false,limit={})",
                cfg.scan_market_limit
            ),
        )),
        AutoScanMode::ComplementArbMid | AutoScanMode::ComplementArb5m => {
            let end_ms = now_ms
                .checked_add(SHORT_CYCLE_WINDOW_MS)
                .ok_or_else(|| anyhow!("short-cycle window overflow for scan query"))?;
            let start_iso = format_utc_timestamp_ms(now_ms)
                .ok_or_else(|| anyhow!("failed to format short-cycle scan start timestamp"))?;
            let end_iso = format_utc_timestamp_ms(end_ms)
                .ok_or_else(|| anyhow!("failed to format short-cycle scan end timestamp"))?;

            query.push(("acceptingOrders", "true".to_string()));
            query.push(("order", "endDate".to_string()));
            query.push(("end_date_min", start_iso.clone()));
            query.push(("end_date_max", end_iso.clone()));

            Ok((
                query,
                format!(
                    "market-scan(active=true,closed=false,acceptingOrders=true,order=endDate,end_date_min={start_iso},end_date_max={end_iso},limit={})",
                    cfg.scan_market_limit
                ),
            ))
        }
        AutoScanMode::CloseoutProb => {
            let end_ms = now_ms
                .checked_add(CLOSEOUT_WINDOW_MS)
                .ok_or_else(|| anyhow!("closeout window overflow for scan query"))?;
            let start_iso = format_utc_timestamp_ms(now_ms)
                .ok_or_else(|| anyhow!("failed to format closeout scan start timestamp"))?;
            let end_iso = format_utc_timestamp_ms(end_ms)
                .ok_or_else(|| anyhow!("failed to format closeout scan end timestamp"))?;

            query.push(("acceptingOrders", "true".to_string()));
            query.push(("order", "endDate".to_string()));
            query.push(("end_date_min", start_iso.clone()));
            query.push(("end_date_max", end_iso.clone()));

            Ok((
                query,
                format!(
                    "market-scan(active=true,closed=false,acceptingOrders=true,order=endDate,end_date_min={start_iso},end_date_max={end_iso},limit={})",
                    cfg.scan_market_limit
                ),
            ))
        }
    }
}

fn append_event_texts(value: Option<&Value>, out: &mut Vec<String>) {
    let Some(events) = value.and_then(Value::as_array) else {
        return;
    };
    for event in events {
        for key in ["slug", "title", "ticker", "description", "seriesSlug"] {
            if let Some(raw) = parse_optional_string_field(event.get(key)) {
                out.push(raw);
            }
        }
        let Some(series) = event.get("series").and_then(Value::as_array) else {
            continue;
        };
        for item in series {
            for key in ["slug", "title", "ticker"] {
                if let Some(raw) = parse_optional_string_field(item.get(key)) {
                    out.push(raw);
                }
            }
        }
    }
}

fn normalize_market_recurrence(raw: &str) -> String {
    let normalized = raw.trim().to_ascii_lowercase();
    match normalized.as_str() {
        "1h" | "60m" => "hourly".to_string(),
        _ => normalized,
    }
}

fn parse_market_recurrence(record: &GammaMarketRecord) -> Option<String> {
    let events = record.events.as_ref()?.as_array()?;
    for event in events {
        if let Some(recurrence) = parse_optional_string_field(event.get("recurrence")) {
            return Some(normalize_market_recurrence(&recurrence));
        }
        let Some(series) = event.get("series").and_then(Value::as_array) else {
            continue;
        };
        for item in series {
            if let Some(recurrence) = parse_optional_string_field(item.get("recurrence")) {
                return Some(normalize_market_recurrence(&recurrence));
            }
        }
    }
    None
}

fn infer_market_recurrence(slug: &str, question: &str) -> Option<String> {
    let text = format!(
        "{} {}",
        slug.trim().to_ascii_lowercase(),
        question.trim().to_ascii_lowercase()
    );
    if text.contains("5m") || text.contains("5-minute") || text.contains("5 minute") {
        return Some("5m".to_string());
    }
    if text.contains("15m") || text.contains("15-minute") || text.contains("15 minute") {
        return Some("15m".to_string());
    }
    if text.contains("hourly")
        || text.contains("1h")
        || text.contains("1-hour")
        || text.contains("1 hour")
    {
        return Some("hourly".to_string());
    }
    None
}

fn recurrence_matches_mode(mode: AutoScanMode, recurrence: Option<&str>) -> bool {
    match mode {
        AutoScanMode::ComplementArb => true,
        AutoScanMode::ComplementArbMid => {
            matches!(recurrence, Some("15m") | Some("hourly"))
        }
        AutoScanMode::ComplementArb5m => matches!(recurrence, Some("5m")),
        AutoScanMode::CloseoutProb => true,
    }
}

fn scan_text_tokens(text: &str) -> HashSet<String> {
    let normalized: String = text
        .chars()
        .map(|ch| {
            if ch.is_ascii_alphanumeric() {
                ch.to_ascii_lowercase()
            } else {
                ' '
            }
        })
        .collect();
    normalized
        .split_whitespace()
        .filter(|token| !token.is_empty())
        .map(ToString::to_string)
        .collect()
}

fn should_exclude_closeout_seed(record: &GammaMarketRecord, slug: &str, question: &str) -> bool {
    let mut parts = vec![slug.to_string(), question.to_string()];
    if let Some(description) = parse_optional_string_field(record.description.as_ref()) {
        parts.push(description);
    }
    append_event_texts(record.events.as_ref(), &mut parts);

    let full_text = parts
        .iter()
        .map(|part| part.to_ascii_lowercase())
        .collect::<Vec<String>>()
        .join(" ");
    let tokens = scan_text_tokens(&full_text);

    let crypto_token_match = [
        "crypto",
        "cryptocurrency",
        "bitcoin",
        "btc",
        "ethereum",
        "eth",
        "solana",
        "sol",
        "dogecoin",
        "doge",
        "xrp",
        "litecoin",
        "ltc",
        "cardano",
        "ada",
        "binance",
        "bnb",
        "airdrop",
        "altcoin",
        "memecoin",
        "defi",
    ]
    .iter()
    .any(|keyword| tokens.contains(*keyword));
    if crypto_token_match || full_text.contains("btcusdt") || full_text.contains("ethusdt") {
        return true;
    }

    let stock_token_match = [
        "stock", "stocks", "equity", "equities", "nasdaq", "nyse", "sp500", "dow", "nikkei",
        "ftse", "russell", "aapl", "tsla", "nvda", "msft", "amzn", "meta", "goog", "spy", "qqq",
    ]
    .iter()
    .any(|keyword| tokens.contains(*keyword));
    if stock_token_match
        || full_text.contains("s&p")
        || full_text.contains("dow jones")
        || full_text.contains("share price")
    {
        return true;
    }

    false
}

fn parse_scan_seed(record: &GammaMarketRecord, mode: AutoScanMode) -> Option<ScanSeed> {
    let accepting_orders =
        parse_optional_bool_field(record.accepting_orders.as_ref()).unwrap_or(true);
    if !accepting_orders {
        return None;
    }
    let is_closed = parse_optional_bool_field(record.closed.as_ref()).unwrap_or(false);
    if is_closed {
        return None;
    }

    let slug = parse_optional_string_field(record.slug.as_ref())?;
    let slug = slug.trim();
    if slug.is_empty() {
        return None;
    }
    let question =
        parse_optional_string_field(record.question.as_ref()).unwrap_or_else(|| slug.to_string());
    if matches!(mode, AutoScanMode::CloseoutProb)
        && should_exclude_closeout_seed(record, slug, &question)
    {
        return None;
    }
    let recurrence =
        parse_market_recurrence(record).or_else(|| infer_market_recurrence(slug, &question));
    if !recurrence_matches_mode(mode, recurrence.as_deref()) {
        return None;
    }

    let token_ids =
        parse_string_array_field(record.clob_token_ids.as_ref(), "clobTokenIds").ok()?;
    let mut seen = HashSet::new();
    let mut unique_tokens: Vec<String> = Vec::with_capacity(2);
    for token_id in token_ids {
        if !seen.insert(token_id.clone()) {
            continue;
        }
        unique_tokens.push(token_id);
        if unique_tokens.len() == 2 {
            break;
        }
    }
    if unique_tokens.len() < 2 {
        return None;
    }
    let outcomes =
        parse_string_array_field(record.outcomes.as_ref(), "outcomes").unwrap_or_default();
    let outcome_leg_a = outcomes
        .first()
        .and_then(|value| normalize_option_label(value));
    let outcome_leg_b = outcomes
        .get(1)
        .and_then(|value| normalize_option_label(value));

    let volume_24h = match record.volume_24h.as_ref() {
        Some(Value::String(raw)) => raw.parse::<f64>().unwrap_or(0.0),
        Some(Value::Number(raw)) => raw.as_f64().unwrap_or(0.0),
        _ => 0.0,
    };

    Some(ScanSeed {
        slug: slug.to_string(),
        question,
        volume_24h,
        token_leg_a: unique_tokens[0].clone(),
        token_leg_b: unique_tokens[1].clone(),
        outcome_leg_a,
        outcome_leg_b,
        end_ts_ms: parse_optional_string_field(record.end_date.as_ref())
            .and_then(|raw| parse_utc_timestamp_ms(&raw)),
    })
}

fn edge_bps_from_implied_cost(implied_cost: Decimal) -> i64 {
    let edge = ((Decimal::ONE - implied_cost) * Decimal::new(10_000, 0)).round_dp(0);
    edge.to_string().parse::<i64>().unwrap_or(0)
}

fn collect_unique_scan_tokens(seeds: &[ScanSeed]) -> (Vec<String>, usize) {
    let mut unique_tokens = Vec::new();
    let mut seen_tokens = HashSet::new();
    for seed in seeds {
        if seen_tokens.insert(seed.token_leg_a.clone()) {
            unique_tokens.push(seed.token_leg_a.clone());
        }
        if seen_tokens.insert(seed.token_leg_b.clone()) {
            unique_tokens.push(seed.token_leg_b.clone());
        }
    }
    let reused_token_lookups = seeds
        .len()
        .saturating_mul(2)
        .saturating_sub(unique_tokens.len());
    (unique_tokens, reused_token_lookups)
}

fn evaluate_scan_seed(
    seed: &ScanSeed,
    leg_a_book: &TopOfBook,
    leg_b_book: &TopOfBook,
    cfg: &AppConfig,
    mode: AutoScanMode,
    now_ms: i64,
) -> Option<ComplementScanCandidate> {
    let ask_leg_a = leg_a_book.best_ask;
    let ask_leg_b = leg_b_book.best_ask;
    let (implied_cost, edge_bps, dominant_token_id, dominant_prob, time_to_end_ms) = match mode {
        AutoScanMode::ComplementArb
        | AutoScanMode::ComplementArbMid
        | AutoScanMode::ComplementArb5m => {
            let implied_cost = ask_leg_a + ask_leg_b;
            let edge_bps = edge_bps_from_implied_cost(implied_cost);
            (implied_cost, edge_bps, None, None, None)
        }
        AutoScanMode::CloseoutProb => {
            let end_ts_ms = seed.end_ts_ms?;
            let time_to_end_ms = end_ts_ms - now_ms;
            if time_to_end_ms <= 0 || time_to_end_ms > CLOSEOUT_WINDOW_MS {
                return None;
            }

            let mid_leg_a = (leg_a_book.best_bid + leg_a_book.best_ask) / Decimal::new(2, 0);
            let mid_leg_b = (leg_b_book.best_bid + leg_b_book.best_ask) / Decimal::new(2, 0);
            let denominator = mid_leg_a + mid_leg_b;
            if denominator <= Decimal::ZERO {
                return None;
            }

            let prob_leg_a = mid_leg_a / denominator;
            let prob_leg_b = mid_leg_b / denominator;
            let (dominant_token_id, dominant_prob, dominant_ask) = if prob_leg_a >= prob_leg_b {
                (seed.token_leg_a.clone(), prob_leg_a, ask_leg_a)
            } else {
                (seed.token_leg_b.clone(), prob_leg_b, ask_leg_b)
            };

            if dominant_prob < closeout_probability_threshold()
                || dominant_prob >= closeout_probability_entry_ceiling()
            {
                return None;
            }

            let fee_rate = Decimal::from(cfg.fee_bps) / Decimal::new(10_000, 0);
            let implied_cost = dominant_ask * (Decimal::ONE + fee_rate);
            let edge_bps = edge_bps_from_implied_cost(implied_cost);
            (
                implied_cost,
                edge_bps,
                Some(dominant_token_id),
                Some(dominant_prob),
                Some(time_to_end_ms),
            )
        }
    };

    Some(ComplementScanCandidate {
        slug: seed.slug.clone(),
        question: seed.question.clone(),
        volume_24h: seed.volume_24h,
        token_leg_a: seed.token_leg_a.clone(),
        token_leg_b: seed.token_leg_b.clone(),
        outcome_leg_a: seed.outcome_leg_a.clone(),
        outcome_leg_b: seed.outcome_leg_b.clone(),
        ask_leg_a,
        ask_leg_b,
        implied_cost,
        edge_bps,
        dominant_token_id,
        dominant_prob,
        time_to_end_ms,
    })
}

async fn scan_candidates(
    cfg: &AppConfig,
    mode: AutoScanMode,
    request_budget: RequestBudgetGovernor,
    worker_limit: usize,
) -> Result<ScanCandidatesResult> {
    let cycle_started = std::time::Instant::now();
    let client = Client::new();
    let gamma_timeout_ms = (cfg.scan_request_timeout_ms.saturating_mul(4)).max(10_000);
    let book_fetch_policy = scan_fetch_policy_for_mode(cfg, mode);
    let now_ms = domain::now_ms();
    let (query, query_context) = build_market_scan_query(cfg, mode, now_ms)?;
    let records = if matches!(mode, AutoScanMode::CloseoutProb) || mode.is_short_cycle_complement()
    {
        fetch_gamma_market_records_paginated(
            &client,
            &query,
            gamma_timeout_ms,
            &query_context,
            CLOSEOUT_SCAN_MAX_PAGES,
        )
        .await?
    } else {
        fetch_gamma_market_records(&client, &query, gamma_timeout_ms, &query_context).await?
    };

    let mut seeds: Vec<ScanSeed> = records
        .iter()
        .filter_map(|record| parse_scan_seed(record, mode))
        .collect();
    if matches!(mode, AutoScanMode::CloseoutProb) {
        seeds.retain(|seed| {
            let Some(end_ts_ms) = seed.end_ts_ms else {
                return false;
            };
            let time_to_end_ms = end_ts_ms - now_ms;
            time_to_end_ms > 0 && time_to_end_ms <= CLOSEOUT_WINDOW_MS
        });
    }

    let mut seen_pairs: HashSet<(String, String)> = HashSet::new();
    seeds.retain(|seed| seen_pairs.insert((seed.token_leg_a.clone(), seed.token_leg_b.clone())));
    seeds.sort_by(|a, b| b.volume_24h.total_cmp(&a.volume_24h));
    if mode.is_complement() {
        seeds.truncate(cfg.scan_top_volume);
    }

    let scanned_markets = seeds.len();
    if scanned_markets == 0 {
        return Ok(ScanCandidatesResult {
            snapshot: ComplementScanSnapshot {
                ts_ms: domain::now_ms(),
                scanned_markets: 0,
                candidates: Vec::new(),
            },
            stats: ScanCycleStats::default(),
        });
    }

    let (unique_tokens, reused_token_lookups) = collect_unique_scan_tokens(&seeds);
    let unique_token_fetches = unique_tokens.len();

    let effective_worker_limit = worker_limit.max(1).min(unique_token_fetches.max(1));
    let mut books_by_token: HashMap<String, TopOfBook> = HashMap::new();
    let mut token_join_set = JoinSet::new();
    let mut token_iter = unique_tokens.into_iter();
    let mut in_flight = 0usize;
    let mut token_fetch_failures = 0usize;
    let mut rate_limit_failures = 0usize;
    let mut timeout_failures = 0usize;
    let mut token_failure_examples = Vec::new();
    let mut join_failures = 0usize;
    let mut join_failure_examples = Vec::new();
    let mut request_metrics = RequestHealthMetrics::default();

    while in_flight < effective_worker_limit {
        let Some(token_id) = token_iter.next() else {
            break;
        };
        let client_for_task = client.clone();
        let rest_url = cfg.market_rest_url.clone();
        let fetch_policy = book_fetch_policy;
        let request_budget_for_task = request_budget.clone();
        token_join_set.spawn(async move {
            let outcome = fetch_polymarket_top_of_book_with_policy_and_telemetry(
                &client_for_task,
                &rest_url,
                &token_id,
                fetch_policy,
                Some(&request_budget_for_task),
            )
            .await;
            (token_id, outcome)
        });
        in_flight += 1;
    }

    while in_flight > 0 {
        let joined = token_join_set
            .join_next()
            .await
            .ok_or_else(|| anyhow!("scan token worker set unexpectedly empty"))?;
        in_flight -= 1;
        match joined {
            Ok((token_id, outcome)) => {
                merge_top_of_book_fetch_telemetry(&mut request_metrics, outcome.telemetry);
                match outcome.result {
                    Ok(Some(book)) => {
                        books_by_token.insert(token_id, book);
                    }
                    Ok(None) => {}
                    Err(err) => {
                        token_fetch_failures = token_fetch_failures.saturating_add(1);
                        let error_text = err.to_string();
                        if scan_error_is_rate_limit(&error_text) {
                            rate_limit_failures = rate_limit_failures.saturating_add(1);
                        }
                        if scan_error_is_timeout(&error_text) {
                            timeout_failures = timeout_failures.saturating_add(1);
                        }
                        if token_failure_examples.len() < 3 {
                            token_failure_examples.push(format!("{token_id}: {error_text}"));
                        }
                    }
                }
            }
            Err(err) => {
                join_failures = join_failures.saturating_add(1);
                if join_failure_examples.len() < 3 {
                    join_failure_examples.push(err.to_string());
                }
            }
        }

        while in_flight < effective_worker_limit {
            let Some(token_id) = token_iter.next() else {
                break;
            };
            let client_for_task = client.clone();
            let rest_url = cfg.market_rest_url.clone();
            let fetch_policy = book_fetch_policy;
            let request_budget_for_task = request_budget.clone();
            token_join_set.spawn(async move {
                let outcome = fetch_polymarket_top_of_book_with_policy_and_telemetry(
                    &client_for_task,
                    &rest_url,
                    &token_id,
                    fetch_policy,
                    Some(&request_budget_for_task),
                )
                .await;
                (token_id, outcome)
            });
            in_flight += 1;
        }
    }

    if token_fetch_failures > 0 {
        let request_health = compute_request_health_metrics(
            unique_token_fetches,
            request_metrics.request_attempts_total,
            request_metrics.retry_attempts_total,
            request_metrics.rate_limit_attempts_total,
            request_metrics.budget_denied_total,
            request_metrics.budget_wait_ms_total,
        );
        warn!(
            event_name = "candidate_scan_book_fetch_failed",
            auto_scan_mode = ?mode,
            scanned_markets,
            unique_token_fetches,
            failed_count = token_fetch_failures,
            rate_limit_failures,
            timeout_failures,
            failure_examples = ?token_failure_examples,
            worker_limit = effective_worker_limit,
            request_attempts_total = request_health.request_attempts_total,
            retry_attempts_total = request_health.retry_attempts_total,
            retry_amplification = request_health.retry_amplification,
            rate_limit_attempts_total = request_health.rate_limit_attempts_total,
            rate_limit_ratio = request_health.rate_limit_ratio,
            budget_denied_total = request_health.budget_denied_total,
            budget_denied_ratio = request_health.budget_denied_ratio,
            budget_wait_ms_total = request_health.budget_wait_ms_total,
            "candidate_scan_book_fetch_failed_summary"
        );
    }
    if join_failures > 0 {
        warn!(
            event_name = "candidate_scan_worker_join_failed",
            auto_scan_mode = ?mode,
            join_failed_count = join_failures,
            failure_examples = ?join_failure_examples,
            "candidate_scan_worker_join_failed_summary"
        );
    }

    debug!(
        event_name = "candidate_scan_book_cache_stats",
        auto_scan_mode = ?mode,
        scanned_markets,
        unique_token_fetches,
        reused_token_lookups,
        "candidate_scan_book_cache_stats"
    );

    let mut candidates = Vec::new();
    for seed in &seeds {
        let Some(leg_a_book) = books_by_token.get(&seed.token_leg_a) else {
            continue;
        };
        let Some(leg_b_book) = books_by_token.get(&seed.token_leg_b) else {
            continue;
        };
        if let Some(candidate) = evaluate_scan_seed(seed, leg_a_book, leg_b_book, cfg, mode, now_ms)
        {
            candidates.push(candidate);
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

    let request_health = compute_request_health_metrics(
        unique_token_fetches,
        request_metrics.request_attempts_total,
        request_metrics.retry_attempts_total,
        request_metrics.rate_limit_attempts_total,
        request_metrics.budget_denied_total,
        request_metrics.budget_wait_ms_total,
    );
    let scan_cycle_latency_ms = cycle_started.elapsed().as_millis() as u64;

    let stats = ScanCycleStats {
        scanned_markets,
        unique_token_fetches,
        reused_token_lookups,
        candidate_count: candidates.len(),
        token_fetch_failures,
        rate_limit_failures,
        timeout_failures,
        join_failures,
        request_attempts_total: request_health.request_attempts_total,
        retry_attempts_total: request_health.retry_attempts_total,
        rate_limit_attempts_total: request_health.rate_limit_attempts_total,
        budget_denied_total: request_health.budget_denied_total,
        budget_wait_ms_total: request_health.budget_wait_ms_total,
        scan_cycle_latency_ms,
        retry_amplification: request_health.retry_amplification,
        rate_limit_ratio: request_health.rate_limit_ratio,
        budget_denied_ratio: request_health.budget_denied_ratio,
    };

    info!(
        event_name = "candidate_scan_cycle_completed",
        auto_scan_mode = ?mode,
        scanned_markets = stats.scanned_markets,
        candidate_count = stats.candidate_count,
        unique_token_fetches = stats.unique_token_fetches,
        reused_token_lookups = stats.reused_token_lookups,
        token_fetch_failures = stats.token_fetch_failures,
        rate_limit_failures = stats.rate_limit_failures,
        timeout_failures = stats.timeout_failures,
        join_failures = stats.join_failures,
        effective_scan_max_workers = effective_worker_limit,
        request_attempts_total = stats.request_attempts_total,
        retry_attempts_total = stats.retry_attempts_total,
        retry_amplification = stats.retry_amplification,
        rate_limit_attempts_total = stats.rate_limit_attempts_total,
        rate_limit_ratio = stats.rate_limit_ratio,
        budget_denied_total = stats.budget_denied_total,
        budget_denied_ratio = stats.budget_denied_ratio,
        budget_wait_ms_total = stats.budget_wait_ms_total,
        scan_cycle_latency_ms = stats.scan_cycle_latency_ms,
        "candidate_scan_cycle_completed"
    );

    Ok(ScanCandidatesResult {
        snapshot: ComplementScanSnapshot {
            ts_ms: domain::now_ms(),
            scanned_markets,
            candidates,
        },
        stats,
    })
}

async fn bootstrap_auto_candidate(
    run_id: &str,
    cfg: &AppConfig,
    mode: AutoScanMode,
    request_budget: RequestBudgetGovernor,
) -> Result<ComplementScanCandidate> {
    let mut adaptive_scan_state = AdaptiveScanState::new(cfg, mode);
    loop {
        let scan_profile = adaptive_scan_state.profile();
        match scan_candidates(
            cfg,
            mode,
            request_budget.clone(),
            scan_profile.effective_workers,
        )
        .await
        {
            Ok(scan_result) => {
                adaptive_scan_state.register_success(run_id, &scan_result.stats);
                let next_profile = adaptive_scan_state.profile();
                let snapshot = scan_result.snapshot;
                if let Some(best) = snapshot.candidates.first() {
                    return Ok(best.clone());
                }

                warn!(
                    event_name = "candidate_pool_bootstrap_empty",
                    run_id = %run_id,
                    auto_scan_mode = ?mode,
                    scanned_markets = snapshot.scanned_markets,
                    retry_after_ms = next_profile.effective_interval_ms,
                    effective_scan_max_workers = next_profile.effective_workers,
                    pressure_level = next_profile.pressure_level,
                    "candidate_pool_bootstrap_empty"
                );
            }
            Err(err) => {
                let error_text = err.to_string();
                adaptive_scan_state.register_failure(run_id, &error_text);
                let next_profile = adaptive_scan_state.profile();
                warn!(
                    event_name = "candidate_pool_bootstrap_failed",
                    run_id = %run_id,
                    auto_scan_mode = ?mode,
                    error = %err,
                    retry_after_ms = next_profile.effective_interval_ms,
                    effective_scan_max_workers = next_profile.effective_workers,
                    pressure_level = next_profile.pressure_level,
                    "candidate_pool_bootstrap_failed"
                );
            }
        }

        sleep(Duration::from_millis(
            adaptive_scan_state.profile().effective_interval_ms,
        ))
        .await;
    }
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
    env: CandidateApplyEnv<'_>,
    cfg: &mut AppConfig,
    snapshot: ComplementScanSnapshot,
    active_selection: &mut ActiveMarketSelection,
    ingestion: &mut IngestionRuntime,
    strategy: &mut StrategyEngine,
    market_state: &mut MarketStateStore,
) -> Result<Option<AppliedCandidateUpdate>> {
    let run_id = env.run_id;
    let top_slug = snapshot
        .candidates
        .first()
        .map(|candidate| candidate.slug.as_str())
        .unwrap_or("none");
    let top_edge_bps = snapshot
        .candidates
        .first()
        .map(|candidate| candidate.edge_bps);
    let top_dominant_token_id = snapshot
        .candidates
        .first()
        .and_then(|candidate| candidate.dominant_token_id.clone());
    let top_dominant_prob = snapshot
        .candidates
        .first()
        .and_then(|candidate| candidate.dominant_prob)
        .map(|value| value.round_dp(6));
    let top_time_to_end_ms = snapshot
        .candidates
        .first()
        .and_then(|candidate| candidate.time_to_end_ms);

    info!(
        event_name = "candidate_pool_updated",
        run_id = %run_id,
        scanned_markets = snapshot.scanned_markets,
        candidate_count = snapshot.candidates.len(),
        top_slug = %top_slug,
        top_edge_bps = ?top_edge_bps,
        top_dominant_token_id = ?top_dominant_token_id,
        top_dominant_prob = ?top_dominant_prob,
        top_time_to_end_ms = ?top_time_to_end_ms,
        ts_ms = snapshot.ts_ms,
        "candidate_pool_updated"
    );

    let Some(best) = snapshot.candidates.first() else {
        return Ok(None);
    };
    if !should_switch_candidate(active_selection, best, cfg.scan_switch_min_improvement_bps) {
        return Ok(None);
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
        to_dominant_token_id = ?best.dominant_token_id,
        to_dominant_prob = ?best.dominant_prob.map(|value| value.round_dp(6)),
        to_time_to_end_ms = ?best.time_to_end_ms,
        "candidate_pool_switch_triggered"
    );

    let mut next_cfg = cfg.clone();
    next_cfg.market_ids = vec![best.token_leg_a.clone(), best.token_leg_b.clone()];
    next_cfg.market_slug = Some(best.slug.clone());

    let mut next_ingestion = build_runtime(run_id, &next_cfg, env.book_request_budget);
    let connect_latency_ms =
        match connect_ingestion_with_timeout(run_id, "candidate_pool_switch", &mut next_ingestion)
            .await
        {
            Ok(value) => value,
            Err(err) => {
                warn!(
                    event_name = "candidate_pool_switch_connect_failed",
                    run_id = %run_id,
                    to_market_ids = ?next_cfg.market_ids,
                    to_slug = ?next_cfg.market_slug,
                    error = %err,
                    "candidate_pool_switch_connect_failed"
                );
                return Ok(None);
            }
        };
    info!(
        event_name = "candidate_pool_switch_connect_succeeded",
        run_id = %run_id,
        to_market_ids = ?next_cfg.market_ids,
        to_slug = ?next_cfg.market_slug,
        connect_latency_ms,
        "candidate_pool_switch_connect_succeeded"
    );

    let strategy_build_options = match build_strategy_build_options(&next_cfg).await {
        Ok(options) => options,
        Err(err) => {
            warn!(
                event_name = "candidate_pool_switch_strategy_build_failed",
                run_id = %run_id,
                to_market_ids = ?next_cfg.market_ids,
                to_slug = ?next_cfg.market_slug,
                error = %err,
                "candidate_pool_switch_strategy_build_failed"
            );
            let _ = next_ingestion.shutdown(2_000).await;
            return Ok(None);
        }
    };
    let next_strategy = match StrategyEngine::from_builtin_ids(
        &next_cfg.strategies,
        next_cfg.min_edge_bps,
        next_cfg.fee_bps,
        &next_cfg.market_ids,
        &strategy_build_options,
    ) {
        Ok(value) => value,
        Err(err) => {
            warn!(
                event_name = "candidate_pool_switch_strategy_init_failed",
                run_id = %run_id,
                to_market_ids = ?next_cfg.market_ids,
                to_slug = ?next_cfg.market_slug,
                error = %err,
                "candidate_pool_switch_strategy_init_failed"
            );
            let _ = next_ingestion.shutdown(2_000).await;
            return Ok(None);
        }
    };

    if let Err(err) = ingestion.shutdown(2_000).await {
        warn!(
            event_name = "candidate_pool_switch_old_ingestion_shutdown_failed",
            run_id = %run_id,
            error = %err,
            "candidate_pool_switch_old_ingestion_shutdown_failed"
        );
    }
    *cfg = next_cfg;
    *ingestion = next_ingestion;
    *strategy = next_strategy;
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

    Ok(Some(AppliedCandidateUpdate {
        candidate: best.clone(),
        market_end_ts_ms: strategy_build_options.closeout_end_ts_ms.clone(),
    }))
}

fn spawn_candidate_scanner(
    run_id: String,
    cfg: AppConfig,
    mode: AutoScanMode,
    request_budget: RequestBudgetGovernor,
) -> CandidateScannerRuntime {
    let (tx, rx) = mpsc::channel(4);
    let (control_tx, mut control_rx) = mpsc::channel(2);
    let join_handle = tokio::spawn(async move {
        let mut adaptive_scan_state = AdaptiveScanState::new(&cfg, mode);
        let now_ms = domain::now_ms();
        let initial_profile = adaptive_scan_state.profile();
        let mut baseline_due_ts_ms =
            saturating_add_ms(now_ms, initial_profile.effective_interval_ms);
        let mut boundary_scan_state = BoundaryScanState::new(mode, now_ms);
        info!(
            event_name = "candidate_pool_scanner_started",
            run_id = %run_id,
            auto_scan_mode = ?mode,
            base_scan_interval_ms = cfg.scan_interval_ms,
            base_scan_max_workers = scan_base_worker_limit(&cfg, mode),
            scan_adaptive_max_interval_ms = cfg.scan_adaptive_max_interval_ms,
            effective_scan_interval_ms = initial_profile.effective_interval_ms,
            effective_scan_max_workers = initial_profile.effective_workers,
            boundary_plan_enabled = boundary_scan_state.is_some(),
            "candidate_pool_scanner_started"
        );
        loop {
            let now_ms = domain::now_ms();
            let wake_deadline_ms =
                next_scan_wake_deadline_ms(baseline_due_ts_ms, boundary_scan_state.as_ref());
            let wait_ms = wake_deadline_ms.saturating_sub(now_ms).max(0) as u64;
            tokio::select! {
                maybe_control = control_rx.recv() => {
                    match maybe_control {
                        Some(BackgroundTaskControl::Shutdown) => {
                            info!(
                                event_name = "candidate_pool_scanner_shutdown_requested",
                                run_id = %run_id,
                                auto_scan_mode = ?mode,
                                "candidate_pool_scanner_shutdown_requested"
                            );
                            break;
                        }
                        None => {
                            info!(
                                event_name = "candidate_pool_scanner_shutdown_channel_closed",
                                run_id = %run_id,
                                auto_scan_mode = ?mode,
                                "candidate_pool_scanner_shutdown_channel_closed"
                            );
                            break;
                        }
                    }
                }
                _ = sleep(Duration::from_millis(wait_ms)) => {
                    let trigger_now_ms = domain::now_ms();
                    let Some(trigger) = next_scan_trigger_due(
                        trigger_now_ms,
                        baseline_due_ts_ms,
                        boundary_scan_state.as_ref(),
                    ) else {
                        continue;
                    };
                    let scan_profile = adaptive_scan_state.profile();
                    debug!(
                        event_name = "candidate_scan_triggered",
                        run_id = %run_id,
                        auto_scan_mode = ?mode,
                        trigger = trigger.kind.as_str(),
                        boundary_ts_ms = ?trigger.boundary_ts_ms,
                        boundary_offset_ms = ?trigger.offset_ms,
                        effective_scan_interval_ms = scan_profile.effective_interval_ms,
                        effective_scan_max_workers = scan_profile.effective_workers,
                        pressure_level = scan_profile.pressure_level,
                        "candidate_scan_triggered"
                    );
                    match scan_candidates(&cfg, mode, request_budget.clone(), scan_profile.effective_workers).await {
                        Ok(scan_result) => {
                            adaptive_scan_state.register_success(&run_id, &scan_result.stats);
                            let next_profile = adaptive_scan_state.profile();
                            if matches!(trigger.kind, ScanTriggerKind::Baseline) {
                                baseline_due_ts_ms =
                                    saturating_add_ms(domain::now_ms(), next_profile.effective_interval_ms);
                            }
                            if let Some(state) = boundary_scan_state.as_mut() {
                                state.mark_trigger_result(trigger.kind, true, domain::now_ms());
                            }
                            if tx.send(scan_result.snapshot).await.is_err() {
                                break;
                            }
                        }
                        Err(err) => {
                            let error_text = err.to_string();
                            adaptive_scan_state.register_failure(&run_id, &error_text);
                            let next_profile = adaptive_scan_state.profile();
                            if matches!(trigger.kind, ScanTriggerKind::Baseline) {
                                baseline_due_ts_ms =
                                    saturating_add_ms(domain::now_ms(), next_profile.effective_interval_ms);
                            }
                            if let Some(state) = boundary_scan_state.as_mut() {
                                state.mark_trigger_result(trigger.kind, false, domain::now_ms());
                            }
                            warn!(
                                event_name = "candidate_pool_scan_failed",
                                run_id = %run_id,
                                auto_scan_mode = ?mode,
                                trigger = trigger.kind.as_str(),
                                boundary_ts_ms = ?trigger.boundary_ts_ms,
                                boundary_offset_ms = ?trigger.offset_ms,
                                pressure_level = next_profile.pressure_level,
                                effective_scan_max_workers = next_profile.effective_workers,
                                retry_after_ms = next_profile.effective_interval_ms,
                                error = %err,
                                "candidate_pool_scan_failed"
                            );
                        }
                    }
                }
            }
        }

        info!(
            event_name = "candidate_pool_scanner_stopped",
            run_id = %run_id,
            auto_scan_mode = ?mode,
            "candidate_pool_scanner_stopped"
        );
    });

    CandidateScannerRuntime {
        updates_rx: rx,
        control_tx,
        join_handle,
    }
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
            "--risk-initial-capital" => {
                let value = args
                    .next()
                    .ok_or_else(|| anyhow!("--risk-initial-capital requires a value"))?;
                cfg.risk_initial_capital = value.parse::<Decimal>()?;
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
            "--risk-market-reentry-lock-ms" => {
                let value = args
                    .next()
                    .ok_or_else(|| anyhow!("--risk-market-reentry-lock-ms requires a value"))?;
                cfg.risk_market_reentry_lock_ms = value.parse::<u64>()?;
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
            "--scan-adaptive-max-interval-ms" => {
                let value = args
                    .next()
                    .ok_or_else(|| anyhow!("--scan-adaptive-max-interval-ms requires a value"))?;
                cfg.scan_adaptive_max_interval_ms = value.parse::<u64>()?;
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
            "--book-request-budget-rps" => {
                let value = args
                    .next()
                    .ok_or_else(|| anyhow!("--book-request-budget-rps requires a value"))?;
                cfg.book_request_budget_rps = value.parse::<usize>()?;
            }
            "--book-request-budget-burst" => {
                let value = args
                    .next()
                    .ok_or_else(|| anyhow!("--book-request-budget-burst requires a value"))?;
                cfg.book_request_budget_burst = value.parse::<usize>()?;
            }
            "--complement-exit-target-sum" => {
                let value = args
                    .next()
                    .ok_or_else(|| anyhow!("--complement-exit-target-sum requires a value"))?;
                cfg.complement_exit_target_sum = value.parse::<Decimal>()?;
            }
            "--complement-exit-max-hold-ms" => {
                let value = args
                    .next()
                    .ok_or_else(|| anyhow!("--complement-exit-max-hold-ms requires a value"))?;
                cfg.complement_exit_max_hold_ms = value.parse::<u64>()?;
            }
            "--background-task-restart-base-delay-ms" => {
                let value = args.next().ok_or_else(|| {
                    anyhow!("--background-task-restart-base-delay-ms requires a value")
                })?;
                cfg.background_task_restart_base_delay_ms = value.parse::<u64>()?;
            }
            "--background-task-restart-max-delay-ms" => {
                let value = args.next().ok_or_else(|| {
                    anyhow!("--background-task-restart-max-delay-ms requires a value")
                })?;
                cfg.background_task_restart_max_delay_ms = value.parse::<u64>()?;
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

    let has_closeout_prob_strategy = cfg
        .strategies
        .iter()
        .any(|strategy_id| strategy_id.trim() == "closeout_prob_v1");
    if has_closeout_prob_strategy && !matches!(cfg.source, MarketSource::Polymarket) {
        return Err(anyhow!("closeout_prob_v1 requires --source polymarket"));
    }

    if matches!(cfg.market_select_mode, MarketSelectMode::Auto) {
        detect_auto_scan_mode(&cfg.strategies)?;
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
    if cfg.risk_initial_capital <= Decimal::ZERO {
        return Err(anyhow!("--risk-initial-capital must be > 0"));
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
    if cfg.scan_adaptive_max_interval_ms < cfg.scan_interval_ms {
        return Err(anyhow!(
            "--scan-adaptive-max-interval-ms must be >= --scan-interval-ms"
        ));
    }
    if cfg.scan_candidate_pool_size == 0 {
        return Err(anyhow!("--scan-candidate-pool-size must be > 0"));
    }
    if cfg.scan_request_timeout_ms == 0 {
        return Err(anyhow!("--scan-request-timeout-ms must be > 0"));
    }
    if cfg.book_request_budget_rps == 0 {
        return Err(anyhow!("--book-request-budget-rps must be > 0"));
    }
    if cfg.book_request_budget_burst == 0 {
        return Err(anyhow!("--book-request-budget-burst must be > 0"));
    }
    if cfg.complement_exit_target_sum <= Decimal::ZERO
        || cfg.complement_exit_target_sum > Decimal::new(2, 0)
    {
        return Err(anyhow!(
            "--complement-exit-target-sum must be within (0, 2]"
        ));
    }
    if cfg.complement_exit_max_hold_ms == 0 {
        return Err(anyhow!("--complement-exit-max-hold-ms must be > 0"));
    }
    if cfg.background_task_restart_base_delay_ms == 0 {
        return Err(anyhow!(
            "--background-task-restart-base-delay-ms must be > 0"
        ));
    }
    if cfg.background_task_restart_max_delay_ms < cfg.background_task_restart_base_delay_ms {
        return Err(anyhow!(
            "--background-task-restart-max-delay-ms must be >= --background-task-restart-base-delay-ms"
        ));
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
           --strategies <s1,s2>          Enabled strategy plugins (book_edge_v1|complement_arb_v1|complement_arb_mid_v1|complement_arb_5m_v1|closeout_prob_v1; default: book_edge_v1)\n\
                                        Note: auto mode requires exactly one of complement_arb_v1/complement_arb_mid_v1/complement_arb_5m_v1/closeout_prob_v1\n\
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
           --order-size <SIZE>           Paper execution order size (default: 1)\n\
           --fee-bps <BPS>               Paper fee in bps (default: 0)\n\
           --risk-initial-capital <SIZE> Risk capital pool for paper trading (default: 50)\n\
           --risk-max-order-size <SIZE>  Risk cap: max single order size (default: 1)\n\
           --risk-max-total-exposure <SIZE>\n\
                                         Risk cap: max cumulative filled exposure (default: 50)\n\
           --risk-cooldown-ms <MS>       Risk rule: per-market cooldown window (default: 0)\n\
           --risk-market-reentry-lock-ms <MS>\n\
                                         Risk rule: buy-side reentry lock window per market (default: 7200000)\n\
           --risk-circuit-breaker-rejections <N>\n\
                                         Risk rule: consecutive rejection threshold for circuit open (default: 5)\n\
           --data-integrity-alert-rate <RATIO>\n\
                                         Alert rule: integrity error ratio threshold in 1m window (default: 0.01)\n\
           --data-integrity-alert-min-samples <N>\n\
                                         Alert rule: minimum raw samples before ratio alert (default: 20)\n\
           --data-integrity-alert-consecutive <N>\n\
                                         Alert rule: consecutive integrity errors threshold (default: 3)\n\
           --scan-market-limit <N>       Auto-mode scanner: gamma fetch size (default: 500)\n\
           --scan-top-volume <N>         Auto-mode scanner: complement mode top N by volume; closeout mode scans full 2h window set (default: 80)\n\
           --scan-max-workers <N>        Auto-mode scanner: max concurrent /book workers (default: 8)\n\
           --scan-interval-ms <MS>       Auto-mode scanner: refresh interval (default: 20000; short-cycle auto mode enforces contract baseline)\n\
           --scan-adaptive-max-interval-ms <MS>\n\
                                         Auto-mode scanner: adaptive backoff cap for scan interval (default: 60000)\n\
           --scan-min-edge-bps <BPS>     Auto-mode scanner: candidate filter threshold (default: -20)\n\
           --scan-candidate-pool-size <N>\n\
                                         Auto-mode scanner: retained candidate pool size (default: 20)\n\
           --scan-switch-min-improvement-bps <BPS>\n\
                                         Auto-mode scanner: min edge improvement to switch market (default: 2)\n\
           --scan-request-timeout-ms <MS>\n\
                                         Auto-mode scanner: per-request timeout (default: 3000; short-cycle auto mode enforces contract timeout)\n\
           --book-request-budget-rps <N>\n\
                                        Shared `/book` request budget: permits per second across scanner/monitor/recovery (default: 40)\n\
           --book-request-budget-burst <N>\n\
                                        Shared `/book` request budget: burst capacity (default: 40)\n\
           --complement-exit-target-sum <DECIMAL>\n\
                                        Complement monitor: emit bundle sell when sum(best_bid) reaches threshold (default: 1.0)\n\
           --complement-exit-max-hold-ms <MS>\n\
                                        Complement monitor: force de-risk exit after max hold window (default: 3600000)\n\
           --background-task-restart-base-delay-ms <MS>\n\
                                         Background supervisor: restart base backoff delay (default: 500)\n\
           --background-task-restart-max-delay-ms <MS>\n\
                                         Background supervisor: restart max backoff delay (default: 10000)\n\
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

fn build_runtime_with_market_ids(
    run_id: &str,
    cfg: &AppConfig,
    market_ids: &[String],
    book_request_budget: &RequestBudgetGovernor,
) -> IngestionRuntime {
    let market_ids = normalize_market_ids(market_ids);
    let recovery_profile =
        ingestion_recovery_profile_for_mode(detect_primary_complement_mode(&cfg.strategies));
    match cfg.source {
        MarketSource::Mock => {
            let stream = match max_events_limit(cfg.max_events) {
                Some(limit) => MockMarketStream::new(run_id.to_string(), cfg.event_delay_ms, limit),
                None => MockMarketStream::unlimited(run_id.to_string(), cfg.event_delay_ms),
            }
            .with_disconnect_every(cfg.simulate_disconnect_every);
            let snapshot = MockSnapshotClient;
            let ingestion =
                ResilientIngestion::new(stream, snapshot, run_id.to_string(), market_ids, 100);
            IngestionRuntime::Mock(Box::new(ingestion))
        }
        MarketSource::Polymarket => {
            let stream = PolymarketWsMarketStream::new(
                run_id.to_string(),
                cfg.market_ws_url.clone(),
                market_ids.clone(),
            );
            let snapshot = PolymarketRestSnapshotClient::new_with_request_budget(
                cfg.market_rest_url.clone(),
                Some(book_request_budget.clone()),
            );
            let ingestion = ResilientIngestion::new_with_recovery_policy(
                stream,
                snapshot,
                run_id.to_string(),
                market_ids,
                recovery_profile.reconnect_backoff_ms,
                recovery_profile.recovery_policy,
            );
            IngestionRuntime::Polymarket(Box::new(ingestion))
        }
    }
}

fn build_runtime(
    run_id: &str,
    cfg: &AppConfig,
    book_request_budget: &RequestBudgetGovernor,
) -> IngestionRuntime {
    build_runtime_with_market_ids(run_id, cfg, &cfg.market_ids, book_request_budget)
}

async fn connect_ingestion_with_timeout(
    run_id: &str,
    connect_phase: &str,
    ingestion: &mut IngestionRuntime,
) -> Result<u64> {
    let started = Instant::now();
    match tokio::time::timeout(
        Duration::from_millis(INGESTION_CONNECT_TIMEOUT_MS),
        ingestion.connect(),
    )
    .await
    {
        Ok(Ok(())) => {
            let connect_latency_ms = started.elapsed().as_millis() as u64;
            info!(
                event_name = "ingestion_connect_completed",
                run_id = %run_id,
                connect_phase,
                connect_latency_ms,
                timeout_ms = INGESTION_CONNECT_TIMEOUT_MS,
                "ingestion_connect_completed"
            );
            Ok(connect_latency_ms)
        }
        Ok(Err(err)) => {
            let connect_latency_ms = started.elapsed().as_millis() as u64;
            warn!(
                event_name = "ingestion_connect_failed",
                run_id = %run_id,
                connect_phase,
                connect_latency_ms,
                timeout_ms = INGESTION_CONNECT_TIMEOUT_MS,
                error = %err,
                "ingestion_connect_failed"
            );
            Err(err)
        }
        Err(_) => {
            let connect_latency_ms = started.elapsed().as_millis() as u64;
            let err = anyhow!(
                "ingestion connect timed out in phase={connect_phase} after {}ms",
                INGESTION_CONNECT_TIMEOUT_MS
            );
            warn!(
                event_name = "ingestion_connect_timeout",
                run_id = %run_id,
                connect_phase,
                connect_latency_ms,
                timeout_ms = INGESTION_CONNECT_TIMEOUT_MS,
                "ingestion_connect_timeout"
            );
            Err(err)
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

struct ClosedMarketPruneContext<'a> {
    run_id: &'a str,
    cfg: &'a AppConfig,
    book_request_budget: &'a RequestBudgetGovernor,
    active_selection: &'a mut ActiveMarketSelection,
    ingestion: &'a mut IngestionRuntime,
    subscribed_market_ids: &'a mut Vec<String>,
    market_option_labels: &'a mut MarketOptionLabelMap,
    active_market_end_ts_ms: &'a mut HashMap<String, i64>,
}

async fn prune_closed_market_subscription(
    context: ClosedMarketPruneContext<'_>,
    closed_market_id: &str,
) -> bool {
    let run_id = context.run_id;
    let cfg = context.cfg;
    let closed_market_id = closed_market_id.trim();
    if closed_market_id.is_empty() {
        return false;
    }
    if !matches!(cfg.source, MarketSource::Polymarket) {
        return false;
    }

    let normalized_subscribed = normalize_market_ids(context.subscribed_market_ids);
    if !normalized_subscribed
        .iter()
        .any(|market_id| market_id == closed_market_id)
    {
        return false;
    }

    let next_subscribed_market_ids =
        remaining_market_ids_after_close(&normalized_subscribed, closed_market_id);
    if next_subscribed_market_ids.is_empty() {
        warn!(
            event_name = "closed_market_unsubscribe_skipped",
            run_id = %run_id,
            closed_market_id = %closed_market_id,
            reason = "no_remaining_market_ids",
            subscribed_market_ids = ?normalized_subscribed,
            "closed_market_unsubscribe_skipped"
        );
        return false;
    }

    let mut next_ingestion = build_runtime_with_market_ids(
        run_id,
        cfg,
        &next_subscribed_market_ids,
        context.book_request_budget,
    );
    let connect_latency_ms = match connect_ingestion_with_timeout(
        run_id,
        "closed_market_unsubscribe_switch",
        &mut next_ingestion,
    )
    .await
    {
        Ok(value) => value,
        Err(err) => {
            warn!(
                event_name = "closed_market_unsubscribe_connect_failed",
                run_id = %run_id,
                closed_market_id = %closed_market_id,
                next_market_ids = ?next_subscribed_market_ids,
                error = %err,
                "closed_market_unsubscribe_connect_failed"
            );
            return false;
        }
    };
    info!(
        event_name = "closed_market_unsubscribe_connect_succeeded",
        run_id = %run_id,
        closed_market_id = %closed_market_id,
        next_market_ids = ?next_subscribed_market_ids,
        connect_latency_ms,
        "closed_market_unsubscribe_connect_succeeded"
    );

    if let Err(err) = context.ingestion.shutdown(2_000).await {
        warn!(
            event_name = "closed_market_unsubscribe_old_ingestion_shutdown_failed",
            run_id = %run_id,
            closed_market_id = %closed_market_id,
            error = %err,
            "closed_market_unsubscribe_old_ingestion_shutdown_failed"
        );
    }

    *context.ingestion = next_ingestion;
    *context.subscribed_market_ids = next_subscribed_market_ids.clone();
    context
        .active_selection
        .market_ids
        .retain(|market_id| market_id.trim() != closed_market_id);
    context.market_option_labels.remove(closed_market_id);
    context.active_market_end_ts_ms.remove(closed_market_id);

    info!(
        event_name = "closed_market_unsubscribe_applied",
        run_id = %run_id,
        closed_market_id = %closed_market_id,
        subscribed_market_ids = ?context.subscribed_market_ids,
        active_market_ids = ?context.active_selection.market_ids,
        "closed_market_unsubscribe_applied"
    );

    true
}

pub async fn run() -> Result<()> {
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

    let mut candidate_scanner: Option<CandidateScannerRuntime> = None;
    let mut auto_scan_mode: Option<AutoScanMode> = None;
    let mut candidate_scanner_restart_attempts = 0usize;
    let mut candidate_scanner_restart_deadline: Option<Instant> = None;
    let mut active_selection =
        ActiveMarketSelection::from_manual(cfg.market_ids.clone(), cfg.market_slug.clone());
    let mut market_option_labels: MarketOptionLabelMap = HashMap::new();
    let mut subscribed_market_ids = normalize_market_ids(&cfg.market_ids);
    let mut closed_market_unsubscribe_attempted: HashSet<String> = HashSet::new();
    let mut closeout_monitor: Option<CloseoutMonitorRuntime> = None;
    let mut closeout_monitor_restart_attempts = 0usize;
    let mut closeout_monitor_restart_deadline: Option<Instant> = None;
    let mut complement_monitor: Option<ComplementMonitorRuntime> = None;
    let mut complement_monitor_restart_attempts = 0usize;
    let mut complement_monitor_restart_deadline: Option<Instant> = None;
    let mut closeout_pending_orders: HashMap<String, CloseoutPendingOrder> = HashMap::new();
    let mut closeout_open_positions: HashMap<String, Decimal> = HashMap::new();
    let mut complement_open_positions: HashMap<String, Decimal> = HashMap::new();
    let mut complement_frozen_pairs: HashMap<String, ComplementFrozenPairState> = HashMap::new();
    let closeout_state_snapshot_file = closeout_state_snapshot_path(&cfg.output_path);
    let complement_state_snapshot_file = complement_state_snapshot_path(&cfg.output_path);
    let book_request_budget = RequestBudgetGovernor::new(RequestBudgetConfig {
        permits_per_second: cfg.book_request_budget_rps,
        burst: cfg.book_request_budget_burst,
    });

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
                    merge_market_option_labels(
                        &mut market_option_labels,
                        &resolved.market_ids,
                        &resolved.outcomes,
                    );
                    cfg.market_ids = resolved.market_ids;
                    subscribed_market_ids = normalize_market_ids(&cfg.market_ids);
                    active_selection =
                        ActiveMarketSelection::from_manual(cfg.market_ids.clone(), Some(slug));
                } else {
                    active_selection = ActiveMarketSelection::from_manual(
                        cfg.market_ids.clone(),
                        cfg.market_slug.clone(),
                    );
                    subscribed_market_ids = normalize_market_ids(&cfg.market_ids);
                }
            }
            MarketSelectMode::Auto => {
                let mode = detect_auto_scan_mode(&cfg.strategies)?;
                apply_short_cycle_scan_contract(&run_id, &mut cfg, mode);
                auto_scan_mode = Some(mode);
                let best =
                    bootstrap_auto_candidate(&run_id, &cfg, mode, book_request_budget.clone())
                        .await?;

                info!(
                    event_name = "candidate_pool_bootstrap",
                    run_id = %run_id,
                    selected_slug = %best.slug,
                    selected_question = %best.question,
                    selected_ask_leg_a = %best.ask_leg_a,
                    selected_ask_leg_b = %best.ask_leg_b,
                    selected_edge_bps = best.edge_bps,
                    selected_implied_cost = %best.implied_cost,
                    selected_dominant_token_id = ?best.dominant_token_id,
                    selected_dominant_prob = ?best.dominant_prob.map(|value| value.round_dp(6)),
                    selected_time_to_end_ms = ?best.time_to_end_ms,
                    auto_scan_mode = ?mode,
                    selected_market_ids = ?vec![best.token_leg_a.clone(), best.token_leg_b.clone()],
                    "candidate_pool_bootstrap"
                );

                merge_candidate_option_labels(&mut market_option_labels, &best);
                cfg.market_ids = vec![best.token_leg_a.clone(), best.token_leg_b.clone()];
                cfg.market_slug = Some(best.slug.clone());
                subscribed_market_ids = normalize_market_ids(&cfg.market_ids);
                active_selection = ActiveMarketSelection::from_candidate(&best);
                candidate_scanner = Some(spawn_candidate_scanner(
                    run_id.clone(),
                    cfg.clone(),
                    mode,
                    book_request_budget.clone(),
                ));
            }
        }
    }

    let complement_monitor_settings = complement_monitor_settings_for_mode(
        detect_primary_complement_mode(&cfg.strategies),
        cfg.scan_request_timeout_ms,
    );
    let ingestion_recovery_profile =
        ingestion_recovery_profile_for_mode(detect_primary_complement_mode(&cfg.strategies));

    let closeout_strategy_enabled = cfg
        .strategies
        .iter()
        .any(|strategy_id| strategy_id.trim() == "closeout_prob_v1");
    let complement_strategy_enabled = cfg
        .strategies
        .iter()
        .any(|strategy_id| is_complement_strategy_id(strategy_id));
    if closeout_strategy_enabled && matches!(cfg.source, MarketSource::Polymarket) {
        let recovered_closeout_positions = load_closeout_positions_state(
            &run_id,
            closeout_state_snapshot_file.as_path(),
            "startup",
        )
        .await;
        if !recovered_closeout_positions.is_empty() {
            if let Err(err) = persist_closeout_positions_state(
                closeout_state_snapshot_file.as_path(),
                &run_id,
                &recovered_closeout_positions,
            )
            .await
            {
                warn!(
                    event_name = "closeout_state_persist_failed",
                    run_id = %run_id,
                    phase = "startup_normalize",
                    snapshot_path = %closeout_state_snapshot_file.display(),
                    tracked_positions = recovered_closeout_positions.len(),
                    error = %err,
                    "closeout_state_persist_failed"
                );
            }
        }
        closeout_open_positions = rebuild_closeout_open_positions(&recovered_closeout_positions);
        closeout_monitor = Some(spawn_closeout_position_monitor(
            run_id.clone(),
            cfg.market_rest_url.clone(),
            cfg.scan_request_timeout_ms,
            book_request_budget.clone(),
            cfg.fee_bps,
            closeout_state_snapshot_file.clone(),
            Some(recovered_closeout_positions),
        ));
    }
    if complement_strategy_enabled && matches!(cfg.source, MarketSource::Polymarket) {
        let recovered_complement_positions = load_complement_positions_state(
            &run_id,
            complement_state_snapshot_file.as_path(),
            "startup",
        )
        .await;
        if !recovered_complement_positions.is_empty() {
            if let Err(err) = persist_complement_positions_state(
                complement_state_snapshot_file.as_path(),
                &run_id,
                &recovered_complement_positions,
            )
            .await
            {
                warn!(
                    event_name = "complement_state_persist_failed",
                    run_id = %run_id,
                    phase = "startup_normalize",
                    snapshot_path = %complement_state_snapshot_file.display(),
                    tracked_positions = recovered_complement_positions.len(),
                    error = %err,
                    "complement_state_persist_failed"
                );
            }
        }
        complement_open_positions =
            rebuild_complement_open_positions(&recovered_complement_positions);
        complement_monitor = Some(spawn_complement_position_monitor(
            run_id.clone(),
            cfg.market_rest_url.clone(),
            book_request_budget.clone(),
            complement_monitor_settings,
            ComplementExitPolicy {
                fee_bps: cfg.fee_bps,
                exit_target_sum: cfg.complement_exit_target_sum,
                exit_max_hold_ms: cfg.complement_exit_max_hold_ms,
                monitor_poll_interval_ms: complement_monitor_settings.min_refresh_interval_ms,
            },
            complement_state_snapshot_file.clone(),
            Some(recovered_complement_positions),
        ));
    }

    info!(
        run_id = %run_id,
        run_mode = ?cfg.run_mode,
        source = ?cfg.source,
        market_select_mode = ?cfg.market_select_mode,
        auto_scan_mode = ?auto_scan_mode,
        market_slug = ?cfg.market_slug,
        market_ids = ?cfg.market_ids,
        active_market_ids = ?active_selection.market_ids,
        subscribed_market_ids = ?subscribed_market_ids,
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
        risk_initial_capital = %cfg.risk_initial_capital,
        risk_max_order_size = %cfg.risk_max_order_size,
        risk_max_total_exposure = %cfg.risk_max_total_exposure,
        risk_cooldown_ms = cfg.risk_cooldown_ms,
        risk_market_reentry_lock_ms = cfg.risk_market_reentry_lock_ms,
        risk_circuit_breaker_rejections = cfg.risk_circuit_breaker_rejections,
        data_integrity_alert_rate = cfg.data_integrity_alert_rate,
        data_integrity_alert_min_samples = cfg.data_integrity_alert_min_samples,
        data_integrity_alert_consecutive = cfg.data_integrity_alert_consecutive,
        degraded_recover_healthy_heartbeats = DEFAULT_DEGRADED_RECOVER_HEALTHY_HEARTBEATS,
        scan_market_limit = cfg.scan_market_limit,
        scan_top_volume = cfg.scan_top_volume,
        scan_max_workers = cfg.scan_max_workers,
        scan_interval_ms = cfg.scan_interval_ms,
        scan_adaptive_max_interval_ms = cfg.scan_adaptive_max_interval_ms,
        scan_min_edge_bps = cfg.scan_min_edge_bps,
        scan_candidate_pool_size = cfg.scan_candidate_pool_size,
        scan_switch_min_improvement_bps = cfg.scan_switch_min_improvement_bps,
        scan_request_timeout_ms = cfg.scan_request_timeout_ms,
        book_request_budget_rps = cfg.book_request_budget_rps,
        book_request_budget_burst = cfg.book_request_budget_burst,
        complement_exit_target_sum = %cfg.complement_exit_target_sum,
        complement_exit_max_hold_ms = cfg.complement_exit_max_hold_ms,
        background_task_restart_base_delay_ms = cfg.background_task_restart_base_delay_ms,
        background_task_restart_max_delay_ms = cfg.background_task_restart_max_delay_ms,
        ingestion_connect_timeout_ms = INGESTION_CONNECT_TIMEOUT_MS,
        candidate_scanner_enabled = candidate_scanner.is_some(),
        closeout_monitor_running = closeout_monitor.is_some(),
        closeout_monitor_enabled = closeout_strategy_enabled && matches!(cfg.source, MarketSource::Polymarket),
        closeout_monitor_min_refresh_interval_ms = CLOSEOUT_MONITOR_MIN_REFRESH_INTERVAL_MS,
        closeout_monitor_scheduler_tick_ms = CLOSEOUT_MONITOR_SCHEDULER_TICK_MS,
        closeout_monitor_max_workers = CLOSEOUT_MONITOR_MAX_WORKERS,
        closeout_state_snapshot_path = %closeout_state_snapshot_file.display(),
        closeout_recovered_positions = closeout_open_positions.len(),
        complement_monitor_running = complement_monitor.is_some(),
        complement_monitor_enabled = complement_strategy_enabled && matches!(cfg.source, MarketSource::Polymarket),
        complement_monitor_min_refresh_interval_ms = complement_monitor_settings.min_refresh_interval_ms,
        complement_monitor_scheduler_tick_ms = complement_monitor_settings.scheduler_tick_ms,
        complement_monitor_max_workers = complement_monitor_settings.max_workers,
        complement_monitor_fetch_timeout_ms = complement_monitor_settings.fetch_policy.timeout_ms,
        complement_monitor_fetch_max_attempts = complement_monitor_settings.fetch_policy.max_attempts,
        reconnect_backoff_ms = ingestion_recovery_profile.reconnect_backoff_ms,
        reconnect_backoff_cap_ms = ingestion_recovery_profile.recovery_policy.reconnect_backoff_cap_ms,
        reconnect_connect_timeout_ms = ingestion_recovery_profile.recovery_policy.connect_timeout_ms,
        reconnect_snapshot_phase_timeout_ms = ingestion_recovery_profile.recovery_policy.snapshot_phase_timeout_ms,
        reconnect_max_elapsed_ms = ingestion_recovery_profile.recovery_policy.reconnect_max_elapsed_ms,
        stream_idle_timeout_ms = ingestion_recovery_profile.recovery_policy.stream_idle_timeout_ms,
        complement_state_snapshot_path = %complement_state_snapshot_file.display(),
        complement_recovered_positions = complement_open_positions.len(),
        complement_frozen_pairs = complement_frozen_pairs.len(),
        ws_url = %cfg.market_ws_url,
        rest_url = %cfg.market_rest_url,
        output = %cfg.output_path,
        event_name = "process_started",
        "process_started"
    );

    let mut ingestion =
        build_runtime_with_market_ids(&run_id, &cfg, &subscribed_market_ids, &book_request_budget);
    let normalizer = SimpleEventNormalizer;
    let strategy_build_options = build_strategy_build_options(&cfg).await?;
    let mut active_market_end_ts_ms = strategy_build_options.closeout_end_ts_ms.clone();
    let mut strategy = StrategyEngine::from_builtin_ids(
        &cfg.strategies,
        cfg.min_edge_bps,
        cfg.fee_bps,
        &cfg.market_ids,
        &strategy_build_options,
    )?;
    let mut market_state = MarketStateStore::new();
    let mut execution = PaperExecutionEngine::new(cfg.fee_bps, cfg.order_size);
    let risk_cfg = RiskGuardConfig {
        initial_capital: cfg.risk_initial_capital,
        max_order_size: cfg.risk_max_order_size,
        max_total_exposure: cfg.risk_max_total_exposure,
        cooldown_ms: cfg.risk_cooldown_ms,
        market_reentry_lock_ms: cfg.risk_market_reentry_lock_ms,
        circuit_breaker_rejections: cfg.risk_circuit_breaker_rejections,
    };
    let mut risk_guard = RiskGuard::new(risk_cfg.initial_capital);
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
        recover_healthy_heartbeats: DEFAULT_DEGRADED_RECOVER_HEALTHY_HEARTBEATS,
    };
    let mut stats = RunStats::default();
    let mut health = RuntimeHealth::new(domain::now_ms(), data_integrity_alert_policy);

    connect_ingestion_with_timeout(&run_id, "startup", &mut ingestion).await?;

    'run: loop {
        let action = tokio::select! {
            candidate_snapshot = recv_candidate_snapshot(&mut candidate_scanner) => {
                match candidate_snapshot {
                    Some(snapshot) => {
                        candidate_scanner_restart_attempts = 0;
                        candidate_scanner_restart_deadline = None;
                        stats.candidate_pool_updates += 1;
                        if let Some(switched_candidate) = apply_candidate_snapshot(
                            CandidateApplyEnv {
                                run_id: &run_id,
                                book_request_budget: &book_request_budget,
                            },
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
                            merge_candidate_option_labels(
                                &mut market_option_labels,
                                &switched_candidate.candidate,
                            );
                            active_market_end_ts_ms = switched_candidate.market_end_ts_ms;
                            subscribed_market_ids = normalize_market_ids(&cfg.market_ids);
                            closed_market_unsubscribe_attempted
                                .retain(|market_id| subscribed_market_ids.contains(market_id));
                        }
                        LoopAction::Continue
                    }
                    None => {
                        if let Some(task) = candidate_scanner.take() {
                            observe_background_task_exit(
                                &run_id,
                                "candidate_pool_scanner",
                                task.join_handle,
                            )
                            .await;
                        }
                        candidate_scanner_restart_attempts =
                            candidate_scanner_restart_attempts.saturating_add(1);
                        candidate_scanner_restart_deadline = Some(schedule_background_task_restart(
                            &run_id,
                            "candidate_pool_scanner",
                            candidate_scanner_restart_attempts,
                            cfg.background_task_restart_base_delay_ms,
                            cfg.background_task_restart_max_delay_ms,
                        ));
                        LoopAction::Continue
                    }
                }
            }
            monitor_opp = recv_closeout_monitor_opportunity(&mut closeout_monitor) => {
                match monitor_opp {
                    Some(opp) => {
                        closeout_monitor_restart_attempts = 0;
                        closeout_monitor_restart_deadline = None;
                        LoopAction::ProcessOpportunity(opp)
                    }
                    None => {
                        if let Some(task) = closeout_monitor.take() {
                            observe_background_task_exit(&run_id, "closeout_monitor", task.join_handle)
                                .await;
                        }
                        if closeout_strategy_enabled
                            && matches!(cfg.source, MarketSource::Polymarket)
                        {
                            closeout_monitor_restart_attempts =
                                closeout_monitor_restart_attempts.saturating_add(1);
                            closeout_monitor_restart_deadline = Some(schedule_background_task_restart(
                                &run_id,
                                "closeout_monitor",
                                closeout_monitor_restart_attempts,
                                cfg.background_task_restart_base_delay_ms,
                                cfg.background_task_restart_max_delay_ms,
                            ));
                        }
                        closeout_monitor = None;
                        LoopAction::Continue
                    }
                }
            }
            monitor_opp = recv_complement_monitor_opportunity(&mut complement_monitor) => {
                match monitor_opp {
                    Some(opp) => {
                        complement_monitor_restart_attempts = 0;
                        complement_monitor_restart_deadline = None;
                        LoopAction::ProcessOpportunity(opp)
                    }
                    None => {
                        if let Some(task) = complement_monitor.take() {
                            observe_background_task_exit(&run_id, "complement_monitor", task.join_handle)
                                .await;
                        }
                        if complement_strategy_enabled
                            && matches!(cfg.source, MarketSource::Polymarket)
                        {
                            complement_monitor_restart_attempts =
                                complement_monitor_restart_attempts.saturating_add(1);
                            complement_monitor_restart_deadline = Some(schedule_background_task_restart(
                                &run_id,
                                "complement_monitor",
                                complement_monitor_restart_attempts,
                                cfg.background_task_restart_base_delay_ms,
                                cfg.background_task_restart_max_delay_ms,
                            ));
                        }
                        complement_monitor = None;
                        LoopAction::Continue
                    }
                }
            }
            _ = wait_for_restart(candidate_scanner_restart_deadline) => {
                candidate_scanner_restart_deadline = None;
                if candidate_scanner.is_none() {
                    if let Some(mode) = auto_scan_mode {
                        candidate_scanner = Some(spawn_candidate_scanner(
                            run_id.clone(),
                            cfg.clone(),
                            mode,
                            book_request_budget.clone(),
                        ));
                        info!(
                            event_name = "background_task_restart_applied",
                            run_id = %run_id,
                            task_name = "candidate_pool_scanner",
                            restart_attempt = candidate_scanner_restart_attempts,
                            "background_task_restart_applied"
                        );
                    }
                }
                LoopAction::Continue
            }
            _ = wait_for_restart(closeout_monitor_restart_deadline) => {
                closeout_monitor_restart_deadline = None;
                if closeout_monitor.is_none()
                    && closeout_strategy_enabled
                    && matches!(cfg.source, MarketSource::Polymarket)
                {
                    closeout_monitor = Some(spawn_closeout_position_monitor(
                        run_id.clone(),
                        cfg.market_rest_url.clone(),
                        cfg.scan_request_timeout_ms,
                        book_request_budget.clone(),
                        cfg.fee_bps,
                        closeout_state_snapshot_file.clone(),
                        None,
                    ));
                    info!(
                        event_name = "background_task_restart_applied",
                        run_id = %run_id,
                        task_name = "closeout_monitor",
                        restart_attempt = closeout_monitor_restart_attempts,
                        "background_task_restart_applied"
                    );
                }
                LoopAction::Continue
            }
            _ = wait_for_restart(complement_monitor_restart_deadline) => {
                complement_monitor_restart_deadline = None;
                if complement_monitor.is_none()
                    && complement_strategy_enabled
                    && matches!(cfg.source, MarketSource::Polymarket)
                {
                    complement_monitor = Some(spawn_complement_position_monitor(
                        run_id.clone(),
                        cfg.market_rest_url.clone(),
                        book_request_budget.clone(),
                        complement_monitor_settings,
                        ComplementExitPolicy {
                            fee_bps: cfg.fee_bps,
                            exit_target_sum: cfg.complement_exit_target_sum,
                            exit_max_hold_ms: cfg.complement_exit_max_hold_ms,
                            monitor_poll_interval_ms: complement_monitor_settings
                                .min_refresh_interval_ms,
                        },
                        complement_state_snapshot_file.clone(),
                        None,
                    ));
                    info!(
                        event_name = "background_task_restart_applied",
                        run_id = %run_id,
                        task_name = "complement_monitor",
                        restart_attempt = complement_monitor_restart_attempts,
                        "background_task_restart_applied"
                    );
                }
                LoopAction::Continue
            }
            raw = ingestion.next_ordered() => LoopAction::ProcessRaw(raw?),
        };

        match action {
            LoopAction::Continue => continue 'run,
            LoopAction::ProcessOpportunity(opp) => {
                if health.degraded {
                    debug!(
                        event_name = "opportunity_processing_suppressed_degraded",
                        run_id = %run_id,
                        opportunity_id = %opp.opportunity_id,
                        strategy_id = %opp.strategy_id,
                        market_id = %opp.market_id,
                        "opportunity_processing_suppressed_degraded"
                    );
                    continue 'run;
                }
                let process_env = OpportunityProcessEnv {
                    run_id: &run_id,
                    cfg: &cfg,
                    market_option_labels: &market_option_labels,
                    persist_full_events,
                    business_logs_enabled,
                    store: &store,
                    execution_ctx: &execution_ctx,
                    risk_cfg: &risk_cfg,
                    closeout_monitor_command_tx: closeout_monitor
                        .as_ref()
                        .map(|task| &task.command_tx),
                    complement_monitor_command_tx: complement_monitor
                        .as_ref()
                        .map(|task| &task.command_tx),
                };
                let mut process_state = OpportunityProcessState {
                    closeout_pending_orders: &mut closeout_pending_orders,
                    closeout_open_positions: &mut closeout_open_positions,
                    complement_open_positions: &mut complement_open_positions,
                    complement_frozen_pairs: &mut complement_frozen_pairs,
                };
                process_opportunity_event(
                    &process_env,
                    opp,
                    &mut execution,
                    &mut risk_guard,
                    &mut stats,
                    &mut process_state,
                )
                .await?;
            }
            LoopAction::ProcessRaw(maybe_raw) => {
                let Some(raw) = maybe_raw else {
                    break;
                };
                let raw_event_id = raw.event_id.clone();
                let raw_market_id = raw.market_id.clone();
                let raw_outcome_id = raw.outcome_id.clone();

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
                let now_ms = domain::now_ms();
                let raw_market_id_key = raw_market_id.trim();
                if let Some(end_ts_ms) = active_market_end_ts_ms.get(raw_market_id_key).copied() {
                    if now_ms >= end_ts_ms {
                        let pair_leg =
                            active_pair_leg_for_market(&active_selection, raw_market_id_key);
                        let market_slug =
                            active_market_slug_for_market(&active_selection, raw_market_id_key);
                        let option_label = market_option_labels
                            .get(raw_market_id_key)
                            .map(String::as_str);
                        debug!(
                            event_name = "closed_market_raw_dropped",
                            run_id = %run_id,
                            event_id = %raw_event_id,
                            market_id = %raw_market_id,
                            market_slug = market_slug.unwrap_or("unknown"),
                            pair_leg = pair_leg.unwrap_or("unknown"),
                            option_label = option_label.unwrap_or("unknown"),
                            end_ts_ms,
                            now_ms,
                            "closed_market_raw_dropped"
                        );
                        let should_attempt_unsubscribe = closed_market_unsubscribe_attempted
                            .insert(raw_market_id_key.to_string());
                        if should_attempt_unsubscribe
                            && matches!(cfg.source, MarketSource::Polymarket)
                        {
                            let prune_context = ClosedMarketPruneContext {
                                run_id: &run_id,
                                cfg: &cfg,
                                book_request_budget: &book_request_budget,
                                active_selection: &mut active_selection,
                                ingestion: &mut ingestion,
                                subscribed_market_ids: &mut subscribed_market_ids,
                                market_option_labels: &mut market_option_labels,
                                active_market_end_ts_ms: &mut active_market_end_ts_ms,
                            };
                            let _unsubscribe_applied =
                                prune_closed_market_subscription(prune_context, raw_market_id_key)
                                    .await;
                        }
                        continue 'run;
                    }
                }

                let market_events = match normalizer.normalize(raw, &normalize_ctx) {
                    Ok(events) => events,
                    Err(err) => {
                        stats.data_integrity_errors += 1;
                        let pair_leg =
                            active_pair_leg_for_market(&active_selection, &raw_market_id);
                        let missing_field = missing_field_from_error_code(err.code());
                        let missing_best_bid_leg = if err.code() == "missing_best_bid" {
                            pair_leg.unwrap_or("unknown")
                        } else {
                            "n/a"
                        };
                        let market_slug =
                            active_market_slug_for_market(&active_selection, &raw_market_id);
                        let option_label = market_option_labels
                            .get(raw_market_id.as_str())
                            .map(String::as_str);
                        match err.kind() {
                            DataIntegrityKind::Schema => stats.data_integrity_schema_errors += 1,
                            DataIntegrityKind::Invariant => {
                                stats.data_integrity_invariant_errors += 1
                            }
                        }
                        warn!(
                            event_name = "data_integrity_error",
                            run_id = %run_id,
                            event_id = %raw_event_id,
                            market_id = %raw_market_id,
                            market_slug = market_slug.unwrap_or("unknown"),
                            outcome_id = raw_outcome_id.as_deref().unwrap_or("unknown"),
                            pair_leg = pair_leg.unwrap_or("unknown"),
                            option_label = option_label.unwrap_or("unknown"),
                            missing_field = missing_field.unwrap_or("unknown"),
                            missing_best_bid_leg,
                            error_kind = ?err.kind(),
                            error_code = %err.code(),
                            error_detail = %err.detail(),
                            "data_integrity_error"
                        );
                        health.mark_data_integrity_error(&run_id, domain::now_ms());
                        continue 'run;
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

                    if health.degraded {
                        debug!(
                            event_name = "strategy_evaluation_suppressed_degraded",
                            run_id = %run_id,
                            event_id = %strategy_event.event_id,
                            market_id = %strategy_event.market_id,
                            "strategy_evaluation_suppressed_degraded"
                        );
                        continue;
                    }

                    let opportunities = strategy.on_market_event(&strategy_event, &strategy_ctx)?;
                    for raw_opp in opportunities {
                        let process_env = OpportunityProcessEnv {
                            run_id: &run_id,
                            cfg: &cfg,
                            market_option_labels: &market_option_labels,
                            persist_full_events,
                            business_logs_enabled,
                            store: &store,
                            execution_ctx: &execution_ctx,
                            risk_cfg: &risk_cfg,
                            closeout_monitor_command_tx: closeout_monitor
                                .as_ref()
                                .map(|task| &task.command_tx),
                            complement_monitor_command_tx: complement_monitor
                                .as_ref()
                                .map(|task| &task.command_tx),
                        };
                        let opp = with_runtime_market_context(
                            &raw_opp,
                            &active_selection,
                            &market_option_labels,
                            &active_market_end_ts_ms,
                        );
                        let mut process_state = OpportunityProcessState {
                            closeout_pending_orders: &mut closeout_pending_orders,
                            closeout_open_positions: &mut closeout_open_positions,
                            complement_open_positions: &mut complement_open_positions,
                            complement_frozen_pairs: &mut complement_frozen_pairs,
                        };
                        process_opportunity_event(
                            &process_env,
                            opp,
                            &mut execution,
                            &mut risk_guard,
                            &mut stats,
                            &mut process_state,
                        )
                        .await?;
                    }
                }
            }
        }

        let now_ms = domain::now_ms();
        health.maybe_emit_heartbeat(&run_id, &stats, now_ms, cfg.heartbeat_interval_ms);

        if let Some(limit) = max_events_limit(cfg.max_events) {
            if stats.raw_messages >= limit {
                info!(max_events = cfg.max_events, "max event threshold reached");
                break;
            }
        }
    }

    let final_health_now_ms = domain::now_ms();
    health.emit_heartbeat(&run_id, &stats, final_health_now_ms);

    if let Some(task) = candidate_scanner.take() {
        shutdown_candidate_scanner(&run_id, task).await;
    }
    if let Some(task) = closeout_monitor.take() {
        shutdown_closeout_monitor(&run_id, task).await;
    }
    if let Some(task) = complement_monitor.take() {
        shutdown_complement_monitor(&run_id, task).await;
    }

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
        candidate_scanner_restart_attempts,
        closeout_monitor_restart_attempts,
        complement_monitor_restart_attempts,
        risk_rejections = stats.risk_rejections,
        data_integrity_errors = stats.data_integrity_errors,
        data_integrity_schema_errors = stats.data_integrity_schema_errors,
        data_integrity_invariant_errors = stats.data_integrity_invariant_errors,
        risk_total_exposure = %risk_guard.total_exposure(),
        risk_available_capital = %risk_guard.available_capital(),
        risk_consecutive_rejections = risk_guard.consecutive_rejections(),
        closeout_open_positions = closeout_open_positions.len(),
        closeout_pending_orders = closeout_pending_orders.len(),
        complement_open_positions = complement_open_positions.len(),
        complement_frozen_pairs = complement_frozen_pairs.len(),
        degraded_mode = health.degraded,
        persisted_events,
        event_name = "process_terminating",
        "process_terminating"
    );

    println!(
        "Run finished. run_id={run_id} mode={:?} select_mode={:?} raw={} market={} opp={} exec={} pool_updates={} pool_switches={} scanner_restarts={} closeout_monitor_restarts={} complement_monitor_restarts={} risk_reject={} exposure={} available_capital={} closeout_open={} complement_open={} complement_frozen={} data_integrity={} persisted={} output={}",
        cfg.run_mode,
        cfg.market_select_mode,
        stats.raw_messages,
        stats.market_events,
        stats.opportunities,
        stats.execution_events,
        stats.candidate_pool_updates,
        stats.candidate_pool_switches,
        candidate_scanner_restart_attempts,
        closeout_monitor_restart_attempts,
        complement_monitor_restart_attempts,
        stats.risk_rejections,
        risk_guard.total_exposure(),
        risk_guard.available_capital(),
        closeout_open_positions.len(),
        complement_open_positions.len(),
        complement_frozen_pairs.len(),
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

    fn series_events_with_recurrence(recurrence: &str) -> Option<Value> {
        Some(serde_json::json!([
            {
                "series": [
                    {
                        "recurrence": recurrence
                    }
                ]
            }
        ]))
    }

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
    fn background_task_restart_delay_is_exponential() {
        assert_eq!(background_task_restart_delay_ms(500, 10_000, 1), 500);
        assert_eq!(background_task_restart_delay_ms(500, 10_000, 2), 1_000);
        assert_eq!(background_task_restart_delay_ms(500, 10_000, 3), 2_000);
    }

    #[test]
    fn background_task_restart_delay_respects_cap() {
        assert_eq!(background_task_restart_delay_ms(500, 5_000, 8), 5_000);
    }

    #[test]
    fn data_integrity_alert_triggers_on_consecutive_errors() {
        let policy = DataIntegrityAlertPolicy {
            error_rate: 0.5,
            min_samples: 100,
            consecutive_errors: 3,
            recover_healthy_heartbeats: 3,
        };
        assert!(!crate::runtime_health::should_raise_data_integrity_alert(
            10, 2, 2, policy
        ));
        assert!(crate::runtime_health::should_raise_data_integrity_alert(
            10, 2, 3, policy
        ));
    }

    #[test]
    fn data_integrity_alert_rate_requires_min_samples() {
        let policy = DataIntegrityAlertPolicy {
            error_rate: 0.1,
            min_samples: 20,
            consecutive_errors: 5,
            recover_healthy_heartbeats: 3,
        };
        assert!(!crate::runtime_health::should_raise_data_integrity_alert(
            10, 5, 1, policy
        ));
        assert!(crate::runtime_health::should_raise_data_integrity_alert(
            20, 2, 1, policy
        ));
    }

    #[test]
    fn runtime_health_enters_degraded_on_alert_threshold() {
        let mut health = RuntimeHealth::new(
            0,
            DataIntegrityAlertPolicy {
                error_rate: 1.0,
                min_samples: 1_000,
                consecutive_errors: 1,
                recover_healthy_heartbeats: 3,
            },
        );

        health.mark_data_integrity_error("run-1", 100);
        assert!(health.degraded);
    }

    #[test]
    fn runtime_health_recovers_after_consecutive_healthy_heartbeats() {
        let mut health = RuntimeHealth::new(
            0,
            DataIntegrityAlertPolicy {
                error_rate: 1.0,
                min_samples: 1_000,
                consecutive_errors: 1,
                recover_healthy_heartbeats: 3,
            },
        );
        let stats = RunStats::default();
        health.mark_data_integrity_error("run-1", 100);
        assert!(health.degraded);

        health.emit_heartbeat("run-1", &stats, 1_000);
        assert!(health.degraded);
        assert_eq!(health.degraded_healthy_heartbeat_streak, 0);

        health.mark_data_integrity_success();
        health.emit_heartbeat("run-1", &stats, 2_000);
        assert!(health.degraded);
        assert_eq!(health.degraded_healthy_heartbeat_streak, 1);

        health.emit_heartbeat("run-1", &stats, 3_000);
        assert!(health.degraded);
        assert_eq!(health.degraded_healthy_heartbeat_streak, 2);

        health.emit_heartbeat("run-1", &stats, 4_000);
        assert!(!health.degraded);
        assert_eq!(health.degraded_healthy_heartbeat_streak, 0);
    }

    #[test]
    fn runtime_health_recovery_streak_resets_on_new_error() {
        let mut health = RuntimeHealth::new(
            0,
            DataIntegrityAlertPolicy {
                error_rate: 1.0,
                min_samples: 1_000,
                consecutive_errors: 1,
                recover_healthy_heartbeats: 3,
            },
        );
        let stats = RunStats::default();
        health.mark_data_integrity_error("run-1", 100);
        assert!(health.degraded);

        health.mark_data_integrity_success();
        health.emit_heartbeat("run-1", &stats, 1_000);
        assert_eq!(health.degraded_healthy_heartbeat_streak, 1);

        health.mark_data_integrity_error("run-1", 1_100);
        assert!(health.degraded);
        assert_eq!(health.degraded_healthy_heartbeat_streak, 0);

        health.mark_data_integrity_success();
        health.emit_heartbeat("run-1", &stats, 2_000);
        health.emit_heartbeat("run-1", &stats, 3_000);
        assert!(health.degraded);
        health.emit_heartbeat("run-1", &stats, 4_000);
        assert!(!health.degraded);
    }

    #[test]
    fn active_pair_leg_for_market_maps_first_two_legs() {
        let active = ActiveMarketSelection {
            market_ids: vec!["token-a".to_string(), "token-b".to_string()],
            market_slug: Some("slug-a".to_string()),
            edge_bps: None,
            implied_cost: None,
        };

        assert_eq!(
            active_pair_leg_for_market(&active, "token-a"),
            Some("leg_a")
        );
        assert_eq!(
            active_pair_leg_for_market(&active, "token-b"),
            Some("leg_b")
        );
        assert_eq!(active_pair_leg_for_market(&active, "token-c"), None);
    }

    #[test]
    fn missing_field_from_error_code_extracts_suffix() {
        assert_eq!(
            missing_field_from_error_code("missing_best_bid"),
            Some("best_bid")
        );
        assert_eq!(missing_field_from_error_code("unknown_message_shape"), None);
    }

    #[test]
    fn normalize_market_ids_trims_and_deduplicates() {
        let market_ids = vec![
            " id-a ".to_string(),
            "id-b".to_string(),
            "".to_string(),
            "id-a".to_string(),
        ];
        assert_eq!(
            normalize_market_ids(&market_ids),
            vec!["id-a".to_string(), "id-b".to_string()]
        );
    }

    #[test]
    fn remaining_market_ids_after_close_filters_closed_market() {
        let subscribed_market_ids = vec!["id-a".to_string(), "id-b".to_string()];
        assert_eq!(
            remaining_market_ids_after_close(&subscribed_market_ids, "id-b"),
            vec!["id-a".to_string()]
        );
    }

    #[test]
    fn remaining_market_ids_after_close_keeps_list_for_unknown_market() {
        let subscribed_market_ids = vec!["id-a".to_string(), "id-b".to_string()];
        assert_eq!(
            remaining_market_ids_after_close(&subscribed_market_ids, "id-c"),
            vec!["id-a".to_string(), "id-b".to_string()]
        );
    }

    #[test]
    fn parse_closeout_pending_order_extracts_required_fields() {
        let opp = domain::OpportunityEvent {
            opportunity_id: "closeout-opp-1".to_string(),
            run_id: "run-1".to_string(),
            strategy_id: "closeout_prob_v1".to_string(),
            market_id: "token-yes".to_string(),
            edge_bps: 10,
            confidence: Decimal::new(90, 2),
            reason: "test".to_string(),
            inputs: serde_json::json!({
                "runtime": { "market_slug": "btc-market" },
                "pair": {
                    "hedge_market_id": "token-no",
                    "end_ts_ms": 1_771_234_567_890_i64
                },
                "signal": {
                    "side": "buy",
                    "entry_price": "0.82",
                    "suggested_size": "1.0"
                }
            }),
            ts_decision_ms: 1,
        };

        let payload = opp.typed_payload();
        let parsed =
            parse_closeout_pending_order(&opp, &payload, Decimal::ONE).expect("must parse");
        assert_eq!(parsed.market_id, "token-yes");
        assert_eq!(parsed.hedge_market_id, "token-no");
        assert_eq!(parsed.side, CloseoutOrderSide::Buy);
        assert_eq!(parsed.entry_price, Decimal::new(82, 2));
        assert_eq!(parsed.order_size, Decimal::ONE);
        assert_eq!(parsed.market_slug.as_deref(), Some("btc-market"));
    }

    #[test]
    fn parse_complement_pending_order_extracts_required_fields() {
        let opp = domain::OpportunityEvent {
            opportunity_id: "complement-opp-1".to_string(),
            run_id: "run-1".to_string(),
            strategy_id: "complement_arb_v1".to_string(),
            market_id: "token-yes".to_string(),
            edge_bps: 15,
            confidence: Decimal::new(80, 2),
            reason: "test".to_string(),
            inputs: serde_json::json!({
                "runtime": {
                    "market_slug": "btc-updown-5m",
                    "active_market_end_ts_ms": {
                        "token-yes": 1_771_234_567_890_i64,
                        "token-no": 1_771_234_567_891_i64
                    }
                },
                "signal": {
                    "bundle_legs": [
                        {
                            "market_id": "token-yes",
                            "side": "buy",
                            "entry_price": "0.43",
                            "suggested_size": "1.2"
                        },
                        {
                            "market_id": "token-no",
                            "side": "buy",
                            "entry_price": "0.55",
                            "suggested_size": "1.0"
                        }
                    ]
                }
            }),
            ts_decision_ms: 1,
        };

        let payload = opp.typed_payload();
        let parsed = parse_complement_pending_order(&opp, &payload, Decimal::new(2, 0))
            .expect("must parse complement pending order");
        assert_eq!(parsed.pair_key, "token-no|token-yes");
        assert_eq!(parsed.side, ComplementOrderSide::Buy);
        assert_eq!(parsed.leg_a_market_id, "token-yes");
        assert_eq!(parsed.leg_b_market_id, "token-no");
        assert_eq!(parsed.leg_a_entry_price, Decimal::new(43, 2));
        assert_eq!(parsed.leg_b_entry_price, Decimal::new(55, 2));
        assert_eq!(parsed.order_size, Decimal::new(1, 0));
        assert_eq!(parsed.pair_end_ts_ms, Some(1_771_234_567_890_i64));
    }

    #[test]
    fn build_complement_monitor_exit_opportunity_emits_when_target_reached() {
        let position = ComplementTrackedPosition {
            pair_key: "token-a|token-b".to_string(),
            strategy_id: "complement_arb_v1".to_string(),
            market_slug: Some("btc-updown-5m".to_string()),
            leg_a_market_id: "token-a".to_string(),
            leg_b_market_id: "token-b".to_string(),
            entry_cost: Decimal::new(95, 2),
            remaining_size: Decimal::new(2, 0),
            opened_ts_ms: 1_000,
            pair_end_ts_ms: None,
            pending_exit: false,
        };
        let leg_a_book = TopOfBook {
            best_bid: Decimal::new(50, 2),
            best_ask: Decimal::new(51, 2),
            best_bid_size: Decimal::new(10, 0),
            best_ask_size: Decimal::new(10, 0),
        };
        let leg_b_book = TopOfBook {
            best_bid: Decimal::new(50, 2),
            best_ask: Decimal::new(51, 2),
            best_bid_size: Decimal::new(10, 0),
            best_ask_size: Decimal::new(10, 0),
        };

        let (opp, meta) = build_complement_monitor_exit_opportunity(
            "run-1",
            &position,
            &leg_a_book,
            &leg_b_book,
            ComplementExitPolicy {
                fee_bps: 0,
                exit_target_sum: Decimal::ONE,
                exit_max_hold_ms: 3_600_000,
                monitor_poll_interval_ms: COMPLEMENT_MONITOR_MIN_REFRESH_INTERVAL_MS,
            },
            1,
            2_000,
        )
        .expect("target should trigger exit opportunity");

        assert_eq!(meta.trigger, "implied_bid_target");
        assert!(!meta.force_exit);
        assert_eq!(opp.strategy_id, "complement_arb_v1");
        assert_eq!(opp.market_id, "token-a");
        assert_eq!(opp.edge_bps, meta.raw_edge_after_fee_bps);
        assert_eq!(
            opp.typed_payload().signal.side,
            Some(domain::OpportunitySide::Sell)
        );
        assert!(!opp.typed_payload().signal.force_exit);
        assert_eq!(opp.typed_payload().signal.bundle_legs.len(), 2);
    }

    #[test]
    fn build_complement_monitor_exit_opportunity_marks_force_exit_and_keeps_negative_edge() {
        let position = ComplementTrackedPosition {
            pair_key: "token-a|token-b".to_string(),
            strategy_id: "complement_arb_v1".to_string(),
            market_slug: Some("btc-updown-5m".to_string()),
            leg_a_market_id: "token-a".to_string(),
            leg_b_market_id: "token-b".to_string(),
            entry_cost: Decimal::new(105, 2),
            remaining_size: Decimal::ONE,
            opened_ts_ms: 1_000,
            pair_end_ts_ms: Some(1_500),
            pending_exit: false,
        };
        let leg_a_book = TopOfBook {
            best_bid: Decimal::new(50, 2),
            best_ask: Decimal::new(51, 2),
            best_bid_size: Decimal::new(10, 0),
            best_ask_size: Decimal::new(10, 0),
        };
        let leg_b_book = TopOfBook {
            best_bid: Decimal::new(50, 2),
            best_ask: Decimal::new(51, 2),
            best_bid_size: Decimal::new(10, 0),
            best_ask_size: Decimal::new(10, 0),
        };

        let (opp, meta) = build_complement_monitor_exit_opportunity(
            "run-1",
            &position,
            &leg_a_book,
            &leg_b_book,
            ComplementExitPolicy {
                fee_bps: 0,
                exit_target_sum: Decimal::new(11, 1),
                exit_max_hold_ms: 3_600_000,
                monitor_poll_interval_ms: COMPLEMENT_MONITOR_MIN_REFRESH_INTERVAL_MS,
            },
            7,
            2_000,
        )
        .expect("market_end should trigger force-exit");

        assert_eq!(meta.trigger, "market_end");
        assert!(meta.force_exit);
        assert!(meta.raw_edge_after_fee_bps < 0);
        assert_eq!(opp.edge_bps, meta.raw_edge_after_fee_bps);
        assert!(opp.typed_payload().signal.force_exit);
        assert_eq!(
            opp.typed_payload().signal.edge_after_fee_bps,
            Some(meta.raw_edge_after_fee_bps)
        );
    }

    #[test]
    fn complement_monitor_scheduler_prioritizes_earliest_deadline() {
        let mk_position = |pair_key: &str, opened_ts_ms: i64, pair_end_ts_ms: Option<i64>| {
            ComplementTrackedPosition {
                pair_key: pair_key.to_string(),
                strategy_id: "complement_arb_v1".to_string(),
                market_slug: None,
                leg_a_market_id: format!("{pair_key}-a"),
                leg_b_market_id: format!("{pair_key}-b"),
                entry_cost: Decimal::new(95, 2),
                remaining_size: Decimal::ONE,
                opened_ts_ms,
                pair_end_ts_ms,
                pending_exit: false,
            }
        };

        let mut positions = HashMap::new();
        positions.insert("late".to_string(), mk_position("late", 1_000, Some(20_000)));
        positions.insert(
            "urgent".to_string(),
            mk_position("urgent", 9_000, Some(10_100)),
        );
        positions.insert(
            "not-due".to_string(),
            mk_position("not-due", 8_000, Some(10_050)),
        );

        let now_ms = 10_000;
        let mut schedule = HashMap::new();
        schedule.insert("late".to_string(), now_ms - 1);
        schedule.insert("urgent".to_string(), now_ms - 1);
        schedule.insert("not-due".to_string(), now_ms + 5_000);

        let (selected, total_due) = select_due_complement_positions(
            &positions,
            &schedule,
            now_ms,
            ComplementExitPolicy {
                fee_bps: 0,
                exit_target_sum: Decimal::ONE,
                exit_max_hold_ms: 3_600_000,
                monitor_poll_interval_ms: COMPLEMENT_MONITOR_MIN_REFRESH_INTERVAL_MS,
            },
            COMPLEMENT_MONITOR_MAX_WORKERS,
        );
        assert_eq!(total_due, 2);
        assert_eq!(selected.first().map(String::as_str), Some("urgent"));
        assert!(selected.iter().all(|pair_key| pair_key != "not-due"));
    }

    #[test]
    fn closeout_monitor_scheduler_respects_min_refresh_interval() {
        let now_ms = 10_000;
        let market_id = "market-a".to_string();
        let mut positions = HashMap::new();
        positions.insert(
            market_id.clone(),
            CloseoutTrackedPosition {
                market_id: market_id.clone(),
                hedge_market_id: "hedge-a".to_string(),
                strategy_id: "closeout_prob_v1".to_string(),
                market_slug: None,
                entry_price: Decimal::new(80, 2),
                remaining_size: Decimal::ONE,
                opened_ts_ms: 1_000,
                closeout_end_ts_ms: 20_000,
                pending_exit: false,
            },
        );
        let mut schedule = HashMap::new();
        schedule.insert(market_id.clone(), now_ms - 1);

        let (first_selected, _) = select_due_closeout_positions(&positions, &schedule, now_ms);
        assert_eq!(first_selected, vec![market_id.clone()]);

        reserve_next_monitor_refresh(
            &mut schedule,
            &market_id,
            now_ms,
            CLOSEOUT_MONITOR_MIN_REFRESH_INTERVAL_MS,
        );
        let blocked_now_ms = now_ms + CLOSEOUT_MONITOR_MIN_REFRESH_INTERVAL_MS as i64 - 1;
        let (blocked_selected, _) =
            select_due_closeout_positions(&positions, &schedule, blocked_now_ms);
        assert!(blocked_selected.is_empty());

        let recheck_now_ms = now_ms + CLOSEOUT_MONITOR_MIN_REFRESH_INTERVAL_MS as i64;
        let (recheck_selected, _) =
            select_due_closeout_positions(&positions, &schedule, recheck_now_ms);
        assert_eq!(recheck_selected, vec![market_id]);
    }

    #[test]
    fn closeout_monitor_scheduler_caps_parallel_positions_per_tick() {
        let now_ms = 5_000;
        let total_positions = CLOSEOUT_MONITOR_MAX_WORKERS + 3;
        let mut positions = HashMap::new();
        let mut schedule = HashMap::new();

        for idx in 0..total_positions {
            let market_id = format!("market-{idx:02}");
            positions.insert(
                market_id.clone(),
                CloseoutTrackedPosition {
                    market_id: market_id.clone(),
                    hedge_market_id: format!("hedge-{idx:02}"),
                    strategy_id: "closeout_prob_v1".to_string(),
                    market_slug: None,
                    entry_price: Decimal::new(80, 2),
                    remaining_size: Decimal::ONE,
                    opened_ts_ms: 1_000,
                    closeout_end_ts_ms: 10_000 + idx as i64,
                    pending_exit: false,
                },
            );
            schedule.insert(market_id, now_ms - 1);
        }

        let (selected, total_due) = select_due_closeout_positions(&positions, &schedule, now_ms);
        assert_eq!(total_due, total_positions);
        assert_eq!(selected.len(), CLOSEOUT_MONITOR_MAX_WORKERS);
    }

    fn tmp_snapshot_path(prefix: &str) -> PathBuf {
        let mut path = std::env::temp_dir();
        path.push(format!(
            "{prefix}_{}_{}.json",
            std::process::id(),
            Uuid::new_v4()
        ));
        path
    }

    #[tokio::test]
    async fn load_closeout_positions_state_resets_pending_when_run_changes() {
        let path = tmp_snapshot_path("ab036_closeout_state");
        let snapshot = CloseoutPositionStateSnapshot {
            run_id: "run-old".to_string(),
            positions: vec![CloseoutTrackedPosition {
                market_id: "token-yes".to_string(),
                hedge_market_id: "token-no".to_string(),
                strategy_id: "closeout_prob_v1".to_string(),
                market_slug: Some("btc-closeout".to_string()),
                entry_price: Decimal::new(83, 2),
                remaining_size: Decimal::new(2, 0),
                opened_ts_ms: 1_000,
                closeout_end_ts_ms: 2_000,
                pending_exit: true,
            }],
        };
        tokio::fs::write(
            &path,
            serde_json::to_vec(&snapshot).expect("serialize snapshot"),
        )
        .await
        .expect("write snapshot");

        let recovered = load_closeout_positions_state("run-new", path.as_path(), "test").await;
        let recovered_position = recovered
            .get("token-yes")
            .expect("closeout position must be recovered");
        assert_eq!(recovered.len(), 1);
        assert_eq!(recovered_position.remaining_size, Decimal::new(2, 0));
        assert!(!recovered_position.pending_exit);

        let open_positions = rebuild_closeout_open_positions(&recovered);
        assert_eq!(
            open_positions.get("token-yes").copied(),
            Some(Decimal::new(2, 0))
        );

        let _ = tokio::fs::remove_file(&path).await;
    }

    #[tokio::test]
    async fn load_complement_positions_state_skips_invalid_and_duplicate_items() {
        let path = tmp_snapshot_path("ab036_complement_state");
        let snapshot = ComplementPositionStateSnapshot {
            run_id: "run-old".to_string(),
            positions: vec![
                ComplementTrackedPosition {
                    pair_key: "token-a|token-b".to_string(),
                    strategy_id: "complement_arb_v1".to_string(),
                    market_slug: Some("btc-updown-5m".to_string()),
                    leg_a_market_id: "token-a".to_string(),
                    leg_b_market_id: "token-b".to_string(),
                    entry_cost: Decimal::new(95, 2),
                    remaining_size: Decimal::new(3, 0),
                    opened_ts_ms: 1_000,
                    pair_end_ts_ms: Some(2_000),
                    pending_exit: true,
                },
                ComplementTrackedPosition {
                    pair_key: "token-a|token-b".to_string(),
                    strategy_id: "complement_arb_v1".to_string(),
                    market_slug: Some("btc-updown-5m".to_string()),
                    leg_a_market_id: "token-a".to_string(),
                    leg_b_market_id: "token-b".to_string(),
                    entry_cost: Decimal::new(95, 2),
                    remaining_size: Decimal::new(1, 0),
                    opened_ts_ms: 1_500,
                    pair_end_ts_ms: Some(2_500),
                    pending_exit: false,
                },
                ComplementTrackedPosition {
                    pair_key: "token-x|token-y".to_string(),
                    strategy_id: "complement_arb_v1".to_string(),
                    market_slug: Some("btc-updown-5m".to_string()),
                    leg_a_market_id: "token-x".to_string(),
                    leg_b_market_id: "token-y".to_string(),
                    entry_cost: Decimal::new(95, 2),
                    remaining_size: Decimal::ZERO,
                    opened_ts_ms: 1_500,
                    pair_end_ts_ms: Some(2_500),
                    pending_exit: false,
                },
            ],
        };
        tokio::fs::write(
            &path,
            serde_json::to_vec(&snapshot).expect("serialize snapshot"),
        )
        .await
        .expect("write snapshot");

        let recovered = load_complement_positions_state("run-new", path.as_path(), "test").await;
        let recovered_position = recovered
            .get("token-a|token-b")
            .expect("complement position must be recovered");
        assert_eq!(recovered.len(), 1);
        assert_eq!(recovered_position.remaining_size, Decimal::new(3, 0));
        assert!(!recovered_position.pending_exit);

        let open_positions = rebuild_complement_open_positions(&recovered);
        assert_eq!(
            open_positions.get("token-a|token-b").copied(),
            Some(Decimal::new(3, 0))
        );

        let _ = tokio::fs::remove_file(&path).await;
    }

    #[tokio::test]
    async fn sync_complement_monitor_with_executions_registers_buy_fill() {
        let pending = ComplementPendingOrder {
            pair_key: "token-a|token-b".to_string(),
            strategy_id: "complement_arb_v1".to_string(),
            market_slug: Some("btc-updown-5m".to_string()),
            side: ComplementOrderSide::Buy,
            leg_a_market_id: "token-a".to_string(),
            leg_b_market_id: "token-b".to_string(),
            leg_a_entry_price: Decimal::new(43, 2),
            leg_b_entry_price: Decimal::new(55, 2),
            order_size: Decimal::ONE,
            pair_end_ts_ms: None,
        };
        let executions = vec![
            domain::ExecutionEvent {
                execution_event_id: "exec:o1:leg-a:filled".to_string(),
                opportunity_id: "opp-1".to_string(),
                strategy_id: "complement_arb_v1".to_string(),
                market_id: "token-a".to_string(),
                market_slug: None,
                order_id: "order-opp-1:leg-1:token-a".to_string(),
                order_size: Decimal::ONE,
                status: domain::ExecutionStatus::Filled,
                filled_size: Decimal::ONE,
                avg_fill_price: Some(Decimal::new(43, 2)),
                fee: Decimal::ZERO,
                pnl_estimate: Decimal::ZERO,
                error_code: None,
                ts_execution_ms: 1,
            },
            domain::ExecutionEvent {
                execution_event_id: "exec:o1:leg-b:filled".to_string(),
                opportunity_id: "opp-1".to_string(),
                strategy_id: "complement_arb_v1".to_string(),
                market_id: "token-b".to_string(),
                market_slug: None,
                order_id: "order-opp-1:leg-2:token-b".to_string(),
                order_size: Decimal::ONE,
                status: domain::ExecutionStatus::Filled,
                filled_size: Decimal::ONE,
                avg_fill_price: Some(Decimal::new(55, 2)),
                fee: Decimal::ZERO,
                pnl_estimate: Decimal::ZERO,
                error_code: None,
                ts_execution_ms: 1,
            },
        ];
        let (tx, mut rx) = mpsc::channel(4);
        let mut open_positions: HashMap<String, Decimal> = HashMap::new();

        let repair_plans = sync_complement_monitor_with_executions(
            "run-1",
            &executions,
            "opp-1",
            &pending,
            &mut open_positions,
            Some(&tx),
        )
        .await;
        assert!(repair_plans.is_empty());

        assert_eq!(
            open_positions.get("token-a|token-b").copied(),
            Some(Decimal::ONE)
        );

        match rx.recv().await {
            Some(ComplementMonitorCommand::RegisterBuyFill {
                pair_key,
                filled_size,
                ..
            }) => {
                assert_eq!(pair_key, "token-a|token-b");
                assert_eq!(filled_size, Decimal::ONE);
            }
            other => panic!("unexpected command: {other:?}"),
        }
    }

    #[tokio::test]
    async fn sync_complement_monitor_with_executions_builds_repair_plan_for_unbalanced_buy() {
        let pending = ComplementPendingOrder {
            pair_key: "token-a|token-b".to_string(),
            strategy_id: "complement_arb_v1".to_string(),
            market_slug: Some("btc-updown-5m".to_string()),
            side: ComplementOrderSide::Buy,
            leg_a_market_id: "token-a".to_string(),
            leg_b_market_id: "token-b".to_string(),
            leg_a_entry_price: Decimal::new(43, 2),
            leg_b_entry_price: Decimal::new(55, 2),
            order_size: Decimal::ONE,
            pair_end_ts_ms: None,
        };
        let executions = vec![
            domain::ExecutionEvent {
                execution_event_id: "exec:buy-1:leg-a:filled".to_string(),
                opportunity_id: "opp-buy-1".to_string(),
                strategy_id: "complement_arb_v1".to_string(),
                market_id: "token-a".to_string(),
                market_slug: None,
                order_id: "order-opp-buy-1:leg-1:token-a".to_string(),
                order_size: Decimal::ONE,
                status: domain::ExecutionStatus::Filled,
                filled_size: Decimal::ONE,
                avg_fill_price: Some(Decimal::new(43, 2)),
                fee: Decimal::ZERO,
                pnl_estimate: Decimal::ZERO,
                error_code: None,
                ts_execution_ms: 10,
            },
            domain::ExecutionEvent {
                execution_event_id: "exec:buy-1:leg-b:cancelled".to_string(),
                opportunity_id: "opp-buy-1".to_string(),
                strategy_id: "complement_arb_v1".to_string(),
                market_id: "token-b".to_string(),
                market_slug: None,
                order_id: "order-opp-buy-1:leg-2:token-b".to_string(),
                order_size: Decimal::ONE,
                status: domain::ExecutionStatus::Cancelled,
                filled_size: Decimal::new(4, 1),
                avg_fill_price: Some(Decimal::new(55, 2)),
                fee: Decimal::ZERO,
                pnl_estimate: Decimal::ZERO,
                error_code: Some("EXECUTION_UNFILLED_REMAINDER".to_string()),
                ts_execution_ms: 11,
            },
        ];
        let (tx, mut rx) = mpsc::channel(4);
        let mut open_positions: HashMap<String, Decimal> = HashMap::new();

        let repair_plans = sync_complement_monitor_with_executions(
            "run-1",
            &executions,
            "opp-buy-1",
            &pending,
            &mut open_positions,
            Some(&tx),
        )
        .await;

        assert_eq!(repair_plans.len(), 1);
        let plan = &repair_plans[0];
        assert_eq!(plan.trigger, ComplementRepairTrigger::UnbalancedBuyFill);
        assert_eq!(
            plan.trigger.reason_code(),
            COMPLEMENT_REPAIR_CODE_UNBALANCED_BUY_FILL
        );
        assert_eq!(plan.exposed_market_id, "token-a");
        assert_eq!(plan.exposed_size, Decimal::new(6, 1));
        assert_eq!(
            open_positions.get("token-a|token-b").copied(),
            Some(Decimal::new(4, 1))
        );

        match rx.recv().await {
            Some(ComplementMonitorCommand::RegisterBuyFill {
                pair_key,
                filled_size,
                ..
            }) => {
                assert_eq!(pair_key, "token-a|token-b");
                assert_eq!(filled_size, Decimal::new(4, 1));
            }
            other => panic!("unexpected command: {other:?}"),
        }
    }

    #[tokio::test]
    async fn sync_complement_monitor_with_executions_builds_repair_plan_for_unbalanced_sell() {
        let pending = ComplementPendingOrder {
            pair_key: "token-a|token-b".to_string(),
            strategy_id: "complement_arb_v1".to_string(),
            market_slug: Some("btc-updown-5m".to_string()),
            side: ComplementOrderSide::Sell,
            leg_a_market_id: "token-a".to_string(),
            leg_b_market_id: "token-b".to_string(),
            leg_a_entry_price: Decimal::new(48, 2),
            leg_b_entry_price: Decimal::new(52, 2),
            order_size: Decimal::ONE,
            pair_end_ts_ms: None,
        };
        let executions = vec![
            domain::ExecutionEvent {
                execution_event_id: "exec:sell-1:leg-a:filled".to_string(),
                opportunity_id: "opp-sell-1".to_string(),
                strategy_id: "complement_arb_v1".to_string(),
                market_id: "token-a".to_string(),
                market_slug: None,
                order_id: "order-opp-sell-1:leg-1:token-a".to_string(),
                order_size: Decimal::ONE,
                status: domain::ExecutionStatus::Filled,
                filled_size: Decimal::ONE,
                avg_fill_price: Some(Decimal::new(51, 2)),
                fee: Decimal::ZERO,
                pnl_estimate: Decimal::ZERO,
                error_code: None,
                ts_execution_ms: 20,
            },
            domain::ExecutionEvent {
                execution_event_id: "exec:sell-1:leg-b:cancelled".to_string(),
                opportunity_id: "opp-sell-1".to_string(),
                strategy_id: "complement_arb_v1".to_string(),
                market_id: "token-b".to_string(),
                market_slug: None,
                order_id: "order-opp-sell-1:leg-2:token-b".to_string(),
                order_size: Decimal::ONE,
                status: domain::ExecutionStatus::Cancelled,
                filled_size: Decimal::new(4, 1),
                avg_fill_price: Some(Decimal::new(51, 2)),
                fee: Decimal::ZERO,
                pnl_estimate: Decimal::ZERO,
                error_code: Some("EXECUTION_UNFILLED_REMAINDER".to_string()),
                ts_execution_ms: 21,
            },
        ];
        let (tx, mut rx) = mpsc::channel(4);
        let mut open_positions: HashMap<String, Decimal> = HashMap::new();
        open_positions.insert("token-a|token-b".to_string(), Decimal::ONE);

        let repair_plans = sync_complement_monitor_with_executions(
            "run-1",
            &executions,
            "opp-sell-1",
            &pending,
            &mut open_positions,
            Some(&tx),
        )
        .await;

        assert_eq!(repair_plans.len(), 1);
        let plan = &repair_plans[0];
        assert_eq!(plan.trigger, ComplementRepairTrigger::UnbalancedSellFill);
        assert_eq!(
            plan.trigger.reason_code(),
            COMPLEMENT_REPAIR_CODE_UNBALANCED_SELL_FILL
        );
        assert_eq!(plan.exposed_market_id, "token-b");
        assert_eq!(plan.exposed_size, Decimal::new(6, 1));
        assert_eq!(
            open_positions.get("token-a|token-b").copied(),
            Some(Decimal::new(6, 1))
        );

        match rx.recv().await {
            Some(ComplementMonitorCommand::ApplySellFill {
                pair_key,
                filled_size,
            }) => {
                assert_eq!(pair_key, "token-a|token-b");
                assert_eq!(filled_size, Decimal::new(4, 1));
            }
            other => panic!("unexpected command: {other:?}"),
        }
    }

    #[test]
    fn summarize_closeout_order_execution_uses_max_filled_and_terminal_status() {
        let events = vec![
            domain::ExecutionEvent {
                execution_event_id: "exec:o1:accepted".to_string(),
                opportunity_id: "opp-1".to_string(),
                strategy_id: "closeout_prob_v1".to_string(),
                market_id: "m1".to_string(),
                market_slug: None,
                order_id: "o1".to_string(),
                order_size: Decimal::ONE,
                status: domain::ExecutionStatus::Accepted,
                filled_size: Decimal::ZERO,
                avg_fill_price: None,
                fee: Decimal::ZERO,
                pnl_estimate: Decimal::ZERO,
                error_code: None,
                ts_execution_ms: 10,
            },
            domain::ExecutionEvent {
                execution_event_id: "exec:o1:partial".to_string(),
                opportunity_id: "opp-1".to_string(),
                strategy_id: "closeout_prob_v1".to_string(),
                market_id: "m1".to_string(),
                market_slug: None,
                order_id: "o1".to_string(),
                order_size: Decimal::ONE,
                status: domain::ExecutionStatus::PartialFill,
                filled_size: Decimal::new(4, 1),
                avg_fill_price: Some(Decimal::new(95, 2)),
                fee: Decimal::ZERO,
                pnl_estimate: Decimal::ZERO,
                error_code: None,
                ts_execution_ms: 11,
            },
            domain::ExecutionEvent {
                execution_event_id: "exec:o1:cancelled".to_string(),
                opportunity_id: "opp-1".to_string(),
                strategy_id: "closeout_prob_v1".to_string(),
                market_id: "m1".to_string(),
                market_slug: None,
                order_id: "o1".to_string(),
                order_size: Decimal::ONE,
                status: domain::ExecutionStatus::Cancelled,
                filled_size: Decimal::new(4, 1),
                avg_fill_price: Some(Decimal::new(95, 2)),
                fee: Decimal::ZERO,
                pnl_estimate: Decimal::ZERO,
                error_code: Some("EXECUTION_UNFILLED_REMAINDER".to_string()),
                ts_execution_ms: 12,
            },
        ];

        let summary = summarize_closeout_order_execution(&events, "o1");
        assert_eq!(summary.filled_size, Decimal::new(4, 1));
        assert_eq!(summary.avg_fill_price, Some(Decimal::new(95, 2)));
        assert_eq!(
            summary.terminal_status,
            Some(domain::ExecutionStatus::Cancelled)
        );
    }

    #[tokio::test]
    async fn exit_recovery_capital_recycle_path_is_regression_guarded() {
        #[derive(Clone, Copy)]
        enum ExitTriggerCase {
            Target,
            MaxHold,
            MarketEnd,
        }

        impl ExitTriggerCase {
            fn as_str(self) -> &'static str {
                match self {
                    Self::Target => "target",
                    Self::MaxHold => "max_hold",
                    Self::MarketEnd => "market_end",
                }
            }
        }

        fn build_complement_buy_opportunity(
            run_id: &str,
            trigger: ExitTriggerCase,
        ) -> domain::OpportunityEvent {
            let opportunity_id = format!("ab038-buy-{}-{}", trigger.as_str(), Uuid::new_v4());
            domain::OpportunityEvent {
                opportunity_id,
                run_id: run_id.to_string(),
                strategy_id: "complement_arb_v1".to_string(),
                market_id: "token-a".to_string(),
                edge_bps: 20,
                confidence: Decimal::new(80, 2),
                reason: format!("ab038 buy seed trigger={}", trigger.as_str()),
                inputs: serde_json::json!({
                    "runtime": {
                        "market_slug": format!("ab038-{}", trigger.as_str()),
                        "active_market_end_ts_ms": {
                            "token-a": 9_999_999_999_999_i64,
                            "token-b": 9_999_999_999_999_i64,
                        }
                    },
                    "signal": {
                        "side": "buy",
                        "force_exit": false,
                        "edge_after_fee_bps": 20,
                        "gross_edge_bps": 20,
                        "bundle_legs": [
                            {
                                "market_id": "token-a",
                                "side": "buy",
                                "entry_price": "0.49",
                                "gross_edge_bps": 20,
                                "edge_after_fee_bps": 20,
                                "suggested_size": "1.0",
                                "ttl_ms": 2000,
                                "market_snapshot": {
                                    "best_bid": "0.48",
                                    "best_ask": "0.49",
                                    "bid_size": "0.0",
                                    "ask_size": "50.0"
                                }
                            },
                            {
                                "market_id": "token-b",
                                "side": "buy",
                                "entry_price": "0.49",
                                "gross_edge_bps": 20,
                                "edge_after_fee_bps": 20,
                                "suggested_size": "1.0",
                                "ttl_ms": 2000,
                                "market_snapshot": {
                                    "best_bid": "0.48",
                                    "best_ask": "0.49",
                                    "bid_size": "0.0",
                                    "ask_size": "50.0"
                                }
                            }
                        ],
                    },
                    "pair": {
                        "slug": format!("ab038-{}", trigger.as_str()),
                        "end_ts_ms": 9_999_999_999_999_i64,
                    }
                }),
                ts_decision_ms: domain::now_ms(),
            }
        }

        for trigger in [
            ExitTriggerCase::Target,
            ExitTriggerCase::MaxHold,
            ExitTriggerCase::MarketEnd,
        ] {
            let run_id = format!("ab038-run-{}", Uuid::new_v4());
            let mut output_path = std::env::temp_dir();
            output_path.push(format!("ab038_{}_{}.jsonl", trigger.as_str(), run_id));
            let output_path_str = output_path
                .to_str()
                .expect("temp output path should be utf-8")
                .to_string();
            let store = JsonlEventStore::new(&output_path)
                .await
                .expect("store should be created");
            let mut execution = PaperExecutionEngine::new(0, Decimal::ONE);
            let risk_cfg = RiskGuardConfig {
                initial_capital: Decimal::new(2, 0),
                max_order_size: Decimal::ONE,
                max_total_exposure: Decimal::new(10, 0),
                cooldown_ms: 0,
                market_reentry_lock_ms: 0,
                circuit_breaker_rejections: 10,
            };
            let mut risk_guard = RiskGuard::new(risk_cfg.initial_capital);
            let cfg = AppConfig {
                run_mode: RunMode::LowLatency,
                source: MarketSource::Mock,
                market_select_mode: MarketSelectMode::Manual,
                market_ids: vec!["token-a".to_string(), "token-b".to_string()],
                strategies: vec!["complement_arb_v1".to_string()],
                market_slug: Some(format!("ab038-{}", trigger.as_str())),
                market_ws_url: "ws://example".to_string(),
                market_rest_url: "http://example".to_string(),
                max_events: -1,
                event_delay_ms: 0,
                heartbeat_interval_ms: 10_000,
                emit_business_logs: false,
                simulate_disconnect_every: 0,
                min_edge_bps: 1,
                order_size: Decimal::ONE,
                fee_bps: 0,
                risk_initial_capital: risk_cfg.initial_capital,
                risk_max_order_size: risk_cfg.max_order_size,
                risk_max_total_exposure: risk_cfg.max_total_exposure,
                risk_cooldown_ms: risk_cfg.cooldown_ms,
                risk_market_reentry_lock_ms: risk_cfg.market_reentry_lock_ms,
                risk_circuit_breaker_rejections: risk_cfg.circuit_breaker_rejections,
                data_integrity_alert_rate: DEFAULT_DATA_INTEGRITY_ALERT_RATE,
                data_integrity_alert_min_samples: DEFAULT_DATA_INTEGRITY_ALERT_MIN_SAMPLES,
                data_integrity_alert_consecutive: DEFAULT_DATA_INTEGRITY_ALERT_CONSECUTIVE,
                scan_market_limit: DEFAULT_SCAN_MARKET_LIMIT,
                scan_top_volume: DEFAULT_SCAN_TOP_VOLUME,
                scan_max_workers: DEFAULT_SCAN_MAX_WORKERS,
                scan_interval_ms: DEFAULT_SCAN_INTERVAL_MS,
                scan_adaptive_max_interval_ms: DEFAULT_SCAN_ADAPTIVE_MAX_INTERVAL_MS,
                scan_min_edge_bps: DEFAULT_SCAN_MIN_EDGE_BPS,
                scan_candidate_pool_size: DEFAULT_SCAN_CANDIDATE_POOL_SIZE,
                scan_switch_min_improvement_bps: DEFAULT_SCAN_SWITCH_MIN_IMPROVEMENT_BPS,
                scan_request_timeout_ms: DEFAULT_SCAN_REQUEST_TIMEOUT_MS,
                book_request_budget_rps: DEFAULT_BOOK_REQUEST_BUDGET_RPS,
                book_request_budget_burst: DEFAULT_BOOK_REQUEST_BUDGET_BURST,
                complement_exit_target_sum: Decimal::ONE,
                complement_exit_max_hold_ms: DEFAULT_COMPLEMENT_EXIT_MAX_HOLD_MS,
                background_task_restart_base_delay_ms:
                    DEFAULT_BACKGROUND_TASK_RESTART_BASE_DELAY_MS,
                background_task_restart_max_delay_ms: DEFAULT_BACKGROUND_TASK_RESTART_MAX_DELAY_MS,
                output_path: output_path_str.clone(),
            };
            let market_option_labels: MarketOptionLabelMap = HashMap::new();
            let execution_ctx = ExecutionContext {
                run_id: run_id.clone(),
            };
            let env = OpportunityProcessEnv {
                run_id: &run_id,
                cfg: &cfg,
                market_option_labels: &market_option_labels,
                persist_full_events: false,
                business_logs_enabled: false,
                store: &store,
                execution_ctx: &execution_ctx,
                risk_cfg: &risk_cfg,
                closeout_monitor_command_tx: None,
                complement_monitor_command_tx: None,
            };
            let mut stats = RunStats::default();
            let mut closeout_pending_orders: HashMap<String, CloseoutPendingOrder> = HashMap::new();
            let mut closeout_open_positions: HashMap<String, Decimal> = HashMap::new();
            let mut complement_open_positions: HashMap<String, Decimal> = HashMap::new();
            let mut complement_frozen_pairs: HashMap<String, ComplementFrozenPairState> =
                HashMap::new();

            let buy_opp = build_complement_buy_opportunity(&run_id, trigger);
            let mut buy_state = OpportunityProcessState {
                closeout_pending_orders: &mut closeout_pending_orders,
                closeout_open_positions: &mut closeout_open_positions,
                complement_open_positions: &mut complement_open_positions,
                complement_frozen_pairs: &mut complement_frozen_pairs,
            };
            process_opportunity_event(
                &env,
                buy_opp,
                &mut execution,
                &mut risk_guard,
                &mut stats,
                &mut buy_state,
            )
            .await
            .expect("buy path should process");
            assert_eq!(
                complement_open_positions.get("token-a|token-b").copied(),
                Some(Decimal::ONE)
            );
            assert_eq!(
                risk_guard.available_capital(),
                Decimal::ZERO,
                "buy fill should consume configured initial capital"
            );

            let (entry_cost, opened_ts_ms, pair_end_ts_ms, expected_trigger, now_ms) = match trigger
            {
                ExitTriggerCase::Target => (
                    Decimal::new(98, 2),
                    1_000_i64,
                    Some(9_999_999_999_999_i64),
                    "implied_bid_target",
                    2_000_i64,
                ),
                ExitTriggerCase::MaxHold => (
                    Decimal::new(105, 2),
                    1_000_i64,
                    Some(9_999_999_999_999_i64),
                    "max_hold",
                    1_000 + DEFAULT_COMPLEMENT_EXIT_MAX_HOLD_MS as i64 + 1,
                ),
                ExitTriggerCase::MarketEnd => (
                    Decimal::new(105, 2),
                    1_000_i64,
                    Some(1_500_i64),
                    "market_end",
                    2_000_i64,
                ),
            };
            let tracked_position = ComplementTrackedPosition {
                pair_key: "token-a|token-b".to_string(),
                strategy_id: "complement_arb_v1".to_string(),
                market_slug: Some(format!("ab038-{}", trigger.as_str())),
                leg_a_market_id: "token-a".to_string(),
                leg_b_market_id: "token-b".to_string(),
                entry_cost,
                remaining_size: Decimal::ONE,
                opened_ts_ms,
                pair_end_ts_ms,
                pending_exit: false,
            };
            let mut tracked_positions = HashMap::new();
            tracked_positions.insert(tracked_position.pair_key.clone(), tracked_position.clone());
            let snapshot_path = complement_state_snapshot_path(&output_path_str);
            persist_complement_positions_state(
                snapshot_path.as_path(),
                &run_id,
                &tracked_positions,
            )
            .await
            .expect("snapshot should persist");
            let recovered_positions =
                load_complement_positions_state(&run_id, snapshot_path.as_path(), "test_restart")
                    .await;
            complement_open_positions = rebuild_complement_open_positions(&recovered_positions);
            assert_eq!(
                complement_open_positions.get("token-a|token-b").copied(),
                Some(Decimal::ONE),
                "recovery should restore open position gate"
            );

            let leg_a_book = TopOfBook {
                best_bid: Decimal::new(50, 2),
                best_ask: Decimal::new(51, 2),
                best_bid_size: Decimal::new(50, 0),
                best_ask_size: Decimal::ZERO,
            };
            let leg_b_book = TopOfBook {
                best_bid: Decimal::new(50, 2),
                best_ask: Decimal::new(51, 2),
                best_bid_size: Decimal::new(50, 0),
                best_ask_size: Decimal::ZERO,
            };
            let (sell_opp, signal_meta) = build_complement_monitor_exit_opportunity(
                &run_id,
                &tracked_position,
                &leg_a_book,
                &leg_b_book,
                ComplementExitPolicy {
                    fee_bps: 0,
                    exit_target_sum: if matches!(trigger, ExitTriggerCase::Target) {
                        Decimal::ONE
                    } else {
                        Decimal::new(11, 1)
                    },
                    exit_max_hold_ms: DEFAULT_COMPLEMENT_EXIT_MAX_HOLD_MS,
                    monitor_poll_interval_ms: COMPLEMENT_MONITOR_MIN_REFRESH_INTERVAL_MS,
                },
                1,
                now_ms,
            )
            .expect("exit opportunity should be emitted");
            assert_eq!(signal_meta.trigger, expected_trigger);

            let mut sell_state = OpportunityProcessState {
                closeout_pending_orders: &mut closeout_pending_orders,
                closeout_open_positions: &mut closeout_open_positions,
                complement_open_positions: &mut complement_open_positions,
                complement_frozen_pairs: &mut complement_frozen_pairs,
            };
            process_opportunity_event(
                &env,
                sell_opp.clone(),
                &mut execution,
                &mut risk_guard,
                &mut stats,
                &mut sell_state,
            )
            .await
            .expect("sell exit should process");
            assert!(
                complement_open_positions
                    .get("token-a|token-b")
                    .copied()
                    .unwrap_or(Decimal::ZERO)
                    <= Decimal::ZERO,
                "first sell should close recovered open position"
            );
            assert!(
                risk_guard.available_capital() > Decimal::ZERO,
                "sell exit should recycle capital from zero to positive"
            );

            let execution_events_after_first_sell = stats.execution_events;
            let mut duplicate_sell_state = OpportunityProcessState {
                closeout_pending_orders: &mut closeout_pending_orders,
                closeout_open_positions: &mut closeout_open_positions,
                complement_open_positions: &mut complement_open_positions,
                complement_frozen_pairs: &mut complement_frozen_pairs,
            };
            process_opportunity_event(
                &env,
                sell_opp,
                &mut execution,
                &mut risk_guard,
                &mut stats,
                &mut duplicate_sell_state,
            )
            .await
            .expect("duplicate sell should be safely skipped");
            assert_eq!(
                stats.execution_events, execution_events_after_first_sell,
                "duplicate sell after recovery must not emit duplicate executions"
            );

            store
                .flush(1_000)
                .await
                .expect("store flush should succeed");
            let _ = tokio::fs::remove_file(&snapshot_path).await;
            let _ = tokio::fs::remove_file(&output_path).await;
        }
    }

    #[test]
    fn resolve_market_from_records_extracts_token_ids() {
        let records = vec![GammaMarketRecord {
            id: None,
            slug: Some(serde_json::json!("my-market")),
            question: Some(serde_json::json!("Q")),
            description: None,
            outcomes: Some(serde_json::json!("[\"Yes\",\"No\"]")),
            clob_token_ids: Some(serde_json::json!("[\"id-yes\",\"id-no\"]")),
            events: None,
            end_date: None,
            accepting_orders: None,
            closed: None,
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
            id: None,
            slug: Some(serde_json::json!("other-market")),
            question: None,
            description: None,
            outcomes: Some(serde_json::json!("[\"Yes\",\"No\"]")),
            clob_token_ids: Some(serde_json::json!("[\"id-yes\",\"id-no\"]")),
            events: None,
            end_date: None,
            accepting_orders: None,
            closed: None,
            volume_24h: None,
        }];

        let err = resolve_market_from_records(&records, "missing-market")
            .expect_err("should fail on unknown slug");
        assert!(err.to_string().contains("market slug not found"));
    }

    #[test]
    fn collect_unique_scan_tokens_reuses_duplicate_legs() {
        let seeds = vec![
            ScanSeed {
                slug: "slug-a".to_string(),
                question: "q-a".to_string(),
                volume_24h: 10.0,
                token_leg_a: "token-a".to_string(),
                token_leg_b: "token-b".to_string(),
                outcome_leg_a: None,
                outcome_leg_b: None,
                end_ts_ms: None,
            },
            ScanSeed {
                slug: "slug-b".to_string(),
                question: "q-b".to_string(),
                volume_24h: 9.0,
                token_leg_a: "token-a".to_string(),
                token_leg_b: "token-c".to_string(),
                outcome_leg_a: None,
                outcome_leg_b: None,
                end_ts_ms: None,
            },
        ];

        let (unique_tokens, reused_token_lookups) = collect_unique_scan_tokens(&seeds);
        assert_eq!(
            unique_tokens,
            vec![
                "token-a".to_string(),
                "token-b".to_string(),
                "token-c".to_string()
            ]
        );
        assert_eq!(reused_token_lookups, 1);
    }

    #[test]
    fn scan_worker_caps_apply_by_mode() {
        let cfg = AppConfig {
            scan_max_workers: 16,
            ..AppConfig::default()
        };

        assert_eq!(
            scan_base_worker_limit(&cfg, AutoScanMode::CloseoutProb),
            CLOSEOUT_SCAN_WORKER_CAP
        );
        assert_eq!(
            scan_base_worker_limit(&cfg, AutoScanMode::ComplementArbMid),
            SHORT_CYCLE_SCAN_WORKER_CAP
        );
        assert_eq!(
            scan_base_worker_limit(&cfg, AutoScanMode::ComplementArb5m),
            SHORT_CYCLE_SCAN_WORKER_CAP
        );
        assert_eq!(
            scan_base_worker_limit(&cfg, AutoScanMode::ComplementArb),
            cfg.scan_max_workers
        );
    }

    #[test]
    fn adaptive_scan_state_load_sheds_on_failures_and_recovers() {
        let cfg = AppConfig::default();
        let mut state = AdaptiveScanState::new(&cfg, AutoScanMode::ComplementArb);
        let initial = state.profile();
        assert_eq!(initial.pressure_level, 0);

        state.register_failure("run-1", "[RATE_LIMIT_ERROR] throttled");
        let pressured = state.profile();
        assert_eq!(pressured.pressure_level, 1);
        assert!(pressured.effective_interval_ms > initial.effective_interval_ms);
        assert!(pressured.effective_workers <= initial.effective_workers);

        state.register_success("run-1", &ScanCycleStats::default());
        let recovered = state.profile();
        assert_eq!(recovered.pressure_level, 0);
        assert_eq!(
            recovered.effective_interval_ms,
            initial.effective_interval_ms
        );
    }

    #[test]
    fn scan_error_classifier_detects_rate_limit_and_timeout() {
        assert!(scan_error_is_rate_limit(
            "gamma request failed: error_code=RATE_LIMIT_ERROR"
        ));
        assert!(!scan_error_is_rate_limit("network broken"));
        assert!(scan_error_is_timeout(
            "request timed out while fetching /book"
        ));
        assert!(scan_error_is_timeout("deadline has elapsed"));
        assert!(!scan_error_is_timeout("connection reset by peer"));
    }

    #[test]
    fn request_health_metrics_compute_expected_ratios() {
        let metrics = compute_request_health_metrics(10, 14, 4, 3, 5, 800);
        assert_eq!(metrics.request_attempts_total, 14);
        assert_eq!(metrics.retry_attempts_total, 4);
        assert_eq!(metrics.rate_limit_attempts_total, 3);
        assert_eq!(metrics.budget_denied_total, 5);
        assert_eq!(metrics.budget_wait_ms_total, 800);
        assert!((metrics.retry_amplification - 1.4).abs() < 1e-9);
        assert!((metrics.rate_limit_ratio - (3.0 / 14.0)).abs() < 1e-9);
        assert!((metrics.budget_denied_ratio - (5.0 / 14.0)).abs() < 1e-9);
    }

    #[test]
    fn merge_top_of_book_fetch_telemetry_accumulates_totals() {
        let mut metrics = RequestHealthMetrics::default();
        merge_top_of_book_fetch_telemetry(
            &mut metrics,
            TopOfBookFetchTelemetry {
                attempts: 3,
                retry_attempts: 2,
                rate_limit_attempts: 1,
                budget_denied_attempts: 2,
                budget_wait_ms_total: 250,
            },
        );
        merge_top_of_book_fetch_telemetry(
            &mut metrics,
            TopOfBookFetchTelemetry {
                attempts: 1,
                retry_attempts: 0,
                rate_limit_attempts: 0,
                budget_denied_attempts: 0,
                budget_wait_ms_total: 0,
            },
        );

        assert_eq!(metrics.request_attempts_total, 4);
        assert_eq!(metrics.retry_attempts_total, 2);
        assert_eq!(metrics.rate_limit_attempts_total, 1);
        assert_eq!(metrics.budget_denied_total, 2);
        assert_eq!(metrics.budget_wait_ms_total, 250);
    }

    #[test]
    fn parse_scan_seed_extracts_first_two_unique_legs() {
        let record = GammaMarketRecord {
            id: None,
            slug: Some(serde_json::json!("scan-market")),
            question: Some(serde_json::json!("Scan Question")),
            description: None,
            outcomes: Some(serde_json::json!("[\"Yes\",\"No\"]")),
            clob_token_ids: Some(serde_json::json!("[\"id-a\",\"id-a\",\"id-b\"]")),
            events: None,
            end_date: None,
            accepting_orders: None,
            closed: None,
            volume_24h: Some(serde_json::json!("77.0")),
        };

        let seed = parse_scan_seed(&record, AutoScanMode::CloseoutProb).expect("seed should parse");
        assert_eq!(seed.token_leg_a, "id-a");
        assert_eq!(seed.token_leg_b, "id-b");
        assert_eq!(seed.outcome_leg_a.as_deref(), Some("Yes"));
        assert_eq!(seed.outcome_leg_b.as_deref(), Some("No"));
        assert_eq!(seed.volume_24h, 77.0);
    }

    #[test]
    fn parse_scan_seed_closeout_rejects_crypto_market() {
        let record = GammaMarketRecord {
            id: None,
            slug: Some(serde_json::json!("will-bitcoin-hit-200k")),
            question: Some(serde_json::json!("Will Bitcoin hit $200k in 2026?")),
            description: None,
            outcomes: Some(serde_json::json!("[\"Yes\",\"No\"]")),
            clob_token_ids: Some(serde_json::json!("[\"id-a\",\"id-b\"]")),
            events: None,
            end_date: None,
            accepting_orders: Some(serde_json::json!(true)),
            closed: Some(serde_json::json!(false)),
            volume_24h: Some(serde_json::json!("77.0")),
        };

        assert!(parse_scan_seed(&record, AutoScanMode::CloseoutProb).is_none());
    }

    #[test]
    fn parse_scan_seed_closeout_rejects_stock_market() {
        let record = GammaMarketRecord {
            id: None,
            slug: Some(serde_json::json!("will-tsla-stock-close-above-600")),
            question: Some(serde_json::json!(
                "Will TSLA stock close above $600 this week?"
            )),
            description: None,
            outcomes: Some(serde_json::json!("[\"Yes\",\"No\"]")),
            clob_token_ids: Some(serde_json::json!("[\"id-a\",\"id-b\"]")),
            events: None,
            end_date: None,
            accepting_orders: Some(serde_json::json!(true)),
            closed: Some(serde_json::json!(false)),
            volume_24h: Some(serde_json::json!("77.0")),
        };

        assert!(parse_scan_seed(&record, AutoScanMode::CloseoutProb).is_none());
    }

    #[test]
    fn parse_scan_seed_complement_keeps_crypto_market() {
        let record = GammaMarketRecord {
            id: None,
            slug: Some(serde_json::json!("will-bitcoin-hit-200k")),
            question: Some(serde_json::json!("Will Bitcoin hit $200k in 2026?")),
            description: None,
            outcomes: Some(serde_json::json!("[\"Yes\",\"No\"]")),
            clob_token_ids: Some(serde_json::json!("[\"id-a\",\"id-b\"]")),
            events: None,
            end_date: None,
            accepting_orders: Some(serde_json::json!(true)),
            closed: Some(serde_json::json!(false)),
            volume_24h: Some(serde_json::json!("77.0")),
        };

        assert!(parse_scan_seed(&record, AutoScanMode::ComplementArb).is_some());
    }

    #[test]
    fn parse_scan_seed_complement_mid_accepts_15m_and_hourly_only() {
        let base = GammaMarketRecord {
            id: None,
            slug: Some(serde_json::json!("btc-up-or-down")),
            question: Some(serde_json::json!("BTC Up or Down")),
            description: None,
            outcomes: Some(serde_json::json!("[\"Yes\",\"No\"]")),
            clob_token_ids: Some(serde_json::json!("[\"id-a\",\"id-b\"]")),
            events: series_events_with_recurrence("15m"),
            end_date: None,
            accepting_orders: Some(serde_json::json!(true)),
            closed: Some(serde_json::json!(false)),
            volume_24h: Some(serde_json::json!("77.0")),
        };

        assert!(parse_scan_seed(&base, AutoScanMode::ComplementArbMid).is_some());

        let hourly = GammaMarketRecord {
            events: series_events_with_recurrence("hourly"),
            ..base.clone()
        };
        assert!(parse_scan_seed(&hourly, AutoScanMode::ComplementArbMid).is_some());

        let five_min = GammaMarketRecord {
            events: series_events_with_recurrence("5m"),
            ..base
        };
        assert!(parse_scan_seed(&five_min, AutoScanMode::ComplementArbMid).is_none());
    }

    #[test]
    fn parse_scan_seed_complement_5m_accepts_only_5m() {
        let base = GammaMarketRecord {
            id: None,
            slug: Some(serde_json::json!("btc-up-or-down")),
            question: Some(serde_json::json!("BTC Up or Down")),
            description: None,
            outcomes: Some(serde_json::json!("[\"Yes\",\"No\"]")),
            clob_token_ids: Some(serde_json::json!("[\"id-a\",\"id-b\"]")),
            events: series_events_with_recurrence("5m"),
            end_date: None,
            accepting_orders: Some(serde_json::json!(true)),
            closed: Some(serde_json::json!(false)),
            volume_24h: Some(serde_json::json!("77.0")),
        };

        assert!(parse_scan_seed(&base, AutoScanMode::ComplementArb5m).is_some());

        let fifteen_min = GammaMarketRecord {
            events: series_events_with_recurrence("15m"),
            ..base
        };
        assert!(parse_scan_seed(&fifteen_min, AutoScanMode::ComplementArb5m).is_none());
    }

    #[test]
    fn apply_short_cycle_scan_contract_enforces_mode_defaults() {
        let mut mid_cfg = AppConfig {
            scan_interval_ms: 20_000,
            scan_request_timeout_ms: 3_000,
            scan_adaptive_max_interval_ms: 60_000,
            ..AppConfig::default()
        };
        apply_short_cycle_scan_contract("run-mid", &mut mid_cfg, AutoScanMode::ComplementArbMid);
        assert_eq!(
            mid_cfg.scan_interval_ms,
            SHORT_CYCLE_MID_BASELINE_INTERVAL_MS
        );
        assert_eq!(
            mid_cfg.scan_request_timeout_ms,
            SHORT_CYCLE_MID_SCAN_TIMEOUT_MS
        );
        assert!(mid_cfg.scan_adaptive_max_interval_ms >= mid_cfg.scan_interval_ms);

        let mut five_cfg = AppConfig {
            scan_interval_ms: 20_000,
            scan_request_timeout_ms: 3_000,
            scan_adaptive_max_interval_ms: 60_000,
            ..AppConfig::default()
        };
        apply_short_cycle_scan_contract("run-5m", &mut five_cfg, AutoScanMode::ComplementArb5m);
        assert_eq!(
            five_cfg.scan_interval_ms,
            SHORT_CYCLE_5M_BASELINE_INTERVAL_MS
        );
        assert_eq!(
            five_cfg.scan_request_timeout_ms,
            SHORT_CYCLE_5M_SCAN_TIMEOUT_MS
        );
        assert!(five_cfg.scan_adaptive_max_interval_ms >= five_cfg.scan_interval_ms);
    }

    #[test]
    fn short_cycle_boundary_plan_matches_document_offsets() {
        let mid_plan = short_cycle_boundary_scan_plan(AutoScanMode::ComplementArbMid)
            .expect("mid mode should expose boundary plan");
        assert_eq!(mid_plan.period_ms, FIFTEEN_MINUTE_BOUNDARY_PERIOD_MS);
        assert_eq!(mid_plan.offsets_ms, SHORT_CYCLE_BOUNDARY_OFFSETS_MS);
        assert_eq!(
            mid_plan.failure_fallback_offset_ms,
            SHORT_CYCLE_BOUNDARY_FAILURE_FALLBACK_OFFSET_MS
        );

        let five_plan = short_cycle_boundary_scan_plan(AutoScanMode::ComplementArb5m)
            .expect("5m mode should expose boundary plan");
        assert_eq!(five_plan.period_ms, FIVE_MINUTE_BOUNDARY_PERIOD_MS);
        assert_eq!(five_plan.offsets_ms, SHORT_CYCLE_BOUNDARY_OFFSETS_MS);
        assert_eq!(
            five_plan.failure_fallback_offset_ms,
            SHORT_CYCLE_BOUNDARY_FAILURE_FALLBACK_OFFSET_MS
        );
    }

    #[test]
    fn scan_fetch_policy_is_tiered_for_short_cycle_modes() {
        let base_cfg = AppConfig {
            scan_request_timeout_ms: 3_000,
            ..AppConfig::default()
        };
        let mid_policy = scan_fetch_policy_for_mode(&base_cfg, AutoScanMode::ComplementArbMid);
        assert_eq!(mid_policy.timeout_ms, SHORT_CYCLE_MID_SCAN_TIMEOUT_MS);
        assert_eq!(mid_policy.max_attempts, SHORT_CYCLE_MID_SCAN_MAX_ATTEMPTS);

        let five_policy = scan_fetch_policy_for_mode(&base_cfg, AutoScanMode::ComplementArb5m);
        assert_eq!(five_policy.timeout_ms, SHORT_CYCLE_5M_SCAN_TIMEOUT_MS);
        assert_eq!(five_policy.max_attempts, SHORT_CYCLE_5M_SCAN_MAX_ATTEMPTS);
    }

    #[test]
    fn complement_monitor_settings_are_tiered_for_short_cycle_modes() {
        let five = complement_monitor_settings_for_mode(Some(AutoScanMode::ComplementArb5m), 3_000);
        assert_eq!(
            five.min_refresh_interval_ms,
            SHORT_CYCLE_5M_MONITOR_MIN_REFRESH_INTERVAL_MS
        );
        assert_eq!(
            five.fetch_policy.timeout_ms,
            SHORT_CYCLE_5M_MONITOR_TIMEOUT_MS
        );
        assert_eq!(
            five.fetch_policy.max_attempts,
            SHORT_CYCLE_5M_MONITOR_MAX_ATTEMPTS
        );

        let mid = complement_monitor_settings_for_mode(Some(AutoScanMode::ComplementArbMid), 3_000);
        assert_eq!(
            mid.min_refresh_interval_ms,
            SHORT_CYCLE_MID_MONITOR_MIN_REFRESH_INTERVAL_MS
        );
        assert_eq!(
            mid.fetch_policy.timeout_ms,
            SHORT_CYCLE_MID_MONITOR_TIMEOUT_MS
        );
        assert_eq!(
            mid.fetch_policy.max_attempts,
            SHORT_CYCLE_MID_MONITOR_MAX_ATTEMPTS
        );
    }

    #[test]
    fn boundary_scan_state_schedules_failure_fallback_and_rolls_forward() {
        let now_ms = 1_771_200_000_000_i64;
        let mut state = BoundaryScanState::new(AutoScanMode::ComplementArb5m, now_ms)
            .expect("5m mode should create boundary scheduler state");
        let boundary_ts_ms = state.boundary_ts_ms;

        state.next_offset_idx = 0;
        state.shot_attempts = 0;
        state.shot_failures = 0;
        state.fallback_due_ts_ms = None;

        for _ in 0..SHORT_CYCLE_BOUNDARY_OFFSETS_MS.len() {
            state.mark_trigger_result(ScanTriggerKind::Boundary, false, now_ms);
        }
        assert_eq!(
            state.fallback_due_ts_ms,
            Some(boundary_ts_ms + SHORT_CYCLE_BOUNDARY_FAILURE_FALLBACK_OFFSET_MS)
        );

        state.mark_trigger_result(
            ScanTriggerKind::BoundaryFailureFallback,
            false,
            boundary_ts_ms + SHORT_CYCLE_BOUNDARY_FAILURE_FALLBACK_OFFSET_MS,
        );
        assert!(state.boundary_ts_ms > boundary_ts_ms);
        assert!(state.fallback_due_ts_ms.is_none());
        assert_eq!(state.shot_attempts, 0);
        assert_eq!(state.shot_failures, 0);
    }

    #[test]
    fn next_scan_trigger_due_prioritizes_boundary_before_baseline() {
        let plan = short_cycle_boundary_scan_plan(AutoScanMode::ComplementArb5m)
            .expect("5m mode should have boundary plan");
        let boundary_ts_ms = 1_771_200_300_000_i64;
        let state = BoundaryScanState {
            plan,
            boundary_ts_ms,
            next_offset_idx: 0,
            shot_attempts: 0,
            shot_failures: 0,
            fallback_due_ts_ms: None,
        };
        let now_ms = boundary_ts_ms + plan.offsets_ms[0];

        let trigger = next_scan_trigger_due(now_ms, now_ms, Some(&state))
            .expect("boundary trigger should be due");
        assert_eq!(trigger.kind, ScanTriggerKind::Boundary);
        assert_eq!(trigger.boundary_ts_ms, Some(boundary_ts_ms));
        assert_eq!(trigger.offset_ms, Some(plan.offsets_ms[0]));
    }

    #[test]
    fn ingestion_recovery_profile_is_strategy_tiered_for_short_cycle_modes() {
        let five = ingestion_recovery_profile_for_mode(Some(AutoScanMode::ComplementArb5m));
        assert_eq!(
            five.reconnect_backoff_ms,
            SHORT_CYCLE_5M_RECONNECT_BACKOFF_BASE_MS
        );
        assert_eq!(
            five.recovery_policy.connect_timeout_ms,
            SHORT_CYCLE_5M_RECOVERY_CONNECT_TIMEOUT_MS
        );
        assert_eq!(
            five.recovery_policy.snapshot_phase_timeout_ms,
            SHORT_CYCLE_5M_RECOVERY_SNAPSHOT_TIMEOUT_MS
        );
        assert_eq!(
            five.recovery_policy.reconnect_max_elapsed_ms,
            SHORT_CYCLE_5M_RECOVERY_MAX_ELAPSED_MS
        );
        assert_eq!(
            five.recovery_policy.reconnect_backoff_cap_ms,
            SHORT_CYCLE_5M_RECONNECT_BACKOFF_CAP_MS
        );
        assert_eq!(
            five.recovery_policy.stream_idle_timeout_ms,
            SHORT_CYCLE_5M_STREAM_IDLE_TIMEOUT_MS
        );

        let mid = ingestion_recovery_profile_for_mode(Some(AutoScanMode::ComplementArbMid));
        assert_eq!(
            mid.reconnect_backoff_ms,
            SHORT_CYCLE_MID_RECONNECT_BACKOFF_BASE_MS
        );
        assert_eq!(
            mid.recovery_policy.connect_timeout_ms,
            SHORT_CYCLE_MID_RECOVERY_CONNECT_TIMEOUT_MS
        );
        assert_eq!(
            mid.recovery_policy.snapshot_phase_timeout_ms,
            SHORT_CYCLE_MID_RECOVERY_SNAPSHOT_TIMEOUT_MS
        );
        assert_eq!(
            mid.recovery_policy.reconnect_max_elapsed_ms,
            SHORT_CYCLE_MID_RECOVERY_MAX_ELAPSED_MS
        );
        assert_eq!(
            mid.recovery_policy.reconnect_backoff_cap_ms,
            SHORT_CYCLE_MID_RECONNECT_BACKOFF_CAP_MS
        );
        assert_eq!(
            mid.recovery_policy.stream_idle_timeout_ms,
            SHORT_CYCLE_MID_STREAM_IDLE_TIMEOUT_MS
        );
    }

    #[test]
    fn parse_utc_timestamp_ms_supports_seconds_and_millis() {
        assert_eq!(
            parse_utc_timestamp_ms("2026-02-16T15:00:00Z"),
            Some(1_771_254_000_000)
        );
        assert_eq!(
            parse_utc_timestamp_ms("1970-01-01T00:00:00.123Z"),
            Some(123)
        );
    }

    #[test]
    fn parse_utc_timestamp_ms_rejects_invalid_format() {
        assert!(parse_utc_timestamp_ms("2026-02-16 15:00:00").is_none());
        assert!(parse_utc_timestamp_ms("bad-format").is_none());
    }

    #[test]
    fn format_utc_timestamp_ms_roundtrips_with_parser() {
        let ts_ms = 1_771_254_000_123_i64;
        let rendered = format_utc_timestamp_ms(ts_ms).expect("must render timestamp");
        assert_eq!(parse_utc_timestamp_ms(&rendered), Some(ts_ms));
    }

    #[test]
    fn build_market_scan_query_uses_closeout_window_filters() {
        let cfg = AppConfig::default();
        let now_ms = 1_771_250_123_456_i64;
        let (query, context) = build_market_scan_query(&cfg, AutoScanMode::CloseoutProb, now_ms)
            .expect("closeout query should build");
        let query_map: HashMap<&str, String> = query.into_iter().collect();

        assert_eq!(query_map.get("active").map(String::as_str), Some("true"));
        assert_eq!(query_map.get("closed").map(String::as_str), Some("false"));
        assert_eq!(
            query_map.get("acceptingOrders").map(String::as_str),
            Some("true")
        );
        assert_eq!(query_map.get("order").map(String::as_str), Some("endDate"));
        assert!(query_map.contains_key("end_date_min"));
        assert!(query_map.contains_key("end_date_max"));

        let start_ms = parse_utc_timestamp_ms(
            query_map
                .get("end_date_min")
                .expect("end_date_min must exist"),
        )
        .expect("end_date_min must be parseable");
        let end_ms = parse_utc_timestamp_ms(
            query_map
                .get("end_date_max")
                .expect("end_date_max must exist"),
        )
        .expect("end_date_max must be parseable");
        assert_eq!(start_ms, now_ms);
        assert_eq!(end_ms - start_ms, CLOSEOUT_WINDOW_MS);
        assert!(context.contains("end_date_min="));
        assert!(context.contains("end_date_max="));
    }

    #[test]
    fn build_market_scan_query_keeps_complement_filters_minimal() {
        let cfg = AppConfig::default();
        let (query, context) = build_market_scan_query(&cfg, AutoScanMode::ComplementArb, 0)
            .expect("complement query should build");
        let query_map: HashMap<&str, String> = query.into_iter().collect();
        let expected_limit = cfg.scan_market_limit.to_string();

        assert_eq!(query_map.get("active").map(String::as_str), Some("true"));
        assert_eq!(query_map.get("closed").map(String::as_str), Some("false"));
        assert_eq!(
            query_map.get("limit").map(String::as_str),
            Some(expected_limit.as_str())
        );
        assert!(!query_map.contains_key("end_date_min"));
        assert!(!query_map.contains_key("end_date_max"));
        assert!(!context.contains("end_date_min"));
        assert!(!context.contains("end_date_max"));
    }

    #[test]
    fn build_market_scan_query_uses_short_window_filters_for_split_complement() {
        let cfg = AppConfig::default();
        let now_ms = 1_771_250_123_456_i64;
        let (query, context) =
            build_market_scan_query(&cfg, AutoScanMode::ComplementArbMid, now_ms)
                .expect("split complement query should build");
        let query_map: HashMap<&str, String> = query.into_iter().collect();

        assert_eq!(query_map.get("active").map(String::as_str), Some("true"));
        assert_eq!(query_map.get("closed").map(String::as_str), Some("false"));
        assert_eq!(
            query_map.get("acceptingOrders").map(String::as_str),
            Some("true")
        );
        assert_eq!(query_map.get("order").map(String::as_str), Some("endDate"));
        assert!(query_map.contains_key("end_date_min"));
        assert!(query_map.contains_key("end_date_max"));

        let start_ms = parse_utc_timestamp_ms(
            query_map
                .get("end_date_min")
                .expect("end_date_min must exist"),
        )
        .expect("end_date_min must be parseable");
        let end_ms = parse_utc_timestamp_ms(
            query_map
                .get("end_date_max")
                .expect("end_date_max must exist"),
        )
        .expect("end_date_max must be parseable");
        assert_eq!(start_ms, now_ms);
        assert_eq!(end_ms - start_ms, SHORT_CYCLE_WINDOW_MS);
        assert!(context.contains("end_date_min="));
        assert!(context.contains("end_date_max="));
    }

    #[test]
    fn detect_auto_scan_mode_selects_closeout() {
        let mode = detect_auto_scan_mode(&["closeout_prob_v1".to_string()])
            .expect("closeout mode should be detected");
        assert_eq!(mode, AutoScanMode::CloseoutProb);
    }

    #[test]
    fn detect_auto_scan_mode_selects_complement() {
        let mode = detect_auto_scan_mode(&["complement_arb_v1".to_string()])
            .expect("complement mode should be detected");
        assert_eq!(mode, AutoScanMode::ComplementArb);
    }

    #[test]
    fn detect_auto_scan_mode_selects_split_complement_mid() {
        let mode = detect_auto_scan_mode(&["complement_arb_mid_v1".to_string()])
            .expect("complement mid mode should be detected");
        assert_eq!(mode, AutoScanMode::ComplementArbMid);
    }

    #[test]
    fn detect_auto_scan_mode_selects_split_complement_5m() {
        let mode = detect_auto_scan_mode(&["complement_arb_5m_v1".to_string()])
            .expect("complement 5m mode should be detected");
        assert_eq!(mode, AutoScanMode::ComplementArb5m);
    }

    #[test]
    fn detect_auto_scan_mode_rejects_ambiguous_mix() {
        let err = detect_auto_scan_mode(&[
            "closeout_prob_v1".to_string(),
            "complement_arb_v1".to_string(),
        ])
        .expect_err("mixed auto strategies should be rejected");
        assert!(err.to_string().contains("supports only one"));
    }

    #[test]
    fn detect_auto_scan_mode_rejects_multiple_complement_modes() {
        let err = detect_auto_scan_mode(&[
            "complement_arb_mid_v1".to_string(),
            "complement_arb_5m_v1".to_string(),
        ])
        .expect_err("multiple complement auto strategies should be rejected");
        assert!(err.to_string().contains("supports only one"));
    }

    #[test]
    fn detect_auto_scan_mode_rejects_missing_auto_strategy() {
        let err = detect_auto_scan_mode(&["book_edge_v1".to_string()])
            .expect_err("book_edge only should not pass auto mode");
        assert!(err.to_string().contains("requires strategy"));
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
    fn parse_retry_after_ms_handles_delta_seconds() {
        let value = reqwest::header::HeaderValue::from_static("3");
        assert_eq!(parse_retry_after_ms(Some(&value)), Some(3_000));
    }

    #[test]
    fn gamma_retry_backoff_with_jitter_scales_with_attempts() {
        let first = gamma_retry_backoff_with_jitter_ms(250, 1, "ctx");
        let second = gamma_retry_backoff_with_jitter_ms(250, 2, "ctx");
        let third = gamma_retry_backoff_with_jitter_ms(250, 3, "ctx");

        assert!(first >= 250);
        assert!(second >= 500);
        assert!(third >= 1_000);
        assert!(second >= first);
        assert!(third >= second);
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
            outcome_leg_a: Some("Yes".to_string()),
            outcome_leg_b: Some("No".to_string()),
            ask_leg_a: Decimal::new(5, 2),
            ask_leg_b: Decimal::new(94, 2),
            implied_cost: Decimal::new(99, 2),
            edge_bps: 100,
            dominant_token_id: None,
            dominant_prob: None,
            time_to_end_ms: None,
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
            &StrategyBuildOptions::default(),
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
            &StrategyBuildOptions::default(),
        )
        .expect("strategy engine should be created");
        let mut execution = PaperExecutionEngine::new(0, Decimal::new(10, 0));
        let reject_cfg = RiskGuardConfig {
            initial_capital: Decimal::new(100, 0),
            max_order_size: Decimal::new(5, 0),
            max_total_exposure: Decimal::new(500, 0),
            cooldown_ms: 0,
            market_reentry_lock_ms: 0,
            circuit_breaker_rejections: 10,
        };
        let mut risk_guard = RiskGuard::new(reject_cfg.initial_capital);
        let allow_cfg = RiskGuardConfig {
            initial_capital: Decimal::new(100, 0),
            max_order_size: Decimal::new(50, 0),
            max_total_exposure: Decimal::new(500, 0),
            cooldown_ms: 0,
            market_reentry_lock_ms: 0,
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
                &StrategyBuildOptions::default(),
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
