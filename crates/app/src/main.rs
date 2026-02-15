// @Input 依赖: [workspace 各层 crate, 运行参数, 环境变量 RUST_LOG]
// @Output 提供: [可执行 MVP 端到端流程（含市场状态聚合）与结构化运行日志]
// @Pos 【身份】 应用编排入口，负责生命周期、管道调度与汇总输出。
//      【权力】 连接 mock/real 行情源、策略、执行、存储四层并驱动运行。
//      【约束】 当前仅运行公开行情与 paper 模式，不接入私有交易权限。

use adapters_market::{
    MockMarketStream, MockSnapshotClient, PolymarketRestSnapshotClient, PolymarketWsMarketStream,
    ResilientIngestion, SimpleEventNormalizer,
};
use adapters_storage::JsonlEventStore;
use anyhow::{anyhow, Result};
use domain::{
    DataIntegrityKind, EventNormalizer, EventStore, ExecutionContext, ExecutionEngine,
    NormalizeContext, ReplayQuery, StoredEvent, Strategy, StrategyContext,
};
use engine_execution::PaperExecutionEngine;
use engine_strategy::{MarketStateStore, StrategyEngine};
use reqwest::Client;
use rust_decimal::Decimal;
use serde::Deserialize;
use std::collections::HashSet;
use tracing::{debug, info, warn};
use tracing_appender::non_blocking::WorkerGuard;
use tracing_subscriber::EnvFilter;
use uuid::Uuid;

const GAMMA_MARKETS_URL: &str = "https://gamma-api.polymarket.com/markets";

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

#[derive(Debug, Clone)]
struct AppConfig {
    source: MarketSource,
    market_ids: Vec<String>,
    strategies: Vec<String>,
    market_slug: Option<String>,
    market_ws_url: String,
    market_rest_url: String,
    max_events: usize,
    event_delay_ms: u64,
    simulate_disconnect_every: usize,
    min_edge_bps: i64,
    fee_bps: i64,
    output_path: String,
}

impl Default for AppConfig {
    fn default() -> Self {
        Self {
            source: MarketSource::Mock,
            market_ids: vec!["market-1".to_string()],
            strategies: vec!["placeholder_v1".to_string()],
            market_slug: None,
            market_ws_url: "wss://ws-subscriptions-clob.polymarket.com/ws/market".to_string(),
            market_rest_url: "https://clob.polymarket.com".to_string(),
            max_events: 20,
            event_delay_ms: 50,
            simulate_disconnect_every: 0,
            min_edge_bps: 5,
            fee_bps: 0,
            output_path: "data/events.jsonl".to_string(),
        }
    }
}

#[derive(Debug, Deserialize)]
struct GammaMarketRecord {
    slug: String,
    #[serde(default)]
    question: Option<String>,
    #[serde(default)]
    outcomes: Option<String>,
    #[serde(rename = "clobTokenIds", default)]
    clob_token_ids: Option<String>,
}

#[derive(Debug)]
struct ResolvedMarket {
    question: String,
    outcomes: Vec<String>,
    market_ids: Vec<String>,
}

#[derive(Default)]
struct RunStats {
    raw_messages: usize,
    market_events: usize,
    opportunities: usize,
    execution_events: usize,
    data_integrity_errors: usize,
    data_integrity_schema_errors: usize,
    data_integrity_invariant_errors: usize,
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

fn resolve_market_from_records(
    records: &[GammaMarketRecord],
    slug: &str,
) -> Result<ResolvedMarket> {
    let selected = records
        .iter()
        .find(|record| record.slug == slug)
        .ok_or_else(|| anyhow!("market slug not found: {slug}"))?;

    let token_ids_raw = selected
        .clob_token_ids
        .as_deref()
        .ok_or_else(|| anyhow!("market {slug} missing clobTokenIds"))?;
    let mut token_ids = parse_embedded_json_string_array(token_ids_raw, "clobTokenIds")?;

    let outcomes = match selected.outcomes.as_deref() {
        Some(raw) => parse_embedded_json_string_array(raw, "outcomes").unwrap_or_default(),
        None => Vec::new(),
    };

    let mut seen = HashSet::new();
    token_ids.retain(|id| seen.insert(id.clone()));

    if token_ids.is_empty() {
        return Err(anyhow!("market {slug} has no valid token ids"));
    }

    Ok(ResolvedMarket {
        question: selected
            .question
            .clone()
            .unwrap_or_else(|| slug.to_string()),
        outcomes,
        market_ids: token_ids,
    })
}

async fn resolve_market_ids_from_slug(slug: &str) -> Result<ResolvedMarket> {
    let client = Client::new();
    let response = client
        .get(GAMMA_MARKETS_URL)
        .query(&[
            ("slug", slug),
            ("limit", "20"),
            ("active", "true"),
            ("closed", "false"),
        ])
        .send()
        .await
        .map_err(|e| anyhow!("gamma market query failed for slug={slug}: {e}"))?;

    if !response.status().is_success() {
        return Err(anyhow!(
            "gamma market query failed for slug={slug} with status {}",
            response.status()
        ));
    }

    let records: Vec<GammaMarketRecord> = response
        .json()
        .await
        .map_err(|e| anyhow!("invalid gamma response for slug={slug}: {e}"))?;

    resolve_market_from_records(&records, slug)
}

fn parse_args() -> Result<AppConfig> {
    let mut cfg = AppConfig::default();
    let mut args = std::env::args().skip(1);
    let mut market_ids_set = false;
    let mut market_slug_set = false;

    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--source" => {
                let value = args
                    .next()
                    .ok_or_else(|| anyhow!("--source requires a value"))?;
                cfg.source = MarketSource::parse(&value)?;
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
                cfg.max_events = value.parse::<usize>()?;
            }
            "--event-delay-ms" => {
                let value = args
                    .next()
                    .ok_or_else(|| anyhow!("--event-delay-ms requires a value"))?;
                cfg.event_delay_ms = value.parse::<u64>()?;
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
            "--fee-bps" => {
                let value = args
                    .next()
                    .ok_or_else(|| anyhow!("--fee-bps requires a value"))?;
                cfg.fee_bps = value.parse::<i64>()?;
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

    if matches!(cfg.source, MarketSource::Polymarket) {
        if market_slug_set && market_ids_set {
            return Err(anyhow!(
                "use either --market-ids or --market-slug for polymarket source"
            ));
        }
        if !market_slug_set && !market_ids_set {
            return Err(anyhow!(
                "--source polymarket requires --market-ids or --market-slug"
            ));
        }
    }

    Ok(cfg)
}

fn print_help() {
    println!(
        "Usage: cargo run -p app -- [options]\n\n\
         Options:\n\
           --source <mock|polymarket>    Data source (default: mock)\n\
           --market-ids <id1,id2>        Subscribed token/market ids\n\
           --strategies <s1,s2>          Enabled strategy plugins (default: placeholder_v1)\n\
           --market-slug <slug>          Resolve slug to all outcome token ids (polymarket)\n\
           --ws-url <URL>                Market websocket url\n\
           --rest-url <URL>              REST snapshot base url\n\
           --max-events <N>              Number of events to process before exit (default: 20)\n\
           --event-delay-ms <MS>         Mock delay between messages (default: 50)\n\
           --simulate-disconnect-every <N>\n\
                                         Mock-only: inject a disconnect every N events (default: 0)\n\
           --min-edge-bps <BPS>          Strategy threshold (default: 5)\n\
           --fee-bps <BPS>               Paper fee in bps (default: 0)\n\
           --output <PATH>               JSONL output path (default: data/events.jsonl)\n"
    );
}

fn init_tracing() -> WorkerGuard {
    let filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info"));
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
            let stream =
                MockMarketStream::new(run_id.to_string(), cfg.event_delay_ms, cfg.max_events)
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

#[tokio::main]
async fn main() -> Result<()> {
    let _guard = init_tracing();
    let mut cfg = parse_args()?;

    if matches!(cfg.source, MarketSource::Polymarket) {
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
        }
    }

    let run_id = Uuid::new_v4().to_string();

    info!(
        run_id = %run_id,
        source = ?cfg.source,
        market_slug = ?cfg.market_slug,
        market_ids = ?cfg.market_ids,
        strategies = ?cfg.strategies,
        max_events = cfg.max_events,
        event_delay_ms = cfg.event_delay_ms,
        simulate_disconnect_every = cfg.simulate_disconnect_every,
        min_edge_bps = cfg.min_edge_bps,
        fee_bps = cfg.fee_bps,
        ws_url = %cfg.market_ws_url,
        rest_url = %cfg.market_rest_url,
        output = %cfg.output_path,
        "process_started"
    );

    let mut ingestion = build_runtime(&run_id, &cfg);
    let normalizer = SimpleEventNormalizer;
    let mut strategy = StrategyEngine::from_builtin_ids(&cfg.strategies, cfg.min_edge_bps)?;
    let mut market_state = MarketStateStore::new();
    let mut execution = PaperExecutionEngine::new(cfg.fee_bps, Decimal::new(10, 0));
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

    let mut stats = RunStats::default();

    ingestion.connect().await?;

    while let Some(raw) = ingestion.next_ordered().await? {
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
                continue;
            }
        };
        for market_event in market_events {
            stats.market_events += 1;
            store
                .append(&StoredEvent::from_market(&run_id, &market_event))
                .await?;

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
                info!(
                    opportunity_id = %opp.opportunity_id,
                    edge_bps = opp.edge_bps,
                    market_id = %opp.market_id,
                    "opportunity_emitted"
                );

                store
                    .append(&StoredEvent::from_opportunity(&run_id, &opp))
                    .await?;

                let executions = execution.on_opportunity(&opp, &execution_ctx).await?;
                for exec in executions {
                    stats.execution_events += 1;
                    info!(
                        execution_event_id = %exec.execution_event_id,
                        order_id = %exec.order_id,
                        status = ?exec.status,
                        pnl = %exec.pnl_estimate,
                        "paper_order_updated"
                    );

                    store
                        .append(&StoredEvent::from_execution(&run_id, &exec))
                        .await?;
                }
            }
        }

        if stats.raw_messages >= cfg.max_events {
            info!(max_events = cfg.max_events, "max event threshold reached");
            break;
        }
    }

    ingestion.shutdown(2_000).await?;
    execution.shutdown(2_000).await?;
    store.flush(5_000).await?;

    let replay = store
        .load_range(ReplayQuery {
            run_id: run_id.clone(),
            start_ts_ms: None,
            end_ts_ms: None,
        })
        .await?;

    info!(
        run_id = %run_id,
        raw_messages = stats.raw_messages,
        market_events = stats.market_events,
        opportunities = stats.opportunities,
        execution_events = stats.execution_events,
        data_integrity_errors = stats.data_integrity_errors,
        data_integrity_schema_errors = stats.data_integrity_schema_errors,
        data_integrity_invariant_errors = stats.data_integrity_invariant_errors,
        persisted_events = replay.len(),
        "process_terminating"
    );

    println!(
        "Run finished. run_id={run_id} raw={} market={} opp={} exec={} data_integrity={} persisted={} output={}",
        stats.raw_messages,
        stats.market_events,
        stats.opportunities,
        stats.execution_events,
        stats.data_integrity_errors,
        replay.len(),
        cfg.output_path
    );

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn resolve_market_from_records_extracts_token_ids() {
        let records = vec![GammaMarketRecord {
            slug: "my-market".to_string(),
            question: Some("Q".to_string()),
            outcomes: Some("[\"Yes\",\"No\"]".to_string()),
            clob_token_ids: Some("[\"id-yes\",\"id-no\"]".to_string()),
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
            slug: "other-market".to_string(),
            question: None,
            outcomes: Some("[\"Yes\",\"No\"]".to_string()),
            clob_token_ids: Some("[\"id-yes\",\"id-no\"]".to_string()),
        }];

        let err = resolve_market_from_records(&records, "missing-market")
            .expect_err("should fail on unknown slug");
        assert!(err.to_string().contains("market slug not found"));
    }
}
