// @Input 依赖: [workspace 各层 crate, 运行参数, 环境变量 RUST_LOG]
// @Output 提供: [可执行 MVP 端到端流程与结构化运行日志]
// @Pos 【身份】 应用编排入口，负责生命周期、管道调度与汇总输出。
//      【权力】 连接行情、策略、执行、存储四层并驱动运行。
//      【约束】 当前仅运行 mock + paper 模式，不接入真实交易。

use adapters_market::{
    MockMarketStream, MockSnapshotClient, ResilientIngestion, SimpleEventNormalizer,
};
use adapters_storage::JsonlEventStore;
use anyhow::{anyhow, Result};
use domain::{
    EventNormalizer, EventStore, ExecutionContext, ExecutionEngine, NormalizeContext, ReplayQuery,
    StoredEvent, Strategy, StrategyContext,
};
use engine_execution::PaperExecutionEngine;
use engine_strategy::PlaceholderStrategy;
use rust_decimal::Decimal;
use tracing::{debug, info};
use tracing_appender::non_blocking::WorkerGuard;
use tracing_subscriber::EnvFilter;
use uuid::Uuid;

#[derive(Debug, Clone)]
struct AppConfig {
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
            max_events: 20,
            event_delay_ms: 50,
            simulate_disconnect_every: 0,
            min_edge_bps: 5,
            fee_bps: 0,
            output_path: "data/events.jsonl".to_string(),
        }
    }
}

#[derive(Default)]
struct RunStats {
    raw_messages: usize,
    market_events: usize,
    opportunities: usize,
    execution_events: usize,
}

fn parse_args() -> Result<AppConfig> {
    let mut cfg = AppConfig::default();
    let mut args = std::env::args().skip(1);

    while let Some(arg) = args.next() {
        match arg.as_str() {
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

    Ok(cfg)
}

fn print_help() {
    println!(
        "Usage: cargo run -p app -- [options]\n\n\
         Options:\n\
           --max-events <N>        Number of mock raw messages (default: 20)\n\
           --event-delay-ms <MS>   Delay between mock messages (default: 50)\n\
           --simulate-disconnect-every <N>\n\
                                   Inject a transient disconnect every N events (default: 0)\n\
           --min-edge-bps <BPS>    Strategy threshold (default: 5)\n\
           --fee-bps <BPS>         Paper fee in bps (default: 0)\n\
           --output <PATH>         JSONL event output path (default: data/events.jsonl)\n"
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

#[tokio::main]
async fn main() -> Result<()> {
    let _guard = init_tracing();
    let cfg = parse_args()?;
    let run_id = Uuid::new_v4().to_string();

    info!(
        run_id = %run_id,
        max_events = cfg.max_events,
        event_delay_ms = cfg.event_delay_ms,
        simulate_disconnect_every = cfg.simulate_disconnect_every,
        min_edge_bps = cfg.min_edge_bps,
        fee_bps = cfg.fee_bps,
        output = %cfg.output_path,
        "process_started"
    );

    let stream = MockMarketStream::new(run_id.clone(), cfg.event_delay_ms, cfg.max_events)
        .with_disconnect_every(cfg.simulate_disconnect_every);
    let snapshot = MockSnapshotClient;
    let mut ingestion = ResilientIngestion::new(
        stream,
        snapshot,
        run_id.clone(),
        "market-1".to_string(),
        100,
    );
    let normalizer = SimpleEventNormalizer;
    let mut strategy = PlaceholderStrategy::new("placeholder_v1", cfg.min_edge_bps);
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
            source_seq = ?raw.source_seq,
            "raw message received"
        );

        let market_events = normalizer.normalize(raw, &normalize_ctx)?;
        for market_event in market_events {
            stats.market_events += 1;
            store
                .append(&StoredEvent::from_market(&run_id, &market_event))
                .await?;

            let opportunities = strategy.on_market_event(&market_event, &strategy_ctx)?;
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
        persisted_events = replay.len(),
        "process_terminating"
    );

    println!(
        "Run finished. run_id={run_id} raw={} market={} opp={} exec={} persisted={} output={}",
        stats.raw_messages,
        stats.market_events,
        stats.opportunities,
        stats.execution_events,
        replay.len(),
        cfg.output_path
    );

    Ok(())
}
