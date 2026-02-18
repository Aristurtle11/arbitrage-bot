# OBSERVABILITY_SPEC

## Meta
- version: 0.2
- status: draft
- owner: dzc
- updated_at: 2026-02-18
- source_of_truth: `docs/ERROR_POLICY.md`

## 1. Goal
保证系统行为可追踪、可定位、可回放。  
MVP 以结构化日志为核心，指标为最小集合。

## 2. Log Format
- MUST 使用 JSON lines。
- 运行默认日志级别 SHOULD 为 `warn`（低噪音）；高频业务日志仅在显式调试/观测模式开启。
- 运行模式建议：
  - `low-latency`：仅保留低频控制面日志（启动/终止/风控告警/心跳）。
  - `debug-replay`：允许高频业务日志与全链路回放事件输出。
- 每条日志 MUST 包含以下通用字段：
  - `ts_ms`
  - `level`
  - `event_name`
  - `run_id`
  - `module`
  - `message`

## 3. Correlation Keys
| Key | Scope |
| --- | --- |
| `run_id` | 全运行周期 |
| `event_id` | 行情事件 |
| `opportunity_id` | 机会事件 |
| `order_id` | 执行事件 |
| `execution_event_id` | 执行状态变化 |
| `idempotency_key` | 存储幂等去重 |

## 4. Required Event Names
- `process_started`
- `ws_connected`
- `ws_reconnecting`
- `rest_snapshot_fetched`
- `market_event_normalized`
- `dedup_dropped`
- `gap_unresolved`
- `opportunity_emitted`
- `risk_order_rejected`
- `paper_order_submitted`
- `paper_order_updated`
- `event_persisted`
- `data_integrity_error`
- `data_integrity_alert_threshold_exceeded`
- `execution_failed`
- `degraded_mode_entered`
- `degraded_mode_exited`
- `graceful_shutdown_timeout`
- `process_heartbeat`
- `process_terminating`

当 `market-select-mode=auto` 时，MUST 额外输出以下候选池事件：
- `candidate_pool_bootstrap`
- `candidate_pool_updated`
- `candidate_pool_switch_triggered`
- `candidate_pool_switch_applied`
- `candidate_pool_scan_failed`
- `candidate_scan_triggered`
- `candidate_scan_cycle_completed`
- `candidate_scan_book_fetch_failed`
- `candidate_scan_pressure_changed`
- `scan_cadence_contract_applied`

当启用 `closeout_prob_v1` 时，SHOULD 额外输出以下持仓监控事件：
- `closeout_monitor_exit_signal_emitted`
- `closeout_monitor_book_fetch_failed`
- `closeout_monitor_cycle_completed`
- `closeout_exit_skipped_no_position`
- `closeout_monitor_stopped`
- `closeout_state_recovery_loaded`
- `closeout_state_recovery_failed`
- `closeout_state_persist_failed`
- `closed_market_raw_dropped`
- `closed_market_unsubscribe_applied`

当启用 `complement_arb_*` 时，SHOULD 额外输出以下持仓监控事件：
- `complement_monitor_exit_signal_emitted`
- `complement_monitor_book_fetch_failed`
- `complement_monitor_cycle_completed`
- `complement_exit_skipped_no_position`
- `complement_monitor_unbalanced_buy_fill`
- `complement_monitor_unbalanced_sell_fill`
- `complement_monitor_stopped`
- `complement_state_recovery_loaded`
- `complement_state_recovery_failed`
- `complement_state_persist_failed`
- `complement_repair_requested`
- `complement_repair_completed`
- `complement_repair_frozen`
- `complement_repair_frozen_pair_skipped`

当启用后台任务监督（scanner/closeout monitor）时，MUST 额外输出以下生命周期事件：
- `candidate_pool_scanner_started`
- `closeout_monitor_started`
- `complement_monitor_started`
- `background_task_restart_scheduled`
- `background_task_restart_applied`
- `background_task_exited`
- `background_task_join_failed`
- `candidate_pool_scanner_shutdown_completed`
- `closeout_monitor_shutdown_completed`
- `complement_monitor_shutdown_completed`
- `ingestion_connect_completed`
- `ingestion_connect_failed`
- `ingestion_connect_timeout`
- `ingestion_reconnect_failed`
- `ingestion_reconnect_succeeded`
- `ingestion_reconnect_timeout_exceeded`
- `ingestion_stream_idle_timeout`
- `recovery_snapshot_phase_completed`
- `recovery_snapshot_phase_timeout`

当触发限流/重试治理路径时，MUST 额外输出以下事件：
- `polymarket_book_fetch_retry`
- `polymarket_snapshot_fetch_retry`
- `gamma_market_fetch_retry`
- `request_budget_rate_limit_cooldown_applied`

上述重试事件 MUST 包含机器可聚合字段：`error_code`、`attempt`、`max_attempts`、`retry_delay_ms`；若存在 HTTP 响应则附带 `status_code` 与 `retry_after_ms`。
scanner 压力治理事件（`candidate_scan_cycle_completed`、`candidate_scan_book_fetch_failed`、`candidate_scan_pressure_changed`）MUST 包含可回放字段：`scanned_markets`、`candidate_count`、`unique_token_fetches`、`reused_token_lookups`、`rate_limit_failures`、`timeout_failures`、`effective_scan_max_workers`；`candidate_scan_pressure_changed` 还 MUST 包含 `pressure_level` 与 `effective_scan_interval_ms`。
`candidate_scan_triggered` SHOULD 包含：`trigger`（`baseline|boundary|boundary_failure_fallback`）、`boundary_ts_ms`、`boundary_offset_ms`、`effective_scan_interval_ms`、`effective_scan_max_workers`。
`candidate_scan_cycle_completed` 还 MUST 包含请求健康字段：`request_attempts_total`、`retry_attempts_total`、`retry_amplification`、`rate_limit_attempts_total`、`rate_limit_ratio`、`budget_denied_total`、`budget_denied_ratio`、`budget_wait_ms_total`、`scan_cycle_latency_ms`。
monitor 周期事件（`closeout_monitor_cycle_completed`、`complement_monitor_cycle_completed`）SHOULD 包含：`due_positions`、`scheduled_positions`、`processed_positions`、`monitor_loop_latency_ms`、`fetch_failures`、`rate_limit_failures`、`timeout_failures`、`request_attempts_total`、`retry_attempts_total`、`retry_amplification`、`rate_limit_ratio`、`budget_denied_total`、`budget_denied_ratio`。

当启用 debug 级别诊断时，SHOULD 输出 dedup 缓存淘汰事件：
- `ingestion_dedup_cache_evicted`
- `storage_dedup_cache_evicted`
- `candidate_scan_book_cache_stats`

## 5. Minimal Metrics (MVP)
| Metric | Type | Description |
| --- | --- | --- |
| `arb_market_events_total` | counter | 归一化行情事件数量 |
| `arb_opportunities_total` | counter | 机会输出数量 |
| `arb_risk_rejections_total` | counter | 风控拒单数量（按 `RISK_*` 码分组） |
| `arb_execution_events_total` | counter | 执行事件数量 |
| `arb_errors_total` | counter | 按错误类型计数 |
| `arb_ws_reconnect_total` | counter | WS 重连次数 |
| `arb_pipeline_latency_ms` | histogram | `event -> opportunity -> execution` 延迟 |
| `arb_request_retry_attempts_total` | counter | 请求重试次数（scanner/monitor/recovery 聚合） |
| `arb_request_rate_limit_ratio` | gauge | 请求中 `429` 占比 |
| `arb_request_retry_amplification` | gauge | 请求放大比（`attempts/base_requests`） |
| `arb_request_budget_denied_total` | counter | 预算阻塞次数（预算等待发生次数） |
| `arb_scan_cycle_latency_ms` | histogram | scanner 周期耗时 |
| `arb_monitor_loop_latency_ms` | histogram | closeout/complement monitor 周期耗时 |

## 6. Health Signals
- 心跳日志：每 `heartbeat_interval_ms` 输出一次 `process_heartbeat`。
- 心跳 MUST 包含：
  - 最近 1 分钟事件吞吐（`raw_messages_1m`、`market_events_1m`）
  - 最近 1 分钟数据质量（`data_integrity_errors_1m`、`data_integrity_error_rate_1m`）
  - 连续数据质量失败计数（`consecutive_data_integrity_errors`）
  - 风控拒单累计计数（`risk_rejections`）
  - 当前 degraded 状态（`degraded_mode`）
  - 队列积压长度（`pipeline_backlog`）

## 6.1 Data Integrity Alert Threshold
- MUST 对每条 `data_integrity_error` 记录结构化告警日志（字段含 `error_code`）。
- MUST 支持阈值升级事件 `data_integrity_alert_threshold_exceeded`，至少覆盖：
  - 1 分钟错误率阈值（`data_integrity_alert_rate`）
  - 连续错误阈值（`data_integrity_alert_consecutive`）
  - 比例告警最小样本数（`data_integrity_alert_min_samples`）
- 阈值触发后 MAY 进入 `degraded_mode`，并持续输出 heartbeat 供外部监控采集。

## 7. MVP Smoke Validation
- MUST 提供本地一键 smoke 校验命令：`scripts/verify-mvp-smoke.sh`。
- 校验清单与产物路径 MUST 记录于 `docs/RUNBOOK_MVP_SMOKE.md`。

## 8. Business Observability (Externalized)
- 交易行为观测 SHOULD 基于 `EventStore` 持久化事件，而不是依赖持续控制台日志。
- MVP 推荐脚本：`scripts/report-trade-activity.sh`，用于输出执行状态分布、错误码分布与 PnL 估算摘要。
- 限流/延迟治理推荐脚本：`scripts/report-rate-limit-latency.sh`，用于聚合 `429_ratio/retry_amplification/budget_denied/scan+monitor latency` 并支持 run-to-run 对比。
- 报告脚本 SHOULD 支持结构化输出（`--json-output`），以便 AI/CI 程序化消费。
- SHOULD 在 runbook 中提供样例输入的 smoke 校验流程（文本 + JSON 输出字段核对）。
- 在 `low-latency` 模式下，观测 SHOULD 以终态执行事件为主；在 `debug-replay` 模式下可使用全链路事件做深度回放分析。
- 对多腿套利场景，观测 SHOULD 按 `order_id` 约定区分 `:leg-<n>` 与 `:bundle` 事件，优先以 bundle 终态评估策略成效。

## 9. Replay Support
- 事件存储 MUST 可按 `run_id + ts range` 查询。
- 回放结果 MUST 可重建一条机会与执行链路。
- 回放一致性差异 MUST 输出 `replay_mismatch` 事件。

## 10. Post-MVP Extension Rules
- 指标体系扩展 SHOULD 兼容 Prometheus 命名规范。
- 若引入 tracing 系统，MUST 保持与当前 correlation keys 可映射。
