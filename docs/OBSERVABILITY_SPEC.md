# OBSERVABILITY_SPEC

## Meta
- version: 0.2
- status: draft
- owner: dzc
- updated_at: 2026-02-14
- source_of_truth: `docs/ERROR_POLICY.md`

## 1. Goal
保证系统行为可追踪、可定位、可回放。  
MVP 以结构化日志为核心，指标为最小集合。

## 2. Log Format
- MUST 使用 JSON lines。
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
- `paper_order_submitted`
- `paper_order_updated`
- `event_persisted`
- `data_integrity_error`
- `execution_failed`
- `degraded_mode_entered`
- `degraded_mode_exited`
- `graceful_shutdown_timeout`
- `process_heartbeat`
- `process_terminating`

## 5. Minimal Metrics (MVP)
| Metric | Type | Description |
| --- | --- | --- |
| `arb_market_events_total` | counter | 归一化行情事件数量 |
| `arb_opportunities_total` | counter | 机会输出数量 |
| `arb_execution_events_total` | counter | 执行事件数量 |
| `arb_errors_total` | counter | 按错误类型计数 |
| `arb_ws_reconnect_total` | counter | WS 重连次数 |
| `arb_pipeline_latency_ms` | histogram | `event -> opportunity -> execution` 延迟 |

## 6. Health Signals
- 心跳日志：每 `heartbeat_interval_ms` 输出一次 `process_heartbeat`。
- 心跳 MUST 包含：
  - 最近 1 分钟事件吞吐
  - 当前 degraded 状态
  - 队列积压长度

## 7. Replay Support
- 事件存储 MUST 可按 `run_id + ts range` 查询。
- 回放结果 MUST 可重建一条机会与执行链路。
- 回放一致性差异 MUST 输出 `replay_mismatch` 事件。

## 8. Post-MVP Extension Rules
- 指标体系扩展 SHOULD 兼容 Prometheus 命名规范。
- 若引入 tracing 系统，MUST 保持与当前 correlation keys 可映射。
