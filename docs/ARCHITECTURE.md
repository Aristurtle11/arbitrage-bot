# ARCHITECTURE

## Meta
- version: 0.2
- status: draft
- owner: dzc
- updated_at: 2026-02-16
- source_of_truth: `docs/PROJECT_CHARTER.md`

## 1. Goal
本架构文档用于定义 MVP 阶段的最小可运行结构，并为 Post-MVP 扩展预留稳定边界。  
MVP 的重点是可追踪、可测试、可扩展，不是策略收益最大化。

## 2. Architecture Principles
- P1: Domain-first。核心业务模型与流程 MUST 与外部 API 解耦。
- P2: Stream-first。行情消费 MUST 以实时流为主，补全链路作为 fallback。
- P3: Event-driven。模块间数据交互 SHOULD 通过标准化事件完成。
- P4: Fail-visible。关键失败 MUST 结构化记录，并可回放定位。
- P5: Evolvable。新增策略或执行器 MUST 不破坏既有接口契约。
- P6: Deterministic recovery。断线恢复后的事件合并 MUST 可重复、可验证、可回放。

## 3. Runtime Topology (MVP)
```text
+------------------------+      +----------------------+
| Polymarket WS Market   | ---> | Ingestion Adapter    |
+------------------------+      +----------------------+
                                      |
+------------------------+            v
| Polymarket REST /book  | --> MergeCoordinator
+------------------------+            |
                                      v
                                  Normalizer
                                      |
                                      v
                                MarketEvent Bus
                                      |
                                      v
                               MarketState Store
                                      |
                                      v
                                Strategy Engine
                                      |
                                      v
                                Opportunity Bus
                                      |
                                      v
                                  Risk Guard
                                      |
                                      v
                             Paper Execution Engine
                                      |
                                      v
                             Event Store + Logger
                                      |
                                      v
                               Replay / Inspection

                +---------------------------------------+
                | Candidate Pool Scanner (Auto Mode)    |
                | Gamma markets + CLOB /book concurrent |
                +---------------------------------------+
                                   |
                                   v
                     Active Market Pair Selection/Switch
                                   |
                                   v
                             Ingestion Adapter
```

## 4. Module Boundaries
| Module | Responsibility | Input | Output |
| --- | --- | --- | --- |
| Ingestion Adapter | 连接 WS/REST 并管理重连、补全 | Raw WS msg, REST snapshot | RawMarketMessage |
| MergeCoordinator | 执行补洞、去重、重排与窗口关闭 | RawMarketMessage | OrderedRawMessage |
| Normalizer | 统一不同来源消息格式 | OrderedRawMessage | `MarketEvent` |
| MarketState Store | 聚合快照与增量消息，维护最新盘口状态 | `MarketEvent` | Hydrated `MarketEvent` |
| Candidate Pool Scanner | 在 auto 模式并发扫描活跃市场，维护候选 pair 排序与切换建议 | Gamma market list + CLOB `/book` | `ActiveMarketSelection` update |
| Strategy Engine | 运行策略接口并生成机会事件（`book_edge_v1` / `complement_arb_v1`） | Hydrated `MarketEvent` | `OpportunityEvent` |
| Risk Guard | 执行前风险裁决（单笔上限、总敞口、冷却、熔断；bundle 场景含 leg-level + bundle-level 校验） | `OpportunityEvent` + runtime risk config | allow/reject decision + reason code |
| Paper Execution Engine | 基于盘口输入的模拟订单状态机（含 partial/timeout/cancel；支持 `signal.bundle_legs` 多腿 bundle） | `OpportunityEvent` | `ExecutionEvent` |
| Event Store | 持久化事件与回放索引 | Domain events | Query / replay stream |
| Observability Layer | 输出日志与最小指标 | Runtime signals | Logs / metrics |

## 5. Process Model
- MVP 采用单进程、多任务 async 模型（Tokio）。
- 模块间通信默认使用 bounded channel，防止无限堆积。
- 通道满时 MUST 记录 backpressure 事件，并执行降级策略（见 `docs/ERROR_POLICY.md`）。
- 运行模式分层：
  - `low-latency`（默认）：仅保留终态执行事件持久化，降低热路径 I/O。
  - `debug-replay`：保留 market/opportunity/execution 全链路事件，支持完整回放与定位。
- 市场选择分层：
  - `manual`（默认）：使用 `--market-ids` 或 `--market-slug` 固定订阅。
  - `auto`：在 app 内启用候选池扫描循环（bounded workers）并根据 edge improvement 动态切换 active pair。
- 当前套利策略基线：`complement_arb_v1` 可在成对市场上识别 implied cost 互补机会；执行层已支持多腿 paper bundle 执行并输出 bundle 终态事件。

## 6. Failure Flow (MVP)
- WS 断线: 进入 reconnect backoff；恢复后触发 REST 补全窗口。
- REST 超时: 按可重试策略重试；超过阈值后标记降级运行。
- 数据异常: 丢弃非法事件并记录 `data_integrity_error`。
- 数据异常升级: 当 1 分钟完整性错误率或连续错误数超过阈值时，MUST 触发 `data_integrity_alert_threshold_exceeded`，并可进入 `degraded_mode`。
- 候选池扫描异常: Gamma/CLOB 扫描请求失败时 MUST 重试并记录 `candidate_pool_scan_failed`；若仍失败，MUST 保持当前 active pair 继续运行主链路。
- 风控拒单: 触发 `risk_order_rejected` 并落盘 `ExecutionEvent(status=rejected,error_code=RISK_*)`。
- 存储异常: 触发 `execution_persist_failed`，根据级别选择重试或中止。

## 7. Recovery Consistency Contract (MVP)
- R1: Normalizer 仅接收一个统一输入流，顺序由 `MergeCoordinator` 负责。
- R2: 合并顺序 MUST 按 `(ts_event_ms, source_seq, ts_ingest_ms)` 排序；若缺失 `source_seq`，MUST 回退到 `(ts_event_ms, ts_ingest_ms)`。
- R3: 相同 `event_id` 的重复事件 MUST 去重，仅保留首条并记录 `dedup_dropped`。
- R4: WS 恢复后 MUST 拉取 `recovery_window`（上次健康时间点到当前时间点）REST 快照并补洞。
- R5: `recovery_window` 内若无法补齐连续事件，MUST 发出 `gap_unresolved` 并暂停策略输出，直到窗口关闭。
- R6: 恢复后的首次可用事件 MUST 标记 `recovery_applied=true`，用于回放对账。

## 8. Lifecycle and Graceful Shutdown (MVP)
- L1: 收到停机信号后 MUST 先停止新数据接入（暂停 WS 拉流与 REST 触发）。
- L2: MUST 进入 drain 阶段，等待 `MarketEvent` 与 `OpportunityEvent` 队列清空（默认 10s）。
- L3: MUST 调用执行器关闭与存储 `flush`，确保内存事件落盘。
- L4: drain 超时时 MUST 记录 `graceful_shutdown_timeout`，并执行受控退出。
- L5: 退出前 MUST 发出 `process_terminating` 日志，并包含未处理事件计数。

## 9. Target Workspace Layout (Planned)
```text
crates/
  app/                # 进程入口、任务编排、生命周期管理
  domain/             # 领域模型与 trait 契约
  adapters-market/    # WS/REST 适配实现
  adapters-storage/   # 本地文件或数据库持久化实现
  engine-strategy/    # 机会检测引擎（可插拔）
  engine-execution/   # paper trading 引擎
```

## 10. Post-MVP Extension Hooks
- H1: Market scope extension。通过新增订阅分片或 scanner service 扩展市场覆盖。
- H2: Strategy extension。新增策略 crate 并实现统一 `Strategy` trait。
- H3: Execution extension。新增 real execution adapter，但默认流程保持 paper-only。
- H4: Deployment extension。支持单机到多实例的部署迁移，依赖事件存储与幂等键。

## 11. Change Protocol
- 架构边界变更 MUST 更新本文件和 `docs/INTERFACE_SPEC.md`。
- 关键技术路线调整 MUST 新增 ADR（`docs/ADR/`）。
- 不允许在未更新文档时直接改动跨模块契约。
