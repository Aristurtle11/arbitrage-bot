# ARCHITECTURE

## Meta
- version: 0.2
- status: draft
- owner: dzc
- updated_at: 2026-02-18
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
| Ingestion Adapter | 连接 WS/REST 并管理重连、补全；REST snapshot/recovery 具备超时上限与错误分级（含 `RECOVERY_TIMEOUT`）；提供统一 `/book` top-of-book 拉取与解析能力给 scanner/closeout 复用 | Raw WS msg, REST snapshot, `/book` query | RawMarketMessage, top-of-book snapshot |
| MergeCoordinator | 执行补洞、去重、重排与窗口关闭 | RawMarketMessage | OrderedRawMessage |
| Normalizer | 统一不同来源消息格式 | OrderedRawMessage | `MarketEvent` |
| MarketState Store | 聚合快照与增量消息，维护最新盘口状态 | `MarketEvent` | Hydrated `MarketEvent` |
| Candidate Pool Scanner | 在 auto 模式按策略语义并发扫描活跃市场，维护候选排序与切换建议（互补套利或尾盘高胜率） | Gamma market list + Ingestion Adapter top-of-book accessor | `ActiveMarketSelection` update |
| Request Budget Governor | 对 Polymarket `/book` 请求执行共享预算治理（QPS + burst），收敛 scanner/monitor/recovery 叠加压力 | scanner + monitor + recovery `/book` request intents | throttled request pacing + budget throttle events |
| Complement Position Monitor | 在 complement 策略下维护“已成交 pair”仓位，基于 deadline 优先 + 时间分片调度轮询双腿 top-of-book，在 `sum(best_bid)>=target`、`max_hold` 或 `market_end` 时发出 bundle sell 机会；去风险退出信号带 `signal.force_exit=true`；仓位状态快照持久化到 `<storage.path>.complement_positions.json` 并支持重启恢复 | Buy fill execution outcome + Ingestion Adapter top-of-book accessor | `OpportunityEvent(side=sell,bundle)` |
| Closeout Position Monitor | 在 closeout 策略下维护“已成交”仓位集合，基于 deadline 优先 + 时间分片调度轮询持仓腿与对冲腿 top-of-book，在 `p>=0.99` 或到期时发出 sell 机会；仓位状态快照持久化到 `<storage.path>.closeout_positions.json` 并支持重启恢复 | Buy fill execution outcome + Ingestion Adapter top-of-book accessor | `OpportunityEvent(side=sell)` |
| Strategy Engine | 运行策略接口并生成机会事件（`book_edge_v1` / `complement_arb_v1` / `complement_arb_mid_v1` / `complement_arb_5m_v1` / `closeout_prob_v1`） | Hydrated `MarketEvent` | `OpportunityEvent` |
| Risk Guard | 执行前风险裁决（单笔上限、总敞口、冷却、重入锁、熔断、余额校验；bundle 场景含 leg-level + bundle-level 校验），并维护 paper 资金池买入扣减/卖出回款 | `OpportunityEvent` + runtime risk config | allow/reject decision + reason code |
| Paper Execution Engine | 基于盘口输入的模拟订单状态机（含 partial/timeout/cancel；支持 `signal.bundle_legs` 多腿 bundle） | `OpportunityEvent` | `ExecutionEvent` |
| Event Store | 持久化事件与回放索引 | Domain events | Query / replay stream |
| Observability Layer | 输出日志与最小指标；对 scanner/monitor/retry 路径输出请求健康字段（`429_ratio`、`retry_amplification`、`budget_denied`、`scan/monitor latency`）用于参数调优与回归门禁 | Runtime signals | Logs / metrics |

## 5. Process Model
- MVP 采用单进程、多任务 async 模型（Tokio）。
- scanner 与 complement/closeout monitor 等后台任务 MUST 通过统一监督器持有 `JoinHandle`，并具备异常退出重启退避与显式 shutdown 协议。
- scanner、complement monitor、closeout monitor、WS 重连 recovery 的 `/book` 请求 MUST 经过共享 `Request Budget Governor`，不得绕过预算器直接突发调用。
- closeout/complement monitor MUST 采用“时间分片调度 + deadline 优先 + 最小刷新间隔 + 有界 worker”模型：每次调度循环仅处理到期仓位子集（bounded fan-out），并优先检查更接近 `max_hold/market_end/closeout_end` 的仓位，避免仓位增长导致退出路径线性串行阻塞。
- complement/closeout monitor 的仓位状态 MUST 在每次状态变更后落盘；进程重启时 MUST 先恢复快照并重建 open-position gate，再恢复监控协程。
- 模块间通信默认使用 bounded channel，防止无限堆积。
- ingestion/store 的 dedup 状态 MUST 使用有界缓存或可回收策略，避免长期运行内存无界增长。
- 通道满时 MUST 记录 backpressure 事件，并执行降级策略（见 `docs/ERROR_POLICY.md`）。
- 运行模式分层：
  - `low-latency`（默认）：仅保留终态执行事件持久化，降低热路径 I/O。
  - `debug-replay`：保留 market/opportunity/execution 全链路事件，支持完整回放与定位。
- 市场选择分层：
  - `manual`（默认）：使用 `--market-ids` 或 `--market-slug` 固定订阅。
- `auto`：在 app 内启用候选池扫描循环（bounded workers + adaptive cadence）；`complement_arb_v1` 走 implied-cost pair 扫描；`complement_arb_mid_v1` 聚焦未来 1 小时内 `15m|hourly` 市场；`complement_arb_5m_v1` 聚焦未来 1 小时内 `5m` 市场；`closeout_prob_v1` 走 2h closeout + dominant probability（`0.8 <= p < 0.98`）扫描（分页拉取并覆盖窗口全量候选，`/book` 请求重试退避由 `adapters-market` 统一实现），并默认排除 Crypto/股票相关竞猜市场，再根据 edge improvement 动态切换 active pair。scanner 在单周期内 MUST 对重复 token `/book` 拉取做去重缓存；在 429/timeout/fetch failure 压力上升时 MUST 自动拉长扫描间隔并降低有效 worker。
- 短周期扫描节奏约束见 `docs/SCAN_CADENCE_POLICY.md`：`complement_arb_mid_v1` 使用 `10m baseline + boundary 5-shot`，`complement_arb_5m_v1` 使用 `120s baseline + boundary 5-shot`；若边界窗口扫描全失败 MUST 在 `T+30s` 追加补扫；两者在 `auto` 模式下 MUST 以独立实例运行，并遵循按策略分档的断线检测/恢复 SLO。
- `closeout_prob_v1` 市场边界：无论 manual 还是 auto，策略初始化阶段 MUST 排除 Crypto/股票相关竞猜市场，不得进入尾盘机会检测链路。
- 当前套利策略基线：`complement_arb_v1` 可在成对市场上识别 implied cost 互补机会（兼容 legacy 全域扫描）；`complement_arb_mid_v1` 与 `complement_arb_5m_v1` 在 auto 模式下分别聚焦 `15m|hourly` 与 `5m` 短周期候选池；`closeout_prob_v1` 可在 `time_to_end<=2h` 且 dominant leg implied probability 位于 `(0.8, 0.98)` 时生成单腿高胜率机会（按 `p_est=1` 扣费后正边际约束）；closeout 提前止盈卖出由 app 内独立 `Closeout Position Monitor` 基于“真实成交仓位”触发（`p>=0.99` 或到期强平），避免因 active pair 切换丢失止盈观察；执行层已支持单腿与多腿 paper 事件时间线回放。
- complement 退出基线：app 内独立 `Complement Position Monitor` 仅在双腿 buy fill 后登记 pair 头寸；当 `sum(best_bid)` 回归目标阈值（默认 1.0）、持仓超时（默认 1h）或 market 到期时发出 bundle sell 机会；`max_hold/market_end` 去风险退出会携带 `signal.force_exit=true`，允许在负边际场景完成去风险平仓；卖单终态会回写仓位并释放资金用于后续机会。
- complement 不平衡修复基线：当 bundle buy/sell 出现腿成交不平衡时，orchestrator MUST 触发单腿去风险修复卖出（`strategy_id=complement_repair_v1`，走 RiskGuard + ExecutionEngine + EventStore）；若修复未能完全成交，MUST 将 pair 置为 frozen（`COMPLEMENT_REPAIR_FROZEN_PAIR`）并阻止后续同 pair 新开仓，避免裸露风险静默扩大。
- monitor 恢复语义：快照恢复时 MUST 过滤无效/重复仓位，并在跨 run 恢复场景清除 `pending_exit`，避免因旧 run 中断导致仓位长期卡死。
- closeout 闭盘防护：对已过 `end_ts_ms` 的 active market，主链路 MUST 在 normalizer 前丢弃 raw 消息，并 SHOULD 在 Polymarket 模式收缩 WS 订阅移除闭盘 token；执行前风控仍以 `RISK_MARKET_CLOSED` 作为最终买单兜底。

## 6. Failure Flow (MVP)
- WS 断线: 进入 reconnect backoff；恢复后触发 REST 补全窗口。
- WS 读空闲超时: 触发 `ingestion_stream_idle_timeout` 后进入 reconnect backoff；恢复后触发 REST 补全窗口。
- REST 超时: 按可重试策略重试；snapshot/recovery 阶段超过超时上限时 MUST 触发明确恢复失败事件（如 `recovery_snapshot_phase_timeout` 或 `ingestion_reconnect_timeout_exceeded`），避免静默卡顿。
- 数据异常: 丢弃非法事件并记录 `data_integrity_error`。
- 闭盘市场消息: 对 `now_ms >= end_ts_ms` 的 active market raw 消息 MUST 丢弃；Polymarket 模式 SHOULD 尝试重连并移除闭盘 token 订阅，失败时保持“丢弃但不中断主链路”。
- 数据异常升级: 当 1 分钟完整性错误率或连续错误数超过阈值时，MUST 触发 `data_integrity_alert_threshold_exceeded`，并可进入 `degraded_mode`。
- 候选池扫描异常: Gamma/CLOB 扫描请求失败时 MUST 重试并记录 `candidate_pool_scan_failed`；若仍失败，MUST 保持当前 active pair 继续运行主链路。
- 切盘连接异常: candidate switch / closed-market unsubscribe / startup 的 ingestion connect MUST 受统一连接超时门控；超时或失败时 MUST 输出阶段化事件并受控失败，禁止无边界阻塞。
- Closeout 持仓监控异常: `/book` 拉取失败时 MUST 告警并跳过本轮，不得中断主链路；未成交卖单终态（cancel/expired/rejected）后 MUST 清除 pending 状态以便后续重试。
- monitor 状态持久化/恢复异常: 快照读写失败时 MUST 记录结构化告警并继续主链路；恢复失败场景下 monitor MAY 以空仓位继续运行，但不得导致主循环退出。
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
