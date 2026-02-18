# DOMAIN_MODEL

## Meta
- version: 0.2
- status: draft
- owner: dzc
- updated_at: 2026-02-17
- source_of_truth: `docs/PROJECT_CHARTER.md`

## 1. Goal
统一定义套利机器人的核心数据对象，避免不同模块各自解释字段含义。  
本文件是策略、执行、存储与回放的共同契约。

## 2. Primitive Types
| Type | Definition | Rule |
| --- | --- | --- |
| `RunId` | 本次运行唯一标识（UUID string） | MUST 全局唯一 |
| `EventId` | 事件唯一标识 | MUST 幂等可判定 |
| `MarketId` | 市场唯一标识（上游原始 ID） | MUST 原样保留 |
| `OutcomeId` | 市场 outcome 标识 | MAY 为空（非 outcome 级事件） |
| `Price` | 价格（Decimal） | MUST `>= 0` |
| `Size` | 数量（Decimal） | MUST `>= 0` |
| `Bps` | 基点（1 bps = 0.01%） | 用于 edge/slippage 表达 |
| `TsMs` | Unix epoch milliseconds (UTC) | MUST 使用 UTC |
| `SourceSeq` | 上游源序列号（u64） | SHOULD 单调递增 |
| `IdempotencyKey` | 存储幂等键 | MUST 全局唯一（按 event type） |
| `OrderBookLevel` | `price + size` 的挂单档位 | MUST 非负 |

## 3. Time Semantics
- `ts_event_ms`: 上游事件产生时间。
- `ts_ingest_ms`: 本系统接收时间。
- `ts_process_ms`: 模块处理完成时间。
- 延迟分析 MUST 使用以上三个时间点计算。
- `ts_event_ms` MUST 直接来自上游消息时间戳；若缺失或非法，消息 MUST 被拒绝（`DataIntegrityError/invalid_ts_event_ms`）。

## 4. Core Entities

### 4.1 MarketEvent
| Field | Type | Description |
| --- | --- | --- |
| `event_id` | `EventId` | 事件幂等键 |
| `run_id` | `RunId` | 运行会话 |
| `source` | enum(`ws`,`rest`) | 数据来源 |
| `market_id` | `MarketId` | 市场标识 |
| `outcome_id` | `OutcomeId?` | outcome 标识 |
| `best_bid` | `Price?` | 最优买价 |
| `best_ask` | `Price?` | 最优卖价 |
| `last_trade` | `Price?` | 最近成交价 |
| `bid_size` | `Size?` | 买一数量 |
| `ask_size` | `Size?` | 卖一数量 |
| `book_bids` | `OrderBookLevel[]` | 买盘全量档位（可为空） |
| `book_asks` | `OrderBookLevel[]` | 卖盘全量档位（可为空） |
| `source_seq` | `SourceSeq?` | 上游源序列 |
| `recovery_applied` | bool | 是否来自断线恢复补洞流程 |
| `ts_event_ms` | `TsMs` | 上游时间 |
| `ts_ingest_ms` | `TsMs` | 入站时间 |

### 4.2 OpportunityEvent
| Field | Type | Description |
| --- | --- | --- |
| `opportunity_id` | string | 机会 ID |
| `run_id` | `RunId` | 运行会话 |
| `strategy_id` | string | 策略标识 |
| `market_id` | `MarketId` | 市场标识 |
| `edge_bps` | `Bps` | 估计边际收益 |
| `confidence` | Decimal(0..1) | 信号置信度 |
| `reason` | string | 触发原因摘要 |
| `inputs` | json | 核心输入快照（持久化与回放原始载荷） |
| `ts_decision_ms` | `TsMs` | 决策时间 |

`inputs` 在策略 v1（`book_edge_v1`）中 SHOULD 包含以下可执行子字段：
- `signal.side`
- `signal.force_exit`
- `signal.entry_price`
- `signal.target_price`
- `signal.edge_after_fee_bps`
- `signal.suggested_size`
- `signal.ttl_ms`

`inputs` 在修复策略（`complement_repair_v1`）中 SHOULD 额外包含：
- `repair.pair_key`
- `repair.trigger`
- `repair.reason_code`
- `repair.exposed_market_id`
- `repair.exposed_size`

`inputs` 读取契约（AB-029）：
- 关键路径 MUST 通过领域层 typed view（`OpportunityPayload`）访问 `signal/runtime/pair/bundle/legs`，禁止在 app/risk/execution 中散落字符串路径解析。
- typed view MUST 兼容数值字段的字符串/数值两种编码（如 `entry_price/suggested_size/ttl_ms/end_ts_ms`）。
- `signal.force_exit` 默认值 MUST 为 `false`；当其为 `true` 且 `signal.side=sell` 时，表示该机会属于去风险退出语义，`edge_after_fee_bps` MAY 为负值。
- `signal.bundle_legs` MUST 区分三种状态：`missing` / `invalid type` / `present`（含空数组），以支持确定性错误处理。

### 4.3 SimOrderIntent
| Field | Type | Description |
| --- | --- | --- |
| `order_id` | string | 模拟订单 ID |
| `run_id` | `RunId` | 运行会话 |
| `opportunity_id` | string | 来源机会 ID |
| `market_id` | `MarketId` | 市场标识 |
| `side` | enum(`buy`,`sell`) | 买卖方向 |
| `price` | `Price` | 挂单价格 |
| `size` | `Size` | 下单数量 |
| `max_slippage_bps` | `Bps` | 最大滑点容忍 |
| `ts_submit_ms` | `TsMs` | 提交时间 |

### 4.4 ExecutionEvent
| Field | Type | Description |
| --- | --- | --- |
| `execution_event_id` | string | 执行事件 ID |
| `opportunity_id` | string | 来源机会 ID（用于直接关联策略信号） |
| `strategy_id` | string | 来源策略 ID |
| `market_id` | `MarketId` | 执行对应市场标识 |
| `market_slug` | string? | 市场 slug（若运行时可解析则填充） |
| `order_id` | string | 关联订单 |
| `order_size` | `Size` | 订单原始数量快照（来自 `SimOrderIntent.size`） |
| `status` | enum(`accepted`,`partial_fill`,`filled`,`cancelled`,`rejected`,`expired`) | 执行状态 |
| `filled_size` | `Size` | 已成交数量 |
| `avg_fill_price` | `Price?` | 平均成交价 |
| `fee` | Decimal | 手续费（模拟） |
| `pnl_estimate` | Decimal | 估算盈亏 |
| `error_code` | string? | 失败码（例如 `EXECUTION_*` 或 `RISK_*`） |
| `ts_execution_ms` | `TsMs` | 执行时间 |

多腿 bundle 约定（MVP 扩展）：
- `order_id` SHOULD 使用可回放前缀约定：`order-<opportunity_id>:leg-<n>:<market_id>` 与 `order-<bundle_id>:bundle`。
- bundle 终态事件与 leg 终态事件均归类为 `ExecutionEvent` 并进入统一回放流。

### 4.5 StoredEvent
| Field | Type | Description |
| --- | --- | --- |
| `stored_event_id` | string | 存储记录 ID |
| `run_id` | `RunId` | 运行会话 |
| `event_type` | enum(`market`,`opportunity`,`execution`,`system`) | 事件类型 |
| `idempotency_key` | `IdempotencyKey` | 统一幂等键（示例：`market:<event_id>`） |
| `payload` | json | 原始事件载荷 |
| `ts_persist_ms` | `TsMs` | 持久化时间 |

### 4.6 RawSnapshot
| Field | Type | Description |
| --- | --- | --- |
| `market_id` | `MarketId` | 快照所属市场 |
| `ts_snapshot_ms` | `TsMs` | 快照时间 |
| `best_bid` | `Price?` | 买一价格 |
| `best_ask` | `Price?` | 卖一价格 |
| `bid_size` | `Size?` | 买一数量 |
| `ask_size` | `Size?` | 卖一数量 |
| `book_bids` | `OrderBookLevel[]` | 买盘全量档位 |
| `book_asks` | `OrderBookLevel[]` | 卖盘全量档位 |

### 4.7 MarketState
| Field | Type | Description |
| --- | --- | --- |
| `market_id` | `MarketId` | 状态对应市场 |
| `outcome_id` | `OutcomeId?` | 最新 outcome 标识 |
| `best_bid` | `Price?` | 最新买一价格 |
| `best_ask` | `Price?` | 最新卖一价格 |
| `last_trade` | `Price?` | 最近一笔变动对应价格 |
| `bid_size` | `Size?` | 最新买一数量 |
| `ask_size` | `Size?` | 最新卖一数量 |
| `book_bids` | `OrderBookLevel[]` | 最近可用买盘深度 |
| `book_asks` | `OrderBookLevel[]` | 最近可用卖盘深度 |
| `last_event_id` | `EventId` | 驱动本状态的最后事件 |
| `last_ts_event_ms` | `TsMs` | 最后事件时间 |
| `seen_events` | `u64` | 聚合器处理事件计数 |

## 5. Invariants
- I1: `best_bid <= best_ask`（若两者同时存在）。
- I2: `filled_size <= order_size`（`order_size` 来源于 `SimOrderIntent.size`）。
- I3: `status=filled` 时 `filled_size MUST = order_size`。
- I4: 任意事件 MUST 具备可追踪 ID 与时间戳。
- I5: 所有金额和价格 MUST 使用 Decimal，禁止 float 直接持久化。
- I6: `StoredEvent.idempotency_key` MUST 在同一 `event_type` 下唯一。
- I7: `RawMarketMessage` MUST 满足消息形态必填字段：`ws_book/rest_snapshot/mock_book_like` 需 `best_bid/best_ask/bid_size/ask_size/book_bids/book_asks`；`ws_price_change` 需 `last_trade` 且至少一侧 `side size`，并具备 `best_bid/best_ask`。

## 6. State Machine (Paper Execution)
```text
created -> accepted -> partial_fill -> filled
created -> accepted -> cancelled
created -> rejected
accepted -> expired
bundle_created -> leg_* -> bundle_(filled|cancelled|expired|rejected)
```

## 7. Post-MVP Extension Rules
- 新增字段 MUST 默认向后兼容，禁止破坏既有解析路径。
- 删除字段 MUST 先经历至少一个版本的 deprecated 状态。
- 新对象类型 MUST 在本文件先定义，再进入实现层。
- 幂等键计算规则变更 MUST 走 ADR 并提供数据迁移策略。
