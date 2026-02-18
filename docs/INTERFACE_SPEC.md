# INTERFACE_SPEC

## Meta
- version: 0.2
- status: draft
- owner: dzc
- updated_at: 2026-02-18
- source_of_truth: `docs/ARCHITECTURE.md`

## 1. Goal
定义模块间接口契约，作为 Rust trait 与 adapter 实现的直接蓝图。  
接口契约变更必须先改本文档，再改代码。

## 2. Core Interface List
| Interface | Responsibility | Consumer |
| --- | --- | --- |
| `MarketStream` | 提供实时行情流 | Ingestion runtime |
| `SnapshotClient` | 提供 REST 快照/补全数据 | Ingestion runtime |
| `EventNormalizer` | 原始消息到 `MarketEvent` 的转换 | Strategy runtime |
| `Strategy` | `MarketEvent` 到 `OpportunityEvent` 的决策接口 | Strategy engine |
| `RiskGuard` (app-local) | `OpportunityEvent` 执行前风控裁决 | App orchestrator |
| `ExecutionEngine` | `OpportunityEvent` 到 `ExecutionEvent` 的执行接口 | App orchestrator |
| `EventStore` | 事件持久化与回放查询 | All runtimes |

## 3. Contract Sketch (Rust-like)
```rust
#[async_trait]
pub trait MarketStream {
    async fn connect(&self) -> Result<(), IngestionError>;
    async fn next_message(&mut self) -> Result<RawMarketMessage, IngestionError>;
    async fn shutdown(&mut self, deadline_ms: u64) -> Result<(), IngestionError>;
}

#[async_trait]
pub trait SnapshotClient {
    async fn fetch_snapshot(&self, market_id: &str) -> Result<RawSnapshot, IngestionError>;
}

pub trait EventNormalizer {
    fn normalize(&self, raw: OrderedRawMessage, ctx: &NormalizeContext)
        -> Result<Vec<MarketEvent>, NormalizeError>;
}

pub trait Strategy {
    fn on_market_event(&mut self, event: &MarketEvent, ctx: &StrategyContext)
        -> Result<Vec<OpportunityEvent>, StrategyError>;
}

pub trait RiskGuard {
    fn evaluate(&mut self, opp: &OpportunityEvent, order_size: Decimal, now_ms: i64)
        -> RiskDecision;
}

#[async_trait]
pub trait ExecutionEngine {
    async fn on_opportunity(&mut self, opp: &OpportunityEvent, ctx: &ExecutionContext)
        -> Result<Vec<ExecutionEvent>, ExecutionError>;
    async fn shutdown(&mut self, deadline_ms: u64) -> Result<(), ExecutionError>;
}

#[async_trait]
pub trait EventStore {
    async fn append(&self, event: &StoredEvent) -> Result<(), StorageError>;
    async fn load_range(&self, query: ReplayQuery) -> Result<Vec<StoredEvent>, StorageError>;
    async fn flush(&self, deadline_ms: u64) -> Result<(), StorageError>;
}
```

## 4. Behavioral Contracts
- C1: 接口返回错误 MUST 分类到 `docs/ERROR_POLICY.md` 中的标准错误类型。
- C2: `EventStore.append` MUST 按 `StoredEvent.idempotency_key` 实现幂等写入。
- C3: `Strategy.on_market_event` MUST 无阻塞 I/O；I/O 由外层 orchestration 负责。
- C4: `ExecutionEngine` 在 MVP MUST 仅实现 paper trading 语义。
- C5: 优雅停机时，调用顺序 MUST 为 `MarketStream.shutdown -> ExecutionEngine.shutdown -> EventStore.flush`。
- C6: 任意 `shutdown/flush` 超时 MUST 返回明确错误码并记录剩余积压量。
- C7: `SnapshotClient.fetch_snapshot` 返回值 MUST 包含全量订单簿层级（`book_bids/book_asks`）与买一卖一字段。
- C8: Strategy 输入流 SHOULD 经过 `MarketStateStore` 补全，使增量事件可回退到最近快照状态。
- C9: `ExecutionEngine.on_opportunity` 调用前 MUST 经过 `RiskGuard`，拒绝分支 MUST 产出机器可读 `RISK_*` 原因码并可持久化回放。
- C10: `EventNormalizer` MUST 执行消息形态必填字段校验：`ws_book/rest_snapshot/mock_book_like` 需完整 top-of-book 与 depth；`ws_price_change` 需 price + side size + top-of-book；未知形态 MUST 拒绝并返回 `unknown_message_shape`。
- C11: 当 `OpportunityEvent.inputs.signal.bundle_legs` 存在时，`ExecutionEngine` MUST 执行多腿 bundle 路径并产出 leg + bundle 执行事件；`RiskGuard` MUST 同时执行 leg-level 与 bundle-level 校验。
- C12: 当 `market-select-mode=auto` 时，orchestrator MUST 维护候选池扫描通道；候选扫描失败 MUST 不中断主链路行情消费，仅记录告警并继续当前 active pair。
- C13: `OpportunityEvent.inputs` 的读取 MUST 经由 `domain::OpportunityPayload` typed view，app/risk/execution/strategy 不得在关键路径直接依赖字符串 key 提取交易关键字段。
- C14: CLOB `/book` top-of-book 拉取与 JSON 解析 MUST 通过 `adapters-market` 统一 helper（`fetch_polymarket_top_of_book`）实现；app 层不得重复实现重试与字段解析逻辑。
- C15: scanner 与 complement/closeout monitor 等后台协程 MUST 由 orchestrator 监督（持有 `JoinHandle`、异常退出退避重启、停机显式 shutdown + join），不得仅靠 channel 断开被动感知。
- C16: ingestion 与 storage 的 dedup 缓存 MUST 采用有界策略；缓存淘汰后允许旧幂等键再次进入写入/处理路径，行为需可测试与可解释。
- C17: 当 `complement_arb_*` 机会产生 buy fill 后，orchestrator MUST 将 pair 持仓同步到 `Complement Position Monitor`；monitor 在 `sum(best_bid)>=target`、`max_hold` 或 `market_end` 触发时 MUST 发出 `OpportunityEvent(side=sell,bundle)` 并在执行终态后回写仓位状态。
- C18: 当 `OpportunityEvent.inputs.signal.force_exit=true` 且 `signal.side=sell` 时，`ExecutionEngine` MUST 允许去风险退出在 `edge_after_fee_bps<=0` 场景继续执行；非 force-exit 路径仍保持非正边际拒绝策略。
- C19: 当 complement bundle buy/sell 终态出现腿成交不平衡时，orchestrator MUST 进入修复工作流（单腿去风险卖出走 `RiskGuard -> ExecutionEngine -> EventStore`）；若修复未完成 MUST 将该 pair 置为 frozen 并阻止后续同 pair 新开仓。

## 5. Timeout and Retry Baseline
| Interface | Timeout | Retry |
| --- | --- | --- |
| `MarketStream.connect` | 5s | exponential backoff, max 30s |
| `SnapshotClient.fetch_snapshot` | 3s | max 3 retries |
| `EventStore.append` | 2s | max 2 retries |
| `EventStore.flush` | 5s | no retry, fail-fast |

## 6. Idempotency Contract
- `MarketEvent`: native key `event_id`。
- `OpportunityEvent`: native key `opportunity_id`。
- `ExecutionEvent`: native key `execution_event_id`。
- 存储层统一键：`StoredEvent.idempotency_key = <event_type>:<native_key>`。
- 存储层 MUST 支持重复写入不产生重复副作用。

## 7. Recovery Merge Contract
- M1: Ingestion 层 MUST 先做 `dedup`（按 `event_id`）再做 `reorder`（按 `ts_event_ms/source_seq`）。
- M2: 对缺失序列 MUST 标记 gap 并触发 REST recovery window。
- M3: `recovery_applied=true` 的事件 MUST 保留来源标签，供回放核对。

## 8. Versioning Rule
- 接口变更分级：
  - 非破坏: 新增方法有默认实现或新增可选字段。
  - 破坏: 删除方法、修改方法签名、修改必填字段。
- 破坏性变更 MUST 走 ADR，并在 BACKLOG 中创建迁移任务。
