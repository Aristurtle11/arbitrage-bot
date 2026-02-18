# ERROR_POLICY

## Meta
- version: 0.2
- status: draft
- owner: dzc
- updated_at: 2026-02-18
- source_of_truth: `docs/INTERFACE_SPEC.md`

## 1. Goal
定义统一错误分类、重试策略和降级策略，确保运行稳定性与可观测性。  
所有模块错误 MUST 映射到本文件的标准类型。

## 2. Error Taxonomy
| Error Type | Description | Retryable | Default Action |
| --- | --- | --- | --- |
| `ConfigError` | 配置缺失/非法 | NO | 启动失败并退出 |
| `ConnectivityError` | 网络连接异常（WS/REST） | YES | 重连/重试并记录 |
| `RateLimitError` | 上游限流 | YES | 退避重试，降低请求频率 |
| `DataIntegrityError` | 数据字段非法或不一致 | NO | 丢弃消息并告警 |
| `StrategyError` | 策略执行异常 | NO | 跳过该事件，保留主流程 |
| `RiskLimitError` | 执行前风控拒单（阈值超限/冷却/熔断） | NO | 拒绝订单并记录机器码 |
| `ExecutionError` | 模拟执行失败 | LIMITED | 按错误码执行固定动作 |
| `StorageError` | 持久化读写异常 | YES | 限次重试，失败升级 |
| `InternalError` | 未预期程序错误 | NO | 标记 fatal，触发退出 |

## 3. Severity Levels
| Level | Meaning | Action |
| --- | --- | --- |
| `S0` | Info | 记录日志，不影响流程 |
| `S1` | Warning | 降级运行，继续处理 |
| `S2` | Error | 受控失败，触发重试/熔断 |
| `S3` | Fatal | 立即停止进程并返回非零退出 |

## 4. Retry Policy
| Scenario | Strategy |
| --- | --- |
| WS reconnect | exponential backoff: 500ms -> 30s, unlimited attempts |
| Polymarket `/book` request | fixed attempts: 3, `429` 优先消费 `Retry-After`；其余可重试错误使用 exponential backoff + jitter（base 150ms） |
| Polymarket REST snapshot/recovery `/book` | fixed attempts: 3, request timeout 默认 3s，`429` 优先消费 `Retry-After` 并向共享预算器注入 cooldown；其余可重试错误使用 exponential backoff + jitter（base 200ms） |
| Recovery reconnect stage | 每次 connect 受超时上限约束（默认 6s），整体 reconnect/recovery 阶段受最大耗时上限约束（默认 30s）；超限返回 `RECOVERY_TIMEOUT` 受控失败 |
| Gamma markets request | fixed attempts: 3, `429` 优先消费 `Retry-After`；网络/读失败使用 exponential backoff + jitter（base 250ms） |
| EventStore append | fixed attempts: 2, interval 200ms |
| Replay load | fixed attempts: 2, interval 500ms |

## 4.1 Deterministic Error Code Actions
重试路径日志 MUST 至少携带 `error_code`，以区分 `RATE_LIMIT_ERROR` 与 `CONNECTIVITY_ERROR/READ_ERROR`。

| Error Type | Error Code | Severity | Retry | Action |
| --- | --- | --- | --- | --- |
| `StrategyError` | `STRATEGY_INVALID_INPUT` | S1 | 0 | 丢弃事件，继续主流程 |
| `StrategyError` | `STRATEGY_PANIC_GUARD` | S2 | 0 | 隔离该策略实例并告警 |
| `DataIntegrityError` | `missing_*` | S1 | 0 | 丢弃消息并记录缺失字段告警 |
| `DataIntegrityError` | `unknown_message_shape` | S2 | 0 | 丢弃消息并触发完整性升级告警 |
| `DataIntegrityError` | `invalid_ts_event_ms` | S2 | 0 | 丢弃消息并触发完整性升级告警 |
| `RateLimitError` | `RATE_LIMIT_ERROR` | S1 | 3 | 按 `Retry-After` 或指数退避 + 抖动重试，并触发请求预算 cooldown 降载 |
| `ConnectivityError` | `RECOVERY_TIMEOUT` | S2 | LIMITED | 对 reconnect/snapshot 阶段执行有界重试；超过恢复阶段 SLA 后受控失败并输出阶段化恢复事件 |
| `RiskLimitError` | `RISK_INVALID_ORDER_SIZE` | S1 | 0 | 拒绝订单并记录 |
| `RiskLimitError` | `RISK_MAX_ORDER_SIZE` | S1 | 0 | 拒绝订单并记录 |
| `RiskLimitError` | `RISK_MAX_TOTAL_EXPOSURE` | S1 | 0 | 拒绝订单并记录 |
| `RiskLimitError` | `RISK_INSUFFICIENT_CAPITAL` | S1 | 0 | 拒绝订单并记录（余额不足） |
| `RiskLimitError` | `RISK_COOLDOWN_ACTIVE` | S1 | 0 | 拒绝订单并记录 |
| `RiskLimitError` | `RISK_MARKET_REENTRY_LOCK` | S1 | 0 | 拒绝订单并记录（市场重入锁） |
| `RiskLimitError` | `RISK_MARKET_CLOSED` | S1 | 0 | 拒绝买单并记录（市场已闭盘） |
| `RiskLimitError` | `RISK_CIRCUIT_OPEN` | S1 | 0 | 暂停新订单并记录 |
| `ExecutionError` | `EXECUTION_INVALID_ORDER` | S1 | 0 | 拒绝订单并记录 |
| `ExecutionError` | `EXECUTION_TIMEOUT` | S2 | 1 | 重试 1 次，失败后拒绝 |
| `ExecutionError` | `EXECUTION_BUNDLE_LEG_REJECTED` | S1 | 0 | 标记 bundle 失败并记录 |
| `ExecutionError` | `EXECUTION_BUNDLE_TIMEOUT` | S2 | 1 | 标记 bundle 超时并记录 |
| `ExecutionError` | `EXECUTION_BUNDLE_UNFILLED_REMAINDER` | S1 | 0 | 标记 bundle 余量未成交并记录 |
| `ExecutionError` | `COMPLEMENT_REPAIR_UNBALANCED_BUY_FILL` | S1 | 0 | 触发单腿去风险修复卖出并记录 |
| `ExecutionError` | `COMPLEMENT_REPAIR_UNBALANCED_SELL_FILL` | S1 | 0 | 触发单腿去风险修复卖出并记录 |
| `ExecutionError` | `COMPLEMENT_REPAIR_FROZEN_PAIR` | S2 | 0 | 冻结 pair，阻止后续新开仓并升级告警 |
| `ExecutionError` | `EXECUTION_STORE_UNAVAILABLE` | S2 | 2 | 重试 2 次，失败后进入 degraded |
| `StorageError` | `STORAGE_IO_ERROR` | S2 | 2 | 重试后升级为 S3 |
| `InternalError` | `UNREACHABLE_STATE` | S3 | 0 | 立即受控退出 |

## 5. Circuit Breaker Policy
- 连续 `ConnectivityError` 超过阈值（默认 20 次）时进入 `degraded_mode`。
- `degraded_mode` 下策略引擎 MUST 暂停新机会发出，直到数据恢复。
- 退出 `degraded_mode` 需连续健康心跳通过（默认 3 次）。

## 6. Fail-Safe Rules
- R1: 任何 `S3` 错误 MUST 触发 `process_terminating` 事件日志。
- R2: 任何写盘失败 MUST 至少保留 stderr 日志，防止静默失败。
- R3: 对单条脏数据错误 MUST 避免级联影响整体数据流。
- R4: `paper` 模式下禁止升级到任何真实执行路径。
- R5: 任何未识别错误码 MUST 映射为 `InternalError/UNREACHABLE_STATE`。

## 7. Post-MVP Extension Rules
- 新错误类别 MUST 同步更新本文件和 `docs/OBSERVABILITY_SPEC.md`。
- 引入 live trading 前 MUST 细化风控错误分类（账户余额、保证金、仓位集中度等）。
