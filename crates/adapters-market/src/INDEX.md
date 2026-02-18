# crates/adapters-market/src/INDEX

目录定位（Directory Position）：
- 本目录承载市场适配实现。

| 成员 | 地位 | 功能 |
| --- | --- | --- |
| [lib.rs](lib.rs) | 市场适配实现 | mock 流（支持有限事件与无限事件两种模式）、Polymarket WS/REST adapter（支持数组盘口快照 + `price_changes` 增量）、统一 `/book` top-of-book 拉取/解析 helper（供 scanner 与 closeout/complement monitor 复用，`429 -> RATE_LIMIT_ERROR`、优先消费 `Retry-After`、指数退避 + 抖动、重试日志带 `error_code`）；`/book` helper 已补齐 telemetry 输出（attempt/retry/429/budget-wait）供上层计算 `retry_amplification` 与 `budget_denied`；Polymarket REST snapshot/recovery `/book` 拉取已具备请求超时+重试+错误分级（含 `RECOVERY_TIMEOUT`）与阶段化恢复事件、共享 `RequestBudgetGovernor`（QPS + burst）用于 `/book` 请求预算治理（scanner/monitor/recovery 可复用，连续限流会注入 cooldown 反馈抑制重试风暴）、断线重连+REST fallback（reconnect + snapshot phase 均受超时上限与最大恢复时长约束，reconnect backoff 支持指数增长到 cap，WS 读空闲超时触发 `ingestion_stream_idle_timeout` 并进入恢复流程，超限受控失败而非静默卡顿）、有界去重协调器（防止 dedup key 长时无界增长）、带语义校验的数据归一化器（schema/invariant，缺失上游 timestamp 直接拒绝，且按消息形态执行必填字段校验并拒绝未知形态） |
