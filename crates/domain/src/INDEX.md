# crates/domain/src/INDEX

目录定位（Directory Position）：
- 本目录是领域定义源码目录。

| 成员 | 地位 | 功能 |
| --- | --- | --- |
| [lib.rs](lib.rs) | 领域核心 | 模型（含全量订单簿层级与可比较 `ExecutionStatus`，`ExecutionEvent` 携带 `opportunity_id/strategy_id/market_id/market_slug` 追踪字段）、错误（含 `DataIntegrityKind` 分类）、trait、通用时间函数；新增 `OpportunityPayload` typed view（`signal/runtime/pair/bundle/legs`）统一机会载荷解析并兼容字符串/数值混合编码；`OpportunitySignal` 补充 `force_exit`（兼容 bool/string/0/1 编码）用于显式区分去风险卖出语义 |
