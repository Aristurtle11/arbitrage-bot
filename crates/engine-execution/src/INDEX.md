# crates/engine-execution/src/INDEX

目录定位（Directory Position）：
- 本目录承载执行层实现代码。

| 成员 | 地位 | 功能 |
| --- | --- | --- |
| [lib.rs](lib.rs) | 执行实现 | book-driven paper 执行状态机（accepted/partial_fill/filled/cancelled/expired/rejected），支持 `signal.bundle_legs` 多腿 bundle 执行与 bundle 终态输出；关键载荷读取统一经 `domain::OpportunityPayload`（而非散落字符串路径）计算 fill 路径、费用与估算 PnL，保持确定性执行事件 ID，并在执行事件中写入 `opportunity_id/strategy_id/market_id/market_slug` 追踪字段；当 `signal.force_exit=true` 且为卖出时允许非正 edge 的去风险退出执行，保留普通路径的边际拒单约束 |
