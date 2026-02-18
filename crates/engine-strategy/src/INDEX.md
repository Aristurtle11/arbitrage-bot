# crates/engine-strategy/src/INDEX

目录定位（Directory Position）：
- 本目录承载策略实现代码。

| 成员 | 地位 | 功能 |
| --- | --- | --- |
| [lib.rs](lib.rs) | 策略实现 | 提供 `MarketStateStore` 聚合行情状态（快照+增量）、可插拔 `StrategyEngine`（按策略 ID 构建，支持 `StrategyBuildOptions` 注入策略构建期元数据），以及 `BookEdgeStrategy`、`ComplementArbStrategy`（支持 `complement_arb_v1/complement_arb_mid_v1/complement_arb_5m_v1`）与 `CloseoutProbStrategy`（2h 尾盘 + `0.8 < dominant implied probability < 0.98` 入场 + `p_est=1` 扣费后正边际 + `>=0.99` 提前止盈卖出）；策略输出载荷保持 `OpportunityPayload` 约定（signal/runtime/pair/bundle）以供下游强类型消费 |
