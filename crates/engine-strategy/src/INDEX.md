# crates/engine-strategy/src/INDEX

目录定位（Directory Position）：
- 本目录承载策略实现代码。

| 成员 | 地位 | 功能 |
| --- | --- | --- |
| [lib.rs](lib.rs) | 策略实现 | 提供 `MarketStateStore` 聚合行情状态（快照+增量）、可插拔 `StrategyEngine`（按策略 ID 构建），以及 `BookEdgeStrategy` 与 `ComplementArbStrategy`（成对市场 implied cost 互补套利机会检测，并输出 `signal.bundle_legs` / `bundle` 供多腿 paper 执行） |
