# crates/engine-strategy/src/INDEX

目录定位（Directory Position）：
- 本目录承载策略实现代码。

| 成员 | 地位 | 功能 |
| --- | --- | --- |
| [lib.rs](lib.rs) | 策略实现 | 提供 `MarketStateStore` 聚合行情状态（快照+增量）并从状态事件生成机会事件 |
