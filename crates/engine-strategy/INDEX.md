# crates/engine-strategy/INDEX

目录定位（Directory Position）：
- 策略引擎 crate，负责机会检测。

| 成员 | 地位 | 功能 |
| --- | --- | --- |
| [Cargo.toml](Cargo.toml) | crate 配置 | 声明策略层依赖 |
| [src/INDEX.md](src/INDEX.md) | 源码索引 | 行情状态聚合（`MarketStateStore`）、可插拔策略框架（`StrategyEngine`）与 `book_edge_v1`（兼容 `placeholder_v1`）、`complement_arb_v1/complement_arb_mid_v1/complement_arb_5m_v1`（成对市场互补套利机会检测）实现 |
