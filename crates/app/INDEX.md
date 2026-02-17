# crates/app/INDEX

目录定位（Directory Position）：
- 应用入口 crate，负责启动、编排与生命周期管理。

| 成员 | 地位 | 功能 |
| --- | --- | --- |
| [Cargo.toml](Cargo.toml) | crate 配置 | 声明 app 依赖（含 slug 自动解析所需 HTTP 依赖） |
| [src/INDEX.md](src/INDEX.md) | 源码索引 | main 入口、source/slug 解析、`MarketStateStore` + `RiskGuard` 接入、paper 执行编排与可观测性最小基线（`low-latency/debug-replay` 双模式 + 数据完整性阈值告警，策略支持 `book_edge_v1/complement_arb_v1/complement_arb_mid_v1/complement_arb_5m_v1`，并支持 `--market-select-mode auto` 候选池并发扫描与动态切换） |
