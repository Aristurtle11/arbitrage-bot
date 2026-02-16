# crates/app/src/INDEX

目录定位（Directory Position）：
- 本目录为应用运行入口源码目录。

| 成员 | 地位 | 功能 |
| --- | --- | --- |
| [main.rs](main.rs) | 进程入口 | 支持 mock/polymarket source 切换、`--market-slug` 自动解析 token ids、`--strategies` 启用策略插件（默认 `book_edge_v1`，支持 `complement_arb_v1`），接入 `MarketStateStore`、`RiskGuard` 串联策略/执行/存储；支持 `--market-select-mode auto` 在 app 内并发扫描候选并按阈值动态切换互补 market pair；支持 `signal.bundle_legs` 机会的 bundle 风控校验；支持 `--run-mode low-latency|debug-replay`（默认低延迟）并按模式切换事件持久化范围；支持 `--max-events -1` 无限运行语义；支持数据完整性阈值告警参数（rate/min-samples/consecutive） |
| [risk_guard.rs](risk_guard.rs) | 风控守卫 | 提供执行前风险判定（单笔上限、总敞口、冷却窗口、熔断阈值；含 bundle 的 leg-level + bundle-level 校验）与拒单执行事件构造，输出机器可读 `RISK_*` 原因码 |
