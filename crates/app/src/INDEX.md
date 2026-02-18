# crates/app/src/INDEX

目录定位（Directory Position）：
- 本目录为应用运行入口源码目录。

| 成员 | 地位 | 功能 |
| --- | --- | --- |
| [main.rs](main.rs) | 进程入口 | 薄入口：仅负责启动 Tokio runtime 并委托 `orchestrator::run`，不承载业务编排细节 |
| [orchestrator.rs](orchestrator.rs) | 编排主模块 | 应用运行核心编排（参数解析、行情接入、候选扫描切盘、complement/closeout 持仓监控、策略/风控/执行/存储主循环）；机会载荷关键读取统一经 `domain::OpportunityPayload` typed view；`/book` top-of-book 拉取/解析统一委托 `adapters-market::fetch_polymarket_top_of_book`；后台 scanner/complement/closeout monitor 采用受监督生命周期（`JoinHandle` 持有、异常退出退避重启、显式 shutdown 回收）；支持 degraded 模式机会抑制与心跳恢复 |
| [risk_guard.rs](risk_guard.rs) | 风控守卫 | 提供执行前风险判定（单笔上限、总敞口、冷却窗口、重入锁、熔断阈值；含 bundle 的 leg-level + bundle-level 校验；买单在 `now_ms >= end_ts_ms` 时按 `RISK_MARKET_CLOSED` 拒绝）与拒单执行事件构造，输出机器可读 `RISK_*` 原因码；维护 paper 资金池（默认 50）、买入扣减与卖出回款，以支持“余额耗尽停止下单、回款后继续下单”语义 |
| [runtime_health.rs](runtime_health.rs) | 运行健康模块 | 管理 `process_heartbeat` 统计窗口、数据完整性阈值告警、`degraded_mode` 进入/退出状态机（连续健康心跳恢复） |
