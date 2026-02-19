# crates/app/src/INDEX

目录定位（Directory Position）：
- 本目录为应用运行入口源码目录。

| 成员 | 地位 | 功能 |
| --- | --- | --- |
| [main.rs](main.rs) | 进程入口 | 薄入口：仅负责启动 Tokio runtime 并委托 `orchestrator::run`，不承载业务编排细节 |
| [orchestrator.rs](orchestrator.rs) | 编排主模块 | 应用运行核心编排（参数解析、行情接入、候选扫描切盘、monitor 启停监督、策略/风控/执行/存储主循环）；机会载荷关键读取统一经 `domain::OpportunityPayload` typed view；`/book` top-of-book 拉取/解析统一委托 `adapters-market`，并消费 fetch telemetry 聚合请求健康指标；scanner/complement/closeout/recovery 共享 `RequestBudgetGovernor`（QPS + burst）治理 `/book` 请求并发；auto scanner 已引入“单周期 token `/book` 去重缓存 + 压力自适应降频降并发”（`candidate_scan_cycle_completed`/`candidate_scan_pressure_changed`）并内建 short-cycle `baseline + boundary 5-shot + T+30s fallback` 调度（`candidate_scan_triggered`），以削减短周期请求放大并提升切盘时效；complement monitor 已按策略分档收紧最小刷新间隔与 `/book` timeout/retry，closeout/complement monitor 均采用“deadline 优先 + 最小刷新间隔 + 有界 worker + 调度分片”模型并输出 `*_monitor_cycle_completed` 循环延迟与请求健康字段；短周期 reconnect profile 已分档固化（`5m` stream idle-timeout 调整为 `1200ms`）；Gamma 市场拉取路径已升级为限流感知重试（`429 -> RATE_LIMIT_ERROR`、优先消费 `Retry-After`、指数退避 + 抖动、重试日志带 `error_code/status_code/retry_after_ms`）；startup/候选切盘/闭盘退订的 ingestion connect 已统一纳入超时门控（`ingestion_connect_*`）并输出连接延迟指标；complement bundle 不平衡成交会触发 `complement_repair_v1` 单腿修复，失败则将 pair 冻结并阻止新开仓；集成回归用例 `exit_recovery_capital_recycle_path_is_regression_guarded` 固化 `target/max_hold/market_end + restart recovery + capital recycle + duplicate-sell suppression` 组合路径；后台 scanner/complement/closeout monitor 采用受监督生命周期（`JoinHandle` 持有、异常退出退避重启、显式 shutdown 回收）；支持 degraded 模式机会抑制与心跳恢复 |
| [orchestrator/monitor_state.rs](orchestrator/monitor_state.rs) | monitor 状态子模块 | 管理 closeout/complement 持仓快照路径、状态落盘、重启恢复、invalid/duplicate 过滤与 open-position gate 重建 |
| [orchestrator/monitor_sync.rs](orchestrator/monitor_sync.rs) | monitor 同步子模块 | 管理 closeout/complement pending-order 解析、execution 时间线汇总、monitor command 同步、complement 不平衡腿修复计划生成 |
| [risk_guard.rs](risk_guard.rs) | 风控守卫 | 提供执行前风险判定（单笔上限、总敞口、冷却窗口、重入锁、熔断阈值；含 bundle 的 leg-level + bundle-level 校验；买单在 `now_ms >= end_ts_ms` 时按 `RISK_MARKET_CLOSED` 拒绝）与拒单执行事件构造，输出机器可读 `RISK_*` 原因码；维护 paper 资金池（默认 50）、买入扣减与卖出回款，以支持“余额耗尽停止下单、回款后继续下单”语义 |
| [runtime_health.rs](runtime_health.rs) | 运行健康模块 | 管理 `process_heartbeat` 统计窗口、数据完整性阈值告警、`degraded_mode` 进入/退出状态机（连续健康心跳恢复） |
