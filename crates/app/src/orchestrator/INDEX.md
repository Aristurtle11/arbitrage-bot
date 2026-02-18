# crates/app/src/orchestrator/INDEX

目录定位（Directory Position）：
- 本目录承载 app orchestrator 的 monitor 子模块实现。
- 职责聚焦 monitor 状态持久化/恢复与 execution 同步，不扩展交易主链路边界。

| 成员 | 地位 | 功能 |
| --- | --- | --- |
| [monitor_state.rs](monitor_state.rs) | monitor 状态模块 | 负责 closeout/complement 持仓快照路径、状态落盘、启动恢复、去重过滤与 open-position 重建 |
| [monitor_sync.rs](monitor_sync.rs) | monitor 同步模块 | 负责机会载荷解析、execution 终态汇总、monitor command 同步与 complement 不平衡腿修复计划生成 |
