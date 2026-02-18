# scripts/INDEX

目录定位（Directory Position）：
- 本目录承载 Fractal Autonomy System 的执行层（L3）与审计层（L4）脚本。
- 脚本职责是把文档纪律转为可执行检查，减少人工遗漏。
- 任何检查逻辑变更都应同步更新本索引与相关使用文档。

| 成员 | 地位 | 功能 |
| --- | --- | --- |
| [pre-commit.sh](pre-commit.sh) | L3 执行层 | 提交前增量检查（@Pos 存在性 + INDEX 同步 + 可选语义检查） |
| [doc-audit.sh](doc-audit.sh) | L4 审计层 | 全量检查（@Pos、INDEX 覆盖、INDEX 幽灵引用、App 边界守卫、可选语义审计） |
| [check-app-boundary.sh](check-app-boundary.sh) | 边界守卫工具 | 检查 `crates/app` 是否引入云监控/看板/Web 服务等非主链路能力，违规即阻断 |
| [deploy-docker.sh](deploy-docker.sh) | 部署辅助工具 | 一键执行 compose build + up（兼容 `docker compose`/`docker-compose`），用于云端快速拉起 `arbitrage-bot` |
| [scan-complement-candidates.sh](scan-complement-candidates.sh) | 运行校验工具 | 扫描活跃市场并计算 YES/NO 双腿 implied_cost 与 edge_bps，输出互补套利候选 market 列表 |
| [verify-mvp-smoke.sh](verify-mvp-smoke.sh) | 运行校验工具 | 一键执行 MVP 本地烟雾检查（`debug-replay` 模式 + `book_edge_v1`），验证 lifecycle/heartbeat/机会/执行日志和 JSONL 落盘 |
| [report-trade-activity.sh](report-trade-activity.sh) | 运行校验工具 | 从 JSONL 事件文件生成交易行为摘要（执行状态分布、fill/reject 比例、错误码分布、PnL 估算、资金利用率/周转/持仓时长），支持策略+退出触发维度拆分与 run-to-run 对比（文本 + JSON） |
| [report-rate-limit-latency.sh](report-rate-limit-latency.sh) | 运行校验工具 | 从结构化运行日志聚合限流/延迟健康度（`429_ratio`、`retry_amplification`、`budget_denied`、`scan/monitor` 循环延迟），支持 run-to-run 对比（文本 + JSON） |
| [reconcile-settlement.sh](reconcile-settlement.sh) | 运行校验工具 | 从 JSONL 机会/执行事件还原 paper 持仓，查询 Polymarket 结算赢家并计算 settled PnL（支持 pending/lookup-error 分类与可选 JSON 输出） |
