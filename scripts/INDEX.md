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
| [verify-ws-sync.sh](verify-ws-sync.sh) | 运行校验工具 | 一键对照 app 输出与官方 WS 直连输出，按 hash/字段一致性输出 PASS/FAIL |
| [verify-top-of-book.sh](verify-top-of-book.sh) | 运行校验工具 | 抽样对照官方 WS 与 REST 的 top-of-book（best_bid/best_ask）并输出匹配率报告 |
| [verify-data-gate.sh](verify-data-gate.sh) | 门禁聚合工具 | 串联 `verify-ws-sync` + `verify-top-of-book`，执行数据正确性一键闸门校验 |
| [scan-complement-candidates.sh](scan-complement-candidates.sh) | 运行校验工具 | 扫描活跃市场并计算 YES/NO 双腿 implied_cost 与 edge_bps，输出互补套利候选 market 列表 |
| [verify-mvp-smoke.sh](verify-mvp-smoke.sh) | 运行校验工具 | 一键执行 MVP 本地烟雾检查（`debug-replay` 模式 + `book_edge_v1`），验证 lifecycle/heartbeat/机会/执行日志和 JSONL 落盘 |
| [report-trade-activity.sh](report-trade-activity.sh) | 运行校验工具 | 从 JSONL 事件文件生成交易行为摘要（执行状态分布、fill/reject 比例、错误码分布、PnL 估算），支持可选 JSON 输出 |
| [verify-trade-activity-report.sh](verify-trade-activity-report.sh) | 运行校验工具 | 使用样例事件文件一键校验交易行为报告脚本输出（文本 + JSON） |
