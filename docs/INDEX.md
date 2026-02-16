# docs/INDEX

目录定位（Directory Position）：
- 本目录是项目治理文档中心，定义目标、规则、任务与分形集成方案。
- 对任意治理边界的修改应优先更新本目录相关文件，再更新代码实现。
- 所有 AI 执行行为都应以本目录文档为可追溯依据。
- 当前文档基线已完成 v0.2 架构审阅修复（恢复一致性、幂等键、停机语义、错误矩阵、配置必填规则）。
- 当前已进入 Rust workspace 可运行阶段，文档同步反映 MVP mock 流程与工程门禁。
- 当前 backlog 已更新 ingestion 里程碑：`AB-002` 完成并纳入断线重连 + REST fallback 路径。
- 当前已补充真实 endpoint adapter 基线：公开 Polymarket WS + REST /book fallback（`AB-010`）。
- 当前已补充市场状态聚合基线：`MarketStateStore` 对快照+增量事件做状态补全并喂给策略（`AB-011`）。
- 当前已补充按 `market slug` 自动订阅能力：运行时可解析全部 outcome token ids（`AB-012`）。
- 当前 process stage 已重排为质量优先：先过数据正确性闸门（`AB-013`），再推进策略与 paper 执行（`AB-003/AB-004`），云端观测基线（`AB-014`）后置到 near-live 阶段。
- 当前主线阶段已切换到套利实施（`PS-5`）：优先推进真实套利机会检测与 paper 盈亏验证，云监控建设后置。
- 当前已落地数据正确性闸门基线（`AB-013`）：normalizer 语义校验 + `data_integrity_error` 分类日志 + replay 确定性测试 + 抽样对照流程。
- 当前已收紧时间语义约束：`ts_event_ms` 必须来自上游 timestamp，缺失/非法将按 `invalid_ts_event_ms` 拒绝并丢弃消息。
- 当前已落地严格字段门禁与阈值告警（`AB-019`）：按消息形态执行必填字段拒绝（含 `unknown_message_shape`），并在完整性错误率/连续错误超阈值时触发升级告警。
- 当前已落地机会检测框架基线（`AB-003`）：`StrategyEngine` 支持按策略 ID 插拔并聚合输出 `OpportunityEvent`，内置 `placeholder_v1`。
- 当前已落地策略 v1（`AB-015`）：`book_edge_v1` 基于盘口 bid/ask/size 生成可执行机会字段（entry/target/edge_after_fee/suggested_size/ttl），并兼容 `placeholder_v1` 别名。
- 当前已落地套利策略基线（`AB-020`）：`complement_arb_v1` 基于成对市场的 implied cost（YES ask + NO ask + fee）识别互补套利机会并输出可回放机会字段。
- 当前已落地多腿执行基线（`AB-021`）：paper execution 支持解析 `signal.bundle_legs` 并输出 leg + bundle 确定性执行时间线，风控同步支持 leg/bundle 双层校验。
- 当前已落地互补候选扫描工具（`AB-022`）：`scan-complement-candidates.sh` 可基于公开 Gamma + CLOB /book 批量输出 `edge_bps/implied_cost` 候选 market 列表，减少手工盲选。
- 当前已落地 App 内候选池自动管理（`AB-023`）：`--market-select-mode auto` 可在运行时并发扫描候选、自动选择/切换互补 market pair，并保持交易主链路持续运行。
- 当前已落地最小风控基线（`AB-016`）：`RiskGuard` 在执行前执行单笔上限/总敞口/冷却窗口/拒单熔断检查，拒绝时输出 `RISK_*` 机器码并持久化回放。
- 当前已落地 book-driven paper execution（`AB-017`）：执行结果由 `OpportunityEvent.inputs` 的盘口输入驱动，支持 partial fill + timeout/cancel，并保持确定性执行事件时间线。
- 当前已落地外置交易行为观测（`AB-018`）：`report-trade-activity.sh` 输出文本 + JSON 统计报告，可在 runbook 中按样例输入执行手动 smoke 校验。
- 当前已落地运行双模式基线：`low-latency`（默认，低 I/O）与 `debug-replay`（全链路回放），用于分离实盘运行与调试排障。
- 当前已补充运行上限语义：`--max-events -1` 表示无限运行，正整数表示处理条数上限后退出。
- 当前已落地 MVP 可观测性基线（`AB-005`）：新增 `process_heartbeat` 与 `degraded_mode` 生命周期日志，并提供一键 smoke runbook。
- 当前已收敛运行边界：`app` 默认低噪音日志，交易行为观测优先基于事件存储外置统计，`scripts/check-app-boundary.sh` 作为自动边界守卫。
- 当前已精简脚本集：移除阶段性低复用校验脚本，保留治理守卫、MVP smoke、交易行为报告与候选扫描核心脚本。
- 当前 PS-4 执行进度：`AB-015/AB-016/AB-017/AB-018` 已完成。
- 当前 PS-5 执行进度：`AB-020/AB-021/AB-022/AB-023` 已完成，正在推进真实行情严格阈值机会密度与 paper 盈亏验证。
- 当前已登记 post-paper 策略硬化待办（`AB-024`）：互补腿身份校验、跨腿时序约束、paper 成交模型偏差校准、bundle 非原子风险评估与覆盖率改进，计划在 14 天 paper 结果评审后启动。

| 成员 | 地位 | 功能 |
| --- | --- | --- |
| [PROJECT_CHARTER.md](PROJECT_CHARTER.md) | 项目章程 | 定义问题、目标、范围、里程碑、DoD |
| [AI_PLAYBOOK.md](AI_PLAYBOOK.md) | AI 执行规范 | 规定 AI 读取优先级、实现流程与文档契约 |
| [BACKLOG.yaml](BACKLOG.yaml) | 任务真理源 | 维护任务拆解、依赖、验收标准与状态 |
| [FRACTAL_AUTONOMY_INTEGRATION.md](FRACTAL_AUTONOMY_INTEGRATION.md) | 分形集成指南 | 说明本仓库 L1-L4 映射、脚本用法、迁移策略 |
| [ARCHITECTURE.md](ARCHITECTURE.md) | 架构蓝图 | 定义模块边界、数据流、失败路径与扩展钩子 |
| [DOMAIN_MODEL.md](DOMAIN_MODEL.md) | 领域模型规范 | 统一核心实体、字段语义、时间与精度约束 |
| [INTERFACE_SPEC.md](INTERFACE_SPEC.md) | 接口契约 | 约束 trait 语义、超时、幂等与版本演进 |
| [CONFIG_SPEC.md](CONFIG_SPEC.md) | 配置规范 | 定义配置结构、覆盖优先级、校验与密钥策略 |
| [ERROR_POLICY.md](ERROR_POLICY.md) | 错误治理 | 定义错误分级、重试、熔断与 fail-safe |
| [OBSERVABILITY_SPEC.md](OBSERVABILITY_SPEC.md) | 可观测性规范 | 统一日志字段、事件名、指标与回放约束 |
| [TEST_STRATEGY.md](TEST_STRATEGY.md) | 测试策略 | 定义测试分层、门禁与 MVP 回归要求 |
| [RUNBOOK_MVP_SMOKE.md](RUNBOOK_MVP_SMOKE.md) | MVP 运行手册 | 一键 smoke 校验步骤、产物位置与失败排查 |
| [RUNBOOK_TRADE_ACTIVITY.md](RUNBOOK_TRADE_ACTIVITY.md) | 交易行为观测手册 | 外置报告命令、JSON 输出、样例 smoke 流程与失败排查 |
| [ADR/INDEX.md](ADR/INDEX.md) | 架构决策索引 | 管理关键技术决策记录及后续追踪 |
