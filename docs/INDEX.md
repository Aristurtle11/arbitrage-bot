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
- 当前架构整改优先通道（`PS-4A`）已完成：`R-001..R-006`（`AB-028..AB-033`）全部收敛，主链路边界与契约风险已按计划收口。
- 当前模型硬化通道（`PS-5B`）已收敛完成：见 `MODEL_HARDENING_PRIORITY_PLAN.md`（`M-001..M-007` / `AB-035..AB-041`）。
- 当前限流与延迟治理优先通道（`PS-5C`）收敛记录见 `RATE_LIMIT_LATENCY_PRIORITY_PLAN.md`（`L-001..L-006` / `AB-042..AB-047`，已完成）。
- 当前 `PS-5C` 首项 `AB-042` 已完成：scanner/closeout monitor/complement monitor/recovery 共享 `/book` 请求预算器（QPS + burst），用于收敛并发叠加压力。
- 当前 `PS-5C` 次项 `AB-043` 已完成：`/book` 与 Gamma 拉取路径已切换为限流感知重试（`429 -> RATE_LIMIT_ERROR`、优先消费 `Retry-After`、指数退避 + 抖动），并在连续限流时向共享预算器注入 cooldown 反馈以抑制重试风暴。
- 当前 `PS-5C` 第三项 `AB-044` 已完成：closeout/complement monitor 已从“全仓位串行轮询”切换为“deadline 优先 + 最小刷新间隔 + 有界并发 worker + 调度分片”模型，用于压缩持仓增长时的退出信号延迟放大。
- 当前 `PS-5C` 第四项 `AB-045` 已完成：auto scanner 已收紧默认并发/分页参数（closeout + short-cycle）、新增基于失败压力的自适应降频降并发（`candidate_scan_pressure_changed`），并在单扫描周期内对重复 token `/book` 拉取做去重缓存以降低请求放大。
- 当前 `PS-5C` 第五项 `AB-046` 已完成：REST snapshot/recovery 已补齐超时边界与错误分级（含 `RECOVERY_TIMEOUT`），reconnect 与 snapshot phase 均输出阶段延迟事件；startup/切盘连接路径已统一纳入连接超时门控并记录成功率/延迟。
- 当前 `PS-5C` 第六项 `AB-047` 已完成：`/book` 拉取与 scanner/monitor 周期已补齐请求健康观测字段（`retry_amplification`、`rate_limit_ratio`、`budget_denied`、`scan/monitor loop latency`），并新增外置限流延迟报告脚本 `scripts/report-rate-limit-latency.sh` 支持 run-to-run 对比。
- 当前 `PS-5C` 第七项 `AB-048` 已完成：short-cycle scanner 已内建 `baseline + boundary 5-shot + T+30s fallback` 调度，WS 读路径已补齐 `idle-timeout` 探测并接入分档 reconnect profile（connect/snapshot/reconnect/backoff cap）。
- 当前限流与延迟治理优先通道（`PS-5C`）已完成：`L-001..L-006` / `AB-042..AB-048` 全部收敛。
- 当前套利实施基线（`PS-5`）已具备继续验证条件，但后续增量 MUST 先通过 `PS-5C` Must 项收敛（`PS-5B` 已完成）。
- 当前已落地数据正确性闸门基线（`AB-013`）：normalizer 语义校验 + `data_integrity_error` 分类日志 + replay 确定性测试 + 抽样对照流程。
- 当前已收紧时间语义约束：`ts_event_ms` 必须来自上游 timestamp，缺失/非法将按 `invalid_ts_event_ms` 拒绝并丢弃消息。
- 当前已落地严格字段门禁与阈值告警（`AB-019`）：按消息形态执行必填字段拒绝（含 `unknown_message_shape`），并在完整性错误率/连续错误超阈值时触发升级告警。
- 当前已落地机会检测框架基线（`AB-003`）：`StrategyEngine` 支持按策略 ID 插拔并聚合输出 `OpportunityEvent`，内置 `placeholder_v1`。
- 当前已落地策略 v1（`AB-015`）：`book_edge_v1` 基于盘口 bid/ask/size 生成可执行机会字段（entry/target/edge_after_fee/suggested_size/ttl），并兼容 `placeholder_v1` 别名。
- 当前已落地套利策略基线（`AB-020`）：`complement_arb_v1` 基于成对市场的 implied cost（YES ask + NO ask + fee）识别互补套利机会并输出可回放机会字段。
- 当前已补充互补套利分档策略：`complement_arb_mid_v1`（`15m|hourly`）与 `complement_arb_5m_v1`（`5m`）在 auto 模式下按未来 1 小时窗口分开选盘，避免把超短与中短周期同档处理。
- 当前已固化并落地短周期扫描节奏策略：`15m|hourly` 采用 `10m baseline + boundary 5-shot`，`5m` 采用 `120s baseline + boundary 5-shot`，边界窗口全失败触发 `T+30s` 补扫；并补充第 3/4/5 请求路径（scanner/monitor/snapshot-recovery）收紧时延预算与按策略分档的断线检测/重连 SLO，详见 `SCAN_CADENCE_POLICY.md`。
- 当前已按近线实测调优 `5m` 断线探测阈值：`stream idle-timeout` 从 `800ms` 调整为 `1200ms`，用于进一步减少“正常静默被误判为断线”的频繁恢复震荡。
- 当前已落地尾盘高胜率策略基线（`AB-025`）：`closeout_prob_v1` 在 `time_to_end<=2h`、`0.8 < dominant leg implied probability < 0.98`、且 `p_est=1` 扣费后正边际时发出单腿机会信号，并在概率 `>=0.99` 时发出提前止盈卖出信号。
- 当前已落地 closeout 自动选盘集成（`AB-026`）：`--market-select-mode auto` 在 `closeout_prob_v1` 下可按 2h closeout 窗口与 dominant 概率筛选候选并自动切换 active pair；扫描通道支持分页覆盖 2h 窗口并对 `/book` 请求执行重试退避。
- 当前已补充 closeout 闭盘防护：active market 运行时上下文新增 `active_market_end_ts_ms`；raw 链路会在 normalizer 前丢弃闭盘 market 消息（低噪 `closed_market_raw_dropped`），并在 polymarket 模式尝试热切换 WS 订阅移除闭盘 token（`closed_market_unsubscribe_applied`）；风控新增 `RISK_MARKET_CLOSED` 拒绝闭盘买单，避免“发现机会但已不可交易”。
- 当前已收紧 closeout 选盘范围：`closeout_prob_v1` 在手动/自动两种选盘路径下均会排除 Crypto 与股票相关竞猜市场，避免策略参与不在目标范围的赛道。
- 当前已补齐 closeout 持仓止盈闭环：app 内新增独立持仓监控协程，仅在 buy fill 后登记仓位并独立轮询持仓腿概率，在 `p>=0.99` 或到期时发出 sell 机会；卖单终态会回写仓位，避免 auto 切盘导致止盈漏触发。
- 当前已落地外置结算对账基线（`AB-027`）：`reconcile-settlement.sh` 可基于机会/执行事件回放持仓、拉取赢家 token 并核算 settled PnL（含 pending/lookup_error 分类）。
- 当前已落地多腿执行基线（`AB-021`）：paper execution 支持解析 `signal.bundle_legs` 并输出 leg + bundle 确定性执行时间线，风控同步支持 leg/bundle 双层校验。
- 当前已落地互补候选扫描工具（`AB-022`）：`scan-complement-candidates.sh` 可基于公开 Gamma + CLOB /book 批量输出 `edge_bps/implied_cost` 候选 market 列表，减少手工盲选。
- 当前已落地 App 内候选池自动管理（`AB-023`）：`--market-select-mode auto` 可在运行时并发扫描候选、自动选择/切换 active pair，并保持交易主链路持续运行。
- 当前已补齐互补套利退出闭环（`AB-034`）：app 内新增独立 `Complement Position Monitor`，在 complement buy fill 后登记 pair 头寸，并在 `sum(best_bid)>=1.0` 或持仓超时（默认 1h）时发出 bundle sell；卖单终态会回写仓位并触发资金回笼。
- 当前已落地最小风控基线（`AB-016`）：`RiskGuard` 在执行前执行单笔上限/总敞口/冷却窗口/重入锁/拒单熔断检查，并维护 paper 资金池（默认 50）实现“余额不足停单、卖出回款后继续下单”；拒绝时输出 `RISK_*` 机器码并持久化回放。
- 当前已落地 book-driven paper execution（`AB-017`）：执行结果由 `OpportunityEvent.inputs` 的盘口输入驱动，支持 partial fill + timeout/cancel，并保持确定性执行事件时间线。
- 当前已补充 execution 事件追踪字段：`ExecutionEvent` 现可直接携带 `opportunity_id/strategy_id/market_id/market_slug`，低延迟模式下无需回看机会事件即可定位成交所属市场。
- 当前已落地外置交易行为观测（`AB-018`）：`report-trade-activity.sh` 输出文本 + JSON 统计报告，可在 runbook 中按样例输入执行手动 smoke 校验。
- 当前已落地运行双模式基线：`low-latency`（默认，低 I/O）与 `debug-replay`（全链路回放），用于分离实盘运行与调试排障。
- 当前已补充运行上限语义：`--max-events -1` 表示无限运行，正整数表示处理条数上限后退出。
- 当前已落地 MVP 可观测性基线（`AB-005`）：新增 `process_heartbeat` 与 `degraded_mode` 生命周期日志，并提供一键 smoke runbook。
- 当前已收敛运行边界：`app` 默认低噪音日志，交易行为观测优先基于事件存储外置统计，`scripts/check-app-boundary.sh` 作为自动边界守卫。
- 当前已精简脚本集：移除阶段性低复用校验脚本，保留治理守卫、MVP smoke、交易行为报告与候选扫描核心脚本。
- 当前 PS-4 执行进度：`AB-015/AB-016/AB-017/AB-018` 已完成。
- 当前 PS-4A 执行进度：`AB-028/AB-029/AB-030/AB-031/AB-032/AB-033` 全部完成（degraded_mode 契约修复 + Opportunity payload typed contract + app 入口拆分 + `/book` 能力收敛 + 后台任务监督 + dedup 有界化与存储测试基线补齐）。
- 当前 PS-5 执行进度：`AB-020/AB-021/AB-022/AB-023/AB-025/AB-026/AB-027/AB-034` 已完成，后续增量工作可在当前基线上继续推进。
- 当前 PS-5B 执行进度：`AB-035/AB-036/AB-037/AB-038/AB-039/AB-040/AB-041` 全部完成（去风险退出负边际可执行 + monitor 持仓快照持久化/重启恢复 + 不平衡腿自动修复/冻结 fail-safe + 退出触发/重启恢复/资金回笼组合回归门禁 + orchestrator monitor/recovery 子模块解耦 + 外置报告资金效率/利用率/持仓时长与 run-to-run 对比 + AB-024 启动门槛/输入模板/评审模板固化）。
- 当前已登记 post-paper 策略硬化待办（`AB-024`）：互补腿身份校验、跨腿时序约束、paper 成交模型偏差校准、bundle 非原子风险评估与覆盖率改进，计划在 14 天 paper 结果评审后启动。
- 当前 `AB-041` 已完成：`AB-024` 启动门槛、输入产物模板、评审结论模板与 on-pass 动作已固化，可在满足 14-day review 门槛后直接将 `AB-024` 切换为 `in_progress`。

| 成员 | 地位 | 功能 |
| --- | --- | --- |
| [PROJECT_CHARTER.md](PROJECT_CHARTER.md) | 项目章程 | 定义问题、目标、范围、里程碑、DoD |
| [AI_PLAYBOOK.md](AI_PLAYBOOK.md) | AI 执行规范 | 规定 AI 读取优先级、实现流程与文档契约 |
| [BACKLOG.yaml](BACKLOG.yaml) | 任务真理源 | 维护任务拆解、依赖、验收标准与状态 |
| [RATE_LIMIT_LATENCY_PRIORITY_PLAN.md](RATE_LIMIT_LATENCY_PRIORITY_PLAN.md) | 历史最高优先级执行清单（已完成） | 记录限流与延迟放大风险、治理顺序与完成契约 |
| [MODEL_HARDENING_PRIORITY_PLAN.md](MODEL_HARDENING_PRIORITY_PLAN.md) | 历史最高优先级执行清单（已完成） | 记录 Must/Should 模型硬化问题、执行顺序与完成契约 |
| [ARCH_REMEDIATION_PLAN.md](ARCH_REMEDIATION_PLAN.md) | 架构整改历史清单 | 记录 `PS-4A`（`R-001..R-006`）完成情况与收口契约 |
| [FRACTAL_AUTONOMY_INTEGRATION.md](FRACTAL_AUTONOMY_INTEGRATION.md) | 分形集成指南 | 说明本仓库 L1-L4 映射、脚本用法、迁移策略 |
| [ARCHITECTURE.md](ARCHITECTURE.md) | 架构蓝图 | 定义模块边界、数据流、失败路径与扩展钩子 |
| [DOMAIN_MODEL.md](DOMAIN_MODEL.md) | 领域模型规范 | 统一核心实体、字段语义、时间与精度约束 |
| [INTERFACE_SPEC.md](INTERFACE_SPEC.md) | 接口契约 | 约束 trait 语义、超时、幂等与版本演进 |
| [CONFIG_SPEC.md](CONFIG_SPEC.md) | 配置规范 | 定义配置结构、覆盖优先级、校验与密钥策略 |
| [SCAN_CADENCE_POLICY.md](SCAN_CADENCE_POLICY.md) | 扫描节奏策略 | 固化并落地短周期（`5m/15m/hourly`）baseline + boundary + fallback 调度契约、第 3/4/5 请求路径时延预算、断线检测/恢复 SLO 与双实例运行约束 |
| [ERROR_POLICY.md](ERROR_POLICY.md) | 错误治理 | 定义错误分级、重试、熔断与 fail-safe |
| [OBSERVABILITY_SPEC.md](OBSERVABILITY_SPEC.md) | 可观测性规范 | 统一日志字段、事件名、指标与回放约束 |
| [TEST_STRATEGY.md](TEST_STRATEGY.md) | 测试策略 | 定义测试分层、门禁与 MVP 回归要求 |
| [RUNBOOK_MVP_SMOKE.md](RUNBOOK_MVP_SMOKE.md) | MVP 运行手册 | 一键 smoke 校验步骤、产物位置与失败排查 |
| [RUNBOOK_TRADE_ACTIVITY.md](RUNBOOK_TRADE_ACTIVITY.md) | 交易行为观测手册 | 外置报告命令、JSON 输出、样例 smoke 流程与失败排查 |
| [ADR/INDEX.md](ADR/INDEX.md) | 架构决策索引 | 管理关键技术决策记录及后续追踪 |
