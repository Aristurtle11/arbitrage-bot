# AGENTS.md

## Context
本仓库已启用 Fractal Autonomy System（分形自治系统），用于约束 AI 开发过程中的结构漂移与文档熵增。

## Session Bootstrap (Mandatory)
1. 每次开启新 session 时，AI MUST 先阅读 `docs/AI_PLAYBOOK.md`。
2. 完成 `AI_PLAYBOOK` 阅读后，AI MUST 再阅读 `docs/INDEX.md`，定位本轮任务涉及的文档。
3. 若任务涉及架构、接口、模型、配置、错误、测试，AI MUST 继续阅读对应技术规范文档后再编码。

## Priority of Truth
AI 在本仓库中 MUST 按以下顺序读取并遵循信息源：
1. `docs/PROJECT_CHARTER.md`
2. `docs/AI_PLAYBOOK.md`
3. 技术规范文档（`ARCHITECTURE`/`DOMAIN_MODEL`/`INTERFACE_SPEC`/`CONFIG_SPEC`/`ERROR_POLICY`/`OBSERVABILITY_SPEC`/`TEST_STRATEGY`）
4. `docs/ADR/INDEX.md` 及相关 ADR
5. `docs/BACKLOG.yaml`
6. 目录级 `INDEX.md` 与文件级 `@Pos` 注释

## Continuous Documentation Lookup (Mandatory)
1. AI 在工作过程中 MUST 持续回查相关文档，而不是仅在开头阅读一次。
2. 在执行跨模块改动前，AI MUST 回查 `docs/AI_PLAYBOOK.md` 与对应技术规范文档。
3. 在输出最终结果前，AI MUST 复核文档与实现的一致性，并在必要时更新文档。

## Fractal Rules (Mandatory)
1. 当创建或修改源代码文件（当前项目约束为 `.rs`、`.sh`）时，MUST 维护文件头中的 `@Input`、`@Output`、`@Pos`。
2. 当创建、修改、删除任意文件时，MUST 在同一提交中同步更新所属目录 `INDEX.md`。
3. 提交前 MUST 通过 `scripts/pre-commit.sh`；合并前 SHOULD 通过 `scripts/doc-audit.sh`。
4. 若变更影响架构边界、职责归属或接口契约，MUST 同步更新 `docs/` 中对应文档。

## Safety Constraints
- 本项目默认仅 `paper trading`，禁止把真实下单路径放入 MVP 默认流程。
- 非紧急维护场景，不应绕过分形规则检查。

## Runtime Scope Guardrails (Mandatory)
1. 交易主程序（Rust App）MUST 保持“窄而稳”，仅承载交易主链路：`ingestion -> strategy -> execution -> risk-minimum -> event persistence`。
2. 调试、校验、对账、运营分析、云监控等非主链路能力 MUST 与 Rust App 解耦，优先放在外部脚本、独立服务或外部监控栈中实现。
3. AI MUST NOT 将多种弱相关能力杂糅进单一 Rust App；新增能力若不属于主链路，MUST 先在 `docs/BACKLOG.yaml` 建独立 item 再实施。
4. 生产默认日志策略 MUST 为低噪音；高频 debug 日志仅可在显式调试模式（如 `RUST_LOG=debug`）下启用。
5. 可观测性重点 MUST 是交易业务行为（挂单、撤单、成交、PnL、风险状态），而不是仅观察进程存活或控制台输出。
6. 若实现方案可能扩大 App 边界，AI MUST 先回查 `docs/ARCHITECTURE.md`、`docs/OBSERVABILITY_SPEC.md`，必要时通过 ADR 明确边界后再编码。

## Suggested Workflow
1. 先选择或创建 backlog item，并确认 `acceptance_criteria` 与 `dod`。
2. 开发时同步维护 IAC 头注释和目录 `INDEX.md`。
3. 运行分形检查与必要测试。
4. 变更范围涉及架构时，同步更新相关文档或 ADR。
