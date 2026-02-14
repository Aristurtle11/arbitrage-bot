# AI_PLAYBOOK

## Purpose
本文件定义 AI 在本项目中的执行规则，使 AI 可以稳定地进行代码开发、文档维护和任务推进。

## 1. Priority of Truth
AI MUST 按以下顺序读取并遵循信息源：
1. `docs/PROJECT_CHARTER.md`
2. `docs/AI_PLAYBOOK.md`
3. 技术规范文档（`ARCHITECTURE`/`DOMAIN_MODEL`/`INTERFACE_SPEC`/`CONFIG_SPEC`/`ERROR_POLICY`/`OBSERVABILITY_SPEC`/`TEST_STRATEGY`）
4. `docs/ADR/INDEX.md` 及相关 ADR
5. `docs/BACKLOG.yaml`
6. `docs/FRACTAL_AUTONOMY_INTEGRATION.md`
7. 相关代码与测试
8. 目录级 `INDEX.md` 与源文件 `@Pos` 注释

若信息冲突，以上序号靠前者优先。
`BACKLOG` 不得覆盖技术规范与 ADR 的既有契约。

## 2. AI Execution Workflow
1. 在开始实现前，MUST 明确目标任务对应的 backlog item。
2. 实现前，MUST 检查该任务的 `acceptance_criteria` 与 `dod`。
3. 实现时，MUST 同步维护分形结构约束：
   - 源文件（`.rs`、`.sh`）保持 IAC 头注释（`@Input`/`@Output`/`@Pos`）。
   - 任意文件变更时，同目录 `INDEX.md` 必须同步更新。
4. 实现后，MUST 运行：
   - `./scripts/pre-commit.sh`
   - `./scripts/doc-audit.sh`
5. 当 Rust workspace 就绪后，MUST 运行：
   - `cargo fmt --all --check`
   - `cargo clippy --all-targets --all-features -- -D warnings`
   - `cargo test --all`
6. 若行为、边界或架构发生变化，MUST 同步更新文档。
7. 若出现关键技术取舍，MUST 新增 ADR（`docs/ADR/*.md`）。

## 2.1 Document Evolution Model
- 文档结构采用两层：`MVP baseline` + `Post-MVP extension hooks`。
- AI 在 MVP 阶段 MUST 先满足 baseline，再在不破坏 baseline 的前提下扩展 hooks。
- 扩展时 MUST 说明兼容性影响（向后兼容/破坏性变更）。

## 3. Documentation Contract
- 文档同时面向 Human + AI，MUST 使用低歧义表达（MUST/SHOULD/MAY）。
- 一个事实 SHOULD 只在一个文件定义，其他文件引用该事实。
- 任务定义 MUST 包含输入、输出、验收标准。

## 4. Code Change Contract
- 新模块 MUST 明确接口边界和错误处理策略。
- 关键路径 SHOULD 增加结构化日志字段，便于回放与定位问题。
- 未实现能力 MUST 以明确 `TODO` 标记并关联 backlog item。

## 5. Pending User Rules
以下部分由用户后续补充，补充后优先级高于本文件通用规则：
- 自定义 AI 编码与提交流程规则: `TBD`
