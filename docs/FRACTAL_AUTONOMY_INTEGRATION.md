# FRACTAL_AUTONOMY_INTEGRATION

## Purpose
本文档定义 Fractal Autonomy System 在 `Arbitrage Bot` 仓库中的具体落地方式，确保分形规则可执行、可审计、可持续演进。

## Repository Mapping (L1-L4)

| 层级 | 组件 | 仓库落地点 | 状态 |
| --- | --- | --- | --- |
| L1 意识层 | AI 规则注入 | `AGENTS.md` | 已启用 |
| L2 结构层 | 目录索引 + 文件自述 | `INDEX.md`、`docs/INDEX.md`、`scripts/INDEX.md`、源文件头 `@Pos` | 已启用 |
| L3 执行层 | 提交前增量阻断 | `scripts/pre-commit.sh` | 已启用（需安装 hook） |
| L4 审计层 | 全量健康检查 | `.fractal-config` + `scripts/doc-audit.sh` | 已启用 |

## Current Scope
- 当前仓库仍处于文档基线阶段，Rust 代码尚未初始化（见 `AB-001`）。
- 因此 `@Pos` 强制检查当前主要覆盖 `.sh`，并为后续 `.rs` 提前生效。

## IAC Header Template

### Rust
```rust
/// @Input 依赖: [文件或模块]
/// @Output 提供: [导出函数/类型]
/// @Pos 【身份】 ...
///      【权力】 ...
///      【约束】 ...
```

### Shell
```bash
# @Input 依赖: [文件]
# @Output 提供: [命令或行为]
# @Pos 【身份】 ...
#      【权力】 ...
#      【约束】 ...
```

## Daily Workflow
1. 变更任意文件时，同步更新同目录 `INDEX.md`。
2. 变更 `.rs`/`.sh` 时，保持 IAC 头注释（至少包含 `@Pos`）。
3. 提交前运行 `scripts/pre-commit.sh`（或安装 git hook 自动执行）。
4. 合并前运行 `scripts/doc-audit.sh` 做全量检查。

## Hook Setup
```bash
ln -sf ../../scripts/pre-commit.sh .git/hooks/pre-commit
chmod +x scripts/pre-commit.sh scripts/doc-audit.sh
```

## Optional AI Semantic Check
- 默认关闭（避免额外 token/运行成本）。
- 可在 `.fractal-config` 开启：
  - `ENABLE_AI_SEMANTIC_CHECK=true`（L3 增量）
  - `ENABLE_AI_AUDIT=true`（L4 全量）
- 语义规则由 `.codex/skills/fractal-doc-check/SKILL.md` 定义。

## Governance Boundary
- 分形系统负责结构纪律与可维护性，不替代业务验收与功能测试。
- 交易安全边界以 `docs/PROJECT_CHARTER.md` 为准：MVP 默认仅 paper trading。
