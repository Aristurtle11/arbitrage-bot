# PROJECT_CHARTER

## Meta
- project_name: Arbitrage Bot
- version: 0.1
- status: draft
- owner: dzc
- updated_at: 2026-02-14

## 1. Problem
我们需要从 0 到 1 搭建一个可持续演进的套利机器人工程基线。当前重点不是具体套利策略，而是先建立稳定的数据接入、机会检测框架和模拟执行能力，以便后续快速迭代策略。

## 2. Goals (MVP)
- G1: MUST 支持市场数据接入，优先 WebSocket 实时流，REST 作为补全和兜底。
- G2: MUST 提供可扩展的机会检测框架（strategy interface），但不在本阶段绑定具体套利策略。
- G3: MUST 实现 paper trading 执行链路与完整事件记录（日志/结果）。
- G4: SHOULD 支持基础可观测性（结构化日志 + 最小健康检查）。
- G5: MUST 集成分形自治治理基线，确保 AI 迭代下的结构可维护性（AGENTS + INDEX + Hook + Audit）。

## 3. Non-Goals (Current Phase)
- N1: 不做真实资金交易（no real order placement）。
- N2: 不做全市场扫描（no full-market scan）。
- N3: 不承诺策略收益，不在本阶段优化收益率。

## 4. Scope (In / Out)
### In Scope
- Rust 工程初始化与模块化目录结构。
- 数据接入适配层（WebSocket + REST fallback）。
- 机会检测框架（抽象接口 + 一个占位实现）。
- 模拟执行引擎（paper trading）和事件持久化。
- 基础测试与 CI（fmt / clippy / test）。
- 分形自治治理基础设施（IAC 注释约束、目录索引、提交前检查、全量审计）。

### Out of Scope
- 交易所私钥管理与真实下单流程。
- 高级风控策略与仓位优化。
- 大规模历史回测系统。

## 5. Success Metrics (MVP)
- M1: 系统可连续稳定运行 24 小时，无进程崩溃。
- M2: 至少完成 1 条端到端链路：行情输入 -> 机会检测 -> 模拟执行 -> 结果记录。
- M3: 关键事件具备可追踪日志，支持按时间回放事件。
- M4: CI 质量门禁通过：`cargo fmt --all --check`、`cargo clippy --all-targets --all-features -- -D warnings`、`cargo test --all`。
- M5: 分形审计通过：`./scripts/doc-audit.sh` 在主干分支保持通过。

## 6. Constraints
- 技术约束: Rust 作为主语言，优先 async 架构。
- 合规与风险约束: 本阶段仅 paper trading，禁止真实资金执行路径进入默认流程。
- 资源约束: 以 AI coding 为主，文档必须高结构化，便于 AI 直接执行任务。
- 治理约束: 任意目录成员变更 MUST 同步更新对应 `INDEX.md`。

## 7. Milestones (No Fixed Date)
- MS1: 工程基线完成（文档、目录、CI）。
- MS2: 行情接入完成（WebSocket 主链路 + REST fallback）。
- MS3: 机会检测框架与模拟执行打通。
- MS4: 最小可观测性与稳定性验证。

## 8. Definition of Done
- 代码标准: 新增代码 MUST 通过 fmt、clippy、test。
- 测试标准: 新增核心模块 MUST 包含单元测试；端到端链路 SHOULD 有集成测试。
- 文档标准: 任何架构/边界变更 MUST 更新对应文档；关键决策 MUST 记录 ADR。
- 分形标准: 变更提交 MUST 通过 `scripts/pre-commit.sh`，主干前 MUST 通过 `scripts/doc-audit.sh`。
