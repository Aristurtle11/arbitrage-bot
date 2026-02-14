# ADR-0003: Paper-Only MVP

## Status
Accepted (2026-02-14)

## Context
当前阶段目标是先验证工程链路与策略框架。  
如果过早接入真实下单，会显著增加安全、风控和合规复杂度。

## Decision
MVP 默认仅允许 paper trading，禁止真实下单路径进入默认运行流程。

## Consequences
- Positive:
  - 降低资金风险，适合快速迭代。
  - 便于先建立可测试、可回放的工程骨架。
- Negative:
  - 无法直接验证真实交易系统的撮合与延迟差异。

## Follow-up
- 在 `docs/CONFIG_SPEC.md` 强制 `runtime.mode=paper`。
- 在 `docs/ERROR_POLICY.md` 增加 fail-safe 约束，禁止越权执行模式。

