# ADR-0001: Rust Async Layered Architecture

## Status
Accepted (2026-02-14)

## Context
项目目标是构建可长期演进的套利机器人。  
我们需要高可靠并发能力、强类型约束和明确模块边界，以降低 AI 大规模改动导致的结构漂移风险。

## Decision
MVP 采用 Rust + async runtime（Tokio）+ 分层架构（domain/app/adapters/engines）。

## Consequences
- Positive:
  - 强类型和编译期检查降低运行时错误。
  - 并发模型适配实时行情处理。
  - 分层结构利于 AI 按契约扩展模块。
- Negative:
  - 初期开发复杂度高于脚本语言。
  - async 与生命周期管理学习成本较高。

## Follow-up
- 在 AB-001 中落地 workspace 结构。
- 在 `docs/INTERFACE_SPEC.md` 中固化 trait 契约。

