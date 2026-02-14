# ADR-0002: WebSocket Primary + REST Fallback

## Status
Accepted (2026-02-14)

## Context
套利场景对行情时效敏感。  
单纯 REST 轮询存在延迟与漏窗风险，但仅靠 WebSocket 在断线时会产生数据空洞。

## Decision
使用 WebSocket 作为主数据通道，REST 作为快照与补全兜底通道。

## Consequences
- Positive:
  - 实时性更高，适配机会检测。
  - 断线恢复后可通过 REST 回补减少数据缺口。
- Negative:
  - 系统复杂度上升，需要重连、对账与补全逻辑。
  - 需要更严格的错误分级与可观测性。

## Follow-up
- 在 AB-002 中实现 reconnect + fallback。
- 在 `docs/ERROR_POLICY.md` 和 `docs/OBSERVABILITY_SPEC.md` 细化异常路径。

