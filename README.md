# Arbitrage Bot

Rust-based arbitrage bot project baseline with Fractal Autonomy governance.

## Current Stage
- Stage: MVP definition and governance baseline
- Trading mode: paper trading only (no real order placement)
- Code status: Rust workspace not initialized yet (tracked by `AB-001`)

## Source of Truth
- Project charter: `docs/PROJECT_CHARTER.md`
- AI development workflow: `docs/AI_PLAYBOOK.md`
- Task backlog: `docs/BACKLOG.yaml`
- Fractal integration guide: `docs/FRACTAL_AUTONOMY_INTEGRATION.md`

## Fractal Autonomy System (Integrated)
- L1 (Consciousness): `AGENTS.md`
- L2 (Structure): `INDEX.md`, `docs/INDEX.md`, `scripts/INDEX.md`, source file `@Pos`
- L3 (Enforcement): `scripts/pre-commit.sh`
- L4 (Audit): `.fractal-config` + `scripts/doc-audit.sh`

## Quick Start
```bash
# 1) 安装 pre-commit hook（L3）
ln -sf ../../scripts/pre-commit.sh .git/hooks/pre-commit

# 2) 赋予脚本执行权限
chmod +x scripts/pre-commit.sh scripts/doc-audit.sh

# 3) 手动运行全量审计（L4）
./scripts/doc-audit.sh
```

## Quick Notes
- Primary language: Chinese, with key terms in English
- Market scope for MVP: limited markets only, no full-market scan
