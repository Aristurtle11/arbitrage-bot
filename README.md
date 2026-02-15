# Arbitrage Bot

Rust-based arbitrage bot project baseline with Fractal Autonomy governance.

## Current Stage
- Stage: MVP baseline with runnable Rust pipeline
- Trading mode: paper trading only (no real order placement)
- Code status: Rust workspace initialized with end-to-end mock flow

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

# 4) 运行最小端到端流程（mock -> strategy -> paper execution -> storage）
cargo run -p app -- --max-events 20 --event-delay-ms 20 --min-edge-bps 5 --strategies placeholder_v1 --output data/events.jsonl

# 5) 打开 debug 日志（可选，排障用）
RUST_LOG=debug cargo run -p app -- --max-events 10 --event-delay-ms 10

# 6) 模拟断线并验证 REST fallback（每 5 条触发一次瞬时断线）
RUST_LOG=debug cargo run -p app -- --max-events 20 --simulate-disconnect-every 5 --event-delay-ms 10

# 7) 接入真实 Polymarket 公开行情（无需私钥）
RUST_LOG=info cargo run -p app -- \
  --source polymarket \
  --market-ids <token_id_1,token_id_2> \
  --max-events 50 \
  --ws-url wss://ws-subscriptions-clob.polymarket.com/ws/market \
  --rest-url https://clob.polymarket.com \
  --output data/events_polymarket.jsonl

# 8) 按市场 slug 自动解析并订阅全部 outcome token（更易读）
RUST_LOG=info cargo run -p app -- \
  --source polymarket \
  --strategies placeholder_v1 \
  --market-slug will-trump-deport-less-than-250000 \
  --max-events 10 \
  --output data/events_polymarket_slug.jsonl

# 9) 校验 app 解析结果与官方 WS 是否同步（hash + 字段级）
scripts/verify-ws-sync.sh \
  --token-id <token_id> \
  --duration-sec 20

# 10) 校验官方 WS 与 REST 的 top-of-book 是否在时间窗内一致
scripts/verify-top-of-book.sh \
  --token-id <token_id> \
  --duration-sec 20

# 11) 一键执行数据正确性闸门（推荐）
scripts/verify-data-gate.sh \
  --token-id <token_id> \
  --duration-sec 20
```

## Quick Notes
- Primary language: Chinese, with key terms in English
- Market scope for MVP: limited markets only, no full-market scan
- Event output: `data/events.jsonl`
- Real endpoint adapter: Polymarket public WS + REST fallback
- Slug helper: `--market-slug` 可自动解析 market 的全部 outcome token ids
- Strategy plugins: `--strategies` 可按 ID 启用策略（当前内置 `placeholder_v1`）
- Data gate: `verify-data-gate.sh` 可一键执行 AB-013 核心校验
