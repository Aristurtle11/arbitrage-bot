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
chmod +x scripts/*.sh

# 3) 手动运行全量审计（L4）
./scripts/doc-audit.sh

# 4) 运行最小端到端流程（mock -> strategy -> paper execution -> storage）
cargo run -p app -- \
  --run-mode low-latency \
  --max-events 20 \
  --event-delay-ms 20 \
  --min-edge-bps 5 \
  --strategies book_edge_v1 \
  --output data/events.jsonl

# 5) 打开 debug 日志（可选，排障用）
RUST_LOG=debug cargo run -p app -- \
  --run-mode debug-replay \
  --max-events 10 \
  --event-delay-ms 10

# 5.1) 仅在需要时打开高频业务日志（机会/订单生命周期）
RUST_LOG=info cargo run -p app -- \
  --run-mode debug-replay \
  --emit-business-logs \
  --max-events 20 \
  --event-delay-ms 20

# 6) 模拟断线并验证 REST fallback（每 5 条触发一次瞬时断线）
RUST_LOG=debug cargo run -p app -- --max-events 20 --simulate-disconnect-every 5 --event-delay-ms 10

# 7) 观察结构化 heartbeat（AB-005）
RUST_LOG=info cargo run -p app -- \
  --max-events 60 \
  --event-delay-ms 20 \
  --heartbeat-interval-ms 200 \
  --output data/events_heartbeat.jsonl

# 8) 接入真实 Polymarket 公开行情（无需私钥）
RUST_LOG=info cargo run -p app -- \
  --source polymarket \
  --market-ids <token_id_1,token_id_2> \
  --max-events 50 \
  --ws-url wss://ws-subscriptions-clob.polymarket.com/ws/market \
  --rest-url https://clob.polymarket.com \
  --output data/events_polymarket.jsonl

# 9) 按市场 slug 自动解析并订阅全部 outcome token（更易读）
RUST_LOG=info cargo run -p app -- \
  --source polymarket \
  --strategies book_edge_v1 \
  --market-slug will-trump-deport-less-than-250000 \
  --max-events 10 \
  --output data/events_polymarket_slug.jsonl

# 9.1) 启用互补套利策略（YES/NO 成对市场，优先用于 paper 验证）
RUST_LOG=info cargo run -p app -- \
  --source polymarket \
  --market-slug will-trump-deport-less-than-250000 \
  --strategies complement_arb_v1 \
  --min-edge-bps 1 \
  --max-events 50 \
  --output data/events_complement_arb.jsonl

# 10) 演示 AB-016 风控守卫（单笔上限/总敞口/冷却/熔断）
RUST_LOG=info cargo run -p app -- \
  --source mock \
  --strategies book_edge_v1 \
  --max-events 30 \
  --risk-max-order-size 5 \
  --risk-max-total-exposure 100 \
  --risk-cooldown-ms 0 \
  --risk-circuit-breaker-rejections 5 \
  --output data/events_risk_guard.jsonl

# 11) 校验 app 解析结果与官方 WS 是否同步（hash + 字段级）
scripts/verify-ws-sync.sh \
  --token-id <token_id> \
  --duration-sec 20

# 12) 校验官方 WS 与 REST 的 top-of-book 是否在时间窗内一致
scripts/verify-top-of-book.sh \
  --token-id <token_id> \
  --duration-sec 20

# 13) 一键执行数据正确性闸门（推荐）
scripts/verify-data-gate.sh \
  --token-id <token_id> \
  --duration-sec 20

# 14) 一键执行 MVP 运行烟雾检查（lifecycle + heartbeat + execution）
scripts/verify-mvp-smoke.sh

# 15) 基于事件文件输出交易行为摘要（不依赖控制台日志）
scripts/report-trade-activity.sh --input data/smoke_events.jsonl

# 16) 输出可供 AI/CI 消费的 JSON 报告
scripts/report-trade-activity.sh \
  --input data/smoke_events.jsonl \
  --json-output data/verify/trade_activity_report.json

# 17) 一键校验交易行为报告脚本（样例文件 + 文本/JSON 校验）
scripts/verify-trade-activity-report.sh

# 18) 手动执行 App 边界守卫检查
scripts/check-app-boundary.sh

# 19) 扫描互补套利候选市场（按 edge_bps 排序）
scripts/scan-complement-candidates.sh \
  --top-volume 120 \
  --max-results 20 \
  --min-edge-bps -20 \
  --output data/verify/complement_candidates.tsv

# 20) 从候选列表选 slug 后，执行真实行情 paper 验证
RUST_LOG=info cargo run -p app -- \
  --run-mode debug-replay \
  --source polymarket \
  --market-slug <candidate_slug> \
  --strategies complement_arb_v1 \
  --min-edge-bps 1 \
  --max-events 120 \
  --output data/events_complement_live.jsonl

# 21) 直接使用 App 内置自动候选池模式（无需手动 market id/slug）
RUST_LOG=info cargo run -p app -- \
  --run-mode debug-replay \
  --source polymarket \
  --market-select-mode auto \
  --strategies complement_arb_v1 \
  --min-edge-bps 1 \
  --scan-top-volume 120 \
  --scan-candidate-pool-size 20 \
  --scan-interval-ms 15000 \
  --scan-switch-min-improvement-bps 2 \
  --max-events 120 \
  --output data/events_complement_auto.jsonl
```

## Quick Notes
- Primary language: Chinese, with key terms in English
- Market scope for MVP: limited markets only, no full-market scan
- Event output: `data/events.jsonl`
- Real endpoint adapter: Polymarket public WS + REST fallback
- Slug helper: `--market-slug` 可自动解析 market 的全部 outcome token ids
- Strategy plugins: `--strategies` 可按 ID 启用策略（当前内置 `book_edge_v1`、`complement_arb_v1`，并兼容 `placeholder_v1` 作为别名）
- Complement strategy note: `complement_arb_v1` 需要成对 market ids（通常 YES/NO 两个 token）；当前 paper 执行已支持 `signal.bundle_legs` 多腿 bundle 时间线输出
- Runtime profile: `--run-mode low-latency|debug-replay`（默认 `low-latency`；调试/回放时用 `debug-replay`）
- Data integrity alerts: 支持 `--data-integrity-alert-rate`、`--data-integrity-alert-min-samples`、`--data-integrity-alert-consecutive` 阈值配置；超阈值触发 `data_integrity_alert_threshold_exceeded`
- Risk guard (AB-016): 执行前强制校验 `--risk-max-order-size`、`--risk-max-total-exposure`、`--risk-cooldown-ms`、`--risk-circuit-breaker-rejections`，拒绝时写入 `RISK_*` 错误码
- Paper execution: 采用 book-driven 模拟，基于 `OpportunityEvent.inputs` 产出 `accepted -> partial_fill -> (filled/cancelled/expired)` 等确定性执行时间线
- Data gate: `verify-data-gate.sh` 可一键执行 AB-013 核心校验
- Observability baseline: 支持 `process_heartbeat`、`degraded_mode_entered/exited`、`process_terminating` 结构化事件
- Smoke check: `verify-mvp-smoke.sh` 可快速验证 AB-005 运行健康信号
- Runtime logging policy: 默认低噪音（`warn`）；高频业务日志需在 `--run-mode debug-replay` 下显式 `--emit-business-logs`
- Trade observability: 推荐从 `EventStore(JSONL)` 使用 `report-trade-activity.sh` 做外置统计，并用 `--json-output` 生成结构化报告
- Candidate scan: `scan-complement-candidates.sh` 用于先选市场再回放验证；若候选 `edge_bps` 全为负，`complement_arb_v1` 在严格阈值下通常不会触发机会事件
- Auto candidate pool: `--market-select-mode auto` 由 App 并发扫描并动态切换候选 pair；`candidate_pool_*` 日志可用于排查选市场行为
