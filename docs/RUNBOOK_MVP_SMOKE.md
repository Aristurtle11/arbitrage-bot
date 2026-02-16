# RUNBOOK_MVP_SMOKE

## Goal
在本地快速验证 MVP 运行链路是否健康，避免仅依赖控制台肉眼观察日志。

## Preconditions
- 已安装 Rust toolchain（`cargo` 可用）。
- 在仓库根目录执行命令。

## One-Command Smoke
```bash
scripts/verify-mvp-smoke.sh
```

说明：
- 该脚本会以 `--run-mode debug-replay` 启动应用，确保机会/订单生命周期日志和全链路事件可用于 smoke 校验。

可选参数示例：
```bash
scripts/verify-mvp-smoke.sh \
  --max-events 80 \
  --event-delay-ms 15 \
  --heartbeat-interval-ms 200 \
  --output data/smoke_events.jsonl \
  --log-path data/verify/mvp_smoke.log
```

## What It Verifies
- 关键 lifecycle 事件存在：
  - `process_started`
  - `process_heartbeat`
  - `process_terminating`
- 核心业务事件存在：
  - `opportunity_emitted`
  - `paper_order_submitted` 或 `paper_order_updated`（至少一种）
- JSONL 落盘有效：
  - 输出文件非空
  - 至少包含 1 条 `execution` 事件

## Artifacts
- 运行日志：默认 `data/verify/mvp_smoke.log`
- 事件落盘：默认 `data/smoke_events.jsonl`

## Failure Triage
1. `missing lifecycle event`  
   优先检查 `--max-events` 是否过小或 `--heartbeat-interval-ms` 是否过大。
2. `no execution events persisted`  
   检查策略阈值（`--min-edge-bps`）是否过高导致没有机会触发。
3. `cargo run` 失败  
   先执行 `cargo test --all` 与 `cargo clippy --all-targets --all-features -- -D warnings` 排除编译/依赖问题。
