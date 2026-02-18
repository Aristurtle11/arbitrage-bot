# RUNBOOK_TRADE_ACTIVITY

## Goal
在不依赖控制台实时日志的前提下，从 `EventStore(JSONL)` 快速生成交易行为报告并完成本地/CI 校验。

## Preconditions
- 已完成一次应用运行并生成事件文件（例如 `data/events.jsonl` 或 `data/smoke_events.jsonl`）。
- 在仓库根目录执行命令。

## Generate Report
文本报告（默认）：
```bash
scripts/report-trade-activity.sh --input data/smoke_events.jsonl
```

按 `run_id` 过滤并同时输出 JSON 报告：
```bash
scripts/report-trade-activity.sh \
  --input data/smoke_events.jsonl \
  --run-id <run_id> \
  --initial-capital 50 \
  --json-output data/verify/trade_activity_report.json
```

按 `run_id` + `compare_run_id` 对比策略收益效率：
```bash
scripts/report-trade-activity.sh \
  --input data/smoke_events.jsonl \
  --run-id <baseline_run_id> \
  --compare-run-id <candidate_run_id> \
  --initial-capital 50 \
  --json-output data/verify/trade_activity_compare.json
```

## Rate-Limit and Latency Report
从结构化运行日志提取限流与延迟健康度：
```bash
scripts/report-rate-limit-latency.sh \
  --input data/verify/app_debug.log \
  --run-id <run_id> \
  --json-output data/verify/rate_limit_latency_report.json
```

run-to-run 对比（参数调优前后）：
```bash
scripts/report-rate-limit-latency.sh \
  --input data/verify/app_debug.log \
  --run-id <baseline_run_id> \
  --compare-run-id <candidate_run_id> \
  --json-output data/verify/rate_limit_latency_compare.json
```

建议在 `RUST_LOG=debug` 下运行应用并落盘日志，以便包含 monitor 周期事件：
```bash
RUST_LOG=debug cargo run -p app -- <args...> > data/verify/app_debug.log 2>&1
```

## Smoke Procedure (Sample Input)
1) 先用 `verify-mvp-smoke.sh` 生成样例事件文件：
```bash
scripts/verify-mvp-smoke.sh --output data/smoke_events.jsonl
```

2) 运行报告脚本并输出 JSON：
```bash
scripts/report-trade-activity.sh \
  --input data/smoke_events.jsonl \
  --json-output data/verify/trade_activity_report.json \
  > data/verify/trade_activity_report.txt
```

3) 校验核心字段存在性（文本 + JSON）：
```bash
rg -n '^execution_events=' data/verify/trade_activity_report.txt
rg -n '"execution_events"' data/verify/trade_activity_report.json
rg -n '"fill_ratio"' data/verify/trade_activity_report.json
rg -n '"reject_ratio"' data/verify/trade_activity_report.json
rg -n '"execution_efficiency"' data/verify/trade_activity_report.json
rg -n '"turnover_ratio"' data/verify/trade_activity_report.json
rg -n '"strategy_breakdown"' data/verify/trade_activity_report.json
rg -n '"strategy_exit_trigger_breakdown"' data/verify/trade_activity_report.json
```

## Output Fields (Core)
- 事件计数：`total_events/market_events/opportunity_events/execution_events`
- 执行状态分布：`accepted/partial_fill/filled/cancelled/rejected/expired`
- 执行质量：`fill_ratio/reject_ratio/cancel_expired_ratio`
- 错误分类：`risk_rejections/execution_failures` + `execution_error_code_breakdown`
- PnL 聚合：`pnl_estimate_total/pnl_estimate_avg_terminal`
- 资金效率：`terminal_buy_notional/terminal_sell_notional/gross_traded_notional/turnover_ratio/capital_recycle_ratio`
- 资金利用率：`peak_open_capital_notional/avg_open_capital_notional/peak_capital_utilization_ratio/avg_capital_utilization_ratio`
- 持仓时长：`hold_matched_size_total/hold_duration_avg_ms/hold_duration_avg_sec`
- 拆分视图：`strategy_breakdown` 与 `strategy_exit_trigger_breakdown`（按策略/退出触发统计收益效率）
- 运行对比：`run_strategy_comparison`（当指定 `--run-id` + `--compare-run-id` 时输出）

限流与延迟报告核心字段：
- scanner：`scan_cycle_latency_avg_ms`、`scan_rate_limit_ratio_avg`、`scan_retry_amplification_avg`
- monitor：`monitor_loop_latency_avg_ms`、`monitor_rate_limit_ratio_avg`
- 请求健康：`rate_limit_ratio`、`retry_amplification`、`budget_denied_ratio`、`budget_wait_ms_total`

## Mode Notes
- `low-latency`：默认只保留终态执行事件（`filled/cancelled/rejected/expired`），报告更偏向运行级统计。
- `debug-replay`：保留全链路事件（market/opportunity/execution），报告可结合回放做精细排查。

## Failure Triage
1. `input file not found` 或 `input file is empty`
   先确认应用已写出 JSONL 事件文件。
2. 报告字段缺失或为空
   先执行 `scripts/verify-mvp-smoke.sh`，确认上游事件链路正常，再检查输入文件是否只包含 `market` 事件。
3. 指标异常（例如 fill ratio 长期接近 0）
   重点检查策略机会字段与执行输入（`signal.suggested_size`、`market_snapshot.bid_size/ask_size`）是否缺失或异常。
4. 限流/延迟异常（`rate_limit_ratio` 或 `budget_denied_ratio` 持续偏高）
   先降低 `--scan-max-workers`、拉长 `--scan-interval-ms`，再评估是否需要提升 `--book-request-budget-rps/--book-request-budget-burst`。
