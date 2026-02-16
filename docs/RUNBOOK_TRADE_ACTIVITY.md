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
  --json-output data/verify/trade_activity_report.json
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
```

## Output Fields (Core)
- 事件计数：`total_events/market_events/opportunity_events/execution_events`
- 执行状态分布：`accepted/partial_fill/filled/cancelled/rejected/expired`
- 执行质量：`fill_ratio/reject_ratio/cancel_expired_ratio`
- 错误分类：`risk_rejections/execution_failures` + `execution_error_code_breakdown`
- PnL 聚合：`pnl_estimate_total/pnl_estimate_avg_terminal`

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
