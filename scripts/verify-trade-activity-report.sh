#!/usr/bin/env bash
# @Input 依赖: [scripts/report-trade-activity.sh, 本地 shell 工具]
# @Output 提供: [交易行为观测报告 smoke 校验结果]
# @Pos 【身份】 AB-018 外置观测报告的一键校验脚本。
#      【权力】 生成样例事件文件，执行报告脚本并验证文本/JSON 输出关键字段。
#      【约束】 仅用于本地/CI 校验，不修改 Rust 应用主链路逻辑。

set -euo pipefail

usage() {
  cat <<'EOF'
Usage:
  scripts/verify-trade-activity-report.sh [options]

Options:
  --sample-path <PATH>  Sample JSONL input path (default: data/verify/trade_activity_sample.jsonl)
  --text-output <PATH>  Text report output path (default: data/verify/trade_activity_report.txt)
  --json-output <PATH>  JSON report output path (default: data/verify/trade_activity_report.json)
  --run-id <RUN_ID>     Run id used in generated sample file (default: sample-run-1)
  -h, --help            Show this message
EOF
}

SAMPLE_PATH="data/verify/trade_activity_sample.jsonl"
TEXT_OUTPUT="data/verify/trade_activity_report.txt"
JSON_OUTPUT="data/verify/trade_activity_report.json"
RUN_ID="sample-run-1"

while [[ $# -gt 0 ]]; do
  case "$1" in
    --sample-path)
      SAMPLE_PATH="${2:-}"
      shift 2
      ;;
    --text-output)
      TEXT_OUTPUT="${2:-}"
      shift 2
      ;;
    --json-output)
      JSON_OUTPUT="${2:-}"
      shift 2
      ;;
    --run-id)
      RUN_ID="${2:-}"
      shift 2
      ;;
    -h|--help)
      usage
      exit 0
      ;;
    *)
      echo "unknown argument: $1" >&2
      usage
      exit 1
      ;;
  esac
done

ROOT_DIR="$(git rev-parse --show-toplevel 2>/dev/null || pwd)"
cd "$ROOT_DIR"

ensure_directory_index() {
  local dir="$1"
  local index_path="${dir}/INDEX.md"

  if [[ ! -d "$dir" || -f "$index_path" ]]; then
    return
  fi

  cat >"$index_path" <<EOF
# ${dir}/INDEX

目录定位（Directory Position）：
- 本目录由运行脚本自动创建，用于存放本地校验产物。
- 目录内容为可再生临时产物，可按需清理。
EOF
}

mkdir -p "$(dirname "$SAMPLE_PATH")" "$(dirname "$TEXT_OUTPUT")" "$(dirname "$JSON_OUTPUT")"
ensure_directory_index "$(dirname "$SAMPLE_PATH")"
ensure_directory_index "$(dirname "$TEXT_OUTPUT")"
ensure_directory_index "$(dirname "$JSON_OUTPUT")"

cat >"$SAMPLE_PATH" <<EOF
{"stored_event_id":"market:e1","run_id":"$RUN_ID","event_type":"market","idempotency_key":"market:e1","payload":{"event_id":"e1"},"ts_persist_ms":1}
{"stored_event_id":"opportunity:o1","run_id":"$RUN_ID","event_type":"opportunity","idempotency_key":"opportunity:o1","payload":{"opportunity_id":"o1"},"ts_persist_ms":2}
{"stored_event_id":"execution:exec:order-o1:accepted","run_id":"$RUN_ID","event_type":"execution","idempotency_key":"execution:exec:order-o1:accepted","payload":{"execution_event_id":"exec:order-o1:accepted","order_id":"order-o1","order_size":"10","status":"accepted","filled_size":"0","avg_fill_price":null,"fee":"0","pnl_estimate":"0","error_code":null,"ts_execution_ms":3},"ts_persist_ms":3}
{"stored_event_id":"execution:exec:order-o1:filled","run_id":"$RUN_ID","event_type":"execution","idempotency_key":"execution:exec:order-o1:filled","payload":{"execution_event_id":"exec:order-o1:filled","order_id":"order-o1","order_size":"10","status":"filled","filled_size":"10","avg_fill_price":"0.50","fee":"0","pnl_estimate":"0.8","error_code":null,"ts_execution_ms":4},"ts_persist_ms":4}
{"stored_event_id":"execution:exec:order-o2:rejected","run_id":"$RUN_ID","event_type":"execution","idempotency_key":"execution:exec:order-o2:rejected","payload":{"execution_event_id":"exec:order-o2:rejected","order_id":"order-o2","order_size":"5","status":"rejected","filled_size":"0","avg_fill_price":null,"fee":"0","pnl_estimate":"0","error_code":"RISK_MAX_ORDER_SIZE","ts_execution_ms":5},"ts_persist_ms":5}
{"stored_event_id":"execution:exec:order-o3:accepted","run_id":"$RUN_ID","event_type":"execution","idempotency_key":"execution:exec:order-o3:accepted","payload":{"execution_event_id":"exec:order-o3:accepted","order_id":"order-o3","order_size":"10","status":"accepted","filled_size":"0","avg_fill_price":null,"fee":"0","pnl_estimate":"0","error_code":null,"ts_execution_ms":6},"ts_persist_ms":6}
{"stored_event_id":"execution:exec:order-o3:partial_fill","run_id":"$RUN_ID","event_type":"execution","idempotency_key":"execution:exec:order-o3:partial_fill","payload":{"execution_event_id":"exec:order-o3:partial_fill","order_id":"order-o3","order_size":"10","status":"partial_fill","filled_size":"4","avg_fill_price":"0.50","fee":"0","pnl_estimate":"0.2","error_code":null,"ts_execution_ms":7},"ts_persist_ms":7}
{"stored_event_id":"execution:exec:order-o3:cancelled","run_id":"$RUN_ID","event_type":"execution","idempotency_key":"execution:exec:order-o3:cancelled","payload":{"execution_event_id":"exec:order-o3:cancelled","order_id":"order-o3","order_size":"10","status":"cancelled","filled_size":"4","avg_fill_price":"0.50","fee":"0","pnl_estimate":"0.2","error_code":"EXECUTION_UNFILLED_REMAINDER","ts_execution_ms":8},"ts_persist_ms":8}
{"stored_event_id":"system:s1","run_id":"$RUN_ID","event_type":"system","idempotency_key":"system:s1","payload":{"event_name":"process_terminating"},"ts_persist_ms":9}
EOF

bash scripts/report-trade-activity.sh \
  --input "$SAMPLE_PATH" \
  --run-id "$RUN_ID" \
  --json-output "$JSON_OUTPUT" \
  >"$TEXT_OUTPUT"

check_text_line() {
  local pattern="$1"
  if ! rg -q "$pattern" "$TEXT_OUTPUT"; then
    echo "FAIL: missing text report pattern: $pattern" >&2
    echo "See: $TEXT_OUTPUT" >&2
    exit 1
  fi
}

check_json_line() {
  local pattern="$1"
  if ! rg -q "$pattern" "$JSON_OUTPUT"; then
    echo "FAIL: missing json report pattern: $pattern" >&2
    echo "See: $JSON_OUTPUT" >&2
    exit 1
  fi
}

check_text_line '^execution_events=6$'
check_text_line '^terminal_orders=3$'
check_text_line '^fill_ratio=0\.56000000$'
check_text_line '^reject_ratio=0\.33333333$'
check_text_line '^risk_rejections=1$'
check_text_line '^execution_failures=1$'
check_text_line '^pnl_estimate_total=1\.00000000$'

check_json_line '"execution_events": 6'
check_json_line '"fill_ratio": 0.56000000'
check_json_line '"reject_ratio": 0.33333333'
check_json_line '"RISK_MAX_ORDER_SIZE": 1'
check_json_line '"EXECUTION_UNFILLED_REMAINDER": 1'

TEXT_LINES="$(wc -l < "$TEXT_OUTPUT" | tr -d ' ')"
JSON_LINES="$(wc -l < "$JSON_OUTPUT" | tr -d ' ')"

echo "PASS: trade activity report smoke check succeeded"
echo "  sample_path=$SAMPLE_PATH"
echo "  text_output=$TEXT_OUTPUT lines=$TEXT_LINES"
echo "  json_output=$JSON_OUTPUT lines=$JSON_LINES"
