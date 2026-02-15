#!/usr/bin/env bash
# @Input 依赖: [JSONL 事件文件（StoredEvent 格式）]
# @Output 提供: [交易行为观测摘要（订单状态/PnL/事件计数）]
# @Pos 【身份】 外置业务观测脚本，用于从事件存储产物生成可读统计。
#      【权力】 统计 market/opportunity/execution 事件与执行状态分布，不依赖应用实时日志。
#      【约束】 仅读取本地事件文件，不修改应用主流程与交易行为。

set -euo pipefail

usage() {
  cat <<'EOF'
Usage:
  scripts/report-trade-activity.sh [options]

Options:
  --input <PATH>        JSONL event file path (default: data/events.jsonl)
  --run-id <RUN_ID>     Filter by run_id
  -h, --help            Show this message
EOF
}

INPUT_PATH="data/events.jsonl"
RUN_ID=""

while [[ $# -gt 0 ]]; do
  case "$1" in
    --input)
      INPUT_PATH="${2:-}"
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

if [[ ! -f "$INPUT_PATH" ]]; then
  echo "input file not found: $INPUT_PATH" >&2
  exit 1
fi

if [[ ! -s "$INPUT_PATH" ]]; then
  echo "input file is empty: $INPUT_PATH" >&2
  exit 1
fi

echo "trade activity report"
echo "====================="
echo "input: $INPUT_PATH"
if [[ -n "$RUN_ID" ]]; then
  echo "run_id filter: $RUN_ID"
fi

awk -v run_id="$RUN_ID" '
function match_run(line) {
  return (run_id == "" || index(line, "\"run_id\":\"" run_id "\"") > 0)
}
function extract_value(line, key,    start, rest, end_pos) {
  start = index(line, key)
  if (start == 0) {
    return ""
  }

  rest = substr(line, start + length(key))
  end_pos = index(rest, "\"")
  if (end_pos == 0) {
    return ""
  }

  return substr(rest, 1, end_pos - 1)
}
{
  if (!match_run($0)) {
    next
  }

  total++
  if (index($0, "\"event_type\":\"market\"")) {
    market++
    next
  }
  if (index($0, "\"event_type\":\"opportunity\"")) {
    opportunity++
    next
  }
  if (!index($0, "\"event_type\":\"execution\"")) {
    next
  }

  execution++

  status_value = extract_value($0, "\"status\":\"")
  if (status_value != "") {
    status[status_value]++
  }

  error_value = extract_value($0, "\"error_code\":\"")
  if (error_value != "" && error_value != "null") {
    error_code[error_value]++
  }

  pnl_value = extract_value($0, "\"pnl_estimate\":\"")
  if (pnl_value != "") {
    pnl_total += pnl_value + 0
    pnl_count++
  }
}
END {
  printf("total_events=%d\n", total + 0)
  printf("market_events=%d\n", market + 0)
  printf("opportunity_events=%d\n", opportunity + 0)
  printf("execution_events=%d\n", execution + 0)

  print("")
  print("execution_status_breakdown:")
  statuses[1] = "accepted"
  statuses[2] = "partial_fill"
  statuses[3] = "filled"
  statuses[4] = "cancelled"
  statuses[5] = "rejected"
  statuses[6] = "expired"
  for (i = 1; i <= 6; i++) {
    s = statuses[i]
    printf("  %s=%d\n", s, status[s] + 0)
  }

  print("")
  print("execution_error_code_breakdown:")
  has_error = 0
  for (code in error_code) {
    has_error = 1
    printf("  %s=%d\n", code, error_code[code] + 0)
  }
  if (!has_error) {
    print("  none=0")
  }

  print("")
  printf("pnl_estimate_total=%.8f\n", pnl_total + 0)
  if (pnl_count > 0) {
    printf("pnl_estimate_avg=%.8f\n", (pnl_total + 0) / pnl_count)
  } else {
    print("pnl_estimate_avg=0")
  }
}
' "$INPUT_PATH"
