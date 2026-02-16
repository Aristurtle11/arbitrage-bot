#!/usr/bin/env bash
# @Input 依赖: [JSONL 事件文件（StoredEvent 格式）]
# @Output 提供: [交易行为观测摘要（文本 + 可选 JSON 报告）]
# @Pos 【身份】 外置业务观测脚本，用于从事件存储产物生成可读统计。
#      【权力】 统计 market/opportunity/execution 事件、执行状态分布、fill/reject 比例与 PnL，不依赖应用实时日志。
#      【约束】 仅读取本地事件文件，不修改应用主流程与交易行为。

set -euo pipefail

usage() {
  cat <<'EOF'
Usage:
  scripts/report-trade-activity.sh [options]

Options:
  --input <PATH>        JSONL event file path (default: data/events.jsonl)
  --run-id <RUN_ID>     Filter by run_id
  --json-output <PATH>  Optional JSON report output path
  -h, --help            Show this message
EOF
}

INPUT_PATH="data/events.jsonl"
RUN_ID=""
JSON_OUTPUT=""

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
    --json-output)
      JSON_OUTPUT="${2:-}"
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

if [[ -n "$JSON_OUTPUT" ]]; then
  mkdir -p "$(dirname "$JSON_OUTPUT")"
fi

awk -v run_id="$RUN_ID" -v input_path="$INPUT_PATH" -v json_output="$JSON_OUTPUT" '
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
function extract_number(line, key,    raw) {
  raw = extract_value(line, key)
  if (raw == "") {
    return 0
  }
  gsub(/[^0-9eE+.-]/, "", raw)
  if (raw == "" || raw == "+" || raw == "-" || raw == "." || raw == "+." || raw == "-.") {
    return 0
  }
  return raw + 0
}
function json_escape(value,    out) {
  out = value
  gsub(/\\/, "\\\\", out)
  gsub(/"/, "\\\"", out)
  return out
}
function is_terminal_status(status) {
  return (status == "filled" || status == "cancelled" || status == "rejected" || status == "expired")
}
BEGIN {
  statuses[1] = "accepted"
  statuses[2] = "partial_fill"
  statuses[3] = "filled"
  statuses[4] = "cancelled"
  statuses[5] = "rejected"
  statuses[6] = "expired"
}
{
  if (!match_run($0)) {
    next
  }

  total_events++
  run_value = extract_value($0, "\"run_id\":\"")
  if (run_value != "") {
    seen_runs[run_value]++
  }

  event_type = extract_value($0, "\"event_type\":\"")
  if (event_type == "market") {
    market_events++
    next
  }
  if (event_type == "opportunity") {
    opportunity_events++
    next
  }
  if (event_type == "system") {
    system_events++
    next
  }
  if (event_type != "execution") {
    other_events++
    next
  }

  execution_events++

  status_value = extract_value($0, "\"status\":\"")
  if (status_value != "") {
    status_count[status_value]++
  }

  order_size = extract_number($0, "\"order_size\":\"")
  filled_size = extract_number($0, "\"filled_size\":\"")
  pnl_value = extract_number($0, "\"pnl_estimate\":\"")

  if (is_terminal_status(status_value)) {
    terminal_orders++
    terminal_order_size_total += order_size
    terminal_filled_size_total += filled_size
    terminal_pnl_total += pnl_value
    terminal_pnl_count++
    if (pnl_value > 0) {
      terminal_pnl_positive++
    } else if (pnl_value < 0) {
      terminal_pnl_negative++
    }

    if (status_value == "rejected") {
      terminal_rejected_orders++
    }
    if (status_value == "cancelled" || status_value == "expired") {
      terminal_cancel_expired_orders++
    }
  }

  error_value = extract_value($0, "\"error_code\":\"")
  if (error_value != "" && error_value != "null") {
    error_code[error_value]++
    if (index(error_value, "RISK_") == 1) {
      risk_rejections++
    }
    if (index(error_value, "EXECUTION_") == 1) {
      execution_failures++
    }
  }
}
END {
  run_count = 0
  for (rid in seen_runs) {
    run_count++
  }

  fill_ratio = 0
  if (terminal_order_size_total > 0) {
    fill_ratio = terminal_filled_size_total / terminal_order_size_total
  }
  reject_ratio = 0
  cancel_expired_ratio = 0
  if (terminal_orders > 0) {
    reject_ratio = terminal_rejected_orders / terminal_orders
    cancel_expired_ratio = terminal_cancel_expired_orders / terminal_orders
  }
  pnl_avg_terminal = 0
  if (terminal_pnl_count > 0) {
    pnl_avg_terminal = terminal_pnl_total / terminal_pnl_count
  }

  print("trade activity report")
  print("=====================")
  print("input: " input_path)
  if (run_id != "") {
    print("run_id filter: " run_id)
  }
  print("")
  printf("distinct_runs=%d\n", run_count + 0)
  printf("total_events=%d\n", total_events + 0)
  printf("market_events=%d\n", market_events + 0)
  printf("opportunity_events=%d\n", opportunity_events + 0)
  printf("execution_events=%d\n", execution_events + 0)
  printf("system_events=%d\n", system_events + 0)
  printf("other_events=%d\n", other_events + 0)

  print("")
  print("execution_status_breakdown:")
  for (i = 1; i <= 6; i++) {
    s = statuses[i]
    printf("  %s=%d\n", s, status_count[s] + 0)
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
  printf("terminal_orders=%d\n", terminal_orders + 0)
  printf("filled_size_total=%.8f\n", terminal_filled_size_total + 0)
  printf("order_size_total=%.8f\n", terminal_order_size_total + 0)
  printf("fill_ratio=%.8f\n", fill_ratio + 0)
  printf("reject_ratio=%.8f\n", reject_ratio + 0)
  printf("cancel_expired_ratio=%.8f\n", cancel_expired_ratio + 0)
  printf("risk_rejections=%d\n", risk_rejections + 0)
  printf("execution_failures=%d\n", execution_failures + 0)
  printf("pnl_estimate_total=%.8f\n", terminal_pnl_total + 0)
  if (terminal_pnl_count > 0) {
    printf("pnl_estimate_avg_terminal=%.8f\n", pnl_avg_terminal + 0)
  } else {
    print("pnl_estimate_avg_terminal=0")
  }
  printf("pnl_positive_terminal=%d\n", terminal_pnl_positive + 0)
  printf("pnl_negative_terminal=%d\n", terminal_pnl_negative + 0)

  if (json_output != "") {
    print("{") > json_output
    printf("  \"input\": \"%s\",\n", json_escape(input_path)) > json_output
    if (run_id != "") {
      printf("  \"run_id\": \"%s\",\n", json_escape(run_id)) > json_output
    } else {
      print("  \"run_id\": null,") > json_output
    }
    print("  \"summary\": {") > json_output
    printf("    \"distinct_runs\": %d,\n", run_count + 0) > json_output
    printf("    \"total_events\": %d,\n", total_events + 0) > json_output
    printf("    \"market_events\": %d,\n", market_events + 0) > json_output
    printf("    \"opportunity_events\": %d,\n", opportunity_events + 0) > json_output
    printf("    \"execution_events\": %d,\n", execution_events + 0) > json_output
    printf("    \"system_events\": %d,\n", system_events + 0) > json_output
    printf("    \"other_events\": %d,\n", other_events + 0) > json_output
    printf("    \"terminal_orders\": %d\n", terminal_orders + 0) > json_output
    print("  },") > json_output

    print("  \"execution_status_breakdown\": {") > json_output
    for (i = 1; i <= 6; i++) {
      s = statuses[i]
      suffix = (i < 6) ? "," : ""
      printf("    \"%s\": %d%s\n", s, status_count[s] + 0, suffix) > json_output
    }
    print("  },") > json_output

    print("  \"execution_error_code_breakdown\": {") > json_output
    error_count_total = 0
    for (code in error_code) {
      error_keys[++error_count_total] = code
    }
    if (error_count_total == 0) {
      print("    \"none\": 0") > json_output
    } else {
      for (idx = 1; idx <= error_count_total; idx++) {
        code = error_keys[idx]
        suffix = (idx < error_count_total) ? "," : ""
        printf("    \"%s\": %d%s\n", json_escape(code), error_code[code] + 0, suffix) > json_output
      }
    }
    print("  },") > json_output

    print("  \"execution_quality\": {") > json_output
    printf("    \"filled_size_total\": %.8f,\n", terminal_filled_size_total + 0) > json_output
    printf("    \"order_size_total\": %.8f,\n", terminal_order_size_total + 0) > json_output
    printf("    \"fill_ratio\": %.8f,\n", fill_ratio + 0) > json_output
    printf("    \"reject_ratio\": %.8f,\n", reject_ratio + 0) > json_output
    printf("    \"cancel_expired_ratio\": %.8f,\n", cancel_expired_ratio + 0) > json_output
    printf("    \"risk_rejections\": %d,\n", risk_rejections + 0) > json_output
    printf("    \"execution_failures\": %d\n", execution_failures + 0) > json_output
    print("  },") > json_output

    print("  \"pnl\": {") > json_output
    printf("    \"pnl_estimate_total\": %.8f,\n", terminal_pnl_total + 0) > json_output
    printf("    \"pnl_estimate_avg_terminal\": %.8f,\n", pnl_avg_terminal + 0) > json_output
    printf("    \"pnl_positive_terminal\": %d,\n", terminal_pnl_positive + 0) > json_output
    printf("    \"pnl_negative_terminal\": %d\n", terminal_pnl_negative + 0) > json_output
    print("  }") > json_output
    print("}") > json_output
  }
}
' "$INPUT_PATH"

if [[ -n "$JSON_OUTPUT" ]]; then
  echo ""
  echo "json_report_path=$JSON_OUTPUT"
fi
