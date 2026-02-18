#!/usr/bin/env bash
# @Input 依赖: [结构化运行日志 JSONL（tracing json 输出）]
# @Output 提供: [限流与延迟健康报告（文本 + 可选 JSON）]
# @Pos 【身份】 外置限流/延迟观测脚本，用于 run-to-run 参数调优与回归门禁。
#      【权力】 聚合 scanner/monitor/retry/request-budget 事件并输出 429 比例、重试膨胀、预算阻塞、循环延迟。
#      【约束】 仅读取日志文件，不修改交易主链路行为。

set -euo pipefail

usage() {
  cat <<'EOF_USAGE'
Usage:
  scripts/report-rate-limit-latency.sh [options]

Options:
  --input <PATH>             JSONL log file path (default: data/app.log)
  --run-id <RUN_ID>          Filter by one run_id
  --compare-run-id <RUN_ID>  Optional second run_id for run-to-run comparison (requires --run-id)
  --json-output <PATH>       Optional JSON report output path
  -h, --help                 Show this message
EOF_USAGE
}

INPUT_PATH="data/app.log"
RUN_ID=""
COMPARE_RUN_ID=""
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
    --compare-run-id)
      COMPARE_RUN_ID="${2:-}"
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

if [[ -n "$COMPARE_RUN_ID" && -z "$RUN_ID" ]]; then
  echo "--compare-run-id requires --run-id" >&2
  exit 1
fi

if [[ -n "$JSON_OUTPUT" ]]; then
  mkdir -p "$(dirname "$JSON_OUTPUT")"
fi

awk \
  -v run_id="$RUN_ID" \
  -v compare_run_id="$COMPARE_RUN_ID" \
  -v input_path="$INPUT_PATH" \
  -v json_output="$JSON_OUTPUT" '
function should_include_run(run_value) {
  if (run_id == "" && compare_run_id == "") {
    return 1
  }
  if (run_value == "") {
    return 0
  }
  if (compare_run_id == "") {
    return run_value == run_id
  }
  return (run_value == run_id || run_value == compare_run_id)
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
function extract_number(line, key,    start, rest, first_char, raw, i, ch) {
  start = index(line, key)
  if (start == 0) {
    return 0
  }

  rest = substr(line, start + length(key))
  first_char = substr(rest, 1, 1)
  raw = ""

  if (first_char == "\"") {
    rest = substr(rest, 2)
    i = index(rest, "\"")
    if (i == 0) {
      return 0
    }
    raw = substr(rest, 1, i - 1)
  } else {
    for (i = 1; i <= length(rest); i++) {
      ch = substr(rest, i, 1)
      if (ch ~ /[0-9eE+.-]/) {
        raw = raw ch
      } else if (raw != "") {
        break
      } else if (ch ~ /[[:space:]]/) {
        continue
      } else if (ch == "n") {
        return 0
      }
    }
  }

  gsub(/[^0-9eE+.-]/, "", raw)
  if (raw == "" || raw == "+" || raw == "-" || raw == "." || raw == "+." || raw == "-.") {
    return 0
  }
  return raw + 0
}
function safe_div(num, den) {
  if (den == 0) {
    return 0
  }
  return num / den
}
function json_escape(value,    out) {
  out = value
  gsub(/\\/, "\\\\", out)
  gsub(/"/, "\\\"", out)
  return out
}
function collect_run(run_value) {
  if (run_value == "") {
    return
  }
  if (!(run_value in seen_runs)) {
    seen_runs[run_value] = 1
    run_count++
  }
}
{
  run_value = extract_value($0, "\"run_id\":\"")
  if (!should_include_run(run_value)) {
    next
  }

  collect_run(run_value)
  event_name = extract_value($0, "\"event_name\":\"")
  if (event_name == "") {
    next
  }

  if (event_name == "candidate_scan_cycle_completed") {
    scan_cycles++
    run_scan_cycles[run_value]++

    latency = extract_number($0, "\"scan_cycle_latency_ms\":")
    request_attempts = extract_number($0, "\"request_attempts_total\":")
    retry_attempts = extract_number($0, "\"retry_attempts_total\":")
    rate_limit_attempts = extract_number($0, "\"rate_limit_attempts_total\":")
    budget_denied = extract_number($0, "\"budget_denied_total\":")
    budget_wait_ms = extract_number($0, "\"budget_wait_ms_total\":")

    scan_latency_sum += latency
    if (latency > scan_latency_max) {
      scan_latency_max = latency
    }
    scan_request_attempts += request_attempts
    scan_retry_attempts += retry_attempts
    scan_rate_limit_attempts += rate_limit_attempts
    scan_budget_denied += budget_denied
    scan_budget_wait_ms += budget_wait_ms

    scan_retry_amplification_sum += extract_number($0, "\"retry_amplification\":")
    scan_rate_limit_ratio_sum += extract_number($0, "\"rate_limit_ratio\":")
    scan_budget_denied_ratio_sum += extract_number($0, "\"budget_denied_ratio\":")

    run_scan_latency_sum[run_value] += latency
    if (latency > run_scan_latency_max[run_value]) {
      run_scan_latency_max[run_value] = latency
    }
    run_scan_request_attempts[run_value] += request_attempts
    run_scan_retry_attempts[run_value] += retry_attempts
    run_scan_rate_limit_attempts[run_value] += rate_limit_attempts
    run_scan_budget_denied[run_value] += budget_denied
    run_scan_budget_wait_ms[run_value] += budget_wait_ms
    next
  }

  if (event_name == "closeout_monitor_cycle_completed" || event_name == "complement_monitor_cycle_completed") {
    monitor_cycles++
    run_monitor_cycles[run_value]++
    if (event_name == "closeout_monitor_cycle_completed") {
      closeout_monitor_cycles++
      run_closeout_monitor_cycles[run_value]++
    } else {
      complement_monitor_cycles++
      run_complement_monitor_cycles[run_value]++
    }

    latency = extract_number($0, "\"monitor_loop_latency_ms\":")
    request_attempts = extract_number($0, "\"request_attempts_total\":")
    retry_attempts = extract_number($0, "\"retry_attempts_total\":")
    rate_limit_attempts = extract_number($0, "\"rate_limit_attempts_total\":")
    budget_denied = extract_number($0, "\"budget_denied_total\":")
    budget_wait_ms = extract_number($0, "\"budget_wait_ms_total\":")

    monitor_latency_sum += latency
    if (latency > monitor_latency_max) {
      monitor_latency_max = latency
    }
    monitor_request_attempts += request_attempts
    monitor_retry_attempts += retry_attempts
    monitor_rate_limit_attempts += rate_limit_attempts
    monitor_budget_denied += budget_denied
    monitor_budget_wait_ms += budget_wait_ms

    monitor_retry_amplification_sum += extract_number($0, "\"retry_amplification\":")
    monitor_rate_limit_ratio_sum += extract_number($0, "\"rate_limit_ratio\":")
    monitor_budget_denied_ratio_sum += extract_number($0, "\"budget_denied_ratio\":")

    run_monitor_latency_sum[run_value] += latency
    if (latency > run_monitor_latency_max[run_value]) {
      run_monitor_latency_max[run_value] = latency
    }
    run_monitor_request_attempts[run_value] += request_attempts
    run_monitor_retry_attempts[run_value] += retry_attempts
    run_monitor_rate_limit_attempts[run_value] += rate_limit_attempts
    run_monitor_budget_denied[run_value] += budget_denied
    run_monitor_budget_wait_ms[run_value] += budget_wait_ms
    next
  }

  if (event_name == "polymarket_book_fetch_retry" ||
      event_name == "polymarket_snapshot_fetch_retry" ||
      event_name == "gamma_market_fetch_retry") {
    retry_events_total++
    run_retry_events_total[run_value]++
    error_code = extract_value($0, "\"error_code\":\"")
    if (error_code == "RATE_LIMIT_ERROR") {
      retry_rate_limit_events++
      run_retry_rate_limit_events[run_value]++
    }
    next
  }

  if (event_name == "request_budget_rate_limit_cooldown_applied") {
    cooldown_events_total++
    run_cooldown_events_total[run_value]++
    next
  }
}
END {
  scan_cycles_safe = (scan_cycles > 0) ? scan_cycles : 1
  monitor_cycles_safe = (monitor_cycles > 0) ? monitor_cycles : 1

  scan_latency_avg = safe_div(scan_latency_sum, scan_cycles_safe)
  scan_retry_amplification_avg = safe_div(scan_retry_amplification_sum, scan_cycles_safe)
  scan_rate_limit_ratio_avg = safe_div(scan_rate_limit_ratio_sum, scan_cycles_safe)
  scan_budget_denied_ratio_avg = safe_div(scan_budget_denied_ratio_sum, scan_cycles_safe)

  monitor_latency_avg = safe_div(monitor_latency_sum, monitor_cycles_safe)
  monitor_retry_amplification_avg = safe_div(monitor_retry_amplification_sum, monitor_cycles_safe)
  monitor_rate_limit_ratio_avg = safe_div(monitor_rate_limit_ratio_sum, monitor_cycles_safe)
  monitor_budget_denied_ratio_avg = safe_div(monitor_budget_denied_ratio_sum, monitor_cycles_safe)

  request_attempts_total = scan_request_attempts + monitor_request_attempts
  retry_attempts_total = scan_retry_attempts + monitor_retry_attempts
  rate_limit_attempts_total = scan_rate_limit_attempts + monitor_rate_limit_attempts
  budget_denied_total = scan_budget_denied + monitor_budget_denied
  budget_wait_ms_total = scan_budget_wait_ms + monitor_budget_wait_ms
  base_requests_total = request_attempts_total - retry_attempts_total
  if (base_requests_total <= 0) {
    base_requests_total = request_attempts_total
  }
  retry_amplification_total = safe_div(request_attempts_total, base_requests_total)
  rate_limit_ratio_total = safe_div(rate_limit_attempts_total, request_attempts_total)
  budget_denied_ratio_total = safe_div(budget_denied_total, request_attempts_total)

  print("rate-limit latency report")
  print("=========================")
  print("input: " input_path)
  if (run_id != "") {
    print("run_id filter: " run_id)
  }
  if (compare_run_id != "") {
    print("compare_run_id: " compare_run_id)
  }
  print("")

  printf("distinct_runs=%d\n", run_count + 0)
  printf("retry_events_total=%d\n", retry_events_total + 0)
  printf("retry_rate_limit_events=%d\n", retry_rate_limit_events + 0)
  printf("budget_cooldown_events_total=%d\n", cooldown_events_total + 0)

  print("")
  print("scan_health:")
  printf("  scan_cycles=%d\n", scan_cycles + 0)
  printf("  scan_cycle_latency_avg_ms=%.3f\n", scan_latency_avg + 0)
  printf("  scan_cycle_latency_max_ms=%.3f\n", scan_latency_max + 0)
  printf("  scan_request_attempts_total=%.0f\n", scan_request_attempts + 0)
  printf("  scan_retry_attempts_total=%.0f\n", scan_retry_attempts + 0)
  printf("  scan_retry_amplification_avg=%.6f\n", scan_retry_amplification_avg + 0)
  printf("  scan_rate_limit_attempts_total=%.0f\n", scan_rate_limit_attempts + 0)
  printf("  scan_rate_limit_ratio_avg=%.6f\n", scan_rate_limit_ratio_avg + 0)
  printf("  scan_budget_denied_total=%.0f\n", scan_budget_denied + 0)
  printf("  scan_budget_denied_ratio_avg=%.6f\n", scan_budget_denied_ratio_avg + 0)
  printf("  scan_budget_wait_ms_total=%.0f\n", scan_budget_wait_ms + 0)

  print("")
  print("monitor_health:")
  printf("  monitor_cycles=%d\n", monitor_cycles + 0)
  printf("  closeout_monitor_cycles=%d\n", closeout_monitor_cycles + 0)
  printf("  complement_monitor_cycles=%d\n", complement_monitor_cycles + 0)
  printf("  monitor_loop_latency_avg_ms=%.3f\n", monitor_latency_avg + 0)
  printf("  monitor_loop_latency_max_ms=%.3f\n", monitor_latency_max + 0)
  printf("  monitor_request_attempts_total=%.0f\n", monitor_request_attempts + 0)
  printf("  monitor_retry_attempts_total=%.0f\n", monitor_retry_attempts + 0)
  printf("  monitor_retry_amplification_avg=%.6f\n", monitor_retry_amplification_avg + 0)
  printf("  monitor_rate_limit_attempts_total=%.0f\n", monitor_rate_limit_attempts + 0)
  printf("  monitor_rate_limit_ratio_avg=%.6f\n", monitor_rate_limit_ratio_avg + 0)
  printf("  monitor_budget_denied_total=%.0f\n", monitor_budget_denied + 0)
  printf("  monitor_budget_denied_ratio_avg=%.6f\n", monitor_budget_denied_ratio_avg + 0)
  printf("  monitor_budget_wait_ms_total=%.0f\n", monitor_budget_wait_ms + 0)

  print("")
  print("combined_request_health:")
  printf("  request_attempts_total=%.0f\n", request_attempts_total + 0)
  printf("  retry_attempts_total=%.0f\n", retry_attempts_total + 0)
  printf("  retry_amplification=%.6f\n", retry_amplification_total + 0)
  printf("  rate_limit_attempts_total=%.0f\n", rate_limit_attempts_total + 0)
  printf("  rate_limit_ratio=%.6f\n", rate_limit_ratio_total + 0)
  printf("  budget_denied_total=%.0f\n", budget_denied_total + 0)
  printf("  budget_denied_ratio=%.6f\n", budget_denied_ratio_total + 0)
  printf("  budget_wait_ms_total=%.0f\n", budget_wait_ms_total + 0)

  print("")
  print("tuning_hints:")
  if (rate_limit_ratio_total > 0.050000) {
    print("  - high 429 ratio: reduce scan workers and/or increase scan interval")
  } else {
    print("  - 429 ratio within expected range")
  }
  if (budget_denied_ratio_total > 0.200000) {
    print("  - budget saturation detected: increase budget or reduce concurrent polling")
  } else {
    print("  - budget saturation within expected range")
  }
  if (scan_latency_avg > 5000) {
    print("  - scan cycle latency is high: inspect gamma/book retry pressure and worker caps")
  } else {
    print("  - scan cycle latency within expected range")
  }

  if (compare_run_id != "") {
    print("")
    print("run_comparison:")
    for (i = 1; i <= 2; i++) {
      rid = (i == 1) ? run_id : compare_run_id
      scan_cycles_run = run_scan_cycles[rid] + 0
      monitor_cycles_run = run_monitor_cycles[rid] + 0
      scan_latency_avg_run = safe_div(run_scan_latency_sum[rid], (scan_cycles_run > 0 ? scan_cycles_run : 1))
      monitor_latency_avg_run = safe_div(run_monitor_latency_sum[rid], (monitor_cycles_run > 0 ? monitor_cycles_run : 1))
      attempts_run = run_scan_request_attempts[rid] + run_monitor_request_attempts[rid]
      retries_run = run_scan_retry_attempts[rid] + run_monitor_retry_attempts[rid]
      rate_limits_run = run_scan_rate_limit_attempts[rid] + run_monitor_rate_limit_attempts[rid]
      budget_denied_run = run_scan_budget_denied[rid] + run_monitor_budget_denied[rid]
      rate_limit_ratio_run = safe_div(rate_limits_run, attempts_run)
      budget_denied_ratio_run = safe_div(budget_denied_run, attempts_run)
      printf("  run=%s scan_cycles=%d monitor_cycles=%d scan_latency_avg_ms=%.3f monitor_latency_avg_ms=%.3f request_attempts=%.0f retries=%.0f rate_limit_ratio=%.6f budget_denied_ratio=%.6f\n",
        rid,
        scan_cycles_run,
        monitor_cycles_run,
        scan_latency_avg_run,
        monitor_latency_avg_run,
        attempts_run,
        retries_run,
        rate_limit_ratio_run,
        budget_denied_ratio_run)
    }
  }

  if (json_output != "") {
    print("{") > json_output
    printf("  \"input\": \"%s\",\n", json_escape(input_path)) > json_output
    if (run_id != "") {
      printf("  \"run_id\": \"%s\",\n", json_escape(run_id)) > json_output
    } else {
      print("  \"run_id\": null,") > json_output
    }
    if (compare_run_id != "") {
      printf("  \"compare_run_id\": \"%s\",\n", json_escape(compare_run_id)) > json_output
    } else {
      print("  \"compare_run_id\": null,") > json_output
    }
    printf("  \"distinct_runs\": %d,\n", run_count + 0) > json_output
    printf("  \"retry_events_total\": %d,\n", retry_events_total + 0) > json_output
    printf("  \"retry_rate_limit_events\": %d,\n", retry_rate_limit_events + 0) > json_output
    printf("  \"budget_cooldown_events_total\": %d,\n", cooldown_events_total + 0) > json_output
    print("  \"scan_health\": {") > json_output
    printf("    \"scan_cycles\": %d,\n", scan_cycles + 0) > json_output
    printf("    \"scan_cycle_latency_avg_ms\": %.6f,\n", scan_latency_avg + 0) > json_output
    printf("    \"scan_cycle_latency_max_ms\": %.6f,\n", scan_latency_max + 0) > json_output
    printf("    \"request_attempts_total\": %.0f,\n", scan_request_attempts + 0) > json_output
    printf("    \"retry_attempts_total\": %.0f,\n", scan_retry_attempts + 0) > json_output
    printf("    \"retry_amplification_avg\": %.6f,\n", scan_retry_amplification_avg + 0) > json_output
    printf("    \"rate_limit_attempts_total\": %.0f,\n", scan_rate_limit_attempts + 0) > json_output
    printf("    \"rate_limit_ratio_avg\": %.6f,\n", scan_rate_limit_ratio_avg + 0) > json_output
    printf("    \"budget_denied_total\": %.0f,\n", scan_budget_denied + 0) > json_output
    printf("    \"budget_denied_ratio_avg\": %.6f,\n", scan_budget_denied_ratio_avg + 0) > json_output
    printf("    \"budget_wait_ms_total\": %.0f\n", scan_budget_wait_ms + 0) > json_output
    print("  },") > json_output
    print("  \"monitor_health\": {") > json_output
    printf("    \"monitor_cycles\": %d,\n", monitor_cycles + 0) > json_output
    printf("    \"closeout_monitor_cycles\": %d,\n", closeout_monitor_cycles + 0) > json_output
    printf("    \"complement_monitor_cycles\": %d,\n", complement_monitor_cycles + 0) > json_output
    printf("    \"monitor_loop_latency_avg_ms\": %.6f,\n", monitor_latency_avg + 0) > json_output
    printf("    \"monitor_loop_latency_max_ms\": %.6f,\n", monitor_latency_max + 0) > json_output
    printf("    \"request_attempts_total\": %.0f,\n", monitor_request_attempts + 0) > json_output
    printf("    \"retry_attempts_total\": %.0f,\n", monitor_retry_attempts + 0) > json_output
    printf("    \"retry_amplification_avg\": %.6f,\n", monitor_retry_amplification_avg + 0) > json_output
    printf("    \"rate_limit_attempts_total\": %.0f,\n", monitor_rate_limit_attempts + 0) > json_output
    printf("    \"rate_limit_ratio_avg\": %.6f,\n", monitor_rate_limit_ratio_avg + 0) > json_output
    printf("    \"budget_denied_total\": %.0f,\n", monitor_budget_denied + 0) > json_output
    printf("    \"budget_denied_ratio_avg\": %.6f,\n", monitor_budget_denied_ratio_avg + 0) > json_output
    printf("    \"budget_wait_ms_total\": %.0f\n", monitor_budget_wait_ms + 0) > json_output
    print("  },") > json_output
    print("  \"combined_request_health\": {") > json_output
    printf("    \"request_attempts_total\": %.0f,\n", request_attempts_total + 0) > json_output
    printf("    \"retry_attempts_total\": %.0f,\n", retry_attempts_total + 0) > json_output
    printf("    \"retry_amplification\": %.6f,\n", retry_amplification_total + 0) > json_output
    printf("    \"rate_limit_attempts_total\": %.0f,\n", rate_limit_attempts_total + 0) > json_output
    printf("    \"rate_limit_ratio\": %.6f,\n", rate_limit_ratio_total + 0) > json_output
    printf("    \"budget_denied_total\": %.0f,\n", budget_denied_total + 0) > json_output
    printf("    \"budget_denied_ratio\": %.6f,\n", budget_denied_ratio_total + 0) > json_output
    printf("    \"budget_wait_ms_total\": %.0f\n", budget_wait_ms_total + 0) > json_output
    print("  }") > json_output
    print("}") > json_output
  }
}
' "$INPUT_PATH"
