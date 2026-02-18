#!/usr/bin/env bash
# @Input 依赖: [JSONL 事件文件（StoredEvent 格式）]
# @Output 提供: [交易行为观测摘要（文本 + 可选 JSON 报告）]
# @Pos 【身份】 外置业务观测脚本，用于从事件存储产物生成可读统计。
#      【权力】 统计 market/opportunity/execution 事件、执行状态分布、fill/reject 比例、PnL 与效率指标，不依赖应用实时日志。
#      【约束】 仅读取本地事件文件，不修改应用主流程与交易行为。

set -euo pipefail

usage() {
  cat <<'EOF_USAGE'
Usage:
  scripts/report-trade-activity.sh [options]

Options:
  --input <PATH>             JSONL event file path (default: data/events.jsonl)
  --run-id <RUN_ID>          Filter by one run_id
  --compare-run-id <RUN_ID>  Optional second run_id for run-to-run comparison (requires --run-id)
  --initial-capital <VALUE>  Capital baseline for efficiency ratio metrics (default: 50)
  --json-output <PATH>       Optional JSON report output path
  -h, --help                 Show this message
EOF_USAGE
}

INPUT_PATH="data/events.jsonl"
RUN_ID=""
COMPARE_RUN_ID=""
INITIAL_CAPITAL="50"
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
    --initial-capital)
      INITIAL_CAPITAL="${2:-}"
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

if ! awk -v v="$INITIAL_CAPITAL" 'BEGIN { x = v + 0; if (x > 0) exit 0; exit 1 }'; then
  echo "--initial-capital must be a positive number" >&2
  exit 1
fi

if [[ -n "$JSON_OUTPUT" ]]; then
  mkdir -p "$(dirname "$JSON_OUTPUT")"
fi

awk \
  -v run_id="$RUN_ID" \
  -v compare_run_id="$COMPARE_RUN_ID" \
  -v initial_capital="$INITIAL_CAPITAL" \
  -v input_path="$INPUT_PATH" \
  -v json_output="$JSON_OUTPUT" '
function should_include_run(run_value) {
  if (run_value == "") {
    return 0
  }
  if (run_id == "" && compare_run_id == "") {
    return 1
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
function json_escape(value,    out) {
  out = value
  gsub(/\\/, "\\\\", out)
  gsub(/"/, "\\\"", out)
  return out
}
function normalize_label(value, fallback) {
  if (value == "" || value == "null") {
    return fallback
  }
  return value
}
function is_terminal_status(status) {
  return (status == "filled" || status == "cancelled" || status == "rejected" || status == "expired")
}
function safe_div(num, den) {
  if (den == 0) {
    return 0
  }
  return num / den
}
function push_buy_lot(lot_key, size, ts_ms) {
  lot_count[lot_key]++
  idx = lot_count[lot_key]
  lot_size[lot_key, idx] = size
  lot_ts[lot_key, idx] = ts_ms
}
function consume_sell_lot(lot_key, size, ts_ms, strategy_value, run_value,    remaining, idx, available, matched, hold_ms, rs_key) {
  remaining = size
  idx = lot_head[lot_key] + 1

  while (remaining > 1e-12 && idx <= lot_count[lot_key]) {
    available = lot_size[lot_key, idx] + 0
    if (available <= 1e-12) {
      idx++
      continue
    }

    if (remaining < available) {
      matched = remaining
    } else {
      matched = available
    }

    hold_ms = ts_ms - lot_ts[lot_key, idx]
    if (hold_ms < 0) {
      hold_ms = 0
    }

    hold_weighted_ms_total += hold_ms * matched
    hold_matched_size_total += matched

    strategy_hold_ms_total[strategy_value] += hold_ms * matched
    strategy_hold_matched_size[strategy_value] += matched

    rs_key = run_value SUBSEP strategy_value
    run_strategy_hold_ms_total[rs_key] += hold_ms * matched
    run_strategy_hold_matched_size[rs_key] += matched

    lot_size[lot_key, idx] = available - matched
    remaining -= matched
    if (lot_size[lot_key, idx] <= 1e-12) {
      idx++
    }
  }

  lot_head[lot_key] = idx - 1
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
  run_value = extract_value($0, "\"run_id\":\"")
  if (!should_include_run(run_value)) {
    next
  }

  total_events++
  seen_runs[run_value]++

  event_type = extract_value($0, "\"event_type\":\"")
  if (event_type == "market") {
    market_events++
    next
  }
  if (event_type == "system") {
    system_events++
    next
  }
  if (event_type == "opportunity") {
    opportunity_events++

    opportunity_id = extract_value($0, "\"opportunity_id\":\"")
    if (opportunity_id != "") {
      strategy_value = normalize_label(extract_value($0, "\"strategy_id\":\""), "unknown")
      opp_strategy[opportunity_id] = strategy_value

      trigger_value = normalize_label(extract_value($0, "\"trigger\":\""), "none")
      opp_trigger[opportunity_id] = trigger_value

      side_value = normalize_label(extract_value($0, "\"side\":\""), "unknown")
      opp_side[opportunity_id] = side_value
    }
    next
  }
  if (event_type != "execution") {
    other_events++
    next
  }

  execution_events++

  status_value = normalize_label(extract_value($0, "\"status\":\""), "unknown")
  status_count[status_value]++

  order_size = extract_number($0, "\"order_size\":")
  filled_size = extract_number($0, "\"filled_size\":")
  pnl_value = extract_number($0, "\"pnl_estimate\":")
  avg_fill_price = extract_number($0, "\"avg_fill_price\":")
  ts_execution_ms = extract_number($0, "\"ts_execution_ms\":")

  opportunity_id = extract_value($0, "\"opportunity_id\":\"")
  strategy_value = extract_value($0, "\"strategy_id\":\"")
  if (strategy_value == "" && opportunity_id in opp_strategy) {
    strategy_value = opp_strategy[opportunity_id]
  }
  strategy_value = normalize_label(strategy_value, "unknown")

  side_value = extract_value($0, "\"signal_side\":\"")
  if ((side_value == "" || side_value == "null") && opportunity_id in opp_side) {
    side_value = opp_side[opportunity_id]
  }
  side_value = normalize_label(side_value, "unknown")

  trigger_value = "none"
  if (opportunity_id in opp_trigger) {
    trigger_value = opp_trigger[opportunity_id]
  }
  trigger_value = normalize_label(trigger_value, "none")

  market_id = normalize_label(extract_value($0, "\"market_id\":\""), "unknown")

  notional_value = 0
  if (avg_fill_price > 0 && filled_size > 0) {
    notional_value = avg_fill_price * filled_size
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

  if (!is_terminal_status(status_value)) {
    next
  }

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

  strategy_seen[strategy_value] = 1

  strategy_terminal_orders[strategy_value]++
  strategy_order_size_total[strategy_value] += order_size
  strategy_filled_size_total[strategy_value] += filled_size
  strategy_pnl_total[strategy_value] += pnl_value
  strategy_notional_total[strategy_value] += notional_value

  trigger_key = strategy_value SUBSEP trigger_value
  strategy_trigger_terminal_orders[trigger_key]++
  strategy_trigger_pnl_total[trigger_key] += pnl_value
  strategy_trigger_notional_total[trigger_key] += notional_value

  run_strategy_key = run_value SUBSEP strategy_value
  run_strategy_terminal_orders[run_strategy_key]++
  run_strategy_order_size_total[run_strategy_key] += order_size
  run_strategy_filled_size_total[run_strategy_key] += filled_size
  run_strategy_pnl_total[run_strategy_key] += pnl_value
  run_strategy_notional_total[run_strategy_key] += notional_value

  if (side_value == "buy") {
    terminal_buy_notional += notional_value
    strategy_buy_notional_total[strategy_value] += notional_value
    run_strategy_buy_notional_total[run_strategy_key] += notional_value

    open_capital_notional += notional_value
    if (open_capital_notional > peak_open_capital_notional) {
      peak_open_capital_notional = open_capital_notional
    }

    if (filled_size > 0 && ts_execution_ms > 0 && market_id != "unknown") {
      lot_key = run_value SUBSEP strategy_value SUBSEP market_id
      push_buy_lot(lot_key, filled_size, ts_execution_ms)
    }
  } else if (side_value == "sell") {
    terminal_sell_notional += notional_value
    strategy_sell_notional_total[strategy_value] += notional_value
    run_strategy_sell_notional_total[run_strategy_key] += notional_value

    open_capital_notional -= notional_value
    if (open_capital_notional < 0) {
      open_capital_notional = 0
    }

    if (filled_size > 0 && ts_execution_ms > 0 && market_id != "unknown") {
      lot_key = run_value SUBSEP strategy_value SUBSEP market_id
      consume_sell_lot(lot_key, filled_size, ts_execution_ms, strategy_value, run_value)
    }
  }

  capital_sample_total += open_capital_notional
  capital_sample_count++
}
END {
  run_count = 0
  for (rid in seen_runs) {
    run_count++
  }

  fill_ratio = safe_div(terminal_filled_size_total, terminal_order_size_total)
  reject_ratio = safe_div(terminal_rejected_orders, terminal_orders)
  cancel_expired_ratio = safe_div(terminal_cancel_expired_orders, terminal_orders)
  pnl_avg_terminal = safe_div(terminal_pnl_total, terminal_pnl_count)

  gross_traded_notional = terminal_buy_notional + terminal_sell_notional
  turnover_ratio = safe_div(gross_traded_notional, initial_capital)
  recycle_ratio = safe_div(terminal_sell_notional, terminal_buy_notional)
  avg_open_capital_notional = safe_div(capital_sample_total, capital_sample_count)
  peak_capital_utilization_ratio = safe_div(peak_open_capital_notional, initial_capital)
  avg_capital_utilization_ratio = safe_div(avg_open_capital_notional, initial_capital)

  hold_avg_ms = safe_div(hold_weighted_ms_total, hold_matched_size_total)
  hold_avg_sec = hold_avg_ms / 1000

  print("trade activity report")
  print("=====================")
  print("input: " input_path)
  if (run_id != "") {
    print("run_id filter: " run_id)
  }
  if (compare_run_id != "") {
    print("compare_run_id: " compare_run_id)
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
  printf("pnl_estimate_avg_terminal=%.8f\n", pnl_avg_terminal + 0)
  printf("pnl_positive_terminal=%d\n", terminal_pnl_positive + 0)
  printf("pnl_negative_terminal=%d\n", terminal_pnl_negative + 0)

  print("")
  print("execution_efficiency:")
  printf("  initial_capital=%.8f\n", initial_capital + 0)
  printf("  terminal_buy_notional=%.8f\n", terminal_buy_notional + 0)
  printf("  terminal_sell_notional=%.8f\n", terminal_sell_notional + 0)
  printf("  gross_traded_notional=%.8f\n", gross_traded_notional + 0)
  printf("  turnover_ratio=%.8f\n", turnover_ratio + 0)
  printf("  capital_recycle_ratio=%.8f\n", recycle_ratio + 0)
  printf("  peak_open_capital_notional=%.8f\n", peak_open_capital_notional + 0)
  printf("  avg_open_capital_notional=%.8f\n", avg_open_capital_notional + 0)
  printf("  peak_capital_utilization_ratio=%.8f\n", peak_capital_utilization_ratio + 0)
  printf("  avg_capital_utilization_ratio=%.8f\n", avg_capital_utilization_ratio + 0)
  printf("  hold_matched_size_total=%.8f\n", hold_matched_size_total + 0)
  printf("  hold_duration_avg_ms=%.2f\n", hold_avg_ms + 0)
  printf("  hold_duration_avg_sec=%.4f\n", hold_avg_sec + 0)

  print("")
  print("strategy_pnl_breakdown:")
  has_strategy = 0
  for (strategy in strategy_terminal_orders) {
    has_strategy = 1
    s_orders = strategy_terminal_orders[strategy] + 0
    s_pnl_total = strategy_pnl_total[strategy] + 0
    s_avg_pnl = safe_div(s_pnl_total, s_orders)
    s_fill_ratio = safe_div(strategy_filled_size_total[strategy], strategy_order_size_total[strategy])
    s_turnover_ratio = safe_div(strategy_notional_total[strategy], initial_capital)
    s_hold_avg_ms = safe_div(strategy_hold_ms_total[strategy], strategy_hold_matched_size[strategy])

    printf("  strategy=%s terminal_orders=%d pnl_total=%.8f pnl_avg_terminal=%.8f fill_ratio=%.8f turnover_ratio=%.8f hold_avg_ms=%.2f\n",
      strategy,
      s_orders,
      s_pnl_total,
      s_avg_pnl,
      s_fill_ratio,
      s_turnover_ratio,
      s_hold_avg_ms + 0)
  }
  if (!has_strategy) {
    print("  none=0")
  }

  print("")
  print("strategy_exit_trigger_pnl_breakdown:")
  has_strategy_trigger = 0
  for (key in strategy_trigger_terminal_orders) {
    has_strategy_trigger = 1
    split(key, parts, SUBSEP)
    strategy = parts[1]
    trigger = parts[2]
    st_orders = strategy_trigger_terminal_orders[key] + 0
    st_pnl = strategy_trigger_pnl_total[key] + 0
    st_avg_pnl = safe_div(st_pnl, st_orders)
    st_turnover_ratio = safe_div(strategy_trigger_notional_total[key], initial_capital)
    printf("  strategy=%s trigger=%s terminal_orders=%d pnl_total=%.8f pnl_avg_terminal=%.8f turnover_ratio=%.8f\n",
      strategy,
      trigger,
      st_orders,
      st_pnl,
      st_avg_pnl,
      st_turnover_ratio)
  }
  if (!has_strategy_trigger) {
    print("  none=0")
  }

  if (compare_run_id != "") {
    print("")
    print("run_strategy_comparison:")
    has_compare = 0
    for (strategy in strategy_seen) {
      key_a = run_id SUBSEP strategy
      key_b = compare_run_id SUBSEP strategy

      orders_a = run_strategy_terminal_orders[key_a] + 0
      orders_b = run_strategy_terminal_orders[key_b] + 0
      if (orders_a == 0 && orders_b == 0) {
        continue
      }

      has_compare = 1
      pnl_a = run_strategy_pnl_total[key_a] + 0
      pnl_b = run_strategy_pnl_total[key_b] + 0
      pnl_delta = pnl_b - pnl_a
      turnover_a = safe_div(run_strategy_notional_total[key_a], initial_capital)
      turnover_b = safe_div(run_strategy_notional_total[key_b], initial_capital)
      turnover_delta = turnover_b - turnover_a
      fill_ratio_a = safe_div(run_strategy_filled_size_total[key_a], run_strategy_order_size_total[key_a])
      fill_ratio_b = safe_div(run_strategy_filled_size_total[key_b], run_strategy_order_size_total[key_b])

      printf("  strategy=%s run_a=%s pnl=%.8f turnover_ratio=%.8f fill_ratio=%.8f ; run_b=%s pnl=%.8f turnover_ratio=%.8f fill_ratio=%.8f ; delta_pnl=%.8f delta_turnover_ratio=%.8f\n",
        strategy,
        run_id,
        pnl_a,
        turnover_a,
        fill_ratio_a,
        compare_run_id,
        pnl_b,
        turnover_b,
        fill_ratio_b,
        pnl_delta,
        turnover_delta)
    }
    if (!has_compare) {
      print("  none=0")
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

    print("  \"execution_efficiency\": {") > json_output
    printf("    \"initial_capital\": %.8f,\n", initial_capital + 0) > json_output
    printf("    \"terminal_buy_notional\": %.8f,\n", terminal_buy_notional + 0) > json_output
    printf("    \"terminal_sell_notional\": %.8f,\n", terminal_sell_notional + 0) > json_output
    printf("    \"gross_traded_notional\": %.8f,\n", gross_traded_notional + 0) > json_output
    printf("    \"turnover_ratio\": %.8f,\n", turnover_ratio + 0) > json_output
    printf("    \"capital_recycle_ratio\": %.8f,\n", recycle_ratio + 0) > json_output
    printf("    \"peak_open_capital_notional\": %.8f,\n", peak_open_capital_notional + 0) > json_output
    printf("    \"avg_open_capital_notional\": %.8f,\n", avg_open_capital_notional + 0) > json_output
    printf("    \"peak_capital_utilization_ratio\": %.8f,\n", peak_capital_utilization_ratio + 0) > json_output
    printf("    \"avg_capital_utilization_ratio\": %.8f,\n", avg_capital_utilization_ratio + 0) > json_output
    printf("    \"hold_matched_size_total\": %.8f,\n", hold_matched_size_total + 0) > json_output
    printf("    \"hold_duration_avg_ms\": %.2f,\n", hold_avg_ms + 0) > json_output
    printf("    \"hold_duration_avg_sec\": %.4f\n", hold_avg_sec + 0) > json_output
    print("  },") > json_output

    print("  \"pnl\": {") > json_output
    printf("    \"pnl_estimate_total\": %.8f,\n", terminal_pnl_total + 0) > json_output
    printf("    \"pnl_estimate_avg_terminal\": %.8f,\n", pnl_avg_terminal + 0) > json_output
    printf("    \"pnl_positive_terminal\": %d,\n", terminal_pnl_positive + 0) > json_output
    printf("    \"pnl_negative_terminal\": %d\n", terminal_pnl_negative + 0) > json_output
    print("  },") > json_output

    print("  \"strategy_breakdown\": {") > json_output
    strategy_count_total = 0
    for (strategy in strategy_terminal_orders) {
      strategy_keys[++strategy_count_total] = strategy
    }
    for (idx = 1; idx <= strategy_count_total; idx++) {
      strategy = strategy_keys[idx]
      suffix = (idx < strategy_count_total) ? "," : ""
      s_orders = strategy_terminal_orders[strategy] + 0
      s_pnl_total = strategy_pnl_total[strategy] + 0
      s_avg_pnl = safe_div(s_pnl_total, s_orders)
      s_fill_ratio = safe_div(strategy_filled_size_total[strategy], strategy_order_size_total[strategy])
      s_turnover_ratio = safe_div(strategy_notional_total[strategy], initial_capital)
      s_hold_avg_ms = safe_div(strategy_hold_ms_total[strategy], strategy_hold_matched_size[strategy])
      printf("    \"%s\": {\"terminal_orders\": %d, \"pnl_total\": %.8f, \"pnl_avg_terminal\": %.8f, \"fill_ratio\": %.8f, \"turnover_ratio\": %.8f, \"hold_avg_ms\": %.2f}%s\n",
        json_escape(strategy),
        s_orders,
        s_pnl_total,
        s_avg_pnl,
        s_fill_ratio,
        s_turnover_ratio,
        s_hold_avg_ms + 0,
        suffix) > json_output
    }
    print("  },") > json_output

    print("  \"strategy_exit_trigger_breakdown\": {") > json_output
    strategy_trigger_count = 0
    for (key in strategy_trigger_terminal_orders) {
      strategy_trigger_keys[++strategy_trigger_count] = key
    }
    for (idx = 1; idx <= strategy_trigger_count; idx++) {
      key = strategy_trigger_keys[idx]
      split(key, parts, SUBSEP)
      strategy = parts[1]
      trigger = parts[2]
      suffix = (idx < strategy_trigger_count) ? "," : ""
      st_orders = strategy_trigger_terminal_orders[key] + 0
      st_pnl = strategy_trigger_pnl_total[key] + 0
      st_avg_pnl = safe_div(st_pnl, st_orders)
      st_turnover_ratio = safe_div(strategy_trigger_notional_total[key], initial_capital)
      compound_key = strategy "::" trigger
      printf("    \"%s\": {\"strategy\": \"%s\", \"trigger\": \"%s\", \"terminal_orders\": %d, \"pnl_total\": %.8f, \"pnl_avg_terminal\": %.8f, \"turnover_ratio\": %.8f}%s\n",
        json_escape(compound_key),
        json_escape(strategy),
        json_escape(trigger),
        st_orders,
        st_pnl,
        st_avg_pnl,
        st_turnover_ratio,
        suffix) > json_output
    }
    print("  },") > json_output

    if (compare_run_id != "") {
      print("  \"run_strategy_comparison\": {") > json_output
      compare_count = 0
      for (strategy in strategy_seen) {
        key_a = run_id SUBSEP strategy
        key_b = compare_run_id SUBSEP strategy
        orders_a = run_strategy_terminal_orders[key_a] + 0
        orders_b = run_strategy_terminal_orders[key_b] + 0
        if (orders_a == 0 && orders_b == 0) {
          continue
        }
        compare_keys[++compare_count] = strategy
      }

      for (idx = 1; idx <= compare_count; idx++) {
        strategy = compare_keys[idx]
        key_a = run_id SUBSEP strategy
        key_b = compare_run_id SUBSEP strategy
        suffix = (idx < compare_count) ? "," : ""

        pnl_a = run_strategy_pnl_total[key_a] + 0
        pnl_b = run_strategy_pnl_total[key_b] + 0
        turnover_a = safe_div(run_strategy_notional_total[key_a], initial_capital)
        turnover_b = safe_div(run_strategy_notional_total[key_b], initial_capital)
        fill_ratio_a = safe_div(run_strategy_filled_size_total[key_a], run_strategy_order_size_total[key_a])
        fill_ratio_b = safe_div(run_strategy_filled_size_total[key_b], run_strategy_order_size_total[key_b])

        printf("    \"%s\": {\"run_a\": {\"run_id\": \"%s\", \"terminal_orders\": %d, \"pnl_total\": %.8f, \"turnover_ratio\": %.8f, \"fill_ratio\": %.8f}, \"run_b\": {\"run_id\": \"%s\", \"terminal_orders\": %d, \"pnl_total\": %.8f, \"turnover_ratio\": %.8f, \"fill_ratio\": %.8f}, \"delta\": {\"pnl_total\": %.8f, \"turnover_ratio\": %.8f}}%s\n",
          json_escape(strategy),
          json_escape(run_id),
          run_strategy_terminal_orders[key_a] + 0,
          pnl_a,
          turnover_a,
          fill_ratio_a,
          json_escape(compare_run_id),
          run_strategy_terminal_orders[key_b] + 0,
          pnl_b,
          turnover_b,
          fill_ratio_b,
          pnl_b - pnl_a,
          turnover_b - turnover_a,
          suffix) > json_output
      }
      print("  }") > json_output
    } else {
      print("  \"run_strategy_comparison\": null") > json_output
    }

    print("}") > json_output
  }
}
' "$INPUT_PATH"

if [[ -n "$JSON_OUTPUT" ]]; then
  echo ""
  echo "json_report_path=$JSON_OUTPUT"
fi
