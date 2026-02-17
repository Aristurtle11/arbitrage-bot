#!/usr/bin/env bash
# @Input 依赖: [JSONL 事件文件（StoredEvent 格式）, Gamma/CLOB 公共 API]
# @Output 提供: [结算对账报告（文本 + 可选 JSON）]
# @Pos 【身份】 外置结算对账脚本，验证 paper 持仓在市场结算后的真实盈亏。
#      【权力】 关联 opportunity/execution 事件，查询赢家 token，并计算 settled PnL。
#      【约束】 仅读取本地事件与公共接口，不改动 Rust 主链路和交易执行逻辑。

set -euo pipefail

GAMMA_MARKETS_URL="https://gamma-api.polymarket.com/markets"
CLOB_MARKET_URL="https://clob.polymarket.com/markets"

usage() {
  cat <<'EOF'
Usage:
  scripts/reconcile-settlement.sh [options]

Options:
  --input <PATH>               JSONL event file path (default: data/events.jsonl)
  --run-id <RUN_ID>            Filter by run_id
  --strategy-id <ID>           Filter by strategy_id (default: closeout_prob_v1)
  --fee-bps <BPS>              Optional fee override (size-based, align with current paper engine)
  --request-timeout-sec <SEC>  HTTP timeout for Gamma/CLOB lookups (default: 10)
  --details-output <PATH>      Reconciliation detail TSV output path (default: data/reconcile_settlement.tsv)
  --json-output <PATH>         Optional JSON report output path
  -h, --help                   Show this message
EOF
}

INPUT_PATH="data/events.jsonl"
RUN_ID=""
STRATEGY_ID="closeout_prob_v1"
FEE_BPS_OVERRIDE=""
REQUEST_TIMEOUT_SEC=10
DETAILS_OUTPUT="data/reconcile_settlement.tsv"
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
    --strategy-id)
      STRATEGY_ID="${2:-}"
      shift 2
      ;;
    --fee-bps)
      FEE_BPS_OVERRIDE="${2:-}"
      shift 2
      ;;
    --request-timeout-sec)
      REQUEST_TIMEOUT_SEC="${2:-}"
      shift 2
      ;;
    --details-output)
      DETAILS_OUTPUT="${2:-}"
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
if [[ -n "$FEE_BPS_OVERRIDE" && ! "$FEE_BPS_OVERRIDE" =~ ^-?[0-9]+$ ]]; then
  echo "--fee-bps must be integer" >&2
  exit 1
fi
if [[ ! "$REQUEST_TIMEOUT_SEC" =~ ^[0-9]+$ || "$REQUEST_TIMEOUT_SEC" -le 0 ]]; then
  echo "--request-timeout-sec must be positive integer" >&2
  exit 1
fi
if [[ -z "$DETAILS_OUTPUT" ]]; then
  echo "--details-output must not be empty" >&2
  exit 1
fi
mkdir -p "$(dirname "$DETAILS_OUTPUT")"
if [[ -n "$JSON_OUTPUT" ]]; then
  mkdir -p "$(dirname "$JSON_OUTPUT")"
fi

tmp_dir="$(mktemp -d)"
trap 'rm -rf "$tmp_dir"' EXIT
opp_file="$tmp_dir/opportunities.tsv"
exec_raw_file="$tmp_dir/execution_raw.tsv"
exec_file="$tmp_dir/execution_latest.tsv"
detail_file="$tmp_dir/detail.tsv"

jq -r \
  --arg run_id "$RUN_ID" \
  --arg strategy_id "$STRATEGY_ID" '
  select(.event_type == "opportunity")
  | select($run_id == "" or .run_id == $run_id)
  | select($strategy_id == "" or (.payload.strategy_id // "") == $strategy_id)
  | [
      (.payload.opportunity_id // ""),
      (.payload.strategy_id // ""),
      (.payload.market_id // ""),
      (.payload.inputs.event_id // ""),
      ((.payload.inputs.pair.end_ts_ms // "") | tostring),
      ((.payload.inputs.signal.entry_price // "") | tostring),
      (.stored_event_id // "")
    ]
  | @tsv
' "$INPUT_PATH" > "$opp_file"

jq -r --arg run_id "$RUN_ID" '
  select(.event_type == "execution")
  | select($run_id == "" or .run_id == $run_id)
  | select((.payload.status // "") | IN("filled", "cancelled", "rejected", "expired"))
  | [
      (.payload.order_id // ""),
      (.payload.execution_event_id // ""),
      (.payload.status // ""),
      ((.payload.filled_size // "0") | tostring),
      ((.payload.avg_fill_price // "") | tostring),
      ((.payload.fee // "0") | tostring),
      ((.payload.ts_execution_ms // 0) | tostring),
      (.stored_event_id // "")
    ]
  | @tsv
' "$INPUT_PATH" > "$exec_raw_file"

sort -t$'\t' -k1,1 -k7,7n "$exec_raw_file" \
  | awk -F'\t' '
    NF == 0 { next }
    NR == 1 { prev = $1; last = $0; next }
    {
      if ($1 != prev) {
        print last
        prev = $1
      }
      last = $0
    }
    END {
      if (NR > 0) {
        print last
      }
    }
  ' > "$exec_file"

declare -A OPP_STRATEGY
declare -A OPP_TOKEN
declare -A OPP_SOURCE_EVENT
declare -A OPP_END_TS_MS
declare -A OPP_ENTRY_PRICE
declare -A OPP_STORED_EVENT_ID

while IFS=$'\t' read -r opp_id strategy_id token_id source_event_id end_ts_ms entry_price opp_stored_event_id; do
  [[ -n "$opp_id" ]] || continue
  OPP_STRATEGY["$opp_id"]="$strategy_id"
  OPP_TOKEN["$opp_id"]="$token_id"
  OPP_SOURCE_EVENT["$opp_id"]="$source_event_id"
  OPP_END_TS_MS["$opp_id"]="$end_ts_ms"
  OPP_ENTRY_PRICE["$opp_id"]="$entry_price"
  OPP_STORED_EVENT_ID["$opp_id"]="$opp_stored_event_id"
done < "$opp_file"

declare -A TOKEN_STATE
declare -A TOKEN_WINNER
declare -A TOKEN_SETTLEMENT_PRICE
declare -A TOKEN_WINNER_OUTCOME
declare -A TOKEN_CONDITION_ID
declare -A TOKEN_MARKET_SLUG
declare -A TOKEN_END_DATE

dec_add() {
  awk -v a="$1" -v b="$2" 'BEGIN { printf "%.10f", (a + b) }'
}

dec_sub() {
  awk -v a="$1" -v b="$2" 'BEGIN { printf "%.10f", (a - b) }'
}

dec_mul() {
  awk -v a="$1" -v b="$2" 'BEGIN { printf "%.10f", (a * b) }'
}

dec_gt_zero() {
  awk -v a="$1" 'BEGIN { exit !(a > 0) }'
}

resolve_token() {
  local token_id="$1"
  if [[ -n "${TOKEN_STATE[$token_id]:-}" ]]; then
    return
  fi

  local gamma_json
  if ! gamma_json="$(curl -fsS --max-time "$REQUEST_TIMEOUT_SEC" \
    "$GAMMA_MARKETS_URL?limit=5&clob_token_ids=$token_id" 2>/dev/null)"; then
    TOKEN_STATE["$token_id"]="lookup_error"
    return
  fi

  local gamma_row
  gamma_row="$(printf '%s' "$gamma_json" | jq -r --arg token "$token_id" '
    map(select(((.clobTokenIds // "[]") | fromjson? // []) | index($token))) | .[0]
    | if . == null then
        empty
      else
        [
          (.conditionId // ""),
          (.slug // ""),
          (.endDate // "")
        ] | @tsv
      end
  ')"
  if [[ -z "$gamma_row" ]]; then
    TOKEN_STATE["$token_id"]="lookup_error"
    return
  fi

  local condition_id market_slug end_date
  IFS=$'\t' read -r condition_id market_slug end_date <<<"$gamma_row"
  TOKEN_CONDITION_ID["$token_id"]="$condition_id"
  TOKEN_MARKET_SLUG["$token_id"]="$market_slug"
  TOKEN_END_DATE["$token_id"]="$end_date"

  if [[ -z "$condition_id" ]]; then
    TOKEN_STATE["$token_id"]="lookup_error"
    return
  fi

  local clob_json
  if ! clob_json="$(curl -fsS --max-time "$REQUEST_TIMEOUT_SEC" \
    "$CLOB_MARKET_URL/$condition_id" 2>/dev/null)"; then
    TOKEN_STATE["$token_id"]="lookup_error"
    return
  fi

  local winner_count
  winner_count="$(printf '%s' "$clob_json" | jq -r '[.tokens[]? | select(.winner == true)] | length')"

  local token_row
  token_row="$(printf '%s' "$clob_json" | jq -r --arg token "$token_id" '
    .tokens[]?
    | select((.token_id // "") == $token)
    | [
        ((.winner // false) | tostring),
        ((.price // "") | tostring),
        (.outcome // "")
      ] | @tsv
  ' | head -n 1)"
  if [[ -z "$token_row" ]]; then
    TOKEN_STATE["$token_id"]="lookup_error"
    return
  fi

  local token_winner settlement_price token_outcome
  IFS=$'\t' read -r token_winner settlement_price token_outcome <<<"$token_row"
  TOKEN_WINNER["$token_id"]="$token_winner"
  TOKEN_SETTLEMENT_PRICE["$token_id"]="$settlement_price"
  TOKEN_WINNER_OUTCOME["$token_id"]="$(printf '%s' "$clob_json" \
    | jq -r '.tokens[]? | select(.winner == true) | (.outcome // "")' \
    | head -n 1)"

  if [[ "$winner_count" -gt 0 ]]; then
    TOKEN_STATE["$token_id"]="resolved"
  else
    TOKEN_STATE["$token_id"]="pending"
  fi
}

printf '%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\n' \
  "run_id" \
  "strategy_id" \
  "opportunity_id" \
  "opportunity_stored_event_id" \
  "source_event_id" \
  "order_id" \
  "execution_event_id" \
  "execution_stored_event_id" \
  "execution_status" \
  "token_id" \
  "condition_id" \
  "market_slug" \
  "entry_price" \
  "filled_size" \
  "fee" \
  "settlement_state" \
  "token_winner" \
  "settlement_price" \
  "gross_pnl" \
  "net_pnl" > "$detail_file"

terminal_orders=0
orders_with_fill=0
orders_skipped_no_opportunity=0
resolved_orders=0
pending_orders=0
lookup_error_orders=0

gross_pnl_resolved="0"
fee_resolved="0"
net_pnl_resolved="0"
pending_notional="0"

while IFS=$'\t' read -r order_id execution_event_id execution_status filled_size avg_fill_price fee ts_execution_ms execution_stored_event_id; do
  [[ -n "$order_id" ]] || continue
  terminal_orders=$((terminal_orders + 1))

  local_opp_candidate="${order_id#order-}"
  if [[ "$local_opp_candidate" == "$order_id" ]]; then
    orders_skipped_no_opportunity=$((orders_skipped_no_opportunity + 1))
    continue
  fi
  local_opp_candidate="${local_opp_candidate%%:*}"
  if [[ -z "${OPP_TOKEN[$local_opp_candidate]:-}" && "$local_opp_candidate" == bundle-* ]]; then
    bundle_candidate="${local_opp_candidate#bundle-}"
    if [[ -n "${OPP_TOKEN[$bundle_candidate]:-}" ]]; then
      local_opp_candidate="$bundle_candidate"
    fi
  fi
  if [[ -z "${OPP_TOKEN[$local_opp_candidate]:-}" ]]; then
    orders_skipped_no_opportunity=$((orders_skipped_no_opportunity + 1))
    continue
  fi

  strategy_id="${OPP_STRATEGY[$local_opp_candidate]}"
  token_id="${OPP_TOKEN[$local_opp_candidate]}"
  source_event_id="${OPP_SOURCE_EVENT[$local_opp_candidate]}"
  end_ts_ms="${OPP_END_TS_MS[$local_opp_candidate]}"
  opp_entry_price="${OPP_ENTRY_PRICE[$local_opp_candidate]}"
  opp_stored_event_id="${OPP_STORED_EVENT_ID[$local_opp_candidate]}"

  entry_price="$avg_fill_price"
  if [[ -z "$entry_price" || "$entry_price" == "null" ]]; then
    entry_price="$opp_entry_price"
  fi
  if [[ -z "$entry_price" || "$entry_price" == "null" ]]; then
    entry_price="0"
  fi
  if [[ -z "$filled_size" || "$filled_size" == "null" ]]; then
    filled_size="0"
  fi
  if [[ -z "$fee" || "$fee" == "null" ]]; then
    fee="0"
  fi

  if [[ -n "$FEE_BPS_OVERRIDE" ]]; then
    fee_rate="$(awk -v bps="$FEE_BPS_OVERRIDE" 'BEGIN { printf "%.10f", (bps / 10000.0) }')"
    fee="$(dec_mul "$filled_size" "$fee_rate")"
  fi

  if dec_gt_zero "$filled_size"; then
    orders_with_fill=$((orders_with_fill + 1))
  fi

  resolve_token "$token_id"
  settlement_state="${TOKEN_STATE[$token_id]}"
  condition_id="${TOKEN_CONDITION_ID[$token_id]:-}"
  market_slug="${TOKEN_MARKET_SLUG[$token_id]:-}"
  token_winner="${TOKEN_WINNER[$token_id]:-}"
  settlement_price="${TOKEN_SETTLEMENT_PRICE[$token_id]:-}"

  gross_pnl=""
  net_pnl=""
  if [[ "$settlement_state" == "resolved" ]]; then
    resolved_orders=$((resolved_orders + 1))
    notional="$(dec_mul "$filled_size" "$entry_price")"
    payout="0"
    if [[ "$token_winner" == "true" ]]; then
      payout="$filled_size"
    fi
    gross_pnl="$(dec_sub "$payout" "$notional")"
    net_pnl="$(dec_sub "$gross_pnl" "$fee")"
    gross_pnl_resolved="$(dec_add "$gross_pnl_resolved" "$gross_pnl")"
    fee_resolved="$(dec_add "$fee_resolved" "$fee")"
    net_pnl_resolved="$(dec_add "$net_pnl_resolved" "$net_pnl")"
  elif [[ "$settlement_state" == "pending" ]]; then
    pending_orders=$((pending_orders + 1))
    token_winner=""
    settlement_price=""
    pending_notional="$(dec_add "$pending_notional" "$(dec_mul "$filled_size" "$entry_price")")"
  else
    lookup_error_orders=$((lookup_error_orders + 1))
    token_winner=""
    settlement_price=""
  fi

  printf '%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\n' \
    "${RUN_ID:-*}" \
    "$strategy_id" \
    "$local_opp_candidate" \
    "$opp_stored_event_id" \
    "$source_event_id" \
    "$order_id" \
    "$execution_event_id" \
    "$execution_stored_event_id" \
    "$execution_status" \
    "$token_id" \
    "$condition_id" \
    "$market_slug" \
    "$entry_price" \
    "$filled_size" \
    "$fee" \
    "$settlement_state" \
    "$token_winner" \
    "$settlement_price" \
    "$gross_pnl" \
    "$net_pnl" >> "$detail_file"
done < "$exec_file"

echo "settlement reconciliation report"
echo "==============================="
echo "input: $INPUT_PATH"
if [[ -n "$RUN_ID" ]]; then
  echo "run_id filter: $RUN_ID"
fi
if [[ -n "$STRATEGY_ID" ]]; then
  echo "strategy_id filter: $STRATEGY_ID"
fi
echo "request_timeout_sec: $REQUEST_TIMEOUT_SEC"
if [[ -n "$FEE_BPS_OVERRIDE" ]]; then
  echo "fee_bps_override: $FEE_BPS_OVERRIDE"
fi
echo
echo "terminal_orders=$terminal_orders"
echo "orders_with_fill=$orders_with_fill"
echo "orders_skipped_no_opportunity=$orders_skipped_no_opportunity"
echo "resolved_orders=$resolved_orders"
echo "pending_orders=$pending_orders"
echo "lookup_error_orders=$lookup_error_orders"
echo
echo "gross_pnl_resolved=$gross_pnl_resolved"
echo "fee_resolved=$fee_resolved"
echo "net_pnl_resolved=$net_pnl_resolved"
echo "pending_notional=$pending_notional"
echo
cp "$detail_file" "$DETAILS_OUTPUT"
echo "details_tsv=$DETAILS_OUTPUT"

if [[ -n "$JSON_OUTPUT" ]]; then
  details_json="$(jq -R -s '
    split("\n")
    | map(select(length > 0) | split("\t")) as $rows
    | if ($rows | length) == 0 then
        []
      else
        ($rows[0]) as $header
        | ($rows[1:] | map(
            . as $row
            | reduce range(0; $header | length) as $i ({}; . + { ($header[$i]): ($row[$i] // "") })
          ))
      end
  ' "$detail_file")"

  jq -n \
    --arg input "$INPUT_PATH" \
    --arg run_id "$RUN_ID" \
    --arg strategy_id "$STRATEGY_ID" \
    --arg request_timeout_sec "$REQUEST_TIMEOUT_SEC" \
    --arg fee_bps_override "$FEE_BPS_OVERRIDE" \
    --arg terminal_orders "$terminal_orders" \
    --arg orders_with_fill "$orders_with_fill" \
    --arg orders_skipped_no_opportunity "$orders_skipped_no_opportunity" \
    --arg resolved_orders "$resolved_orders" \
    --arg pending_orders "$pending_orders" \
    --arg lookup_error_orders "$lookup_error_orders" \
    --arg gross_pnl_resolved "$gross_pnl_resolved" \
    --arg fee_resolved "$fee_resolved" \
    --arg net_pnl_resolved "$net_pnl_resolved" \
    --arg pending_notional "$pending_notional" \
    --arg generated_at_utc "$(date -u +"%Y-%m-%dT%H:%M:%SZ")" \
    --argjson details "$details_json" '
    {
      input: $input,
      run_id_filter: $run_id,
      strategy_id_filter: $strategy_id,
      request_timeout_sec: ($request_timeout_sec | tonumber),
      fee_bps_override: (if $fee_bps_override == "" then null else ($fee_bps_override | tonumber) end),
      generated_at_utc: $generated_at_utc,
      summary: {
        terminal_orders: ($terminal_orders | tonumber),
        orders_with_fill: ($orders_with_fill | tonumber),
        orders_skipped_no_opportunity: ($orders_skipped_no_opportunity | tonumber),
        resolved_orders: ($resolved_orders | tonumber),
        pending_orders: ($pending_orders | tonumber),
        lookup_error_orders: ($lookup_error_orders | tonumber),
        gross_pnl_resolved: $gross_pnl_resolved,
        fee_resolved: $fee_resolved,
        net_pnl_resolved: $net_pnl_resolved,
        pending_notional: $pending_notional
      },
      details: $details
    }
  ' > "$JSON_OUTPUT"
  echo "json_output=$JSON_OUTPUT"
fi
