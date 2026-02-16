#!/usr/bin/env bash
# @Input 依赖: [cargo, crates/app, data 目录]
# @Output 提供: [MVP 运行时健康信号 smoke 校验结果]
# @Pos 【身份】 AB-005 本地 smoke 校验脚本。
#      【权力】 自动运行 mock 流程并校验关键 lifecycle/heartbeat/执行事件。
#      【约束】 仅校验本地 paper trading MVP，不包含真实交易与私有 API。

set -euo pipefail

usage() {
  cat <<'EOF'
Usage:
  scripts/verify-mvp-smoke.sh [options]

Options:
  --max-events <N>              Number of events to process (default: 40)
  --event-delay-ms <MS>         Mock message delay (default: 20)
  --heartbeat-interval-ms <MS>  Heartbeat interval (default: 200)
  --output <PATH>               Event jsonl output path (default: data/smoke_events.jsonl)
  --log-path <PATH>             Captured runtime log path (default: data/verify/mvp_smoke.log)
  --rust-log <LEVEL>            RUST_LOG level (default: info)
  -h, --help                    Show this message
EOF
}

MAX_EVENTS=40
EVENT_DELAY_MS=20
HEARTBEAT_INTERVAL_MS=200
OUTPUT_PATH="data/smoke_events.jsonl"
LOG_PATH="data/verify/mvp_smoke.log"
RUST_LOG_LEVEL="info"

while [[ $# -gt 0 ]]; do
  case "$1" in
    --max-events)
      MAX_EVENTS="${2:-}"
      shift 2
      ;;
    --event-delay-ms)
      EVENT_DELAY_MS="${2:-}"
      shift 2
      ;;
    --heartbeat-interval-ms)
      HEARTBEAT_INTERVAL_MS="${2:-}"
      shift 2
      ;;
    --output)
      OUTPUT_PATH="${2:-}"
      shift 2
      ;;
    --log-path)
      LOG_PATH="${2:-}"
      shift 2
      ;;
    --rust-log)
      RUST_LOG_LEVEL="${2:-}"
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

mkdir -p "$(dirname "$OUTPUT_PATH")" "$(dirname "$LOG_PATH")"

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

ensure_directory_index "$(dirname "$LOG_PATH")"

rm -f "$OUTPUT_PATH" "$LOG_PATH"

echo "[smoke] running app pipeline..."
RUST_LOG="$RUST_LOG_LEVEL" cargo run -p app -- \
  --run-mode debug-replay \
  --source mock \
  --max-events "$MAX_EVENTS" \
  --event-delay-ms "$EVENT_DELAY_MS" \
  --heartbeat-interval-ms "$HEARTBEAT_INTERVAL_MS" \
  --emit-business-logs \
  --min-edge-bps -10000 \
  --strategies book_edge_v1 \
  --output "$OUTPUT_PATH" \
  >"$LOG_PATH" 2>&1

check_event() {
  local event_name="$1"
  if ! rg -q "\"event_name\":\"${event_name}\"" "$LOG_PATH"; then
    echo "FAIL: missing lifecycle event in logs: $event_name" >&2
    echo "See log: $LOG_PATH" >&2
    exit 1
  fi
}

echo "[smoke] validating lifecycle events..."
check_event "process_started"
check_event "process_heartbeat"
check_event "opportunity_emitted"
if ! rg -q "\"event_name\":\"paper_order_(submitted|updated)\"" "$LOG_PATH"; then
  echo "FAIL: missing execution lifecycle events in logs (paper_order_submitted/updated)" >&2
  echo "See log: $LOG_PATH" >&2
  exit 1
fi
check_event "process_terminating"

if [[ ! -s "$OUTPUT_PATH" ]]; then
  echo "FAIL: output file is empty: $OUTPUT_PATH" >&2
  exit 1
fi

if ! rg -q "\"event_type\":\"execution\"" "$OUTPUT_PATH"; then
  echo "FAIL: no execution events persisted in $OUTPUT_PATH" >&2
  exit 1
fi

LOG_LINES="$(wc -l < "$LOG_PATH" | tr -d ' ')"
EVENT_LINES="$(wc -l < "$OUTPUT_PATH" | tr -d ' ')"

echo "PASS: MVP smoke check succeeded"
echo "  log_path=$LOG_PATH lines=$LOG_LINES"
echo "  output_path=$OUTPUT_PATH lines=$EVENT_LINES"
