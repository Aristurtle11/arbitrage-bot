#!/usr/bin/env bash
# @Input 依赖: [target/debug/app, jq, node, timeout, 官方 Polymarket 公共 WS]
# @Output 提供: [同窗对照校验报告: app vs 官方直连 WS，PASS/FAIL 判定]
# @Pos 【身份】 运行时校验脚本，用于快速验证本程序行情采集是否与官网同步。
#      【权力】 可启动本地 app 与官方直连采集并进行 hash/字段级对比。
#      【约束】 仅验证公开行情链路，不涉及私钥、私有接口或真实下单。

set -euo pipefail

usage() {
  cat <<'EOF'
Usage:
  scripts/verify-ws-sync.sh --token-id <TOKEN_ID> [options]

Required:
  --token-id <TOKEN_ID>         Polymarket outcome token id

Options:
  --duration-sec <N>            Capture duration seconds (default: 20)
  --min-direct-coverage <R>     Min intersection/direct ratio for PASS (default: 0.80)
  --app-max-events <N>          App max-events during verify run (default: 100000)
  --rust-log <LEVEL>            App log level (default: warn)
  --artifacts-dir <DIR>         Output directory for verification artifacts (default: data/verify)
  -h, --help                    Show this message

PASS rules:
  1) Direct WS and app both capture ws-price-change events
  2) shared price-change hash count > 0
  3) direct coverage = shared/direct_unique >= min-direct-coverage
  4) at least one shared hash has matching fields:
     (best_bid, best_ask, price, size, side)
EOF
}

require_cmd() {
  local cmd="$1"
  if ! command -v "$cmd" >/dev/null 2>&1; then
    echo "missing required command: $cmd" >&2
    exit 1
  fi
}

ratio() {
  local numerator="$1"
  local denominator="$2"
  awk -v n="$numerator" -v d="$denominator" 'BEGIN {
    if (d == 0) {
      printf "0.0000"
    } else {
      printf "%.4f", n / d
    }
  }'
}

ge() {
  local lhs="$1"
  local rhs="$2"
  awk -v a="$lhs" -v b="$rhs" 'BEGIN { exit !(a + 0 >= b + 0) }'
}

TOKEN_ID=""
DURATION_SEC=20
MIN_DIRECT_COVERAGE="0.80"
APP_MAX_EVENTS=100000
RUST_LOG_LEVEL="warn"
ARTIFACTS_ROOT="data/verify"

while [[ $# -gt 0 ]]; do
  case "$1" in
    --token-id)
      TOKEN_ID="${2:-}"
      shift 2
      ;;
    --duration-sec)
      DURATION_SEC="${2:-}"
      shift 2
      ;;
    --min-direct-coverage)
      MIN_DIRECT_COVERAGE="${2:-}"
      shift 2
      ;;
    --app-max-events)
      APP_MAX_EVENTS="${2:-}"
      shift 2
      ;;
    --rust-log)
      RUST_LOG_LEVEL="${2:-}"
      shift 2
      ;;
    --artifacts-dir)
      ARTIFACTS_ROOT="${2:-}"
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

if [[ -z "$TOKEN_ID" ]]; then
  echo "--token-id is required" >&2
  usage
  exit 1
fi

if ! [[ "$DURATION_SEC" =~ ^[0-9]+$ ]] || [[ "$DURATION_SEC" -le 0 ]]; then
  echo "--duration-sec must be a positive integer" >&2
  exit 1
fi

for cmd in jq node cargo timeout awk sort comm wc date; do
  require_cmd "$cmd"
done

ROOT_DIR="$(git rev-parse --show-toplevel 2>/dev/null || pwd)"
cd "$ROOT_DIR"

mkdir -p "$ARTIFACTS_ROOT"
STAMP="$(date +%Y%m%d_%H%M%S)"
RUN_DIR="${ARTIFACTS_ROOT}/sync_${STAMP}_${TOKEN_ID:0:12}"
mkdir -p "$RUN_DIR"

APP_OUT="$RUN_DIR/app.jsonl"
DIRECT_OUT="$RUN_DIR/direct.jsonl"
APP_LOG="$RUN_DIR/app.log"
REPORT="$RUN_DIR/report.txt"

echo "[1/4] building app binary..."
cargo build -p app >/dev/null
APP_BIN="$ROOT_DIR/target/debug/app"

echo "[2/4] starting direct WS capture and app capture..."
node - "$TOKEN_ID" "$DIRECT_OUT" "$DURATION_SEC" <<'NODE' &
const fs = require("fs");
const [tokenId, outPath, durationRaw] = process.argv.slice(2);
const durationMs = Number(durationRaw) * 1000;
const ws = new WebSocket("wss://ws-subscriptions-clob.polymarket.com/ws/market");
const started = Date.now();

function append(obj) {
  fs.appendFileSync(outPath, JSON.stringify(obj) + "\n");
}

function toBestBid(bids) {
  if (!Array.isArray(bids) || bids.length === 0) return null;
  let best = null;
  for (const lvl of bids) {
    const p = Number(lvl?.price);
    if (!Number.isFinite(p)) continue;
    if (best === null || p > best) best = p;
  }
  return best === null ? null : String(best);
}

function toBestAsk(asks) {
  if (!Array.isArray(asks) || asks.length === 0) return null;
  let best = null;
  for (const lvl of asks) {
    const p = Number(lvl?.price);
    if (!Number.isFinite(p)) continue;
    if (best === null || p < best) best = p;
  }
  return best === null ? null : String(best);
}

function emitBook(item) {
  if (!item || item.asset_id !== tokenId) return;
  const bids = Array.isArray(item.bids) ? item.bids : [];
  const asks = Array.isArray(item.asks) ? item.asks : [];
  if (bids.length === 0 && asks.length === 0) return;

  append({
    kind: "book",
    hash: item.hash || "na",
    timestamp: item.timestamp == null ? null : String(item.timestamp),
    best_bid: toBestBid(bids),
    best_ask: toBestAsk(asks),
    bid_levels: bids.length,
    ask_levels: asks.length
  });
}

ws.onopen = () => {
  ws.send(JSON.stringify({ type: "market", assets_ids: [tokenId] }));
};

ws.onmessage = (ev) => {
  if (Date.now() - started > durationMs) return;
  let parsed;
  try {
    parsed = JSON.parse(String(ev.data));
  } catch {
    return;
  }

  if (Array.isArray(parsed)) {
    for (const item of parsed) emitBook(item);
    return;
  }

  if (parsed && Array.isArray(parsed.price_changes)) {
    for (const c of parsed.price_changes) {
      if (!c || c.asset_id !== tokenId) continue;
      append({
        kind: "price_change",
        hash: c.hash || "na",
        timestamp: parsed.timestamp == null ? null : String(parsed.timestamp),
        best_bid: c.best_bid ?? null,
        best_ask: c.best_ask ?? null,
        price: c.price ?? null,
        size: c.size ?? null,
        side: c.side ?? null
      });
    }
    return;
  }

  emitBook(parsed);
};

setTimeout(() => {
  try { ws.close(); } catch {}
}, durationMs + 500);
ws.onclose = () => process.exit(0);
setTimeout(() => process.exit(0), durationMs + 3000);
NODE
DIRECT_PID=$!

timeout "$((DURATION_SEC + 2))s" env RUST_LOG="$RUST_LOG_LEVEL" "$APP_BIN" \
  --source polymarket \
  --market-ids "$TOKEN_ID" \
  --max-events "$APP_MAX_EVENTS" \
  --output "$APP_OUT" >"$APP_LOG" 2>&1 || true

wait "$DIRECT_PID" || true

if [[ ! -s "$APP_OUT" ]]; then
  echo "FAIL: app output is empty: $APP_OUT" | tee "$REPORT"
  echo "app log: $APP_LOG"
  exit 2
fi

if [[ ! -s "$DIRECT_OUT" ]]; then
  echo "FAIL: direct capture is empty: $DIRECT_OUT" | tee "$REPORT"
  echo "app log: $APP_LOG"
  exit 2
fi

APP_RUN_ID="$(jq -r '.run_id' "$APP_OUT" | tail -n 1)"
if [[ -z "$APP_RUN_ID" || "$APP_RUN_ID" == "null" ]]; then
  echo "FAIL: cannot resolve app run_id from $APP_OUT" | tee "$REPORT"
  exit 2
fi

DIRECT_MIN_TS="$(jq -s '[.[] | .timestamp | tonumber?] | min // 0' "$DIRECT_OUT")"
DIRECT_MAX_TS="$(jq -s '[.[] | .timestamp | tonumber?] | max // 0' "$DIRECT_OUT")"
if [[ "$DIRECT_MAX_TS" == "0" ]]; then
  echo "FAIL: direct capture has no numeric timestamps" | tee "$REPORT"
  exit 2
fi

APP_CHANGE_HASHES="$RUN_DIR/app_change_hashes.txt"
DIRECT_CHANGE_HASHES="$RUN_DIR/direct_change_hashes.txt"
APP_BOOK_HASHES="$RUN_DIR/app_book_hashes.txt"
DIRECT_BOOK_HASHES="$RUN_DIR/direct_book_hashes.txt"

jq -r \
  --arg run "$APP_RUN_ID" \
  --argjson ts_min "$DIRECT_MIN_TS" \
  --argjson ts_max "$DIRECT_MAX_TS" \
  'select(
      .run_id == $run and
      .payload.source == "ws" and
      .payload.ts_event_ms >= $ts_min and
      .payload.ts_event_ms <= $ts_max and
      (.payload.event_id | startswith("ws-price-change:"))
    )
    | (.payload.event_id | split(":")[2])' \
  "$APP_OUT" | sort -u > "$APP_CHANGE_HASHES"

jq -r 'select(.kind == "price_change") | .hash' "$DIRECT_OUT" | sort -u > "$DIRECT_CHANGE_HASHES"

jq -r \
  --arg run "$APP_RUN_ID" \
  --argjson ts_min "$DIRECT_MIN_TS" \
  --argjson ts_max "$DIRECT_MAX_TS" \
  'select(
      .run_id == $run and
      .payload.source == "ws" and
      .payload.ts_event_ms >= $ts_min and
      .payload.ts_event_ms <= $ts_max and
      (.payload.event_id | startswith("ws-book:"))
    )
    | (.payload.event_id | split(":")[2])' \
  "$APP_OUT" | sort -u > "$APP_BOOK_HASHES"

jq -r 'select(.kind == "book") | .hash' "$DIRECT_OUT" | sort -u > "$DIRECT_BOOK_HASHES"

APP_CHANGE_UNIQUE="$(wc -l < "$APP_CHANGE_HASHES" | tr -d ' ')"
DIRECT_CHANGE_UNIQUE="$(wc -l < "$DIRECT_CHANGE_HASHES" | tr -d ' ')"
APP_BOOK_UNIQUE="$(wc -l < "$APP_BOOK_HASHES" | tr -d ' ')"
DIRECT_BOOK_UNIQUE="$(wc -l < "$DIRECT_BOOK_HASHES" | tr -d ' ')"

CHANGE_INTERSECTION="$(comm -12 "$APP_CHANGE_HASHES" "$DIRECT_CHANGE_HASHES" | wc -l | tr -d ' ')"
BOOK_INTERSECTION="$(comm -12 "$APP_BOOK_HASHES" "$DIRECT_BOOK_HASHES" | wc -l | tr -d ' ')"

DIRECT_COVERAGE="$(ratio "$CHANGE_INTERSECTION" "$DIRECT_CHANGE_UNIQUE")"
APP_COVERAGE="$(ratio "$CHANGE_INTERSECTION" "$APP_CHANGE_UNIQUE")"

SAMPLE_HASH="$(comm -12 "$APP_CHANGE_HASHES" "$DIRECT_CHANGE_HASHES" | head -n 1)"
SAMPLE_FIELDS_MATCH="no"

if [[ -n "$SAMPLE_HASH" ]]; then
  APP_SAMPLE="$(jq -r \
    --arg run "$APP_RUN_ID" \
    --arg h "$SAMPLE_HASH" \
    'select(
        .run_id == $run and
        .payload.source == "ws" and
        ((.payload.event_id | split(":")[2]) == $h)
      )
      | [
          (.payload.best_bid // ""),
          (.payload.best_ask // ""),
          (.payload.last_trade // ""),
          (.payload.bid_size // .payload.ask_size // ""),
          (if .payload.bid_size != null then "BUY" elif .payload.ask_size != null then "SELL" else "" end)
        ]
      | @tsv' "$APP_OUT" | head -n 1)"

  DIRECT_SAMPLE="$(jq -r \
    --arg h "$SAMPLE_HASH" \
    'select(.kind == "price_change" and .hash == $h)
      | [(.best_bid // ""), (.best_ask // ""), (.price // ""), (.size // ""), ((.side // "") | ascii_upcase)]
      | @tsv' "$DIRECT_OUT" | head -n 1)"

  if [[ -n "$APP_SAMPLE" && -n "$DIRECT_SAMPLE" && "$APP_SAMPLE" == "$DIRECT_SAMPLE" ]]; then
    SAMPLE_FIELDS_MATCH="yes"
  fi
fi

STATUS="PASS"
REASONS=()

if [[ "$DIRECT_CHANGE_UNIQUE" -eq 0 ]]; then
  STATUS="FAIL"
  REASONS+=("direct capture has zero unique price_change hashes")
fi
if [[ "$APP_CHANGE_UNIQUE" -eq 0 ]]; then
  STATUS="FAIL"
  REASONS+=("app capture has zero unique ws-price-change hashes in direct timestamp window")
fi
if [[ "$CHANGE_INTERSECTION" -eq 0 ]]; then
  STATUS="FAIL"
  REASONS+=("no shared price_change hashes between app and direct capture")
fi
if ! ge "$DIRECT_COVERAGE" "$MIN_DIRECT_COVERAGE"; then
  STATUS="FAIL"
  REASONS+=("direct coverage ${DIRECT_COVERAGE} < min-direct-coverage ${MIN_DIRECT_COVERAGE}")
fi
if [[ "$SAMPLE_FIELDS_MATCH" != "yes" ]]; then
  STATUS="FAIL"
  REASONS+=("no shared hash with fully matched fields (best_bid/best_ask/price/size/side)")
fi

{
  echo "verify_status=$STATUS"
  echo "token_id=$TOKEN_ID"
  echo "duration_sec=$DURATION_SEC"
  echo "app_run_id=$APP_RUN_ID"
  echo "artifacts_dir=$RUN_DIR"
  echo "direct_ts_window=[${DIRECT_MIN_TS},${DIRECT_MAX_TS}]"
  echo "counts.app.ws_price_change_unique=$APP_CHANGE_UNIQUE"
  echo "counts.direct.price_change_unique=$DIRECT_CHANGE_UNIQUE"
  echo "counts.shared.price_change_hashes=$CHANGE_INTERSECTION"
  echo "coverage.direct=$DIRECT_COVERAGE"
  echo "coverage.app=$APP_COVERAGE"
  echo "counts.app.ws_book_unique=$APP_BOOK_UNIQUE"
  echo "counts.direct.book_unique=$DIRECT_BOOK_UNIQUE"
  echo "counts.shared.book_hashes=$BOOK_INTERSECTION"
  echo "sample.shared_hash=${SAMPLE_HASH:-none}"
  echo "sample.fields_match=$SAMPLE_FIELDS_MATCH"
  if [[ "${#REASONS[@]}" -gt 0 ]]; then
    echo "reasons:"
    for reason in "${REASONS[@]}"; do
      echo "- $reason"
    done
  fi
} | tee "$REPORT"

if [[ "$STATUS" != "PASS" ]]; then
  echo "app log: $APP_LOG"
  exit 2
fi

echo "PASS: app feed is consistent with direct official WS capture."
echo "report: $REPORT"
