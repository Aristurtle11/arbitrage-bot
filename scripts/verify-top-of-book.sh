#!/usr/bin/env bash
# @Input 依赖: [node, jq, awk, 官方 Polymarket WS/REST 公共接口]
# @Output 提供: [WS-vs-REST 买一卖一同窗对照报告与 PASS/FAIL 判定]
# @Pos 【身份】 数据正确性校验脚本，用于抽样验证 top-of-book 语义一致性。
#      【权力】 直接采集官方 WS 与 REST，并按时间窗比较 best_bid/best_ask。
#      【约束】 仅验证公开市场数据，不涉及私钥、私有接口和真实下单。

set -euo pipefail

usage() {
  cat <<'EOF'
Usage:
  scripts/verify-top-of-book.sh --token-id <TOKEN_ID> [options]

Required:
  --token-id <TOKEN_ID>         Polymarket outcome token id

Options:
  --duration-sec <N>            Sample duration seconds (default: 20)
  --rest-sample-ms <N>          REST sample interval ms (default: 1000)
  --max-ws-age-ms <N>           Max allowed age of latest WS top-of-book (default: 1500)
  --price-tolerance <V>         Max allowed |WS-REST| price diff (default: 0.002)
  --min-match-ratio <R>         Min matched/eligible ratio for PASS (default: 0.60)
  --min-eligible-samples <N>    Min eligible sample count for PASS (default: 5)
  --artifacts-dir <DIR>         Output directory (default: data/verify)
  -h, --help                    Show this message

PASS rules:
  1) eligible_samples >= min-eligible-samples
  2) match_ratio = matched/eligible >= min-match-ratio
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
REST_SAMPLE_MS=1000
MAX_WS_AGE_MS=1500
PRICE_TOLERANCE="0.002"
MIN_MATCH_RATIO="0.60"
MIN_ELIGIBLE_SAMPLES=5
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
    --rest-sample-ms)
      REST_SAMPLE_MS="${2:-}"
      shift 2
      ;;
    --max-ws-age-ms)
      MAX_WS_AGE_MS="${2:-}"
      shift 2
      ;;
    --price-tolerance)
      PRICE_TOLERANCE="${2:-}"
      shift 2
      ;;
    --min-match-ratio)
      MIN_MATCH_RATIO="${2:-}"
      shift 2
      ;;
    --min-eligible-samples)
      MIN_ELIGIBLE_SAMPLES="${2:-}"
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

for cmd in node jq awk date mkdir wc; do
  require_cmd "$cmd"
done

ROOT_DIR="$(git rev-parse --show-toplevel 2>/dev/null || pwd)"
cd "$ROOT_DIR"

mkdir -p "$ARTIFACTS_ROOT"
STAMP="$(date +%Y%m%d_%H%M%S)"
RUN_DIR="${ARTIFACTS_ROOT}/top_${STAMP}_${TOKEN_ID:0:12}"
mkdir -p "$RUN_DIR"

SAMPLES_OUT="$RUN_DIR/samples.jsonl"
REPORT="$RUN_DIR/report.txt"

echo "[1/2] collecting WS/REST samples..."
node - "$TOKEN_ID" "$DURATION_SEC" "$REST_SAMPLE_MS" "$MAX_WS_AGE_MS" "$PRICE_TOLERANCE" "$SAMPLES_OUT" <<'NODE'
const fs = require("fs");

const [tokenId, durationSecRaw, sampleMsRaw, maxWsAgeRaw, toleranceRaw, outPath] = process.argv.slice(2);
const durationMs = Number(durationSecRaw) * 1000;
const sampleMs = Number(sampleMsRaw);
const maxWsAgeMs = Number(maxWsAgeRaw);
const tolerance = Number(toleranceRaw);

function numOrNull(v) {
  const n = Number(v);
  return Number.isFinite(n) ? n : null;
}

function bestBidFromBids(bids) {
  if (!Array.isArray(bids) || bids.length === 0) return null;
  let best = null;
  for (const lvl of bids) {
    const p = numOrNull(lvl?.price);
    if (p == null) continue;
    if (best == null || p > best) best = p;
  }
  return best;
}

function bestAskFromAsks(asks) {
  if (!Array.isArray(asks) || asks.length === 0) return null;
  let best = null;
  for (const lvl of asks) {
    const p = numOrNull(lvl?.price);
    if (p == null) continue;
    if (best == null || p < best) best = p;
  }
  return best;
}

function append(row) {
  fs.appendFileSync(outPath, JSON.stringify(row) + "\n");
}

let latestWs = null;
const ws = new WebSocket("wss://ws-subscriptions-clob.polymarket.com/ws/market");

function updateWsBest(bestBid, bestAsk, eventTsRaw) {
  if (bestBid == null && bestAsk == null) return;
  const now = Date.now();
  const eventTs = Number(eventTsRaw);
  latestWs = {
    best_bid: bestBid,
    best_ask: bestAsk,
    ts_event_ms: Number.isFinite(eventTs) ? eventTs : now,
    ts_ingest_ms: now,
  };
}

ws.onopen = () => {
  ws.send(JSON.stringify({ type: "market", assets_ids: [tokenId] }));
};

ws.onmessage = (ev) => {
  let parsed;
  try {
    parsed = JSON.parse(String(ev.data));
  } catch {
    return;
  }

  const items = Array.isArray(parsed) ? parsed : [parsed];
  for (const item of items) {
    if (!item) continue;

    if (Array.isArray(item.price_changes)) {
      for (const change of item.price_changes) {
        if (!change || change.asset_id !== tokenId) continue;
        const bid = numOrNull(change.best_bid);
        const ask = numOrNull(change.best_ask);
        updateWsBest(bid, ask, item.timestamp);
      }
      continue;
    }

    const asset = item.asset_id || item.market;
    if (asset !== tokenId) continue;

    const bid = bestBidFromBids(item.bids);
    const ask = bestAskFromAsks(item.asks);
    updateWsBest(bid, ask, item.timestamp);
  }
};

async function sampleRestOnce() {
  const sampledAt = Date.now();
  try {
    const response = await fetch(`https://clob.polymarket.com/book?token_id=${tokenId}`);
    if (!response.ok) {
      append({
        sampled_at_ms: sampledAt,
        rest_error: `status_${response.status}`,
        eligible: false,
        matched: false,
      });
      return;
    }

    const body = await response.json();
    const restBestBid = bestBidFromBids(body.bids);
    const restBestAsk = bestAskFromAsks(body.asks);

    const wsAgeMs = latestWs == null ? null : sampledAt - latestWs.ts_ingest_ms;
    const eligible =
      latestWs != null &&
      restBestBid != null &&
      restBestAsk != null &&
      wsAgeMs != null &&
      wsAgeMs <= maxWsAgeMs;

    const bidDiff = eligible ? Math.abs(latestWs.best_bid - restBestBid) : null;
    const askDiff = eligible ? Math.abs(latestWs.best_ask - restBestAsk) : null;
    const matched = eligible && bidDiff <= tolerance && askDiff <= tolerance;

    append({
      sampled_at_ms: sampledAt,
      eligible,
      matched,
      ws_age_ms: wsAgeMs,
      ws_best_bid: latestWs?.best_bid ?? null,
      ws_best_ask: latestWs?.best_ask ?? null,
      rest_best_bid: restBestBid,
      rest_best_ask: restBestAsk,
      bid_diff: bidDiff,
      ask_diff: askDiff,
      tolerance,
    });
  } catch (err) {
    append({
      sampled_at_ms: sampledAt,
      rest_error: String(err),
      eligible: false,
      matched: false,
    });
  }
}

const timer = setInterval(() => {
  sampleRestOnce().catch(() => {});
}, sampleMs);

setTimeout(async () => {
  clearInterval(timer);
  await sampleRestOnce().catch(() => {});
  try { ws.close(); } catch {}
}, durationMs);

setTimeout(() => process.exit(0), durationMs + 2000);
NODE

if [[ ! -s "$SAMPLES_OUT" ]]; then
  echo "FAIL: no samples written: $SAMPLES_OUT" | tee "$REPORT"
  exit 2
fi

echo "[2/2] evaluating sampled parity..."

TOTAL_SAMPLES="$(jq -s 'length' "$SAMPLES_OUT")"
ELIGIBLE_SAMPLES="$(jq -s '[.[] | select(.eligible == true)] | length' "$SAMPLES_OUT")"
MATCHED_SAMPLES="$(jq -s '[.[] | select(.matched == true)] | length' "$SAMPLES_OUT")"
REST_ERRORS="$(jq -s '[.[] | select(.rest_error != null)] | length' "$SAMPLES_OUT")"

MATCH_RATIO="$(ratio "$MATCHED_SAMPLES" "$ELIGIBLE_SAMPLES")"

STATUS="PASS"
REASONS=()
if [[ "$ELIGIBLE_SAMPLES" -lt "$MIN_ELIGIBLE_SAMPLES" ]]; then
  STATUS="FAIL"
  REASONS+=("eligible samples ${ELIGIBLE_SAMPLES} < min-eligible-samples ${MIN_ELIGIBLE_SAMPLES}")
fi
if ! ge "$MATCH_RATIO" "$MIN_MATCH_RATIO"; then
  STATUS="FAIL"
  REASONS+=("match ratio ${MATCH_RATIO} < min-match-ratio ${MIN_MATCH_RATIO}")
fi

{
  echo "verify_status=$STATUS"
  echo "token_id=$TOKEN_ID"
  echo "duration_sec=$DURATION_SEC"
  echo "rest_sample_ms=$REST_SAMPLE_MS"
  echo "max_ws_age_ms=$MAX_WS_AGE_MS"
  echo "price_tolerance=$PRICE_TOLERANCE"
  echo "artifacts_dir=$RUN_DIR"
  echo "counts.total_samples=$TOTAL_SAMPLES"
  echo "counts.eligible_samples=$ELIGIBLE_SAMPLES"
  echo "counts.matched_samples=$MATCHED_SAMPLES"
  echo "counts.rest_errors=$REST_ERRORS"
  echo "ratio.match=$MATCH_RATIO"
  if [[ "${#REASONS[@]}" -gt 0 ]]; then
    echo "reasons:"
    for reason in "${REASONS[@]}"; do
      echo "- $reason"
    done
  fi
} | tee "$REPORT"

if [[ "$STATUS" != "PASS" ]]; then
  exit 2
fi

echo "PASS: sampled WS-vs-REST top-of-book parity is within thresholds."
echo "report: $REPORT"
