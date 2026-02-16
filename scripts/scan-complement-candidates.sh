#!/usr/bin/env bash
# @Input 依赖: [Gamma markets API, Polymarket CLOB /book, curl, jq, awk, sort, xargs]
# @Output 提供: [互补套利候选列表（edge_bps / implied_cost / slug / token ids）]
# @Pos 【身份】 真实行情候选扫描脚本，用于 PS-5 阶段快速选择可验证 market。
#      【权力】 批量抓取活跃市场并计算 YES/NO 双腿 implied cost，按 edge 排序输出。
#      【约束】 仅消费公开接口，不下单、不改动交易主链路，结果用于候选筛选而非收益承诺。

set -euo pipefail

usage() {
  cat <<'EOF'
Usage:
  scripts/scan-complement-candidates.sh [options]

Options:
  --market-limit <N>       Gamma API fetch size (default: 500)
  --top-volume <N>         Scan top N markets by 24h volume (default: 120)
  --max-workers <N>        Parallel workers for /book requests (default: 16)
  --http-timeout-sec <N>   Per-request timeout in seconds (default: 2)
  --min-edge-bps <N>       Keep rows where edge_bps >= N (default: -100000)
  --max-results <N>        Max printed rows (default: 30)
  --output <PATH>          Optional TSV output path
  -h, --help               Show this message
EOF
}

MARKET_LIMIT=500
TOP_VOLUME=120
MAX_WORKERS=16
HTTP_TIMEOUT_SEC=2
MIN_EDGE_BPS=-100000
MAX_RESULTS=30
OUTPUT_PATH=""

while [[ $# -gt 0 ]]; do
  case "$1" in
    --market-limit)
      MARKET_LIMIT="${2:-}"
      shift 2
      ;;
    --top-volume)
      TOP_VOLUME="${2:-}"
      shift 2
      ;;
    --max-workers)
      MAX_WORKERS="${2:-}"
      shift 2
      ;;
    --http-timeout-sec)
      HTTP_TIMEOUT_SEC="${2:-}"
      shift 2
      ;;
    --min-edge-bps)
      MIN_EDGE_BPS="${2:-}"
      shift 2
      ;;
    --max-results)
      MAX_RESULTS="${2:-}"
      shift 2
      ;;
    --output)
      OUTPUT_PATH="${2:-}"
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

for cmd in curl jq awk sort xargs mktemp; do
  if ! command -v "$cmd" >/dev/null 2>&1; then
    echo "missing required command: $cmd" >&2
    exit 1
  fi
done

if [[ "$TOP_VOLUME" -le 0 || "$MARKET_LIMIT" -le 0 || "$MAX_WORKERS" -le 0 || "$MAX_RESULTS" -le 0 ]]; then
  echo "market-limit/top-volume/max-workers/max-results must be > 0" >&2
  exit 1
fi

if [[ "$HTTP_TIMEOUT_SEC" -le 0 ]]; then
  echo "http-timeout-sec must be > 0" >&2
  exit 1
fi

ROOT_DIR="$(git rev-parse --show-toplevel 2>/dev/null || pwd)"
cd "$ROOT_DIR"

TMP_CANDIDATES="$(mktemp)"
TMP_RESULTS="$(mktemp)"
TMP_FINAL="$(mktemp)"

cleanup() {
  rm -f "$TMP_CANDIDATES" "$TMP_RESULTS" "$TMP_FINAL"
}
trap cleanup EXIT

GAMMA_TIMEOUT_SEC=$((HTTP_TIMEOUT_SEC * 3))
curl -m "$GAMMA_TIMEOUT_SEC" -s "https://gamma-api.polymarket.com/markets?active=true&closed=false&limit=${MARKET_LIMIT}" \
  | jq -r '.[] | (.clobTokenIds | fromjson? // []) as $ids
      | select(($ids | length) >= 2)
      | select((.slug // "") != "")
      | [(.volume24hr // 0), .slug, $ids[0], $ids[1]]
      | @tsv' \
  | sort -t $'\t' -k1,1nr \
  | awk -v n="$TOP_VOLUME" 'NR <= n' > "$TMP_CANDIDATES"

if [[ ! -s "$TMP_CANDIDATES" ]]; then
  echo "no candidate markets returned from gamma api" >&2
  exit 1
fi

export SCAN_TIMEOUT_SEC="$HTTP_TIMEOUT_SEC"
cat "$TMP_CANDIDATES" \
  | tr '\t' ' ' \
  | xargs -n 4 -P "$MAX_WORKERS" bash -lc '
      volume="$1"
      slug="$2"
      token_a="$3"
      token_b="$4"
      timeout_sec="${SCAN_TIMEOUT_SEC:-2}"

      ask_a=$(curl -m "$timeout_sec" -s "https://clob.polymarket.com/book?token_id=${token_a}" \
        | jq -r "[(.asks[]?.price | tonumber)] | min // empty" 2>/dev/null || true)
      ask_b=$(curl -m "$timeout_sec" -s "https://clob.polymarket.com/book?token_id=${token_b}" \
        | jq -r "[(.asks[]?.price | tonumber)] | min // empty" 2>/dev/null || true)

      if [[ -n "$ask_a" && -n "$ask_b" ]]; then
        implied=$(awk -v a="$ask_a" -v b="$ask_b" "BEGIN { printf \"%.6f\", a+b }")
        edge_bps=$(awk -v s="$implied" "BEGIN { printf \"%d\", (1.0-s)*10000 }")
        printf "%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\n" "$edge_bps" "$implied" "$volume" "$slug" "$ask_a" "$ask_b" "$token_a" "$token_b"
      fi
    ' _ >> "$TMP_RESULTS"

if [[ ! -s "$TMP_RESULTS" ]]; then
  echo "no /book snapshots parsed successfully; try lowering --max-workers or raising --http-timeout-sec" >&2
  exit 1
fi

sort -t $'\t' -k1,1nr -k2,2n "$TMP_RESULTS" \
  | awk -F $'\t' -v min_edge="$MIN_EDGE_BPS" '$1 >= min_edge' \
  | awk -v n="$MAX_RESULTS" 'NR <= n' > "$TMP_FINAL"

echo -e "edge_bps\timplied_cost\tvolume24h\tslug\task_leg_a\task_leg_b\ttoken_leg_a\ttoken_leg_b"
if [[ -s "$TMP_FINAL" ]]; then
  cat "$TMP_FINAL"
else
  echo "(no rows matched current filters)"
fi

if [[ -n "$OUTPUT_PATH" ]]; then
  mkdir -p "$(dirname "$OUTPUT_PATH")"
  {
    echo -e "edge_bps\timplied_cost\tvolume24h\tslug\task_leg_a\task_leg_b\ttoken_leg_a\ttoken_leg_b"
    if [[ -s "$TMP_FINAL" ]]; then
      cat "$TMP_FINAL"
    fi
  } > "$OUTPUT_PATH"
  echo "tsv written: $OUTPUT_PATH"
fi
