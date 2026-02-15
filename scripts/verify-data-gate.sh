#!/usr/bin/env bash
# @Input 依赖: [scripts/verify-ws-sync.sh, scripts/verify-top-of-book.sh, 公开 Polymarket 接口]
# @Output 提供: [数据正确性闸门一键校验结果]
# @Pos 【身份】 数据质量门禁聚合脚本，顺序执行核心对照验证。
#      【权力】 串联 app-vs-WS 与 WS-vs-REST 两类检查，输出统一 PASS/FAIL。
#      【约束】 仅用于公开行情校验，不触发私有 API 和真实交易行为。

set -euo pipefail

usage() {
  cat <<'EOF'
Usage:
  scripts/verify-data-gate.sh --token-id <TOKEN_ID> [options]

Required:
  --token-id <TOKEN_ID>         Polymarket outcome token id

Options:
  --duration-sec <N>            Duration for each sub-check (default: 20)
  --artifacts-dir <DIR>         Parent directory for artifacts (default: data/verify)
  --rust-log <LEVEL>            Rust log level for app-vs-WS check (default: warn)
  -h, --help                    Show this message
EOF
}

TOKEN_ID=""
DURATION_SEC=20
ARTIFACTS_ROOT="data/verify"
RUST_LOG_LEVEL="warn"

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
    --artifacts-dir)
      ARTIFACTS_ROOT="${2:-}"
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

if [[ -z "$TOKEN_ID" ]]; then
  echo "--token-id is required" >&2
  usage
  exit 1
fi

ROOT_DIR="$(git rev-parse --show-toplevel 2>/dev/null || pwd)"
cd "$ROOT_DIR"

echo "[gate 1/2] app vs official ws sync verification..."
scripts/verify-ws-sync.sh \
  --token-id "$TOKEN_ID" \
  --duration-sec "$DURATION_SEC" \
  --rust-log "$RUST_LOG_LEVEL" \
  --artifacts-dir "$ARTIFACTS_ROOT/ws_sync"

echo "[gate 2/2] ws vs rest top-of-book parity verification..."
scripts/verify-top-of-book.sh \
  --token-id "$TOKEN_ID" \
  --duration-sec "$DURATION_SEC" \
  --artifacts-dir "$ARTIFACTS_ROOT/ws_rest"

echo "PASS: data correctness gate succeeded for token_id=$TOKEN_ID"
