#!/usr/bin/env bash
# @Input 依赖: [crates/app/src/*.rs, git（可选 staged 文件模式）]
# @Output 提供: [Rust App 边界守卫检查结果]
# @Pos 【身份】 App 边界守卫脚本，防止非主链路能力渗入交易主程序。
#      【权力】 扫描 app 入口代码中的禁止依赖/模式并阻断违规提交。
#      【约束】 仅做静态检查，不修改任何代码或文档。

set -euo pipefail

usage() {
  cat <<'EOF'
Usage:
  scripts/check-app-boundary.sh [options]

Options:
  --staged-only         Check only staged app source files
  -h, --help            Show this message
EOF
}

STAGED_ONLY=false

while [[ $# -gt 0 ]]; do
  case "$1" in
    --staged-only)
      STAGED_ONLY=true
      shift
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

if [[ "$STAGED_ONLY" == "true" ]]; then
  mapfile -t files < <(git diff --cached --name-only --diff-filter=ACMR | rg '^crates/app/src/.*\.rs$' || true)
else
  mapfile -t files < <(find crates/app/src -type f -name '*.rs' | sort || true)
fi

if [[ ${#files[@]} -eq 0 ]]; then
  echo "app boundary check: no target files"
  exit 0
fi

declare -a checks=(
  'prometheus'
  'metrics_exporter'
  'opentelemetry'
  'tracing_opentelemetry'
  'datadog'
  'cloudwatch'
  'statsd'
  'influxdb'
  'grafana'
  'alertmanager'
  'actix_web'
  'warp::'
  'axum::'
  'hyper::Server'
)

errors=0

for file in "${files[@]}"; do
  for pattern in "${checks[@]}"; do
    if rg -n --fixed-strings "$pattern" "$file" >/dev/null; then
      echo "  ❌ app boundary violation: $file contains forbidden pattern '$pattern'"
      errors=$((errors + 1))
    fi
  done
done

if [[ "$errors" -gt 0 ]]; then
  echo "app boundary check failed with $errors issue(s)"
  exit 1
fi

echo "app boundary check passed"
