#!/usr/bin/env bash
# @Input 依赖: [.fractal-config, 所有目录 INDEX.md, 受控源文件, scripts/check-app-boundary.sh]
# @Output 提供: [分形系统全量健康审计报告]
# @Pos 【身份】 L4 审计层脚本，负责全仓库结构一致性检查。
#      【权力】 对 @Pos 缺失、INDEX 缺失、索引幽灵引用给出阻断级结果。
#      【约束】 只扫描与报告，不直接修改仓库内容。

set -euo pipefail

ROOT_DIR="$(git rev-parse --show-toplevel 2>/dev/null || pwd)"
cd "$ROOT_DIR"

CONFIG_FILE=".fractal-config"
if [[ -f "$CONFIG_FILE" ]]; then
  # shellcheck disable=SC1091
  source "$CONFIG_FILE"
fi

SOURCE_EXTENSIONS="${SOURCE_EXTENSIONS:-rs|sh}"
EXCLUDE_DIRS="${EXCLUDE_DIRS:-\\.git|target|\\.codex|node_modules|dist|vendor|__pycache__}"
INDEX_DEPTH="${INDEX_DEPTH:-2}"
ENABLE_AI_AUDIT="${ENABLE_AI_AUDIT:-false}"
AI_AUDIT_COMMAND="${AI_AUDIT_COMMAND:-codex exec}"

errors=0

is_excluded() {
  local path="$1"
  [[ "$path" =~ (^|/)(${EXCLUDE_DIRS})(/|$) ]]
}

echo "Fractal audit report"
echo "===================="

echo "1) @Pos coverage check"
mapfile -t source_files < <(
  find . -type f | sed "s#^\\./##" | grep -E "\\.(${SOURCE_EXTENSIONS})$" | \
    grep -Ev "(^|/)(${EXCLUDE_DIRS})(/|$)" || true
)

for file in "${source_files[@]}"; do
  if [[ -f "$file" ]] && ! grep -q "@Pos" "$file"; then
    echo "  ❌ missing @Pos: $file"
    errors=$((errors + 1))
  fi
done
if [[ ${#source_files[@]} -eq 0 ]]; then
  echo "  ℹ️ no matching source files found for extensions: $SOURCE_EXTENSIONS"
fi

echo "2) INDEX.md coverage check"
mapfile -t dirs < <(find . -maxdepth "$INDEX_DEPTH" -type d | sed "s#^\\./##")

for dir in "${dirs[@]}"; do
  if [[ -z "$dir" ]]; then
    dir="."
  fi

  if is_excluded "$dir"; then
    continue
  fi

  if [[ "$dir" == "." ]]; then
    index_file="INDEX.md"
  else
    index_file="$dir/INDEX.md"
  fi

  if [[ ! -f "$index_file" ]]; then
    echo "  ❌ missing INDEX.md: $index_file"
    errors=$((errors + 1))
  fi
done

echo "3) Ghost reference check in INDEX.md"
mapfile -t index_files < <(
  find . -type f -name "INDEX.md" | sed "s#^\\./##" | grep -Ev "(^|/)(${EXCLUDE_DIRS})(/|$)" || true
)

for index in "${index_files[@]}"; do
  dir="$(dirname "$index")"

  mapfile -t refs < <(
    grep -oE "\\[[^]]+\\]\\(([^)]+)\\)" "$index" | sed -E "s/.*\\(([^)]+)\\).*/\\1/" || true
  )

  for ref in "${refs[@]}"; do
    ref="${ref%%#*}"
    if [[ -z "$ref" ]]; then
      continue
    fi
    if [[ "$ref" =~ ^https?:// ]]; then
      continue
    fi

    if [[ "$dir" == "." ]]; then
      target="$ref"
    else
      target="$dir/$ref"
    fi

    target="${target#./}"
    if [[ ! -e "$target" ]]; then
      echo "  ❌ ghost reference: $index -> $ref"
      errors=$((errors + 1))
    fi
  done
done

echo "4) App boundary guard"
if ! scripts/check-app-boundary.sh; then
  errors=$((errors + 1))
fi

if [[ "$ENABLE_AI_AUDIT" == "true" ]]; then
  echo "5) Optional AI semantic audit"
  files_for_audit=("${source_files[@]}" "${index_files[@]}")
  if [[ ${#files_for_audit[@]} -gt 0 ]]; then
    read -r -a ai_cmd <<< "$AI_AUDIT_COMMAND"
    cmd_bin="${ai_cmd[0]}"

    if ! command -v "$cmd_bin" >/dev/null 2>&1; then
      echo "  ❌ AI audit command not found: $cmd_bin"
      errors=$((errors + 1))
    else
      audit_list="$(printf "%s " "${files_for_audit[@]}")"
      "${ai_cmd[@]}" "使用 fractal-doc-check 全量验证这些文件：$audit_list"
    fi
  fi
fi

echo "===================="
if [[ $errors -gt 0 ]]; then
  echo "Fractal audit failed with $errors issue(s)."
  exit 1
fi

echo "Fractal audit passed."
