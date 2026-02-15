#!/usr/bin/env bash
# @Input 依赖: [.fractal-config, INDEX.md, docs/INDEX.md, scripts/INDEX.md, scripts/check-app-boundary.sh]
# @Output 提供: [git commit 前的分形增量检查]
# @Pos 【身份】 L3 执行层脚本，负责提交前的结构纪律检查。
#      【权力】 对不符合分形规则的提交执行阻断。
#      【约束】 仅做检查不自动修复；失败时必须返回非零状态码。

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
ENABLE_AI_SEMANTIC_CHECK="${ENABLE_AI_SEMANTIC_CHECK:-false}"
AI_SEMANTIC_COMMAND="${AI_SEMANTIC_COMMAND:-codex exec}"

errors=0

is_excluded() {
  local path="$1"
  [[ "$path" =~ (^|/)(${EXCLUDE_DIRS})(/|$) ]]
}

mapfile -t staged_files < <(git diff --cached --name-only --diff-filter=ACMR)

if [[ ${#staged_files[@]} -eq 0 ]]; then
  echo "No staged files. Skip fractal checks."
  exit 0
fi

declare -A staged_set=()
for file in "${staged_files[@]}"; do
  staged_set["$file"]=1
done

echo "Fractal pre-commit checks"
echo "1) @Pos presence check"
for file in "${staged_files[@]}"; do
  if is_excluded "$file"; then
    continue
  fi

  if [[ "$file" =~ \.(${SOURCE_EXTENSIONS})$ ]]; then
    if [[ -f "$file" ]] && ! grep -q "@Pos" "$file"; then
      echo "  ❌ missing @Pos: $file"
      errors=$((errors + 1))
    fi
  fi
done

echo "2) INDEX.md sync check"
declare -A required_dirs=()
for file in "${staged_files[@]}"; do
  if is_excluded "$file"; then
    continue
  fi

  if [[ "$(basename "$file")" == "INDEX.md" ]]; then
    continue
  fi

  dir="$(dirname "$file")"
  required_dirs["$dir"]=1
done

for dir in "${!required_dirs[@]}"; do
  if [[ "$dir" == "." ]]; then
    index_file="INDEX.md"
  else
    index_file="$dir/INDEX.md"
  fi

  if [[ ! -f "$index_file" ]]; then
    echo "  ❌ missing directory index: $index_file"
    errors=$((errors + 1))
    continue
  fi

  if [[ -z "${staged_set[$index_file]+x}" ]]; then
    echo "  ❌ changed directory without staged index update: $index_file"
    errors=$((errors + 1))
  fi
done

echo "3) app boundary guard"
if ! scripts/check-app-boundary.sh --staged-only; then
  errors=$((errors + 1))
fi

if [[ "$ENABLE_AI_SEMANTIC_CHECK" == "true" ]]; then
  echo "4) optional AI semantic check"

  semantic_files=()
  for file in "${staged_files[@]}"; do
    if is_excluded "$file"; then
      continue
    fi
    semantic_files+=("$file")
  done

  if [[ ${#semantic_files[@]} -gt 0 ]]; then
    read -r -a ai_cmd <<< "$AI_SEMANTIC_COMMAND"
    cmd_bin="${ai_cmd[0]}"

    if ! command -v "$cmd_bin" >/dev/null 2>&1; then
      echo "  ❌ AI semantic command not found: $cmd_bin"
      errors=$((errors + 1))
    else
      file_list="$(printf "%s " "${semantic_files[@]}")"
      "${ai_cmd[@]}" "使用 fractal-doc-check 验证这些文件：$file_list"
    fi
  fi
fi

if [[ $errors -gt 0 ]]; then
  echo "Fractal pre-commit failed with $errors issue(s)."
  exit 1
fi

echo "Fractal pre-commit passed."
