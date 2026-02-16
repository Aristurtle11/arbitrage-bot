#!/usr/bin/env bash
# @Input 依赖: [docker 或 docker-compose, Dockerfile, docker-compose.yml]
# @Output 提供: [一键构建并启动 arbitrage-bot 容器]
# @Pos 【身份】 云端部署辅助脚本，封装 compose build + up 流程。
#      【权力】 自动识别 compose 命令形态并执行服务构建、启动与状态检查。
#      【约束】 仅负责部署当前仓库容器，不管理云主机初始化或密钥注入。

set -euo pipefail

usage() {
  cat <<'EOF'
Usage:
  scripts/deploy-docker.sh [options]

Options:
  --service <NAME>    Compose service name (default: arbitrage-bot)
  --no-cache          Build image without cache
  --logs              Follow service logs after startup
  -h, --help          Show this message
EOF
}

SERVICE_NAME="arbitrage-bot"
NO_CACHE=0
FOLLOW_LOGS=0

while [[ $# -gt 0 ]]; do
  case "$1" in
    --service)
      SERVICE_NAME="${2:-}"
      shift 2
      ;;
    --no-cache)
      NO_CACHE=1
      shift
      ;;
    --logs)
      FOLLOW_LOGS=1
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
mkdir -p data

resolve_compose_command() {
  if command -v docker >/dev/null 2>&1 && docker compose version >/dev/null 2>&1; then
    if docker info >/dev/null 2>&1; then
      echo "docker compose"
      return
    fi
    if command -v sudo >/dev/null 2>&1 && sudo -n docker info >/dev/null 2>&1; then
      echo "sudo docker compose"
      return
    fi
    echo "docker compose"
    return
  fi

  if command -v docker-compose >/dev/null 2>&1; then
    if docker info >/dev/null 2>&1; then
      echo "docker-compose"
      return
    fi
    if command -v sudo >/dev/null 2>&1 && sudo -n docker info >/dev/null 2>&1; then
      echo "sudo docker-compose"
      return
    fi
    echo "docker-compose"
    return
  fi

  echo "missing docker compose command (docker compose or docker-compose)" >&2
  exit 1
}

COMPOSE_CMD_RAW="$(resolve_compose_command)"
read -r -a COMPOSE_CMD <<< "$COMPOSE_CMD_RAW"

BUILD_CMD=("${COMPOSE_CMD[@]}" build)
if [[ "$NO_CACHE" -eq 1 ]]; then
  BUILD_CMD+=(--no-cache)
fi
BUILD_CMD+=("$SERVICE_NAME")

echo "[deploy] build: ${BUILD_CMD[*]}"
"${BUILD_CMD[@]}"

UP_CMD=("${COMPOSE_CMD[@]}" up -d --no-build "$SERVICE_NAME")
echo "[deploy] up: ${UP_CMD[*]}"
"${UP_CMD[@]}"

PS_CMD=("${COMPOSE_CMD[@]}" ps "$SERVICE_NAME")
echo "[deploy] ps: ${PS_CMD[*]}"
"${PS_CMD[@]}"

if [[ "$FOLLOW_LOGS" -eq 1 ]]; then
  LOG_CMD=("${COMPOSE_CMD[@]}" logs -f --tail 100 "$SERVICE_NAME")
  echo "[deploy] logs: ${LOG_CMD[*]}"
  "${LOG_CMD[@]}"
fi

