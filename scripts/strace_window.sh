#!/usr/bin/env bash
# 在 Docker Compose 的 app 容器内，对 PID 1（uvicorn）做一个 N 秒 strace 窗口。
# 产物通过 ./artifacts 绑定挂载直接落到宿主 artifacts/。
#
# 用法: scripts/strace_window.sh <label> <seconds> [out-host-path]
# 例:   scripts/strace_window.sh before-busy 5
set -euo pipefail

LABEL=${1:?usage: strace_window.sh <label> <seconds>}
SECS=${2:?missing seconds}
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
OUT_HOST=${3:-"$ROOT/artifacts/strace-${LABEL}.trace"}
OUT_CONT="/artifacts/strace-${LABEL}.trace"

mkdir -p "$(dirname "$OUT_HOST")"
cd "$ROOT"

echo "[strace-window] label=${LABEL} seconds=${SECS} -> ${OUT_HOST}"
# timeout 发 SIGINT 让 strace 干净 detach；timeout 自身可能返回 124，忽略。
docker compose exec -T app \
  timeout -s INT "$SECS" strace -f -tt \
  -e trace=read,openat,close \
  -o "$OUT_CONT" -p 1 || true

if [ ! -s "$OUT_HOST" ]; then
  docker compose cp "app:${OUT_CONT}" "$OUT_HOST" 2>/dev/null || true
fi
if [ -s "$OUT_HOST" ]; then
  echo "[strace-window] captured $(wc -c < "$OUT_HOST") bytes"
else
  echo "[strace-window] WARNING: no trace output at $OUT_HOST" >&2
fi
