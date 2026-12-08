#!/usr/bin/env bash
# 无 Docker 环境下的宿主机原生演练（本仓库在无 docker 的沙箱中即用它完成实测）。
# 会用 uv 在 /tmp 下建独立虚拟环境安装 FastAPI/uvicorn，启动同一个 app，
# 再运行 scripts/selfcheck.py 做全流程断言。
#
# 环境变量:
#   VENV_DIR       Python 虚拟环境路径（默认 /tmp/inspect-drill-venv）
#   PORT           服务端口（默认 8000）
#   FIFO_DIR       FIFO 所在目录（默认 /tmp/inspect-fifo-drill）
#   APP_MODE       初始策略（默认 busy，复现缺陷）
#   STRACE=1       让 uvicorn 在本地 strace 下启动，产出全程 trace 并分段对照
#   STRACE_BIN     strace 可执行文件（可指向带 LD_LIBRARY_PATH 的包装器）
set -uo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"

VENV_DIR="${VENV_DIR:-/tmp/inspect-drill-venv}"
PORT="${PORT:-8000}"
FIFO_DIR="${FIFO_DIR:-/tmp/inspect-fifo-drill}"
FIFO_PATH="${FIFO_DIR}/inspect.fifo"
BASE="http://127.0.0.1:${PORT}"
ART="$ROOT/artifacts"
mkdir -p "$FIFO_DIR" "$ART"

PY_VENV="$VENV_DIR/bin/python"
UV_BIN="${UV_BIN:-$(command -v uv || echo /home/node/.local/bin/uv)}"

echo "== [1/4] 准备 Python 虚拟环境 ($VENV_DIR) =="
if [ ! -x "$PY_VENV" ]; then
  "$UV_BIN" venv "$VENV_DIR"
fi
if ! "$PY_VENV" -c "import fastapi, uvicorn" >/dev/null 2>&1; then
  "$UV_BIN" pip install --python "$PY_VENV" -r "$ROOT/requirements.txt"
fi
"$PY_VENV" -c "import fastapi, uvicorn; print('fastapi', fastapi.__version__, '| uvicorn', uvicorn.__version__)"

# 清掉旧 FIFO，由应用启动时 ensure_fifo 重建
rm -f "$FIFO_PATH"

echo "== [2/4] 启动 FastAPI（FIFO=$FIFO_PATH MODE=${APP_MODE:-busy} STRACE=${STRACE:-0}） =="
export FIFO_PATH APP_MODE="${APP_MODE:-busy}"
TRACE_ARGS=()
if [ "${STRACE:-0}" = "1" ]; then
  STRACE_BIN="${STRACE_BIN:-strace}"
  TRACE_LOG="$ART/strace-host-full.log"
  rm -f "$TRACE_LOG"
  "$STRACE_BIN" -f -tt -e trace=read,openat,close -o "$TRACE_LOG" \
    "$PY_VENV" -m uvicorn app.main:app --host 127.0.0.1 --port "$PORT" \
    > "$ART/server.log" 2>&1 &
  SRV_PID=$!
  echo "  server(strace) pid=$SRV_PID trace=$TRACE_LOG"
else
  "$PY_VENV" -m uvicorn app.main:app --host 127.0.0.1 --port "$PORT" \
    > "$ART/server.log" 2>&1 &
  SRV_PID=$!
  echo "  server pid=$SRV_PID log=$ART/server.log"
fi

cleanup() {
  echo "== 清理服务进程 =="
  kill -INT "$SRV_PID" 2>/dev/null || true
  sleep 1
  kill "$SRV_PID" 2>/dev/null || true
  pkill -P "$SRV_PID" 2>/dev/null || true
  pkill -f "uvicorn app.main:app" 2>/dev/null || true
}
trap cleanup EXIT INT TERM

echo "== [3/4] 等待健康检查 =="
for i in $(seq 1 60); do
  if curl -fsS --noproxy '*' "$BASE/healthz" >/dev/null 2>&1; then
    curl -fsS --noproxy '*' "$BASE/healthz"; echo
    break
  fi
  sleep 0.5
  [ "$i" = 60 ] && { echo "服务启动失败，server.log 末尾："; tail -40 "$ART/server.log"; exit 1; }
done

echo "== [4/4] 运行端到端自测 =="
set +e
python3 "$ROOT/scripts/selfcheck.py" \
  --server "$BASE" \
  --fifo "$FIFO_PATH" \
  --runner subprocess \
  --report "$ART/selfcheck-report-host.json" \
  2>&1 | tee "$ART/selfcheck-host.console.log"
SELF_RC=${PIPESTATUS[0]}
set -e

if [ "${STRACE:-0}" = "1" ] && [ -s "$ART/strace-host-full.log" ]; then
  echo "== strace 分段对照 =="
  python3 "$ROOT/scripts/analyze_trace.py" segment "$ART/strace-host-full.log" \
    --timeline "$ART/timeline.jsonl" \
    --fifo "$FIFO_PATH" \
    --json-out "$ART/strace-host-segments.json" \
    2>&1 | tee "$ART/strace-host-segments.txt" || true
fi

echo "自测退出码: $SELF_RC（报告 $ART/selfcheck-report-host.json）"
exit "$SELF_RC"
