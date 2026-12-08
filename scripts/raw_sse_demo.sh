#!/usr/bin/env bash
# 原始 SSE 留证演练（不依赖 selfcheck 的编程客户端）：
# 启动两个 curl -N 常驻订阅 A/B，按 忙读基线轮 -> 热修 -> 拆行 -> 断开残行
# -> 等 round_end -> 续报单行 的顺序驱动样例工具，原始 SSE 帧落盘 artifacts/sse/。
#
# 用法: scripts/raw_sse_demo.sh [BASE_URL] [FIFO_PATH]
set -uo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
BASE="${1:-http://127.0.0.1:8000}"
FIFO="${2:-${FIFO_PATH:-/tmp/inspect-fifo-drill/inspect.fifo}}"
OUT="$ROOT/artifacts/sse"
mkdir -p "$OUT"
PY="${PYTHON:-python3}"
TOOL="$ROOT/tool/sample_tool.py"

echo "[raw-sse] BASE=$BASE FIFO=$FIFO OUT=$OUT"

# 两个常驻 SSE 客户端
curl -N -s --noproxy '*' "$BASE/sse?client=A" > "$OUT/client-A.log" 2>&1 &
TAP_A=$!
curl -N -s --noproxy '*' "$BASE/sse?client=B" > "$OUT/client-B.log" 2>&1 &
TAP_B=$!
cleanup() { kill "$TAP_A" "$TAP_B" 2>/dev/null || true; }
trap cleanup EXIT INT TERM
sleep 1.5

wait_round_ends() {  # $1=log $2=期望 round_end 帧数 $3=超时秒
  local log=$1 n=$2 timeout=${3:-20} i=0
  while [ "$i" -lt "$timeout" ]; do
    local c
    c=$(grep -c '^event: round_end' "$log" 2>/dev/null || true)
    [ "${c:-0}" -ge "$n" ] && return 0
    sleep 0.2; i=$((i+1))
  done
  echo "[raw-sse] 等待 round_end #$n 超时（当前 $(grep -c '^event: round_end' "$log" 2>/dev/null || echo 0)）" >&2
  return 1
}

tool() { FIFO_PATH="$FIFO" "$PY" "$TOOL" "$@"; }

echo "[raw-sse] 0) 回退到 busy 基线"
curl -s --noproxy '*' -X POST "$BASE/api/rollback" >/dev/null
sleep 0.5

echo "[raw-sse] 1) busy 基线下完整一轮（3 行）"
tool round --count 3 --prefix DEMO-B1- --interval 0.2
wait_round_ends "$OUT/client-A.log" 1 20

echo "[raw-sse] 2) 空档忙读观察 2s（可配合 strace_window / /api/state 看空读速率）"
sleep 2

echo "[raw-sse] 3) 同进程热修 -> blocking"
curl -s --noproxy '*' -X POST "$BASE/api/hotfix" >/dev/null
sleep 0.8

echo "[raw-sse] 4) 拆行演示（两段间隔 1.0s）"
tool split --id DEMO-SPLIT-01 --gap 1.0
wait_round_ends "$OUT/client-A.log" 2 20

echo "[raw-sse] 5) 断开 + 残行截断"
tool truncate --id DEMO-TRUNC-01
wait_round_ends "$OUT/client-A.log" 3 20

echo "[raw-sse] 6) 已收到第 3 轮 round_end，再启动下一发端续报"
tool oneline DEMO-NEXT-01 OK
wait_round_ends "$OUT/client-A.log" 4 20
sleep 0.5

echo "[raw-sse] 7) 回退 busy"
curl -s --noproxy '*' -X POST "$BASE/api/rollback" >/dev/null
sleep 0.5

cleanup
trap - EXIT INT TERM
echo "[raw-sse] 完成：$OUT/client-A.log 与 client-B.log"
echo "  A 收到 line 帧数: $(grep -c '^event: line' "$OUT/client-A.log")"
echo "  B 收到 line 帧数: $(grep -c '^event: line' "$OUT/client-B.log")"
echo "  A truncated 帧数: $(grep -c '^event: truncated' "$OUT/client-A.log")"
