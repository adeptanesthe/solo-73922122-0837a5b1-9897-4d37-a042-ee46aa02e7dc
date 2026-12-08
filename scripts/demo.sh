#!/usr/bin/env bash
# 一键 Docker Compose 演练：
#   构建并启动 app(FastAPI+FIFO 桥) / tool(样例发端镜像)
#   -> 两个 curl SSE 客户端留证（client-A.log / client-B.log）
#   -> 容器内运行 selfcheck.py：双 SSE 断言 + 拆行/断开/续报 + 热修/回退
#      + 容器内 strace 附着采集 before/after/rollback 三个窗口
#   -> 用 analyze_trace.py 输出空读对照摘要
#
# 用法:
#   ./scripts/demo.sh          # 启动 + 全流程自测（栈保留运行，便于浏览器看面板）
#   ./scripts/demo.sh logs     # 查看 app 日志
#   ./scripts/demo.sh down     # 停止并删除卷
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"
PORT="${APP_PORT:-8000}"
BASE="http://127.0.0.1:${PORT}"
DC="docker compose"

case "${1:-run}" in
  down)
    $DC down -v --remove-orphans
    echo "compose stack removed."
    exit 0
    ;;
  logs)
    $DC logs -f app
    exit 0
    ;;
  run|*)
    ;;
esac

command -v docker >/dev/null 2>&1 || { echo "未找到 docker，请先安装 Docker Engine + Compose 插件；或改用 scripts/demo_host.sh 本机演练。" >&2; exit 1; }

mkdir -p artifacts/sse

echo "== [1/5] 重置旧栈并构建启动 Compose 栈 =="
$DC down --remove-orphans >/dev/null 2>&1 || true
$DC up -d --build

echo "== [2/5] 等待 /healthz =="
for i in $(seq 1 90); do
  if curl -fsS --noproxy '*' "$BASE/healthz" >/dev/null 2>&1; then break; fi
  sleep 1
  [ "$i" = 90 ] && { echo "app 健康检查超时" >&2; $DC logs app --tail=80; exit 1; }
done
curl -fsS --noproxy '*' "$BASE/healthz"; echo

echo "== [3/5] 启动两个常驻 SSE 客户端（curl 留证） =="
curl -N -s --noproxy '*' "$BASE/sse?client=A-tap" > artifacts/sse/client-A.log 2>&1 &
TAP_A=$!
curl -N -s --noproxy '*' "$BASE/sse?client=B-tap" > artifacts/sse/client-B.log 2>&1 &
TAP_B=$!
cleanup_taps() { kill "$TAP_A" "$TAP_B" 2>/dev/null || true; }
trap cleanup_taps EXIT
sleep 1.5
echo "  SSE 日志: artifacts/sse/client-A.log, client-B.log"

echo "== [4/5] 容器内运行端到端自测（含 strace 窗口采集） =="
$DC exec -T app python /app/scripts/selfcheck.py \
  --server "http://127.0.0.1:8000" \
  --fifo /data/inspect.fifo \
  --runner subprocess \
  --strace-attach --strace-seconds 4 \
  --report /artifacts/selfcheck-report.json

echo "== [5/5] strace 空读对照分析（容器内 Python，产物经 /artifacts 挂载落到宿主） =="
for L in before-busy after-blocking rollback-busy; do
  if [ -s "artifacts/strace-${L}.trace" ]; then
    $DC exec -T app python /app/scripts/analyze_trace.py summary \
      "/artifacts/strace-${L}.trace" --fifo /data/inspect.fifo \
      --json-out "/artifacts/strace-${L}.json" \
      | tee "artifacts/strace-${L}.txt" || true
    echo
  else
    echo "  [warn] 缺少 artifacts/strace-${L}.trace（可稍后用 scripts/strace_window.sh 补采）"
  fi
done

cleanup_taps
trap - EXIT

cat <<EOF

============================================================
演练完成。
  浏览器双客户端面板: ${BASE}/
  自测报告(JSON):     artifacts/selfcheck-report.json
  SSE 原始留证:       artifacts/sse/client-A.log, client-B.log
  strace 窗口/摘要:   artifacts/strace-*.trace / .txt / .json
  服务日志:           ${DC} logs app
  再次手工发端示例:
    ${DC} run --rm -T tool round --count 5 --interval 0.3
    ${DC} run --rm -T tool split --gap 1.2
    ${DC} run --rm -T tool truncate
  热修/回退:
    curl -X POST ${BASE}/api/hotfix
    curl -X POST ${BASE}/api/rollback
  停止栈: ./scripts/demo.sh down
============================================================
EOF
