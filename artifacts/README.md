# 演练产物索引（artifacts/）

本目录存放本次在构建沙箱内**实际运行**产生的证据。`.gitignore` 默认忽略生成物，
但文件保留在工作区供核对。

| 文件 | 内容 | 产生方式 |
|---|---|---|
| `unit-tests.log` | 15 个 unittest 全部 OK 的完整日志 | `python3 -m unittest discover -s tests -v` |
| `selfcheck-report-host.json` | 最终代码的端到端自测报告：34 项检查全 PASS、测量值、时间线 | `scripts/demo_host.sh`（PORT=8020，FIFO=/tmp/fifo-drill-release） |
| `selfcheck-host.console.log` | selfcheck 的逐行 PASS/FAIL 控制台输出（tee） | 同上 |
| `final-e2e-run.log` | `demo_host.sh` 全流程输出（含环境准备、健康检查、测量汇总） | 最终复跑 |
| `server.log` | 最后一次本机演练的 uvicorn/桥接日志（轮次、策略切换、截断告警） | demo_host.sh 重定向 |
| `timeline.jsonl` | 自测阶段标记时间戳（供 `analyze_trace.py segment` 对齐） | selfcheck `--timeline` |
| `sse/client-A-scenario.log`、`client-B-scenario.log` | 裁剪后的**原始 SSE 帧**场景冻结版（各 7 line / 4 round_end / 1 truncated / 3 strategy） | `scripts/raw_sse_demo.sh` 对运行中的服务用两个 `curl -N` 抓取后裁剪 |
| `sse/host-capture-A.live.log`、`host-capture-B.live.log` | 同一次 curl 常驻订阅的完整原始日志（含演练后的 `: keepalive` 心跳；沙箱内残留 curl 仍会追加心跳，故改名留存） | `scripts/raw_sse_demo.sh` |

## Compose 路径运行后还会生成（本沙箱无 Docker，未在此处生成）

`strace-before-busy.trace/.txt/.json`、`strace-after-blocking.*`、
`strace-rollback-busy.*`、`selfcheck-report.json` —— 由 `./scripts/demo.sh` 在
Docker Compose 的 app 容器内执行 `selfcheck.py --strace-attach` 与
`scripts/analyze_trace.py` 产出，经 `./artifacts` 绑定挂载落到本目录。

详见 [`MEASURED_RESULTS.md`](MEASURED_RESULTS.md) 与仓库根目录 [`README.md`](../README.md)。
