# 产线换班 · Linux FIFO 空读热修演练（FastAPI + SSE + strace 对照 + Docker Compose）

产线换班时点检工具退出，值班台转发进程仍在对空 Linux FIFO 反复 `read()`（EOF 后紧循环空读，
打满一个 CPU 核）。本仓库用一个本地演练复现该缺陷，并给出**同进程热修 / 回退**、
**按行帧拼接（半行接完才推送）**、**发端关闭即结束本轮 + 残行截断丢弃**、
**两个 SSE 客户端常驻、每条完整结果按序各收一次**的完整闭环，附 strace 前后对照与
Docker Compose 一键演示。

> 实测环境与结果见 [`artifacts/MEASURED_RESULTS.md`](artifacts/MEASURED_RESULTS.md)；
> 自动化自测报告见 [`artifacts/selfcheck-report-host.json`](artifacts/selfcheck-report-host.json)
> （34 项断言全部 PASS），原始 SSE 帧见 [`artifacts/sse/`](artifacts/sse/)。

---

## 1. 问题模型与根因

FIFO 读端以阻塞式 `O_RDONLY` 打开后，当所有写端关闭，`os.read(fd, n)` 立即返回 `b""`
（FIFO/管道 EOF）。缺陷循环把“0 字节”当成“暂时没数据”立刻重读，于是在两轮发端之间的空档里
形成无限紧循环：

```
strace -f -e trace=read -p <uvicorn-pid>   # 缺陷基线（busy）
read(5, "", 65536) = 0 <0.000001>
read(5, "", 65536) = 0 <0.000001>
... 每秒数十万次，全部是 FIFO 空读
```

本机 Python 探针实测该循环速率约 **26.7 万次/秒**；FastAPI 桥接进程应用计数器实测
**约 40 万次/秒**（见实测报告）。

热修策略：读到 EOF 就关闭 fd，下一轮用阻塞式 `os.open(O_RDONLY)` 重新打开 FIFO——
该调用在内核里驻车，直到下一个发端打开写端。空档期间读线程停在 `openat`/`read` 等待，
**零空读、零 CPU 空转**；下一发端写全一行后毫秒级可见（实测端到端 **0.3 ms**，远小于 1 秒）。

两种策略在**同一个 uvicorn 进程、同一条读线程**内通过一个可原子切换的模式位切换，
SSE 连接不断、订阅者无感知；可随时回退到 busy 基线并再次观察到空读风暴恢复。

## 2. 架构与数据流

```
样例点检工具(独立进程)                FastAPI 进程（同进程热修）
tool/sample_tool.py                 ┌──────────────────────────────────────────────┐
  round/split/truncate/oneline      │ FifoBridge 读线程（单线程拥有 fd+帧缓冲）      │
        │  写 CHECK,<编号>,<结果>\n │  ├─ busy     : read()=0 -> 立刻重读（缺陷）   │
        ▼                            │  └─ blocking : EOF -> close -> 阻塞重开驻车  │
   Linux FIFO  /data/inspect.fifo ──▶│ LineFramer : 按 \n 切行；半行留缓冲          │
                                     │ 轮次状态机 : round_start/line/truncated/end  │
                                     └───────────────┬──────────────────────────────┘
                                                     │ EventHub（线程安全 seq + 队列扇出）
                        ┌────────────────────────────┼────────────────────────────┐
                        ▼                            ▼                            ▼
              SSE 客户端 A（curl/浏览器）   SSE 客户端 B（curl/浏览器）     浏览器双面板 /
              GET /sse?client=A            GET /sse?client=B              /（原生 JS EventSource）

  控制面（同进程热修/回退）：POST /api/hotfix | /api/rollback | /api/strategy
  观测面：GET /api/state（策略、空读计数与速率、轮次/行数/截断、订阅者、读线程状态）
        GET /api/events（最近事件）、GET /healthz
```

关键保证：

- **帧拼接与策略解耦**：`LineFramer` 缓冲不属于任何等待策略，切换策略时半行继续累积，
  到 `\n` 才产出一条完整记录（有专门单测 `test_switch_strategy_while_half_line_buffered`）。
- **轮次 = 一个发端世代**：首个完整行开启 `round_start`；EOF 时若有无换行残段，先发
  `truncated`（含残文与字节数）并丢弃，再发 `round_end`（含 `lines`、`truncated`、`duration_ms`）。
- **恰好一次、按序**：所有 `line` 事件由唯一读线程按发布顺序进入 `EventHub`，每个订阅端一个
  无界队列；事件带全局单调 `seq` 与 SSE `id`。自测断言 A/B 各自收到的 10 条记录与期望序列
  完全一致、无重复、`seq` 单调，且全程只有一个 `hello`（连接未重建）。
- **热修/回退是进程内操作**：不重启 uvicorn、不断 SSE；切换本身广播 `strategy` 事件到所有订阅端。

## 3. 目录结构

```
app/
  main.py              FastAPI 路由：/、/healthz、/api/state、/api/events、
                       /api/strategy、/api/hotfix、/api/rollback、/sse（SSE + 15s 心跳）
  fifo_bridge.py       FIFO 读线程、busy/blocking 双策略、LineFramer、轮次/截断状态机、统计
  hub.py               线程安全 SSE 事件中心（asyncio 队列扇出 + 单调 seq + 历史缓冲）
  static/index.html    浏览器双客户端面板（A/B 事件流、热修/回退按钮、空读速率、演练命令）
tool/
  sample_tool.py       样例发端 CLI：round / split / truncate / oneline（仅标准库）
scripts/
  selfcheck.py         端到端自测（双 SSE 客户端 + 全流程编排 + 断言 + 延迟测量 + 可选 strace 窗口）
  analyze_trace.py     strace 日志分析：summary（单窗口）/ segment（按 timeline 分段对照）
  strace_window.sh     在 compose 的 app 容器内对 PID 1 采 N 秒 strace 窗口
  demo.sh              Docker Compose 一键演示（起栈 + curl 双客户端 + 容器内自测 + strace 分析）
  demo_host.sh         无 Docker 时的宿主机原生演练（uv 建 venv + 起服务 + 自测；STRACE=1 可全程 strace）
  raw_sse_demo.sh      用两个 curl 常驻 SSE 客户端跑可见场景并落原始帧日志
tests/                 15 个 unittest：帧拼包、协议解析、Hub 扇出、真实 FIFO 全流程/切换半行、trace 解析
Dockerfile             python:3.12-slim + strace + curl；PID 1 即 uvicorn；healthcheck
docker-compose.yml     app（SYS_PTRACE + seccomp=unconfined、fifo 卷、artifacts 绑定挂载）
                       + tool（profile=tool 的一次性发端服务，共享 fifo 卷）
requirements.txt       fastapi 0.115.6 / uvicorn 0.34.0 / pydantic 2.10.4
Makefile               install / test / host / strace-host / demo / down
artifacts/             实测报告、日志、原始 SSE 帧、（compose 运行后生成）strace 窗口
```

## 4. 快速开始（Docker Compose，主推路径）

前置：Docker Engine + Compose 插件；Linux（FIFO 与 strace 语义）。

```bash
# 一键：构建启动 -> 两个 curl SSE 留证 -> 容器内 selfcheck 全量断言
#       -> 容器内 strace 采集 before/after/rollback 三个窗口 -> 输出空读对照摘要
./scripts/demo.sh

# 打开浏览器看双客户端面板与热修/回退按钮：
#   http://localhost:8000/
```

`demo.sh` 会在 `artifacts/` 下生成：

- `selfcheck-report.json` —— 34 项断言与测量值（容器内路径 `/artifacts/...`，绑定挂载到宿主）；
- `sse/client-A.log`、`sse/client-B.log` —— 两个 curl 订阅端的**原始 SSE 帧**；
- `strace-before-busy.trace/.txt/.json` —— 切换前 busy 空档窗口；
- `strace-after-blocking.trace/.txt/.json` —— 热修后 blocking 驻车窗口；
- `strace-rollback-busy.trace/.txt/.json` —— 回退后忙读恢复窗口；
- `timeline.jsonl` —— 各阶段时间戳，可供 `analyze_trace.py segment` 分段。

手工分步演练（另开终端）：

```bash
docker compose up -d --build                 # 默认 APP_MODE=busy 复现缺陷
docker compose logs -f app                    # 看轮次/切换日志

# 两个 SSE 客户端（可再开浏览器 / 面板）
curl -N http://localhost:8000/sse?client=A
curl -N http://localhost:8000/sse?client=B

# 样例工具（每次 docker compose run 都是一个新的发端进程 = 新一轮）
docker compose run --rm -T tool round --count 4 --interval 0.2   # 逐行完整一轮
docker compose run --rm -T tool split --gap 1.2                 # 拆行：半行 1.2s 后补齐
docker compose run --rm -T tool truncate                         # 2 完整行 + 无换行残行后断开
docker compose run --rm -T tool oneline INS-NEXT-01 OK          # 续报单行（延迟探针）

# 同进程热修 / 回退
curl -X POST http://localhost:8000/api/hotfix
curl -X POST http://localhost:8000/api/rollback

# strace 对照（也可用脚本；容器已带 strace 与 SYS_PTRACE）
scripts/strace_window.sh before-busy 5
curl -X POST http://localhost:8000/api/hotfix
scripts/strace_window.sh after-blocking 5
python3 scripts/analyze_trace.py summary artifacts/strace-before-busy.trace --fifo /data/inspect.fifo
python3 scripts/analyze_trace.py summary artifacts/strace-after-blocking.trace --fifo /data/inspect.fifo

./scripts/demo.sh down                        # 停栈；加 -v 删卷
```

Compose 为 app 授予 `CAP_SYS_PTRACE` 与 `seccomp:unconfined`，并在镜像内安装 strace，
因此容器内可直接 `strace -f -p 1` 附着 PID 1（uvicorn）跟踪读线程。

## 5. 无 Docker 的本机演练（本仓库实测路径）

```bash
make test                 # 15 个标准库 unittest（无需 fastapi）
make host                 # 用 uv 在 /tmp 建 venv 装依赖，起服务并跑 selfcheck（全绿）
# 如需在普通 Linux 主机上产出全程 strace 分段对照（strace 作为 uvicorn 父进程，允许 ptrace）：
make strace-host          # = STRACE=1 STRACE_BIN=strace bash scripts/demo_host.sh
# 产物：artifacts/selfcheck-report-host.json、strace-host-full.log、
#       strace-host-segments.txt/json（按 timeline 切出三段空读计数）
```

也可以手工起服务：

```bash
python -m venv .venv && . .venv/bin/activate && pip install -r requirements.txt
export FIFO_PATH=/tmp/inspect-fifo-drill/inspect.fifo APP_MODE=busy
uvicorn app.main:app --host 127.0.0.1 --port 8000
# 另一终端：
python3 scripts/selfcheck.py --server http://127.0.0.1:8000 \
    --fifo /tmp/inspect-fifo-drill/inspect.fifo
```

## 6. SSE 事件与 HTTP API

SSE 帧（`event:` + `data:` JSON，带 `id: <seq>`，15s 一条 `: keepalive` 心跳）：

| event | 字段要点 | 时机 |
|---|---|---|
| `hello` | `client, mode, fifo_path` | 连接建立 |
| `round_start` | `round` | 一轮首个**完整行**被帧出 |
| `line` | `round, index, id, result, valid, raw` | 每条完整点检结果（按序、各端一次） |
| `truncated` | `round, partial, bytes` | EOF 时存在无换行残行：上报并丢弃 |
| `round_end` | `round, lines, truncated, duration_ms` | 发端关闭、本轮结束 |
| `strategy` | `mode, previous, empty_reads_busy, switches` | 热修/回退切换后广播 |

API：`GET /healthz`；`GET /api/state`（全部计数与 `wait_state`：
`busy-spin / busy-opening / blocking-open / blocking-read`）；`GET /api/events?limit=`；
`POST /api/strategy {"mode":"busy"|"blocking"}`；`POST /api/hotfix`；`POST /api/rollback`。
交互式文档：`/docs`。浏览器面板 `/` 提供 A/B 双事件流、状态 chips、空读速率与切换按钮。

样例工具协议：FIFO 文本行 `CHECK,<点检编号>,<OK|NG|WARN>[,备注]`，UTF-8、`\n` 结尾
（容忍 `\r\n`）。工具 stdout 的 `MARKER <name> <epoch>` 用于延迟对齐。

## 7. 自测覆盖与实测结论

- **单元/集成测试 15 个全部通过**（`artifacts/unit-tests.log`）：帧跨块/CRLF/残行、
  协议解析、Hub 扇出与跨线程顺序、真实 FIFO 上 busy→热修→拆行→截断→回退全流程、
  **切换策略时半行未接完不推送**、trace 分析器解析。
- **端到端自测 34 项断言全部 PASS**（最终代码、全新端口/FIFO 复跑 rc=0，
  `artifacts/selfcheck-report-host.json`）：双 SSE 客户端、五轮场景、热修/回退、
  拆行仅一次、截断语义、续报门控、<1s 可见、A/B 序列与期望 10 条完全一致。
- **实测性能对照**（本机、无 strace 附着时的应用计数器）：

  | 阶段 | 指标 | 实测 |
  |---|---|---|
  | busy 基线空档 | FIFO `read()=0` 空读速率 | **≈ 403,514 次/秒**（4s 窗口，累计 185 万+） |
  | 热修 blocking 空档 | busy 空读计数器增量 | **0**；读线程 `wait_state=blocking-open` 驻车 |
  | 拆行 | 整行写入→两端 SSE `line.at` | **≈ 0.3 ms**（半行停留 1.0s 期间无推送） |
  | 续报单行 | `WRITE_TS`→两客户端最大可见延迟 | **0.3 ms**（要求 < 1000 ms） |
  | 回退 busy 后 | 空读速率恢复 | **≈ 401,083 次/秒** |

  原始 SSE 留证（`artifacts/sse/client-{A,B}-scenario.log`）：同一场景两端各收
  7 条 `line`、4 个 `round_end`、1 个 `truncated`、3 个 `strategy`，两份帧序列仅 hello
  的 client 标识/时间戳不同。

## 8. 余项与环境限制（如实说明）

1. **本构建沙箱无 Docker/Compose 守护进程、无 docker CLI，且 harness 对所有命令施加了
   seccomp 过滤（`Seccomp: 2`、进程 `CapEff: 0`），导致解压版 strace 无法完成 ptrace
   跟踪（strace 挂起；最小 ptrace 父—子探针行为异常）。** 因此 strace 原始日志未能在该沙箱内
   实跑产出；strace 对照能力已按要求实现并随 Compose 配置交付（镜像内安装 strace、
   `SYS_PTRACE` + `seccomp:unconfined`、`demo.sh`/`selfcheck --strace-attach`/
   `strace_window.sh`/`analyze_trace.py` 全链路），分析器已用真实 strace 格式夹具单测并
   在分段 CLI 上验证。在有 Docker 的目标机执行 `./scripts/demo.sh` 即生成三段真实 strace
   对照；在普通 Linux 主机执行 `make strace-host` 可走“strace 作为父进程”的本机对照。
   应用计数器测得的 ~40 万次/秒空读 vs 修复后 0 增量，与 strace 中 `read(fd,"",n)=0`
   风暴的语义完全对应；另用独立 FIFO 探针在无 strace 下实测忙读速率约 26.7 万次/秒。
2. 演练为**本地单节点**：FIFO 与 FastAPI 同机、工具为同机独立进程/容器；未涉及跨主机
   FIFO、鉴权、多副本与持久化。生产化时可把 FIFO 桥换成消息队列/事件总线，并为 SSE 加
   鉴权与 `Last-Event-ID` 回放（Hub 已保留 500 条历史，可扩展重连补发）。
3. 看板为原生 JS 单文件，无前端构建链；`/docs` 可用于接口调试。
4. 沙箱内多次演练遗留的孤儿 uvicorn/curl 进程受 harness 进程权限限制无法从 shell 回收
   （不影响仓库与 Compose 路径；目标环境 `./scripts/demo.sh down` 会正常清理容器）。
