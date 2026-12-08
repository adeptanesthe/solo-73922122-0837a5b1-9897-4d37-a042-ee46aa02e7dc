#!/usr/bin/env python3
"""产线换班 FIFO 空读演练 —— 端到端自测（仅用 Python 标准库）。

做什么：
  1. 打开两个持久 SSE 客户端 A/B（全程不断连）；
  2. 确保 busy 缺陷基线，驱动样例工具跑第 1 轮（完整行），采样忙读空转速率；
  3. 同进程热修到 blocking，空闲窗口采样 + 可选 strace 附着窗口；
  4. 拆行演示（半行缓冲，整行到齐才推送，只收一次）；
  5. 断开演示（残行 -> truncated 上报并丢弃 -> round_end）；
  6. 收到上一轮 round_end 后再启动下一发端（oneline），测“写全一行后 1 秒内可见”；
  7. 回退 busy，再跑一轮，确认忙读恢复；
  8. 汇总断言：A/B 每条完整结果按序各收一次、全局顺序与期望一致、无重复。

用法（宿主机直跑，需先启动 uvicorn，FIFO 路径与服务一致）：
  python3 scripts/selfcheck.py --server http://127.0.0.1:8000 \
      --fifo /tmp/fifo-drill/inspect.fifo
容器内（docker compose exec）：
  docker compose exec -T app python /app/scripts/selfcheck.py \
      --fifo /data/inspect.fifo --runner subprocess --strace-attach
"""

from __future__ import annotations

import argparse
import json
import os
import queue
import re
import subprocess
import sys
import threading
import time
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
TOOL_PATH = ROOT / "tool" / "sample_tool.py"

# 与本脚本驱动的工具调用严格一致的期望记录序列
EXPECTED_LINES = [
    ("INS-B1-001", "OK"),
    ("INS-B1-002", "NG"),
    ("INS-B1-003", "WARN"),
    ("INS-B1-004", "OK"),
    ("INS-SPLIT-01", "OK"),
    ("INS-TRUNC-01-OK1", "OK"),
    ("INS-TRUNC-01-OK2", "WARN"),
    ("INS-LAT-01", "OK"),
    ("INS-RB-001", "OK"),
    ("INS-RB-002", "NG"),
]


# --------------------------------------------------------------------------- HTTP / SSE
def no_proxy_opener():
    return urllib.request.build_opener(urllib.request.ProxyHandler({}))


def http_json(method: str, url: str, body: dict | None = None, timeout: float = 10.0):
    data = json.dumps(body).encode("utf-8") if body is not None else None
    headers = {"Content-Type": "application/json"} if data is not None else {}
    req = urllib.request.Request(url, data=data, method=method, headers=headers)
    with no_proxy_opener().open(req, timeout=timeout) as resp:
        return json.loads(resp.read().decode("utf-8"))


def wait_health(server: str, timeout: float = 40.0) -> dict:
    deadline = time.time() + timeout
    last = None
    while time.time() < deadline:
        try:
            last = http_json("GET", f"{server}/healthz", timeout=3)
            if last.get("ok"):
                return last
        except Exception as exc:  # 服务可能还在启动
            last = {"error": repr(exc)}
        time.sleep(0.5)
    raise RuntimeError(f"server not healthy at {server}: {last}")


class SSEClient:
    """最小 SSE 客户端：后台线程解析帧，事件全量保存在 ``events``。"""

    def __init__(self, server: str, client_id: str):
        self.client_id = client_id
        self.url = f"{server}/sse?client={client_id}"
        self.events: list[dict] = []
        self._q: queue.Queue[dict] = queue.Queue()
        self._stop = threading.Event()
        self._thread = threading.Thread(target=self._reader, name=f"sse-{client_id}", daemon=True)

    def start(self):
        self._thread.start()

    def _reader(self):
        req = urllib.request.Request(self.url, headers={"Accept": "text/event-stream"})
        try:
            resp = no_proxy_opener().open(req, timeout=30)
        except Exception as exc:
            ev = {"type": "__error__", "error": f"connect failed: {exc!r}"}
            self.events.append(ev)
            self._q.put(ev)
            return
        event: dict = {}
        try:
            for raw in resp:
                if self._stop.is_set():
                    break
                line = raw.decode("utf-8", "replace").rstrip("\r\n")
                if line == "":
                    if event:
                        self.events.append(event)
                        self._q.put(event)
                    event = {}
                    continue
                if line.startswith(":"):
                    continue
                if line.startswith("event:"):
                    event["type"] = line[6:].strip()
                elif line.startswith("data:"):
                    data = line[5:].strip()
                    try:
                        event.update(json.loads(data))
                    except json.JSONDecodeError:
                        event["_raw_data"] = data
                elif line.startswith("id:"):
                    event["sse_id"] = line[3:].strip()
        except Exception as exc:
            ev = {"type": "__error__", "error": f"stream error: {exc!r}"}
            self.events.append(ev)
            self._q.put(ev)

    def stop(self):
        self._stop.set()

    def lines(self) -> list[dict]:
        return [e for e in self.events if e.get("type") == "line"]


def wait_event(client: SSEClient, predicate, timeout: float, label: str) -> dict:
    deadline = time.time() + timeout
    seen = 0
    while time.time() < deadline:
        evs = client.events
        while seen < len(evs):
            ev = evs[seen]
            seen += 1
            if ev.get("type") == "__error__":
                raise AssertionError(f"SSE {client.client_id} error: {ev.get('error')}")
            if predicate(ev):
                return ev
        time.sleep(0.05)
    types = [e.get("type") for e in client.events[-15:]]
    raise AssertionError(f"[{client.client_id}] 等待事件超时: {label}; 最近事件={types}")


def wait_line(client: SSEClient, check_id: str, timeout: float = 20.0) -> dict:
    return wait_event(
        client,
        lambda e: e.get("type") == "line" and e.get("id") == check_id,
        timeout,
        f"line {check_id}",
    )


def wait_round_end(client: SSEClient, expected_round: int, timeout: float = 20.0) -> dict:
    """按服务端轮次号精确等待某一轮的 round_end（避免扫到上一轮的历史事件）。"""
    return wait_event(
        client,
        lambda e: e.get("type") == "round_end" and e.get("round") == expected_round,
        timeout,
        f"round_end round={expected_round}",
    )


# --------------------------------------------------------------------------- tool / strace
def run_tool(fifo: str, runner: str, tool_args: list[str], timeout: float = 45.0) -> subprocess.CompletedProcess:
    env = dict(os.environ)
    env["FIFO_PATH"] = fifo
    if runner == "subprocess":
        cmd = [sys.executable, str(TOOL_PATH), *tool_args]
        cwd = str(ROOT)
    elif runner == "compose-exec":
        cmd = ["docker", "compose", "exec", "-T", "app", "python", "/app/tool/sample_tool.py", *tool_args]
        cwd = str(ROOT)
    elif runner == "compose-run":
        cmd = ["docker", "compose", "run", "--rm", "-T", "tool", *tool_args]
        cwd = str(ROOT)
    else:
        raise ValueError(runner)
    return subprocess.run(cmd, cwd=cwd, env=env, capture_output=True, text=True, timeout=timeout)


def marker_ts(stdout: str, name: str) -> float | None:
    pat = re.compile(rf"^MARKER\s+{re.escape(name)}\b.*?(\d+\.\d+)\s*$", re.MULTILINE)
    m = pat.search(stdout)
    return float(m.group(1)) if m else None


def capture_strace_window(outdir: Path, label: str, seconds: float, enabled: bool) -> dict:
    if not enabled:
        return {"label": label, "skipped": True}
    out = outdir / f"strace-{label}.trace"
    cmd = [
        "timeout", "-s", "INT", str(seconds),
        "strace", "-f", "-tt",
        "-e", "trace=read,openat,close",
        "-o", str(out), "-p", "1",
    ]
    try:
        p = subprocess.run(cmd, capture_output=True, text=True, timeout=seconds + 15)
        size = out.stat().st_size if out.exists() else 0
        return {"label": label, "out": str(out), "rc": p.returncode, "bytes": size,
                "stderr_tail": (p.stderr or "")[-300:]}
    except Exception as exc:  # strace 不可用/无权限不应毁掉协议自测
        return {"label": label, "error": repr(exc)}


def idle_window(label: str, seconds: float, attach: bool, outdir: Path) -> dict:
    """占用一个固定长度的空闲观察窗：attach 模式由 strace 附着采集，否则纯等待。"""
    if attach:
        return capture_strace_window(outdir, label, seconds, True)
    time.sleep(seconds)
    return {"label": label, "skipped": True, "waited_s": seconds}


# --------------------------------------------------------------------------- report
class Report:
    def __init__(self):
        self.checks: list[dict] = []
        self.measurements: dict = {}
        self.timeline: list[dict] = []

    def check(self, name: str, ok: bool, detail: str = "") -> bool:
        self.checks.append({"name": name, "ok": bool(ok), "detail": detail})
        flag = "PASS" if ok else "FAIL"
        print(f"  [{flag}] {name}" + (f" — {detail}" if detail else ""), flush=True)
        return bool(ok)

    def mark(self, phase: str, path: Path | None = None):
        rec = {"t": time.time(), "phase": phase}
        self.timeline.append(rec)
        if path is not None:
            with path.open("a", encoding="utf-8") as f:
                f.write(json.dumps(rec, ensure_ascii=False) + "\n")

    def write(self, path: Path, extra: dict):
        ok_all = all(c["ok"] for c in self.checks)
        payload = {
            "generated_at": time.strftime("%Y-%m-%d %H:%M:%S"),
            "ok": ok_all,
            "checks": self.checks,
            "measurements": self.measurements,
            "timeline": self.timeline,
            **extra,
        }
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8")
        return ok_all


# --------------------------------------------------------------------------- main scenario
def main() -> int:
    ap = argparse.ArgumentParser(description="FIFO 换班演练端到端自测")
    ap.add_argument("--server", default="http://127.0.0.1:8000")
    ap.add_argument("--fifo", default=os.environ.get("FIFO_PATH", "/data/inspect.fifo"))
    ap.add_argument("--runner", choices=["subprocess", "compose-exec", "compose-run"], default="subprocess")
    ap.add_argument("--report", default=str(ROOT / "artifacts" / "selfcheck-report.json"))
    ap.add_argument("--timeline", default=None, help="时间线 JSONL 路径（默认与报告同目录 timeline.jsonl）")
    ap.add_argument("--strace-attach", action="store_true",
                    help="在容器内用 strace 附着 PID 1 采集 before/after/rollback 窗口")
    ap.add_argument("--strace-seconds", type=float, default=4.0)
    args = ap.parse_args()

    report_path = Path(args.report)
    outdir = report_path.parent
    timeline_path = Path(args.timeline) if args.timeline else outdir / "timeline.jsonl"
    if timeline_path.exists():
        timeline_path.unlink()

    rep = Report()
    print(f"== FIFO 换班演练自测 == server={args.server} fifo={args.fifo} runner={args.runner}", flush=True)

    try:
        health = wait_health(args.server)
        rep.check("服务健康检查 /healthz", health.get("ok") is True, f"mode={health.get('mode')}")
    except Exception as exc:
        print(f"FATAL: {exc}", flush=True)
        rep.check("服务健康检查 /healthz", False, repr(exc))
        rep.write(report_path, {"server": args.server, "fifo": args.fifo, "runner": args.runner})
        return 2

    # 两个持久 SSE 客户端
    ca, cb = SSEClient(args.server, "A"), SSEClient(args.server, "B")
    ca.start(); cb.start()
    try:
        wait_event(ca, lambda e: e.get("type") == "hello" and e.get("client") == "A", 10, "hello A")
        wait_event(cb, lambda e: e.get("type") == "hello" and e.get("client") == "B", 10, "hello B")
        rep.check("两个 SSE 客户端建立连接并收到 hello", True, "client=A/B")
    except AssertionError as exc:
        rep.check("两个 SSE 客户端建立连接并收到 hello", False, str(exc))
        rep.write(report_path, {"server": args.server, "fifo": args.fifo, "runner": args.runner})
        return 2

    def state():
        return http_json("GET", f"{args.server}/api/state", timeout=5)

    def post(path):
        return http_json("POST", f"{args.server}{path}", body={}, timeout=5)

    strace_results = []

    # ---- 0. 确保从 busy 基线开始（同进程回退能力也顺带验证） ---------------------
    t0 = time.time()
    post("/api/rollback")
    for c in (ca, cb):
        try:
            wait_event(c, lambda e: e.get("type") == "strategy" and e.get("mode") == "busy"
                       and float(e.get("at", 0)) >= t0 - 0.5, 6, "strategy=busy")
        except AssertionError as exc:
            rep.check("回退到 busy 策略并广播", False, str(exc))
    s = state()
    rep.check("初始/回退后策略为 busy", s.get("mode") == "busy", f"mode={s.get('mode')} wait={s.get('wait_state')}")
    rep.mark("rollback_baseline", timeline_path)

    # ---- 1. 第 1 轮：busy 缺陷基线下逐行完整记录 ------------------------------
    rep.mark("r1_begin", timeline_path)
    t_r1 = time.time()
    p = run_tool(args.fifo, args.runner, ["round", "--count", "4", "--prefix", "INS-B1-",
                                          "--interval", "0.15", "--results", "OK,NG,WARN"])
    if p.returncode != 0:
        rep.check("工具 round 执行成功", False, (p.stderr or p.stdout)[-400:])
        rep.write(report_path, {"server": args.server, "fifo": args.fifo, "runner": args.runner})
        return 1
    rep.check("样例工具 round 写入 4 行并正常关闭", p.returncode == 0, "rc=0")
    for c, name in ((ca, "A"), (cb, "B")):
        try:
            for cid, _ in EXPECTED_LINES[0:4]:
                wait_line(c, cid, 20)
            re_ev = wait_round_end(c, 1, 20)
            rep.check(f"客户端 {name} 收到第 1 轮 4 行 + round_end",
                      len(c.lines()) >= 4 and re_ev.get("lines") == 4,
                      f"round={re_ev.get('round')} lines={re_ev.get('lines')}")
        except AssertionError as exc:
            rep.check(f"客户端 {name} 第 1 轮接收", False, str(exc))

    # ---- 2. 空档忙读证据：空读速率 + strace before 窗口 ------------------------
    time.sleep(0.6)  # 让写端关闭后的忙转稳定
    s0 = state()
    t_s0 = time.time()
    rep.mark("busy_window_begin", timeline_path)
    tr_before = idle_window("before-busy", args.strace_seconds, args.strace_attach, outdir)
    strace_results.append(tr_before)
    rep.mark("busy_window_end", timeline_path)
    s1 = state()
    t_s1 = time.time()
    busy_rate = (s1.get("empty_reads_busy", 0) - s0.get("empty_reads_busy", 0)) / max(t_s1 - t_s0, 1e-9)
    rep.measurements["busy_empty_reads_per_s"] = round(busy_rate, 1)
    rep.measurements["busy_empty_total_at_sample"] = s1.get("empty_reads_busy")
    rep.check("缺陷基线空档持续 read()=0 忙读（>1000 次/秒；strace 附着时会被拖慢）",
              busy_rate > 1000,
              f"窗口 {t_s1 - t_s0:.1f}s，实测空读速率约 {busy_rate:,.0f} 次/秒（应用计数器差值）")
    if tr_before.get("error"):
        rep.check("strace before 窗口采集", False, tr_before["error"])
    elif args.strace_attach:
        rep.check("strace before 窗口已落盘", tr_before.get("bytes", 0) > 0,
                  f"{tr_before.get('out')} {tr_before.get('bytes')} bytes rc={tr_before.get('rc')}")

    # ---- 3. 同进程热修 -> blocking；空闲驻车证据 + strace after 窗口 -------------
    t_fix = time.time()
    post("/api/hotfix")
    rep.mark("hotfix", timeline_path)
    for c, name in ((ca, "A"), (cb, "B")):
        try:
            wait_event(c, lambda e: e.get("type") == "strategy" and e.get("mode") == "blocking"
                       and float(e.get("at", 0)) >= t_fix - 0.5, 6, "strategy=blocking")
            rep.check(f"热修策略事件到达客户端 {name}", True)
        except AssertionError as exc:
            rep.check(f"热修策略事件到达客户端 {name}", False, str(exc))
    s = state()
    rep.check("同进程热修后 mode=blocking（进程未重启）", s.get("mode") == "blocking",
              f"switches={s.get('switches')} uptime={s.get('uptime_s')}s")
    time.sleep(0.8)  # 等待旧 fd 过渡 EOF -> 关闭 -> 阻塞重开驻车
    s_p0 = state()
    rep.mark("after_window_begin", timeline_path)
    tr_after = idle_window("after-blocking", args.strace_seconds, args.strace_attach, outdir)
    strace_results.append(tr_after)
    rep.mark("after_window_end", timeline_path)
    s_p1 = state()
    frozen_delta = s_p1.get("empty_reads_busy", 0) - s_p0.get("empty_reads_busy", 0)
    rep.measurements["blocking_idle_empty_counter_delta"] = frozen_delta
    rep.measurements["blocking_wait_state"] = s_p1.get("wait_state")
    rep.check("热修后空档不再忙读（busy 空读计数器冻结）", frozen_delta == 0,
              f"观察窗内 busy 空读增量={frozen_delta}; wait_state={s_p1.get('wait_state')}")
    rep.check("读线程驻车于阻塞等待（blocking-open/read）",
              s_p1.get("wait_state") in ("blocking-open", "blocking-read"),
              f"wait_state={s_p1.get('wait_state')}")
    if args.strace_attach and not tr_after.get("error"):
        rep.check("strace after 窗口已落盘", tr_after.get("bytes", 0) > 0,
                  f"{tr_after.get('out')} {tr_after.get('bytes')} bytes")

    # ---- 4. 拆行演示：半行先到，整行接完才推送，且只推一次 --------------------
    t_split = time.time()
    p = run_tool(args.fifo, args.runner, ["split", "--id", "INS-SPLIT-01", "--result", "OK", "--gap", "1.0"])
    rep.check("拆行工具执行成功", p.returncode == 0, (p.stderr or p.stdout)[-300:] if p.returncode else "split 两段写入 gap=1.0s")
    complete_ts = marker_ts(p.stdout, "LINE_COMPLETE_WRITTEN")
    for c, name in ((ca, "A"), (cb, "B")):
        try:
            ev = wait_line(c, "INS-SPLIT-01", 20)
            # 同一编号只能出现一次
            dup = [e for e in c.lines() if e.get("id") == "INS-SPLIT-01"]
            wait_round_end(c, 2, 20)
            lat_ms = (ev["at"] - complete_ts) * 1000 if complete_ts else None
            if lat_ms is not None:
                rep.measurements[f"split_visible_ms_{name}"] = round(lat_ms, 1)
            rep.check(f"客户端 {name} 拆行拼接为 1 条完整结果且仅收一次",
                      len(dup) == 1 and ev.get("result") == "OK",
                      f"片段间隔 1.0s；整行写入后可见延迟 {lat_ms:.1f} ms" if lat_ms is not None else "")
        except AssertionError as exc:
            rep.check(f"客户端 {name} 拆行接收", False, str(exc))

    # ---- 5. 断开 + 残行：truncated 上报、残行丢弃、round_end -------------------
    t_trunc = time.time()
    p = run_tool(args.fifo, args.runner, ["truncate", "--id", "INS-TRUNC-01"])
    rep.check("断开/残行工具执行成功", p.returncode == 0, "2 完整行 + 1 无换行残行后关闭")
    trunc_end_events = {}
    for c, name in ((ca, "A"), (cb, "B")):
        try:
            wait_line(c, "INS-TRUNC-01-OK1", 20)
            wait_line(c, "INS-TRUNC-01-OK2", 20)
            tr_ev = wait_event(
                c,
                lambda e: e.get("type") == "truncated" and "INS-TRUNC-01" in str(e.get("partial", "")),
                20, "truncated 残行上报",
            )
            re_ev = wait_round_end(c, 3, 20)
            partial_lines = [e for e in c.lines() if e.get("id") == "INS-TRUNC-01"]
            trunc_end_events[name] = re_ev
            rep.check(
                f"客户端 {name} 收到 truncated（残行={tr_ev.get('partial')!r}）并收到 trunc=true 的 round_end",
                tr_ev.get("bytes", 0) > 0 and re_ev.get("truncated") is True
                and re_ev.get("lines") == 2 and len(partial_lines) == 0,
                f"round_end lines={re_ev.get('lines')} truncated={re_ev.get('truncated')}；残行未作为 line 推送",
            )
        except AssertionError as exc:
            rep.check(f"客户端 {name} 断开/截断处理", False, str(exc))
    s = state()
    rep.check("服务端 truncated_total 计数为 1", s.get("truncated_total") >= 1,
              f"truncated_total={s.get('truncated_total')}")

    # ---- 6. 续报：确认上一轮结束后才启动下一发端；写全一行 1 秒内可见 ----------
    # （第 5 步两端都已等到 round=3 的 round_end；这里显式再确认 A 的结束事件）
    try:
        wait_round_end(ca, 3, 5)
        rep.check("续报前置：已收到断开轮(round=3)的 round_end 通知，再启动下一发端", True)
    except AssertionError as exc:
        rep.check("续报前置 round_end", False, str(exc))

    t_lat = time.time()
    p = run_tool(args.fifo, args.runner, ["oneline", "INS-LAT-01", "OK"])
    rep.check("续报发端 oneline 执行成功", p.returncode == 0, "新发端写全一行后关闭")
    write_ts = marker_ts(p.stdout, "WRITE_TS")
    latencies = {}
    for c, name in ((ca, "A"), (cb, "B")):
        try:
            ev = wait_line(c, "INS-LAT-01", 15)
            wait_round_end(c, 4, 15)
            lat_ms = (ev["at"] - write_ts) * 1000 if write_ts else None
            latencies[name] = lat_ms
            rep.check(f"客户端 {name} 续报收到 INS-LAT-01", ev.get("result") == "OK")
        except AssertionError as exc:
            rep.check(f"客户端 {name} 续报接收", False, str(exc))
    valid_lat = [v for v in latencies.values() if v is not None]
    if valid_lat:
        max_lat = max(valid_lat)
        rep.measurements["oneline_visibility_ms"] = round(max_lat, 1)
        rep.check("修复后下一发端写全一行后 1 秒内可见（两客户端最大延迟）",
                  max_lat < 1000 and max_lat > -500,
                  f"最大端到端可见延迟 {max_lat:.1f} ms（WRITE_TS 标记 -> SSE line.at）")

    # ---- 7. 回退 busy 并再跑一轮：忙读恢复 ------------------------------------
    t_rb = time.time()
    post("/api/rollback")
    rep.mark("rollback_switch", timeline_path)
    for c, name in ((ca, "A"), (cb, "B")):
        try:
            wait_event(c, lambda e: e.get("type") == "strategy" and e.get("mode") == "busy"
                       and float(e.get("at", 0)) >= t_rb - 0.5, 6, "strategy=busy(rollback)")
            rep.check(f"回退策略事件到达客户端 {name}", True)
        except AssertionError as exc:
            rep.check(f"回退策略事件到达客户端 {name}", False, str(exc))
    p = run_tool(args.fifo, args.runner, ["round", "--count", "2", "--prefix", "INS-RB-",
                                          "--interval", "0.1", "--results", "OK,NG"])
    rep.check("回退后工具 round 执行成功", p.returncode == 0)
    for c, name in ((ca, "A"), (cb, "B")):
        try:
            wait_line(c, "INS-RB-001", 20)
            wait_line(c, "INS-RB-002", 20)
            wait_round_end(c, 5, 20)
            rep.check(f"客户端 {name} 回退后续报轮 2 行按序收到", True)
        except AssertionError as exc:
            rep.check(f"客户端 {name} 回退后接收", False, str(exc))
    time.sleep(0.8)
    s_r0 = state()
    t_r0 = time.time()
    rep.mark("rollback_window_begin", timeline_path)
    tr_rb = idle_window("rollback-busy", args.strace_seconds, args.strace_attach, outdir)
    strace_results.append(tr_rb)
    rep.mark("rollback_window_end", timeline_path)
    s_r1 = state()
    t_r1 = time.time()
    rb_rate = (s_r1.get("empty_reads_busy", 0) - s_r0.get("empty_reads_busy", 0)) / max(t_r1 - t_r0, 1e-9)
    rep.measurements["rollback_busy_empty_reads_per_s"] = round(rb_rate, 1)
    rep.check("回退后空档忙读恢复（>1000 次/秒）", rb_rate > 1000,
              f"窗口 {t_r1 - t_r0:.1f}s，回退后实测空读速率约 {rb_rate:,.0f} 次/秒")

    # ---- 8. 全局Exactly-once / 顺序 / 连接保持断言 ----------------------------
    time.sleep(0.5)
    final_state = state()
    rep.measurements["final_state"] = {k: final_state.get(k) for k in (
        "mode", "round_no", "rounds_total", "lines_total", "truncated_total",
        "empty_reads_busy", "switches", "reader_alive", "wait_state")}
    rep.check("服务端累计完整行 = 10、截断 = 1、轮次 = 5",
              final_state.get("lines_total") == len(EXPECTED_LINES)
              and final_state.get("truncated_total") == 1
              and final_state.get("rounds_total") == 5
              and final_state.get("reader_alive") is True,
              f"lines={final_state.get('lines_total')} rounds={final_state.get('rounds_total')} "
              f"trunc={final_state.get('truncated_total')} alive={final_state.get('reader_alive')}")

    for c, name in ((ca, "A"), (cb, "B")):
        try:
            hellos = [e for e in c.events if e.get("type") == "hello"]
            got = [(e.get("id"), e.get("result")) for e in c.lines()]
            seqs = [e.get("seq") for e in c.lines()]
            monotonic = all(a < b for a, b in zip(seqs, seqs[1:]))
            no_dup = len(got) == len(set(got)) and len(c.lines()) == len(EXPECTED_LINES)
            rep.check(
                f"客户端 {name}：原连接保持（hello=1），{len(got)} 条完整结果按序各收一次，seq 单调",
                len(hellos) == 1 and got == EXPECTED_LINES and monotonic and no_dup,
                f"hello={len(hellos)} lines={len(got)} 顺序匹配={got == EXPECTED_LINES} seq单调={monotonic}",
            )
        except Exception as exc:  # noqa: BLE001
            rep.check(f"客户端 {name} 全局顺序/幂等", False, repr(exc))

    # A/B 两份序列必须完全一致
    seq_a = [(e.get("id"), e.get("result")) for e in ca.lines()]
    seq_b = [(e.get("id"), e.get("result")) for e in cb.lines()]
    rep.check("两个订阅端收到的序列完全一致", seq_a == seq_b == EXPECTED_LINES,
              f"A={len(seq_a)} 条 B={len(seq_b)} 条")

    rep.measurements["strace_windows"] = strace_results
    ok = rep.write(report_path, {
        "server": args.server, "fifo": args.fifo, "runner": args.runner,
        "expected_lines": [list(x) for x in EXPECTED_LINES],
        "client_line_counts": {"A": len(ca.lines()), "B": len(cb.lines())},
        "strace_attach": args.strace_attach,
    })
    print(f"\n== 自测结果: {'ALL PASS' if ok else 'HAS FAILURE'} ==", flush=True)
    print(f"报告已写入: {report_path}", flush=True)
    for m_name, m_val in rep.measurements.items():
        if isinstance(m_val, (int, float, str)):
            print(f"  测量 {m_name} = {m_val}", flush=True)
    ca.stop(); cb.stop()
    return 0 if ok else 1


if __name__ == "__main__":
    raise SystemExit(main())
