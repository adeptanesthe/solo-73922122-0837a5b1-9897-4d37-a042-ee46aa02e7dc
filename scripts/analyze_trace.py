#!/usr/bin/env python3
"""分析 strace 日志，量化 FIFO 空读，对照等待策略切换前后。

两种用法：

1) 单个窗口日志（docker compose 演练中 strace 附着产出的独立窗口文件）：
   python3 scripts/analyze_trace.py summary artifacts/strace-before-busy.trace \
       --fifo /data/inspect.fifo

2) 一份全程 strace 日志 + selfcheck 的 timeline.jsonl，按标记切出
   before-busy / after-blocking / rollback-busy 三段：
   python3 scripts/analyze_trace.py segment artifacts/strace-host-full.log \
       --timeline artifacts/timeline.jsonl --fifo /tmp/fifo-drill/inspect.fifo

统计口径：
   - zero_reads：``read(<fd>, ...) = 0`` 的次数（FIFO 写端全部关闭后的空读签名）；
   - 若日志里能看到目标 FIFO 的 openat，用 fd->path 映射精确归属；
   - 否则取窗口内 zero_reads 最多的 fd 作为 FIFO 候选（忙读风暴的显著特征）。
"""

from __future__ import annotations

import argparse
import json
import re
import sys
from collections import defaultdict
from datetime import datetime
from pathlib import Path

TIME_RE = re.compile(r"(\d{2}):(\d{2}):(\d{2})\.(\d{1,6})")
READ_RE = re.compile(
    r"\bread\s*\(\s*(\d+)\s*,\s*(?:\"(?:\\.|[^\"\\])*\"|0x[0-9a-fA-F]+|NULL)\s*,\s*\d+\s*\)\s*=\s*(-?\d+)"
)
OPENAT_RE = re.compile(r"openat\s*\([^,]+,\s*\"((?:\\.|[^\"\\])*)\"[^)]*\)\s*=\s*(-?\d+)")
CLOSE_RE = re.compile(r"\bclose\s*\(\s*(\d+)\s*\)\s*=\s*(-?\d+)")

SEGMENTS = [
    ("before-busy", "busy_window_begin", "hotfix"),
    ("after-blocking", "after_window_begin", "after_window_end"),
    ("rollback-busy", "rollback_window_begin", "rollback_window_end"),
]


def trace_ts(line: str) -> float | None:
    m = TIME_RE.search(line)
    if not m:
        return None
    h, mi, s, us = (int(x) for x in m.groups())
    now = datetime.now()
    dt = now.replace(hour=h, minute=mi, second=s, microsecond=us * (10 ** (6 - len(m.group(4)))))
    return dt.timestamp()


class FdStats:
    __slots__ = ("reads", "zero", "positive", "bytes", "path")

    def __init__(self):
        self.reads = 0
        self.zero = 0
        self.positive = 0
        self.bytes = 0
        self.path: str | None = None

    def add_read(self, ret: int):
        self.reads += 1
        if ret == 0:
            self.zero += 1
        elif ret > 0:
            self.positive += 1
            self.bytes += ret


def parse_trace(path: Path):
    """返回 events 列表与全局 fd->path 映射（按出现顺序的近似值）。"""
    events = []
    fd_map: dict[int, str] = {}
    with path.open("r", encoding="utf-8", errors="replace") as f:
        for line in f:
            ts = trace_ts(line)
            m = OPENAT_RE.search(line)
            if m:
                p, ret = m.group(1), int(m.group(2))
                if ret >= 0:
                    fd_map[ret] = p
                events.append({"kind": "openat", "ts": ts, "fd": ret if ret >= 0 else None, "path": p})
                continue
            m = CLOSE_RE.search(line)
            if m:
                fd = int(m.group(1))
                fd_map.pop(fd, None)
                events.append({"kind": "close", "ts": ts, "fd": fd})
                continue
            m = READ_RE.search(line)
            if m:
                fd, ret = int(m.group(1)), int(m.group(2))
                events.append({"kind": "read", "ts": ts, "fd": fd, "ret": ret,
                               "path": fd_map.get(fd)})
    return events, fd_map


def aggregate(events, t_start: float | None = None, t_end: float | None = None):
    stats: dict[int, FdStats] = defaultdict(FdStats)
    for ev in events:
        if ev["kind"] != "read":
            continue
        ts = ev.get("ts")
        if t_start is not None and ts is not None and ts < t_start:
            continue
        if t_end is not None and ts is not None and ts >= t_end:
            continue
        st = stats[ev["fd"]]
        if ev.get("path"):
            st.path = ev["path"]
        st.add_read(ev["ret"])
    return stats


def pick_fifo_fd(stats: dict[int, FdStats], fifo_path: str | None, fd_map: dict[int, str]):
    """优先用路径映射；否则取 zero_reads 最多的 fd。"""
    if fifo_path:
        for fd, p in fd_map.items():
            if p == fifo_path or p.endswith(fifo_path) or fifo_path.endswith(Path(p).name):
                if fd in stats:
                    return fd, "path-map"
        # 统计里的事件可能带 path（窗口内 openat 未覆盖时为 None），再查 stats.path
        for fd, st in stats.items():
            if st.path and (st.path == fifo_path or st.path.endswith(Path(fifo_path).name)):
                return fd, "event-path"
    if stats:
        fd = max(stats.values() and stats.keys(), key=lambda k: stats[k].zero)
        if stats[fd].zero > 0:
            return fd, "heuristic-top-zero"
        fd = max(stats.keys(), key=lambda k: stats[k].reads)
        return fd, "heuristic-top-reads"
    return None, "none"


def render_window(name: str, stats: dict[int, FdStats], fifo_path: str | None, fd_map: dict[int, str]) -> dict:
    fifo_fd, how = pick_fifo_fd(stats, fifo_path, fd_map)
    rows = []
    for fd, st in sorted(stats.items(), key=lambda kv: (-kv[1].zero, -kv[1].reads)):
        rows.append({
            "fd": fd, "path": st.path or fd_map.get(fd),
            "reads": st.reads, "zero_reads": st.zero,
            "positive_reads": st.positive, "bytes": st.bytes,
        })
    fifo_stat = stats.get(fifo_fd) if fifo_fd is not None else None
    result = {
        "window": name,
        "fifo_fd": fifo_fd,
        "fifo_fd_identification": how,
        "fifo_zero_reads": fifo_stat.zero if fifo_stat else 0,
        "fifo_reads": fifo_stat.reads if fifo_stat else 0,
        "fifo_positive_reads": fifo_stat.positive if fifo_stat else 0,
        "fifo_bytes": fifo_stat.bytes if fifo_stat else 0,
        "per_fd": rows[:10],
    }
    return result


def load_markers(path: Path) -> dict[str, float]:
    markers: dict[str, float] = {}
    for line in path.read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if not line:
            continue
        rec = json.loads(line)
        markers.setdefault(rec["phase"], float(rec["t"]))
    return markers


def cmd_summary(args) -> int:
    trace = Path(args.trace)
    events, fd_map = parse_trace(trace)
    stats = aggregate(events)
    result = render_window(trace.name, stats, args.fifo, fd_map)
    print(f"== strace 窗口摘要: {trace} ==")
    print(f"FIFO fd 判定: fd={result['fifo_fd']} ({result['fifo_fd_identification']}) "
          f"path={args.fifo or '(未指定)'}")
    print(f"  FIFO read 总数={result['fifo_reads']}  空读 read()=0={result['fifo_zero_reads']}  "
          f"有数据 read>0={result['fifo_positive_reads']}  字节={result['fifo_bytes']}")
    print("  各 fd Top（按空读次数）:")
    for row in result["per_fd"][:6]:
        print(f"    fd={row['fd']:<4} zero={row['zero_reads']:<9} reads={row['reads']:<9} "
              f"positive={row['positive_reads']:<6} bytes={row['bytes']:<8} path={row['path']}")
    if args.json_out:
        Path(args.json_out).write_text(json.dumps(result, ensure_ascii=False, indent=2), encoding="utf-8")
    return 0


def cmd_segment(args) -> int:
    trace = Path(args.trace)
    markers = load_markers(Path(args.timeline))
    events, fd_map = parse_trace(trace)
    print(f"== 分段对照: {trace} / markers={Path(args.timeline).name} ==")
    all_results = []
    for name, begin_m, end_m in SEGMENTS:
        if begin_m not in markers:
            print(f"[skip] 缺少标记 {begin_m}")
            continue
        t0 = markers[begin_m]
        t1 = markers.get(end_m, markers.get("hotfix", t0 + 10))
        stats = aggregate(events, t_start=t0, t_end=t1)
        res = render_window(name, stats, args.fifo, fd_map)
        res["segment_epoch"] = [round(t0, 3), round(t1, 3)]
        all_results.append(res)
        print(f"\n[{name}] {datetime.fromtimestamp(t0).strftime('%H:%M:%S')} -> "
              f"{datetime.fromtimestamp(t1).strftime('%H:%M:%S')}")
        print(f"  FIFO fd={res['fifo_fd']} ({res['fifo_fd_identification']}): "
              f"空读 read()=0 = {res['fifo_zero_reads']}；read 总数={res['fifo_reads']}；"
              f"有数据={res['fifo_positive_reads']}；字节={res['fifo_bytes']}")
        for row in res["per_fd"][:4]:
            print(f"    fd={row['fd']:<4} zero={row['zero_reads']:<9} reads={row['reads']:<9} "
                  f"path={row['path']}")
    if args.json_out:
        Path(args.json_out).write_text(json.dumps(all_results, ensure_ascii=False, indent=2), encoding="utf-8")
        print(f"\nJSON 已写入 {args.json_out}")
    return 0


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description="strace FIFO 空读对照分析")
    sub = ap.add_subparsers(dest="cmd", required=True)

    p_sum = sub.add_parser("summary", help="单个 strace 窗口文件汇总")
    p_sum.add_argument("trace")
    p_sum.add_argument("--fifo", default=None)
    p_sum.add_argument("--json-out", default=None)
    p_sum.set_defaults(func=cmd_summary)

    p_seg = sub.add_parser("segment", help="全程 trace 按 timeline 标记分段")
    p_seg.add_argument("trace")
    p_seg.add_argument("--timeline", required=True)
    p_seg.add_argument("--fifo", default=None)
    p_seg.add_argument("--json-out", default=None)
    p_seg.set_defaults(func=cmd_segment)

    args = ap.parse_args(argv)
    return args.func(args)


if __name__ == "__main__":
    sys.exit(main())
