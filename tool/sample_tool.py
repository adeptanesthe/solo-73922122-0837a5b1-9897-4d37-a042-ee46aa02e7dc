#!/usr/bin/env python3
"""样例点检工具（FIFO 发端，独立进程）。

逐行向 FIFO 写入点检编号与结果，协议：``CHECK,<编号>,<结果>``，每行以 ``\\n`` 结尾。

子命令：
    round      逐行写一整轮完整记录（行间隔可配），写完关闭发端 -> 本轮结束
    split      把一条记录拆成两段写入，中间停留 ``--gap`` 秒（拆行/半包演示）
    truncate   写两条完整记录后，再写一条无换行的残行然后直接关闭（断开+截断演示）
    oneline    写一条完整记录并立即关闭（续报/一秒内可见的延迟探针）

标准输出中的 ``MARKER <name> <epoch>`` 行供演练脚本做时间对齐与延迟测量；
人类可读日志走 stderr。

环境变量：FIFO_PATH（默认 /data/inspect.fifo）
"""

from __future__ import annotations

import argparse
import os
import sys
import time

DEFAULT_FIFO = "/data/inspect.fifo"
RESULTS_CYCLE = ("OK", "NG", "WARN")


def log(msg: str) -> None:
    print(f"[tool {time.strftime('%H:%M:%S')}] {msg}", file=sys.stderr, flush=True)


def marker(name: str, ts: float | None = None) -> None:
    """机器可读时间标记（stdout）。"""
    print(f"MARKER {name} {time.time() if ts is None else ts:.6f}", flush=True)


def open_writer(path: str) -> int:
    """以只写方式打开 FIFO；若读端尚未就绪会在此阻塞，符合 FIFO 语义。"""
    log(f"opening FIFO for write: {path}")
    fd = os.open(path, os.O_WRONLY)
    log(f"writer fd={fd} ready")
    return fd


def write_all(fd: int, data: bytes) -> None:
    view = memoryview(data)
    while view:
        n = os.write(fd, view)
        view = view[n:]


def write_record(fd: int, check_id: str, result: str) -> None:
    line = f"CHECK,{check_id},{result}\n".encode("utf-8")
    write_all(fd, line)
    log(f"wrote {line.decode().strip()}")


def cmd_round(args: argparse.Namespace) -> int:
    path = args.fifo or os.environ.get("FIFO_PATH", DEFAULT_FIFO)
    fd = open_writer(path)
    marker("ROUND_OPEN")
    try:
        for i in range(1, args.count + 1):
            result = args.results[(i - 1) % len(args.results)]
            check_id = f"{args.prefix}{i:03d}"
            write_record(fd, check_id, result)
            # 记录刚写入行的时间戳标记（带编号，便于对齐）
            print(f"MARKER LINE_TS {check_id} {time.time():.6f}", flush=True)
            if args.interval > 0 and i < args.count:
                time.sleep(args.interval)
    finally:
        os.close(fd)
    marker("ROUND_CLOSED")
    log(f"round done: {args.count} records, writer closed -> round end")
    return 0


def cmd_split(args: argparse.Namespace) -> int:
    """拆行演示：一条完整记录分两次 write，中间留 gap 秒。"""
    path = args.fifo or os.environ.get("FIFO_PATH", DEFAULT_FIFO)
    payload = f"CHECK,{args.id},{args.result}".encode("utf-8")
    mid = max(1, len(payload) // 2)
    frag_a, frag_b = payload[:mid], payload[mid:] + b"\n"
    fd = open_writer(path)
    marker("SPLIT_OPEN")
    try:
        write_all(fd, frag_a)
        marker("FRAG_A_WRITTEN")
        log(f"fragment A (no newline, {len(frag_a)}B): {frag_a!r}; waiting {args.gap}s")
        time.sleep(args.gap)
        write_all(fd, frag_b)
        marker("LINE_COMPLETE_WRITTEN")
        log(f"fragment B ({len(frag_b)}B): {frag_b!r}; complete line now framed")
    finally:
        os.close(fd)
    marker("SPLIT_CLOSED")
    log("split round done, writer closed")
    return 0


def cmd_truncate(args: argparse.Namespace) -> int:
    """断开演示：完整行之后写无换行残行，随即关闭（残行应被判截断并丢弃）。"""
    path = args.fifo or os.environ.get("FIFO_PATH", DEFAULT_FIFO)
    fd = open_writer(path)
    marker("TRUNC_OPEN")
    try:
        write_record(fd, f"{args.id}-OK1", "OK")
        time.sleep(0.15)
        write_record(fd, f"{args.id}-OK2", "WARN")
        time.sleep(0.15)
        partial = f"CHECK,{args.id},NG".encode("utf-8")  # 故意没有 \n
        write_all(fd, partial)
        marker("PARTIAL_WRITTEN")
        log(f"partial line without newline ({len(partial)}B): {partial!r}; closing abruptly")
    finally:
        os.close(fd)
    marker("TRUNC_CLOSED")
    log("truncate/disconnect round done")
    return 0


def cmd_oneline(args: argparse.Namespace) -> int:
    """续报/延迟探针：写一条完整行后立即关闭；WRITE_TS 用于测端到端可见延迟。"""
    path = args.fifo or os.environ.get("FIFO_PATH", DEFAULT_FIFO)
    fd = open_writer(path)
    try:
        write_record(fd, args.id, args.result)
        marker("WRITE_TS")  # 数据已进入 FIFO 内核缓冲
    finally:
        os.close(fd)
    log(f"oneline {args.id},{args.result} done and closed")
    return 0


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="sample_tool.py",
        description="FIFO 点检样例发端：逐行写入点检编号与结果",
    )
    parser.add_argument("--fifo", default=None, help=f"FIFO 路径（默认取 FIFO_PATH 或 {DEFAULT_FIFO}）")
    sub = parser.add_subparsers(dest="command", required=True)

    p_round = sub.add_parser("round", help="逐行写一整轮完整记录")
    p_round.add_argument("--count", type=int, default=4)
    p_round.add_argument("--prefix", default="INS-R-")
    p_round.add_argument("--interval", type=float, default=0.2)
    p_round.add_argument("--results", type=str, default=",".join(RESULTS_CYCLE),
                         help="结果循环，逗号分隔，如 OK,NG,WARN")
    p_round.set_defaults(func=cmd_round)

    p_split = sub.add_parser("split", help="把一条记录拆成两段写入")
    p_split.add_argument("--id", default="INS-SPLIT-01")
    p_split.add_argument("--result", default="OK")
    p_split.add_argument("--gap", type=float, default=1.0)
    p_split.set_defaults(func=cmd_split)

    p_trunc = sub.add_parser("truncate", help="完整行 + 无换行残行后断开")
    p_trunc.add_argument("--id", default="INS-TRUNC-01")
    p_trunc.set_defaults(func=cmd_truncate)

    p_one = sub.add_parser("oneline", help="写一条完整行并关闭（延迟探针）")
    p_one.add_argument("id", nargs="?", default="INS-LAT-01")
    p_one.add_argument("result", nargs="?", default="OK")
    p_one.set_defaults(func=cmd_oneline)
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    if hasattr(args, "results") and isinstance(getattr(args, "results", None), str):
        args.results = tuple(r.strip() for r in args.results.split(",") if r.strip()) or RESULTS_CYCLE
    return int(args.func(args))


if __name__ == "__main__":
    raise SystemExit(main())
