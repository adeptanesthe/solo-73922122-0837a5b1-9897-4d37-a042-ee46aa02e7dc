"""FIFO 点检结果桥接核心。

背景（产线换班演练）：
    点检工具（写端）逐行把 ``CHECK,<点检编号>,<结果>`` 写入 Linux FIFO；
    值班台转发进程（读端）把完整行广播给 SSE 客户端。

缺陷基线 ``busy`` 策略：
    读端持有一个阻塞式 O_RDONLY fd。写端全部关闭后，``os.read`` 立即返回
    ``b""``（FIFO EOF）。缺陷循环把 0 字节当成“暂时没数据”立刻重读，
    于是在空档里形成 ``read(...) = 0`` 紧循环（strace 可见每秒数十万次空读，
    一个 CPU 核打满）。

热修 ``blocking`` 策略（同进程切换、可回退）：
    读到 EOF 后关闭 fd，并在下一轮用阻塞式 ``os.open(O_RDONLY)`` 重新打开
    FIFO——该调用会一直驻车，直到下一个发端打开写端。空档期间读线程停在
    ``openat``/``read`` 等待，不再产生空读；下一发端写全一行后毫秒级可见。

帧协议（两种策略共用，切换不丢半包）：
    字节流按 ``\\n`` 切行；没有结尾换行的残段留在 :class:`LineFramer` 缓冲。
    发端关闭（EOF）时若仍有残段，上报 ``truncated`` 并丢弃，然后发
    ``round_end``（一轮结束）。
"""

from __future__ import annotations

import logging
import os
import stat
import threading
import time
from dataclasses import dataclass, field
from typing import Callable, Optional

log = logging.getLogger("fifo_bridge")

#: 缺陷基线：EOF 后紧循环空读
MODE_BUSY = "busy"
#: 热修策略：EOF 后关闭并阻塞重开，驻车等待下一个发端
MODE_BLOCKING = "blocking"
VALID_MODES = (MODE_BUSY, MODE_BLOCKING)

BUF_SIZE = 65536

#: 读循环内部信号：本轮 read 返回 0，但当前不在一轮中（忙读空转）
SPIN_EMPTY = object()
#: 读循环内部信号：到达一个轮次边界（写端全部关闭 / 策略切换产生的 EOF）
EOF_SIGNAL = object()


def ensure_fifo(path: str) -> None:
    """确保 FIFO 路径存在；若同路径是普通文件则直接报错，避免误读。"""
    directory = os.path.dirname(os.path.abspath(path))
    os.makedirs(directory, exist_ok=True)
    if os.path.exists(path):
        mode = os.stat(path).st_mode
        if not stat.S_ISFIFO(mode):
            raise RuntimeError(f"{path} 已存在且不是 FIFO（mode={mode:#o}），请更换 FIFO_PATH")
        return
    os.mkfifo(path, 0o666)
    log.info("created FIFO %s (mode 0666)", path)


class LineFramer:
    """增量行拼包器：只在收到完整 ``\\n`` 结尾的行时吐出字节行。"""

    __slots__ = ("_buf",)

    def __init__(self) -> None:
        self._buf = bytearray()

    def feed(self, chunk: bytes) -> list[bytes]:
        self._buf.extend(chunk)
        lines: list[bytes] = []
        while True:
            nl = self._buf.find(b"\n")
            if nl < 0:
                break
            line = bytes(self._buf[:nl])
            del self._buf[: nl + 1]
            if line.endswith(b"\r"):  # 容忍 CRLF
                line = line[:-1]
            if line:
                lines.append(line)
        return lines

    def residual(self) -> bytes:
        """当前尚未等到换行的半行/残行字节。"""
        return bytes(self._buf)

    def clear(self) -> None:
        self._buf.clear()

    def __len__(self) -> int:
        return len(self._buf)


def parse_record(line: bytes) -> dict:
    """解析一行点检记录。

    约定文本协议：``CHECK,<点检编号>,<结果>[,备注...]``。
    无法按协议解析时仍返回 ``valid=False`` 的原始行，保证完整行不丢失。
    """
    text = line.decode("utf-8", errors="replace").strip()
    parts = text.split(",")
    if len(parts) >= 3 and parts[0].strip().upper() == "CHECK":
        return {
            "valid": True,
            "kind": "check",
            "id": parts[1].strip(),
            "result": parts[2].strip().upper(),
            "note": ",".join(parts[3:]).strip(),
            "raw": text,
        }
    return {"valid": False, "kind": "raw", "id": None, "result": None, "note": None, "raw": text}


@dataclass
class BridgeStats:
    started_at: float = field(default_factory=time.time)
    mode_since: float = field(default_factory=time.time)
    lines_total: int = 0
    rounds_total: int = 0
    truncated_total: int = 0
    empty_reads_busy: int = 0
    data_reads: int = 0
    eof_boundaries: int = 0
    bytes_read: int = 0
    switches: int = 0
    errors: int = 0
    last_data_at: Optional[float] = None
    last_round_end_at: Optional[float] = None


class FifoBridge:
    """单 FIFO 读线程 + 可热切换等待策略 + 轮次/帧状态机。

    所有 FIFO fd 与拼包缓冲只由读线程触碰；``switch_mode`` 可由 API 线程在
    同进程内随时调用，下一次读循环迭代即生效（无需重启、SSE 连接不断）。
    """

    def __init__(
        self,
        path: str,
        on_event: Callable[[dict], None],
        initial_mode: str = MODE_BUSY,
    ) -> None:
        if initial_mode not in VALID_MODES:
            raise ValueError(f"unknown mode {initial_mode!r}")
        self.path = path
        self.on_event = on_event
        self._mode = initial_mode
        self._state_lock = threading.Lock()
        self._stop = threading.Event()
        self._thread: Optional[threading.Thread] = None

        self.fd: Optional[int] = None
        self.framer = LineFramer()
        self.stats = BridgeStats(mode_since=time.time())

        # 轮次状态（仅读线程写，API 线程通过 snapshot 读）
        self.round_no = 0
        self.round_open = False
        self.round_lines = 0
        self.round_truncated = False
        self.round_started_at: Optional[float] = None
        self.wait_state = "init"

    # ------------------------------------------------------------------ lifecycle
    def start(self) -> None:
        if self._thread is not None and self._thread.is_alive():
            return
        self._stop.clear()
        self._thread = threading.Thread(
            target=self._run, name="fifo-reader", daemon=True
        )
        self._thread.start()
        log.info("FifoBridge started: path=%s initial_mode=%s", self.path, self._mode)

    def stop(self, timeout: float = 2.0) -> None:
        self._stop.set()
        # 读线程可能正驻车在阻塞式 os.open(O_RDONLY) 上：开一个瞬时写端完成
        # FIFO  open 握手再关闭，把读线程唤醒，使其回到循环顶看到 stop 标志。
        try:
            wake = os.open(self.path, os.O_WRONLY)
            os.close(wake)
        except OSError:
            pass
        if self._thread is not None:
            self._thread.join(timeout=timeout)
        # 读线程若仍持有 fd，这里尽力关闭
        if self.fd is not None:
            try:
                os.close(self.fd)
            except OSError:
                pass
            self.fd = None

    # ------------------------------------------------------------------ hot switch
    def switch_mode(self, mode: str) -> dict:
        """同进程热切换等待策略；立即广播 ``strategy`` 事件并返回最新状态。"""
        if mode not in VALID_MODES:
            raise ValueError(f"mode must be one of {VALID_MODES}, got {mode!r}")
        with self._state_lock:
            previous = self._mode
            self._mode = mode
            self.stats.switches += 1
            self.stats.mode_since = time.time()
        log.warning("WAIT-STRATEGY SWITCH: %s -> %s (in-process hot switch)", previous, mode)
        self.on_event(
            {
                "type": "strategy",
                "mode": mode,
                "previous": previous,
                "at": time.time(),
                "empty_reads_busy": self.stats.empty_reads_busy,
                "switches": self.stats.switches,
            }
        )
        return self.snapshot()

    @property
    def mode(self) -> str:
        return self._mode

    def snapshot(self) -> dict:
        return {
            "mode": self._mode,
            "fifo_path": self.path,
            "fifo_exists": os.path.exists(self.path),
            "fd_open": self.fd is not None,
            "reader_alive": bool(self._thread and self._thread.is_alive()),
            "wait_state": self.wait_state,
            "round_no": self.round_no,
            "round_open": self.round_open,
            "round_lines": self.round_lines,
            "buffer_bytes": len(self.framer),
            "lines_total": self.stats.lines_total,
            "rounds_total": self.stats.rounds_total,
            "truncated_total": self.stats.truncated_total,
            "empty_reads_busy": self.stats.empty_reads_busy,
            "data_reads": self.stats.data_reads,
            "eof_boundaries": self.stats.eof_boundaries,
            "bytes_read": self.stats.bytes_read,
            "switches": self.stats.switches,
            "errors": self.stats.errors,
            "uptime_s": round(time.time() - self.stats.started_at, 3),
            "mode_uptime_s": round(time.time() - self.stats.mode_since, 3),
            "last_data_at": self.stats.last_data_at,
            "last_round_end_at": self.stats.last_round_end_at,
        }

    # ------------------------------------------------------------------ reader loop
    def _emit(self, event: dict) -> None:
        event.setdefault("at", time.time())
        self.on_event(event)

    def _run(self) -> None:
        self.wait_state = "running"
        while not self._stop.is_set():
            mode = self._mode  # 每轮迭代取最新策略，热切换在下一次 read 前生效
            try:
                if mode == MODE_BUSY:
                    result = self._recv_busy()
                else:
                    result = self._recv_blocking()
            except OSError as exc:
                self.stats.errors += 1
                self.wait_state = "error"
                log.exception("FIFO recv failed: %s", exc)
                time.sleep(0.05)
                continue

            if result is SPIN_EMPTY:
                continue
            if result is EOF_SIGNAL:
                self._handle_eof()
                continue
            self._handle_data(result)
        self.wait_state = "stopped"

    def _recv_busy(self):
        """缺陷策略：fd 常驻、阻塞 read；EOF 的 0 字节被当成空转立刻重读。"""
        if self.fd is None:
            self.wait_state = "busy-opening"
            self.fd = os.open(self.path, os.O_RDONLY)
            log.info("busy: opened FIFO rd-only fd=%s", self.fd)
        self.wait_state = "busy-spin"
        chunk = os.read(self.fd, BUF_SIZE)
        if chunk == b"":
            self.stats.empty_reads_busy += 1
            if self.round_open:
                # 本轮第一次 EOF：交给轮次状态机发 round_end / truncated
                return EOF_SIGNAL
            # 写端早已关闭、轮次已结束：这就是“反复读空 FIFO”的忙读
            return SPIN_EMPTY
        self._account_data(chunk)
        return chunk

    def _recv_blocking(self):
        """热修策略：EOF 即关 fd；下次迭代阻塞 open，驻车等待下一发端。"""
        if self.fd is None:
            self.wait_state = "blocking-open"
            # 阻塞式 open：没有写端时在此驻车，不消耗 CPU、不产生空读
            self.fd = os.open(self.path, os.O_RDONLY)
            log.info("blocking: reopened FIFO rd-only fd=%s (writer present)", self.fd)
        self.wait_state = "blocking-read"
        chunk = os.read(self.fd, BUF_SIZE)
        if chunk == b"":
            try:
                os.close(self.fd)
            except OSError:
                pass
            self.fd = None
            self.stats.eof_boundaries += 1
            return EOF_SIGNAL
        self._account_data(chunk)
        return chunk

    def _account_data(self, chunk: bytes) -> None:
        self.stats.data_reads += 1
        self.stats.bytes_read += len(chunk)
        self.stats.last_data_at = time.time()

    # ------------------------------------------------------------------ framing / rounds
    def _begin_round(self) -> None:
        self.round_no += 1
        self.round_open = True
        self.round_lines = 0
        self.round_truncated = False
        self.round_started_at = time.time()
        log.info("round %s started", self.round_no)
        self._emit({"type": "round_start", "round": self.round_no})

    def _handle_data(self, chunk: bytes) -> None:
        lines = self.framer.feed(chunk)
        for line in lines:
            if not self.round_open:
                self._begin_round()
            record = parse_record(line)
            self.round_lines += 1
            self.stats.lines_total += 1
            self._emit(
                {
                    "type": "line",
                    "round": self.round_no,
                    "index": self.round_lines,
                    "id": record["id"],
                    "result": record["result"],
                    "valid": record["valid"],
                    "raw": record["raw"],
                }
            )
            log.info(
                "round %s line %s: %s",
                self.round_no,
                self.round_lines,
                record["raw"],
            )
        # 若本次 chunk 只带来半行（拆行写入），不推送，继续等换行

    def _handle_eof(self) -> None:
        residual = self.framer.residual()
        if not self.round_open and not residual:
            # 策略切换瞬间旧 fd 上的过渡 EOF，或无数据的空生成：忽略
            return

        if residual:
            partial_text = residual.decode("utf-8", errors="replace").strip()
            self.round_truncated = True
            self.stats.truncated_total += 1
            log.warning(
                "round %s: truncated residual %d bytes dropped: %r",
                self.round_no,
                len(residual),
                partial_text,
            )
            self._emit(
                {
                    "type": "truncated",
                    "round": self.round_no,
                    "partial": partial_text,
                    "bytes": len(residual),
                }
            )
            self.framer.clear()

        duration_ms = None
        if self.round_started_at is not None:
            duration_ms = round((time.time() - self.round_started_at) * 1000, 1)
        self.stats.rounds_total += 1
        self.stats.last_round_end_at = time.time()
        log.info(
            "round %s ended: lines=%s truncated=%s",
            self.round_no,
            self.round_lines,
            self.round_truncated,
        )
        self._emit(
            {
                "type": "round_end",
                "round": self.round_no,
                "lines": self.round_lines,
                "truncated": self.round_truncated,
                "duration_ms": duration_ms,
            }
        )
        self.round_open = False
        self.round_lines = 0
        self.round_truncated = False
        self.round_started_at = None
