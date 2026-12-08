"""真实 FIFO 上的桥接状态机集成测试：

busy 忙读 -> 热修 blocking -> 拆行 -> 残行截断 -> 回退 busy -> 续报，
全部在同进程同一个 FifoBridge 上完成（验证热修/回退不重建读线程）。
"""

import os
import tempfile
import threading
import time
import unittest

from app.fifo_bridge import FifoBridge


class TestFifoBridgeLifecycle(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.mkdtemp(prefix="fifo-bridge-test-")
        self.fifo = os.path.join(self.tmp, "inspect.fifo")
        os.mkfifo(self.fifo, 0o666)
        self.events: list[dict] = []
        self.bridge = FifoBridge(
            self.fifo, on_event=self.events.append, initial_mode="busy"
        )
        self.bridge.start()
        self.addCleanup(self.bridge.stop)

    def wait_for(self, predicate, timeout: float = 12.0, label: str = "condition"):
        deadline = time.time() + timeout
        while time.time() < deadline:
            if predicate(self.events):
                return True
            time.sleep(0.02)
        dump = [(e.get("type"), e.get("raw") or e.get("mode") or e.get("partial")) for e in self.events]
        self.fail(f"等待超时: {label}; events={dump}")

    def writer(self, chunks):
        """chunks: [(bytes, delay_after_seconds), ...]，在独立线程里做一次发端。"""
        def run():
            time.sleep(0.1)  # 等读端 open 挂好
            w = os.open(self.fifo, os.O_WRONLY)
            try:
                for data, delay in chunks:
                    os.write(w, data)
                    if delay:
                        time.sleep(delay)
            finally:
                os.close(w)
        t = threading.Thread(target=run, daemon=True)
        t.start()
        return t

    def line_raws(self):
        return [e["raw"] for e in self.events if e.get("type") == "line"]

    def test_full_hotfix_split_truncation_rollback(self):
        # 第 1 轮：busy 基线下两条完整记录
        self.writer([
            (b"CHECK,T1,OK\n", 0),
            (b"CHECK,T2,NG\n", 0),
        ])
        self.wait_for(
            lambda evs: any(e.get("type") == "round_end" and e.get("lines") == 2 for e in evs),
            label="round1 end",
        )
        time.sleep(0.35)  # 让 busy 空转累计
        snap = self.bridge.snapshot()
        self.assertGreater(snap["empty_reads_busy"], 1000,
                           f"busy 策略应产生大量 read=0 空读，实际 {snap['empty_reads_busy']}")
        self.assertEqual(snap["mode"], "busy")
        thread_id = self.bridge._thread.ident

        # 同进程热修
        self.bridge.switch_mode("blocking")
        self.wait_for(
            lambda evs: any(e.get("type") == "strategy" and e.get("mode") == "blocking" for e in evs),
            label="strategy blocking",
        )
        self.assertEqual(self.bridge._thread.ident, thread_id, "热修不得重建读线程")

        # 第 2 轮：拆行（半行停留 0.4s）。两段按字节拼接为 CHECK,T-SPL,IT,OK
        self.writer([
            (b"CHECK,T-SPL,", 0.4),
            (b"IT,OK\n", 0),
        ])
        self.wait_for(
            lambda evs: any(e.get("type") == "line" and e.get("raw") == "CHECK,T-SPL,IT,OK" for e in evs),
            label="split complete line",
        )
        self.wait_for(
            lambda evs: any(e.get("type") == "round_end" and e.get("round") == 2 for e in evs),
            label="round2 end",
        )
        self.assertEqual(
            [r for r in self.line_raws() if "T-SPL" in r],
            ["CHECK,T-SPL,IT,OK"],  # 半行绝不单独推送，整行只推一次
        )

        # 第 3 轮：完整行 + 无换行残行后断开
        self.writer([
            (b"CHECK,T3,OK\n", 0),
            (b"CHECK,T-TRUNC,NG", 0),
        ])
        self.wait_for(
            lambda evs: any(e.get("type") == "truncated" and e.get("partial") == "CHECK,T-TRUNC,NG" for e in evs),
            label="truncated event",
        )
        self.wait_for(
            lambda evs: any(e.get("type") == "round_end" and e.get("truncated") is True
                            and e.get("lines") == 1 for e in evs),
            label="round3 truncated end",
        )
        self.assertNotIn("CHECK,T-TRUNC,NG", self.line_raws())

        # 回退 busy 并续报第 4 轮
        self.bridge.switch_mode("busy")
        self.wait_for(
            lambda evs: any(e.get("type") == "strategy" and e.get("mode") == "busy" and e.get("previous") == "blocking"
                            for e in evs),
            label="strategy rollback",
        )
        self.writer([(b"CHECK,T4,WARN\n", 0)])
        self.wait_for(
            lambda evs: any(e.get("type") == "line" and e.get("raw") == "CHECK,T4,WARN" for e in evs),
            label="round4 line after rollback",
        )
        self.wait_for(
            lambda evs: any(e.get("type") == "round_end" and e.get("round") == 4 for e in evs),
            label="round4 end",
        )

        self.assertEqual(
            self.line_raws(),
            ["CHECK,T1,OK", "CHECK,T2,NG", "CHECK,T-SPL,IT,OK", "CHECK,T3,OK", "CHECK,T4,WARN"],
        )
        snap = self.bridge.snapshot()
        self.assertEqual(snap["lines_total"], 5)
        self.assertEqual(snap["rounds_total"], 4)
        self.assertEqual(snap["truncated_total"], 1)
        self.assertEqual(snap["switches"], 2)

    def test_switch_strategy_while_half_line_buffered(self):
        """换策略瞬间若已有半行在缓冲，必须等整行接完才推送，且只推一次。"""
        def writer():
            time.sleep(0.1)
            w = os.open(self.fifo, os.O_WRONLY)
            try:
                os.write(w, b"CHECK,HALF-")  # 无换行的半行
                time.sleep(0.8)  # 半行挂在缓冲期间执行热切换
                os.write(w, b"LINE,OK\n")      # 补齐整行
            finally:
                os.close(w)

        t = threading.Thread(target=writer, daemon=True)
        t.start()

        deadline = time.time() + 5
        while time.time() < deadline and self.bridge.snapshot()["buffer_bytes"] == 0:
            time.sleep(0.02)
        self.assertGreater(self.bridge.snapshot()["buffer_bytes"], 0, "半行应已进入帧缓冲")

        self.bridge.switch_mode("blocking")  # 切换时半行仍未接完
        time.sleep(0.3)
        self.assertEqual(
            [e for e in self.events if e.get("type") == "line"],
            [],
            "半行未接完前不得推送任何 line 事件",
        )

        t.join(timeout=10)
        self.wait_for(
            lambda evs: any(e.get("type") == "line" and e.get("raw") == "CHECK,HALF-LINE,OK" for e in evs),
            label="half line completed after strategy switch",
        )
        line_events = [e for e in self.events if e.get("type") == "line"]
        self.assertEqual(len(line_events), 1, "跨策略切换的完整行只能推送一次")
        self.wait_for(
            lambda evs: any(e.get("type") == "round_end" and e.get("truncated") is False
                            and e.get("lines") == 1 for e in evs),
            label="round end after half-line",
        )


if __name__ == "__main__":
    unittest.main()
