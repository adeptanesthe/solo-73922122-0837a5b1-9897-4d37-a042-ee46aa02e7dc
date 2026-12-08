"""strace 分析器解析逻辑单测：夹具按真实 strace -tt -f 输出格式手写。"""

import tempfile
import unittest
from pathlib import Path

from scripts.analyze_trace import aggregate, parse_trace, render_window


FIXTURE = """\
17:20:01.100000 [pid 900] openat(AT_FDCWD, "/tmp/drill/inspect.fifo", O_RDONLY|O_CLOEXEC) = 3
17:20:01.100100 [pid 902] read(3, "CHECK,INS-1,OK\\n", 65536) = 16 <0.000002>
17:20:01.100200 [pid 902] read(3, "", 65536) = 0 <0.000001>
17:20:01.100300 [pid 902] read(3, "", 65536) = 0 <0.000001>
17:20:01.100400 [pid 902] read(3, "", 65536) = 0 <0.000001>
17:20:01.100500 [pid 902] read(4, "socket-data", 4096) = 11
17:20:01.100600 [pid 902] read(3, "", 65536) = 0
17:20:01.100700 [pid 902] close(3) = 0
17:20:01.100800 [pid 902] openat(AT_FDCWD, "/tmp/drill/inspect.fifo", O_RDONLY) = 3
17:20:02.100000 [pid 902] read(3, "CHECK,INS-2,NG\\n", 65536) = 16
17:20:02.100100 [pid 902] read(3, "", 65536) = 0
"""


class TestAnalyzeTrace(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.trace = Path(self.tmp.name) / "sample.trace"
        self.trace.write_text(FIXTURE, encoding="utf-8")

    def tearDown(self):
        self.tmp.cleanup()

    def test_parse_and_path_mapping(self):
        events, fd_map = parse_trace(self.trace)
        reads = [e for e in events if e["kind"] == "read"]
        self.assertEqual(len(reads), 8)  # fd3 七条 + fd4 一条
        # fd3 空读 5 次（17:20:01 四条 + close 前一条 + 17:20:02 一条，共 5）
        stats = aggregate(events)
        self.assertEqual(stats[3].zero, 5)
        self.assertEqual(stats[3].positive, 2)
        self.assertEqual(stats[4].positive, 1)
        self.assertEqual(fd_map.get(3), "/tmp/drill/inspect.fifo")

    def test_render_uses_fifo_path(self):
        events, fd_map = parse_trace(self.trace)
        stats = aggregate(events)
        res = render_window("unit", stats, "/tmp/drill/inspect.fifo", fd_map)
        self.assertEqual(res["fifo_fd"], 3)
        self.assertEqual(res["fifo_fd_identification"], "path-map")
        self.assertEqual(res["fifo_zero_reads"], 5)
        self.assertEqual(res["fifo_positive_reads"], 2)

    def test_heuristic_picks_top_zero_fd_without_path(self):
        events, _ = parse_trace(self.trace)
        stats = aggregate(events)
        # 不传 fifo 路径、且清空 path 映射影响：heuristic 仍应选中 fd=3
        res = render_window("unit", stats, None, {})
        self.assertEqual(res["fifo_fd"], 3)
        self.assertEqual(res["fifo_zero_reads"], 5)


if __name__ == "__main__":
    unittest.main()
