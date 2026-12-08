import unittest

from app.fifo_bridge import LineFramer, parse_record


class TestLineFramer(unittest.TestCase):
    def test_complete_lines(self):
        fr = LineFramer()
        lines = fr.feed(b"CHECK,INS-1,OK\nCHECK,INS-2,NG\n")
        self.assertEqual(lines, [b"CHECK,INS-1,OK", b"CHECK,INS-2,NG"])
        self.assertEqual(fr.residual(), b"")

    def test_split_across_chunks(self):
        fr = LineFramer()
        self.assertEqual(fr.feed(b"CHECK,INS-SPL,"), [])
        self.assertEqual(fr.feed(b"OK"), [])
        self.assertEqual(len(fr), len(b"CHECK,INS-SPL,OK"))
        self.assertEqual(fr.feed(b"\n"), [b"CHECK,INS-SPL,OK"])
        self.assertEqual(fr.residual(), b"")

    def test_crlf_tolerated(self):
        fr = LineFramer()
        lines = fr.feed(b"CHECK,INS-1,OK\r\n")
        self.assertEqual(lines, [b"CHECK,INS-1,OK"])

    def test_residual_kept_until_newline(self):
        fr = LineFramer()
        fr.feed(b"CHECK,INS-TRUNC,NG")  # 无换行
        self.assertEqual(fr.residual(), b"CHECK,INS-TRUNC,NG")
        fr.clear()
        self.assertEqual(fr.residual(), b"")

    def test_empty_lines_ignored(self):
        fr = LineFramer()
        self.assertEqual(fr.feed(b"\n\nCHECK,X,OK\n"), [b"CHECK,X,OK"])


class TestParseRecord(unittest.TestCase):
    def test_standard_record(self):
        rec = parse_record(b"CHECK,INS-001,OK")
        self.assertTrue(rec["valid"])
        self.assertEqual(rec["id"], "INS-001")
        self.assertEqual(rec["result"], "OK")
        self.assertEqual(rec["raw"], "CHECK,INS-001,OK")

    def test_result_uppercased_and_note_kept(self):
        rec = parse_record(("check,ins-2,warn,温度偏高").encode("utf-8"))
        self.assertTrue(rec["valid"])
        self.assertEqual(rec["id"], "ins-2")
        self.assertEqual(rec["result"], "WARN")
        self.assertEqual(rec["note"], "温度偏高")

    def test_garbage_line_still_returned_raw(self):
        rec = parse_record(b"not-a-protocol-line")
        self.assertFalse(rec["valid"])
        self.assertIsNone(rec["id"])
        self.assertEqual(rec["raw"], "not-a-protocol-line")


if __name__ == "__main__":
    unittest.main()
