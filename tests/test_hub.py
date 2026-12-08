import asyncio
import unittest

from app.hub import EventHub


class TestEventHub(unittest.TestCase):
    def test_fanout_seq_and_unsubscribe(self):
        async def scenario():
            hub = EventHub()
            hub.bind_loop(asyncio.get_running_loop())
            q_a = hub.subscribe("A")
            q_b = hub.subscribe("B")

            hub.publish({"type": "line", "raw": "first"})
            await asyncio.sleep(0.05)
            e_a = await asyncio.wait_for(q_a.get(), timeout=1)
            e_b = await asyncio.wait_for(q_b.get(), timeout=1)
            self.assertEqual(e_a["seq"], 1)
            self.assertEqual(e_b["seq"], 1)
            self.assertEqual(e_a["raw"], "first")

            hub.unsubscribe("A", q_a)
            hub.publish({"type": "round_end"})
            await asyncio.sleep(0.05)
            self.assertTrue(q_a.empty(), "unsubscribed client must not receive later events")
            self.assertFalse(q_b.empty())
            self.assertEqual((await q_b.get())["type"], "round_end")

            # 历史缓冲可查
            recent = hub.recent(10)
            self.assertEqual([e["type"] for e in recent], ["line", "round_end"])

        asyncio.run(scenario())

    def test_thread_safe_publish_from_other_thread(self):
        async def scenario():
            hub = EventHub()
            hub.bind_loop(asyncio.get_running_loop())
            q = hub.subscribe("A")

            def worker():
                for i in range(50):
                    hub.publish({"type": "line", "i": i})

            import threading
            t = threading.Thread(target=worker)
            t.start()
            t.join()
            got = []
            for _ in range(50):
                got.append(await asyncio.wait_for(q.get(), timeout=2))
            self.assertEqual([e["i"] for e in got], list(range(50)))
            self.assertEqual([e["seq"] for e in got], list(range(1, 51)))

        asyncio.run(scenario())


if __name__ == "__main__":
    unittest.main()
