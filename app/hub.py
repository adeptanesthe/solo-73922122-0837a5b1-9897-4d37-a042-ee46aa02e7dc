"""SSE 订阅中心：读线程/API 线程发布，asyncio 队列按连接分发。

每个 SSE 客户端一个无界 :class:`asyncio.Queue`，保证演练期间每条完整结果
对每个订阅端恰好投递一次、顺序与读线程发布顺序一致。
"""

from __future__ import annotations

import asyncio
import collections
import threading
import time
from typing import Optional


class EventHub:
    def __init__(self, history_size: int = 500) -> None:
        self._loop: Optional[asyncio.AbstractEventLoop] = None
        self._subscribers: dict[str, asyncio.Queue] = {}
        self._seq = 0
        self._history: collections.deque[dict] = collections.deque(maxlen=history_size)
        self._seq_lock = threading.Lock()

    def bind_loop(self, loop: asyncio.AbstractEventLoop) -> None:
        self._loop = loop

    def subscribe(self, client_id: str) -> asyncio.Queue:
        """注册一个订阅端；同 client_id 重连时替换旧队列（旧生成器退出时按身份摘除）。"""
        queue: asyncio.Queue = asyncio.Queue()
        self._subscribers[client_id] = queue
        return queue

    def unsubscribe(self, client_id: str, queue: asyncio.Queue) -> None:
        if self._subscribers.get(client_id) is queue:
            self._subscribers.pop(client_id, None)

    def subscriber_info(self) -> list[dict]:
        return [
            {"client": cid, "queue_depth": q.qsize()}
            for cid, q in sorted(self._subscribers.items())
        ]

    def recent(self, limit: int = 200) -> list[dict]:
        items = list(self._history)
        return items[-limit:]

    def publish(self, event: dict) -> int:
        """线程安全发布：分配全局单调 seq，经事件循环回调分发给所有订阅队列。"""
        with self._seq_lock:
            self._seq += 1
            seq = self._seq
        event["seq"] = seq
        event.setdefault("at", time.time())
        self._history.append(event)
        loop = self._loop
        if loop is not None and loop.is_running():
            # 从读线程/API 线程回到事件循环线程执行入队
            loop.call_soon_threadsafe(self._dispatch, event)
        return seq

    def _dispatch(self, event: dict) -> None:
        for queue in list(self._subscribers.values()):
            queue.put_nowait(event)
