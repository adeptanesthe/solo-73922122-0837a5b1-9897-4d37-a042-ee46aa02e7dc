"""FastAPI 入口：SSE 双客户端、状态查询、同进程热修/回退控制。

启动（容器内）::

    uvicorn app.main:app --host 0.0.0.0 --port 8000

环境变量：
    FIFO_PATH   FIFO 路径（默认 /data/inspect.fifo）
    APP_MODE    初始等待策略 busy（默认，复现缺陷）| blocking（热修）
    ARTIFACT_DIR 演练产物目录（仅展示用）
"""

from __future__ import annotations

import asyncio
import json
import logging
import os
import time
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Literal

from fastapi import FastAPI, Query
from fastapi.responses import FileResponse, JSONResponse, StreamingResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel, Field

from .fifo_bridge import MODE_BUSY, MODE_BLOCKING, FifoBridge, ensure_fifo
from .hub import EventHub

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)-7s %(name)s: %(message)s",
)
log = logging.getLogger("fifo-drill")

FIFO_PATH = os.environ.get("FIFO_PATH", "/data/inspect.fifo")
APP_MODE = os.environ.get("APP_MODE", MODE_BUSY)
ARTIFACT_DIR = os.environ.get("ARTIFACT_DIR", "/artifacts")
STATIC_DIR = Path(__file__).resolve().parent / "static"

hub = EventHub(history_size=500)
bridge: FifoBridge | None = None


@asynccontextmanager
async def lifespan(app: FastAPI):
    global bridge
    ensure_fifo(FIFO_PATH)
    hub.bind_loop(asyncio.get_running_loop())
    bridge = FifoBridge(FIFO_PATH, on_event=hub.publish, initial_mode=APP_MODE)
    bridge.start()
    log.info("ready: FIFO_PATH=%s APP_MODE=%s artifact_dir=%s", FIFO_PATH, APP_MODE, ARTIFACT_DIR)
    try:
        yield
    finally:
        if bridge is not None:
            bridge.stop()


app = FastAPI(
    title="产线换班 FIFO 空读热修演练",
    description="FastAPI + Linux FIFO + SSE：忙读缺陷复现、同进程热修/回退、拆行/断开/续报",
    version="1.0.0",
    lifespan=lifespan,
)

if STATIC_DIR.is_dir():
    app.mount("/static", StaticFiles(directory=str(STATIC_DIR)), name="static")


class StrategyIn(BaseModel):
    mode: Literal["busy", "blocking"] = Field(..., description="busy=缺陷忙读基线；blocking=阻塞等待热修")


def _sse_frame(event: dict) -> bytes:
    payload = json.dumps(event, ensure_ascii=False, separators=(",", ":"))
    lines = []
    if event.get("seq") is not None:
        lines.append(f"id: {event['seq']}")
    lines.append(f"event: {event.get('type', 'message')}")
    lines.append(f"data: {payload}")
    return ("\n".join(lines) + "\n\n").encode("utf-8")


@app.get("/", include_in_schema=False)
async def index():
    return FileResponse(str(STATIC_DIR / "index.html"))


@app.get("/healthz")
async def healthz():
    return {
        "ok": True,
        "service": "fifo-shift-drill",
        "mode": bridge.mode if bridge else None,
        "fifo_path": FIFO_PATH,
    }


@app.get("/api/state")
async def api_state():
    state = bridge.snapshot() if bridge else {"mode": None}
    state["subscribers"] = hub.subscriber_info()
    state["server_time"] = time.time()
    return state


@app.get("/api/events")
async def api_events(limit: int = Query(200, ge=1, le=1000)):
    return {"events": hub.recent(limit)}


@app.post("/api/strategy")
async def set_strategy(body: StrategyIn):
    if bridge is None:
        return JSONResponse({"ok": False, "error": "bridge not ready"}, status_code=503)
    state = bridge.switch_mode(body.mode)
    state["subscribers"] = hub.subscriber_info()
    return {"ok": True, "state": state}


@app.post("/api/hotfix")
async def hotfix():
    """同进程热修：切换到阻塞等待策略（不重启、SSE 连接不断）。"""
    if bridge is None:
        return JSONResponse({"ok": False, "error": "bridge not ready"}, status_code=503)
    state = bridge.switch_mode(MODE_BLOCKING)
    state["subscribers"] = hub.subscriber_info()
    return {"ok": True, "action": "hotfix", "state": state}


@app.post("/api/rollback")
async def rollback():
    """同进程回退：恢复 busy 忙读基线。"""
    if bridge is None:
        return JSONResponse({"ok": False, "error": "bridge not ready"}, status_code=503)
    state = bridge.switch_mode(MODE_BUSY)
    state["subscribers"] = hub.subscriber_info()
    return {"ok": True, "action": "rollback", "state": state}


@app.get("/sse")
async def sse(client: str = Query("anon", min_length=1, max_length=64)):
    queue = hub.subscribe(client)
    hello = {
        "type": "hello",
        "client": client,
        "server_time": time.time(),
        "mode": bridge.mode if bridge else None,
        "fifo_path": FIFO_PATH,
    }

    async def event_stream():
        yield _sse_frame(hello)
        try:
            while True:
                try:
                    event = await asyncio.wait_for(queue.get(), timeout=15.0)
                except asyncio.TimeoutError:
                    # SSE 注释帧作为心跳，防止中间代理断连
                    yield b": keepalive\n\n"
                    continue
                yield _sse_frame(event)
        except asyncio.CancelledError:
            raise
        finally:
            hub.unsubscribe(client, queue)

    return StreamingResponse(
        event_stream(),
        media_type="text/event-stream",
        headers={
            "Cache-Control": "no-cache",
            "Connection": "keep-alive",
            "X-Accel-Buffering": "no",
        },
    )
