"""FastAPI application for the storage-replication ring drill."""

from __future__ import annotations

import asyncio
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any

from fastapi import FastAPI, HTTPException
from fastapi.responses import FileResponse
from pydantic import BaseModel, Field

from .engine import (
    N_SWITCHES,
    QUEUE_MAX,
    QUEUE_MIN,
    SWITCHES,
    RingEngine,
    ValidationError,
    build_sample_engine,
)

STATIC_DIR = Path(__file__).resolve().parent.parent / "static"

_engine: RingEngine | None = None
_engine_lock = asyncio.Lock()


@asynccontextmanager
async def lifespan(_app: FastAPI):
    yield
    global _engine
    if _engine is not None:
        _engine.close()
        _engine = None


app = FastAPI(
    title="存储复制环网演练", version="1.0.0", lifespan=lifespan
)


class ResetRequest(BaseModel):
    queues: list[int] = Field(
        default_factory=lambda: [2, 2, 2],
        description="每个出口的队列位数量，长度 3，取值 1-4",
    )
    sample: bool = Field(True, description="是否装入内置样例（每台 3 帧）")


class SubmitRequest(BaseModel):
    source: int = Field(..., ge=0, lt=N_SWITCHES, description="源端交换机下标 0/1/2")
    body: str = Field(..., min_length=1, max_length=4096, description="帧正文")
    frame_id: str | None = Field(default=None, max_length=128, description="可选帧编号")


class DelayRequest(BaseModel):
    egresses: list[int] = Field(
        ...,
        min_length=1,
        max_length=2,
        description="下一份数据报延到重试时才读取的出口（接收方）下标，1 或 2 个",
    )


def _require_engine() -> RingEngine:
    if _engine is None:
        raise HTTPException(status_code=409, detail="请先初始化演练")
    return _engine


def _get_engine() -> RingEngine:
    global _engine
    if _engine is None:
        _engine = build_sample_engine()
    return _engine


def _snapshot(engine: RingEngine, include_trace: bool = True) -> dict[str, Any]:
    with engine.lock:
        snap = engine.snapshot()
        if include_trace:
            snap["frame_trace"] = engine.frame_trace()
        snap["order_violations"] = engine.order_violations()
        snap["done"] = not engine.has_work()
        snap["constraints"] = {
            "queues_min": QUEUE_MIN,
            "queues_max": QUEUE_MAX,
            "switches": list(SWITCHES),
            "hop_limit": 2,
            "max_frames_per_egress_per_tick": 1,
            "receive_window_seconds": engine.receive_window,
        }
    return snap


def _stop_reason(report: Any) -> str | None:
    """Why a multi-tick run should pause after this report, if at all."""
    if report.timeout_blocked:
        return "timeout_blocked"
    if report.stalled:
        return "stalled"
    return None


@app.get("/")
def index() -> FileResponse:
    return FileResponse(STATIC_DIR / "index.html")


@app.get("/api/state")
def state() -> dict[str, Any]:
    return _snapshot(_get_engine())


@app.post("/api/reset")
async def reset(req: ResetRequest) -> dict[str, Any]:
    global _engine
    if len(req.queues) != N_SWITCHES:
        raise HTTPException(status_code=400, detail="queues 必须包含 3 个容量")
    async with _engine_lock:
        try:
            new_engine = (
                build_sample_engine(queues=req.queues)
                if req.sample
                else RingEngine(queues=req.queues)
            )
        except ValidationError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc
        if _engine is not None:
            _engine.close()
        _engine = new_engine
        return _snapshot(_engine)


@app.post("/api/submit")
async def submit(req: SubmitRequest) -> dict[str, Any]:
    engine = _require_engine()
    async with _engine_lock:
        with engine.lock:
            try:
                frame = engine.submit(req.source, req.body, frame_id=req.frame_id)
            except ValidationError as exc:
                raise HTTPException(status_code=400, detail=str(exc)) from exc
            return {
                "frame": frame.to_dict(),
                "pending": [len(p) for p in engine.pending],
            }


@app.post("/api/tick")
async def tick(steps: int = 1) -> dict[str, Any]:
    """Advance the ring. ``steps`` may be 1..20 (single-step UI uses 1).

    A tick with link time-outs but zero receipts sets ``timeout_blocked``;
    the run pauses there and the next call resumes from the existing queues.
    """
    if not (1 <= steps <= 20):
        raise HTTPException(status_code=400, detail="steps 必须在 1..20")
    engine = _require_engine()
    reports = []
    stop_reason: str | None = None
    async with _engine_lock:
        for _ in range(steps):
            with engine.lock:
                if not engine.has_work():
                    break
                report = engine.tick()
            reports.append(report.to_dict())
            stop_reason = _stop_reason(report)
            if stop_reason is not None:
                break
        snap = _snapshot(engine)
    return {"reports": reports, "state": snap, "stop_reason": stop_reason}


@app.post("/api/fault/delay")
async def set_delay(req: DelayRequest) -> dict[str, Any]:
    """Arm one or two receiver egresses whose next datagram is read only on
    the retry (delayed-read fault injection)."""
    engine = _require_engine()
    async with _engine_lock:
        with engine.lock:
            try:
                armed = engine.set_delay_egresses(req.egresses)
            except ValidationError as exc:
                raise HTTPException(status_code=400, detail=str(exc)) from exc
        snap = _snapshot(engine)
    return {"delay_egresses": armed, "state": snap}


@app.post("/api/fault/clear")
async def clear_delay() -> dict[str, Any]:
    """Disarm every delayed-read fault."""
    engine = _require_engine()
    async with _engine_lock:
        with engine.lock:
            engine.clear_delay_egresses()
        snap = _snapshot(engine)
    return {"delay_egresses": [], "state": snap}


@app.post("/api/run-sample")
async def run_sample(
    max_ticks: int = 8, queues: list[int] | None = None
) -> dict[str, Any]:
    """Reset the built-in sample and run it until done or ``max_ticks``."""
    global _engine
    if not (1 <= max_ticks <= 200):
        raise HTTPException(status_code=400, detail="max_ticks 必须在 1..200")
    caps = queues if queues is not None else [2, 2, 2]
    async with _engine_lock:
        try:
            new_engine = build_sample_engine(queues=caps)
        except ValidationError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc
        if _engine is not None:
            _engine.close()
        _engine = new_engine
        with _engine.lock:
            reports = []
            stop_reason: str | None = None
            for _ in range(max_ticks):
                if not _engine.has_work():
                    break
                report = _engine.tick()
                reports.append(report.to_dict())
                stop_reason = _stop_reason(report)
                if stop_reason is not None:
                    break
        snap = _snapshot(_engine)
    within = snap["done"] and len(reports) <= 8
    return {
        "reports": reports,
        "state": snap,
        "delivered": snap["delivered_count"],
        "ticks_used": len(reports),
        "within_8_ticks": within,
        "stop_reason": stop_reason,
    }
