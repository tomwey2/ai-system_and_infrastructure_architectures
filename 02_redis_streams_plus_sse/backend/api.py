# backend/api.py
import asyncio
import logging
import uuid
from collections.abc import AsyncIterator
from typing import cast

from fastapi import APIRouter, Header, HTTPException, Request, status
from fastapi.responses import StreamingResponse
from redis.asyncio import Redis

from shared import (
    COMMAND_STREAM,
    COMMAND_STREAM_MAXLEN,
    EVENT_STREAM_TTL_SECONDS,
    SSE_HEARTBEAT_MS,
    TERMINAL_EVENTS,
    RunCreateRequest,
    RunCreateResponse,
    RunStatusResponse,
    StreamReadBatch,
    control_key,
    event_stream_key,
    meta_key,
    validate_stream_id,
)

logger = logging.getLogger(__name__)

router = APIRouter()


def format_sse(event_id: str, event_type: str, data: str) -> str:
    """Format an entry strictly according to the Server-Sent Events (SSE) specification."""
    return f"id: {event_id}\nevent: {event_type}\ndata: {data}\n\n"


@router.post(
    "/api/v1/runs",
    response_model=RunCreateResponse,
    status_code=status.HTTP_202_ACCEPTED,
)
async def create_run(payload: RunCreateRequest, request: Request):
    redis: Redis = request.app.state.redis

    # Basic backpressure protection against overflowing worker queues
    queue_len = await redis.xlen(COMMAND_STREAM)
    if queue_len >= COMMAND_STREAM_MAXLEN:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="System overloaded. Please try again later.",
        )

    run_id = uuid.uuid4().hex

    # In production: persist this record in PostgreSQL (status='QUEUED', owner_id=...)
    await redis.hset(meta_key(run_id), mapping={"status": "QUEUED", "model": payload.model})
    await redis.expire(meta_key(run_id), EVENT_STREAM_TTL_SECONDS * 2)

    await redis.xadd(
        COMMAND_STREAM,
        fields={
            "run_id": run_id,
            "prompt": payload.prompt,
            "model": payload.model,
        },
        maxlen=COMMAND_STREAM_MAXLEN,
        approximate=True,
    )

    return RunCreateResponse(
        run_id=run_id,
        status="QUEUED",
        stream_url=f"/api/v1/runs/{run_id}/events",
    )


@router.get("/api/v1/runs/{run_id}", response_model=RunStatusResponse)
async def get_run_status(run_id: str, request: Request):
    """Fallback endpoint to retrieve run state and final result (e.g., after Redis TTL expiry)."""
    redis: Redis = request.app.state.redis

    # In production: query PostgreSQL and verify user ownership
    meta = await redis.hgetall(meta_key(run_id))
    if not meta:
        raise HTTPException(status_code=404, detail="Run not found or expired")

    return RunStatusResponse(
        run_id=run_id,
        status=meta.get("status", "UNKNOWN"),
        model=meta.get("model"),
        result=meta.get("result"),
        error=meta.get("error"),
    )


@router.post("/api/v1/runs/{run_id}/cancel", status_code=status.HTTP_202_ACCEPTED)
async def cancel_run(run_id: str, request: Request):
    redis: Redis = request.app.state.redis
    if not await redis.exists(meta_key(run_id)):
        raise HTTPException(status_code=404, detail="Run not found")

    await redis.set(control_key(run_id), "CANCEL", ex=EVENT_STREAM_TTL_SECONDS)
    return {"run_id": run_id, "cancel_requested": True}


@router.get("/api/v1/runs/{run_id}/events")
async def stream_run_events(
    run_id: str,
    request: Request,
    last_event_id: str | None = Header(default=None, alias="Last-Event-ID"),
):
    redis: Redis = request.app.state.redis

    # In production: authenticate user and verify run ownership against PostgreSQL
    meta = await redis.hgetall(meta_key(run_id))
    if not meta:
        raise HTTPException(status_code=404, detail="Run not found or expired")

    try:
        cursor = validate_stream_id(last_event_id)
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc

    stream_key = event_stream_key(run_id)

    async def event_generator() -> AsyncIterator[str]:
        nonlocal cursor
        try:
            # Initial SSE retry hint for the client (3-second backoff)
            yield "retry: 3000\n\n"

            while True:
                if await request.is_disconnected():
                    logger.info("Client disconnected from SSE stream (run_id=%s)", run_id)
                    break

                # XREAD strictly returns entries with ID > cursor (exclusive).
                # Passing '0-0' replays all events emitted since the start of the run.
                raw_entries = await redis.xread(
                    streams={stream_key: cursor},
                    count=50,
                    block=SSE_HEARTBEAT_MS,
                )

                if not raw_entries:
                    # Timeout with no new events -> send SSE comment as keepalive
                    yield ": keepalive\n\n"
                    continue

                entries = cast(StreamReadBatch, raw_entries)
                _, messages = entries[0]
                for entry_id, fields in messages:
                    cursor = entry_id
                    event_type = fields.get("type", "message")
                    data = fields.get("data", "{}")

                    yield format_sse(entry_id, event_type, data)

                    if event_type in TERMINAL_EVENTS:
                        logger.info("Delivered terminal event '%s' (run_id=%s)", event_type, run_id)
                        return

        except asyncio.CancelledError:
            logger.info("SSE stream cancelled (run_id=%s)", run_id)
            raise

    return StreamingResponse(
        event_generator(),
        media_type="text/event-stream",
        headers={
            "Cache-Control": "no-cache, no-transform",
            "Connection": "keep-alive",
            "X-Accel-Buffering": "no",  # Disable buffering in Nginx / cloud reverse proxies
        },
    )
