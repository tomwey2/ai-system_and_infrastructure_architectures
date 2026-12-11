# api.py
import asyncio
import logging
import uuid
from contextlib import asynccontextmanager
from typing import AsyncIterator

from fastapi import FastAPI, Header, HTTPException, Request, status
from fastapi.responses import StreamingResponse
from redis.asyncio import ConnectionPool, Redis

from redis_streams_plus_sse.shared import (
    COMMAND_STREAM,
    COMMAND_STREAM_MAXLEN,
    EVENT_STREAM_TTL_SECONDS,
    REDIS_URL,
    SSE_HEARTBEAT_MS,
    TERMINAL_EVENTS,
    RunCreateRequest,
    RunCreateResponse,
    control_key,
    event_stream_key,
    meta_key,
    validate_stream_id,
)

logging.basicConfig(level=logging.INFO, format="%(asctime)s [API] %(levelname)s %(message)s")
logger = logging.getLogger(__name__)


@asynccontextmanager
async def lifespan(app: FastAPI):
    pool = ConnectionPool.from_url(
        REDIS_URL,
        decode_responses=True,
        max_connections=200,  # Dimensionieren nach max. parallelen SSE-Streams pro Instanz
    )
    app.state.redis = Redis(connection_pool=pool)
    yield
    await app.state.redis.aclose()


app = FastAPI(title="AI Workflow Stateless Bridge", lifespan=lifespan)


def format_sse(event_id: str, event_type: str, data: str) -> str:
    """Formatiert einen Eintrag exakt nach SSE-Spezifikation."""
    return f"id: {event_id}\nevent: {event_type}\ndata: {data}\n\n"


@app.post(
    "/api/v1/runs",
    response_model=RunCreateResponse,
    status_code=status.HTTP_202_ACCEPTED,
)
async def create_run(payload: RunCreateRequest, request: Request):
    redis: Redis = request.app.state.redis

    # Einfacher Backpressure-Schutz gegen überlaufende Worker-Queues
    queue_len = await redis.xlen(COMMAND_STREAM)
    if queue_len >= COMMAND_STREAM_MAXLEN:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="System ausgelastet. Bitte später erneut versuchen.",
        )

    run_id = uuid.uuid4().hex

    # In Produktion: Persistenter INSERT in PostgreSQL (status='QUEUED', owner_id=...)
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


@app.post("/api/v1/runs/{run_id}/cancel", status_code=status.HTTP_202_ACCEPTED)
async def cancel_run(run_id: str, request: Request):
    redis: Redis = request.app.state.redis
    if not await redis.exists(meta_key(run_id)):
        raise HTTPException(status_code=404, detail="Run nicht gefunden")

    await redis.set(control_key(run_id), "CANCEL", ex=EVENT_STREAM_TTL_SECONDS)
    return {"run_id": run_id, "cancel_requested": True}


@app.get("/api/v1/runs/{run_id}/events")
async def stream_run_events(
    run_id: str,
    request: Request,
    last_event_id: str | None = Header(default=None, alias="Last-Event-ID"),
):
    redis: Redis = request.app.state.redis

    # In Produktion: Auth-Prüfung (gehört run_id dem angemeldeten Nutzer?) + DB-Check
    meta = await redis.hgetall(meta_key(run_id))
    if not meta:
        raise HTTPException(status_code=404, detail="Run nicht gefunden oder abgelaufen")

    try:
        cursor = validate_stream_id(last_event_id)
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc

    stream_key = event_stream_key(run_id)

    async def event_generator() -> AsyncIterator[str]:
        nonlocal cursor
        try:
            # Initialer SSE-Retry-Hinweis für den Browser (3 Sekunden Backoff)
            yield "retry: 3000\n\n"

            while True:
                if await request.is_disconnected():
                    logger.info("Client hat SSE getrennt (run_id=%s)", run_id)
                    break

                # XREAD liefert strikt Einträge mit ID > cursor (exklusiv).
                # Bei '0-0' werden alle bisherigen Events ab Start nachgeliefert.
                entries = await redis.xread(
                    streams={stream_key: cursor},
                    count=50,
                    block=SSE_HEARTBEAT_MS,
                )

                if not entries:
                    # Timeout ohne neue Events -> SSE-Kommentar als Keepalive senden
                    yield ": keepalive\n\n"
                    continue

                _, messages = entries[0]
                for entry_id, fields in messages:
                    cursor = entry_id
                    event_type = fields.get("type", "message")
                    data = fields.get("data", "{}")

                    yield format_sse(entry_id, event_type, data)

                    if event_type in TERMINAL_EVENTS:
                        logger.info("Terminales Event '%s' ausgeliefert (run_id=%s)", event_type, run_id)
                        return

        except asyncio.CancelledError:
            logger.info("SSE-Stream abgebrochen (run_id=%s)", run_id)
            raise

    return StreamingResponse(
        event_generator(),
        media_type="text/event-stream",
        headers={
            "Cache-Control": "no-cache, no-transform",
            "Connection": "keep-alive",
            "X-Accel-Buffering": "no",  # Verhindert Pufferung in Nginx / Cloud Proxies
        },
    )
