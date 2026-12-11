# backend/api.py
import asyncio
import json
import logging
import time
import uuid
from collections.abc import AsyncGenerator, AsyncIterator
from contextlib import asynccontextmanager

import httpx
from fastapi import FastAPI, HTTPException, Request, status
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import StreamingResponse

from .provider import (
    LLMProvider,
    MockLLMProvider,
    OpenAICompatibleProvider,
    UpstreamProviderError,
    retrieve_context,
)
from .schemas import (
    CORS_ORIGINS,
    DISCONNECT_POLL_SECONDS,
    LLM_API_KEY,
    LLM_BASE_URL,
    MAX_CONCURRENT_STREAMS,
    SSE_KEEPALIVE_SECONDS,
    STREAM_TIMEOUT_SECONDS,
    TTFT_TIMEOUT_SECONDS,
    ChatStreamRequest,
    EventType,
    HealthResponse,
)

logging.basicConfig(level=logging.INFO, format="%(asctime)s [BFF] %(levelname)s %(message)s")
logger = logging.getLogger(__name__)


@asynccontextmanager
async def lifespan(app: FastAPI):
    http_client = httpx.AsyncClient(
        timeout=httpx.Timeout(
            connect=5.0,
            read=TTFT_TIMEOUT_SECONDS,
            write=10.0,
            pool=5.0,
        ),
        limits=httpx.Limits(
            max_connections=MAX_CONCURRENT_STREAMS + 10,
            max_keepalive_connections=MAX_CONCURRENT_STREAMS,
        ),
    )

    if LLM_API_KEY:
        provider: LLMProvider = OpenAICompatibleProvider(
            client=http_client,
            base_url=LLM_BASE_URL,
            api_key=LLM_API_KEY,
        )
        logger.info("Configured upstream provider: openai-compatible (%s)", LLM_BASE_URL)
    else:
        provider = MockLLMProvider()
        logger.info("Configured upstream provider: mock (set LLM_API_KEY to use a live API)")

    app.state.http_client = http_client
    app.state.provider = provider
    app.state.active_streams = 0

    try:
        yield
    finally:
        await http_client.aclose()


app = FastAPI(title="Direct Streaming BFF / API Proxy", lifespan=lifespan)

# Allow the independently hosted static frontend (e.g., localhost:3000 or a CDN origin) to call the API.
app.add_middleware(
    CORSMiddleware,
    allow_origins=CORS_ORIGINS,
    allow_methods=["GET", "POST", "OPTIONS"],
    allow_headers=["Content-Type", "Authorization"],
    expose_headers=["X-Request-ID"],
)


def format_sse(event_type: EventType, payload: dict) -> str:
    """
    Format a Server-Sent Event frame.
    Intentionally omits `id:` because Direct Streaming has no replay log or Last-Event-ID support:
    if the HTTP connection drops, the run is aborted rather than resumed.
    """
    return f"event: {event_type.value}\ndata: {json.dumps(payload, ensure_ascii=False)}\n\n"


async def _next_token(stream: AsyncGenerator[str, None]) -> str:
    """Wrap anext() in a coroutine so asyncio.create_task() works across Python 3.12+."""
    return await anext(stream)


@app.get("/health", response_model=HealthResponse)
async def health(request: Request) -> HealthResponse:
    provider: LLMProvider = request.app.state.provider
    return HealthResponse(
        status="ok",
        provider=provider.name,
        active_streams=request.app.state.active_streams,
        max_concurrent_streams=MAX_CONCURRENT_STREAMS,
    )


@app.post("/api/v1/chat/stream")
async def stream_chat(payload: ChatStreamRequest, request: Request) -> StreamingResponse:
    """
    Single-hop synchronous streaming endpoint (BFF pattern).
    Accepts a chat prompt over POST, optionally injects fast RAG context, opens a direct
    upstream stream to the LLM provider, and relays chunks 1:1 over SSE.
    """
    # In production: verify caller authentication (JWT/session) and per-user rate limits here.

    # Admission control: each open SSE stream holds an active connection and upstream quota.
    # Enforce the ceiling before returning StreamingResponse so excess load gets HTTP 503.
    if request.app.state.active_streams >= MAX_CONCURRENT_STREAMS:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="Too many concurrent streams. Please retry shortly.",
            headers={"Retry-After": "1"},
        )

    request.app.state.active_streams += 1
    request_id = uuid.uuid4().hex
    provider: LLMProvider = request.app.state.provider

    async def event_generator() -> AsyncIterator[str]:
        started_at = time.monotonic()
        last_emit = started_at
        ttft_ms: int | None = None
        chunks_sent = 0
        output_parts: list[str] = []
        finish_reason = "completed"

        upstream: AsyncGenerator[str, None] | None = None
        next_token_task: asyncio.Task[str] | None = None

        try:
            yield format_sse(
                EventType.MESSAGE_STARTED,
                {
                    "request_id": request_id,
                    "model": payload.model,
                    "provider": provider.name,
                },
            )
            last_emit = time.monotonic()

            messages: list[dict[str, str]] = [
                {"role": "system", "content": "You are a concise, helpful AI assistant."}
            ]

            # Optional fast single-step RAG lookup (must stay sub-second to protect TTFT)
            if payload.include_context:
                docs = await retrieve_context(payload.prompt)
                if await request.is_disconnected():
                    finish_reason = "client_disconnected"
                    logger.info("Client disconnected after retrieval (request_id=%s)", request_id)
                    return

                context_block = "\n".join(f"- [{d['source']}] {d['snippet']}" for d in docs)
                messages.append({"role": "system", "content": f"Retrieved context:\n{context_block}"})
                yield format_sse(
                    EventType.CONTEXT_RETRIEVED,
                    {
                        "request_id": request_id,
                        "sources": [d["source"] for d in docs],
                        "count": len(docs),
                    },
                )
                last_emit = time.monotonic()

            messages.extend(m.model_dump() for m in payload.history)
            messages.append({"role": "user", "content": payload.prompt})

            upstream = provider.stream_completion(messages, payload.model, request_id)
            stream_started_at = time.monotonic()

            while True:
                if await request.is_disconnected():
                    finish_reason = "client_disconnected"
                    logger.info(
                        "Client disconnected -> aborting upstream stream (request_id=%s, chunks=%d)",
                        request_id,
                        chunks_sent,
                    )
                    break

                # Keep the pending read task across poll ticks so keepalive/disconnect checks
                # never cancel an in-flight upstream read prematurely.
                if next_token_task is None:
                    next_token_task = asyncio.create_task(_next_token(upstream))

                now = time.monotonic()
                total_remaining = STREAM_TIMEOUT_SECONDS - (now - started_at)
                if total_remaining <= 0:
                    finish_reason = "timeout"
                    logger.warning("Stream hit hard request timeout (request_id=%s)", request_id)
                    yield format_sse(
                        EventType.MESSAGE_ERROR,
                        {
                            "request_id": request_id,
                            "code": "stream_timeout",
                            "message": f"Request exceeded {STREAM_TIMEOUT_SECONDS:.1f}s streaming limit.",
                        },
                    )
                    break

                if ttft_ms is None:
                    ttft_remaining = TTFT_TIMEOUT_SECONDS - (now - stream_started_at)
                    if ttft_remaining <= 0:
                        finish_reason = "ttft_timeout"
                        logger.warning("Upstream TTFT timeout exceeded (request_id=%s)", request_id)
                        yield format_sse(
                            EventType.MESSAGE_ERROR,
                            {
                                "request_id": request_id,
                                "code": "ttft_timeout",
                                "message": f"No first token received within {TTFT_TIMEOUT_SECONDS:.1f}s.",
                            },
                        )
                        break
                    wait_s = min(DISCONNECT_POLL_SECONDS, total_remaining, ttft_remaining)
                else:
                    wait_s = min(DISCONNECT_POLL_SECONDS, total_remaining)

                done, _ = await asyncio.wait({next_token_task}, timeout=wait_s)
                if not done:
                    if time.monotonic() - last_emit >= SSE_KEEPALIVE_SECONDS:
                        yield ": keepalive\n\n"
                        last_emit = time.monotonic()
                    continue

                task = next_token_task
                next_token_task = None
                try:
                    token = task.result()
                except StopAsyncIteration:
                    break

                if ttft_ms is None:
                    ttft_ms = int((time.monotonic() - started_at) * 1000)

                output_parts.append(token)
                yield format_sse(
                    EventType.LLM_DELTA,
                    {"request_id": request_id, "index": chunks_sent, "delta": token},
                )
                chunks_sent += 1
                last_emit = time.monotonic()

            if finish_reason == "completed":
                total_ms = int((time.monotonic() - started_at) * 1000)
                yield format_sse(
                    EventType.MESSAGE_COMPLETED,
                    {
                        "request_id": request_id,
                        "finish_reason": finish_reason,
                        "chunks": chunks_sent,
                        "ttft_ms": ttft_ms,
                        "total_ms": total_ms,
                    },
                )

        except asyncio.CancelledError:
            finish_reason = "client_disconnected"
            logger.info("SSE response cancelled by server/client (request_id=%s)", request_id)
            raise
        except UpstreamProviderError as exc:
            finish_reason = "upstream_error"
            logger.warning("Upstream LLM error (request_id=%s): %s", request_id, exc)
            # HTTP 200 OK headers are already flushed; surface mid-stream errors via a typed SSE frame.
            yield format_sse(
                EventType.MESSAGE_ERROR,
                {
                    "request_id": request_id,
                    "code": "upstream_error",
                    "message": "Upstream LLM provider failed to complete the stream.",
                },
            )
        except Exception:
            finish_reason = "internal_error"
            logger.exception("Unexpected error during direct stream (request_id=%s)", request_id)
            yield format_sse(
                EventType.MESSAGE_ERROR,
                {
                    "request_id": request_id,
                    "code": "internal_error",
                    "message": "Internal streaming error.",
                },
            )
        finally:
            # 1. Cancel or drain any pending read task before closing the async generator.
            if next_token_task is not None:
                if not next_token_task.done():
                    next_token_task.cancel()
                try:
                    await next_token_task
                except (asyncio.CancelledError, StopAsyncIteration, Exception):
                    pass

            # 2. Always close the upstream stream so the LLM provider stops generating tokens.
            if upstream is not None:
                try:
                    await upstream.aclose()
                except Exception:
                    logger.debug("Ignoring error while closing upstream stream (request_id=%s)", request_id)

            # 3. Release concurrency slot and emit post-stream usage telemetry.
            request.app.state.active_streams = max(0, request.app.state.active_streams - 1)
            total_ms = int((time.monotonic() - started_at) * 1000)
            full_output = "".join(output_parts)

            # In production: persist completed turn and token/cost telemetry asynchronously to PostgreSQL.
            logger.info(
                "Stream finished (request_id=%s, reason=%s, chunks=%d, chars=%d, ttft_ms=%s, total_ms=%d)",
                request_id,
                finish_reason,
                chunks_sent,
                len(full_output),
                ttft_ms,
                total_ms,
            )

    return StreamingResponse(
        event_generator(),
        media_type="text/event-stream",
        headers={
            "Cache-Control": "no-cache, no-transform",
            "Connection": "keep-alive",
            "X-Accel-Buffering": "no",  # Disable buffering in Nginx / cloud reverse proxies
            "X-Request-ID": request_id,
        },
    )
