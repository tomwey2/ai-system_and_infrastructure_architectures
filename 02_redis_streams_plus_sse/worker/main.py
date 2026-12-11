# worker/main.py
import asyncio
import json
import logging
import os
import signal
import socket
import time
from collections.abc import AsyncIterator
from typing import cast

from redis.asyncio import Redis
from redis.exceptions import ResponseError

from shared import (
    COMMAND_STREAM,
    DLQ_STREAM,
    EVENT_STREAM_MAXLEN,
    EVENT_STREAM_TTL_SECONDS,
    REDIS_URL,
    WORKER_GROUP,
    EventType,
    StreamReadBatch,
    control_key,
    event_stream_key,
    meta_key,
)

logging.basicConfig(level=logging.INFO, format="%(asctime)s [WORKER] %(levelname)s %(message)s")
logger = logging.getLogger(__name__)

CONSUMER_NAME = f"{socket.gethostname()}-{os.getpid()}"
MAX_RETRIES = 3
RECLAIM_IDLE_MS = 60_000  # Consider a job orphaned after 60s without XACK


class RunCancelledError(Exception):
    """Internal signal raised when a user cancels an active run."""


class TokenBatcher:
    """
    Buffers streamed LLM tokens and flushes them as batched Redis stream entries
    once either `max_tokens` is reached or `flush_interval_s` has elapsed.
    """

    def __init__(
        self,
        redis: Redis,
        run_id: str,
        step: str,
        max_tokens: int = 8,
        flush_interval_s: float = 0.05,
    ):
        self.redis = redis
        self.run_id = run_id
        self.step = step
        self.max_tokens = max_tokens
        self.flush_interval_s = flush_interval_s
        self._buffer: list[str] = []
        self._chunk_index = 0
        self._last_flush = time.monotonic()

    async def add(self, token: str) -> None:
        self._buffer.append(token)
        elapsed = time.monotonic() - self._last_flush
        if len(self._buffer) >= self.max_tokens or elapsed >= self.flush_interval_s:
            await self.flush()

    async def flush(self) -> None:
        if not self._buffer:
            return
        delta = "".join(self._buffer)
        self._buffer.clear()
        self._last_flush = time.monotonic()

        await emit_event(
            self.redis,
            self.run_id,
            EventType.LLM_DELTA,
            {"run_id": self.run_id, "step": self.step, "index": self._chunk_index, "delta": delta},
        )
        self._chunk_index += 1


async def emit_event(redis: Redis, run_id: str, event_type: EventType, payload: dict) -> str:
    return await redis.xadd(
        event_stream_key(run_id),
        fields={"type": event_type.value, "data": json.dumps(payload, ensure_ascii=False)},
        maxlen=EVENT_STREAM_MAXLEN,
        approximate=True,
    )


async def check_cancelled(redis: Redis, run_id: str) -> None:
    if await redis.get(control_key(run_id)) == "CANCEL":
        raise RunCancelledError()


async def mock_llm_stream(prompt: str) -> AsyncIterator[str]:
    """
    Placeholder for a real LLM client (e.g., LiteLLM, OpenAI SDK, or LangGraph astream_events).
    Simulates token-by-token streaming with realistic latency.
    """
    response_text = (
        f"Analysis for '{prompt[:40]}': "
        "Decoupling via Redis Streams keeps the API backend stateless, "
        "enables gapless reconnects with Last-Event-ID, and protects Redis through token batching."
    )
    for word in response_text.split(" "):
        await asyncio.sleep(0.03)
        yield word + " "


async def execute_ai_workflow(redis: Redis, run_id: str, prompt: str, model: str) -> None:
    logger.info("Starting workflow (run_id=%s, model=%s)", run_id, model)
    await redis.hset(meta_key(run_id), mapping={"status": "RUNNING"})

    await emit_event(redis, run_id, EventType.WORKFLOW_STARTED, {"run_id": run_id, "status": "running"})

    # Step 1: Simulated retrieval / tool execution step
    await check_cancelled(redis, run_id)
    await emit_event(
        redis,
        run_id,
        EventType.STEP_STARTED,
        {"run_id": run_id, "step": "context_retrieval", "progress": 0.25},
    )
    await asyncio.sleep(1.0)  # Placeholder for vector DB lookup or MCP tool call

    # Step 2: LLM synthesis with token batching and cancellation checks
    await check_cancelled(redis, run_id)
    await emit_event(
        redis,
        run_id,
        EventType.STEP_STARTED,
        {"run_id": run_id, "step": "llm_synthesis", "progress": 0.6},
    )

    batcher = TokenBatcher(redis, run_id, step="llm_synthesis", max_tokens=6, flush_interval_s=0.08)
    full_output: list[str] = []

    try:
        async for token in mock_llm_stream(prompt):
            await check_cancelled(redis, run_id)
            full_output.append(token)
            await batcher.add(token)
    finally:
        # Always flush remaining buffered tokens (even on error or cancellation)
        await batcher.flush()

    final_text = "".join(full_output).strip()

    # In production: persist final result and token/cost telemetry transactionally in PostgreSQL
    await redis.hset(meta_key(run_id), mapping={"status": "COMPLETED", "result": final_text})

    await emit_event(
        redis,
        run_id,
        EventType.WORKFLOW_COMPLETED,
        {"run_id": run_id, "status": "completed", "length": len(final_text)},
    )


async def process_entry(redis: Redis, entry_id: str, fields: dict[str, str]) -> None:
    run_id = fields["run_id"]
    prompt = fields["prompt"]
    model = fields.get("model", "default-llm")

    try:
        await execute_ai_workflow(redis, run_id, prompt, model)
    except RunCancelledError:
        logger.info("Workflow cancelled (run_id=%s)", run_id)
        await redis.hset(meta_key(run_id), mapping={"status": "CANCELLED"})
        await emit_event(redis, run_id, EventType.WORKFLOW_CANCELLED, {"run_id": run_id, "status": "cancelled"})
    except Exception as exc:
        logger.exception("Workflow failed (run_id=%s)", run_id)
        await redis.hset(meta_key(run_id), mapping={"status": "FAILED", "error": str(exc)})
        await emit_event(
            redis,
            run_id,
            EventType.WORKFLOW_FAILED,
            {"run_id": run_id, "status": "failed", "error": "Internal workflow error"},
        )
    finally:
        # Apply TTL to the event stream so Redis memory is reclaimed after the replay window
        await redis.expire(event_stream_key(run_id), EVENT_STREAM_TTL_SECONDS)
        # Acknowledge only after full completion or error handling
        await redis.xack(COMMAND_STREAM, WORKER_GROUP, entry_id)


async def reclaim_orphaned_jobs(redis: Redis) -> None:
    """
    Reclaims orphaned messages from crashed workers via XAUTOCLAIM.
    If a job exceeds MAX_RETRIES, it is moved to the DLQ and a terminal
    workflow.failed event is emitted so connected clients do not hang.
    """
    _, claimed_messages, _ = await redis.xautoclaim(
        name=COMMAND_STREAM,
        groupname=WORKER_GROUP,
        consumername=CONSUMER_NAME,
        min_idle_time=RECLAIM_IDLE_MS,
        start_id="0-0",
        count=1,
    )
    for entry_id, fields in claimed_messages:
        pending_info = await redis.xpending_range(
            COMMAND_STREAM, WORKER_GROUP, min=entry_id, max=entry_id, count=1
        )
        delivery_count = int(pending_info[0]["times_delivered"]) if pending_info else 1

        if delivery_count > MAX_RETRIES:
            run_id = fields.get("run_id", "unknown")
            logger.error("Job %s exceeded MAX_RETRIES -> moving to DLQ", run_id)
            await redis.xadd(DLQ_STREAM, fields={**fields, "original_id": entry_id})
            await redis.hset(meta_key(run_id), mapping={"status": "FAILED", "error": "Maximum retries exceeded"})
            await emit_event(
                redis,
                run_id,
                EventType.WORKFLOW_FAILED,
                {"run_id": run_id, "status": "failed", "error": "Maximum retries exceeded"},
            )
            await redis.expire(event_stream_key(run_id), EVENT_STREAM_TTL_SECONDS)
            await redis.xack(COMMAND_STREAM, WORKER_GROUP, entry_id)
        else:
            logger.warning("Reclaiming orphaned job %s (attempt %d)", entry_id, delivery_count)
            await process_entry(redis, entry_id, fields)


async def ensure_consumer_group(redis: Redis) -> None:
    try:
        await redis.xgroup_create(COMMAND_STREAM, WORKER_GROUP, id="0", mkstream=True)
        logger.info("Created consumer group '%s'", WORKER_GROUP)
    except ResponseError as exc:
        if "BUSYGROUP" not in str(exc):
            raise


async def main() -> None:
    redis = Redis.from_url(REDIS_URL, decode_responses=True)
    await ensure_consumer_group(redis)

    stop_event = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, stop_event.set)

    logger.info("Worker '%s' ready and waiting for jobs...", CONSUMER_NAME)
    last_reclaim = time.monotonic()

    try:
        while not stop_event.is_set():
            # Periodically scan for orphaned jobs from crashed workers (every 30s)
            if time.monotonic() - last_reclaim > 30:
                await reclaim_orphaned_jobs(redis)
                last_reclaim = time.monotonic()

            raw_entries = await redis.xreadgroup(
                groupname=WORKER_GROUP,
                consumername=CONSUMER_NAME,
                streams={COMMAND_STREAM: ">"},
                count=1,
                block=2000,
            )
            if not raw_entries:
                continue

            entries = cast(StreamReadBatch, raw_entries)
            _, messages = entries[0]
            for entry_id, fields in messages:
                await process_entry(redis, entry_id, fields)
    finally:
        logger.info("Worker shutting down cleanly...")
        await redis.aclose()


if __name__ == "__main__":
    asyncio.run(main())
