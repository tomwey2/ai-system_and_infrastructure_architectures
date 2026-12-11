# shared.py
import os
import re
from enum import StrEnum

from pydantic import BaseModel, Field

REDIS_URL = os.getenv("REDIS_URL", "redis://localhost:6379/0")

# Allowed origins for the standalone static frontend (dev default: local http.server on port 3000)
CORS_ORIGINS = [
    origin.strip()
    for origin in os.getenv("CORS_ORIGINS", "http://localhost:3000,http://127.0.0.1:3000").split(",")
    if origin.strip()
]

COMMAND_STREAM = "ai:runs:commands"
DLQ_STREAM = "ai:runs:dlq"
WORKER_GROUP = "ai_workers"

EVENT_STREAM_MAXLEN = 2000
COMMAND_STREAM_MAXLEN = 10000
EVENT_STREAM_TTL_SECONDS = 1800  # 30-minute replay window after completion
SSE_HEARTBEAT_MS = 15_000        # 15-second XREAD block timeout -> SSE keepalive

STREAM_ID_PATTERN = re.compile(r"^\d+-\d+$")

# Narrowed RESP2 + decode_responses=True return shape for Redis XREAD / XREADGROUP
StreamEntry = tuple[str, dict[str, str]]
StreamReadBatch = list[tuple[str, list[StreamEntry]]]


class EventType(StrEnum):
    WORKFLOW_STARTED = "workflow.started"
    STEP_STARTED = "step.started"
    LLM_DELTA = "llm.delta"
    WORKFLOW_COMPLETED = "workflow.completed"
    WORKFLOW_FAILED = "workflow.failed"
    WORKFLOW_CANCELLED = "workflow.cancelled"


TERMINAL_EVENTS: frozenset[str] = frozenset(
    {
        EventType.WORKFLOW_COMPLETED,
        EventType.WORKFLOW_FAILED,
        EventType.WORKFLOW_CANCELLED,
    }
)


def event_stream_key(run_id: str) -> str:
    return f"ai:runs:events:{run_id}"


def control_key(run_id: str) -> str:
    return f"ai:runs:control:{run_id}"


def meta_key(run_id: str) -> str:
    return f"ai:runs:meta:{run_id}"


def validate_stream_id(raw_id: str | None) -> str:
    """Validate Last-Event-ID. Defaults to '0-0' to replay the entire stream from the start."""
    if not raw_id:
        return "0-0"
    if not STREAM_ID_PATTERN.match(raw_id):
        raise ValueError(f"Invalid Redis stream ID: {raw_id}")
    return raw_id


class RunCreateRequest(BaseModel):
    prompt: str = Field(..., min_length=1, max_length=8000)
    model: str = Field(default="default-llm")


class RunCreateResponse(BaseModel):
    run_id: str
    status: str
    stream_url: str


class RunStatusResponse(BaseModel):
    run_id: str
    status: str
    model: str | None = None
    result: str | None = None
    error: str | None = None
