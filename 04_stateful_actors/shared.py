# shared.py
import os
import re
from datetime import datetime, timezone
from enum import StrEnum

from pydantic import BaseModel, Field

ACTOR_DB_PATH = os.getenv("ACTOR_DB_PATH", "data/actors.sqlite3")
ACTOR_IDLE_TTL_SECONDS = float(os.getenv("ACTOR_IDLE_TTL_SECONDS", "30.0"))
ACTOR_SWEEP_INTERVAL_SECONDS = float(os.getenv("ACTOR_SWEEP_INTERVAL_SECONDS", "2.0"))
ACTOR_MAILBOX_MAXSIZE = int(os.getenv("ACTOR_MAILBOX_MAXSIZE", "64"))
ACTOR_OUTBOUND_QUEUE_MAXSIZE = int(os.getenv("ACTOR_OUTBOUND_QUEUE_MAXSIZE", "128"))
ACTOR_EVENT_BUFFER_SIZE = int(os.getenv("ACTOR_EVENT_BUFFER_SIZE", "200"))
TOKEN_DELAY_MS = int(os.getenv("TOKEN_DELAY_MS", "65"))

# Allowed origins for the standalone static frontend (dev default: local http.server on port 3000)
CORS_ORIGINS = [
    origin.strip()
    for origin in os.getenv("CORS_ORIGINS", "http://localhost:3000,http://127.0.0.1:3000").split(",")
    if origin.strip()
]

SESSION_ID_PATTERN = re.compile(r"^[a-zA-Z0-9][a-zA-Z0-9._-]{0,63}$")


def utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def validate_session_id(session_id: str) -> str:
    if not SESSION_ID_PATTERN.match(session_id):
        raise ValueError(
            "session_id must be 1-64 characters matching ^[a-zA-Z0-9][a-zA-Z0-9._-]{0,63}$"
        )
    return session_id


class ActorLifecycleState(StrEnum):
    ACTIVE = "ACTIVE"
    PASSIVATED = "PASSIVATED"


class ActorPhase(StrEnum):
    IDLE = "IDLE"
    GENERATING = "GENERATING"
    PASSIVATING = "PASSIVATING"
    PASSIVATED = "PASSIVATED"


class TurnRole(StrEnum):
    USER = "user"
    ASSISTANT = "assistant"
    SYSTEM = "system"


class TurnStatus(StrEnum):
    STREAMING = "streaming"
    COMPLETED = "completed"
    INTERRUPTED = "interrupted"


class TurnRecord(BaseModel):
    turn_id: int
    role: TurnRole
    author: str
    text: str
    status: TurnStatus
    created_at: str
    interrupted_by: str | None = None
    tokens_emitted: int = 0


class PeerInfo(BaseModel):
    client_id: str
    name: str
    joined_at: str


class ActorMetrics(BaseModel):
    activation_count: int = 0
    turns_completed: int = 0
    barge_in_count: int = 0
    messages_processed: int = 0


class PersistedSessionState(BaseModel):
    """Authoritative state checkpointed to the actor's co-located SQLite store."""

    session_id: str
    turn_counter: int = 0
    seq: int = 0
    turns: list[TurnRecord] = Field(default_factory=list)
    scratchpad: str = ""
    scratchpad_version: int = 0
    metrics: ActorMetrics = Field(default_factory=ActorMetrics)
    created_at: str = Field(default_factory=utc_now_iso)
    updated_at: str = Field(default_factory=utc_now_iso)


class ActorSnapshot(BaseModel):
    """Full point-in-time view of an actor (live in RAM or passivated on disk)."""

    session_id: str
    lifecycle: ActorLifecycleState
    phase: ActorPhase
    seq: int
    turn_counter: int
    active_turn_id: int | None = None
    turns: list[TurnRecord] = Field(default_factory=list)
    scratchpad: str = ""
    scratchpad_version: int = 0
    connected_peers: list[PeerInfo] = Field(default_factory=list)
    metrics: ActorMetrics = Field(default_factory=ActorMetrics)
    mailbox_depth: int = 0
    mailbox_capacity: int = ACTOR_MAILBOX_MAXSIZE
    idle_ttl_seconds: float = ACTOR_IDLE_TTL_SECONDS
    idle_seconds: float | None = None
    rehydrated_from_disk: bool = False
    created_at: str
    updated_at: str


class ActorSummary(BaseModel):
    """Compact runtime entry returned by GET /api/v1/actors."""

    session_id: str
    lifecycle: ActorLifecycleState
    phase: ActorPhase
    connected_clients: int
    turn_count: int
    activation_count: int
    barge_in_count: int
    seq: int
    idle_seconds: float | None = None
    updated_at: str


class PassivateResponse(BaseModel):
    session_id: str
    passivated: bool
    message: str


class DeleteSessionResponse(BaseModel):
    session_id: str
    deleted: bool


class HealthResponse(BaseModel):
    status: str
    active_actors: int
    passivated_actors: int
    total_connections: int
    db_path: str
    idle_ttl_seconds: float
