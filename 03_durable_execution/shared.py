# shared.py
import os
from enum import StrEnum

from pydantic import BaseModel, Field

TEMPORAL_ADDRESS = os.getenv("TEMPORAL_ADDRESS", "localhost:7233")
TEMPORAL_NAMESPACE = os.getenv("TEMPORAL_NAMESPACE", "default")
TEMPORAL_UI_URL = os.getenv("TEMPORAL_UI_URL", "http://localhost:8233")
TASK_QUEUE = os.getenv("TEMPORAL_TASK_QUEUE", "ai-durable-agents")

# Allowed origins for the standalone static frontend (dev default: local http.server on port 3000)
CORS_ORIGINS = [
    origin.strip()
    for origin in os.getenv("CORS_ORIGINS", "http://localhost:3000,http://127.0.0.1:3000").split(",")
    if origin.strip()
]

MAX_REVISIONS = 3
DEFAULT_APPROVAL_TIMEOUT_SECONDS = int(os.getenv("DEFAULT_APPROVAL_TIMEOUT_SECONDS", "300"))
SSE_POLL_INTERVAL_SECONDS = float(os.getenv("SSE_POLL_INTERVAL_SECONDS", "0.5"))
SSE_HEARTBEAT_SECONDS = float(os.getenv("SSE_HEARTBEAT_SECONDS", "15.0"))


class WorkflowPhase(StrEnum):
    QUEUED = "QUEUED"
    RESEARCHING = "RESEARCHING"
    DRAFTING = "DRAFTING"
    WAITING_FOR_APPROVAL = "WAITING_FOR_APPROVAL"
    EXECUTING = "EXECUTING"
    COMPENSATING = "COMPENSATING"
    COMPLETED = "COMPLETED"
    REJECTED = "REJECTED"
    TIMED_OUT = "TIMED_OUT"
    CANCELLED = "CANCELLED"
    COMPENSATED_FAILURE = "COMPENSATED_FAILURE"
    FAILED = "FAILED"


TERMINAL_PHASES: frozenset[WorkflowPhase] = frozenset(
    {
        WorkflowPhase.COMPLETED,
        WorkflowPhase.REJECTED,
        WorkflowPhase.TIMED_OUT,
        WorkflowPhase.CANCELLED,
        WorkflowPhase.COMPENSATED_FAILURE,
        WorkflowPhase.FAILED,
    }
)


class DecisionAction(StrEnum):
    APPROVE = "approve"
    REVISE = "revise"
    REJECT = "reject"


# --- Workflow & Activity Payloads (serialized via Temporal pydantic_data_converter) ---


class WorkflowInput(BaseModel):
    prompt: str = Field(..., min_length=1, max_length=4000)
    model: str = Field(default="mock-durable-llm", max_length=120)
    simulate_flaky_tool: bool = Field(
        default=False,
        description="Fail attempt #1 of the research activity to demonstrate Temporal automatic retries.",
    )
    simulate_commit_failure: bool = Field(
        default=False,
        description="Fail the final commit activity to demonstrate Saga compensation rollback.",
    )
    approval_timeout_seconds: int = Field(
        default=DEFAULT_APPROVAL_TIMEOUT_SECONDS,
        ge=10,
        le=86400 * 7,
        description="Durable wait timeout for Human-in-the-Loop approval (seconds).",
    )


class ResearchInput(BaseModel):
    prompt: str
    simulate_flaky_tool: bool = False


class ResearchResult(BaseModel):
    sources: list[str]
    findings: str
    attempts_used: int


class DraftInput(BaseModel):
    prompt: str
    model: str
    findings: str
    revision: int = 0
    feedback: str | None = None


class DraftProposal(BaseModel):
    revision: int
    summary: str
    proposed_action: str
    estimated_impact: str


class ActionReserveInput(BaseModel):
    idempotency_key: str
    proposed_action: str


class ActionReservation(BaseModel):
    reservation_id: str
    idempotency_key: str
    status: str


class ActionCommitInput(BaseModel):
    idempotency_key: str
    reservation_id: str
    proposed_action: str
    simulate_commit_failure: bool = False


class ActionCommitResult(BaseModel):
    action_id: str
    reservation_id: str
    summary: str


class ActionCompensateInput(BaseModel):
    idempotency_key: str
    reservation_id: str
    reason: str


class HumanDecision(BaseModel):
    action: DecisionAction
    reviewer: str = Field(default="operator", min_length=1, max_length=120)
    comment: str | None = Field(default=None, max_length=2000)


class DecisionAck(BaseModel):
    accepted: bool
    phase: WorkflowPhase
    message: str


class TimelineEntry(BaseModel):
    timestamp: str
    phase: WorkflowPhase
    detail: str


class WorkflowState(BaseModel):
    workflow_id: str
    phase: WorkflowPhase
    prompt: str
    model: str
    revision: int = 0
    max_revisions: int = MAX_REVISIONS
    research: ResearchResult | None = None
    draft: DraftProposal | None = None
    reservation_id: str | None = None
    last_decision: HumanDecision | None = None
    result: str | None = None
    error: str | None = None
    worker_reachable: bool = True
    temporal_status: str = "RUNNING"
    timeline: list[TimelineEntry] = Field(default_factory=list)


class WorkflowResult(BaseModel):
    workflow_id: str
    phase: WorkflowPhase
    revision: int
    result: str | None = None
    error: str | None = None


# --- HTTP API Request / Response Schemas ---


class WorkflowCreateRequest(WorkflowInput):
    workflow_id: str | None = Field(
        default=None,
        min_length=3,
        max_length=128,
        pattern=r"^[a-zA-Z0-9._:-]+$",
        description="Optional caller-supplied workflow ID for idempotent starts.",
    )


class WorkflowCreateResponse(BaseModel):
    workflow_id: str
    run_id: str
    status: WorkflowPhase
    already_existed: bool = False
    status_url: str
    events_url: str
    decision_url: str
    temporal_ui_url: str
