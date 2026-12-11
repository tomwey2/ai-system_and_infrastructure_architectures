# shared.py
import hashlib
import hmac
import os
import re
import uuid
from datetime import datetime, timezone
from enum import StrEnum
from typing import Any

from pydantic import BaseModel, Field

# --- Infrastructure & Runtime Configuration ---

NATS_URL = os.getenv("NATS_URL", "nats://localhost:4222")
NATS_MONITOR_URL = os.getenv("NATS_MONITOR_URL", "http://localhost:8222")
MESH_STREAM_NAME = os.getenv("MESH_STREAM_NAME", "AGENT_MESH")
MESH_SUBJECT_PREFIX = os.getenv("MESH_SUBJECT_PREFIX", "mesh.cases")
BLACKBOARD_BUCKET = os.getenv("BLACKBOARD_BUCKET", "BLACKBOARD")

AGENT_MAX_DELIVER = int(os.getenv("AGENT_MAX_DELIVER", "3"))
AGENT_ACK_WAIT_SECONDS = float(os.getenv("AGENT_ACK_WAIT_SECONDS", "20.0"))
AGENT_RETRY_DELAY_SECONDS = float(os.getenv("AGENT_RETRY_DELAY_SECONDS", "0.75"))
DEFAULT_MAX_HOPS = int(os.getenv("DEFAULT_MAX_HOPS", "8"))
SIMULATED_WORK_MS = int(os.getenv("SIMULATED_WORK_MS", "450"))

WEBHOOK_SECRET = os.getenv("WEBHOOK_SECRET", "mesh-demo-hmac-secret")
DEFAULT_WEBHOOK_URL = os.getenv("DEFAULT_WEBHOOK_URL", "http://127.0.0.1:8000/api/v1/webhooks/sink")

# Allowed origins for the standalone static frontend (dev default: local http.server on port 3000)
CORS_ORIGINS = [
    origin.strip()
    for origin in os.getenv("CORS_ORIGINS", "http://localhost:3000,http://127.0.0.1:3000").split(",")
    if origin.strip()
]

# Single NATS subject token (no dots, spaces, or wildcards) and valid NATS KV key
CASE_ID_PATTERN = re.compile(r"^[a-zA-Z0-9][a-zA-Z0-9_-]{0,63}$")


def utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def new_event_id() -> str:
    return f"evt-{uuid.uuid4().hex[:12]}"


def new_case_id() -> str:
    return f"case-{uuid.uuid4().hex[:10]}"


def validate_case_id(case_id: str) -> str:
    if not CASE_ID_PATTERN.match(case_id):
        raise ValueError(
            "case_id must be 1-64 characters matching ^[a-zA-Z0-9][a-zA-Z0-9_-]{0,63}$ "
            "(no dots or wildcards, so it forms a single NATS subject token)"
        )
    return case_id


def case_subject(case_id: str, event_type: str) -> str:
    """Build a hierarchical NATS subject: mesh.cases.<case_id>.<event_type>."""
    return f"{MESH_SUBJECT_PREFIX}.{case_id}.{event_type}"


def case_wildcard_subject(case_id: str) -> str:
    """Wildcard matching every event belonging to one case."""
    return f"{MESH_SUBJECT_PREFIX}.{case_id}.>"


def sign_webhook_payload(body_bytes: bytes, secret: str = WEBHOOK_SECRET) -> str:
    digest = hmac.new(secret.encode("utf-8"), body_bytes, hashlib.sha256).hexdigest()
    return f"sha256={digest}"


def verify_webhook_signature(body_bytes: bytes, signature: str, secret: str = WEBHOOK_SECRET) -> bool:
    expected = sign_webhook_payload(body_bytes, secret=secret)
    return hmac.compare_digest(expected, signature)


# --- Domain Enums ---


class CaseStatus(StrEnum):
    OPEN = "OPEN"
    TRIAGED = "TRIAGED"
    IN_PROGRESS = "IN_PROGRESS"
    CONVERGED = "CONVERGED"
    ESCALATED_DLQ = "ESCALATED_DLQ"


class ComplianceFailMode(StrEnum):
    NONE = "none"
    TRANSIENT = "transient"
    PERMANENT = "permanent"


class Severity(StrEnum):
    LOW = "LOW"
    MEDIUM = "MEDIUM"
    HIGH = "HIGH"
    CRITICAL = "CRITICAL"


# --- Event Mesh Envelope ---


class MeshEvent(BaseModel):
    """CloudEvents-inspired envelope published onto the NATS JetStream mesh."""

    event_id: str = Field(default_factory=new_event_id)
    case_id: str
    causation_id: str | None = None
    event_type: str
    subject: str
    producer: str
    hop_count: int = 0
    max_hops: int = DEFAULT_MAX_HOPS
    timestamp: str = Field(default_factory=utc_now_iso)
    payload: dict[str, Any] = Field(default_factory=dict)


class MeshEventRecord(MeshEvent):
    """Persisted event enriched with JetStream stream metadata when queried."""

    stream_seq: int
    delivery_attempt: int = 1


# --- Shared Blackboard Document Models ---


class TriageAssessment(BaseModel):
    severity: Severity
    category: str
    required_specialists: list[str]
    routing_rationale: str
    producer: str
    completed_at: str = Field(default_factory=utc_now_iso)


class SpecialistFinding(BaseModel):
    role: str
    summary: str
    risk_score: int = Field(ge=0, le=100)
    highlights: list[str] = Field(default_factory=list)
    recommended_actions: list[str] = Field(default_factory=list)
    producer: str
    delivery_attempt: int = 1
    completed_at: str = Field(default_factory=utc_now_iso)


class SynthesisDecision(BaseModel):
    headline: str
    recommendation: str
    confidence: float = Field(ge=0.0, le=1.0)
    combined_risk_score: int = Field(ge=0, le=100)
    action_plan: list[str] = Field(default_factory=list)
    contributors: list[str] = Field(default_factory=list)
    producer: str
    completed_at: str = Field(default_factory=utc_now_iso)


class DLQRecord(BaseModel):
    failed_agent: str
    failed_subject: str
    failed_event_id: str
    reason: str
    delivery_attempts: int
    recorded_at: str = Field(default_factory=utc_now_iso)


class WebhookReceipt(BaseModel):
    delivery_id: str
    target_url: str
    event_type: str
    status_code: int | None = None
    delivered: bool
    signature_header: str
    error: str | None = None
    dispatched_by: str
    dispatched_at: str = Field(default_factory=utc_now_iso)


class BlackboardState(BaseModel):
    """Shared collective state stored in NATS JetStream KV (`BLACKBOARD` bucket)."""

    case_id: str
    title: str
    description: str
    customer: str = "ACME Corp"
    status: CaseStatus = CaseStatus.OPEN
    revision: int = 0
    cas_conflicts: int = 0
    max_hops: int = DEFAULT_MAX_HOPS
    last_hop_count: int = 0
    compliance_fail_mode: ComplianceFailMode = ComplianceFailMode.NONE
    simulate_cas_race: bool = True
    webhook_url: str | None = DEFAULT_WEBHOOK_URL

    triage: TriageAssessment | None = None
    findings: dict[str, SpecialistFinding] = Field(default_factory=dict)
    synthesis: SynthesisDecision | None = None
    dlq: DLQRecord | None = None
    webhook_receipts: list[WebhookReceipt] = Field(default_factory=list)
    contributors: list[str] = Field(default_factory=list)
    notes: list[str] = Field(default_factory=list)

    created_at: str = Field(default_factory=utc_now_iso)
    updated_at: str = Field(default_factory=utc_now_iso)

    def add_contributor(self, producer: str) -> None:
        if producer not in self.contributors:
            self.contributors.append(producer)


# --- HTTP API Request / Response Contracts ---


class CreateCaseRequest(BaseModel):
    case_id: str | None = Field(default=None, max_length=64)
    title: str = Field(..., min_length=3, max_length=200)
    description: str = Field(..., min_length=5, max_length=4000)
    customer: str = Field(default="ACME Corp", min_length=1, max_length=120)
    webhook_url: str | None = Field(default=DEFAULT_WEBHOOK_URL, max_length=500)
    compliance_fail_mode: ComplianceFailMode = ComplianceFailMode.NONE
    simulate_cas_race: bool = True
    max_hops: int = Field(default=DEFAULT_MAX_HOPS, ge=1, le=20)
    initial_hop_count: int = Field(default=0, ge=0, le=20)


class CreateCaseResponse(BaseModel):
    case_id: str
    status: CaseStatus
    already_existed: bool = False
    event_id: str | None = None
    blackboard_revision: int
    poll_url: str
    events_url: str
    stream_url: str


class CaseSummary(BaseModel):
    case_id: str
    title: str
    customer: str
    status: CaseStatus
    revision: int
    cas_conflicts: int
    findings_count: int
    required_specialists: int
    has_synthesis: bool
    has_dlq: bool
    webhook_count: int
    updated_at: str


class ReplayDLQRequest(BaseModel):
    clear_failure_simulation: bool = True
    note: str = Field(default="Operator triggered DLQ replay", max_length=300)


class ReplayDLQResponse(BaseModel):
    case_id: str
    replayed_event_id: str
    replayed_subject: str
    status: CaseStatus
    message: str


class InjectAddendumRequest(BaseModel):
    author: str = Field(default="operator@company.com", min_length=1, max_length=120)
    note: str = Field(..., min_length=2, max_length=1000)
    reopen_synthesis: bool = False


class InjectAddendumResponse(BaseModel):
    case_id: str
    revision: int
    cas_conflicts: int
    event_id: str | None = None
    reopened_synthesis: bool


class ConsumerTopology(BaseModel):
    name: str
    filter_subject: str
    num_pending: int
    num_ack_pending: int
    delivered_stream_seq: int
    ack_floor_stream_seq: int


class MeshTopologyResponse(BaseModel):
    stream_name: str
    stream_subjects: list[str]
    stream_messages: int
    stream_bytes: int
    blackboard_bucket: str
    blackboard_keys: int
    consumers: list[ConsumerTopology]
    nats_monitor_url: str


class WebhookSinkRecord(BaseModel):
    delivery_id: str
    case_id: str
    event_type: str
    signature_valid: bool
    received_at: str
    payload: dict[str, Any]


class HealthResponse(BaseModel):
    status: str
    nats_url: str
    stream_name: str
    blackboard_bucket: str
    stream_messages: int
    active_consumers: int
    nats_monitor_url: str
