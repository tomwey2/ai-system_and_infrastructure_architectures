# shared.py
"""Shared configuration, trust-boundary constants, and Pydantic contracts
for Pattern 06: Control Plane + MicroVM / Container Sandbox.

Architectural invariant:
- Secrets (CONTROL_PLANE_*) live ONLY in the Control Plane process.
- The Sandbox (Data Plane) receives a scrubbed environment with ZERO secrets
  and communicates with the Control Plane solely through typed JSON-RPC calls.
"""

from __future__ import annotations

import os
from datetime import datetime, timezone
from enum import Enum
from typing import Any

from pydantic import BaseModel, Field

# ---------------------------------------------------------------------------
# Control Plane Secrets (NEVER injected into any Sandbox environment!)
# ---------------------------------------------------------------------------
CONTROL_PLANE_LLM_API_KEY = os.getenv(
    "CONTROL_PLANE_LLM_API_KEY",
    "sk-control-plane-demo-secret-9f8e7d6c",
)
CONTROL_PLANE_INTERNAL_TOKEN = os.getenv(
    "CONTROL_PLANE_INTERNAL_TOKEN",
    "tok-internal-prod-db-secret-42a1",
)


def mask_secret(value: str) -> str:
    """Return a non-sensitive fingerprint for telemetry/UI display."""
    if len(value) <= 10:
        return "***"
    return f"{value[:8]}...{value[-4:]}"


# ---------------------------------------------------------------------------
# Sandbox Runtime & Resource Configuration
# ---------------------------------------------------------------------------
SANDBOX_BACKEND = os.getenv("SANDBOX_BACKEND", "auto").strip().lower()
SANDBOX_DOCKER_IMAGE = os.getenv("SANDBOX_DOCKER_IMAGE", "sandbox-runtime:local")
SANDBOX_DOCKER_FALLBACK_IMAGE = os.getenv("SANDBOX_DOCKER_FALLBACK_IMAGE", "python:3.12-slim")

SANDBOX_WARM_POOL_SIZE = max(0, int(os.getenv("SANDBOX_WARM_POOL_SIZE", "2")))
SANDBOX_IDLE_TTL_SECONDS = max(15, int(os.getenv("SANDBOX_IDLE_TTL_SECONDS", "300")))
SANDBOX_MAX_TTL_SECONDS = max(30, int(os.getenv("SANDBOX_MAX_TTL_SECONDS", "900")))
SANDBOX_REAPER_INTERVAL_SECONDS = max(2.0, float(os.getenv("SANDBOX_REAPER_INTERVAL_SECONDS", "5.0")))

SANDBOX_MEMORY_MB = max(64, int(os.getenv("SANDBOX_MEMORY_MB", "256")))
SANDBOX_CPUS = os.getenv("SANDBOX_CPUS", "0.5")
SANDBOX_PIDS_LIMIT = max(16, int(os.getenv("SANDBOX_PIDS_LIMIT", "64")))
SANDBOX_WORKSPACE_MB = max(16, int(os.getenv("SANDBOX_WORKSPACE_MB", "64")))

# Control Plane Policy Guardrails
SANDBOX_DEFAULT_TIMEOUT_SECONDS = max(1.0, float(os.getenv("SANDBOX_DEFAULT_TIMEOUT_SECONDS", "8.0")))
SANDBOX_MAX_TIMEOUT_SECONDS = max(2.0, float(os.getenv("SANDBOX_MAX_TIMEOUT_SECONDS", "20.0")))
SANDBOX_MAX_OUTPUT_BYTES = max(1024, int(os.getenv("SANDBOX_MAX_OUTPUT_BYTES", "32768")))
SANDBOX_MAX_FILE_BYTES = max(4096, int(os.getenv("SANDBOX_MAX_FILE_BYTES", "262144")))
SANDBOX_MAX_EXECUTIONS = max(5, int(os.getenv("SANDBOX_MAX_EXECUTIONS", "50")))

CORS_ORIGINS = [
    origin.strip()
    for origin in os.getenv(
        "CORS_ORIGINS",
        "http://localhost:3000,http://127.0.0.1:3000,http://localhost:8000,http://127.0.0.1:8000",
    ).split(",")
    if origin.strip()
]


def utc_now() -> datetime:
    return datetime.now(timezone.utc)


def utc_now_iso() -> str:
    return utc_now().isoformat()


# ---------------------------------------------------------------------------
# Enums
# ---------------------------------------------------------------------------
class IsolationLevel(str, Enum):
    CONTAINER_HARDENED = "container_hardened"
    PROCESS_DEV_ONLY = "process_dev_only"


class SandboxState(str, Enum):
    WARMING = "WARMING"
    WARM_IDLE = "WARM_IDLE"
    ASSIGNED = "ASSIGNED"
    EXECUTING = "EXECUTING"
    DESTROYING = "DESTROYING"
    DESTROYED = "DESTROYED"
    FAILED = "FAILED"


class RpcMethod(str, Enum):
    EXEC_PYTHON = "exec.python"
    EXEC_SHELL = "exec.shell"
    FS_WRITE = "fs.write"
    FS_READ = "fs.read"
    FS_LIST = "fs.list"
    SYS_INSPECT = "sys.inspect"


class PolicyDecision(str, Enum):
    ALLOW = "ALLOW"
    DENY = "DENY"


class TaskPreset(str, Enum):
    SELF_HEALING_DATA_ANALYSIS = "self_healing_data_analysis"
    SECURITY_BOUNDARY_AUDIT = "security_boundary_audit"
    TIMEOUT_AND_RESOURCE_GUARD = "timeout_and_resource_guard"
    CUSTOM_PYTHON_TASK = "custom_python_task"


class TaskStatus(str, Enum):
    QUEUED = "QUEUED"
    RUNNING = "RUNNING"
    COMPLETED = "COMPLETED"
    FAILED = "FAILED"


# ---------------------------------------------------------------------------
# Typed RPC & Audit Schemas
# ---------------------------------------------------------------------------
class RpcRequest(BaseModel):
    rpc_id: str
    method: RpcMethod
    params: dict[str, Any] = Field(default_factory=dict)
    timeout_seconds: float = SANDBOX_DEFAULT_TIMEOUT_SECONDS
    max_output_bytes: int = SANDBOX_MAX_OUTPUT_BYTES
    max_file_bytes: int = SANDBOX_MAX_FILE_BYTES


class RpcResponse(BaseModel):
    rpc_id: str
    method: RpcMethod
    ok: bool
    exit_code: int = 0
    stdout: str = ""
    stderr: str = ""
    data: dict[str, Any] = Field(default_factory=dict)
    truncated: bool = False
    timed_out: bool = False
    duration_ms: float = 0.0
    error: str | None = None


class AuditEntry(BaseModel):
    audit_id: str
    timestamp: str
    sandbox_id: str
    task_id: str | None = None
    actor: str
    method: str
    decision: PolicyDecision
    reason: str
    duration_ms: float = 0.0
    exit_code: int | None = None
    summary: str = ""


# ---------------------------------------------------------------------------
# Sandbox Lifecycle & Pool Schemas
# ---------------------------------------------------------------------------
class SandboxSummary(BaseModel):
    sandbox_id: str
    backend: str
    isolation_level: IsolationLevel
    state: SandboxState
    boot_mode: str = "cold_start"  # "warm_pool" | "cold_start"
    provision_ms: float = 0.0
    container_ref: str
    task_id: str | None = None
    owner: str = "pool"
    created_at: str
    claimed_at: str | None = None
    last_activity_at: str
    expires_at: str | None = None
    destroyed_at: str | None = None
    destroy_reason: str | None = None
    exec_count: int = 0
    max_executions: int = SANDBOX_MAX_EXECUTIONS
    network_mode: str = "none"
    read_only_rootfs: bool = True
    memory_mb: int = SANDBOX_MEMORY_MB
    cpus: str = SANDBOX_CPUS
    pids_limit: int = SANDBOX_PIDS_LIMIT


class PoolStats(BaseModel):
    backend: str
    isolation_level: IsolationLevel
    docker_available: bool
    docker_image: str | None = None
    target_warm_size: int
    warm_ready: int
    warming: int
    active_assigned: int
    total_provisioned: int
    total_destroyed: int
    warm_claims: int
    cold_claims: int
    avg_warm_claim_ms: float
    avg_cold_boot_ms: float


# ---------------------------------------------------------------------------
# API Request / Response Models
# ---------------------------------------------------------------------------
class CreateSandboxRequest(BaseModel):
    owner: str = Field(default="operator", min_length=1, max_length=64)


class ExecRequest(BaseModel):
    kind: str = Field(default="python", pattern="^(python|shell)$")
    code: str = Field(..., min_length=1, max_length=SANDBOX_MAX_FILE_BYTES)
    timeout_seconds: float | None = Field(default=None, ge=0.5, le=SANDBOX_MAX_TIMEOUT_SECONDS)


class WriteFileRequest(BaseModel):
    path: str = Field(..., min_length=1, max_length=256)
    content: str = Field(default="", max_length=SANDBOX_MAX_FILE_BYTES)


class CreateTaskRequest(BaseModel):
    preset: TaskPreset = TaskPreset.SELF_HEALING_DATA_ANALYSIS
    prompt: str | None = Field(default=None, max_length=2000)
    custom_code: str | None = Field(default=None, max_length=SANDBOX_MAX_FILE_BYTES)
    keep_sandbox_alive: bool = False
    fail_first_attempt: bool = True
    timeout_seconds: float | None = Field(default=None, ge=0.5, le=SANDBOX_MAX_TIMEOUT_SECONDS)


class TaskEvent(BaseModel):
    seq: int
    event_type: str
    task_id: str
    sandbox_id: str | None = None
    timestamp: str
    payload: dict[str, Any] = Field(default_factory=dict)


class TaskArtifact(BaseModel):
    path: str
    size_bytes: int
    content: str


class TaskSnapshot(BaseModel):
    task_id: str
    preset: TaskPreset
    status: TaskStatus
    prompt: str
    sandbox_id: str | None = None
    sandbox_backend: str | None = None
    isolation_level: IsolationLevel | None = None
    sandbox_boot_mode: str | None = None
    sandbox_provision_ms: float | None = None
    keep_sandbox_alive: bool = False
    sandbox_destroyed: bool = False
    attempts: int = 0
    artifacts: list[TaskArtifact] = Field(default_factory=list)
    summary: dict[str, Any] = Field(default_factory=dict)
    error: str | None = None
    created_at: str
    completed_at: str | None = None
    events: list[TaskEvent] = Field(default_factory=list)
