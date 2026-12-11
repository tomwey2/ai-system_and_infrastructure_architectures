# control_plane/policy.py
"""Control Plane Policy Engine & Immutable Audit Trail.

Every tool call crossing the Control Plane -> Sandbox boundary is evaluated
here BEFORE any RPC is dispatched to the Data Plane:
- Workspace path confinement (blocks absolute paths, null bytes, and `..` traversal)
- Execution timeout caps (0.5s .. SANDBOX_MAX_TIMEOUT_SECONDS)
- Payload size bounds (prevents oversized file writes / OOM)
- Per-sandbox execution quotas (prevents runaway agent loops)
- Structured ALLOW / DENY audit log
"""

from __future__ import annotations

from collections import deque
from pathlib import PurePosixPath
from typing import Any
from uuid import uuid4

from shared import (
    AuditEntry,
    PolicyDecision,
    RpcMethod,
    SANDBOX_DEFAULT_TIMEOUT_SECONDS,
    SANDBOX_MAX_EXECUTIONS,
    SANDBOX_MAX_FILE_BYTES,
    SANDBOX_MAX_TIMEOUT_SECONDS,
    utc_now_iso,
)


class PolicyViolationError(Exception):
    """Raised when the Control Plane Policy Engine denies an RPC request."""

    def __init__(self, reason: str, audit_entry: AuditEntry) -> None:
        super().__init__(reason)
        self.reason = reason
        self.audit_entry = audit_entry


class PolicyEngine:
    def __init__(self, max_audit_entries: int = 200) -> None:
        self._audit: deque[AuditEntry] = deque(maxlen=max_audit_entries)

    def validate_workspace_path(self, raw_path: str) -> str:
        if not raw_path or not raw_path.strip():
            raise ValueError("Path must be non-empty.")
        if "\x00" in raw_path:
            raise ValueError("Path contains illegal null byte.")
        if raw_path.startswith("/") or raw_path.startswith("\\"):
            raise ValueError(f"Absolute path denied by Control Plane policy: '{raw_path}'")
        normalized = raw_path.replace("\\", "/")
        parts = PurePosixPath(normalized).parts
        if any(part == ".." for part in parts):
            raise ValueError(f"Path traversal ('..') denied by Control Plane policy: '{raw_path}'")
        clean = str(PurePosixPath(*[p for p in parts if p != "."]))
        if not clean or clean == ".":
            raise ValueError("Path must reference a file inside /workspace.")
        return clean

    def evaluate(
        self,
        *,
        sandbox_id: str,
        method: RpcMethod,
        params: dict[str, Any],
        exec_count: int,
        timeout_seconds: float | None,
        actor: str,
        task_id: str | None = None,
    ) -> tuple[dict[str, Any], float]:
        """Validate and normalize RPC parameters. Raises PolicyViolationError on DENY."""
        sanitized = dict(params)
        effective_timeout = (
            SANDBOX_DEFAULT_TIMEOUT_SECONDS if timeout_seconds is None else float(timeout_seconds)
        )

        def deny(reason: str) -> PolicyViolationError:
            entry = self.record(
                sandbox_id=sandbox_id,
                task_id=task_id,
                actor=actor,
                method=method.value,
                decision=PolicyDecision.DENY,
                reason=reason,
                summary=self._summarize_params(method, params),
            )
            return PolicyViolationError(reason, entry)

        if exec_count >= SANDBOX_MAX_EXECUTIONS:
            raise deny(
                f"Per-sandbox RPC quota exceeded ({exec_count}/{SANDBOX_MAX_EXECUTIONS}). "
                "Destroy and provision a fresh sandbox."
            )

        if effective_timeout < 0.5 or effective_timeout > SANDBOX_MAX_TIMEOUT_SECONDS:
            raise deny(
                f"Timeout {effective_timeout}s out of policy bounds [0.5s, {SANDBOX_MAX_TIMEOUT_SECONDS}s]."
            )

        if method in (RpcMethod.FS_READ, RpcMethod.FS_WRITE):
            raw_path = str(sanitized.get("path", ""))
            try:
                sanitized["path"] = self.validate_workspace_path(raw_path)
            except ValueError as exc:
                raise deny(str(exc))

        if method == RpcMethod.FS_WRITE:
            content = str(sanitized.get("content", ""))
            size = len(content.encode("utf-8"))
            if size > SANDBOX_MAX_FILE_BYTES:
                raise deny(f"File payload too large ({size} bytes > {SANDBOX_MAX_FILE_BYTES} bytes).")

        if method == RpcMethod.EXEC_PYTHON:
            code = str(sanitized.get("code", ""))
            if not code.strip():
                raise deny("Python code payload cannot be empty.")
            if len(code.encode("utf-8")) > SANDBOX_MAX_FILE_BYTES:
                raise deny("Python code payload exceeds maximum allowed size.")

        if method == RpcMethod.EXEC_SHELL:
            command = str(sanitized.get("command", ""))
            if not command.strip():
                raise deny("Shell command cannot be empty.")
            if len(command.encode("utf-8")) > 16384:
                raise deny("Shell command exceeds maximum allowed length (16 KB).")

        return sanitized, effective_timeout

    def record(
        self,
        *,
        sandbox_id: str,
        actor: str,
        method: str,
        decision: PolicyDecision,
        reason: str,
        task_id: str | None = None,
        duration_ms: float = 0.0,
        exit_code: int | None = None,
        summary: str = "",
    ) -> AuditEntry:
        entry = AuditEntry(
            audit_id=f"aud-{uuid4().hex[:10]}",
            timestamp=utc_now_iso(),
            sandbox_id=sandbox_id,
            task_id=task_id,
            actor=actor,
            method=method,
            decision=decision,
            reason=reason,
            duration_ms=duration_ms,
            exit_code=exit_code,
            summary=summary,
        )
        self._audit.appendleft(entry)
        return entry

    def recent_entries(self, limit: int = 50, sandbox_id: str | None = None) -> list[AuditEntry]:
        entries = list(self._audit)
        if sandbox_id:
            entries = [e for e in entries if e.sandbox_id == sandbox_id]
        return entries[:limit]

    @staticmethod
    def _summarize_params(method: RpcMethod, params: dict[str, Any]) -> str:
        if method in (RpcMethod.FS_READ, RpcMethod.FS_WRITE):
            return f"path={params.get('path', '')}"
        if method == RpcMethod.EXEC_PYTHON:
            first_line = str(params.get("code", "")).strip().splitlines()[0] if str(params.get("code", "")).strip() else ""
            return f"python: {first_line[:72]}"
        if method == RpcMethod.EXEC_SHELL:
            return f"shell: {str(params.get('command', ''))[:72]}"
        return method.value
