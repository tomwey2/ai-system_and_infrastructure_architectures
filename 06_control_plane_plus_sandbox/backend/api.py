# backend/api.py
"""Control Plane HTTP & Resumable SSE API.

Endpoints cover:
- Autonomous coding/audit tasks (`POST /api/v1/tasks`, `GET /api/v1/tasks/{id}`, SSE `/stream`)
- Direct ephemeral sandbox lifecycle (`POST /api/v1/sandboxes`, `POST .../destroy`)
- Audited JSON-RPC tool bridge (`POST .../exec`, `GET/POST .../files`, `GET .../file`, `GET .../inspect`)
- Warm pool telemetry, Control Plane audit trail, and health/isolation readiness
"""

from __future__ import annotations

import asyncio
import json

from fastapi import APIRouter, Header, HTTPException, Query, Request, status
from fastapi.responses import StreamingResponse

from control_plane import (
    CodingAgentOrchestrator,
    PolicyEngine,
    PolicyViolationError,
    SandboxManager,
    SandboxNotFoundError,
    SandboxStateError,
)
from shared import (
    CONTROL_PLANE_INTERNAL_TOKEN,
    CONTROL_PLANE_LLM_API_KEY,
    CreateSandboxRequest,
    CreateTaskRequest,
    ExecRequest,
    RpcMethod,
    SANDBOX_IDLE_TTL_SECONDS,
    SANDBOX_MAX_TTL_SECONDS,
    WriteFileRequest,
    mask_secret,
)

router = APIRouter()


def _manager(request: Request) -> SandboxManager:
    return request.app.state.manager


def _policy(request: Request) -> PolicyEngine:
    return request.app.state.policy


def _orchestrator(request: Request) -> CodingAgentOrchestrator:
    return request.app.state.orchestrator


# ---------------------------------------------------------------------------
# Health & Warm Pool Telemetry
# ---------------------------------------------------------------------------
@router.get("/health")
async def health(request: Request):
    mgr = _manager(request)
    stats = mgr.pool_stats()
    return {
        "status": "ok",
        "backend": stats.backend,
        "isolation_level": stats.isolation_level.value,
        "docker_available": stats.docker_available,
        "docker_image": stats.docker_image,
        "control_plane_secrets_present": True,
        "control_plane_secret_fingerprints": {
            "CONTROL_PLANE_LLM_API_KEY": mask_secret(CONTROL_PLANE_LLM_API_KEY),
            "CONTROL_PLANE_INTERNAL_TOKEN": mask_secret(CONTROL_PLANE_INTERNAL_TOKEN),
        },
        "idle_ttl_seconds": SANDBOX_IDLE_TTL_SECONDS,
        "max_ttl_seconds": SANDBOX_MAX_TTL_SECONDS,
        "pool": stats.model_dump(),
    }


@router.get("/api/v1/pool")
async def get_pool_stats(request: Request):
    return _manager(request).pool_stats()


# ---------------------------------------------------------------------------
# Autonomous Agent Tasks (Control Plane Orchestration + Resumable SSE)
# ---------------------------------------------------------------------------
@router.post("/api/v1/tasks", status_code=status.HTTP_202_ACCEPTED)
async def create_task(req: CreateTaskRequest, request: Request):
    snapshot = _orchestrator(request).start_task(req)
    return {
        "task_id": snapshot.task_id,
        "status": snapshot.status,
        "preset": snapshot.preset,
        "poll_url": f"/api/v1/tasks/{snapshot.task_id}",
        "stream_url": f"/api/v1/tasks/{snapshot.task_id}/stream",
    }


@router.get("/api/v1/tasks")
async def list_tasks(request: Request):
    return _orchestrator(request).list_tasks()


@router.get("/api/v1/tasks/{task_id}")
async def get_task(task_id: str, request: Request):
    snap = _orchestrator(request).get_task(task_id)
    if snap is None:
        raise HTTPException(status_code=404, detail=f"Task '{task_id}' not found.")
    return snap


@router.get("/api/v1/tasks/{task_id}/stream")
async def stream_task(
    task_id: str,
    request: Request,
    after_seq: int = Query(default=0, ge=0),
    last_event_id: str | None = Header(default=None, alias="Last-Event-ID"),
):
    orch = _orchestrator(request)
    if orch.get_task(task_id) is None:
        raise HTTPException(status_code=404, detail=f"Task '{task_id}' not found.")

    cursor = after_seq
    if last_event_id and last_event_id.isdigit():
        cursor = max(cursor, int(last_event_id))

    async def event_generator():
        stream = orch.stream_events(task_id, after_seq=cursor)
        aiter = stream.__aiter__()
        try:
            while True:
                if await request.is_disconnected():
                    break
                try:
                    event = await asyncio.wait_for(aiter.__anext__(), timeout=15.0)
                except asyncio.TimeoutError:
                    yield ": keep-alive\n\n"
                    continue
                except StopAsyncIteration:
                    break

                data = json.dumps(event.model_dump())
                yield f"id: {event.seq}\nevent: {event.event_type}\ndata: {data}\n\n"
        except asyncio.CancelledError:
            pass

    return StreamingResponse(
        event_generator(),
        media_type="text/event-stream",
        headers={
            "Cache-Control": "no-cache",
            "Connection": "keep-alive",
            "X-Accel-Buffering": "no",
        },
    )


# ---------------------------------------------------------------------------
# Direct Ephemeral Sandbox Lifecycle & Audited RPC Tool Bridge
# ---------------------------------------------------------------------------
@router.get("/api/v1/sandboxes")
async def list_sandboxes(request: Request):
    return _manager(request).list_sandboxes()


@router.post("/api/v1/sandboxes", status_code=status.HTTP_201_CREATED)
async def claim_sandbox(request: Request, req: CreateSandboxRequest | None = None):
    owner = req.owner if req else "operator"
    return await _manager(request).claim_sandbox(owner=owner)


@router.get("/api/v1/sandboxes/{sandbox_id}")
async def get_sandbox(sandbox_id: str, request: Request):
    try:
        return _manager(request).get_sandbox(sandbox_id)
    except SandboxNotFoundError as exc:
        raise HTTPException(status_code=404, detail=str(exc))


@router.post("/api/v1/sandboxes/{sandbox_id}/exec")
async def exec_in_sandbox(sandbox_id: str, req: ExecRequest, request: Request):
    method = RpcMethod.EXEC_PYTHON if req.kind == "python" else RpcMethod.EXEC_SHELL
    params = {"code": req.code} if req.kind == "python" else {"command": req.code}
    try:
        return await _manager(request).call_rpc(
            sandbox_id,
            method,
            params,
            actor="operator",
            timeout_seconds=req.timeout_seconds,
        )
    except SandboxNotFoundError as exc:
        raise HTTPException(status_code=404, detail=str(exc))
    except SandboxStateError as exc:
        raise HTTPException(status_code=409, detail=str(exc))
    except PolicyViolationError as exc:
        raise HTTPException(
            status_code=403,
            detail={
                "error": "policy_denied",
                "reason": exc.reason,
                "audit_id": exc.audit_entry.audit_id,
            },
        )


@router.get("/api/v1/sandboxes/{sandbox_id}/files")
async def list_sandbox_files(sandbox_id: str, request: Request):
    try:
        return await _manager(request).call_rpc(sandbox_id, RpcMethod.FS_LIST, {}, actor="operator")
    except SandboxNotFoundError as exc:
        raise HTTPException(status_code=404, detail=str(exc))
    except SandboxStateError as exc:
        raise HTTPException(status_code=409, detail=str(exc))
    except PolicyViolationError as exc:
        raise HTTPException(status_code=403, detail={"error": "policy_denied", "reason": exc.reason})


@router.get("/api/v1/sandboxes/{sandbox_id}/file")
async def read_sandbox_file(
    sandbox_id: str,
    request: Request,
    path: str = Query(..., min_length=1),
):
    try:
        resp = await _manager(request).call_rpc(
            sandbox_id,
            RpcMethod.FS_READ,
            {"path": path},
            actor="operator",
        )
        if not resp.ok:
            raise HTTPException(status_code=404, detail=resp.error or "File not found")
        return resp
    except SandboxNotFoundError as exc:
        raise HTTPException(status_code=404, detail=str(exc))
    except SandboxStateError as exc:
        raise HTTPException(status_code=409, detail=str(exc))
    except PolicyViolationError as exc:
        raise HTTPException(
            status_code=403,
            detail={
                "error": "policy_denied",
                "reason": exc.reason,
                "audit_id": exc.audit_entry.audit_id,
            },
        )


@router.post("/api/v1/sandboxes/{sandbox_id}/files")
async def write_sandbox_file(sandbox_id: str, req: WriteFileRequest, request: Request):
    try:
        return await _manager(request).call_rpc(
            sandbox_id,
            RpcMethod.FS_WRITE,
            {"path": req.path, "content": req.content},
            actor="operator",
        )
    except SandboxNotFoundError as exc:
        raise HTTPException(status_code=404, detail=str(exc))
    except SandboxStateError as exc:
        raise HTTPException(status_code=409, detail=str(exc))
    except PolicyViolationError as exc:
        raise HTTPException(
            status_code=403,
            detail={
                "error": "policy_denied",
                "reason": exc.reason,
                "audit_id": exc.audit_entry.audit_id,
            },
        )


@router.get("/api/v1/sandboxes/{sandbox_id}/inspect")
async def inspect_sandbox(sandbox_id: str, request: Request):
    try:
        return await _manager(request).call_rpc(sandbox_id, RpcMethod.SYS_INSPECT, {}, actor="operator")
    except SandboxNotFoundError as exc:
        raise HTTPException(status_code=404, detail=str(exc))
    except SandboxStateError as exc:
        raise HTTPException(status_code=409, detail=str(exc))
    except PolicyViolationError as exc:
        raise HTTPException(status_code=403, detail={"error": "policy_denied", "reason": exc.reason})


@router.post("/api/v1/sandboxes/{sandbox_id}/destroy")
@router.delete("/api/v1/sandboxes/{sandbox_id}")
async def destroy_sandbox(sandbox_id: str, request: Request):
    try:
        return await _manager(request).destroy_sandbox(sandbox_id, reason="operator_destroy")
    except SandboxNotFoundError as exc:
        raise HTTPException(status_code=404, detail=str(exc))


# ---------------------------------------------------------------------------
# Control Plane Policy & RPC Audit Log
# ---------------------------------------------------------------------------
@router.get("/api/v1/audit")
async def get_audit_log(
    request: Request,
    limit: int = Query(default=50, ge=1, le=200),
    sandbox_id: str | None = Query(default=None),
):
    return _policy(request).recent_entries(limit=limit, sandbox_id=sandbox_id)
