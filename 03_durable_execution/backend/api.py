# backend/api.py
import asyncio
import json
import logging
import time
import uuid
from collections.abc import AsyncIterator

from fastapi import APIRouter, HTTPException, Request, status
from fastapi.responses import StreamingResponse
from temporalio.client import Client, WorkflowExecutionStatus, WorkflowUpdateFailedError
from temporalio.contrib.pydantic import pydantic_data_converter
from temporalio.exceptions import ApplicationError, WorkflowAlreadyStartedError
from temporalio.service import RPCError, RPCStatusCode

from shared import (
    SSE_HEARTBEAT_SECONDS,
    SSE_POLL_INTERVAL_SECONDS,
    TASK_QUEUE,
    TEMPORAL_ADDRESS,
    TEMPORAL_NAMESPACE,
    TEMPORAL_UI_URL,
    TERMINAL_PHASES,
    DecisionAck,
    HumanDecision,
    WorkflowCreateRequest,
    WorkflowCreateResponse,
    WorkflowInput,
    WorkflowPhase,
    WorkflowState,
)
from worker.workflows import ResearchAndActionWorkflow

logger = logging.getLogger(__name__)

router = APIRouter()

TEMPORAL_STATUS_TO_PHASE: dict[WorkflowExecutionStatus, WorkflowPhase] = {
    WorkflowExecutionStatus.RUNNING: WorkflowPhase.QUEUED,
    WorkflowExecutionStatus.COMPLETED: WorkflowPhase.COMPLETED,
    WorkflowExecutionStatus.FAILED: WorkflowPhase.FAILED,
    WorkflowExecutionStatus.CANCELED: WorkflowPhase.CANCELLED,
    WorkflowExecutionStatus.TERMINATED: WorkflowPhase.CANCELLED,
    WorkflowExecutionStatus.TIMED_OUT: WorkflowPhase.TIMED_OUT,
}


def format_sse(event_type: str, data: str) -> str:
    return f"event: {event_type}\ndata: {data}\n\n"


def build_temporal_ui_url(workflow_id: str) -> str:
    base = TEMPORAL_UI_URL.rstrip("/")
    return f"{base}/namespaces/{TEMPORAL_NAMESPACE}/workflows/{workflow_id}"


async def get_temporal_client(request: Request) -> Client:
    client: Client | None = getattr(request.app.state, "temporal", None)
    if client is not None:
        return client
    try:
        client = await Client.connect(
            TEMPORAL_ADDRESS,
            namespace=TEMPORAL_NAMESPACE,
            data_converter=pydantic_data_converter,
        )
        request.app.state.temporal = client
        return client
    except Exception as exc:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail=f"Temporal server unavailable at {TEMPORAL_ADDRESS}: {exc}",
        ) from exc


async def fetch_workflow_state(client: Client, workflow_id: str) -> WorkflowState:
    """
    Fetch authoritative workflow state from Temporal:
    1. Describe the workflow directly on the Temporal server (succeeds even if all workers are offline).
    2. Query the workflow via an active worker for rich in-memory state (draft, timeline, research).
       If no worker is currently polling (e.g., during a worker restart demo), gracefully degrade
       to server-side execution metadata with `worker_reachable=False`.
    """
    handle = client.get_workflow_handle(workflow_id)
    try:
        desc = await handle.describe()
    except RPCError as exc:
        if exc.status == RPCStatusCode.NOT_FOUND:
            raise HTTPException(status_code=404, detail=f"Workflow '{workflow_id}' not found") from exc
        raise HTTPException(status_code=503, detail=f"Temporal RPC error: {exc.message}") from exc

    temporal_status = desc.status.name if desc.status is not None else "UNKNOWN"

    try:
        state: WorkflowState = await asyncio.wait_for(
            handle.query(ResearchAndActionWorkflow.get_state),
            timeout=2.5,
        )
        state.temporal_status = temporal_status
        state.worker_reachable = True
        return state
    except (TimeoutError, RPCError) as exc:
        # Worker may be temporarily stopped (e.g., during crash-recovery testing) or workflow terminated.
        logger.debug("Query fallback for %s (status=%s): %s", workflow_id, temporal_status, exc)
        fallback_phase = (
            TEMPORAL_STATUS_TO_PHASE.get(desc.status, WorkflowPhase.QUEUED)
            if desc.status is not None
            else WorkflowPhase.QUEUED
        )
        return WorkflowState(
            workflow_id=workflow_id,
            phase=fallback_phase,
            prompt="(Worker offline — state preserved in Temporal Event History)",
            model="",
            worker_reachable=False,
            temporal_status=temporal_status,
            error=(
                "No active worker responded to Temporal Query. "
                "Start `uv run python -m worker` to replay and resume automatically."
                if desc.status == WorkflowExecutionStatus.RUNNING
                else None
            ),
        )


@router.get("/health")
async def health(request: Request):
    connected = getattr(request.app.state, "temporal", None) is not None
    if not connected:
        try:
            await get_temporal_client(request)
            connected = True
        except HTTPException:
            connected = False
    return {
        "status": "ok" if connected else "degraded",
        "temporal_connected": connected,
        "temporal_address": TEMPORAL_ADDRESS,
        "namespace": TEMPORAL_NAMESPACE,
        "task_queue": TASK_QUEUE,
        "temporal_ui_url": TEMPORAL_UI_URL,
    }


@router.post(
    "/api/v1/workflows",
    response_model=WorkflowCreateResponse,
    status_code=status.HTTP_202_ACCEPTED,
)
async def create_workflow(payload: WorkflowCreateRequest, request: Request):
    client = await get_temporal_client(request)
    workflow_id = payload.workflow_id or f"agent-{uuid.uuid4().hex[:12]}"
    workflow_input = WorkflowInput(
        prompt=payload.prompt,
        model=payload.model,
        simulate_flaky_tool=payload.simulate_flaky_tool,
        simulate_commit_failure=payload.simulate_commit_failure,
        approval_timeout_seconds=payload.approval_timeout_seconds,
    )

    already_existed = False
    try:
        handle = await client.start_workflow(
            ResearchAndActionWorkflow.run,
            workflow_input,
            id=workflow_id,
            task_queue=TASK_QUEUE,
        )
        run_id = handle.first_execution_run_id or ""
    except WorkflowAlreadyStartedError as exc:
        # Idempotent workflow start: reuse the running execution if caller supplies the same workflow_id
        already_existed = True
        run_id = exc.run_id or ""
        logger.info("Idempotent start matched existing workflow_id=%s", workflow_id)
    except RPCError as exc:
        raise HTTPException(status_code=503, detail=f"Temporal RPC error: {exc.message}") from exc

    return WorkflowCreateResponse(
        workflow_id=workflow_id,
        run_id=run_id,
        status=WorkflowPhase.QUEUED,
        already_existed=already_existed,
        status_url=f"/api/v1/workflows/{workflow_id}",
        events_url=f"/api/v1/workflows/{workflow_id}/events",
        decision_url=f"/api/v1/workflows/{workflow_id}/decision",
        temporal_ui_url=build_temporal_ui_url(workflow_id),
    )


@router.get("/api/v1/workflows/{workflow_id}", response_model=WorkflowState)
async def get_workflow(workflow_id: str, request: Request):
    client = await get_temporal_client(request)
    return await fetch_workflow_state(client, workflow_id)


@router.post("/api/v1/workflows/{workflow_id}/decision", response_model=DecisionAck)
async def submit_workflow_decision(
    workflow_id: str,
    decision: HumanDecision,
    request: Request,
):
    """
    Deliver a Human-in-the-Loop decision via a validated Temporal Workflow Update.
    Returns 409 Conflict if the workflow is not waiting for approval, or 400 if validation fails.
    """
    client = await get_temporal_client(request)
    handle = client.get_workflow_handle(workflow_id)
    try:
        ack: DecisionAck = await asyncio.wait_for(
            handle.execute_update(ResearchAndActionWorkflow.submit_decision, decision),
            timeout=10.0,
        )
        return ack
    except TimeoutError as exc:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="Timed out waiting for a worker to validate the decision. Is the worker running?",
        ) from exc
    except WorkflowUpdateFailedError as exc:
        cause = exc.cause
        if isinstance(cause, ApplicationError):
            if cause.type in ("InvalidPhaseError", "RevisionLimitExceededError"):
                raise HTTPException(status_code=status.HTTP_409_CONFLICT, detail=cause.message) from exc
            raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail=cause.message) from exc
        raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail=str(exc)) from exc
    except RPCError as exc:
        if exc.status == RPCStatusCode.NOT_FOUND:
            raise HTTPException(status_code=404, detail=f"Workflow '{workflow_id}' not found") from exc
        if exc.status == RPCStatusCode.FAILED_PRECONDITION:
            raise HTTPException(
                status_code=status.HTTP_409_CONFLICT,
                detail="Workflow has already completed and can no longer accept decisions.",
            ) from exc
        raise HTTPException(status_code=503, detail=f"Temporal RPC error: {exc.message}") from exc


@router.post("/api/v1/workflows/{workflow_id}/cancel", status_code=status.HTTP_202_ACCEPTED)
async def cancel_workflow(workflow_id: str, request: Request):
    client = await get_temporal_client(request)
    handle = client.get_workflow_handle(workflow_id)
    try:
        await handle.cancel()
    except RPCError as exc:
        if exc.status == RPCStatusCode.NOT_FOUND:
            raise HTTPException(status_code=404, detail=f"Workflow '{workflow_id}' not found") from exc
        raise HTTPException(status_code=503, detail=f"Temporal RPC error: {exc.message}") from exc
    return {"workflow_id": workflow_id, "cancel_requested": True}


@router.get("/api/v1/workflows/{workflow_id}/events")
async def stream_workflow_events(workflow_id: str, request: Request):
    """
    Lightweight SSE bridge over Temporal Queries for real-time phase & timeline updates.
    Note: For sub-second LLM token streaming alongside Durable Execution, combine Temporal
    with Pattern 02 (Redis Streams + SSE) as an ephemeral token side-channel.
    """
    client = await get_temporal_client(request)
    # Verify workflow exists before opening the SSE response stream
    initial_state = await fetch_workflow_state(client, workflow_id)

    async def event_generator() -> AsyncIterator[str]:
        last_signature: str | None = None
        last_emit = time.monotonic()

        def signature_of(state: WorkflowState) -> str:
            return json.dumps(
                {
                    "phase": state.phase.value,
                    "temporal_status": state.temporal_status,
                    "worker_reachable": state.worker_reachable,
                    "revision": state.revision,
                    "timeline_len": len(state.timeline),
                    "reservation_id": state.reservation_id,
                    "result": state.result,
                    "error": state.error,
                },
                sort_keys=True,
            )

        try:
            yield "retry: 3000\n\n"
            current = initial_state

            while True:
                if await request.is_disconnected():
                    logger.info("Client disconnected from SSE stream (workflow_id=%s)", workflow_id)
                    break

                sig = signature_of(current)
                if sig != last_signature:
                    last_signature = sig
                    last_emit = time.monotonic()
                    is_terminal = (
                        current.phase in TERMINAL_PHASES
                        or current.temporal_status not in ("RUNNING", "UNKNOWN")
                    )
                    event_name = "workflow.terminal" if is_terminal else "workflow.state"
                    yield format_sse(event_name, current.model_dump_json())
                    if is_terminal:
                        return
                elif time.monotonic() - last_emit >= SSE_HEARTBEAT_SECONDS:
                    last_emit = time.monotonic()
                    yield ": keepalive\n\n"

                await asyncio.sleep(SSE_POLL_INTERVAL_SECONDS)
                current = await fetch_workflow_state(client, workflow_id)

        except asyncio.CancelledError:
            logger.info("SSE stream cancelled (workflow_id=%s)", workflow_id)
            raise

    return StreamingResponse(
        event_generator(),
        media_type="text/event-stream",
        headers={
            "Cache-Control": "no-cache, no-transform",
            "Connection": "keep-alive",
            "X-Accel-Buffering": "no",
        },
    )
