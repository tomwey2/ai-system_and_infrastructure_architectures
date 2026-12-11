# backend/api.py
import asyncio
import json
import logging
import uuid
from collections import deque
from collections.abc import AsyncIterator

from fastapi import APIRouter, HTTPException, Request, status
from fastapi.responses import StreamingResponse
from nats.js.api import AckPolicy, ConsumerConfig, DeliverPolicy

from mesh import CaseAlreadyExistsError, CaseNotFoundError, EventMeshClient
from shared import (
    NATS_MONITOR_URL,
    BlackboardState,
    CaseStatus,
    CaseSummary,
    ComplianceFailMode,
    CreateCaseRequest,
    CreateCaseResponse,
    HealthResponse,
    InjectAddendumRequest,
    InjectAddendumResponse,
    MeshEvent,
    MeshEventRecord,
    MeshTopologyResponse,
    ReplayDLQRequest,
    ReplayDLQResponse,
    WebhookSinkRecord,
    case_subject,
    case_wildcard_subject,
    new_case_id,
    utc_now_iso,
    validate_case_id,
    verify_webhook_signature,
)

logger = logging.getLogger(__name__)

router = APIRouter()


def _get_mesh(request: Request) -> EventMeshClient:
    return request.app.state.mesh


def _parse_case_id_or_400(case_id: str) -> str:
    try:
        return validate_case_id(case_id)
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc


@router.post("/api/v1/cases", response_model=CreateCaseResponse, status_code=status.HTTP_202_ACCEPTED)
async def create_case(req: CreateCaseRequest, request: Request) -> CreateCaseResponse:
    """
    Accept a new case asynchronously (short-lived HTTP request):
    1. Atomically seed the Shared Blackboard in NATS KV (`kv.create`).
    2. Publish `mesh.cases.<case_id>.intake.submitted` onto JetStream.
    3. Return 202 Accepted with polling & observation URLs.
    """
    mesh = _get_mesh(request)
    case_id = _parse_case_id_or_400(req.case_id) if req.case_id else new_case_id()

    initial_state = BlackboardState(
        case_id=case_id,
        title=req.title,
        description=req.description,
        customer=req.customer,
        status=CaseStatus.OPEN,
        max_hops=req.max_hops,
        last_hop_count=req.initial_hop_count,
        compliance_fail_mode=req.compliance_fail_mode,
        simulate_cas_race=req.simulate_cas_race,
        webhook_url=(req.webhook_url or "").strip() or None,
    )

    try:
        created = await mesh.blackboard.create_case(initial_state)
    except CaseAlreadyExistsError:
        existing = await mesh.blackboard.get_case(case_id)
        if existing is None:
            raise HTTPException(status_code=500, detail="Case disappeared during idempotent lookup")
        return CreateCaseResponse(
            case_id=case_id,
            status=existing.status,
            already_existed=True,
            event_id=None,
            blackboard_revision=existing.revision,
            poll_url=f"/api/v1/cases/{case_id}",
            events_url=f"/api/v1/cases/{case_id}/events",
            stream_url=f"/api/v1/cases/{case_id}/stream",
        )

    intake_event = MeshEvent(
        case_id=case_id,
        causation_id=None,
        event_type="intake.submitted",
        subject=case_subject(case_id, "intake.submitted"),
        producer="intake-gateway",
        hop_count=req.initial_hop_count,
        max_hops=req.max_hops,
        payload={
            "title": req.title,
            "customer": req.customer,
            "compliance_fail_mode": req.compliance_fail_mode.value,
            "simulate_cas_race": req.simulate_cas_race,
            "blackboard_revision": created.revision,
        },
    )
    await mesh.publish_event(intake_event)

    return CreateCaseResponse(
        case_id=case_id,
        status=created.status,
        already_existed=False,
        event_id=intake_event.event_id,
        blackboard_revision=created.revision,
        poll_url=f"/api/v1/cases/{case_id}",
        events_url=f"/api/v1/cases/{case_id}/events",
        stream_url=f"/api/v1/cases/{case_id}/stream",
    )


@router.get("/api/v1/cases", response_model=list[CaseSummary])
async def list_cases(request: Request) -> list[CaseSummary]:
    """List all cases currently stored on the shared NATS KV Blackboard."""
    mesh = _get_mesh(request)
    states = await mesh.blackboard.list_cases()
    return [
        CaseSummary(
            case_id=s.case_id,
            title=s.title,
            customer=s.customer,
            status=s.status,
            revision=s.revision,
            cas_conflicts=s.cas_conflicts,
            findings_count=len(s.findings),
            required_specialists=len(s.triage.required_specialists) if s.triage else 0,
            has_synthesis=s.synthesis is not None,
            has_dlq=s.dlq is not None,
            webhook_count=len(s.webhook_receipts),
            updated_at=s.updated_at,
        )
        for s in states
    ]


@router.get("/api/v1/cases/{case_id}", response_model=BlackboardState)
async def get_case(case_id: str, request: Request) -> BlackboardState:
    """Poll the latest shared Blackboard snapshot for a case."""
    valid_id = _parse_case_id_or_400(case_id)
    mesh = _get_mesh(request)
    state = await mesh.blackboard.get_case(valid_id)
    if state is None:
        raise HTTPException(status_code=404, detail=f"Case '{valid_id}' not found on blackboard")
    return state


@router.get("/api/v1/cases/{case_id}/events", response_model=list[MeshEventRecord])
async def get_case_events(case_id: str, request: Request) -> list[MeshEventRecord]:
    """Fetch the complete ordered JetStream causal event trail for a case."""
    valid_id = _parse_case_id_or_400(case_id)
    mesh = _get_mesh(request)
    return await mesh.list_case_events(valid_id)


@router.get("/api/v1/cases/{case_id}/stream")
async def stream_case(case_id: str, request: Request) -> StreamingResponse:
    """
    Optional live SSE observer bridging JetStream events + Blackboard KV updates for the demo UI.
    Production async/batch consumers typically rely on Polling (`GET /cases/{id}`) and Webhooks.
    """
    valid_id = _parse_case_id_or_400(case_id)
    mesh = _get_mesh(request)

    initial_state = await mesh.blackboard.get_case(valid_id)
    if initial_state is None:
        raise HTTPException(status_code=404, detail=f"Case '{valid_id}' not found on blackboard")

    async def event_generator() -> AsyncIterator[str]:
        queue: asyncio.Queue[tuple[str, str]] = asyncio.Queue(maxsize=256)
        stop_event = asyncio.Event()

        def _enqueue(event_name: str, data_json: str) -> None:
            try:
                queue.put_nowait((event_name, data_json))
            except asyncio.QueueFull:
                pass

        async def _watch_blackboard() -> None:
            watcher = None
            try:
                watcher = await mesh.blackboard.kv.watch(valid_id, include_history=False)
                async for entry in watcher:
                    if stop_event.is_set():
                        break
                    if entry is None:
                        continue
                    if entry.operation in ("DEL", "PURGE") or entry.value is None:
                        _enqueue("blackboard.deleted", json.dumps({"case_id": valid_id}))
                        break
                    state = BlackboardState.model_validate_json(entry.value)
                    state.revision = entry.revision
                    _enqueue("blackboard.updated", state.model_dump_json())
            except asyncio.CancelledError:
                pass
            except Exception as exc:
                logger.debug("Blackboard watcher closed for %s: %s", valid_id, exc)
            finally:
                if watcher is not None:
                    try:
                        await watcher.stop()
                    except Exception:
                        pass

        async def _watch_events() -> None:
            sub = None
            try:
                sub = await mesh.js.pull_subscribe(
                    subject=case_wildcard_subject(valid_id),
                    stream=mesh.stream_name,
                    config=ConsumerConfig(
                        deliver_policy=DeliverPolicy.ALL,
                        ack_policy=AckPolicy.NONE,
                    ),
                )
                while not stop_event.is_set():
                    try:
                        msgs = await sub.fetch(batch=16, timeout=1.0)
                    except TimeoutError:
                        continue
                    for msg in msgs:
                        event = MeshEvent.model_validate_json(msg.data)
                        record = MeshEventRecord(
                            **event.model_dump(),
                            stream_seq=msg.metadata.sequence.stream,
                            delivery_attempt=msg.metadata.num_delivered,
                        )
                        _enqueue("mesh.event", record.model_dump_json())
            except asyncio.CancelledError:
                pass
            except Exception as exc:
                logger.debug("Event watcher closed for %s: %s", valid_id, exc)
            finally:
                if sub is not None:
                    try:
                        await sub.unsubscribe()
                    except Exception:
                        pass

        bb_task = asyncio.create_task(_watch_blackboard())
        ev_task = asyncio.create_task(_watch_events())

        try:
            # Emit initial authoritative snapshot immediately
            yield f"event: blackboard.updated\ndata: {initial_state.model_dump_json()}\n\n"

            while True:
                if await request.is_disconnected():
                    break
                try:
                    event_name, payload = await asyncio.wait_for(queue.get(), timeout=15.0)
                    yield f"event: {event_name}\ndata: {payload}\n\n"
                except TimeoutError:
                    yield ": keepalive\n\n"
        finally:
            stop_event.set()
            bb_task.cancel()
            ev_task.cancel()
            await asyncio.gather(bb_task, ev_task, return_exceptions=True)

    return StreamingResponse(
        event_generator(),
        media_type="text/event-stream",
        headers={
            "Cache-Control": "no-cache",
            "Connection": "keep-alive",
            "X-Accel-Buffering": "no",
        },
    )


@router.post("/api/v1/cases/{case_id}/replay", response_model=ReplayDLQResponse)
async def replay_dlq_case(case_id: str, req: ReplayDLQRequest, request: Request) -> ReplayDLQResponse:
    """
    Recover a DLQ-escalated case by clearing the failure state on the Blackboard via CAS
    and re-publishing the failed subject onto the Event Mesh.
    """
    valid_id = _parse_case_id_or_400(case_id)
    mesh = _get_mesh(request)
    current = await mesh.blackboard.get_case(valid_id)
    if current is None:
        raise HTTPException(status_code=404, detail=f"Case '{valid_id}' not found")
    if current.dlq is None:
        raise HTTPException(
            status_code=409,
            detail=f"Case '{valid_id}' is not in DLQ state (status={current.status.value})",
        )

    failed_subject = current.dlq.failed_subject
    failed_event_id = current.dlq.failed_event_id
    prefix = f"{mesh.subject_prefix}.{valid_id}."
    event_type = failed_subject.removeprefix(prefix) if failed_subject.startswith(prefix) else "triage.completed"

    def _reset_for_replay(bb: BlackboardState) -> tuple[bool, None]:
        bb.dlq = None
        bb.status = CaseStatus.IN_PROGRESS if bb.triage else CaseStatus.OPEN
        if req.clear_failure_simulation:
            bb.compliance_fail_mode = ComplianceFailMode.NONE
        if bb.max_hops < 6:
            bb.max_hops = 8
        bb.notes.append(f"[DLQ Replay] {req.note}")
        bb.add_contributor("operator-replay")
        return True, None

    try:
        updated, _, _ = await mesh.blackboard.mutate_cas(
            valid_id,
            _reset_for_replay,
            producer="operator-replay",
        )
    except CaseNotFoundError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc

    replayed = MeshEvent(
        case_id=valid_id,
        causation_id=failed_event_id,
        event_type=event_type,
        subject=case_subject(valid_id, event_type),
        producer="operator-replay",
        hop_count=0,
        max_hops=updated.max_hops,
        payload={
            "replayed_from_event_id": failed_event_id,
            "note": req.note,
            "blackboard_revision": updated.revision,
        },
    )
    await mesh.publish_event(replayed)

    return ReplayDLQResponse(
        case_id=valid_id,
        replayed_event_id=replayed.event_id,
        replayed_subject=replayed.subject,
        status=updated.status,
        message=f"Re-published {replayed.subject} onto the Event Mesh; specialist agents will resume asynchronously.",
    )


@router.post("/api/v1/cases/{case_id}/addendum", response_model=InjectAddendumResponse)
async def inject_addendum(
    case_id: str,
    req: InjectAddendumRequest,
    request: Request,
) -> InjectAddendumResponse:
    """
    Append an external/human addendum directly onto the shared Blackboard via CAS.
    When `reopen_synthesis=true`, clears the prior synthesis and publishes `finding.addendum`
    so the Synthesizer agent re-converges dynamically without touching other specialists.
    """
    valid_id = _parse_case_id_or_400(case_id)
    mesh = _get_mesh(request)

    def _add_note(bb: BlackboardState) -> tuple[bool, bool]:
        bb.notes.append(f"[{req.author}] {req.note}")
        reopened = False
        if req.reopen_synthesis and bb.triage is not None:
            bb.synthesis = None
            bb.status = CaseStatus.IN_PROGRESS
            reopened = True
        bb.add_contributor(f"human:{req.author}")
        return True, reopened

    try:
        updated, cas_retries, reopened = await mesh.blackboard.mutate_cas(
            valid_id,
            _add_note,
            producer=f"human:{req.author}",
        )
    except CaseNotFoundError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc

    event_id: str | None = None
    if reopened:
        ev = MeshEvent(
            case_id=valid_id,
            event_type="finding.addendum",
            subject=case_subject(valid_id, "finding.addendum"),
            producer=f"human:{req.author}",
            hop_count=0,
            max_hops=updated.max_hops,
            payload={
                "author": req.author,
                "note": req.note,
                "blackboard_revision": updated.revision,
            },
        )
        await mesh.publish_event(ev)
        event_id = ev.event_id

    return InjectAddendumResponse(
        case_id=valid_id,
        revision=updated.revision,
        cas_conflicts=cas_retries,
        event_id=event_id,
        reopened_synthesis=reopened,
    )


@router.delete("/api/v1/cases/{case_id}")
async def delete_case(case_id: str, request: Request) -> dict[str, object]:
    valid_id = _parse_case_id_or_400(case_id)
    mesh = _get_mesh(request)
    deleted = await mesh.blackboard.delete_case(valid_id)
    if not deleted:
        raise HTTPException(status_code=404, detail=f"Case '{valid_id}' not found")
    return {"case_id": valid_id, "deleted": True}


@router.get("/api/v1/mesh/topology", response_model=MeshTopologyResponse)
async def get_mesh_topology(request: Request) -> MeshTopologyResponse:
    """Expose live JetStream stream metrics, durable agent consumers, and Blackboard count."""
    mesh = _get_mesh(request)
    return await mesh.get_topology()


@router.post("/api/v1/webhooks/sink", response_model=WebhookSinkRecord)
async def webhook_sink(request: Request) -> WebhookSinkRecord:
    """
    Built-in demo webhook receiver verifying `X-Mesh-Signature` HMAC-SHA256 headers
    so developers can observe real asynchronous webhook callbacks locally.
    """
    raw_body = await request.body()
    signature = request.headers.get("X-Mesh-Signature", "")
    valid = verify_webhook_signature(raw_body, signature)

    try:
        payload = json.loads(raw_body.decode("utf-8"))
    except json.JSONDecodeError as exc:
        raise HTTPException(status_code=400, detail="Invalid JSON webhook body") from exc

    record = WebhookSinkRecord(
        delivery_id=request.headers.get("X-Mesh-Delivery-Id") or str(payload.get("delivery_id") or uuid.uuid4().hex[:8]),
        case_id=request.headers.get("X-Mesh-Case-Id") or str(payload.get("case_id", "unknown")),
        event_type=request.headers.get("X-Mesh-Event-Type") or str(payload.get("event_type", "unknown")),
        signature_valid=valid,
        received_at=utc_now_iso(),
        payload=payload,
    )
    deliveries: deque[WebhookSinkRecord] = request.app.state.webhook_deliveries
    deliveries.appendleft(record)
    logger.info(
        "[WEBHOOK SINK] Received %s for case=%s (signature_valid=%s)",
        record.event_type,
        record.case_id,
        record.signature_valid,
    )
    return record


@router.get("/api/v1/webhooks/deliveries", response_model=list[WebhookSinkRecord])
async def list_webhook_deliveries(request: Request) -> list[WebhookSinkRecord]:
    deliveries: deque[WebhookSinkRecord] = request.app.state.webhook_deliveries
    return list(deliveries)


@router.get("/health", response_model=HealthResponse)
async def health(request: Request) -> HealthResponse:
    mesh = _get_mesh(request)
    topo = await mesh.get_topology()
    return HealthResponse(
        status="ok",
        nats_url=mesh.nats_url,
        stream_name=topo.stream_name,
        blackboard_bucket=topo.blackboard_bucket,
        stream_messages=topo.stream_messages,
        active_consumers=len(topo.consumers),
        nats_monitor_url=NATS_MONITOR_URL,
    )
