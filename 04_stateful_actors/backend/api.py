# backend/api.py
import json
import logging
import uuid

from fastapi import APIRouter, HTTPException, Query, Request, WebSocket, WebSocketDisconnect

from actor import ActorRegistry, ActorStoppedError, MailboxFullError
from shared import (
    ActorSnapshot,
    ActorSummary,
    DeleteSessionResponse,
    HealthResponse,
    PassivateResponse,
    validate_session_id,
)

logger = logging.getLogger(__name__)

router = APIRouter()


def _get_registry(request: Request) -> ActorRegistry:
    return request.app.state.registry


def _parse_session_id_or_400(session_id: str) -> str:
    try:
        return validate_session_id(session_id)
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc


@router.websocket("/ws/sessions/{session_id}")
async def session_websocket(
    websocket: WebSocket,
    session_id: str,
    client_id: str | None = Query(default=None, max_length=64),
    name: str | None = Query(default=None, max_length=48),
    last_seq: int | None = Query(default=None, ge=0),
) -> None:
    """Persistent bidirectional WebSocket routed directly to the owning SessionActor."""
    try:
        validate_session_id(session_id)
    except ValueError as exc:
        await websocket.close(code=1008, reason=str(exc)[:120])
        return

    resolved_client_id = (client_id or "").strip() or f"peer-{uuid.uuid4().hex[:8]}"
    resolved_name = (name or "").strip() or resolved_client_id

    registry: ActorRegistry = websocket.app.state.registry
    await websocket.accept()

    actor = await registry.get_or_activate(session_id)
    try:
        await actor.attach_client(
            client_id=resolved_client_id,
            name=resolved_name,
            websocket=websocket,
            last_seq=last_seq,
        )
    except (ActorStoppedError, MailboxFullError) as exc:
        await websocket.close(code=1013, reason=str(exc)[:120])
        return

    try:
        while True:
            raw = await websocket.receive_text()
            try:
                msg = json.loads(raw)
            except json.JSONDecodeError:
                actor.send_client_error(resolved_client_id, "invalid_json", "Message must be valid JSON.")
                continue

            if not isinstance(msg, dict):
                actor.send_client_error(resolved_client_id, "invalid_frame", "JSON payload must be an object.")
                continue

            msg_type = msg.get("type")
            if msg_type == "ping":
                actor.send_pong(resolved_client_id, msg.get("client_ts"))
                continue

            try:
                if msg_type == "user_message":
                    text = str(msg.get("text", "")).strip()
                    if not text:
                        actor.send_client_error(
                            resolved_client_id, "empty_message", "user_message requires non-empty text."
                        )
                        continue
                    actor.enqueue_command(
                        "user_message",
                        {
                            "client_id": resolved_client_id,
                            "text": text[:4000],
                            "verbose": bool(msg.get("verbose", False)),
                        },
                    )
                elif msg_type == "barge_in":
                    text = msg.get("text")
                    actor.enqueue_command(
                        "barge_in",
                        {
                            "client_id": resolved_client_id,
                            "text": str(text)[:4000] if text is not None else None,
                            "verbose": bool(msg.get("verbose", False)),
                        },
                    )
                elif msg_type == "interrupt":
                    actor.enqueue_command("interrupt", {"client_id": resolved_client_id})
                elif msg_type == "scratchpad_update":
                    content = str(msg.get("content", ""))
                    actor.enqueue_command(
                        "scratchpad_update",
                        {"client_id": resolved_client_id, "content": content},
                    )
                elif msg_type == "reset":
                    actor.enqueue_command("reset", {"client_id": resolved_client_id})
                else:
                    actor.send_client_error(
                        resolved_client_id,
                        "unknown_type",
                        f"Unsupported message type: {msg_type!r}",
                    )
            except MailboxFullError as exc:
                actor.send_client_error(resolved_client_id, "mailbox_full", str(exc))
            except ActorStoppedError:
                break
    except WebSocketDisconnect:
        pass
    except Exception:
        logger.exception(
            "WebSocket receive error (session=%s, client=%s)",
            session_id,
            resolved_client_id,
        )
    finally:
        await actor.detach_client(resolved_client_id)


@router.get("/api/v1/actors", response_model=list[ActorSummary])
async def list_actors(request: Request) -> list[ActorSummary]:
    """List all active in-RAM actors and passivated on-disk sessions."""
    registry = _get_registry(request)
    return await registry.list_actors()


@router.get("/api/v1/sessions/{session_id}", response_model=ActorSnapshot)
async def get_session_snapshot(session_id: str, request: Request) -> ActorSnapshot:
    """Inspect a session's authoritative state without waking a passivated actor."""
    valid_id = _parse_session_id_or_400(session_id)
    registry = _get_registry(request)
    snapshot = await registry.get_snapshot(valid_id)
    if snapshot is None:
        raise HTTPException(status_code=404, detail=f"Session '{valid_id}' not found")
    return snapshot


@router.post("/api/v1/sessions/{session_id}/passivate", response_model=PassivateResponse)
async def passivate_session(session_id: str, request: Request) -> PassivateResponse:
    """Force immediate checkpoint + RAM eviction (hibernation demo)."""
    valid_id = _parse_session_id_or_400(session_id)
    registry = _get_registry(request)
    passivated = await registry.force_passivate(
        valid_id,
        reason="Manual passivation via REST API",
    )
    if not passivated:
        return PassivateResponse(
            session_id=valid_id,
            passivated=False,
            message="Actor is not currently active in RAM (already passivated or unknown).",
        )
    return PassivateResponse(
        session_id=valid_id,
        passivated=True,
        message="Actor checkpointed to SQLite and evicted from RAM. Reconnect to rehydrate.",
    )


@router.delete("/api/v1/sessions/{session_id}", response_model=DeleteSessionResponse)
async def delete_session(session_id: str, request: Request) -> DeleteSessionResponse:
    """Evict the actor from RAM and delete its persisted state."""
    valid_id = _parse_session_id_or_400(session_id)
    registry = _get_registry(request)
    deleted = await registry.delete_session(valid_id)
    if not deleted:
        raise HTTPException(status_code=404, detail=f"Session '{valid_id}' not found")
    return DeleteSessionResponse(session_id=valid_id, deleted=True)


@router.get("/health", response_model=HealthResponse)
async def health(request: Request) -> HealthResponse:
    registry = _get_registry(request)
    active, passivated, connections = await registry.runtime_counts()
    return HealthResponse(
        status="ok",
        active_actors=active,
        passivated_actors=passivated,
        total_connections=connections,
        db_path=registry.db_path,
        idle_ttl_seconds=registry.idle_ttl_seconds,
    )
