# actor/registry.py
import asyncio
import logging
from contextlib import suppress

from shared import (
    ACTOR_DB_PATH,
    ACTOR_IDLE_TTL_SECONDS,
    ACTOR_SWEEP_INTERVAL_SECONDS,
    TOKEN_DELAY_MS,
    ActorLifecycleState,
    ActorPhase,
    ActorSnapshot,
    ActorSummary,
    PersistedSessionState,
)

from .session_actor import SessionActor
from .storage import ActorStateStore

logger = logging.getLogger(__name__)


class ActorRegistry:
    """Virtual Actor Supervisor managing single-activation routing and hibernation.

    Guarantees:
    - Single Activation: at most one live `SessionActor` exists in RAM per `session_id`
      (enforced by per-session activation locks covering both activation and passivation).
    - Lazy Rehydration: connecting to a passivated session transparently loads its
      last checkpoint from co-located SQLite WAL storage and increments `activation_count`.
    - Idle Passivation: a background sweeper evicts actors from RAM once all clients
      have disconnected for `idle_ttl_seconds`, freeing memory while preserving state on disk.
    """

    def __init__(
        self,
        db_path: str = ACTOR_DB_PATH,
        *,
        idle_ttl_seconds: float = ACTOR_IDLE_TTL_SECONDS,
        sweep_interval_seconds: float = ACTOR_SWEEP_INTERVAL_SECONDS,
        token_delay_ms: int = TOKEN_DELAY_MS,
    ) -> None:
        self.db_path = db_path
        self.idle_ttl_seconds = idle_ttl_seconds
        self.sweep_interval_seconds = sweep_interval_seconds
        self.token_delay_ms = token_delay_ms

        self._storage = ActorStateStore(db_path)
        self._actors: dict[str, SessionActor] = {}
        self._session_locks: dict[str, asyncio.Lock] = {}
        self._sweeper_task: asyncio.Task[None] | None = None

    def _lock_for(self, session_id: str) -> asyncio.Lock:
        lock = self._session_locks.get(session_id)
        if lock is None:
            lock = asyncio.Lock()
            self._session_locks[session_id] = lock
        return lock

    async def start(self) -> None:
        if self._sweeper_task is None:
            self._sweeper_task = asyncio.create_task(
                self._idle_sweeper_loop(),
                name="actor-idle-sweeper",
            )
            logger.info(
                "ActorRegistry started (db=%s, idle_ttl=%.1fs, sweep=%.1fs)",
                self.db_path,
                self.idle_ttl_seconds,
                self.sweep_interval_seconds,
            )

    async def stop(self) -> None:
        if self._sweeper_task is not None:
            self._sweeper_task.cancel()
            with suppress(asyncio.CancelledError):
                await self._sweeper_task
            self._sweeper_task = None

        # Checkpoint and gracefully shut down every active actor in RAM
        for session_id in list(self._actors.keys()):
            await self.force_passivate(session_id, reason="Server shutting down")

        self._storage.close()
        logger.info("ActorRegistry stopped cleanly")

    async def get_or_activate(self, session_id: str) -> SessionActor:
        """Return the live in-memory actor or lazily rehydrate it from SQLite."""
        async with self._lock_for(session_id):
            existing = self._actors.get(session_id)
            if existing is not None and not existing.is_stopped:
                return existing

            persisted = await self._storage.load(session_id)
            rehydrated = persisted is not None
            state = persisted if persisted is not None else PersistedSessionState(session_id=session_id)
            state.metrics.activation_count += 1
            await self._storage.save(state)

            actor = SessionActor(
                session_id=session_id,
                state=state,
                storage=self._storage,
                rehydrated_from_disk=rehydrated,
                idle_ttl_seconds=self.idle_ttl_seconds,
                token_delay_ms=self.token_delay_ms,
            )
            actor.start()
            self._actors[session_id] = actor
            return actor

    async def get_snapshot(self, session_id: str) -> ActorSnapshot | None:
        """Inspect live RAM state if active, or persisted disk state without waking the actor."""
        actor = self._actors.get(session_id)
        if actor is not None and not actor.is_stopped:
            return actor.snapshot()

        persisted = await self._storage.load(session_id)
        if persisted is None:
            return None

        return ActorSnapshot(
            session_id=persisted.session_id,
            lifecycle=ActorLifecycleState.PASSIVATED,
            phase=ActorPhase.PASSIVATED,
            seq=persisted.seq,
            turn_counter=persisted.turn_counter,
            active_turn_id=None,
            turns=persisted.turns,
            scratchpad=persisted.scratchpad,
            scratchpad_version=persisted.scratchpad_version,
            connected_peers=[],
            metrics=persisted.metrics,
            mailbox_depth=0,
            idle_ttl_seconds=self.idle_ttl_seconds,
            idle_seconds=None,
            rehydrated_from_disk=False,
            created_at=persisted.created_at,
            updated_at=persisted.updated_at,
        )

    async def list_actors(self) -> list[ActorSummary]:
        """List all known sessions, clearly distinguishing ACTIVE (RAM) vs PASSIVATED (SQLite)."""
        summaries: dict[str, ActorSummary] = {}

        # 1. Start with persisted sessions on disk (PASSIVATED by default)
        for persisted in await self._storage.list_all():
            summaries[persisted.session_id] = ActorSummary(
                session_id=persisted.session_id,
                lifecycle=ActorLifecycleState.PASSIVATED,
                phase=ActorPhase.PASSIVATED,
                connected_clients=0,
                turn_count=len(persisted.turns),
                activation_count=persisted.metrics.activation_count,
                barge_in_count=persisted.metrics.barge_in_count,
                seq=persisted.seq,
                idle_seconds=None,
                updated_at=persisted.updated_at,
            )

        # 2. Overlay live in-RAM actors
        for session_id, actor in list(self._actors.items()):
            if actor.is_stopped:
                continue
            snap = actor.snapshot()
            summaries[session_id] = ActorSummary(
                session_id=session_id,
                lifecycle=ActorLifecycleState.ACTIVE,
                phase=snap.phase,
                connected_clients=len(snap.connected_peers),
                turn_count=len(snap.turns),
                activation_count=snap.metrics.activation_count,
                barge_in_count=snap.metrics.barge_in_count,
                seq=snap.seq,
                idle_seconds=snap.idle_seconds,
                updated_at=snap.updated_at,
            )

        ordered = sorted(summaries.values(), key=lambda item: item.updated_at, reverse=True)
        return sorted(ordered, key=lambda item: item.lifecycle != ActorLifecycleState.ACTIVE)

    async def force_passivate(
        self,
        session_id: str,
        *,
        reason: str = "Manual passivation requested",
    ) -> bool:
        """Force immediate checkpoint + RAM eviction for an active actor."""
        async with self._lock_for(session_id):
            actor = self._actors.get(session_id)
            if actor is None or actor.is_stopped:
                self._actors.pop(session_id, None)
                return False
            await actor.force_passivate(reason=reason)
            self._actors.pop(session_id, None)
            return True

    async def delete_session(self, session_id: str) -> bool:
        """Evict the actor from RAM (if active) and delete its persisted SQLite record."""
        async with self._lock_for(session_id):
            actor = self._actors.pop(session_id, None)
            if actor is not None and not actor.is_stopped:
                await actor.force_passivate(reason="Session deleted")
            deleted = await self._storage.delete(session_id)
            return deleted or actor is not None

    async def runtime_counts(self) -> tuple[int, int, int]:
        """Return (active_actors, passivated_actors, total_connections)."""
        active_ids = {sid for sid, actor in self._actors.items() if not actor.is_stopped}
        total_connections = sum(
            actor.connection_count for actor in self._actors.values() if not actor.is_stopped
        )
        all_persisted = await self._storage.list_all()
        passivated_count = sum(1 for s in all_persisted if s.session_id not in active_ids)
        return len(active_ids), passivated_count, total_connections

    async def _idle_sweeper_loop(self) -> None:
        try:
            while True:
                await asyncio.sleep(self.sweep_interval_seconds)
                for session_id in list(self._actors.keys()):
                    actor = self._actors.get(session_id)
                    if actor is None or actor.is_stopped:
                        continue
                    idle = actor.idle_seconds
                    if idle is None or idle < self.idle_ttl_seconds:
                        continue
                    async with self._lock_for(session_id):
                        current = self._actors.get(session_id)
                        if current is not actor or current.is_stopped:
                            continue
                        passivated = await current.try_passivate_if_idle()
                        if passivated:
                            self._actors.pop(session_id, None)
        except asyncio.CancelledError:
            raise
