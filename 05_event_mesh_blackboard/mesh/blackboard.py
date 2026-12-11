# mesh/blackboard.py
import asyncio
import logging
import random
from collections.abc import Callable
from typing import TypeVar

from nats.js.errors import (
    KeyDeletedError,
    KeyNotFoundError,
    KeyWrongLastSequenceError,
    NoKeysError,
)
from nats.js.kv import KeyValue

from shared import BlackboardState, utc_now_iso

logger = logging.getLogger(__name__)

T = TypeVar("T")


class CaseAlreadyExistsError(Exception):
    """Raised when atomic KV create detects an existing case_id."""


class CaseNotFoundError(Exception):
    """Raised when a blackboard key does not exist or was deleted."""


class BlackboardConflictError(Exception):
    """Raised when CAS retries are exhausted under extreme contention."""


class BlackboardStore:
    """Shared Blackboard backed by NATS JetStream Key-Value with CAS revision checks."""

    def __init__(self, kv: KeyValue) -> None:
        self._kv = kv

    @property
    def kv(self) -> KeyValue:
        return self._kv

    async def create_case(self, state: BlackboardState) -> BlackboardState:
        """Atomically seed a new case on the blackboard (fails if case_id already exists)."""
        payload = state.model_dump_json().encode("utf-8")
        try:
            rev = await self._kv.create(state.case_id, payload)
        except KeyWrongLastSequenceError as exc:
            raise CaseAlreadyExistsError(f"Case '{state.case_id}' already exists") from exc
        state.revision = rev
        return state

    async def get_case(self, case_id: str) -> BlackboardState | None:
        """Fetch the latest blackboard state and its authoritative KV revision."""
        try:
            entry = await self._kv.get(case_id)
        except (KeyNotFoundError, KeyDeletedError):
            return None
        if entry.value is None:
            return None
        state = BlackboardState.model_validate_json(entry.value)
        state.revision = entry.revision
        return state

    async def mutate_cas(
        self,
        case_id: str,
        mutator: Callable[[BlackboardState], tuple[bool, T]],
        *,
        max_retries: int = 12,
        producer: str = "unknown",
    ) -> tuple[BlackboardState, int, T]:
        """
        Optimistic Concurrency Control (Compare-And-Swap) read-modify-write loop.

        `mutator(state)` receives a freshly decoded `BlackboardState` and returns
        `(should_write, result)`. Returning `should_write=False` aborts without a
        write (used for idempotent skips or waiting on blackboard convergence).
        """
        conflicts = 0
        for attempt in range(1, max_retries + 1):
            try:
                entry = await self._kv.get(case_id)
            except (KeyNotFoundError, KeyDeletedError) as exc:
                raise CaseNotFoundError(f"Case '{case_id}' not found on blackboard") from exc

            if entry.value is None:
                raise CaseNotFoundError(f"Case '{case_id}' has empty value on blackboard")

            state = BlackboardState.model_validate_json(entry.value)
            state.revision = entry.revision

            should_write, result = mutator(state)
            if not should_write:
                return state, conflicts, result

            state.cas_conflicts += conflicts
            state.updated_at = utc_now_iso()
            payload = state.model_dump_json().encode("utf-8")

            try:
                new_rev = await self._kv.update(case_id, payload, last=entry.revision)
                state.revision = new_rev
                if conflicts > 0:
                    logger.info(
                        "[CAS] Resolved %d conflict(s) for case=%s producer=%s -> rev=%d",
                        conflicts,
                        case_id,
                        producer,
                        new_rev,
                    )
                return state, conflicts, result
            except KeyWrongLastSequenceError:
                conflicts += 1
                logger.info(
                    "[CAS] Conflict #%d on case=%s producer=%s (stale rev=%d); reloading & retrying",
                    conflicts,
                    case_id,
                    producer,
                    entry.revision,
                )
                if attempt < max_retries:
                    await asyncio.sleep(random.uniform(0.015, 0.055))

        raise BlackboardConflictError(
            f"Exhausted {max_retries} CAS retries mutating case '{case_id}' (producer={producer})"
        )

    async def list_cases(self) -> list[BlackboardState]:
        """Return all active cases currently stored in the Blackboard KV bucket."""
        try:
            keys = await self._kv.keys()
        except NoKeysError:
            return []

        cases: list[BlackboardState] = []
        for key in keys:
            state = await self.get_case(key)
            if state is not None:
                cases.append(state)
        cases.sort(key=lambda item: item.updated_at, reverse=True)
        return cases

    async def count_keys(self) -> int:
        try:
            keys = await self._kv.keys()
            return len(keys)
        except NoKeysError:
            return 0

    async def delete_case(self, case_id: str) -> bool:
        existing = await self.get_case(case_id)
        if existing is None:
            return False
        await self._kv.purge(case_id)
        return True
