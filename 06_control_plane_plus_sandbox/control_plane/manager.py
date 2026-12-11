# control_plane/manager.py
"""Control Plane Sandbox Lifecycle Manager (Warm Pool, Audited RPC Proxy & TTL Reaper).

Key architectural guarantees:
1. Warm Pooling: Pre-boots clean, idle sandboxes so sessions claim a fresh
   isolated environment in milliseconds instead of waiting for cold boot.
2. Ephemeral Single-Session Isolation: An assigned sandbox is NEVER returned
   to the warm pool. Once tainted by untrusted execution, it is destroyed.
3. Audited RPC Proxy: Every tool call passes through PolicyEngine before
   crossing the Control Plane -> Sandbox boundary.
4. TTL & Idle Reaper: Automatically destroys forgotten or expired sandboxes
   so leaked containers/MicroVMs never accumulate.
"""

from __future__ import annotations

import asyncio
import logging
import time
from collections import deque
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from typing import Any
from uuid import uuid4

from sandbox import SandboxDriver, SandboxHandle
from shared import (
    PolicyDecision,
    PoolStats,
    RpcMethod,
    RpcRequest,
    RpcResponse,
    SANDBOX_CPUS,
    SANDBOX_IDLE_TTL_SECONDS,
    SANDBOX_MAX_EXECUTIONS,
    SANDBOX_MAX_FILE_BYTES,
    SANDBOX_MAX_OUTPUT_BYTES,
    SANDBOX_MAX_TTL_SECONDS,
    SANDBOX_MEMORY_MB,
    SANDBOX_PIDS_LIMIT,
    SANDBOX_REAPER_INTERVAL_SECONDS,
    SANDBOX_WARM_POOL_SIZE,
    SandboxState,
    SandboxSummary,
    utc_now,
)

from .policy import PolicyEngine

logger = logging.getLogger(__name__)


@dataclass
class ManagedSandbox:
    sandbox_id: str
    handle: SandboxHandle
    state: SandboxState
    created_at: datetime
    last_activity_at: datetime
    boot_ms: float
    boot_mode: str = "cold_start"
    provision_ms: float = 0.0
    claimed_at: datetime | None = None
    expires_at: datetime | None = None
    destroyed_at: datetime | None = None
    destroy_reason: str | None = None
    task_id: str | None = None
    owner: str = "pool"
    exec_count: int = 0
    rpc_lock: asyncio.Lock = field(default_factory=asyncio.Lock)

    def to_summary(self) -> SandboxSummary:
        return SandboxSummary(
            sandbox_id=self.sandbox_id,
            backend=self.handle.backend,
            isolation_level=self.handle.isolation_level,
            state=self.state,
            boot_mode=self.boot_mode,
            provision_ms=round(self.provision_ms, 2),
            container_ref=self.handle.container_ref,
            task_id=self.task_id,
            owner=self.owner,
            created_at=self.created_at.isoformat(),
            claimed_at=self.claimed_at.isoformat() if self.claimed_at else None,
            last_activity_at=self.last_activity_at.isoformat(),
            expires_at=self.expires_at.isoformat() if self.expires_at else None,
            destroyed_at=self.destroyed_at.isoformat() if self.destroyed_at else None,
            destroy_reason=self.destroy_reason,
            exec_count=self.exec_count,
            max_executions=SANDBOX_MAX_EXECUTIONS,
            network_mode=self.handle.network_mode,
            read_only_rootfs=self.handle.read_only_rootfs,
            memory_mb=SANDBOX_MEMORY_MB,
            cpus=SANDBOX_CPUS,
            pids_limit=SANDBOX_PIDS_LIMIT,
        )


class SandboxNotFoundError(KeyError):
    pass


class SandboxStateError(RuntimeError):
    pass


class SandboxManager:
    def __init__(
        self,
        driver: SandboxDriver,
        policy: PolicyEngine,
        warm_pool_size: int = SANDBOX_WARM_POOL_SIZE,
    ) -> None:
        self.driver = driver
        self.policy = policy
        self.warm_pool_size = warm_pool_size

        self._pool_lock = asyncio.Lock()
        self._warm_pool: deque[ManagedSandbox] = deque()
        self._active: dict[str, ManagedSandbox] = {}
        self._history: deque[SandboxSummary] = deque(maxlen=40)

        self._warming_count = 0
        self._total_provisioned = 0
        self._total_destroyed = 0
        self._warm_claims = 0
        self._cold_claims = 0
        self._warm_claim_latencies: deque[float] = deque(maxlen=50)
        self._cold_boot_latencies: deque[float] = deque(maxlen=50)

        self._closing = False
        self._reaper_task: asyncio.Task[None] | None = None
        self._bg_tasks: set[asyncio.Task[Any]] = set()

    async def start(self) -> None:
        await self.driver.cleanup_orphans()
        self._closing = False
        self._reaper_task = asyncio.create_task(self._reaper_loop(), name="sandbox-ttl-reaper")
        if self.warm_pool_size > 0:
            self._schedule_replenish()

    async def stop(self) -> None:
        self._closing = True
        if self._reaper_task:
            self._reaper_task.cancel()
            try:
                await self._reaper_task
            except asyncio.CancelledError:
                pass

        for task in list(self._bg_tasks):
            task.cancel()
        if self._bg_tasks:
            await asyncio.gather(*self._bg_tasks, return_exceptions=True)

        # Destroy all active and warm-pool sandboxes cleanly so zero containers leak
        sandboxes_to_destroy: list[ManagedSandbox] = []
        async with self._pool_lock:
            sandboxes_to_destroy.extend(self._warm_pool)
            self._warm_pool.clear()
            sandboxes_to_destroy.extend(self._active.values())
            self._active.clear()

        if sandboxes_to_destroy:
            logger.info("Tearing down %d sandbox(es) during graceful shutdown...", len(sandboxes_to_destroy))
            await asyncio.gather(
                *(self._destroy_managed(sbx, reason="control_plane_shutdown") for sbx in sandboxes_to_destroy),
                return_exceptions=True,
            )

    def _track_bg(self, coro: Any) -> None:
        task = asyncio.create_task(coro)
        self._bg_tasks.add(task)
        task.add_done_callback(self._bg_tasks.discard)

    def _schedule_replenish(self) -> None:
        if not self._closing and self.warm_pool_size > 0:
            self._track_bg(self._replenish_warm_pool())

    async def _boot_fresh_sandbox(self) -> ManagedSandbox:
        sandbox_id = f"sbx-{uuid4().hex[:8]}"
        start = time.perf_counter()
        handle = await self.driver.create(sandbox_id)
        boot_ms = round((time.perf_counter() - start) * 1000.0, 2)
        now = utc_now()
        self._total_provisioned += 1
        self._cold_boot_latencies.append(boot_ms)
        return ManagedSandbox(
            sandbox_id=sandbox_id,
            handle=handle,
            state=SandboxState.WARM_IDLE,
            created_at=now,
            last_activity_at=now,
            boot_ms=boot_ms,
            provision_ms=boot_ms,
        )

    async def _replenish_warm_pool(self) -> None:
        while not self._closing:
            async with self._pool_lock:
                deficit = self.warm_pool_size - (len(self._warm_pool) + self._warming_count)
                if deficit <= 0:
                    return
                self._warming_count += 1

            try:
                sbx = await self._boot_fresh_sandbox()
                if self._closing:
                    await self._destroy_managed(sbx, reason="shutdown_during_warm")
                    return
                async with self._pool_lock:
                    self._warm_pool.append(sbx)
                logger.info(
                    "Pre-warmed clean sandbox %s (%s) in %.1f ms (warm_ready=%d).",
                    sbx.sandbox_id,
                    sbx.handle.backend,
                    sbx.boot_ms,
                    len(self._warm_pool),
                )
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                logger.warning("Warm-pool boot failed: %s", exc)
                return
            finally:
                async with self._pool_lock:
                    self._warming_count = max(0, self._warming_count - 1)

    async def claim_sandbox(self, *, owner: str = "agent", task_id: str | None = None) -> SandboxSummary:
        """Claim a clean ephemeral sandbox (preferring the Warm Pool, else cold-booting)."""
        claim_start = time.perf_counter()
        sbx: ManagedSandbox | None = None

        async with self._pool_lock:
            if self._warm_pool:
                sbx = self._warm_pool.popleft()

        if sbx is not None:
            now = utc_now()
            claim_ms = round((time.perf_counter() - claim_start) * 1000.0, 2)
            sbx.state = SandboxState.ASSIGNED
            sbx.boot_mode = "warm_pool"
            sbx.provision_ms = claim_ms
            sbx.claimed_at = now
            sbx.last_activity_at = now
            sbx.expires_at = now + timedelta(seconds=SANDBOX_MAX_TTL_SECONDS)
            sbx.owner = owner
            sbx.task_id = task_id
            async with self._pool_lock:
                self._active[sbx.sandbox_id] = sbx
                self._warm_claims += 1
                self._warm_claim_latencies.append(claim_ms)
            self._schedule_replenish()
            logger.info(
                "Claimed warm sandbox %s for %s in %.2f ms (original cold boot was %.1f ms).",
                sbx.sandbox_id,
                owner,
                claim_ms,
                sbx.boot_ms,
            )
            return sbx.to_summary()

        # Warm pool empty: cold-boot synchronously
        sbx = await self._boot_fresh_sandbox()
        now = utc_now()
        sbx.state = SandboxState.ASSIGNED
        sbx.boot_mode = "cold_start"
        sbx.provision_ms = sbx.boot_ms
        sbx.claimed_at = now
        sbx.last_activity_at = now
        sbx.expires_at = now + timedelta(seconds=SANDBOX_MAX_TTL_SECONDS)
        sbx.owner = owner
        sbx.task_id = task_id
        async with self._pool_lock:
            self._active[sbx.sandbox_id] = sbx
            self._cold_claims += 1
        self._schedule_replenish()
        logger.info("Cold-booted sandbox %s for %s in %.1f ms.", sbx.sandbox_id, owner, sbx.boot_ms)
        return sbx.to_summary()

    async def call_rpc(
        self,
        sandbox_id: str,
        method: RpcMethod,
        params: dict[str, Any] | None = None,
        *,
        actor: str = "operator",
        task_id: str | None = None,
        timeout_seconds: float | None = None,
    ) -> RpcResponse:
        """Evaluate Control Plane policy and invoke a typed JSON-RPC method inside the sandbox."""
        sbx = self._active.get(sandbox_id)
        if sbx is None:
            raise SandboxNotFoundError(f"Sandbox '{sandbox_id}' is not active (not found or already destroyed).")
        if sbx.state in (SandboxState.DESTROYING, SandboxState.DESTROYED):
            raise SandboxStateError(f"Sandbox '{sandbox_id}' is already {sbx.state.value}.")

        raw_params = params or {}
        sanitized_params, effective_timeout = self.policy.evaluate(
            sandbox_id=sandbox_id,
            method=method,
            params=raw_params,
            exec_count=sbx.exec_count,
            timeout_seconds=timeout_seconds,
            actor=actor,
            task_id=task_id or sbx.task_id,
        )

        rpc_req = RpcRequest(
            rpc_id=f"rpc-{uuid4().hex[:10]}",
            method=method,
            params=sanitized_params,
            timeout_seconds=effective_timeout,
            max_output_bytes=SANDBOX_MAX_OUTPUT_BYTES,
            max_file_bytes=SANDBOX_MAX_FILE_BYTES,
        )

        async with sbx.rpc_lock:
            if sbx.state in (SandboxState.DESTROYING, SandboxState.DESTROYED):
                raise SandboxStateError(f"Sandbox '{sandbox_id}' was destroyed before RPC started.")
            sbx.state = SandboxState.EXECUTING
            sbx.last_activity_at = utc_now()
            try:
                response = await self.driver.invoke_rpc(sbx.handle, rpc_req)
            finally:
                sbx.exec_count += 1
                sbx.last_activity_at = utc_now()
                if sbx.state == SandboxState.EXECUTING:
                    sbx.state = SandboxState.ASSIGNED

        self.policy.record(
            sandbox_id=sandbox_id,
            task_id=task_id or sbx.task_id,
            actor=actor,
            method=method.value,
            decision=PolicyDecision.ALLOW,
            reason="Policy checks passed",
            duration_ms=response.duration_ms,
            exit_code=response.exit_code,
            summary=self.policy._summarize_params(method, sanitized_params),
        )
        return response

    async def destroy_sandbox(self, sandbox_id: str, reason: str = "explicit_destroy") -> SandboxSummary:
        """Permanently destroy an ephemeral sandbox (tainted sandboxes are never recycled)."""
        async with self._pool_lock:
            sbx = self._active.pop(sandbox_id, None)
        if sbx is None:
            # Check history for idempotent destroy response
            for item in self._history:
                if item.sandbox_id == sandbox_id:
                    return item
            raise SandboxNotFoundError(f"Sandbox '{sandbox_id}' not found.")
        return await self._destroy_managed(sbx, reason=reason)

    async def _destroy_managed(self, sbx: ManagedSandbox, reason: str) -> SandboxSummary:
        sbx.state = SandboxState.DESTROYING
        try:
            await self.driver.destroy(sbx.handle)
        finally:
            sbx.state = SandboxState.DESTROYED
            sbx.destroyed_at = utc_now()
            sbx.destroy_reason = reason
            self._total_destroyed += 1
            summary = sbx.to_summary()
            self._history.appendleft(summary)
        logger.info("Destroyed ephemeral sandbox %s (reason=%s).", sbx.sandbox_id, reason)
        return summary

    async def _reaper_loop(self) -> None:
        while not self._closing:
            try:
                await asyncio.sleep(SANDBOX_REAPER_INTERVAL_SECONDS)
                now = utc_now()
                expired: list[tuple[ManagedSandbox, str]] = []
                async with self._pool_lock:
                    for sbx in list(self._active.values()):
                        if sbx.state == SandboxState.EXECUTING:
                            continue
                        idle_secs = (now - sbx.last_activity_at).total_seconds()
                        if sbx.expires_at and now >= sbx.expires_at:
                            self._active.pop(sbx.sandbox_id, None)
                            expired.append((sbx, "max_ttl_expired"))
                        elif idle_secs >= SANDBOX_IDLE_TTL_SECONDS:
                            self._active.pop(sbx.sandbox_id, None)
                            expired.append((sbx, "idle_ttl_expired"))
                for sbx, reason in expired:
                    await self._destroy_managed(sbx, reason=reason)
            except asyncio.CancelledError:
                break
            except Exception as exc:
                logger.warning("TTL reaper error: %s", exc)

    def get_sandbox(self, sandbox_id: str) -> SandboxSummary:
        sbx = self._active.get(sandbox_id)
        if sbx:
            return sbx.to_summary()
        for warm in self._warm_pool:
            if warm.sandbox_id == sandbox_id:
                return warm.to_summary()
        for item in self._history:
            if item.sandbox_id == sandbox_id:
                return item
        raise SandboxNotFoundError(f"Sandbox '{sandbox_id}' not found.")

    def list_sandboxes(self) -> list[SandboxSummary]:
        items: list[SandboxSummary] = []
        items.extend(sbx.to_summary() for sbx in self._active.values())
        items.extend(sbx.to_summary() for sbx in self._warm_pool)
        items.extend(self._history)
        return items

    def pool_stats(self) -> PoolStats:
        avg_warm = (
            round(sum(self._warm_claim_latencies) / len(self._warm_claim_latencies), 2)
            if self._warm_claim_latencies
            else 0.0
        )
        avg_cold = (
            round(sum(self._cold_boot_latencies) / len(self._cold_boot_latencies), 2)
            if self._cold_boot_latencies
            else 0.0
        )
        return PoolStats(
            backend=self.driver.backend_name,
            isolation_level=self.driver.isolation_level,
            docker_available=self.driver.docker_available,
            docker_image=self.driver.docker_image,
            target_warm_size=self.warm_pool_size,
            warm_ready=len(self._warm_pool),
            warming=self._warming_count,
            active_assigned=len(self._active),
            total_provisioned=self._total_provisioned,
            total_destroyed=self._total_destroyed,
            warm_claims=self._warm_claims,
            cold_claims=self._cold_claims,
            avg_warm_claim_ms=avg_warm,
            avg_cold_boot_ms=avg_cold,
        )
