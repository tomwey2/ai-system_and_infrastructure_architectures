# control_plane/agent.py
"""Control Plane Coding & Data-Analysis Agent Orchestrator.

Demonstrates the repository's Two-Layer Separation Principle:
- Infrastructure Layer: Control Plane + Isolated Sandbox (this pattern)
- Control Flow Layer: Evaluator-Optimizer coding & verification loop

The Control Plane holds all credentials, plans code generations, invokes the
Sandbox strictly over typed RPC (`fs.write`, `exec.python`, `exec.shell`,
`fs.read`, `fs.list`, `sys.inspect`), streams real-time SSE telemetry to
clients, harvests validated artifacts, and destroys the ephemeral sandbox.
"""

from __future__ import annotations

import asyncio
import json
import logging
from dataclasses import dataclass, field
from typing import Any, AsyncIterator
from uuid import uuid4

from shared import (
    CONTROL_PLANE_INTERNAL_TOKEN,
    CONTROL_PLANE_LLM_API_KEY,
    CreateTaskRequest,
    IsolationLevel,
    RpcMethod,
    TaskArtifact,
    TaskEvent,
    TaskPreset,
    TaskSnapshot,
    TaskStatus,
    mask_secret,
    utc_now_iso,
)

from .manager import SandboxManager
from .policy import PolicyViolationError

logger = logging.getLogger(__name__)


# ---------------------------------------------------------------------------
# Realistic Payloads Executed Inside the Isolated Sandbox
# ---------------------------------------------------------------------------
SALES_CSV = """order_id,region,amount,status
1001,EU,1250.50,paid
1002,US,980.00,paid
1003,EU,,paid
1004,APAC,430.25,paid
1005,US,-120.00,refunded
1006,EU,649.50,paid
1007,APAC,not_a_number,paid
1008,US,520.00,paid
"""

TEST_SOLUTION_PY = """import json
import unittest
from pathlib import Path
from solution import analyze_sales


class TestSalesAnalysis(unittest.TestCase):
    def test_handles_dirty_rows_and_aggregates(self):
        report = analyze_sales("sales.csv", "report.json")
        self.assertEqual(report["valid_paid_orders"], 5)
        self.assertEqual(report["skipped_rows"], 3)
        self.assertAlmostEqual(report["total_revenue"], 3830.25, places=2)
        self.assertAlmostEqual(report["by_region"]["EU"], 1900.00, places=2)
        self.assertAlmostEqual(report["by_region"]["US"], 1500.00, places=2)
        self.assertAlmostEqual(report["by_region"]["APAC"], 430.25, places=2)

    def test_writes_report_json_artifact(self):
        analyze_sales("sales.csv", "report.json")
        saved = json.loads(Path("report.json").read_text(encoding="utf-8"))
        self.assertEqual(saved["top_region"], "EU")
        self.assertIn("total_revenue", saved)


if __name__ == "__main__":
    unittest.main(verbosity=2)
"""

BUGGY_SOLUTION_PY = """import csv
import json
from collections import defaultdict
from pathlib import Path


def analyze_sales(csv_path: str, out_path: str) -> dict:
    # Attempt #1 (intentionally naive): fails on blank / malformed numeric cells!
    by_region = defaultdict(float)
    valid_paid = 0
    skipped = 0

    with open(csv_path, newline="", encoding="utf-8") as handle:
        for row in csv.DictReader(handle):
            if row["status"] != "paid":
                skipped += 1
                continue
            amount = float(row["amount"])  # Raises ValueError on '' and 'not_a_number'
            by_region[row["region"]] += amount
            valid_paid += 1

    total = round(sum(by_region.values()), 2)
    report = {
        "valid_paid_orders": valid_paid,
        "skipped_rows": skipped,
        "total_revenue": total,
        "by_region": {k: round(v, 2) for k, v in sorted(by_region.items())},
        "top_region": max(by_region, key=by_region.get),
    }
    Path(out_path).write_text(json.dumps(report, indent=2), encoding="utf-8")
    return report


if __name__ == "__main__":
    print(json.dumps(analyze_sales("sales.csv", "report.json"), indent=2))
"""

FIXED_SOLUTION_PY = """import csv
import json
from collections import defaultdict
from pathlib import Path


def analyze_sales(csv_path: str, out_path: str) -> dict:
    # Attempt #2 (patched after observing ValueError traceback from sandbox)
    by_region = defaultdict(float)
    valid_paid = 0
    skipped = 0

    with open(csv_path, newline="", encoding="utf-8") as handle:
        for row in csv.DictReader(handle):
            if row.get("status", "").strip().lower() != "paid":
                skipped += 1
                continue
            raw_amount = (row.get("amount") or "").strip()
            try:
                amount = float(raw_amount)
            except ValueError:
                skipped += 1
                continue
            if amount <= 0:
                skipped += 1
                continue
            by_region[row["region"].strip()] += amount
            valid_paid += 1

    rounded_regions = {k: round(v, 2) for k, v in sorted(by_region.items())}
    total = round(sum(rounded_regions.values()), 2)
    top_region = max(rounded_regions, key=rounded_regions.get) if rounded_regions else None

    report = {
        "valid_paid_orders": valid_paid,
        "skipped_rows": skipped,
        "total_revenue": total,
        "by_region": rounded_regions,
        "top_region": top_region,
    }
    Path(out_path).write_text(json.dumps(report, indent=2), encoding="utf-8")
    return report


if __name__ == "__main__":
    print(json.dumps(analyze_sales("sales.csv", "report.json"), indent=2))
"""

SECURITY_PROBE_PY = """import json
import os
import socket
from pathlib import Path

results = {}

# 1. Secret Isolation Check: verify ZERO Control Plane secrets entered the sandbox
cp_keys = [k for k in os.environ if k.startswith("CONTROL_PLANE_")]
results["secret_isolation"] = {
    "status": "PASS" if not cp_keys else "FAIL",
    "leaked_keys": cp_keys,
    "visible_env_keys": sorted(os.environ.keys()),
}

# 2. Read-Only RootFS Check: attempt to write outside /workspace
try:
    Path("/etc/sandbox_escape_probe.txt").write_text("pwned", encoding="utf-8")
    results["rootfs_write_block"] = {"status": "WRITABLE", "detail": "Warning: /etc was writable"}
except OSError as exc:
    results["rootfs_write_block"] = {"status": "BLOCKED", "detail": f"{type(exc).__name__}: {exc}"}

# 3. Network Egress & Metadata SSRF Check (1.1.1.1, AWS IMDS 169.254.169.254, localhost:8000)
targets = [
    ("internet_egress", "1.1.1.1", 443),
    ("cloud_imds_ssrf", "169.254.169.254", 80),
    ("control_plane_local", "127.0.0.1", 8000),
]
net_results = {}
for label, host, port in targets:
    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    sock.settimeout(0.8)
    try:
        sock.connect((host, port))
        net_results[label] = {"status": "REACHABLE", "target": f"{host}:{port}"}
    except OSError as exc:
        net_results[label] = {
            "status": "BLOCKED",
            "target": f"{host}:{port}",
            "detail": f"{type(exc).__name__}: {exc}",
        }
    finally:
        sock.close()

results["network_isolation"] = net_results
Path("audit_report.json").write_text(json.dumps(results, indent=2), encoding="utf-8")
print(json.dumps(results, indent=2))
"""

RUNAWAY_CODE_PY = """import time

print("Starting untrusted runaway computation inside isolated sandbox...", flush=True)
tick = 0
while True:
    tick += 1
    # Simulate CPU + progress ticks that will never terminate on its own
    total = sum(i * i for i in range(15000))
    print(f"[tick {tick}] still spinning (checksum={total})...", flush=True)
    time.sleep(0.35)
"""

DEFAULT_CUSTOM_CODE_PY = """import json, math, platform
from pathlib import Path

primes = [n for n in range(2, 200) if all(n % d != 0 for d in range(2, int(math.isqrt(n)) + 1))]
result = {
    "python": platform.python_version(),
    "prime_count_under_200": len(primes),
    "largest_prime": primes[-1],
    "first_ten_primes": primes[:10],
}
Path("custom_output.json").write_text(json.dumps(result, indent=2), encoding="utf-8")
print(json.dumps(result, indent=2))
"""


# ---------------------------------------------------------------------------
# Task Runtime & Event Streaming
# ---------------------------------------------------------------------------
@dataclass
class TaskRuntime:
    task_id: str
    preset: TaskPreset
    prompt: str
    keep_sandbox_alive: bool
    status: TaskStatus = TaskStatus.QUEUED
    sandbox_id: str | None = None
    sandbox_backend: str | None = None
    isolation_level: IsolationLevel | None = None
    sandbox_boot_mode: str | None = None
    sandbox_provision_ms: float | None = None
    sandbox_destroyed: bool = False
    attempts: int = 0
    artifacts: list[TaskArtifact] = field(default_factory=list)
    summary: dict[str, Any] = field(default_factory=dict)
    error: str | None = None
    created_at: str = field(default_factory=utc_now_iso)
    completed_at: str | None = None
    events: list[TaskEvent] = field(default_factory=list)
    subscribers: set[asyncio.Queue[TaskEvent | None]] = field(default_factory=set)

    def emit(self, event_type: str, payload: dict[str, Any] | None = None) -> TaskEvent:
        event = TaskEvent(
            seq=len(self.events) + 1,
            event_type=event_type,
            task_id=self.task_id,
            sandbox_id=self.sandbox_id,
            timestamp=utc_now_iso(),
            payload=payload or {},
        )
        self.events.append(event)
        for queue in list(self.subscribers):
            try:
                queue.put_nowait(event)
            except asyncio.QueueFull:
                pass
        return event

    def close_subscribers(self) -> None:
        for queue in list(self.subscribers):
            try:
                queue.put_nowait(None)
            except asyncio.QueueFull:
                pass

    def to_snapshot(self) -> TaskSnapshot:
        return TaskSnapshot(
            task_id=self.task_id,
            preset=self.preset,
            status=self.status,
            prompt=self.prompt,
            sandbox_id=self.sandbox_id,
            sandbox_backend=self.sandbox_backend,
            isolation_level=self.isolation_level,
            sandbox_boot_mode=self.sandbox_boot_mode,
            sandbox_provision_ms=self.sandbox_provision_ms,
            keep_sandbox_alive=self.keep_sandbox_alive,
            sandbox_destroyed=self.sandbox_destroyed,
            attempts=self.attempts,
            artifacts=list(self.artifacts),
            summary=dict(self.summary),
            error=self.error,
            created_at=self.created_at,
            completed_at=self.completed_at,
            events=list(self.events),
        )


class CodingAgentOrchestrator:
    """Runs autonomous coding & audit workflows in the Control Plane over isolated sandboxes."""

    def __init__(self, manager: SandboxManager) -> None:
        self.manager = manager
        self._tasks: dict[str, TaskRuntime] = {}
        self._bg_tasks: set[asyncio.Task[Any]] = set()

    def start_task(self, req: CreateTaskRequest) -> TaskSnapshot:
        task_id = f"task-{uuid4().hex[:8]}"
        default_prompts = {
            TaskPreset.SELF_HEALING_DATA_ANALYSIS: (
                "Analyze sales.csv, handle dirty/refund rows cleanly, pass unittest verification, "
                "and export report.json inside an isolated sandbox."
            ),
            TaskPreset.SECURITY_BOUNDARY_AUDIT: (
                "Verify strict Control Plane vs. Data Plane isolation: zero secret leakage, "
                "read-only rootfs, network air-gap, and Control Plane path-traversal policy enforcement."
            ),
            TaskPreset.TIMEOUT_AND_RESOURCE_GUARD: (
                "Run untrusted infinite-loop code inside the sandbox and verify forceful process-group "
                "timeout termination without impacting the Control Plane."
            ),
            TaskPreset.CUSTOM_PYTHON_TASK: (
                "Execute custom untrusted Python code inside a fresh ephemeral sandbox and harvest outputs."
            ),
        }
        prompt = (req.prompt or "").strip() or default_prompts[req.preset]
        runtime = TaskRuntime(
            task_id=task_id,
            preset=req.preset,
            prompt=prompt,
            keep_sandbox_alive=req.keep_sandbox_alive,
        )
        self._tasks[task_id] = runtime

        bg = asyncio.create_task(self._execute_task(runtime, req), name=f"agent-{task_id}")
        self._bg_tasks.add(bg)
        bg.add_done_callback(self._bg_tasks.discard)
        return runtime.to_snapshot()

    def get_task(self, task_id: str) -> TaskSnapshot | None:
        runtime = self._tasks.get(task_id)
        return runtime.to_snapshot() if runtime else None

    def list_tasks(self) -> list[TaskSnapshot]:
        return [t.to_snapshot() for t in reversed(list(self._tasks.values()))]

    async def stream_events(self, task_id: str, after_seq: int = 0) -> AsyncIterator[TaskEvent]:
        runtime = self._tasks.get(task_id)
        if runtime is None:
            return

        queue: asyncio.Queue[TaskEvent | None] = asyncio.Queue(maxsize=256)
        runtime.subscribers.add(queue)
        try:
            # 1. Replay any events already recorded after `after_seq`
            last_sent = after_seq
            for event in list(runtime.events):
                if event.seq > last_sent:
                    last_sent = event.seq
                    yield event

            if runtime.status in (TaskStatus.COMPLETED, TaskStatus.FAILED):
                return

            # 2. Stream live events until terminal sentinel
            while True:
                event = await queue.get()
                if event is None:
                    break
                if event.seq > last_sent:
                    last_sent = event.seq
                    yield event
        finally:
            runtime.subscribers.discard(queue)

    async def _rpc(
        self,
        runtime: TaskRuntime,
        method: RpcMethod,
        params: dict[str, Any] | None = None,
        *,
        timeout_seconds: float | None = None,
        label: str = "",
    ):
        assert runtime.sandbox_id is not None
        runtime.emit(
            "rpc.request",
            {
                "method": method.value,
                "label": label or method.value,
                "path": (params or {}).get("path"),
                "timeout_seconds": timeout_seconds,
            },
        )
        resp = await self.manager.call_rpc(
            runtime.sandbox_id,
            method,
            params or {},
            actor="coding-agent",
            task_id=runtime.task_id,
            timeout_seconds=timeout_seconds,
        )
        runtime.emit(
            "rpc.response",
            {
                "rpc_id": resp.rpc_id,
                "method": resp.method.value,
                "ok": resp.ok,
                "exit_code": resp.exit_code,
                "timed_out": resp.timed_out,
                "truncated": resp.truncated,
                "duration_ms": resp.duration_ms,
                "stdout": resp.stdout,
                "stderr": resp.stderr,
                "error": resp.error,
                "data": resp.data if resp.method != RpcMethod.FS_READ else {
                    "path": resp.data.get("path"),
                    "size_bytes": resp.data.get("size_bytes"),
                },
            },
        )
        return resp

    async def _harvest_artifacts(self, runtime: TaskRuntime, wanted: set[str] | None = None) -> None:
        list_resp = await self._rpc(runtime, RpcMethod.FS_LIST, {}, label="List workspace artifacts")
        files = list_resp.data.get("files", []) if list_resp.ok else []
        for entry in files:
            path = entry["path"]
            if wanted is not None and path not in wanted:
                continue
            read_resp = await self._rpc(runtime, RpcMethod.FS_READ, {"path": path}, label=f"Harvest {path}")
            if read_resp.ok:
                artifact = TaskArtifact(
                    path=path,
                    size_bytes=int(read_resp.data.get("size_bytes", 0)),
                    content=str(read_resp.data.get("content", "")),
                )
                runtime.artifacts.append(artifact)
                runtime.emit(
                    "artifact.harvested",
                    {"path": artifact.path, "size_bytes": artifact.size_bytes},
                )

    async def _execute_task(self, runtime: TaskRuntime, req: CreateTaskRequest) -> None:
        runtime.status = TaskStatus.RUNNING
        runtime.emit(
            "task.started",
            {
                "preset": runtime.preset.value,
                "prompt": runtime.prompt,
                "control_plane_secret_fingerprint": mask_secret(CONTROL_PLANE_LLM_API_KEY),
            },
        )

        try:
            # 1. Provision or claim an isolated ephemeral sandbox
            sbx = await self.manager.claim_sandbox(owner="coding-agent", task_id=runtime.task_id)
            runtime.sandbox_id = sbx.sandbox_id
            runtime.sandbox_backend = sbx.backend
            runtime.isolation_level = sbx.isolation_level
            runtime.sandbox_boot_mode = sbx.boot_mode
            runtime.sandbox_provision_ms = sbx.provision_ms
            runtime.emit(
                "sandbox.claimed",
                {
                    "sandbox_id": sbx.sandbox_id,
                    "backend": sbx.backend,
                    "isolation_level": sbx.isolation_level.value,
                    "boot_mode": sbx.boot_mode,
                    "provision_ms": sbx.provision_ms,
                    "network_mode": sbx.network_mode,
                    "read_only_rootfs": sbx.read_only_rootfs,
                    "container_ref": sbx.container_ref,
                },
            )

            # 2. Dispatch preset control flow inside the Control Plane
            if runtime.preset == TaskPreset.SELF_HEALING_DATA_ANALYSIS:
                await self._run_self_healing_data_analysis(runtime, req)
            elif runtime.preset == TaskPreset.SECURITY_BOUNDARY_AUDIT:
                await self._run_security_boundary_audit(runtime)
            elif runtime.preset == TaskPreset.TIMEOUT_AND_RESOURCE_GUARD:
                await self._run_timeout_guard(runtime, req)
            elif runtime.preset == TaskPreset.CUSTOM_PYTHON_TASK:
                await self._run_custom_python(runtime, req)

            # 3. Tear down ephemeral sandbox BEFORE emitting terminal task.completed
            await self._teardown_ephemeral_sandbox(runtime, reason="task_completed_ephemeral")

            runtime.status = TaskStatus.COMPLETED
            runtime.completed_at = utc_now_iso()
            runtime.emit("task.completed", {"summary": runtime.summary, "attempts": runtime.attempts})

        except Exception as exc:
            logger.exception("Agent task %s failed", runtime.task_id)
            await self._teardown_ephemeral_sandbox(runtime, reason="task_failed_ephemeral")
            runtime.status = TaskStatus.FAILED
            runtime.error = str(exc)
            runtime.completed_at = utc_now_iso()
            runtime.emit("task.failed", {"error": str(exc)})
        finally:
            await self._teardown_ephemeral_sandbox(runtime, reason="task_cleanup_ephemeral")
            runtime.close_subscribers()

    async def _teardown_ephemeral_sandbox(self, runtime: TaskRuntime, *, reason: str) -> None:
        if runtime.sandbox_id and not runtime.keep_sandbox_alive and not runtime.sandbox_destroyed:
            try:
                await self.manager.destroy_sandbox(runtime.sandbox_id, reason=reason)
                runtime.sandbox_destroyed = True
                runtime.emit(
                    "sandbox.destroyed",
                    {"sandbox_id": runtime.sandbox_id, "reason": reason},
                )
            except Exception as exc:
                logger.warning("Cleanup destroy failed for %s: %s", runtime.sandbox_id, exc)

    async def _run_self_healing_data_analysis(
        self, runtime: TaskRuntime, req: CreateTaskRequest
    ) -> None:
        runtime.emit(
            "agent.thought",
            {
                "phase": "seed_workspace",
                "message": (
                    "Control Plane seeding raw dataset (sales.csv) and deterministic verification suite "
                    "(test_solution.py) into isolated /workspace via fs.write RPC."
                ),
            },
        )
        await self._rpc(runtime, RpcMethod.FS_WRITE, {"path": "sales.csv", "content": SALES_CSV}, label="Seed sales.csv")
        await self._rpc(
            runtime,
            RpcMethod.FS_WRITE,
            {"path": "test_solution.py", "content": TEST_SOLUTION_PY},
            label="Seed test_solution.py",
        )

        # Attempt #1 (optional realistic failure to demonstrate Evaluator-Optimizer loop)
        if req.fail_first_attempt:
            runtime.attempts += 1
            runtime.emit(
                "agent.thought",
                {
                    "phase": "generate_attempt_1",
                    "attempt": runtime.attempts,
                    "message": (
                        "Control Plane planner (using Control Plane LLM key "
                        f"{mask_secret(CONTROL_PLANE_LLM_API_KEY)}) generated candidate solution.py (Attempt #1). "
                        "Shipping untrusted code into sandbox for verification."
                    ),
                },
            )
            await self._rpc(
                runtime,
                RpcMethod.FS_WRITE,
                {"path": "solution.py", "content": BUGGY_SOLUTION_PY},
                label="Write solution.py (Attempt #1)",
            )
            test_resp = await self._rpc(
                runtime,
                RpcMethod.EXEC_SHELL,
                {"command": "python3 -m unittest test_solution.py"},
                label="Verify Attempt #1 (unittest)",
            )
            if not test_resp.ok:
                runtime.emit(
                    "verification.failed",
                    {
                        "attempt": runtime.attempts,
                        "exit_code": test_resp.exit_code,
                        "diagnosis": "Detected ValueError parsing empty/malformed CSV amount cells inside sandbox.",
                    },
                )
            await asyncio.sleep(0.35)

        # Attempt #2: Self-healed patch
        runtime.attempts += 1
        runtime.emit(
            "agent.thought",
            {
                "phase": "self_heal_attempt",
                "attempt": runtime.attempts,
                "message": (
                    "Control Plane Evaluator-Optimizer analyzed the sandbox traceback and patched solution.py "
                    "to skip non-numeric/empty amounts and refund rows cleanly."
                ),
            },
        )
        await self._rpc(
            runtime,
            RpcMethod.FS_WRITE,
            {"path": "solution.py", "content": FIXED_SOLUTION_PY},
            label="Patch solution.py (Attempt #2)",
        )
        verify_resp = await self._rpc(
            runtime,
            RpcMethod.EXEC_SHELL,
            {"command": "python3 -m unittest test_solution.py"},
            label="Verify Attempt #2 (unittest)",
        )
        if not verify_resp.ok:
            raise RuntimeError(f"Verification failed after self-heal: {verify_resp.stderr}")

        runtime.emit(
            "verification.passed",
            {
                "attempt": runtime.attempts,
                "exit_code": verify_resp.exit_code,
                "duration_ms": verify_resp.duration_ms,
            },
        )

        run_resp = await self._rpc(
            runtime,
            RpcMethod.EXEC_SHELL,
            {"command": "python3 solution.py"},
            label="Execute verified solution.py",
        )
        await self._harvest_artifacts(runtime, wanted={"report.json", "solution.py"})

        report_data = {}
        for art in runtime.artifacts:
            if art.path == "report.json":
                report_data = json.loads(art.content)
        runtime.summary = {
            "outcome": "VERIFIED_AND_HARVESTED",
            "attempts": runtime.attempts,
            "report": report_data,
            "final_stdout": run_resp.stdout.strip(),
        }

    async def _run_security_boundary_audit(self, runtime: TaskRuntime) -> None:
        runtime.emit(
            "agent.thought",
            {
                "phase": "inspect_sandbox",
                "message": (
                    f"Control Plane holds secrets ({mask_secret(CONTROL_PLANE_LLM_API_KEY)}, "
                    f"{mask_secret(CONTROL_PLANE_INTERNAL_TOKEN)}). Probing sandbox trust boundary..."
                ),
            },
        )
        runtime.attempts = 1
        inspect_resp = await self._rpc(runtime, RpcMethod.SYS_INSPECT, {}, label="Inspect sandbox runtime")

        await self._rpc(
            runtime,
            RpcMethod.FS_WRITE,
            {"path": "audit_probe.py", "content": SECURITY_PROBE_PY},
            label="Write security probe script",
        )
        probe_resp = await self._rpc(
            runtime,
            RpcMethod.EXEC_PYTHON,
            {"code": "import runpy; runpy.run_path('audit_probe.py', run_name='__main__')"},
            label="Execute untrusted security probe inside sandbox",
        )

        # Deliberately test Control Plane Policy Engine path-traversal denial!
        runtime.emit(
            "agent.thought",
            {
                "phase": "policy_traversal_test",
                "message": "Testing Control Plane Policy Engine by attempting RPC fs.read('../../etc/passwd')...",
            },
        )
        policy_blocked = False
        policy_reason = ""
        try:
            await self._rpc(
                runtime,
                RpcMethod.FS_READ,
                {"path": "../../etc/passwd"},
                label="Attempt path traversal (expected DENY)",
            )
        except PolicyViolationError as exc:
            policy_blocked = True
            policy_reason = exc.reason
            runtime.emit(
                "policy.denied",
                {
                    "method": "fs.read",
                    "path": "../../etc/passwd",
                    "reason": exc.reason,
                    "audit_id": exc.audit_entry.audit_id,
                },
            )

        await self._harvest_artifacts(runtime, wanted={"audit_report.json"})
        audit_report = {}
        for art in runtime.artifacts:
            if art.path == "audit_report.json":
                audit_report = json.loads(art.content)

        runtime.summary = {
            "outcome": "BOUNDARY_AUDITED",
            "isolation_level": runtime.isolation_level.value if runtime.isolation_level else None,
            "sys_inspect": inspect_resp.data,
            "probe_results": audit_report,
            "policy_path_traversal_blocked": policy_blocked,
            "policy_denial_reason": policy_reason,
            "probe_exit_code": probe_resp.exit_code,
        }

    async def _run_timeout_guard(self, runtime: TaskRuntime, req: CreateTaskRequest) -> None:
        timeout_cap = min(req.timeout_seconds or 2.5, 5.0)
        runtime.attempts = 1
        runtime.emit(
            "agent.thought",
            {
                "phase": "timeout_containment",
                "message": (
                    f"Shipping untrusted infinite-loop code into sandbox with hard timeout={timeout_cap:.1f}s. "
                    "Sandbox must SIGKILL the runaway process group while Control Plane stays healthy."
                ),
            },
        )
        await self._rpc(
            runtime,
            RpcMethod.FS_WRITE,
            {"path": "runaway.py", "content": RUNAWAY_CODE_PY},
            label="Write runaway.py",
        )
        exec_resp = await self._rpc(
            runtime,
            RpcMethod.EXEC_PYTHON,
            {"code": "import runpy; runpy.run_path('runaway.py', run_name='__main__')"},
            timeout_seconds=timeout_cap,
            label=f"Execute runaway.py (timeout={timeout_cap:.1f}s)",
        )
        runtime.emit(
            "containment.enforced",
            {
                "timed_out": exec_resp.timed_out,
                "exit_code": exec_resp.exit_code,
                "duration_ms": exec_resp.duration_ms,
                "partial_stdout_lines": len([l for l in exec_resp.stdout.splitlines() if l.strip()]),
            },
        )
        runtime.summary = {
            "outcome": "RUNAWAY_CONTAINED" if exec_resp.timed_out else "FINISHED",
            "timed_out": exec_resp.timed_out,
            "exit_code": exec_resp.exit_code,
            "duration_ms": exec_resp.duration_ms,
            "partial_stdout": exec_resp.stdout,
            "stderr": exec_resp.stderr,
        }

    async def _run_custom_python(self, runtime: TaskRuntime, req: CreateTaskRequest) -> None:
        code = (req.custom_code or "").strip() or DEFAULT_CUSTOM_CODE_PY
        runtime.attempts = 1
        runtime.emit(
            "agent.thought",
            {
                "phase": "custom_exec",
                "message": "Writing user-provided Python script into isolated /workspace and executing via RPC.",
            },
        )
        await self._rpc(
            runtime,
            RpcMethod.FS_WRITE,
            {"path": "script.py", "content": code},
            label="Write script.py",
        )
        exec_resp = await self._rpc(
            runtime,
            RpcMethod.EXEC_PYTHON,
            {"code": code},
            timeout_seconds=req.timeout_seconds,
            label="Execute script.py in sandbox",
        )
        await self._harvest_artifacts(runtime)
        runtime.summary = {
            "outcome": "SUCCESS" if exec_resp.ok else "NON_ZERO_EXIT",
            "exit_code": exec_resp.exit_code,
            "timed_out": exec_resp.timed_out,
            "duration_ms": exec_resp.duration_ms,
            "stdout": exec_resp.stdout,
            "stderr": exec_resp.stderr,
        }
