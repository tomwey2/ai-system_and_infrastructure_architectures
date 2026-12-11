# sandbox/drivers.py
"""Pluggable Sandbox Drivers (Data Plane Execution Boundary).

Provides two implementations behind a single `SandboxDriver` interface:
1. `DockerSandboxDriver` (Production-like local equivalent of Firecracker MicroVMs):
   - Ephemeral hardened Docker container per session.
   - `--network=none` (zero internet egress, zero metadata SSRF, zero Control Plane access).
   - `--read-only` rootfs with bounded tmpfs mounts for `/workspace` and `/tmp`.
   - `--cap-drop=ALL`, `--security-opt=no-new-privileges:true`, `--user=1000:1000`.
   - Hard cgroup caps: `--memory`, `--memory-swap`, `--cpus`, `--pids-limit`.
   - Zero host env vars passed in; typed JSON-RPC over `docker exec -i` stdin/stdout.
2. `LocalProcessSandboxDriver` (Zero-Docker dev/demo fallback):
   - Ephemeral temp workspace + completely scrubbed `env` (zero Control Plane secrets)
     + POSIX `resource.setrlimit` CPU/fsize guards + process-group timeout kills.
   - Explicitly flagged `IsolationLevel.PROCESS_DEV_ONLY` so users never mistake
     local process isolation for kernel/MicroVM isolation.
"""

from __future__ import annotations

import asyncio
import json
import logging
import os
import resource
import shutil
import signal
import sys
import tempfile
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Protocol

from shared import (
    IsolationLevel,
    RpcRequest,
    RpcResponse,
    SANDBOX_BACKEND,
    SANDBOX_CPUS,
    SANDBOX_DOCKER_FALLBACK_IMAGE,
    SANDBOX_DOCKER_IMAGE,
    SANDBOX_MEMORY_MB,
    SANDBOX_PIDS_LIMIT,
    SANDBOX_WORKSPACE_MB,
)

logger = logging.getLogger(__name__)

RPC_AGENT_SOURCE_PATH = Path(__file__).resolve().parent / "rpc_agent.py"


@dataclass
class SandboxHandle:
    sandbox_id: str
    backend: str
    isolation_level: IsolationLevel
    container_ref: str
    workspace_path: str
    root_dir: str | None = None
    rpc_agent_path: str = "/opt/sandbox/rpc_agent.py"
    network_mode: str = "none"
    read_only_rootfs: bool = True


class SandboxDriver(Protocol):
    backend_name: str
    isolation_level: IsolationLevel
    docker_available: bool
    docker_image: str | None

    async def cleanup_orphans(self) -> int: ...
    async def create(self, sandbox_id: str) -> SandboxHandle: ...
    async def invoke_rpc(self, handle: SandboxHandle, request: RpcRequest) -> RpcResponse: ...
    async def destroy(self, handle: SandboxHandle) -> None: ...


# ---------------------------------------------------------------------------
# Hardened Docker-per-Session Driver
# ---------------------------------------------------------------------------
class DockerSandboxDriver:
    """Runs one hardened, network-isolated Docker container per sandbox session."""

    backend_name = "docker"
    isolation_level = IsolationLevel.CONTAINER_HARDENED
    docker_available = True

    def __init__(self, image: str, baked_rpc_agent: bool) -> None:
        self.docker_image = image
        self._baked_rpc_agent = baked_rpc_agent
        self._rpc_agent_bytes = RPC_AGENT_SOURCE_PATH.read_bytes()

    async def _run_docker(
        self,
        args: list[str],
        *,
        stdin_bytes: bytes | None = None,
        timeout: float = 15.0,
    ) -> tuple[int, bytes, bytes]:
        proc = await asyncio.create_subprocess_exec(
            "docker",
            *args,
            stdin=asyncio.subprocess.PIPE if stdin_bytes is not None else asyncio.subprocess.DEVNULL,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
        )
        try:
            stdout, stderr = await asyncio.wait_for(proc.communicate(stdin_bytes), timeout=timeout)
            return proc.returncode or 0, stdout, stderr
        except asyncio.TimeoutError:
            proc.kill()
            try:
                await proc.communicate()
            except Exception:
                pass
            raise

    async def cleanup_orphans(self) -> int:
        rc, out, _ = await self._run_docker(
            ["ps", "-aq", "--filter", "label=agy.managed=true"],
            timeout=10.0,
        )
        if rc != 0 or not out.strip():
            return 0
        ids = [cid.strip() for cid in out.decode().splitlines() if cid.strip()]
        if not ids:
            return 0
        await self._run_docker(["rm", "-f", *ids], timeout=15.0)
        logger.info("Cleaned up %d orphaned sandbox container(s) on startup.", len(ids))
        return len(ids)

    async def create(self, sandbox_id: str) -> SandboxHandle:
        container_name = f"agy-sbx-{sandbox_id}"
        cmd = [
            "run",
            "-d",
            "--rm",
            "--name",
            container_name,
            "--label",
            "agy.managed=true",
            "--label",
            f"agy.sandbox_id={sandbox_id}",
            # Strict network air-gap: zero egress, zero cloud metadata, zero Control Plane access
            "--network=none",
            # Immutable root filesystem; only bounded tmpfs mounts are writable
            "--read-only",
            "--tmpfs",
            f"/workspace:rw,nosuid,nodev,size={SANDBOX_WORKSPACE_MB}m,uid=1000,gid=1000",
            "--tmpfs",
            "/tmp:rw,noexec,nosuid,nodev,size=32m,uid=1000,gid=1000",
            # Drop all Linux capabilities and block privilege escalation
            "--cap-drop=ALL",
            "--security-opt=no-new-privileges:true",
            # Hard cgroup resource caps (fork bomb, OOM, CPU monopolization)
            "--pids-limit",
            str(SANDBOX_PIDS_LIMIT),
            "--memory",
            f"{SANDBOX_MEMORY_MB}m",
            "--memory-swap",
            f"{SANDBOX_MEMORY_MB}m",
            "--cpus",
            str(SANDBOX_CPUS),
            # Unprivileged non-root UID/GID
            "--user",
            "1000:1000",
            "-w",
            "/workspace",
            # Scrubbed environment: ZERO Control Plane secrets ever enter the container
            "-e",
            "PYTHONDONTWRITEBYTECODE=1",
            "-e",
            "PYTHONUNBUFFERED=1",
            "-e",
            "HOME=/tmp",
            "-e",
            "TMPDIR=/tmp",
            "-e",
            "SANDBOX_WORKSPACE=/workspace",
            self.docker_image,
        ]
        if not self._baked_rpc_agent:
            cmd.extend(["sleep", "infinity"])

        rc, out, err = await self._run_docker(cmd, timeout=20.0)
        if rc != 0:
            raise RuntimeError(
                f"Failed to launch hardened Docker sandbox ({self.docker_image}): "
                f"{err.decode(errors='replace').strip()}"
            )

        container_id = out.decode().strip()[:12]
        rpc_agent_path = "/opt/sandbox/rpc_agent.py"

        # If running on stock python:3.12-slim without the built Dockerfile, seed rpc_agent into /tmp
        if not self._baked_rpc_agent:
            rpc_agent_path = "/tmp/.rpc_agent.py"
            seed_rc, _, seed_err = await self._run_docker(
                ["exec", "-i", "-u", "1000:1000", container_name, "sh", "-c", f"cat > {rpc_agent_path}"],
                stdin_bytes=self._rpc_agent_bytes,
                timeout=10.0,
            )
            if seed_rc != 0:
                await self._run_docker(["rm", "-f", container_name], timeout=10.0)
                raise RuntimeError(
                    f"Failed to seed rpc_agent into fallback container: {seed_err.decode(errors='replace')}"
                )

        return SandboxHandle(
            sandbox_id=sandbox_id,
            backend=self.backend_name,
            isolation_level=self.isolation_level,
            container_ref=f"{container_name} ({container_id})",
            workspace_path="/workspace",
            rpc_agent_path=rpc_agent_path,
            network_mode="none",
            read_only_rootfs=True,
        )

    async def invoke_rpc(self, handle: SandboxHandle, request: RpcRequest) -> RpcResponse:
        container_name = handle.container_ref.split(" ")[0]
        payload = request.model_dump_json().encode("utf-8")
        outer_timeout = request.timeout_seconds + 4.0
        start = time.perf_counter()

        try:
            rc, out, err = await self._run_docker(
                [
                    "exec",
                    "-i",
                    "-u",
                    "1000:1000",
                    container_name,
                    "python3",
                    "-u",
                    handle.rpc_agent_path,
                ],
                stdin_bytes=payload,
                timeout=outer_timeout,
            )
        except asyncio.TimeoutError:
            elapsed = round((time.perf_counter() - start) * 1000.0, 2)
            return RpcResponse(
                rpc_id=request.rpc_id,
                method=request.method,
                ok=False,
                exit_code=124,
                stderr=f"[control-plane] Outer RPC transport timeout ({outer_timeout:.1f}s).",
                timed_out=True,
                duration_ms=elapsed,
                error="Outer RPC transport timeout",
            )

        if not out.strip():
            elapsed = round((time.perf_counter() - start) * 1000.0, 2)
            err_msg = err.decode(errors="replace").strip() or f"docker exec exited with code {rc}"
            return RpcResponse(
                rpc_id=request.rpc_id,
                method=request.method,
                ok=False,
                exit_code=rc or 1,
                stderr=err_msg,
                duration_ms=elapsed,
                error=err_msg,
            )

        data = json.loads(out.decode("utf-8", errors="replace"))
        return RpcResponse(**data)

    async def destroy(self, handle: SandboxHandle) -> None:
        container_name = handle.container_ref.split(" ")[0]
        try:
            await self._run_docker(["rm", "-f", container_name], timeout=10.0)
        except Exception as exc:
            logger.debug("Ignoring error during container removal %s: %s", container_name, exc)


# ---------------------------------------------------------------------------
# Local Restricted Subprocess Fallback Driver (Zero-Docker Dev/Demo Mode)
# ---------------------------------------------------------------------------
def _apply_posix_rlimits(cpu_seconds: int) -> None:
    """Apply best-effort POSIX resource limits inside the child process before exec."""
    try:
        resource.setrlimit(resource.RLIMIT_CPU, (cpu_seconds, cpu_seconds + 1))
    except (ValueError, OSError):
        pass
    try:
        max_fsize = 16 * 1024 * 1024  # 16 MB max single file write
        resource.setrlimit(resource.RLIMIT_FSIZE, (max_fsize, max_fsize))
    except (ValueError, OSError):
        pass


class LocalProcessSandboxDriver:
    """Zero-Docker fallback demonstrating Control Plane secret isolation,
    ephemeral workspaces, POSIX rlimits, and typed JSON-RPC without containers.

    WARNING: Does NOT provide kernel/network namespace isolation — labeled
    `IsolationLevel.PROCESS_DEV_ONLY` across API and UI.
    """

    backend_name = "local_process"
    isolation_level = IsolationLevel.PROCESS_DEV_ONLY
    docker_available = False
    docker_image = None

    def __init__(self, docker_available: bool = False) -> None:
        self.docker_available = docker_available

    async def cleanup_orphans(self) -> int:
        return 0

    async def create(self, sandbox_id: str) -> SandboxHandle:
        root_dir = tempfile.mkdtemp(prefix=f"agy_sbx_{sandbox_id}_")
        workspace = Path(root_dir) / "workspace"
        tmp_dir = Path(root_dir) / "tmp"
        workspace.mkdir(parents=True, exist_ok=True)
        tmp_dir.mkdir(parents=True, exist_ok=True)

        return SandboxHandle(
            sandbox_id=sandbox_id,
            backend=self.backend_name,
            isolation_level=self.isolation_level,
            container_ref=f"local-proc:{Path(root_dir).name}",
            workspace_path=str(workspace),
            root_dir=root_dir,
            rpc_agent_path=str(RPC_AGENT_SOURCE_PATH),
            network_mode="host_shared_dev_only",
            read_only_rootfs=False,
        )

    async def invoke_rpc(self, handle: SandboxHandle, request: RpcRequest) -> RpcResponse:
        if not handle.root_dir:
            raise RuntimeError("Missing root_dir on local_process SandboxHandle")
        tmp_dir = str(Path(handle.root_dir) / "tmp")

        # Strictly scrubbed environment: ZERO Control Plane secrets inherited!
        scrubbed_env = {
            "PATH": os.environ.get("PATH", "/usr/local/bin:/usr/bin:/bin"),
            "HOME": tmp_dir,
            "TMPDIR": tmp_dir,
            "SANDBOX_WORKSPACE": handle.workspace_path,
            "PYTHONDONTWRITEBYTECODE": "1",
            "PYTHONUNBUFFERED": "1",
            "SANDBOX_ISOLATION": self.isolation_level.value,
        }

        cpu_cap = max(2, int(request.timeout_seconds) + 2)
        payload = request.model_dump_json().encode("utf-8")
        outer_timeout = request.timeout_seconds + 3.0
        start = time.perf_counter()

        proc = await asyncio.create_subprocess_exec(
            sys.executable,
            "-u",
            handle.rpc_agent_path,
            stdin=asyncio.subprocess.PIPE,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
            env=scrubbed_env,
            cwd=handle.workspace_path,
            start_new_session=True,
            preexec_fn=lambda: _apply_posix_rlimits(cpu_cap),
        )
        try:
            out, err = await asyncio.wait_for(proc.communicate(payload), timeout=outer_timeout)
        except asyncio.TimeoutError:
            try:
                os.killpg(proc.pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
            try:
                await proc.communicate()
            except Exception:
                pass
            elapsed = round((time.perf_counter() - start) * 1000.0, 2)
            return RpcResponse(
                rpc_id=request.rpc_id,
                method=request.method,
                ok=False,
                exit_code=124,
                stderr=f"[control-plane] Outer RPC transport timeout ({outer_timeout:.1f}s).",
                timed_out=True,
                duration_ms=elapsed,
                error="Outer RPC transport timeout",
            )

        if not out.strip():
            elapsed = round((time.perf_counter() - start) * 1000.0, 2)
            err_msg = err.decode(errors="replace").strip() or f"RPC agent exited with code {proc.returncode}"
            return RpcResponse(
                rpc_id=request.rpc_id,
                method=request.method,
                ok=False,
                exit_code=proc.returncode or 1,
                stderr=err_msg,
                duration_ms=elapsed,
                error=err_msg,
            )

        data = json.loads(out.decode("utf-8", errors="replace"))
        return RpcResponse(**data)

    async def destroy(self, handle: SandboxHandle) -> None:
        if handle.root_dir:
            await asyncio.to_thread(shutil.rmtree, handle.root_dir, True)


# ---------------------------------------------------------------------------
# Driver Auto-Detection & Selection
# ---------------------------------------------------------------------------
async def _probe_docker() -> tuple[bool, str | None, bool]:
    """Check whether Docker daemon is reachable and which sandbox image is available locally."""
    if not shutil.which("docker"):
        return False, None, False
    try:
        proc = await asyncio.create_subprocess_exec(
            "docker",
            "info",
            "--format",
            "{{.ServerVersion}}",
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
        )
        await asyncio.wait_for(proc.communicate(), timeout=4.0)
        if proc.returncode != 0:
            return False, None, False
    except Exception:
        return False, None, False

    # Prefer the pre-built hardened image with baked /opt/sandbox/rpc_agent.py
    for image, baked in (
        (SANDBOX_DOCKER_IMAGE, True),
        (SANDBOX_DOCKER_FALLBACK_IMAGE, False),
    ):
        try:
            img_proc = await asyncio.create_subprocess_exec(
                "docker",
                "image",
                "inspect",
                image,
                stdout=asyncio.subprocess.DEVNULL,
                stderr=asyncio.subprocess.DEVNULL,
            )
            await asyncio.wait_for(img_proc.communicate(), timeout=4.0)
            if img_proc.returncode == 0:
                return True, image, baked
        except Exception:
            continue

    return True, None, False


async def select_driver(requested_backend: str = SANDBOX_BACKEND) -> SandboxDriver:
    """Select the active sandbox driver based on SANDBOX_BACKEND (`auto`, `docker`, `local_process`)."""
    docker_ok, image, baked = await _probe_docker()

    if requested_backend == "local_process":
        logger.warning(
            "Using LocalProcessSandboxDriver (SANDBOX_BACKEND=local_process). "
            "Dev/demo isolation only — use Docker or MicroVMs in production."
        )
        return LocalProcessSandboxDriver(docker_available=docker_ok)

    if requested_backend == "docker":
        if not docker_ok:
            raise RuntimeError(
                "SANDBOX_BACKEND=docker was requested, but the Docker daemon is not reachable. "
                "Start Docker or run with SANDBOX_BACKEND=local_process for local dev."
            )
        chosen_image = image or SANDBOX_DOCKER_IMAGE
        logger.info("Using DockerSandboxDriver (image=%s, baked_rpc=%s).", chosen_image, baked)
        return DockerSandboxDriver(image=chosen_image, baked_rpc_agent=baked)

    # Default: "auto"
    if docker_ok and image:
        logger.info("Auto-selected DockerSandboxDriver (image=%s, baked_rpc=%s).", image, baked)
        return DockerSandboxDriver(image=image, baked_rpc_agent=baked)

    if docker_ok and not image:
        logger.warning(
            "Docker daemon is reachable, but neither '%s' nor '%s' is available locally. "
            "Run `docker build -t %s sandbox/` for full hardened container isolation. "
            "Falling back to LocalProcessSandboxDriver for now.",
            SANDBOX_DOCKER_IMAGE,
            SANDBOX_DOCKER_FALLBACK_IMAGE,
            SANDBOX_DOCKER_IMAGE,
        )
    else:
        logger.warning(
            "Docker daemon not reachable; auto-falling back to LocalProcessSandboxDriver (dev-only isolation)."
        )
    return LocalProcessSandboxDriver(docker_available=docker_ok)
