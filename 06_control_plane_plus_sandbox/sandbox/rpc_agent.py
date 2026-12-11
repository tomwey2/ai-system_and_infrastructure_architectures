#!/usr/bin/env python3
"""Zero-dependency JSON-RPC tool agent executed INSIDE the isolated sandbox.

Transport:
- Reads a single JSON-encoded RpcRequest object from stdin.
- Executes the requested workspace/code operation strictly within SANDBOX_WORKSPACE.
- Writes a single JSON-encoded RpcResponse object to stdout.

Security design:
- Holds zero Control Plane secrets and zero external SDK dependencies.
- Enforces defense-in-depth workspace path confinement (in addition to Control Plane policy).
- Spawns untrusted code in its own POSIX session (`start_new_session=True`) so timeouts
  cleanly SIGKILL the entire child process group (`os.killpg`) without leaving orphans.
"""

from __future__ import annotations

import getpass
import json
import os
import platform
import signal
import socket
import subprocess
import sys
import tempfile
import time
from pathlib import Path
from typing import Any

WORKSPACE = Path(os.environ.get("SANDBOX_WORKSPACE", "/workspace")).resolve()


def _truncate_text(raw: bytes | str | None, max_bytes: int) -> tuple[str, bool]:
    if raw is None:
        return "", False
    data = raw.encode("utf-8", errors="replace") if isinstance(raw, str) else raw
    if len(data) <= max_bytes:
        return data.decode("utf-8", errors="replace"), False
    clipped = data[:max_bytes].decode("utf-8", errors="replace")
    return clipped + f"\n...[truncated at {max_bytes} bytes]", True


def _resolve_workspace_path(rel_path: str) -> Path:
    if not rel_path or "\x00" in rel_path:
        raise ValueError("Invalid workspace path")
    candidate = Path(rel_path)
    if candidate.is_absolute():
        raise ValueError(f"Absolute path not allowed inside sandbox workspace: {rel_path}")
    resolved = (WORKSPACE / candidate).resolve()
    if resolved != WORKSPACE and not resolved.is_relative_to(WORKSPACE):
        raise ValueError(f"Path escapes sandbox workspace boundary: {rel_path}")
    return resolved


def _run_subprocess(cmd: list[str], timeout_seconds: float, max_output_bytes: int) -> dict[str, Any]:
    start = time.perf_counter()
    WORKSPACE.mkdir(parents=True, exist_ok=True)
    proc = subprocess.Popen(
        cmd,
        cwd=str(WORKSPACE),
        stdin=subprocess.DEVNULL,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        start_new_session=True,
    )
    timed_out = False
    try:
        raw_out, raw_err = proc.communicate(timeout=timeout_seconds)
        exit_code = proc.returncode if proc.returncode is not None else 0
    except subprocess.TimeoutExpired:
        timed_out = True
        try:
            os.killpg(proc.pid, signal.SIGKILL)
        except ProcessLookupError:
            pass
        try:
            raw_out, raw_err = proc.communicate(timeout=2.0)
        except subprocess.TimeoutExpired:
            proc.kill()
            raw_out, raw_err = b"", b""
        exit_code = 124

    duration_ms = round((time.perf_counter() - start) * 1000.0, 2)
    stdout_text, trunc_out = _truncate_text(raw_out, max_output_bytes)
    stderr_text, trunc_err = _truncate_text(raw_err, max_output_bytes)
    if timed_out:
        notice = f"[sandbox] Execution killed after exceeding timeout ({timeout_seconds:.1f}s)."
        stderr_text = f"{stderr_text}\n{notice}".strip()

    return {
        "ok": (exit_code == 0) and not timed_out,
        "exit_code": exit_code,
        "stdout": stdout_text,
        "stderr": stderr_text,
        "truncated": trunc_out or trunc_err,
        "timed_out": timed_out,
        "duration_ms": duration_ms,
        "data": {},
        "error": f"Execution timed out after {timeout_seconds:.1f}s" if timed_out else None,
    }


def _handle_fs_write(params: dict[str, Any], max_file_bytes: int) -> dict[str, Any]:
    rel_path = str(params.get("path", ""))
    content = str(params.get("content", ""))
    encoded = content.encode("utf-8")
    if len(encoded) > max_file_bytes:
        raise ValueError(f"File exceeds max_file_bytes ({len(encoded)} > {max_file_bytes})")
    target = _resolve_workspace_path(rel_path)
    if target == WORKSPACE:
        raise ValueError("Target path must point to a file inside /workspace")
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_bytes(encoded)
    return {
        "ok": True,
        "exit_code": 0,
        "stdout": "",
        "stderr": "",
        "data": {"path": str(target.relative_to(WORKSPACE)), "bytes_written": len(encoded)},
    }


def _handle_fs_read(params: dict[str, Any], max_file_bytes: int) -> dict[str, Any]:
    rel_path = str(params.get("path", ""))
    target = _resolve_workspace_path(rel_path)
    if not target.exists() or not target.is_file():
        return {
            "ok": False,
            "exit_code": 1,
            "error": f"File not found in workspace: {rel_path}",
            "data": {},
        }
    raw = target.read_bytes()
    if len(raw) > max_file_bytes:
        raw = raw[:max_file_bytes]
        truncated = True
    else:
        truncated = False
    return {
        "ok": True,
        "exit_code": 0,
        "truncated": truncated,
        "data": {
            "path": str(target.relative_to(WORKSPACE)),
            "size_bytes": target.stat().st_size,
            "content": raw.decode("utf-8", errors="replace"),
        },
    }


def _handle_fs_list() -> dict[str, Any]:
    WORKSPACE.mkdir(parents=True, exist_ok=True)
    files: list[dict[str, Any]] = []
    for item in sorted(WORKSPACE.rglob("*")):
        if "__pycache__" in item.parts or item.name.endswith(".pyc"):
            continue
        if item.is_file():
            files.append(
                {
                    "path": str(item.relative_to(WORKSPACE)),
                    "size_bytes": item.stat().st_size,
                }
            )
    return {"ok": True, "exit_code": 0, "data": {"files": files, "count": len(files)}}


def _handle_exec_python(
    params: dict[str, Any],
    timeout_seconds: float,
    max_output_bytes: int,
) -> dict[str, Any]:
    code = str(params.get("code", ""))
    if not code.strip():
        raise ValueError("Empty python code payload")

    # Write code into a temporary script in /tmp so multiline scripts and tracebacks work cleanly
    tmp_dir = Path(os.environ.get("TMPDIR", "/tmp"))
    tmp_dir.mkdir(parents=True, exist_ok=True)
    fd, script_path = tempfile.mkstemp(prefix="run_", suffix=".py", dir=str(tmp_dir))
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as handle:
            handle.write(code)
        return _run_subprocess(
            [sys.executable, "-u", script_path],
            timeout_seconds=timeout_seconds,
            max_output_bytes=max_output_bytes,
        )
    finally:
        try:
            os.unlink(script_path)
        except OSError:
            pass


def _handle_exec_shell(
    params: dict[str, Any],
    timeout_seconds: float,
    max_output_bytes: int,
) -> dict[str, Any]:
    command = str(params.get("command", ""))
    if not command.strip():
        raise ValueError("Empty shell command")
    return _run_subprocess(
        ["/bin/sh", "-c", command],
        timeout_seconds=timeout_seconds,
        max_output_bytes=max_output_bytes,
    )


def _handle_sys_inspect() -> dict[str, Any]:
    rootfs_writable = False
    probe_path = Path("/etc/.sandbox_ro_probe")
    try:
        probe_path.write_text("probe", encoding="utf-8")
        rootfs_writable = True
        probe_path.unlink(missing_ok=True)
    except OSError:
        rootfs_writable = False

    env_keys = sorted(os.environ.keys())
    leaked_control_plane_keys = [k for k in env_keys if k.startswith("CONTROL_PLANE_")]

    try:
        username = getpass.getuser()
    except Exception:
        username = f"uid:{os.getuid()}"

    return {
        "ok": True,
        "exit_code": 0,
        "data": {
            "uid": os.getuid(),
            "gid": os.getgid(),
            "user": username,
            "pid": os.getpid(),
            "hostname": socket.gethostname(),
            "platform": platform.platform(),
            "python_version": platform.python_version(),
            "workspace": str(WORKSPACE),
            "rootfs_writable": rootfs_writable,
            "env_key_count": len(env_keys),
            "env_keys": env_keys,
            "leaked_control_plane_keys": leaked_control_plane_keys,
        },
    }


def dispatch(request: dict[str, Any]) -> dict[str, Any]:
    start = time.perf_counter()
    rpc_id = str(request.get("rpc_id", "unknown"))
    method = str(request.get("method", ""))
    params = request.get("params") or {}
    timeout_seconds = float(request.get("timeout_seconds", 8.0))
    max_output_bytes = int(request.get("max_output_bytes", 32768))
    max_file_bytes = int(request.get("max_file_bytes", 262144))

    try:
        if method == "fs.write":
            result = _handle_fs_write(params, max_file_bytes)
        elif method == "fs.read":
            result = _handle_fs_read(params, max_file_bytes)
        elif method == "fs.list":
            result = _handle_fs_list()
        elif method == "exec.python":
            result = _handle_exec_python(params, timeout_seconds, max_output_bytes)
        elif method == "exec.shell":
            result = _handle_exec_shell(params, timeout_seconds, max_output_bytes)
        elif method == "sys.inspect":
            result = _handle_sys_inspect()
        else:
            result = {
                "ok": False,
                "exit_code": 1,
                "error": f"Unsupported RPC method: {method}",
                "data": {},
            }
    except Exception as exc:
        result = {
            "ok": False,
            "exit_code": 1,
            "stdout": "",
            "stderr": str(exc),
            "error": str(exc),
            "data": {},
        }

    elapsed_ms = round((time.perf_counter() - start) * 1000.0, 2)
    return {
        "rpc_id": rpc_id,
        "method": method,
        "ok": bool(result.get("ok", False)),
        "exit_code": int(result.get("exit_code", 0)),
        "stdout": str(result.get("stdout", "")),
        "stderr": str(result.get("stderr", "")),
        "data": result.get("data") or {},
        "truncated": bool(result.get("truncated", False)),
        "timed_out": bool(result.get("timed_out", False)),
        "duration_ms": float(result.get("duration_ms", elapsed_ms)),
        "error": result.get("error"),
    }


def main() -> int:
    raw = sys.stdin.read()
    if not raw.strip():
        response = {
            "rpc_id": "none",
            "method": "sys.inspect",
            "ok": False,
            "exit_code": 1,
            "error": "Empty RPC request on stdin",
            "data": {},
        }
    else:
        request = json.loads(raw)
        response = dispatch(request)

    sys.stdout.write(json.dumps(response))
    sys.stdout.flush()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
