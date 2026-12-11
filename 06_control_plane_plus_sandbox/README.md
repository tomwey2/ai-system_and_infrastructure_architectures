[← Back to Architecture Catalog](../README.md)

# 06 · Control Plane + MicroVM Sandbox (Isolated Execution Architecture)

## Overview & Problem Statement

Patterns 01 through 05 solve transport, resumability, durable orchestration, sub-second interactivity, and decentralized multi-agent choreography—all under one crucial assumption: **the code running inside your backend workers is trusted application code written by your engineering team**.

That assumption shatters the moment an AI agent generates and executes **untrusted Python, shell commands, arbitrary packages, or headless browser actions** (coding agents, data-analysis sandboxes, computer-use agents):
- **Remote Code Execution (RCE) by design:** Running model-generated code directly inside your API server or worker process (`exec()`, `subprocess.run()`) gives a hallucinating—or prompt-injected—model instant access to every secret in `os.environ` (LLM API keys, production database URLs, cloud IAM roles), internal cluster networks, and other tenants' workspaces.
- **Host destabilization & noisy neighbors:** A single accidental `while True:` loop, fork bomb, memory leak, or `rm -rf` inside an agent turn can OOM-kill your orchestrator pod, exhaust host PIDs/disk, and crash unrelated users' workflows.
- **Cloud metadata SSRF & data exfiltration:** Without strict egress isolation, a prompt-injected coding agent reading an untrusted CSV or GitHub repository can silently curl cloud metadata endpoints (`169.254.169.254`), pivot to internal admin APIs, or exfiltrate proprietary datasets over public internet sockets.

The **Control Plane + MicroVM Sandbox** pattern—used by production platforms such as **E2B**, **Modal**, **AWS Firecracker**, **Fly Machines**, **gVisor**, **Kata Containers**, and **Docker-per-Session**—establishes a **hard architectural trust boundary** between two strictly separated planes:
- **Control Plane (Trusted Orchestration Plane):** Holds all secrets (LLM API keys, tenant tokens, internal DB access), executes the agent's reasoning/control-flow loop (e.g., Evaluator-Optimizer or ReAct), enforces pre-execution **security policies** (path confinement, timeouts, quotas, audit logging), manages the **Sandbox Warm Pool & TTL Reaper**, streams live progress to clients, and harvests validated output artifacts.
- **Data Plane / Ephemeral Sandbox (Untrusted Execution Plane):** A short-lived, per-session **MicroVM or hardened container** containing **zero Control Plane secrets**, **no outbound network (`--network=none` or strict allowlisted egress proxy)**, an **immutable read-only root filesystem** (with bounded tmpfs `/workspace`), dropped Linux capabilities, non-root UID, and hard CPU/RAM/PID cgroup caps.
- **Narrow Typed RPC / MCP Bridge:** The Control Plane never shares memory or credentials with the sandbox—it drives the sandbox exclusively over a narrow, audited tool protocol (`fs.write`, `fs.read`, `fs.list`, `exec.python`, `exec.shell`, `sys.inspect`) transported across the isolation boundary (e.g., Firecracker `vsock`, MCP stdio, or `docker exec -i`).
- **Warm Pool + Ephemeral Teardown:** To eliminate cold-boot latency without sacrificing multi-tenant isolation, the Control Plane pre-boots clean sandboxes in a **Warm Pool** for millisecond claims—and **permanently destroys** every tainted sandbox after its session ends (never recycling a used sandbox across sessions).

```mermaid
flowchart LR
    Client["Client"] <-- "POST /tasks & SSE" --> CP["Control Plane<br/>(Agent · Secrets · Policy)"]
    CP <-- "LLM Inference" --> LLM["External LLM Provider"]
    CP -- "Typed Tool RPC (Zero Secrets)" --> Sbx["Ephemeral Sandbox<br/>(MicroVM / Air-Gapped Container)"]
    Sbx -- "stdout / Artifacts" --> CP
```

### Pattern Profile

| Attribute | Value |
| --- | --- |
| **Typical Runtime** | Seconds to hours (ephemeral per-session sandboxes bounded by idle & max TTLs) |
| **Client Protocol** | **REST + Resumable SSE** (for coding/analysis tasks & terminal telemetry) or **WebSocket** (for interactive REPL / VNC / GUI streaming) |
| **Backend State** | **Control Plane** holds orchestration state, warm pool registry, policy audit log & harvested artifacts; **Data Plane** holds ephemeral session `/workspace` |
| **Core Infrastructure** | **Firecracker MicroVMs** (E2B / Modal / Fly), **gVisor / Kata Containers**, or **Hardened Docker-per-Session** + typed RPC / MCP transport |
| **Compatible Control Flows** | Evaluator-Optimizer (Write → Test → Patch Loop), Coding ReAct / Tool-Use Loop, Autonomous Data Analysis, Computer-Use / Browser Agents |
| **Best For** | Autonomous coding agents, Python data-analysis sandboxes, automated PR/test runners, untrusted plugin execution, browser/GUI computer-use agents |

---

## Reference Implementation & Quickstart

The reference implementation in this directory demonstrates a complete **Control Plane + Hardened Ephemeral Sandbox** architecture in Python (FastAPI + zero-dependency in-sandbox JSON-RPC tool agent + pluggable sandbox drivers):

- **Hardened Docker-per-Session Driver (`sandbox/drivers.py`, `sandbox/Dockerfile`):** Launches one ephemeral container per session with `--network=none`, `--read-only`, `--cap-drop=ALL`, `--security-opt=no-new-privileges:true`, `--pids-limit=64`, `--memory=256m`, `--cpus=0.5`, non-root `--user=1000:1000`, bounded tmpfs `/workspace`, and a completely scrubbed environment (**zero Control Plane secrets**).
- **Zero-Docker Dev Fallback (`SANDBOX_BACKEND=local_process`):** If Docker is unavailable, `SANDBOX_BACKEND=auto` falls back cleanly to an ephemeral temp directory with scrubbed env vars, POSIX `setrlimit` caps, and process-group SIGKILL timeouts—explicitly flagged `isolation_level: "process_dev_only"` in `/health` and the UI so dev mode is never mistaken for container/MicroVM isolation.
- **Zero-Dependency In-Sandbox JSON-RPC Agent (`sandbox/rpc_agent.py`):** Runs inside the untrusted sandbox over `stdin`/`stdout` (exact same transport framing as **MCP stdio**—requiring zero open network ports inside the air-gapped container!), enforces defense-in-depth workspace path confinement, and kills entire child process groups (`os.killpg`) on timeout.
- **Control Plane Policy Engine & Audit Trail (`control_plane/policy.py`):** Evaluates every RPC *before* it crosses into the sandbox—blocking path traversal (`../../etc/passwd`), out-of-bounds timeouts, oversized payloads, and exhausted RPC quotas with structured `ALLOW` / `DENY` audit records.
- **Warm Pool & TTL Reaper (`control_plane/manager.py`):** Pre-warms clean sandboxes in the background for sub-10ms session claims, replenishes asynchronously, reaps idle/expired sandboxes, cleans up orphaned containers on startup/shutdown, and **never recycles** a tainted sandbox.
- **Evaluator-Optimizer Coding Agent (`control_plane/agent.py`):** Demonstrates the repository's **Two-Layer Separation Principle** by running a self-healing data-analysis coding agent in the Control Plane: seeds `sales.csv` + `test_solution.py`, intentionally fails Attempt #1 on dirty CSV cells inside the sandbox, inspects the traceback, patches `solution.py` in Attempt #2, verifies `unittest` passes (`exit_code=0`), harvests `report.json`, and destroys the sandbox—streaming every step over **resumable SSE**.

### Code Structure

The layout enforces the **Control Plane vs. Data Plane** boundary directly in the directory structure:

| File | Plane | Responsibility | Key Mechanisms Shown |
| --- | --- | --- | --- |
| [`shared.py`](./shared.py) | Shared Contract | Config, trust-boundary constants & schemas | Control Plane secrets (never passed to sandboxes), resource limit knobs, `RpcRequest`/`RpcResponse`, `AuditEntry`, `SandboxSummary`, `PoolStats`, `TaskSnapshot` |
| [`sandbox/Dockerfile`](./sandbox/Dockerfile) | Data Plane (Image) | Hardened sandbox container image | Non-root user (`sandbox`, UID/GID `1000`), immutable `/opt/sandbox/rpc_agent.py` (`chmod 555`), scrubbed default env, `sleep infinity` idle entrypoint |
| [`sandbox/rpc_agent.py`](./sandbox/rpc_agent.py) | Data Plane (In-Sandbox) | Zero-dependency JSON-RPC tool daemon | Single-shot stdin/stdout JSON-RPC (`fs.write`, `fs.read`, `fs.list`, `exec.python`, `exec.shell`, `sys.inspect`), `os.killpg` timeout kills, byte-capped output, path confinement |
| [`sandbox/drivers.py`](./sandbox/drivers.py) | Boundary (Driver) | Pluggable isolation runtime adapter | `DockerSandboxDriver` (`--network=none`, `--read-only`, `--cap-drop=ALL`, cgroup caps, `docker exec -i` RPC, orphan cleanup) + `LocalProcessSandboxDriver` dev fallback |
| [`control_plane/policy.py`](./control_plane/policy.py) | Control Plane | Pre-execution guardrail & audit log | Workspace path-traversal blocker (`..`, absolute paths), timeout/payload/quota enforcement, `PolicyViolationError`, immutable `ALLOW`/`DENY` audit ring buffer |
| [`control_plane/manager.py`](./control_plane/manager.py) | Control Plane | Sandbox lifecycle & warm pool manager | Warm pool pre-boot & millisecond claim, never-recycle ephemeral teardown, per-sandbox serialized RPC proxy, background idle/max TTL reaper, graceful drain |
| [`control_plane/agent.py`](./control_plane/agent.py) | Control Plane | Autonomous coding & audit agent | 4 executable presets (`self_healing_data_analysis`, `security_boundary_audit`, `timeout_and_resource_guard`, `custom_python_task`), artifact harvester, resumable SSE hub |
| [`backend/__init__.py`](./backend/__init__.py) | Control Plane (API) | FastAPI app factory & lifespan | Auto-selects driver, boots warm pool & reaper, tears down all sandboxes cleanly on shutdown, CORS config |
| [`backend/api.py`](./backend/api.py) | Control Plane (API) | REST + Resumable SSE endpoints | `/api/v1/tasks` (`202`), `/tasks/{id}/stream` (SSE + `Last-Event-ID`), `/sandboxes` (claim/exec/files/inspect/destroy), `/pool`, `/audit`, `/health` |
| [`frontend/index.html`](./frontend/index.html) | Client (UI) | Interactive Control Plane console | Zero-build HTML/JS dashboard: trust-boundary & warm-pool metrics, 4 agent presets with live SSE timeline, harvested artifacts, direct RPC REPL, workspace file browser, policy audit log |

### Run Locally

Requires **Python 3.12+**, [`uv`](https://docs.astral.sh/uv/), and **Docker** *(recommended for full hardened container isolation; falls back automatically to `local_process` dev mode if Docker is not running)*. Run from inside `06_control_plane_plus_sandbox/`:

```bash
# Step 1 (Recommended — Full Hardened Container Isolation): Build the minimal non-root sandbox image (~5s)
docker build -t sandbox-runtime:local sandbox/

# Terminal 1: Start the Control Plane API & Warm Pool (auto-detects Docker image `sandbox-runtime:local`)
uv run uvicorn backend:app --reload --port 8000

# Optional: Force dev-only local process mode without Docker
# SANDBOX_BACKEND=local_process uv run uvicorn backend:app --reload --port 8000

# Terminal 2 (Optional): Serve the standalone static frontend on port 3000
python3 -m http.server 3000 --directory frontend
```

Then open **`http://localhost:3000`** in your browser. Verify the green **Hardened Docker Sandbox Active** banner (or amber **Dev-Only Process Fallback** banner when running without Docker) and watch the Warm Pool pre-boot 2 clean sandboxes automatically.

### Try the Core Capabilities (Browser & CLI)

**1. Check trust-boundary health & warm pool readiness:**

```bash
curl -s http://localhost:8000/health | jq '{backend, isolation_level, secrets_in_control_plane: .control_plane_secret_fingerprints, pool}'
```

**2. Run the Evaluator-Optimizer Self-Healing Coding Agent & stream live SSE events:**

```bash
# Submit task (202 Accepted) — claims a warm sandbox, fails Attempt #1 on dirty CSV, patches Attempt #2, harvests report.json, destroys sandbox
TASK_ID=$(curl -s -X POST http://localhost:8000/api/v1/tasks \
  -H "Content-Type: application/json" \
  -d '{"preset": "self_healing_data_analysis"}' | jq -r .task_id)

# Stream live Control Plane thoughts, sandbox RPC stdout/stderr, and teardown events
curl -N "http://localhost:8000/api/v1/tasks/${TASK_ID}/stream"

# Inspect harvested artifacts and final summary after completion
curl -s "http://localhost:8000/api/v1/tasks/${TASK_ID}" | jq '{status, sandbox_id, boot_mode: .sandbox_boot_mode, provision_ms: .sandbox_provision_ms, attempts, sandbox_destroyed, report: .summary.report}'
```

**3. Run the Security Boundary Audit (Zero Secrets, Read-Only RootFS, Network Air-Gap & Policy Engine Path-Traversal Block):**

```bash
AUDIT_ID=$(curl -s -X POST http://localhost:8000/api/v1/tasks \
  -H "Content-Type: application/json" \
  -d '{"preset": "security_boundary_audit"}' | jq -r .task_id)

sleep 2
curl -s "http://localhost:8000/api/v1/tasks/${AUDIT_ID}" | jq '.summary | {isolation_level, secret_isolation: .probe_results.secret_isolation.status, rootfs_write_block: .probe_results.rootfs_write_block.status, network_isolation: .probe_results.network_isolation, policy_path_traversal_blocked}'
```

**4. Test Runaway Infinite-Loop Containment (`SIGKILL` Process-Group Timeout):**

```bash
RUNAWAY_ID=$(curl -s -X POST http://localhost:8000/api/v1/tasks \
  -H "Content-Type: application/json" \
  -d '{"preset": "timeout_and_resource_guard", "timeout_seconds": 2.0}' | jq -r .task_id)

sleep 3
curl -s "http://localhost:8000/api/v1/tasks/${RUNAWAY_ID}" | jq '.summary | {outcome, timed_out, exit_code, duration_ms}'
```

**5. Interactive Direct Sandbox Lifecycle, Audited RPC & Policy Engine DENY (`HTTP 403`):**

```bash
# Claim a fresh sandbox directly from the Warm Pool (notice boot_mode="warm_pool" and sub-10ms claim time!)
SBX_ID=$(curl -s -X POST http://localhost:8000/api/v1/sandboxes \
  -H "Content-Type: application/json" \
  -d '{"owner": "cli-demo"}' | jq -r .sandbox_id)
echo "Claimed sandbox: ${SBX_ID}"

# Write a file via fs.write RPC and execute Python against it via exec.python RPC
curl -s -X POST "http://localhost:8000/api/v1/sandboxes/${SBX_ID}/files" \
  -H "Content-Type: application/json" \
  -d '{"path": "data.txt", "content": "isolated-execution"}' | jq '{ok, data}'

curl -s -X POST "http://localhost:8000/api/v1/sandboxes/${SBX_ID}/exec" \
  -H "Content-Type: application/json" \
  -d '{"kind": "python", "code": "import os; print(open(\"data.txt\").read().upper(), \"secrets:\", [k for k in os.environ if k.startswith(\"CONTROL_PLANE_\")])"}' | jq '{ok, exit_code, stdout, duration_ms}'

# Attempt path traversal -> blocked by Control Plane Policy Engine BEFORE reaching the sandbox (HTTP 403)!
curl -i -s "http://localhost:8000/api/v1/sandboxes/${SBX_ID}/file?path=../../etc/passwd"

# Inspect Control Plane audit log (shows ALLOW + DENY decisions) and destroy the ephemeral sandbox
curl -s "http://localhost:8000/api/v1/audit?sandbox_id=${SBX_ID}" | jq '.[] | {decision, method, reason, exit_code}'
curl -s -X POST "http://localhost:8000/api/v1/sandboxes/${SBX_ID}/destroy" | jq '{sandbox_id, state, destroy_reason}'
```

---

## Architecture & Pattern Breakdown

### System Topology

```mermaid
flowchart LR
    subgraph Client["Caller / Developer / Browser UI"]
        UI["Client App / Console<br/>POST /tasks (202) · SSE /stream<br/>Interactive REPL & Artifact Viewer"]
    end

    subgraph CP["Trusted Control Plane (FastAPI + Secrets + Policy)"]
        API["Control Plane Gateway<br/>REST + Resumable SSE"]
        AGENT["Coding Agent Orchestrator<br/>(Evaluator-Optimizer Loop)<br/>Holds LLM API Keys & DB Tokens"]
        POL["Policy Engine & Audit Log<br/>Path Confinement · Timeouts<br/>Output Caps · RPC Quotas"]
        MGR["Sandbox Lifecycle Manager<br/>Warm Pool · Single-Session Claim<br/>TTL / Idle Reaper"]
        LLM["External LLM Provider<br/>(Called ONLY from Control Plane)"]
    end

    subgraph DP["Untrusted Data Plane (Ephemeral Per-Session Sandboxes — ZERO Secrets)"]
        direction TB
        subgraph S1["Assigned Sandbox (sbx-a1b2c3 · Session A)"]
            RPC1["rpc_agent.py (stdin/stdout JSON-RPC)<br/>--network=none · --read-only · non-root<br/>256 MB RAM · 0.5 CPU · 64 PIDs"]
            WS1[("Ephemeral /workspace (tmpfs)<br/>sales.csv · solution.py · report.json")]
        end
        subgraph WP["Warm Pool (Clean, Pre-Booted & Idle)"]
            W1["sbx-warm-1 (WARM_IDLE)<br/>Clean RootFS · Ready in < 10 ms"]
            W2["sbx-warm-2 (WARM_IDLE)<br/>Clean RootFS · Ready in < 10 ms"]
        end
    end

    UI -- "1. POST /tasks & SSE /stream" --> API
    API --> AGENT
    AGENT -- "2. LLM Inference<br/>(Uses Control Plane Secrets)" --> LLM
    AGENT -- "3. Claim / Destroy" --> MGR
    AGENT -- "4. Typed Tool RPC" --> POL
    POL -- "ALLOW (Audited)<br/>DENY -> 403" --> MGR

    MGR == "5. Narrow RPC Boundary<br/>(docker exec -i / vsock / MCP stdio)<br/>ZERO Secrets · ZERO Host Network" ==> RPC1
    RPC1 <--> WS1
    MGR -. "Pre-warm & Replenish" .-> WP
    MGR -. "Hard Destroy (Never Recycle)" .-> S1
```

### End-to-End Sequence (Warm Pool Claim, Evaluator-Optimizer Loop, Policy Enforcement & Ephemeral Teardown)

```mermaid
sequenceDiagram
    autonumber
    actor User as Client / Browser UI
    participant CP as Control Plane (Agent + Policy + Manager)
    participant Pool as Warm Pool (Clean Sandboxes)
    participant Sbx as Ephemeral Sandbox (Air-Gapped Data Plane)

    User->>CP: POST /api/v1/tasks (preset=self_healing_data_analysis)
    CP-->>User: 202 Accepted (task_id, stream_url)
    User->>CP: GET /api/v1/tasks/{id}/stream (SSE)

    CP->>Pool: Claim pre-warmed clean sandbox
    Pool-->>CP: sbx-a1b2c3 (warm_pool · < 10 ms) + async replenish
    CP-->>User: SSE: sandbox.claimed (net=none, ro_rootfs=true)

    CP->>Sbx: RPC fs.write (sales.csv, test_solution.py)
    Sbx-->>CP: ok (bytes_written)

    rect rgba(245, 158, 11, 0.12)
        Note over CP,Sbx: Attempt #1 — Untrusted Code Fails Verification Safely Inside Sandbox
        CP->>Sbx: RPC fs.write (solution.py — Attempt #1)
        CP->>Sbx: RPC exec.shell ("python3 -m unittest test_solution.py")
        Sbx-->>CP: exit_code=1, stderr="ValueError: could not convert string to float: ''"
        CP-->>User: SSE: rpc.response + verification.failed
    end

    rect rgba(34, 197, 94, 0.12)
        Note over CP,Sbx: Attempt #2 — Control Plane Patches & Re-Verifies in Same Session Sandbox
        CP->>Sbx: RPC fs.write (solution.py — Patched Attempt #2)
        CP->>Sbx: RPC exec.shell ("python3 -m unittest test_solution.py")
        Sbx-->>CP: exit_code=0 ("Ran 2 tests ... OK")
        CP->>Sbx: RPC exec.shell ("python3 solution.py")
        Sbx-->>CP: exit_code=0 (writes /workspace/report.json)
        CP-->>User: SSE: verification.passed
    end

    CP->>Sbx: RPC fs.list + fs.read (report.json, solution.py)
    Sbx-->>CP: Harvested artifact contents (size-capped)
    CP-->>User: SSE: artifact.harvested

    rect rgba(239, 68, 68, 0.12)
        Note over CP,Sbx: Ephemeral Teardown (Tainted Sandbox Is Destroyed — Never Recycled!)
        CP->>Sbx: docker rm -f agy-sbx-a1b2c3
        CP-->>User: SSE: sandbox.destroyed + task.completed
    end
```

### Component Responsibilities

| Component | Plane & State | Core Responsibilities | Scaling Strategy |
| --- | --- | --- | --- |
| **Control Plane Gateway (FastAPI)** | Control Plane · Stateless HTTP/SSE | Authenticates clients, accepts task submissions (`202`), serves resumable SSE streams, exposes direct sandbox REPL and audit endpoints. | Horizontally scalable behind any load balancer (pair with Redis Streams / Pattern 02 for multi-replica SSE fan-out). |
| **Coding Agent Orchestrator** | Control Plane · Trusted | Holds LLM API keys & tenant credentials, drives the Evaluator-Optimizer / ReAct loop, inspects sandbox exit codes & tracebacks, harvests validated artifacts. | Scale independently on CPU-light orchestrator pods; zero untrusted code ever runs here. |
| **Policy Engine & Audit Trail** | Control Plane · Trusted | Intercepts every tool RPC *before* Data Plane dispatch; enforces path confinement, timeout bounds, payload caps, and per-sandbox execution quotas; records immutable `ALLOW`/`DENY` logs. | Embedded in Control Plane gateway or deployed as a centralized OPA / Cedar policy sidecar. |
| **Sandbox Lifecycle Manager** | Control Plane · Pool Coordinator | Maintains the pre-warmed sandbox pool, enforces single-session non-recycling, runs the idle/max TTL reaper, cleans up orphans on startup/shutdown. | Sharded sandbox fleet controller across dedicated bare-metal/KVM worker nodes (e.g., Firecracker host pool). |
| **Ephemeral Sandbox + `rpc_agent.py`** | Data Plane · Untrusted | Executes untrusted code/shell inside hard kernel/cgroup/network isolation with zero secrets, bounded `/workspace`, and process-group timeout kills. | Elastic scale-out across dedicated sandbox host nodes isolated in separate VPC/subnet from Control Plane. |

### Sandbox Isolation Primitives & Spectrum

Choosing the right sandbox runtime trades **kernel-level security boundary strength** against **boot latency and infrastructure complexity**:

| Dimension | Firecracker MicroVMs (E2B / Modal / Fly) | gVisor (`runsc`) / Kata Containers | Hardened Docker-per-Session *(This Reference Impl.)* | Local Restricted Subprocess *(Dev Fallback)* |
| --- | --- | --- | --- | --- |
| **Isolation Boundary** | Hardware-virtualized **dedicated Linux kernel** per sandbox (KVM). Strongest multi-tenant defense against kernel exploits. | User-space syscall kernel (`gVisor`) or lightweight VM per pod (`Kata`) running standard OCI images. | Shared host Linux kernel via namespaces, cgroups v2, `--cap-drop=ALL`, seccomp, `--read-only`, non-root UID. | Shared host OS & kernel; scrubbed env + temp dir + POSIX `rlimit` only (**dev/demo only**). |
| **Network Isolation** | Dedicated TAP/network namespace; default air-gap or strict L7 egress proxy blocking RFC1918 & `169.254.169.254`. | Container network namespace with `NetworkPolicy` / egress proxy / `--network=none`. | `--network=none` (zero IP stack: no internet, no cloud IMDS, no Control Plane ports). | Shares host network (not air-gapped — flagged `PROCESS_DEV_ONLY` in API & UI). |
| **Control Plane ↔ Sandbox Channel** | Virtio **`vsock`** (host↔guest socket requiring zero guest networking!) running gRPC / HTTP / MCP. | Pod-local Unix socket or runtime `exec` channel across sandbox boundary. | **`docker exec -i`** stdin/stdout newline-delimited JSON-RPC (zero open ports needed!). | Subprocess stdin/stdout JSON-RPC pipe. |
| **Secret Handling** | Secrets stay strictly in Control Plane; optional short-lived credential proxy if specific external APIs are needed. | Secrets stay in Control Plane; zero secrets mounted in sandbox pod env/volumes. | Zero `CONTROL_PLANE_*` env vars passed into container; Control Plane performs all LLM/DB calls. | Completely scrubbed child `env={...}` (zero `CONTROL_PLANE_*` keys inherited). |
| **Cold Start / Warm Pool Latency** | ~125 ms cold boot; **< 10 ms** from snapshot/memory restore or Warm Pool. | ~200–800 ms cold boot; **< 15 ms** from Warm Pool. | ~150–400 ms container start; **< 5 ms** from Warm Pool. | < 5 ms temp dir creation. |
| **Production Suitability** | **Gold standard** for multi-tenant public untrusted code / computer-use agents. | **Strong production choice** on Kubernetes clusters without bare-metal KVM. | **Acceptable** for single-tenant / internal dev & CI workloads when hardened; upgrade to gVisor/Firecracker for hostile multi-tenant code. | **Never for untrusted production code** — local development and testing only. |

### End-to-End Lifecycle

1. **Control Plane Boot & Warm Pool Seeding**: On startup, the Control Plane cleans up any orphaned containers labeled `agy.managed=true` from prior runs, starts the periodic **TTL & Idle Reaper**, and asynchronously boots `SANDBOX_WARM_POOL_SIZE` (default `2`) clean, network-isolated containers into `WARM_IDLE`.
2. **Instant Session Claim**: When an agent task or operator requests a sandbox, `SandboxManager.claim_sandbox()` pops a clean `WARM_IDLE` sandbox in milliseconds (`boot_mode="warm_pool"`), transitions it to `ASSIGNED` with a hard `expires_at` TTL, and triggers asynchronous warm-pool replenishment in the background. (If the pool is momentarily empty, it transparently falls back to `cold_start`.)
3. **Policy-Gated RPC Execution**: Every workspace or execution tool call (`fs.write`, `fs.read`, `fs.list`, `exec.python`, `exec.shell`, `sys.inspect`) first passes through `PolicyEngine.evaluate()`. Path traversals (`../../etc/passwd`), out-of-bounds timeouts, oversized files, or exceeded execution quotas are rejected immediately (`HTTP 403` / `PolicyViolationError`) and logged as `DENY` without ever touching the Data Plane.
4. **Isolated Execution & Containment**: Allowed RPCs cross into the sandbox over `docker exec -i` stdin/stdout. Inside the container, `rpc_agent.py` executes untrusted code in its own POSIX session (`start_new_session=True`), captures byte-capped `stdout`/`stderr`, and `SIGKILL`s the entire child process group (`os.killpg`) if the timeout expires—while Docker cgroups (`--memory`, `--cpus`, `--pids-limit`) and `--network=none` + `--read-only` contain memory, fork-bomb, filesystem, and network abuse.
5. **Artifact Harvesting & Real-Time Streaming**: The Control Plane streams every thought, RPC call, execution output, and policy decision over resumable SSE (`/api/v1/tasks/{id}/stream`). Once verification passes, it safely extracts bounded output artifacts (`report.json`, `solution.py`) out of `/workspace` into Control Plane storage.
6. **Mandatory Ephemeral Teardown**: Upon task completion, explicit operator destruction, idle TTL expiry, or max TTL expiry, the Control Plane force-removes the container (`docker rm -f`). **A tainted sandbox is never returned to the Warm Pool**, guaranteeing zero cross-session state or malware persistence.

### RPC Tool Protocol, SSE & HTTP Contract

#### Typed JSON-RPC Boundary Methods (Control Plane → Sandbox)

| Method | Parameters | Purpose | Safety Guardrails |
| --- | --- | --- | --- |
| `fs.write` | `{"path": "solution.py", "content": "..."}` | Write a UTF-8 file inside `/workspace`. | Policy path-confinement + in-sandbox `Path.resolve()` check + `SANDBOX_MAX_FILE_BYTES` cap. |
| `fs.read` | `{"path": "report.json"}` | Harvest a UTF-8 file from `/workspace`. | Policy path-confinement + `SANDBOX_MAX_FILE_BYTES` truncation cap. |
| `fs.list` | `{}` | List all non-cache files inside `/workspace`. | Confined to `SANDBOX_WORKSPACE`. |
| `exec.python` | `{"code": "..."}` | Run untrusted Python code inside `/workspace`. | Process-group `SIGKILL` timeout (`0.5s..20s`), `SANDBOX_MAX_OUTPUT_BYTES` cap, cgroups, scrubbed env. |
| `exec.shell` | `{"command": "python3 -m unittest ..."}` | Run a `/bin/sh -c` command inside `/workspace`. | Same timeout, output cap, cgroup, `--network=none`, and non-root enforcement. |
| `sys.inspect` | `{}` | Inspect UID, hostname, rootfs writability & env keys. | Proves zero `CONTROL_PLANE_*` secrets exist inside the sandbox. |

Example `RpcResponse` returned across the boundary:

```json
{
  "rpc_id": "rpc-4b82e10a9c",
  "method": "exec.shell",
  "ok": true,
  "exit_code": 0,
  "stdout": "",
  "stderr": "test_handles_dirty_rows_and_aggregates (test_solution.TestSalesAnalysis) ... ok\ntest_writes_report_json_artifact (test_solution.TestSalesAnalysis) ... ok\n\n----------------------------------------------------------------------\nRan 2 tests in 0.002s\n\nOK\n",
  "data": {},
  "truncated": false,
  "timed_out": false,
  "duration_ms": 48.12,
  "error": null
}
```

#### HTTP & Resumable SSE Endpoints

| Endpoint | Purpose |
| --- | --- |
| `POST /api/v1/tasks` | Start an autonomous agent task (`202 Accepted`): `self_healing_data_analysis`, `security_boundary_audit`, `timeout_and_resource_guard`, or `custom_python_task`. |
| `GET /api/v1/tasks` | List recent Control Plane agent tasks and their statuses. |
| `GET /api/v1/tasks/{task_id}` | Poll authoritative `TaskSnapshot` (status, sandbox metadata, attempts, harvested artifacts, summary, event history). |
| `GET /api/v1/tasks/{task_id}/stream` | Resumable SSE stream (`?after_seq=N` or `Last-Event-ID`) emitting `task.*`, `sandbox.*`, `agent.thought`, `rpc.*`, `policy.denied`, `verification.*`, `artifact.harvested`. |
| `POST /api/v1/sandboxes` | Manually claim a clean ephemeral sandbox from the Warm Pool (`201 Created`). |
| `GET /api/v1/sandboxes` | List active assigned sandboxes, pre-warmed idle pool sandboxes, and recently destroyed history. |
| `GET /api/v1/sandboxes/{sandbox_id}` | Inspect a sandbox's lifecycle state, isolation flags, and RPC quota usage. |
| `POST /api/v1/sandboxes/{sandbox_id}/exec` | Run untrusted `python` or `shell` code via the audited Control Plane RPC proxy. |
| `GET /api/v1/sandboxes/{sandbox_id}/files` | List files in the sandbox's ephemeral `/workspace` via `fs.list`. |
| `GET /api/v1/sandboxes/{sandbox_id}/file?path=...` | Read a workspace file via `fs.read` (returns `HTTP 403` if Policy Engine detects path traversal). |
| `POST /api/v1/sandboxes/{sandbox_id}/files` | Write a workspace file via `fs.write`. |
| `GET /api/v1/sandboxes/{sandbox_id}/inspect` | Run `sys.inspect` inside the sandbox to verify non-root UID, read-only rootfs, and zero leaked secrets. |
| `POST /api/v1/sandboxes/{sandbox_id}/destroy` | Permanently terminate and delete the ephemeral sandbox (also supports `DELETE`). |
| `GET /api/v1/pool` | Live Warm Pool telemetry (`warm_ready`, `active_assigned`, `avg_warm_claim_ms` vs. `avg_cold_boot_ms`). |
| `GET /api/v1/audit` | Inspect recent Control Plane Policy Engine `ALLOW` / `DENY` audit records. |
| `GET /health` | Readiness probe reporting active driver, `isolation_level`, masked Control Plane secret fingerprints, TTLs, and pool stats. |

---

## Typical Use Cases

Use **Control Plane + MicroVM Sandbox** whenever an AI system—or user workflow—must execute **untrusted code, shell commands, arbitrary packages, or interactive desktop/browser sessions** safely without exposing secrets or host infrastructure.

### AI & Agentic Workloads
- **Autonomous Software Engineering & Coding Agents:** Agents that clone repositories, edit files, install dependencies, run compilers/linters/unit tests, inspect tracebacks, iterate in an Evaluator-Optimizer loop, and return verified patches/PRs (e.g., Devin, Claude Code remote sandboxes, OpenHands, Codex Cloud).
- **Code-Interpreter & Python Data Analysis Assistants:** Assistants that load uploaded CSV/Parquet/Excel datasets into an isolated Python environment, run `pandas`/`duckdb`/`matplotlib` scripts, and harvest generated charts and JSON/CSV reports safely.
- **Computer-Use & Headless Browser Agents:** Agents controlling Playwright/Chromium or a full X11/Wayland desktop inside an ephemeral MicroVM so malicious websites, rogue downloads, or prompt injections in DOM content cannot compromise the Control Plane or host OS.
- **Automated SQL / Notebook / Plugin Verification:** Running LLM-generated ETL scripts, database migrations, or custom tool plugins against ephemeral throwaway fixtures before promoting verified code to staging.
- **Security Triage & Exploit Reproduction Agents:** Safely opening untrusted attachments, analyzing suspicious scripts, or reproducing CVEs inside disposable, air-gapped sandboxes that are destroyed immediately afterward.

### Classic Isolated Compute Systems
- **Interactive Cloud IDEs & Online Code Playgrounds:** Ephemeral per-user containers/MicroVMs powering browser-based dev environments, coding interview sandboxes, and educational labs (e.g., GitHub Codespaces, Replit, LeetCode judges).
- **Multi-Tenant Serverless Functions & FaaS Platforms:** AWS Lambda (Firecracker), Fly Machines, and Modal isolating arbitrary customer code with sub-second snapshot restores and strict resource cgroups.
- **Untrusted CI/CD Runners & Build Farms:** Disposable per-job build VMs that execute arbitrary pull-request build scripts and tests with zero cross-build cache poisoning or secret leakage.
- **Document Conversion & Media Transcoding Pipelines:** Isolating native C/C++ parsers (`ffmpeg`, `ImageMagick`, `LibreOffice`, PDF renderers) against memory-corruption exploits in untrusted user uploads.

---

## Trade-Offs & Boundaries

### Strengths
- **Defense-in-depth blast-radius containment:** Even complete root-level compromise or arbitrary RCE inside the sandbox yields zero Control Plane secrets, zero lateral network access, and zero impact on other tenants.
- **True iterative tool execution & deterministic verification:** Unlike text-only LLM responses, agents can run real compilers, test suites, linters, and data scripts in a persistent session `/workspace`—turning hallucinations into concrete exit codes and tracebacks that self-heal automatically.
- **Sub-second responsiveness via Warm Pools & Snapshots:** Pre-booted clean sandboxes (or Firecracker memory snapshots) hide container/VM boot times while keeping strict single-session non-recycling guarantees.
- **Orthogonal & freely combinable with Patterns 02–05:** Because the sandbox is accessed over a clean RPC interface, it plugs seamlessly behind **Redis Streams + SSE (02)** for scalable client streaming, **Durable Execution (03)** for multi-hour coding workflows with human PR approvals, or **Stateful Actors (04)** for live pair-programming terminals.

### Limitations & Trade-Offs
- **Infrastructure & compute overhead:** Running dedicated MicroVMs or hardened containers per active session consumes real RAM/CPU and requires host-level orchestration (KVM bare-metal hosts for Firecracker, or hardened container runtime nodes).
- **Network egress engineering when packages/APIs are needed:** Pure `--network=none` is maximally secure, but real coding agents often need `pip`/`npm` installs or Git fetches. Enabling controlled egress safely requires an explicit **L7 allowlisting proxy** (MITM/SNI filter blocking RFC1918, `169.254.169.254`, and unapproved domains) plus a **Control Plane credential injector** so tokens still never enter the sandbox.
- **Artifact size & state persistence boundaries:** Ephemeral `/workspace` disks disappear on teardown; long-lived coding sessions require explicit workspace snapshotting to object storage (S3/GCS) before idle eviction and rehydration on resume.
- **Additional latency per tool hop:** Serializing tool calls across a `vsock` / `docker exec` / RPC boundary adds a few milliseconds per command compared to in-process calls—requiring coarse-grained tool calls (e.g., run full test suite in one RPC rather than 500 tiny shell calls).

### When to Choose Another Pattern
- **Pure text/RAG chat with no untrusted code or shell execution (< 30 s):** Use [**01 · Direct Streaming (BFF)**](../01_direct_streaming/README.md) to avoid sandbox fleet overhead entirely.
- **Multi-step agents calling only trusted, typed internal APIs (no arbitrary code execution):** Use [**02 · Redis Streams + SSE**](../02_redis_streams_plus_sse/README.md).
- **Long-lived business approvals, Sagas, and multi-day waits (combinable with 06 when code execution is also needed):** Use [**03 · Durable Execution**](../03_durable_execution/README.md).
- **Sub-second voice barge-in or collaborative canvases without untrusted code execution:** Use [**04 · Stateful Actors**](../04_stateful_actors/README.md).
- **Decentralized multi-team enterprise agents collaborating asynchronously over domain events:** Use [**05 · Event Mesh / Blackboard**](../05_event_mesh_blackboard/README.md) (individual coding specialists in the mesh can still delegate execution to Pattern 06).

---

## Failure Modes & Recovery

| Failure Mode | Impact Without Mitigation | Mitigation / Recovery Mechanism |
| --- | --- | --- |
| **Secret exfiltration via prompt injection** | Untrusted code reads `os.environ` or mounted files and leaks LLM/DB keys in stdout or outbound HTTP | **Never inject Control Plane secrets into the sandbox**; keep LLM/DB calls strictly in the Control Plane and scrub the sandbox environment completely. |
| **Container breakout / kernel exploit on multi-tenant host** | Malicious code escapes shared Linux kernel namespaces onto the host or sibling sandboxes | Upgrade from standard Docker containers to **hardware-virtualized MicroVMs (Firecracker / Kata)** or user-space kernels (**gVisor**) for hostile multi-tenant workloads, and run sandbox nodes in an isolated VPC. |
| **Runaway infinite loop or fork bomb** | Agent turn hangs forever or exhausts host CPU/PID table, starving other users | Enforce **three layers of defense**: in-sandbox process-group timeout (`start_new_session` + `os.killpg(SIGKILL)`), Control Plane outer RPC timeout, and hard kernel cgroup caps (`--pids-limit`, `--cpus`, `--memory`, `--memory-swap`). |
| **Cloud metadata SSRF (`169.254.169.254`) or lateral movement** | Untrusted code steals host IAM credentials or attacks internal Control Plane admin ports | Default to **`--network=none`** (air-gapped); if selective egress is required, route through a strict allowlist proxy that blocks all RFC1918, link-local (`169.254.0.0/16`), and Control Plane CIDRs. |
| **Stdout/stderr log-flooding OOM on Control Plane** | A `print("A" * 10**9)` loop inside the sandbox crashes the Control Plane while buffering RPC output | Enforce hard byte caps (`SANDBOX_MAX_OUTPUT_BYTES`) inside both `rpc_agent.py` and the Control Plane transport reader, truncating excess output cleanly with `truncated: true`. |
| **Path traversal / symlink escape during artifact harvest** | Malicious script symlinks `/workspace/report.json -> /etc/shadow` or requests `../../etc/passwd` | Enforce **dual-layer path confinement**: Control Plane `PolicyEngine` rejects `..` and absolute paths before dispatch, and `rpc_agent.py` resolves symlinks via `Path.resolve().is_relative_to(WORKSPACE)`. |
| **Cross-session contamination / warm-pool poisoning** | Malware or leftover files from Tenant A persist into Tenant B's sandbox | Enforce **strict single-session ephemerality**: once claimed from the Warm Pool, a sandbox is marked tainted and **always destroyed** on completion/expiry—never returned to the pool. |
| **Orphaned zombie containers after Control Plane crash** | Leaked containers slowly exhaust host RAM and disk until deployments fail | Tag every container with management labels (`agy.managed=true`), run a background **Idle & Max TTL Reaper**, and sweep orphaned managed containers automatically on Control Plane startup and graceful shutdown. |

---

## Production Readiness Checklist

- **Enforce hardware or syscall-level isolation for untrusted multi-tenant code:** Use **Firecracker MicroVMs** (E2B, Modal, Fly, AWS Lambda), **Kata Containers**, or **gVisor** on dedicated sandbox worker nodes separated at the VPC/network level from your Control Plane—never run hostile untrusted code in vanilla containers sharing the Control Plane host.
- **Guarantee zero secrets in the Data Plane:** Audit container/VM images, environment variables, metadata endpoints (`IMDSv2` hop limit `= 1` or blocked), and mounted volumes to prove zero LLM keys, DB credentials, or cloud IAM tokens are reachable from inside any sandbox.
- **Default-deny egress and proxy all required external access:** Run sandboxes air-gapped (`--network=none`) whenever possible; when package registries or Git hosts are required, enforce a dedicated L7 allowlist egress proxy with DNS filtering, IP-range blocklists (RFC1918 + `169.254.169.254`), and Control Plane-side credential injection.
- **Cap every resource dimension and output boundary:** Enforce non-root UID, `--read-only` rootfs, bounded tmpfs `/workspace` disk quotas, hard CPU/RAM/PID cgroups, per-RPC timeouts with full process-group `SIGKILL`, `MAX_OUTPUT_BYTES` truncation, and per-session RPC quotas.
- **Never recycle tainted sandboxes; use Warm Pools or VM snapshots for speed:** Maintain pre-warmed clean sandboxes (or Firecracker rootfs/memory snapshots) for sub-50 ms claim latency, destroy every used sandbox unconditionally after artifact harvesting or TTL expiry, and run an out-of-band orphan sweeper on sandbox hosts.
- **Treat the Control Plane Policy Engine & Audit Log as a first-class security boundary:** Log every RPC invocation (`sandbox_id`, `tenant_id`, `task_id`, `method`, `decision`, `duration_ms`, `exit_code`), alert on repeated `DENY` / timeout / OOM spikes, and pair Pattern 06 with **Redis Streams + SSE (Pattern 02)** or **Durable Execution (Pattern 03)** when scaling Control Plane replicas horizontally.
