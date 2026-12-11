[← Back to Architecture Catalog](../README.md)

# 03 · Durable Execution (Temporal / Restate)

## Overview & Problem Statement

Once AI agents move beyond short chat turns into **mission-critical business workflows**—issuing refunds, modifying infrastructure, orchestrating multi-hour research, or pausing for **Human-in-the-Loop (HITL) approvals** that may take hours or days—manual queue-and-checkpoint plumbing breaks down quickly.

With custom Redis queues and database flags (Pattern 02), every edge case becomes application code you must own and debug: partial retries after a worker crash, re-running expensive LLM calls by accident, timers that survive deploys, race conditions on approval webhooks, and rolling back external side effects when step 4 of 5 fails.

The **Durable Execution** pattern—pioneered by **Temporal** and also implemented by engines such as **Restate**, **DBOS**, and **Inngest**—elevates durability into the execution runtime itself:
- Every workflow step, timer, and external interaction is recorded in an **append-only persistent Event History** managed by the engine.
- Workflow orchestration code stays **strictly deterministic**, while all non-deterministic I/O (LLM calls, tool invocations, database writes, external APIs) runs inside isolated **Activities** with declarative retry policies and heartbeats.
- If a worker crashes, scales down, or deploys mid-run, any healthy worker **deterministically replays** the Event History to reconstruct exact in-memory variables in milliseconds—**never re-executing or re-billing already-completed LLM or tool Activities**.
- A workflow can pause mid-function on `wait_condition(...)` or a durable timer for **hours, days, or weeks** while occupying **zero worker CPU or RAM**.

```mermaid
flowchart LR
    Frontend["Frontend / Reviewer"] -- "POST /workflows & /decision" --> API["Stateless API"]
    API -- "Status / SSE" --> Frontend
    API -- "Start · Query · Update" --> Engine[("Durable Engine<br/>(Event History)")]
    Engine -- "Dispatch Tasks & Replay" --> Worker["Worker Pool<br/>(Workflows & Activities)"]
    Worker -- "Record Results & Timers" --> Engine
```

### Pattern Profile

| Attribute | Value |
| --- | --- |
| **Typical Runtime** | Minutes to weeks (long-lived wait states & multi-stage pipelines) |
| **Client Protocol** | REST (`POST` / `GET`) + Polling or SSE status bridge *(optional Pattern 02 side-channel for live LLM token streaming)* |
| **Backend State** | Stateless API gateway; durable workflow state managed by the Engine's Event History |
| **Core Infrastructure** | Durable Execution Engine (e.g., Temporal Server / Cloud, Restate, or DBOS + PostgreSQL) + Worker Pool |
| **Compatible Control Flows** | Cyclic State Machines (HITL), Deterministic Pipelines (DAG), Evaluator-Optimizer, Orchestrator-Worker |
| **Best For** | High-stakes business processes, HITL approval workflows, multi-step financial/ops agents, Saga-protected tool execution |

---

## Reference Implementation & Quickstart

The reference implementation in this directory uses the official **Temporal Python SDK (`temporalio`)** to demonstrate a complete durable AI agent workflow (`ResearchAndActionWorkflow`) end-to-end:
- **Automatic retry with exponential backoff & heartbeats** on a simulated flaky research tool (`research_context`).
- **Event-history caching of LLM drafts** (`draft_proposal`) so worker crashes and restarts never re-invoke completed LLM steps.
- **Zero-memory durable HITL pause** via `workflow.wait_condition(...)` with a durable timeout.
- **Validated synchronous Temporal Updates** (`submit_decision` + `@validator`) supporting **Approve**, **Reject**, and a **cyclic Revision loop** with reviewer feedback.
- **Idempotent Saga execution & deterministic rollback** (`reserve_action` → `commit_action` → `compensate_action` on business failure or cancellation).
- **Stateless FastAPI gateway + static browser UI** with graceful worker-offline degradation and direct deep links into the **Temporal Web UI**.

### Code Structure

The repository layout maps directly to the system topology—separating the stateless **HTTP/SSE gateway (`backend/`)**, the durable **Temporal worker (`worker/`)**, the standalone **static browser client (`frontend/`)**, and their shared Pydantic contract (`shared.py`):

| File | Component | Responsibility | Key Mechanisms Shown |
| --- | --- | --- | --- |
| [`shared.py`](./shared.py) | Shared | Config & Pydantic contract | Temporal address/task queue, `WorkflowPhase` & `DecisionAction` enums, typed payloads serialized via `pydantic_data_converter` |
| [`worker/activities.py`](./worker/activities.py) | Worker (Activities) | Non-deterministic I/O boundary | `research_context` (heartbeats + simulated transient 429 retry), `draft_proposal`, idempotent `reserve_action` / `commit_action`, Saga `compensate_action` |
| [`worker/workflows.py`](./worker/workflows.py) | Worker (Workflows) | Deterministic orchestration | `ResearchAndActionWorkflow`, `imports_passed_through()`, `@workflow.query`, validated `@workflow.update`, `workflow.wait_condition`, cyclic revision loop, Saga rollback |
| [`worker/main.py`](./worker/main.py) | Worker Process | Temporal task-queue poller | Connects with `pydantic_data_converter`, registers workflows & activities, drains cleanly on `SIGINT`/`SIGTERM` (`python -m worker`) |
| [`backend/__init__.py`](./backend/__init__.py) | Backend (API) | App factory & lifecycle | FastAPI `app`, Temporal `Client.connect` `lifespan`, scoped `CORSMiddleware`, router registration |
| [`backend/api.py`](./backend/api.py) | Backend (API) | Stateless HTTP / SSE gateway | Idempotent `POST /workflows`, `GET /workflows/{id}` (Query + `describe()` worker-offline fallback), validated `POST /decision` (Update), `POST /cancel`, SSE state stream |
| [`frontend/index.html`](./frontend/index.html) | Frontend (Client) | Standalone static browser UI | Zero-build HTML/JS UI: start/attach workflows, flaky-tool & Saga toggles, live phase pipeline, interactive HITL panel (Approve / Revise / Reject), Temporal Web UI links |

### Run Locally

Requires **Docker**, **Python 3.12+**, and [`uv`](https://docs.astral.sh/uv/). Run the following from inside `03_durable_execution/`:

```bash
# Terminal 1: Start the single-container Temporal dev server (gRPC on 7233 + Web UI on 8233)
docker run --rm -p 7233:7233 -p 8233:8233 \
  temporalio/temporal:latest server start-dev --ip 0.0.0.0

# Terminal 2: Start the Temporal worker (launch multiple instances to scale horizontally)
uv run python -m worker

# Terminal 3: Start the stateless FastAPI gateway
uv run uvicorn backend:app --reload --port 8000

# Terminal 4 (Optional): Serve the standalone static frontend on port 3000
python3 -m http.server 3000 --directory frontend
```

Then open:
- **`http://localhost:3000`** for the interactive HITL & Saga frontend, and
- **`http://localhost:8233`** for the **Temporal Web UI** to inspect every persisted event in the workflow's Event History.

### Try the Core Capabilities (CLI / `curl`)

**1. Start a durable workflow (with simulated flaky tool auto-retry) and watch live state:**

```bash
WF_ID=$(curl -s -X POST http://localhost:8000/api/v1/workflows \
  -H "Content-Type: application/json" \
  -d '{
    "prompt": "Issue a $2,500 SLA credit for enterprise account ACME-42",
    "simulate_flaky_tool": true
  }' | jq -r .workflow_id)

echo "Started workflow: ${WF_ID}"

# Inspect live state via Temporal Query (notice attempts_used: 2 once research finishes)
curl -s "http://localhost:8000/api/v1/workflows/${WF_ID}" | jq
```

**2. Prove zero-memory durable wait & crash recovery (Deterministic Replay):**

Wait until `"phase": "WAITING_FOR_APPROVAL"`, then **kill Terminal 2 (`Ctrl+C`)** to stop the worker completely.
- Query `GET /api/v1/workflows/${WF_ID}` — the gateway gracefully reports `worker_reachable: false` while Temporal preserves the entire execution in its Event History.
- Restart `uv run python -m worker` in Terminal 2.
- Now submit a decision below — notice in the worker logs that `research_context` and `draft_proposal` are **never re-executed**; Temporal replays their cached results and continues immediately from `wait_condition`!

**3. Interact via validated Temporal Update (cyclic revision → approval):**

```bash
# Validator rejects a revision request without feedback (HTTP 400)
curl -i -X POST "http://localhost:8000/api/v1/workflows/${WF_ID}/decision" \
  -H "Content-Type: application/json" \
  -d '{"action":"revise","reviewer":"alice@company.com"}'

# Valid revision request loops back to draft_proposal with reviewer feedback
curl -s -X POST "http://localhost:8000/api/v1/workflows/${WF_ID}/decision" \
  -H "Content-Type: application/json" \
  -d '{"action":"revise","reviewer":"alice@company.com","comment":"Cap credit at $1,500 and include incident RCA link."}' | jq

# Once back in WAITING_FOR_APPROVAL with Revision #1, approve & execute
curl -s -X POST "http://localhost:8000/api/v1/workflows/${WF_ID}/decision" \
  -H "Content-Type: application/json" \
  -d '{"action":"approve","reviewer":"alice@company.com","comment":"LGTM"}' | jq
```

**4. Test Saga compensation, durable timeouts, and idempotent workflow starts:**

```bash
# Saga rollback: reserve_action succeeds, commit_action fails -> compensate_action rolls back reservation
curl -s -X POST http://localhost:8000/api/v1/workflows \
  -H "Content-Type: application/json" \
  -d '{
    "workflow_id": "sla-credit-acme-42",
    "prompt": "Apply credit for ACME-42",
    "simulate_commit_failure": true
  }' | jq

# Idempotent start: repeating the same workflow_id attaches to the existing run (already_existed: true)
curl -s -X POST http://localhost:8000/api/v1/workflows \
  -H "Content-Type: application/json" \
  -d '{"workflow_id": "sla-credit-acme-42", "prompt": "Apply credit for ACME-42"}' | jq

# Durable approval timeout: start with approval_timeout_seconds=15 and do nothing -> TIMED_OUT
```

---

## Architecture & Pattern Breakdown

### System Topology

```mermaid
flowchart LR
    subgraph Client["Frontend (Browser / Operator UI)"]
        UI["Workflow & HITL UI<br/>(REST + SSE Status + Approval Actions)"]
    end

    subgraph Gateway["Stateless API Gateway (FastAPI)"]
        API["REST & SSE Bridge<br/>POST /workflows · /decision · /cancel<br/>GET /workflows/{id} · /events"]
    end

    subgraph Engine["Durable Execution Engine (Temporal Cluster)"]
        FE["Frontend & Matching Service<br/>(gRPC · Task Queues)"]
        HIST[("Event History Store<br/>(Append-Only Log + Durable Timers)")]
        TUI["Temporal Web UI<br/>(:8233 Inspection & Replay)"]
    end

    subgraph Workers["Stateless Worker Pool (Python SDK)"]
        WF["Deterministic Workflow<br/>ResearchAndActionWorkflow<br/>(Replay · wait_condition · Query · Update)"]
        ACT["Non-Deterministic Activities<br/>research · draft · reserve · commit · compensate<br/>(Retries · Heartbeats · Idempotency Keys)"]
    end

    subgraph External["External Systems & AI Providers"]
        LLM["LLM Provider API"]
        TOOLS["Internal APIs / CRM / ERP<br/>(Idempotency-Key Guarded)"]
    end

    UI -- "1. POST /workflows (202)<br/>POST /decision (Update)" --> API
    API -- "SSE State Updates / JSON" --> UI
    API -- "2. Start · Query · Update · Cancel<br/>(gRPC + Pydantic Converter)" --> FE
    FE <--> HIST
    TUI -. "Inspect History" .-> HIST

    FE -- "3. Dispatch Workflow &<br/>Activity Tasks" --> WF
    FE -- "Dispatch Activity Tasks" --> ACT
    WF -- "4. Schedule Activities & Timers<br/>(Recorded in Event History)" --> FE
    ACT -- "5. LLM Inference" --> LLM
    ACT -- "6. Idempotent Side Effects<br/>& Saga Compensation" --> TOOLS
```

### End-to-End Sequence (Including Worker Crash, Replay & HITL Update)

```mermaid
sequenceDiagram
    autonumber
    actor Operator as Frontend / Human Reviewer
    participant API as Stateless API Gateway (FastAPI)
    participant Engine as Temporal Server (Event History)
    participant Worker as Temporal Worker (Python)
    participant Ext as LLM & Downstream Tools

    Operator->>API: POST /api/v1/workflows (prompt, simulate_flaky_tool=true)
    API->>Engine: start_workflow(ResearchAndActionWorkflow, id=wf_id)
    Engine->>Engine: Persist WorkflowExecutionStarted
    API-->>Operator: 202 Accepted (workflow_id, temporal_ui_url)

    Engine->>Worker: Dispatch WorkflowTask + Activity(research_context)
    Worker->>Ext: Attempt #1 (heartbeating)
    Ext--xWorker: 429 Rate Limit (TransientToolError)
    Engine->>Worker: Auto-Retry Attempt #2 (exponential backoff)
    Worker->>Ext: Attempt #2
    Ext-->>Worker: ResearchResult
    Worker->>Engine: Record ActivityTaskCompleted(research_context)

    Engine->>Worker: Dispatch Activity(draft_proposal)
    Worker->>Ext: Call LLM to synthesize proposal
    Ext-->>Worker: DraftProposal (Rev #0)
    Worker->>Engine: Record ActivityTaskCompleted(draft_proposal)

    Worker->>Engine: Start Durable Timer (approval_timeout) & Pause (wait_condition)
    Note over Engine,Worker: Workflow suspended -> 0 worker RAM/CPU used

    rect rgba(200, 90, 90, 0.12)
        Note over Worker: Worker crashes or redeploys (Ctrl+C / pod eviction)
        Worker-xWorker: Process terminated
    end

    Note over Worker: New healthy Worker starts and polls task queue

    Operator->>API: POST /workflows/{id}/decision (action="approve")
    API->>Engine: execute_update(submit_decision)
    Engine->>Worker: Deliver Event History + Update request
    Worker->>Worker: Deterministic Replay (skips cached research & draft!)
    Worker->>Worker: Run @submit_decision.validator -> OK
    Worker->>Engine: Persist UpdateAccepted + UpdateCompleted
    Engine-->>API: DecisionAck
    API-->>Operator: 200 OK (Decision accepted)

    Engine->>Worker: Dispatch Activity(reserve_action, idempotency_key=wf_id:reserve)
    Worker->>Ext: Reserve external resource
    Ext-->>Worker: reservation_id
    Worker->>Engine: Record ActivityTaskCompleted(reserve_action)

    Engine->>Worker: Dispatch Activity(commit_action, idempotency_key=wf_id:commit)
    alt Commit Succeeds
        Worker->>Ext: Commit action
        Ext-->>Worker: action_id
        Worker->>Engine: Record WorkflowExecutionCompleted
    else Non-Retryable Commit Error (Saga Rollback)
        Ext--xWorker: CommitRejectedError (non_retryable=True)
        Worker->>Engine: Schedule Activity(compensate_action)
        Worker->>Ext: Roll back reservation_id
        Ext-->>Worker: Rolled back
        Worker->>Engine: Record WorkflowExecutionCompleted (COMPENSATED_FAILURE)
    end
```

### Component Responsibilities

| Component | State | Core Responsibilities | Scaling Strategy |
| --- | --- | --- | --- |
| **Frontend (Client)** | Ephemeral UI state | Starts or attaches to workflows by ID, displays live phase pipeline & timeline, renders HITL approval/revision controls, links to Temporal Web UI. | Static hosting / CDN. |
| **API Gateway (FastAPI)** | Stateless | AuthN/AuthZ, input validation, idempotent workflow start, translating REST/SSE calls into Temporal gRPC `start`, `query`, `update`, `cancel`, and `describe` operations. | Horizontal autoscaling; zero sticky sessions. |
| **Durable Execution Engine (Temporal)** | Persistent Event History | Persists append-only workflow histories, manages task queues, durable timers, retry schedules, update/signal delivery, and visibility search. | Temporal Cloud (managed) or horizontally scaled Temporal cluster + PostgreSQL/Cassandra. |
| **Temporal Worker Pool** | Stateless across replays | Polls task queues, executes deterministic Workflow replay inside the Python sandbox, executes non-deterministic Activities (LLM/tools) with heartbeats. | Autoscale workers independently per task queue (e.g., separate LLM vs. tool queues). |
| **External LLM & Business APIs** | External state | Performs model inference and executes external mutations guarded by deterministic `idempotency_key` values. | Managed provider quotas + circuit breakers / rate-limited task queues. |

### Durable Execution Primitives

Understanding six core primitives unlocks Temporal—and maps directly onto sibling Durable Execution engines:

| Primitive | Role in This Reference Implementation | Equivalent in Restate / DBOS / Inngest |
| --- | --- | --- |
| **Workflow (`@workflow.defn`)** | Deterministic control-flow code (`ResearchAndActionWorkflow`) whose execution state is reconstructed via Event History replay. | Restate Virtual Object / Workflow · DBOS `@DBOS.workflow` · Inngest Function |
| **Activity (`@activity.defn`)** | Isolated boundary for non-deterministic I/O (LLM calls, tool calls, DB/API writes). Results are memoized in Event History and retried automatically. | Restate `ctx.run` · DBOS `@DBOS.step` · Inngest `step.run` |
| **Event History & Replay** | Append-only log of every command and result. On crash or cache eviction, a worker replays the code using recorded outputs instead of re-calling LLMs/tools. | Restate Journal · DBOS Postgres step log · Inngest memoized step state |
| **Durable Wait (`wait_condition` / Timers)** | Suspends workflow execution until a human decision arrives or a durable timer fires—even across days and worker restarts—consuming zero worker RAM. | Restate Awakeable / `ctx.sleep` · DBOS `recv` / `sleep` · Inngest `step.waitForEvent` / `step.sleep` |
| **Update (`@workflow.update`) & Signal** | Mutates running workflow state from the outside. **Updates** run a `@validator` first and return a synchronous response (ideal for HTTP HITL APIs); **Signals** are fire-and-forget. | Restate Handlers / Awakeables · DBOS `send` · Inngest `sendEvent` |
| **Query (`@workflow.query`)** | Read-only synchronous inspection (`get_state()`) of a workflow's exact current variables without mutating Event History. | Restate Shared Handler · DBOS workflow status / DB read |

### End-to-End Lifecycle

1. **Idempotent Start (`POST /api/v1/workflows`)**: The stateless gateway calls `client.start_workflow(...)` with either a generated ID or a caller-supplied business key (e.g., `sla-credit-acme-42`). If a workflow with that ID is already running, Temporal raises `WorkflowAlreadyStartedError` and the gateway attaches cleanly without spawning a duplicate run.
2. **Research Activity with Automatic Retries**: The workflow schedules `research_context` with `RetryPolicy` and `heartbeat_timeout`. Transient failures (such as a simulated `429` on attempt #1) are automatically retried with exponential backoff by Temporal without complicating workflow logic.
3. **LLM Draft Memoization**: `draft_proposal` generates a structured proposal. Once Temporal records `ActivityTaskCompleted`, the draft is permanently stored in Event History—subsequent replays never re-call or re-bill the LLM.
4. **Durable HITL Pause & Cyclic Revision**: The workflow suspends on `await workflow.wait_condition(..., timeout=...)`. While paused, workers can restart, scale to zero, or deploy new instances. A human sends `POST /decision` (Temporal Update):
   - `@submit_decision.validator` synchronously rejects invalid states (`409 Conflict`) or missing revision feedback (`400 Bad Request`) before touching history.
   - `revise` increments the revision counter and loops back to `draft_proposal` with the reviewer's feedback; `reject` closes cleanly; `approve` advances to execution.
   - If the durable timer expires first, the workflow exits cleanly in `TIMED_OUT`.
5. **Idempotent Saga Execution & Compensation**: On approval, the workflow runs `reserve_action` (`idempotency_key=f"{wf_id}:reserve"`) followed by `commit_action` (`idempotency_key=f"{wf_id}:commit"`). If `commit_action` fails with a non-retryable business error—or if the workflow is cancelled after reservation—the workflow deterministically executes `compensate_action` to roll back the reservation.
6. **Inspection & Live UI Updates**: `GET /workflows/{id}` combines `handle.describe()` (always available on the server) with `handle.query(get_state)` (live state via worker), while `GET /workflows/{id}/events` streams state transitions over SSE.

### API & Workflow Contract

| Endpoint | Purpose |
| --- | --- |
| `POST /api/v1/workflows` | Start a new durable workflow (`202 Accepted`); supports caller-supplied `workflow_id` for idempotent starts. |
| `GET /api/v1/workflows/{workflow_id}` | Fetch live workflow state via Temporal Query, falling back gracefully to server-side `describe()` if workers are offline. |
| `GET /api/v1/workflows/{workflow_id}/events` | Lightweight SSE stream emitting `workflow.state` on transitions, `: keepalive` heartbeats, and `workflow.terminal` on completion. |
| `POST /api/v1/workflows/{workflow_id}/decision` | Deliver a validated HITL decision (`approve` / `revise` / `reject`) via synchronous Temporal Update (`200`, `400`, or `409`). |
| `POST /api/v1/workflows/{workflow_id}/cancel` | Request cooperative cancellation via `handle.cancel()`, triggering Saga cleanup if resources were reserved. |
| `GET /health` | Readiness probe reporting Temporal connectivity, namespace, task queue, and Web UI URL. |

Example `workflow.state` SSE payload emitted during the HITL pause:

```text
event: workflow.state
data: {"workflow_id":"agent-9f3c2a1b4d8e","phase":"WAITING_FOR_APPROVAL","revision":0,"max_revisions":3,"worker_reachable":true,"temporal_status":"RUNNING","draft":{"revision":0,"proposed_action":"Execute policy-checked action..."},"timeline":[...]}
```

> **Note on Token-by-Token LLM Streaming:** Never write individual LLM token deltas into Temporal's Event History—doing so bloats history size and hurts replay speed. When you need **both** multi-day durability *and* sub-second token streaming in the UI, combine **Pattern 03 (Durable Execution)** for orchestration with **Pattern 02 (Redis Streams + SSE)** as an ephemeral token side-channel published directly from inside the LLM Activity.

---

## Typical Use Cases

Use **Durable Execution** whenever workflows are **multi-step, long-lived, expensive to re-run, or execute business-critical side effects** where a crash or timeout mid-run cannot simply be discarded.

### AI & Agentic Workloads
- **Human-in-the-Loop (HITL) Approval Agents:** An agent analyzes a support ticket, invoice, or security alert, proposes a concrete external action (refund, contract change, firewall update), and pauses for hours or days awaiting *Approve / Revise / Reject* without pinning worker resources.
- **Long-Running Deep Research, Coding & Verification Loops:** Multi-stage agents running 10–50 steps (retrieval, synthesis, code generation, test execution, reflection). If step 18 hits an LLM `429` rate limit or a worker restarts, steps 1–17 are replayed from Event History instead of re-executed and re-billed.
- **Enterprise Action Agents with Saga Guarantees:** Agents mutating multiple external systems (creating a ticket, reserving budget, updating a CRM, emailing a customer) where a downstream failure must deterministically roll back earlier steps.
- **Large-Scale Document & Media Ingestion Pipelines:** Orchestrating thousands of parallel OCR, transcription, chunking, embedding, and vector-indexing jobs with fine-grained rate limits, automatic retries, and full auditability.
- **Multi-Day Follow-Up & Concierge Agents:** Onboarding, sales, or collections agents that act today, sleep durably for 3 days via a durable timer, wait for an inbound email/webhook signal, and decide the next action based on accumulated context.

### Classic Distributed Backend Workflows
- **Payments, Checkout & Financial Operations:** Money transfers, refunds, billing cycles, and KYC verification requiring strict idempotency, audit trails, and Saga rollbacks.
- **Cloud & Infrastructure Provisioning:** Multi-minute orchestration across external cloud APIs (provisioning clusters, DNS, TLS certificates, database migrations, and health checks).
- **Subscription & Customer Lifecycle Management:** Trial reminders, dunning retries over days/weeks, and automated plan transitions expressed as one readable function instead of fragile cron jobs and status tables.
- **CI/CD & Progressive Rollouts:** Canary deployments with automated metric gates, manual Go/No-Go pauses, and deterministic rollbacks.

---

## Trade-Offs & Boundaries

### Strengths
- **True crash immunity without boilerplate**: Workers can crash, OOM, or redeploy mid-agent without losing progress or re-running expensive prior LLM/tool calls.
- **Zero-cost long-lived waits**: Workflows can pause for hours or weeks awaiting human approval, external webhooks, or scheduled follow-ups without pinning threads, sockets, or memory.
- **First-class Saga & compensation semantics**: Ordinary Python `try`/`except` blocks around Activities become durable distributed transactions with deterministic rollback.
- **Built-in observability & time-travel debugging**: The Temporal Web UI exposes the complete Event History, inputs/outputs, retry attempts, and stack traces of every run.

### Limitations & Trade-Offs
- **Determinism discipline & versioning**: Workflow code must stay deterministic (no raw `datetime.now()`, `random`, or direct I/O outside Activities). Modifying long-running workflows in flight requires versioning (`workflow.patched(...)` or Worker Versioning) to avoid non-determinism errors during replay.
- **Not designed for high-frequency token streaming**: Event History has hard size/event-count limits (typically ~50k events / ~50 MB) and adds persistence latency per step—making it unsuitable as a raw per-token streaming bus.
- **Higher per-step overhead & infrastructure footprint**: Running a self-hosted Temporal cluster (and its backing database) is heavier than a single FastAPI BFF or Redis instance, though Temporal Cloud, Restate, or Postgres-backed DBOS reduce operational overhead significantly.
- **Payload size discipline**: Passing megabytes of raw documents or images between Activities bloats Event History; large artifacts belong in object storage (S3/GCS) passed by reference URI.

### When to Choose Another Pattern
- **Single-step chat / inline copilot (< 30 s)**: Use [**01 · Direct Streaming (BFF)**](../01_direct_streaming/README.md) for lowest TTFT and zero orchestration overhead.
- **Short-to-medium multi-step agents (seconds–minutes) needing token streaming without a workflow engine**: Use [**02 · Redis Streams + SSE**](../02_redis_streams_plus_sse/README.md) (or pair it with Pattern 03 as a token side-channel).
- **Bidirectional sub-second voice (barge-in) or real-time collaborative sessions**: Use [**04 · Stateful Actors**](../04_stateful_actors/README.md).
- **Many autonomous background agents reacting asynchronously to domain events**: Use [**05 · Event Mesh / Blackboard**](../05_event_mesh_blackboard/README.md).
- **Untrusted generated code execution, shell commands, or browser automation**: Run the sandboxed tool inside a Temporal Activity backed by [**06 · Control Plane + MicroVM Sandbox**](../06_control_plane_plus_sandbox/README.md).

---

## Failure Modes & Recovery

| Failure Mode | Impact Without Mitigation | Mitigation / Recovery Mechanism |
| --- | --- | --- |
| **Worker crashes or pods redeploy mid-workflow** | In-flight agent state lost or already-completed LLM steps re-billed | Temporal preserves all completed Activity outputs in Event History; any healthy worker deterministically replays in milliseconds and resumes at the next uncompleted step. |
| **Transient LLM / tool failure (`429` rate limit, `503`, network blip)** | Entire multi-step workflow fails and must restart from scratch | Configure `RetryPolicy` (exponential backoff + `maximum_attempts`) on Activities; classify permanent business errors as `non_retryable` (`ApplicationError`). |
| **Worker hangs or dies silently mid-Activity** | Task appears stuck until a long overall timeout expires | Set tight `heartbeat_timeout` alongside `start_to_close_timeout` and call `activity.heartbeat(...)` periodically so Temporal detects dead workers within seconds and reschedules the Activity. |
| **At-least-once Activity retry repeats an external side effect** | Duplicate refund, duplicate email, or double booking | Pass a deterministic `idempotency_key` derived from `workflow.info().workflow_id` (e.g., `f"{wf_id}:commit"`) to every mutating downstream API or ledger. |
| **Step N fails after Step N−1 mutated external state** | Orphaned reservations or inconsistent business state | Implement the **Saga pattern** in the workflow: catch `ActivityError` / `CancelledError` and invoke idempotent compensating Activities (`compensate_action`) with generous retries. |
| **Human never responds to HITL approval** | Workflow stays open indefinitely | Pass an explicit durable `timeout` to `workflow.wait_condition(...)` to escalate, remind, or cleanly transition to `TIMED_OUT`. |
| **Late, duplicate, or malformed HITL webhook / click** | Race condition corrupting workflow state | Use validated **Temporal Updates** (`@update.validator`) to synchronously reject invalid phases (`409`) or missing fields (`400`) before mutating Event History. |
| **Deploying incompatible workflow code while runs are paused** | Replay throws `NondeterminismError` | Guard control-flow changes with `workflow.patched(...)` or Temporal Worker Versioning, and run replay tests against exported production histories in CI. |

---

## Production Readiness Checklist

- **Keep Workflows strictly deterministic & Activities idempotent**: Never call `datetime.now()`, `uuid4()`, `random`, or external networks inside `@workflow.defn`; use `workflow.now()`, isolate all I/O inside `@activity.defn`, and attach deterministic idempotency keys (`f"{workflow_id}:{step}"`) to every mutating tool call.
- **Separate retryable transient errors from non-retryable business errors**: Configure bounded exponential `RetryPolicy` per Activity and raise `ApplicationError(..., non_retryable=True)` for validation failures, policy rejections, or prompt/schema errors so workers do not burn LLM budget retrying hopeless calls.
- **Heartbeat long-running Activities & bound timeouts explicitly**: Always set both `start_to_close_timeout` and `heartbeat_timeout` on slow LLM/tool Activities, and call `activity.heartbeat(...)` so Temporal detects dead workers quickly and delivers cancellations cleanly.
- **Store large payloads by reference & prevent unbounded histories**: Keep Event History lean by writing large documents, retrieved chunks, or images to S3/GCS and passing URIs through Activities. For long-running cyclic loops, call `workflow.continue_as_new(...)` before history grows large.
- **Protect long-lived deployments with replay tests & versioning**: Add CI replay tests (`Replayer` in `temporalio.worker`) against saved Event Histories and use `workflow.patched(...)` / Worker Versioning whenever modifying workflows that may stay paused for days.
- **Pair with Pattern 02 when live token streaming is required**: Keep Temporal as the durable control plane and stream ephemeral LLM tokens from inside Activities to a Redis Stream (Pattern 02) so users see sub-second tokens without bloating Event History.
