[← Back to Architecture Catalog](../README.md)

# 02 · Redis Streams + SSE

## Overview & Problem Statement

Multi-step AI agents—combining retrieval, tool calls, guardrails, and LLM synthesis—routinely run for tens of seconds to several minutes. Tying those runs directly to a single HTTP request causes **proxy timeouts, lost progress on browser refreshes or mobile network drops, and stateful backends that cannot scale horizontally or restart safely**.

Using **Redis Pub/Sub** as a quick fix does not solve this either: Pub/Sub is fire-and-forget, so any brief disconnect or race condition between starting a job and opening the stream permanently drops events.

The **Redis Streams + SSE** pattern implements an **Event-Driven Asynchronous Request-Reply Architecture**:
- The **API backend stays completely stateless**—it accepts jobs via REST (`202 Accepted`) and translates per-run Redis Stream entries into Server-Sent Events (SSE).
- **Redis Streams** act as both a durable work queue (via consumer groups) and a short-term, replayable event log per run.
- Because every SSE `id` maps 1:1 to a Redis Stream ID, clients can reconnect via `Last-Event-ID` to **any backend instance** without losing a single token or state transition.
- A persistent **System of Record** (e.g., PostgreSQL) stores final results, checkpoints, cost telemetry, and audit logs beyond Redis's TTL window.

```mermaid
flowchart LR
    Frontend["Frontend<br/>(Browser /<br/>Client)"] -- "POST /runs (202)" --> API["Stateless<br/>Backend<br/>(API / SSE)"]
    API -- "SSE (Last-Event-ID)" --> Frontend
    API -- "XADD Commands" --> Redis[("Redis<br/>Streams")]
    Redis -- "XREAD Events" --> API 
    Redis -- "XREADGROUP Jobs" --> Worker["Workflow /<br/>AI Agents<br/>Pool"]
    Worker -- "XADD Events" --> Redis
```

### Pattern Profile

| Attribute | Value |
| --- | --- |
| **Typical Runtime** | Seconds to minutes |
| **Client Protocol** | REST (`POST` / `GET`) + Resumable SSE (`Last-Event-ID`) |
| **Backend State** | Stateless (no sticky sessions required) |
| **Core Infrastructure** | Redis Streams + Persistent DB (e.g., PostgreSQL) |
| **Compatible Control Flows** | DAG Pipelines, Cyclic State Machines, Evaluator-Optimizer, Orchestrator-Worker |
| **Best For** | Multi-step web agents, research & synthesis workflows, structured AI pipelines |

---

## Reference Implementation & Quickstart

The reference implementation in this directory demonstrates the full pattern—including queue backpressure, token batching, SSE keepalives, gapless `Last-Event-ID` replay, cancellation, and `XAUTOCLAIM` dead-letter handling. *(For simplicity, run metadata is stored in a Redis hash instead of PostgreSQL; production comments mark where database persistence belongs.)*

### Code Structure

The directory layout maps directly to the system topology—separating the stateless **API / SSE bridge (`backend/`)**, the **AI workflow worker (`worker/`)**, the standalone **static browser client (`frontend/`)**, and their shared schema contract (`shared.py`):

| File | Component | Responsibility | Key Mechanisms Shown |
| --- | --- | --- | --- |
| [`shared.py`](./shared.py) | Shared | Shared contract & config | Stream/key naming, `CORS_ORIGINS`, `EventType` enum, `Last-Event-ID` validation, Pydantic schemas |
| [`backend/__init__.py`](./backend/__init__.py) | Backend (API) | App factory & lifecycle | FastAPI `app`, Redis `ConnectionPool` `lifespan`, scoped `CORSMiddleware` (allowing `Last-Event-ID`), router registration |
| [`backend/api.py`](./backend/api.py) | Backend (API) | HTTP / SSE route handlers | `APIRouter`, `XLEN` backpressure, `202 Accepted` enqueueing, `XREAD BLOCK` → SSE streaming, keepalives, cancel & fallback status endpoints |
| [`worker/main.py`](./worker/main.py) | Worker Pool | Async AI workflow worker | Consumer group (`XREADGROUP`/`XACK`), `TokenBatcher`, cooperative cancellation, `XAUTOCLAIM` crash recovery & DLQ (`python -m worker`) |
| [`frontend/index.html`](./frontend/index.html) | Frontend (Client) | Standalone static browser UI | Zero-build HTML/JS client: `POST /runs` (202), live step progress & token stream, **Disconnect / Reconnect (`Last-Event-ID`)** demo, cancel & fallback status |

### Run Locally

Requires **Docker**, **Python 3.12+**, and [`uv`](https://docs.astral.sh/uv/). Run the following from inside `02_redis_streams_plus_sse/`:

```bash
# Terminal 1: Start Redis
docker run --rm -p 6379:6379 redis:7-alpine

# Terminal 2: Start the stateless FastAPI bridge
uv run uvicorn backend:app --reload --port 8000

# Terminal 3: Start an AI worker (launch multiple instances to scale horizontally)
uv run python -m worker

# Terminal 4 (Optional): Serve the standalone static frontend on port 3000
python3 -m http.server 3000 --directory frontend
```

Then open **`http://localhost:3000`** in your browser to test live runs, disconnect/reconnect via `Last-Event-ID`, and cooperative cancellation—or use the `curl` commands below directly against `http://localhost:8000`.

### Try the Core Capabilities (CLI / `curl`)

**1. Start a workflow and stream live events:**

```bash
RUN_ID=$(curl -s -X POST http://localhost:8000/api/v1/runs \
  -H "Content-Type: application/json" \
  -d '{"prompt":"Explain Redis Streams for LLM workflows"}' | jq -r .run_id)

curl -N "http://localhost:8000/api/v1/runs/${RUN_ID}/events"
```

**2. Test gapless `Last-Event-ID` reconnect (even after restarting FastAPI):**

Copy any `id:` value from the middle of the output above (e.g., `1733840123510-0`) and reconnect—only events strictly newer than that ID are replayed:

```bash
curl -N -H "Last-Event-ID: 1733840123510-0" \
  "http://localhost:8000/api/v1/runs/${RUN_ID}/events"
```

**3. Inspect final status (fallback) or cancel a running job:**

```bash
# Fallback status / result lookup
curl -s "http://localhost:8000/api/v1/runs/${RUN_ID}" | jq

# Cooperative cancellation while a run is active
curl -s -X POST "http://localhost:8000/api/v1/runs/${RUN_ID}/cancel" | jq
```

---

## Architecture & Pattern Breakdown

### System Topology

```mermaid
flowchart LR
    subgraph Client["Frontend (Browser / Client)"]
        UI["UI & State Machine<br/>(REST + fetch-event-source)"]
    end

    subgraph Backend["Stateless Backend (FastAPI Pool)"]
        API["REST API<br/>POST /runs · /cancel"]
        SSE["SSE Bridge<br/>GET /runs/{id}/events"]
    end

    subgraph Redis["Redis (Broker & Event Buffer)"]
        CMD[("Stream: ai:runs:commands<br/>(Work Queue)")]
        EVT[("Stream: ai:runs:events:{run_id}<br/>(Replay Log + TTL)")]
        CTRL[("Key: ai:runs:control:{run_id}<br/>(Cancel / HITL)")]
        DLQ[("Stream: ai:runs:dlq<br/>(Dead Letter Queue)")]
    end

    subgraph Workers["AI Workflow Worker Pool (Consumer Group)"]
        W1["Async Worker 1..N<br/>LLM · Tools · Guardrails<br/>TokenBatcher · XAUTOCLAIM"]
    end

    subgraph Persistence["System of Record"]
        DB[("PostgreSQL<br/>Runs · Checkpoints · Outputs")]
    end

    UI -- "1. POST /runs (HTTP 202)<br/>POST /cancel" --> API
    SSE -- "2. SSE Stream<br/>(id, event, data, :keepalive)" --> UI
    UI -. "Reconnect (Last-Event-ID)" .-> SSE

    API -- "XADD Job" --> CMD
    API -- "SET CANCEL" --> CTRL
    API -- "INSERT Run (QUEUED)" --> DB

    CMD -- "3. XREADGROUP / XACK" --> W1
    CTRL -. "Cancel Check" .-> W1
    W1 -- "4. XADD (State & Token Batches)<br/>+ EXPIRE" --> EVT
    W1 -. "Retry > MAX_RETRIES" .-> DLQ
    W1 -- "Checkpoints & Final Result" --> DB

    EVT -- "5. XREAD BLOCK<br/>(from cursor / Last-Event-ID)" --> SSE
    DB -. "Auth & Fallback GET /runs/{id}" .-> SSE
```

### End-to-End Sequence (Including Reconnect)

```mermaid
sequenceDiagram
    autonumber
    actor Client as Frontend (Client)
    participant API as Stateless Backend (FastAPI)
    participant DB as PostgreSQL (SoR)
    participant Redis as Redis Streams
    participant Worker as AI Worker (Consumer Group)

    Client->>API: POST /api/v1/runs (Prompt)
    API->>DB: INSERT run (status=QUEUED)
    API->>Redis: XADD ai:runs:commands
    API-->>Client: 202 Accepted (run_id, stream_url)

    par Open SSE stream
        Client->>API: GET /api/v1/runs/{id}/events
        API->>DB: Auth & Run Ownership Check
        API->>Redis: XREAD BLOCK 15s ai:runs:events:{id} 0-0
    and Execute job in worker
        Worker->>Redis: XREADGROUP ai:runs:commands >
        Worker->>DB: UPDATE status=RUNNING
        Worker->>Redis: XADD events:{id} (workflow.started)
        Redis-->>API: Entry (ID: 1733...-0)
        API-->>Client: SSE id:1733...-0 / workflow.started
    end

    loop Workflow Steps & LLM Streaming
        Worker->>Redis: GET control:{id} (Cancel Check)
        Worker->>Worker: Batch LLM tokens (TokenBatcher)
        Worker->>Redis: XADD events:{id} (step.started / llm.delta)
        Redis-->>API: New stream entries
        API-->>Client: SSE Frames
    end

    Note over API,Client: No events after 15s -> SSE ": keepalive"

    rect rgba(120, 140, 180, 0.15)
        Note over Client,API: Reconnect (any stateless backend instance)
        Client-xAPI: Connection drop
        Client->>API: GET /events (Last-Event-ID: 1733...-5)
        API->>Redis: XREAD BLOCK events:{id} 1733...-5
        Redis-->>API: Gapless events > 1733...-5
        API-->>Client: SSE Frames
    end

    Worker->>DB: UPDATE status=COMPLETED + Result
    Worker->>Redis: XADD events:{id} (workflow.completed)
    Worker->>Redis: EXPIRE events:{id} 1800s
    Worker->>Redis: XACK ai:runs:commands
    Redis-->>API: Terminal Event
    API-->>Client: SSE workflow.completed & close stream
```

### Component Responsibilities

| Component | State | Core Responsibilities | Scaling Strategy |
| --- | --- | --- | --- |
| **Frontend (Client)** | UI State | Starts runs via REST, consumes SSE frames, renders steps/tokens, handles `Last-Event-ID` reconnects and cancellations. | Static hosting / CDN. |
| **Backend (API & SSE Bridge)** | Stateless | AuthN/AuthZ, validation, backpressure, enqueueing jobs, translating Redis Stream entries into SSE frames. | Horizontal autoscaling (containers/serverless); zero sticky sessions. |
| **AI Worker Pool** | Stateful (per run) | Pulls jobs via consumer group, orchestrates LLM calls/tools/guardrails, batches tokens, writes checkpoints, emits events. | Independent scaling based on queue depth (`XPENDING` / `XLEN`). |
| **Redis** | In-memory (ephemeral) | Command queue, ordered per-run replay buffer, cancellation control key, dead-letter stream. | Managed Redis with strict `MAXLEN` caps and TTLs. |
| **Database (System of Record)** | Persistent | Stores run metadata, ownership, checkpoints, final outputs, and token/cost telemetry. | Relational DB (e.g., PostgreSQL); fallback after Redis TTL expires. |

### Redis Stream Topology

A dedicated event stream per run eliminates Pub/Sub race conditions and keeps reconnects completely stateless:

| Redis Key / Stream | Pattern | Producer | Consumer | Retention / Cleanup |
| --- | --- | --- | --- | --- |
| `ai:runs:commands` | Work Queue (Consumer Group) | Backend (`XADD`) | Worker Pool (`XREADGROUP` + `XACK`) | `MAXLEN ~ 10000` (sliding window) |
| `ai:runs:events:{run_id}` | Per-run replay log | AI Worker (`XADD`) | Any Backend (`XREAD BLOCK`) | `MAXLEN ~ 2000` + `EXPIRE` (e.g., 30 min post-completion) |
| `ai:runs:control:{run_id}` | Control signal (Cancel / HITL) | Backend (`SET` / `XADD`) | Active Worker (checked between steps/tokens) | `EXPIRE` aligned with run |
| `ai:runs:dlq` | Dead Letter Queue | Reclaimer / Worker | Monitoring / Ops | Retained for inspection & replay |

### End-to-End Lifecycle

1. **Enqueue (`HTTP 202 Accepted`)**: `POST /api/v1/runs` validates input, checks queue depth for backpressure, creates a `QUEUED` run record (with an unguessable UUIDv4/ULID), appends the job to `ai:runs:commands`, and immediately returns `run_id` and `stream_url`.
2. **Subscribe (`SSE`)**: The client opens `GET /api/v1/runs/{run_id}/events`. After verifying ownership, the backend starts `XREAD BLOCK 15000` from `0-0` (or `Last-Event-ID`). Events emitted before the client connected are replayed immediately.
3. **Claim**: A worker claims the job via `XREADGROUP`, marks it `RUNNING`, and writes `workflow.started` to `ai:runs:events:{run_id}`.
4. **Execute & Batch**: State transitions (`step.started`, `tool.executed`) are emitted immediately; LLM token deltas are micro-batched (e.g., every 50–80 ms or 6–10 tokens) via `TokenBatcher` to avoid flooding Redis with single-token writes.
5. **Keepalive & Reconnect**: If `XREAD BLOCK` times out after 15 s (e.g., during a slow tool call), the backend emits `: keepalive\n\n` so proxies keep the connection alive. On drop, the client reconnects with `Last-Event-ID` to any backend instance.
6. **Complete & Clean Up**: The worker persists the final result in the database, emits a terminal event (`workflow.completed`, `workflow.failed`, or `workflow.cancelled`), sets `EXPIRE` on the event stream, and calls `XACK`. The SSE bridge sees the terminal event and closes cleanly.

### API & SSE Event Contract

| Endpoint | Purpose |
| --- | --- |
| `POST /api/v1/runs` | Start a new workflow (supports an optional idempotency key header). |
| `GET /api/v1/runs/{run_id}/events` | Resumable SSE stream (`Last-Event-ID`, `X-Accel-Buffering: no`). |
| `GET /api/v1/runs/{run_id}` | Fetch run state and final result from the System of Record (fallback after Redis TTL). |
| `POST /api/v1/runs/{run_id}/cancel` | Set `CANCEL` in `ai:runs:control:{run_id}` for cooperative cancellation. |
| `POST /api/v1/runs/{run_id}/resume` | *(Optional)* Deliver human-in-the-loop input when paused in `WAITING_FOR_INPUT`. |

Using a stable SSE contract decouples UI rendering from internal agent graph refactors:

```text
id: 1733840123456-0
event: workflow.state
data: {"run_id":"01JEX...","step":"research_agent","status":"running","progress":0.4}

id: 1733840123510-0
event: llm.delta
data: {"run_id":"01JEX...","step":"synthesis","delta":"The analysis shows ","index":12}

id: 1733840128900-0
event: workflow.completed
data: {"run_id":"01JEX...","status":"completed","result_url":"/api/v1/runs/01JEX..."}
```

---

## Typical Use Cases

Use **Redis Streams + SSE** whenever an AI run takes longer than a single HTTP request (tens of seconds to several minutes), performs multiple visible steps, and must survive page refreshes, mobile network switches, or backend deploys without introducing a full durable workflow cluster:

- **Multi-Step Web Research & Synthesis Agents:** Agents that plan sub-queries, fetch multiple web/API sources, rank evidence, and stream a structured report while displaying live progress (`step.started` → `llm.delta`) across tab reloads.
- **Structured Document Analysis & Extraction Pipelines:** Uploading contracts, RFPs, or financial filings where a worker runs OCR/chunking, parallel LLM checks, and schema validation over 1–5 minutes while streaming intermediate findings to the browser.
- **SQL / BI & Data-Copilot Workflows:** Multi-step assistants that inspect schemas, draft SQL, run read-only queries, verify results, and stream a narrative explanation—benefiting from cooperative cancellation and independent worker scaling.
- **Mobile & Flaky-Network AI Apps:** Consumer or field-service apps where switching between Wi-Fi and cellular or backgrounding the app drops the SSE socket; `Last-Event-ID` resumes the exact token stream gaplessly on any stateless API pod.
- **Token Streaming Side-Channel for Durable Engines:** Pairing Redis Streams + SSE with [**03 · Durable Execution**](../03_durable_execution/README.md) so Temporal manages multi-day durability while Redis Streams delivers sub-second LLM token deltas to live viewers.

---

## Trade-Offs & Boundaries

### Strengths
- **Stateless API tier**: Zero sticky sessions; backend pods can deploy, autoscale, or crash without killing in-flight workflows.
- **Gapless reconnects**: Native cursor-based replay handles page reloads, flaky networks, and serverless timeouts transparently.
- **Low operational footprint**: Only Redis and your existing database—no heavy workflow cluster required.
- **Independent scaling**: Scale lightweight API/SSE bridges separately from CPU/LLM-bound worker pools.

### Limitations & Trade-Offs
- **Manual durability plumbing**: Crash recovery (`XAUTOCLAIM`), step checkpointing, retries, and DLQ handling must be implemented and maintained in application code.
- **Unidirectional live channel**: SSE is server-to-client only; user interruptions or inputs require separate REST `POST` calls.
- **Short-term replay window**: Event streams live in Redis RAM and must be bounded by `MAXLEN` and TTLs.

### When to Choose Another Pattern
- **Single-step chat / simple RAG (< 30 s)**: Use [**01 · Direct Streaming (BFF)**](../01_direct_streaming/README.md) to avoid broker and worker overhead.
- **Multi-hour/day human approvals or strict saga/compensation guarantees**: Upgrade to [**03 · Durable Execution**](../03_durable_execution/README.md) so the engine handles deterministic replay and durable sleep.
- **Real-time voice (barge-in) or collaborative low-latency sessions**: Use [**04 · Stateful Actors**](../04_stateful_actors/README.md) over WebSockets / WebRTC.
- **Untrusted generated code or browser automation**: Pair this pattern with [**06 · Control Plane + MicroVM Sandbox**](../06_control_plane_plus_sandbox/README.md).

---

## Failure Modes & Recovery

| Failure Mode | Impact Without Mitigation | Mitigation / Recovery Mechanism |
| --- | --- | --- |
| **Client disconnects (network drop / tab reload)** | Lost intermediate steps or tokens | Client reconnects with `Last-Event-ID`; any stateless backend instance replays missed entries from `ai:runs:events:{run_id}`. |
| **SSE opens after worker starts (race condition)** | Early events dropped (classic Pub/Sub failure) | `XREAD` starts at `0-0`, immediately replaying every event written before the client subscribed. |
| **API / SSE backend restarts or crashes** | Active SSE connection breaks | Load balancer routes the client's reconnect to any healthy backend pod; `Last-Event-ID` resumes gaplessly. |
| **Proxy idle timeout / serverless HTTP limit** | Silent stream termination | Backend emits `: keepalive` every 15 s; ahead of hard platform limits, emits `stream.reconnect` for a seamless client reconnect. |
| **AI worker crashes mid-workflow** | Job orphaned; client hangs forever | Unacknowledged entry stays in the PEL; periodic `XAUTOCLAIM` reassigns it (resuming from the last DB checkpoint). Beyond `MAX_RETRIES`, moves to `ai:runs:dlq` and emits `workflow.failed`. |
| **Traffic spike / worker backlog** | Redis memory pressure & unbounded latency | `POST /api/v1/runs` enforces an `XLEN` threshold on `ai:runs:commands` and sheds load early with `429` / `503`. |
| **Redis event stream TTL expires** | Replay stream no longer available | Client falls back to `GET /api/v1/runs/{run_id}` backed by PostgreSQL (System of Record). |

---

## Production Readiness Checklist

- **Use `fetch`-based SSE on the client**: Native browser `EventSource` cannot send custom `Authorization: Bearer` headers. Unless you rely on `HttpOnly` cookies, use a `fetch`-based client (e.g., `@microsoft/fetch-event-source`) with retry backoff and `Last-Event-ID`.
- **Enable HTTP/2 & disable proxy buffering**: HTTP/1.1 caps browsers at 6 concurrent connections per origin; HTTP/2 removes this limit via multiplexing. Always set `X-Accel-Buffering: no` (and disable response buffering on Nginx/Envoy/ALB) so SSE chunks flush immediately.
- **Reclaim crashed jobs & always emit a terminal event**: Unacknowledged jobs remain in Redis's Pending Entries List (PEL). Run periodic `XAUTOCLAIM`; when `times_delivered > MAX_RETRIES`, move the entry to `ai:runs:dlq`, mark the DB record `FAILED`, and emit `workflow.failed` so waiting clients do not hang forever.
- **Handle hard serverless HTTP timeouts gracefully**: If the SSE bridge runs behind a strict request timeout (e.g., 5–15 min), emit a `stream.reconnect` event just before the limit so the client seamlessly reconnects with its `Last-Event-ID`.
- **Checkpoint between expensive steps**: Persist node outputs to PostgreSQL after each completed step so a reclaimed job resumes from the last checkpoint instead of re-paying for earlier LLM/tool calls.
- **Enforce backpressure & strict authorization**: Guard `POST /runs` with an `XLEN` ceiling (`429`/`503`) and verify on every `GET /events` and `POST /cancel` that the authenticated caller owns the `run_id`.
