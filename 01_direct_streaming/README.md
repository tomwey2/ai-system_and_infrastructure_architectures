[← Back to Architecture Catalog](../README.md)

# 01 · Direct Streaming (BFF / API Proxy)

## Overview & Problem Statement

For interactive chat assistants, copilots, and single-step RAG queries, users expect tokens to appear on screen within a fraction of a second. Calling an LLM provider directly from the browser is not viable in production: it exposes API keys, prevents centralized authentication, rate limiting, and guardrails, and makes server-side retrieval or usage metering impossible.

At the same time, introducing a message broker, consumer groups, and a separate worker pool for a 5-second single-step LLM call adds unnecessary latency and operational weight.

The **Direct Streaming (Backend-for-Frontend / API Proxy)** pattern solves this with the smallest possible architectural footprint:
- A single **stateless BFF / API tier** accepts the client's HTTP request, validates authentication and concurrency limits, optionally enriches the prompt with fast retrieval (RAG), and opens an upstream streaming request directly to the LLM provider.
- Incoming tokens are **relayed 1:1 to the client over Server-Sent Events (SSE)** on the very same HTTP connection—delivering minimal **Time-To-First-Token (TTFT)** with zero queueing or intermediate serialization hops.
- The execution lifecycle is **strictly bound to the HTTP connection**: there is no replay buffer or `Last-Event-ID`. If the client disconnects (or clicks *Stop*), the BFF immediately aborts the upstream LLM request so no further tokens are generated or billed.

```mermaid
flowchart LR
    Frontend["Frontend"] -- "POST /chat/stream" --> Backend["Backend (BFF)"]
    Backend -- "SSE Stream" --> Frontend
    Backend -- "POST /chat/completions" --> Provider["External LLM Provider"]
    Provider -- "Token Chunks" --> Backend
```

### Pattern Profile

| Attribute | Value |
| --- | --- |
| **Typical Runtime** | Seconds (typically < 30 s) |
| **Client Protocol** | HTTP `POST` → SSE (`text/event-stream`) |
| **Backend State** | Ephemeral per-request in-flight state (stateless across requests) |
| **Core Infrastructure** | Single API / BFF server + LLM Provider API *(optional fast vector DB / app DB)* |
| **Compatible Control Flows** | Single-step LLM calls, Simple RAG, Lightweight Deterministic Pipelines (DAG) |
| **Best For** | Classic chat assistants, inline writing/coding copilots, low-latency Q&A, simple RAG |

---

## Reference Implementation & Quickstart

The reference implementation in this directory demonstrates the complete BFF streaming pattern—including concurrency admission control (`503` load shedding), optional sub-second RAG context injection, 1:1 token relay, SSE keepalives during silent upstream waits, separate TTFT and hard stream timeouts, immediate upstream stream cancellation on client disconnect, and a pluggable upstream provider (zero-config mock by default, or any OpenAI-compatible HTTP API via `httpx`).

### Code Structure

The repository layout mirrors the system topology by keeping the stateless FastAPI **BFF (`backend/`)** strictly separated from the static browser **client (`frontend/`)**:

| File | Component | Responsibility | Key Mechanisms Shown |
| --- | --- | --- | --- |
| [`backend/__init__.py`](./backend/__init__.py) | Backend (BFF) | App factory & lifecycle | FastAPI `app`, `lifespan` (pooled `httpx.AsyncClient` & provider wiring), scoped `CORSMiddleware`, router registration |
| [`backend/schemas.py`](./backend/schemas.py) | Backend (BFF) | Config & API contracts | Guardrails (`MAX_CONCURRENT_STREAMS`, TTFT/stream timeouts, `CORS_ORIGINS`), `EventType` enum, Pydantic schemas |
| [`backend/provider.py`](./backend/provider.py) | Backend (BFF) | Upstream LLM & RAG adapter | `MockLLMProvider` (with early-abort logging), pooled `OpenAICompatibleProvider` (`httpx.AsyncClient.stream`), fast RAG helper |
| [`backend/api.py`](./backend/api.py) | Backend (BFF) | HTTP / SSE route handlers | `APIRouter` (`/health`, `/api/v1/chat/stream`), admission control (`503`), `POST` → SSE 1:1 relay, keepalive loop, disconnect upstream abort (`aclose`), typed mid-stream errors |
| [`frontend/index.html`](./frontend/index.html) | Frontend (Client) | Standalone static browser UI | Zero-build HTML/JS client using `POST` + `fetch()` `ReadableStream`, `AbortController` (*Stop* button), RAG toggle, live TTFT telemetry |

### Run Locally

Requires **Python 3.12+** and [`uv`](https://docs.astral.sh/uv/) (no Docker or external services needed). Run from inside `01_direct_streaming/`:

```bash
# Terminal 1: Start the FastAPI BFF with the built-in simulated LLM provider (no API key required)
uv run uvicorn backend:app --reload --port 8000

# Terminal 2 (Optional): Serve the standalone static frontend on port 3000
python3 -m http.server 3000 --directory frontend
```

Then open **`http://localhost:3000`** in your browser to interact with live streaming, the RAG toggle, and the **Stop** button (`AbortController`), or test the API directly with `curl` below.

*(In production, the static frontend is served from object storage / CDN or behind the same reverse proxy/Nginx that routes `/api/*` to the FastAPI BFF; locally, `CORSMiddleware` allows `http://localhost:3000`.)*

*(Optional)* Point the same BFF at any live OpenAI-compatible endpoint (OpenAI, LiteLLM, vLLM, Ollama):

```bash
LLM_API_KEY="sk-..." \
LLM_BASE_URL="https://api.openai.com/v1" \
LLM_MODEL="gpt-4o-mini" \
uv run uvicorn backend:app --port 8000
```

### Try the Core Capabilities (CLI / `curl`)

**1. Stream a chat completion directly (1:1 SSE relay):**

```bash
curl -N -X POST http://localhost:8000/api/v1/chat/stream \
  -H "Content-Type: application/json" \
  -d '{"prompt":"Why use direct streaming for chat assistants?"}'
```

**2. Enable single-step RAG context injection before streaming:**

```bash
curl -N -X POST http://localhost:8000/api/v1/chat/stream \
  -H "Content-Type: application/json" \
  -d '{"prompt":"How should proxies be configured for SSE?","include_context":true}'
```

**3. Observe immediate upstream abort on client disconnect (cost protection):**

Cut the client connection after 1 second (or click **Stop** in the browser UI) and inspect the BFF terminal logs—you will see the BFF detect the disconnect and immediately close the upstream generator before the remaining tokens are produced:

```bash
curl -N --max-time 1.0 -X POST http://localhost:8000/api/v1/chat/stream \
  -H "Content-Type: application/json" \
  -d '{"prompt":"Test aborting an in-flight stream on disconnect"}'
```

**4. Test hard stream timeouts, concurrency limits, and health inspection:**

```bash
# Inspect active stream count and configured provider
curl -s http://localhost:8000/health | jq

# Trigger a typed mid-stream timeout error by restarting with a 1-second cap:
STREAM_TIMEOUT_SECONDS=1.0 uv run uvicorn backend:app --port 8000

# Trigger HTTP 503 load shedding by capping concurrent streams to 1 and running two curls in parallel:
MAX_CONCURRENT_STREAMS=1 uv run uvicorn backend:app --port 8000
```

---

## Architecture & Pattern Breakdown

### System Topology

```mermaid
flowchart LR
    subgraph Client["Frontend (Browser / App)"]
        UI["Chat UI<br/>(fetch ReadableStream + AbortController)"]
    end

    subgraph Edge["Reverse Proxy / Load Balancer"]
        RP["Nginx / Envoy / ALB<br/>(HTTP/2 · Buffering Disabled)"]
    end

    subgraph BFF["Stateless BFF / API Proxy Pool (FastAPI)"]
        GW["POST /api/v1/chat/stream<br/>Auth · Admission Control · Timeouts<br/>1:1 SSE Relay · Disconnect Guard"]
    end

    subgraph Upstream["External LLM Provider"]
        LLM["LLM Inference API<br/>(OpenAI / Anthropic / vLLM)<br/>Server-Side API Key"]
    end

    subgraph Optional["Optional Fast Dependencies"]
        VDB[("Vector Store<br/>Sub-second RAG")]
        DB[("App DB / Telemetry<br/>Async Turn & Usage Logs")]
    end

    UI -- "1. POST /chat/stream" --> RP
    RP -- "2. Forward (no buffering)" --> GW
    GW -. "Optional fast RAG" .-> VDB
    GW -- "3. POST /chat/completions<br/>(stream=true, Bearer Key)" --> LLM
    LLM -- "4. Token Chunks" --> GW
    GW -- "5. 1:1 SSE Frames<br/>(:keepalive / llm.delta)" --> RP
    RP -- "6. Flush immediately" --> UI
    UI -. "Abort / Disconnect" .-> GW
    GW -. "7. Async Usage & History" .-> DB
```

### End-to-End Sequence (Normal Flow & Disconnect Abort)

```mermaid
sequenceDiagram
    autonumber
    actor Client as Frontend (Client)
    participant BFF as BFF / API Proxy (FastAPI)
    participant VDB as Vector Store (Optional)
    participant LLM as LLM Provider API

    Client->>BFF: POST /api/v1/chat/stream (prompt, history)
    BFF->>BFF: Auth, validate input & reserve concurrency slot

    opt include_context = true (Single-Step RAG)
        BFF->>VDB: Fast similarity search (< 200 ms)
        VDB-->>BFF: Top-K snippets
        BFF-->>Client: SSE event: context.retrieved
    end

    BFF-->>Client: HTTP 200 OK (text/event-stream) + message.started
    BFF->>LLM: POST /chat/completions (stream=true, server API key)

    Note over BFF,Client: If upstream is silent > 10s -> SSE ": keepalive"

    loop 1:1 Token Relay (within TTFT & 30s hard deadline)
        LLM-->>BFF: Provider token chunk
        BFF-->>Client: SSE event: llm.delta (immediate flush)
    end

    alt Normal Completion
        LLM-->>BFF: Stream EOF ([DONE])
        BFF-->>Client: SSE event: message.completed & close
        BFF->>BFF: Release slot · log/persist turn & TTFT telemetry
    else Client Disconnects (Stop Button / Tab Close / Network Drop)
        rect rgba(200, 90, 90, 0.12)
            Client-xBFF: TCP / HTTP connection closed
            BFF->>BFF: Detect disconnect (is_disconnected / CancelledError)
            BFF-xLLM: Close upstream HTTP stream (aclose)
            Note over BFF,LLM: Upstream generation stops -> no wasted token spend
            BFF->>BFF: Release slot · record partial telemetry
        end
    end
```

### Component Responsibilities

| Component | State | Core Responsibilities | Scaling Strategy |
| --- | --- | --- | --- |
| **Frontend (Client)** | Conversation UI state | Sends `POST` requests with `fetch()`, parses SSE from `ReadableStream`, passes `AbortController` for user cancellation, handles retry UI on dropped connections. | Static hosting / CDN. |
| **Reverse Proxy / LB** | Connection routing | TLS termination, HTTP/2 multiplexing, zero response buffering (`X-Accel-Buffering: no`), upstream timeouts aligned with `STREAM_TIMEOUT_SECONDS`. | Managed ALB / CloudFront / Nginx / Envoy. |
| **BFF / API Proxy** | Ephemeral per-request | AuthN/AuthZ, input validation, secret isolation, bounded concurrency admission control, optional fast RAG, provider normalization, disconnect propagation, usage logging. | Horizontal autoscaling based on active open connections / CPU; no sticky sessions required. |
| **LLM Provider API** | Stateless inference | Executes model prefill and autoregressive token streaming. | Managed provider quotas / multi-region fallback / gateway routing. |
| **Vector Store & App DB *(Optional)*** | Persistent | Fast sub-second document retrieval (RAG) and asynchronous post-stream persistence of conversation history and token/cost metrics. | Independent managed storage. |

### End-to-End Lifecycle

1. **Validate & Admit**: `POST /api/v1/chat/stream` authenticates the caller, validates prompt/history bounds, and checks the instance's `MAX_CONCURRENT_STREAMS` ceiling *before* flushing response headers—shedding excess traffic early with `503 Service Unavailable` and `Retry-After`.
2. **Enrich *(Optional Fast RAG)***: If `include_context` is enabled, the BFF performs a sub-second retrieval lookup, injects the snippets into the system prompt, and emits `context.retrieved` so the UI can show source citations immediately.
3. **Open Upstream Stream**: The BFF opens a streaming HTTP request to the LLM provider using a shared connection pool (`httpx.AsyncClient`), injecting credentials strictly server-side and emitting `message.started`.
4. **1:1 SSE Relay & Keepalive**: Each upstream chunk is translated into an `llm.delta` SSE frame and flushed immediately with zero batching delay. During silent waits (e.g., model prefill / slow TTFT), `: keepalive` comments keep intermediate proxies from dropping the idle connection without cancelling the pending upstream read.
5. **Disconnect & Timeout Guard**: The BFF continuously checks `request.is_disconnected()` alongside both `TTFT_TIMEOUT_SECONDS` and `STREAM_TIMEOUT_SECONDS`. On client disconnect, it aborts the upstream stream via `aclose()`; on timeout or upstream error, it emits a typed `message.error` frame before closing.
6. **Finalize & Meter**: On completion, the BFF emits `message.completed` (including `ttft_ms` and `total_ms`), releases the concurrency slot in `finally`, and persists the completed turn and usage telemetry.

### API & SSE Event Contract

| Endpoint | Purpose |
| --- | --- |
| `POST /api/v1/chat/stream` | Accepts prompt, optional conversation history, and RAG flag; streams normalized SSE frames directly on the response body. |
| `GET /health` | Liveness/readiness probe exposing provider mode and current `active_streams` vs. `max_concurrent_streams`. |

Unlike `02 · Redis Streams + SSE`, this contract intentionally uses **`POST`** (so prompts and multi-turn history fit cleanly in the JSON body alongside custom `Authorization` headers) and **omits SSE `id:` fields** because there is no server-side replay log.

```text
event: message.started
data: {"request_id":"a3f9...","model":"mock-llm","provider":"mock"}

event: context.retrieved
data: {"request_id":"a3f9...","sources":["architecture-notes/direct-streaming.md"],"count":1}

event: llm.delta
data: {"request_id":"a3f9...","index":0,"delta":"Direct "}

event: message.completed
data: {"request_id":"a3f9...","finish_reason":"completed","chunks":48,"ttft_ms":362,"total_ms":3250}
```

If an error occurs *after* HTTP `200 OK` headers have been sent (e.g., upstream timeout or provider drop), the BFF communicates it explicitly via an in-band error event:

```text
event: message.error
data: {"request_id":"a3f9...","code":"stream_timeout","message":"Request exceeded 30.0s streaming limit."}
```

---

## Typical Use Cases

Use **Direct Streaming (BFF)** whenever low Time-To-First-Token (TTFT) and minimal infrastructure matter more than surviving client disconnects or running long background tasks:

- **Interactive Chat Assistants & Support Copilots:** Single-turn or multi-turn chat interfaces (internal knowledge bots, customer-facing helpdesk widgets) where responses complete within 3–25 seconds and users expect immediate token output.
- **Inline Writing, Summarization & Translation Tools:** In-editor "rewrite", "summarize selection", or "explain this clause" actions where cancelling the popup should immediately stop token generation and billing.
- **Fast Single-Step RAG Q&A:** Documentation search or enterprise Q&A backed by a sub-second vector/hybrid retrieval step (< 300 ms) followed directly by one streaming LLM synthesis call.
- **IDE & Code-Completion Sidebars:** Lightweight inline code explanations, SQL query helpers, or commit-message generators that require server-side API key isolation, prompt guardrails, and usage metering without a broker or worker tier.
- **MVPs & Early Prototypes:** The fastest production-safe baseline for shipping an LLM feature—upgrade to Pattern 02 or 03 only once runtimes, multi-step tool chains, or disconnect resilience justify the added infrastructure.

---

## Trade-Offs & Boundaries

### Strengths
- **Minimal Time-To-First-Token (TTFT)**: Single network hop from BFF to LLM provider with zero queue scheduling or broker serialization latency.
- **Lowest operational complexity**: One stateless application tier—no Redis, no Kafka, no worker pool, and no workflow engine to deploy or monitor.
- **Automatic cost protection on abort**: Because the request and generation share one lifecycle, cancelling the client request immediately cancels upstream token generation.
- **Simple mental model & debugging**: End-to-end execution lives in a single request trace (`X-Request-ID`), making latency profiling straightforward.

### Limitations & Trade-Offs
- **No resilience to disconnects**: Page refreshes, mobile network switches, or proxy resets permanently abort the generation; partial output cannot be resumed server-side.
- **Bounded by HTTP & proxy timeouts**: Unsuitable for multi-step agents, deep research, or heavy reasoning chains exceeding ~30–60 seconds.
- **Tight coupling of I/O concurrency to API servers**: Each active LLM response pins an open socket and request coroutine on the BFF instance, requiring explicit admission control and graceful shutdown draining during deploys.
- **No background execution**: Work cannot continue after the user closes the tab (no "fire-and-forget" or asynchronous notifications).

### When to Choose Another Pattern
- **Multi-step agents, runs > 30 s, or reconnectable streams**: Upgrade to [**02 · Redis Streams + SSE**](../02_redis_streams_plus_sse/README.md) to decouple execution from HTTP connections and gain gapless `Last-Event-ID` replay.
- **Long-lived workflows with Human-in-the-Loop approvals or strict durability**: Use [**03 · Durable Execution**](../03_durable_execution/README.md).
- **Bidirectional sub-second voice (barge-in) or real-time collaboration**: Use [**04 · Stateful Actors**](../04_stateful_actors/README.md) over WebSockets / WebRTC.
- **Untrusted code execution, shell access, or browser automation**: Pair your orchestration layer with [**06 · Control Plane + MicroVM Sandbox**](../06_control_plane_plus_sandbox/README.md).

---

## Failure Modes & Recovery

| Failure Mode | Impact Without Mitigation | Mitigation / Recovery Mechanism |
| --- | --- | --- |
| **Client disconnects mid-stream (Stop / tab close / mobile drop)** | BFF keeps reading upstream LLM stream and pays for unread tokens | Continuously detect disconnects (`request.is_disconnected()` / `CancelledError`) and immediately call `upstream.aclose()` to tear down the upstream HTTP stream. |
| **Upstream provider stalls before first token (slow TTFT)** | Worker slots pinned indefinitely; clients hang on empty UI | Enforce a strict `TTFT_TIMEOUT_SECONDS` deadline and emit `: keepalive` comments during valid waits without cancelling the pending read. |
| **Generation exceeds gateway / proxy timeout (> 30–60 s)** | Reverse proxy silently severs the stream mid-sentence | Enforce a hard `STREAM_TIMEOUT_SECONDS` ceiling with a clean `message.error` event; migrate longer workloads to Pattern 02. |
| **Upstream provider errors mid-stream (5xx / rate limit / reset)** | Client receives truncated text because HTTP `200 OK` was already sent | Catch `UpstreamProviderError` inside the generator and emit a typed `event: message.error` frame so the UI renders a clear retry state. |
| **Reverse proxy or CDN buffers SSE chunks** | Tokens arrive all at once at the end, destroying perceived latency | Send `X-Accel-Buffering: no` and `Cache-Control: no-cache, no-transform`; disable response buffering on Nginx/Envoy/ALB/CloudFront. |
| **Traffic burst or slow upstream saturates BFF capacity** | Event loop congestion, memory spikes, cascading timeouts | Enforce `MAX_CONCURRENT_STREAMS` per instance before opening streams and shed excess load early with `503 Service Unavailable` + `Retry-After`. |
| **Rolling deployment / pod termination during active streams** | In-flight user responses cut off mid-sentence | Configure graceful shutdown drain (`--timeout-graceful-shutdown 35`) so pods stop taking new traffic while finishing <30 s streams. |

---

## Production Readiness Checklist

- **Always propagate client cancellation upstream**: Bind the frontend *Stop* button to an `AbortController`, detect disconnects on the BFF, and verify in integration tests that closing the client connection immediately terminates the upstream provider request.
- **Use `POST` + `fetch()` streaming on the client**: Native browser `EventSource` only supports `GET` and cannot attach `Authorization: Bearer` headers or large prompt/history JSON bodies. Consume the SSE stream via `fetch()` + `response.body.getReader()` (or `@microsoft/fetch-event-source`).
- **Handle mid-stream errors explicitly in the event contract**: Once FastAPI begins streaming `StreamingResponse`, the HTTP status code is locked at `200 OK`. Always define a typed `message.error` event so clients distinguish clean completion (`message.completed`) from truncated failures.
- **Enforce both TTFT and total-stream timeouts + bounded concurrency**: Protect every instance with a `MAX_CONCURRENT_STREAMS` ceiling (`503` load shedding) and separate deadlines for first-token latency vs. total generation duration.
- **Reuse a pooled `httpx.AsyncClient` and disable proxy buffering**: Initialize one connection-pooled async HTTP client in application lifespan to avoid per-request TLS handshake overhead, enable HTTP/2 on your ingress, and set `X-Accel-Buffering: no`.
- **Drain gracefully on deploys & persist turns asynchronously**: Configure `uvicorn --timeout-graceful-shutdown 35` (exceeding `STREAM_TIMEOUT_SECONDS`) so rolling updates finish active streams cleanly, and write completed turns and token usage to your database asynchronously without blocking the final SSE frame.
