## Redis Streams plus SSE
This architecture pattern implements a **Event-Driven Asynchronous Request-Reply Architecture**. 
The backend functions as a stateless interface and protocol translator, while Redis Streams serve as both a scalable work queue and a fault-tolerant replay buffer for Server-Sent Events (SSE).

Since Redis is primarily designed as a high-speed transport mechanism and short-term buffer, the overall system also requires a persistent storage layer (e.g., PostgreSQL) to act as the system of record for final results, checkpoints, cost tracking, and audit logs.

## Component Overview and Responsibilities

| Component	| Status | Core Responsibilities| Scaling & Operations |
|---|---|---|---|
| Frontend (Client) |	UI State | Initiates workflows via REST, consumes SSE streams, renders intermediate steps/token deltas, and manages reconnections (using Last-Event-ID) as well as terminations. | Static hosting / CDN; client-side state machine. |
| Backend (API & SSE Bridge) | Stateless | Authentication, authorization, input validation, rate limiting, job creation, translation of Redis stream entries into SSE frames. | Horizontally scalable as needed (containers/serverless); no sticky sessions required. |
| AI Workflow (Worker) | Stateful (per run)	| Consumes jobs via a consumer group, orchestrates LLM calls, tools, and guardrails, writes checkpoints, and emits status and output events. | Independent worker scaling based on queue depth (pending messages). |
| Redis (Broker & Event Buffer) |	In-memory (ephemeral) |	Decoupling via command streams, ordered event delivery per run (including replay capability), and a signal channel for cancellations. | Managed Redis / cluster with strict TTLs and MAXLEN limits. |
| Database (System of Record) |	Persistent | Stores job metadata, final outputs, workflow checkpoints (e.g., for resumption), and token/cost telemetry. | Relational DB (e.g., PostgreSQL); serves as a fallback after the Redis TTL has expired. |

## Redis Stream Topology
The most critical architectural decision for a stateless backend using SSE concerns the return channel from the AI ​​workflow to the frontend. Redis Pub/Sub should not be used for this purpose: if the frontend briefly loses its connection or opens the SSE stream only milliseconds after a job has started (a race condition), any Pub/Sub messages will be lost irretrievably.

Instead, using a dedicated event stream for each execution solves the problem elegantly while keeping the backend entirely stateless:


| Redis Key / Stream	| Pattern |	Producer |	Consumer |	Retention / Cleanup |
|---|---|---|---|---|
|ai:runs:commands	| Work Queue (Consumer Group)	| Backend (XADD) |	AI-Worker-Pool (XREADGROUP + XACK) |	MAXLEN ~ 10000 (sliding window) |
| ai:runs:events:{run_id} |	Dedicated event log per job |	AI-Worker (XADD) | Any backend instance (XREAD BLOCK) | MAXLEN ~ 2000 + EXPIRE (e.g. 30 min. after completion) |
| ai:runs:control:{run_id} | Control channel (Cancel / HITL) |	Backend (SET / XADD) | Active AI worker (polling/checking between steps) |	EXPIRE analog zum Run |
| ai:runs:dlq	| Dead Letter Queue |	Watchdog / Worker	| Monitoring / Ops-Prozess | Longer-term storage for error analysis |

Why this works in a stateless manner: If an SSE connection is interrupted (e.g., due to a network change or a container restart), the frontend reconnects—potentially to any available backend instance—by including the `Last-Event-ID` HTTP header. Since the SSE event ID is identical to the Redis Stream ID (e.g., `1733840123456-0`), the new backend instance can resume reading seamlessly from that exact position.

## End-to-End Data Flow and Interfaces

### Workflow
#### 1. Start workflow (REST)
HTTP 202 Accepted - immediate, non-blocking response.The frontend sends POST /api/v1/runs with prompt, parameters and auth token. The backend validates the input, creates a data record in the DB (status = QUEUED, unguessable run_id as UUIDv4/ULID), writes the order via XADD to ai:runs:commands and immediately responds with 202 Accepted, run_id and stream_url.

#### 2. Establishing an SSE connection
Authentication must be verified before accessing the stream. The frontend opens the stream via a GET request to `/api/v1/runs/{run_id}/events`. The backend verifies that the authenticated user is the owner of the `run_id` and initiates a blocking read loop (`XREAD BLOCK 15000 STREAMS ai:runs:events:{run_id} 0-0`). Any events that the worker may have written prior to the SSE connection are delivered immediately.

#### 3. Job acquisition by an AI worker
Load balancing via a consumer group. An available worker retrieves the task using the command `XREADGROUP GROUP ai_workers worker_1 COUNT 1 BLOCK 5000 STREAMS ai:runs:commands >`. It then sets the database status to `RUNNING` and emits the initial status event (`workflow.started`) to `ai:runs:events:{run_id}`.

#### 4. Workflow Execution and Event Streaming
Token batching within the worker prevents Redis overload. The worker traverses the nodes of the AI ​​workflow (retrieval, tool calls, LLM generation, guardrails). State transitions (e.g., `step.started`, `tool.executed`) are emitted immediately; LLM token deltas are briefly buffered in the worker (e.g., for 50 ms or 5–10 tokens) and written in batches via `XADD`. The backend then forwards each entry to the frontend as an SSE (Server-Sent Events) frame.

#### 5. Heartbeat and Reconnect Handling
Protection against proxy and browser timeouts. If `XREAD BLOCK` does not return any new entries within 15 seconds (e.g., during a long-running tool call), the backend sends an SSE comment (`: keepalive\n\n`) to keep the TCP connection open. In the event of a connection loss, the frontend transmits the last received Redis ID as the `Last-Event-ID` upon reconnection.

#### 6. Completion, Persistence, and Cleanup
After the final step, the worker persists the ultimate result and token metrics in the database, writes the terminal event (workflow.completed or workflow.failed) to ai:runs:events:{run_id}, sets an EXPIRE (e.g., 1800 seconds) on the event stream, and acknowledges the original task using XACK in ai:runs:commands. The backend detects the terminal event and cleanly closes the SSE connection.

### REST Endpoints (Backend)
`POST /api/v1/runs` – Starts a new AI workflow. Optionally supports an idempotency key header to prevent duplicate clicks/retries.

`GET /api/v1/runs/{run_id}/events` – SSE stream (Content-Type: text/event-stream, Cache-Control: no-cache, X-Accel-Buffering: no).

`GET /api/v1/runs/{run_id}` – Returns the current state and final result directly from the database (serves as a fallback for page reloads after the Redis TTL has expired).

`POST /api/v1/runs/{run_id}/cancel` – Sets the cancellation flag in `ai:runs:control:{run_id}`; the worker checks this flag between workflow steps and during LLM streaming.

`POST /api/v1/runs/{run_id}/resume` – (Optional, for "human-in-the-loop" scenarios) Submits user approvals or responses to queries when the workflow is paused in the `WAITING_FOR_INPUT` state.

### SSE Event Contract
Using a consistent event schema decouples the UI representation from internal changes within the AI ​​workflow. The Redis stream ID is used directly as the SSE `id`:

```
id: 1733840123456-0
event: workflow.state
data: {"run_id":"01JEX...","step":"research_agent","status":"running","progress":0.4}

id: 1733840123510-0
event: llm.delta
data: {"run_id":"01JEX...","step":"synthesis","delta":"Die Analyse zeigt ","index":12}

id: 1733840128900-0
event: workflow.completed
data: {"run_id":"01JEX...","status":"completed","result_url":"/api/v1/runs/01JEX..."}
```

## Production Readiness: Resilience, Scaling, and Common Pitfalls

### Choosing an SSE client (fetch instead of the native EventSource)
The native browser API `EventSource` does not support custom HTTP headers (such as `Authorization: Bearer ...`). Unless `HttpOnly` session cookies are used, it is recommended to employ a `fetch`-based SSE client in the frontend (e.g., `@microsoft/fetch-event-source`), which properly handles authentication headers, retry backoff, and the `Last-Event-ID`.

### HTTP/2 and Proxy Configuration
With HTTP/1.1, browsers limit parallel connections to 6 per domain—otherwise, multiple open tabs would block one another. HTTP/2 eliminates this limit through multiplexing. On reverse proxies (Nginx, Envoy, cloud load balancers), response buffering must be explicitly disabled (using `X-Accel-Buffering: no`); otherwise, SSE chunks may be delayed or fail to arrive altogether.

### Worker crashes and Dead Letter Queue (DLQ)
If an AI worker crashes during processing, the message remains in the consumer group’s Pending Entries List (PEL) without an XACK. A periodic reclaimer task uses XAUTOCLAIM to reassign orphaned jobs after an idle timeout. If the delivery count exceeds a specified limit (e.g., 3 attempts), the reclaimer moves the job to `ai:runs:dlq`, marks it as `FAILED` in the database, and—crucially—writes a `workflow.failed` event to the event stream; otherwise, the frontend would wait until a timeout occurs.

### Serverless timeouts in an SSE backend
If the stateless backend runs on a platform with a hard HTTP request timeout (e.g., 5 or 15 minutes), it will perform a controlled termination of the SSE stream shortly before the timeout occurs by sending a `stream.reconnect` event. The client then immediately establishes a new connection using the last event ID—a process that remains invisible to the user.

### Checkpointing for long-running AI workflows
Since LLM calls are expensive and slow, the workflow should persist its state to the database after each completed step (node). If a worker has to resume a job—for instance, following a crash—it can use `XAUTOCLAIM` to take over the task, starting from the last checkpoint rather than from scratch.

### Backpressure and cost control
Before the backend enqueues a new task using XADD, it can check the current queue length for `ai:runs:commands` via XLEN; in the event of an overload, it can respond proactively with a "429 Too Many Requests" or "503 Service Unavailable" status.

## Software Architecture

The two Mermaid diagrams below illustrate the architecture from two perspectives: the system topology (components, Redis keys, and data flows) and the chronological sequence of operations, including token batching, heartbeats, and reconnection via the last event ID.

### System and Component Architecture

```mermaid
flowchart LR
    subgraph Client["Frontend (Browser / Client)"]
        UI["UI & State Machine<br/>(REST + fetch-event-source)"]
    end

    subgraph Backend["Stateless Backend (FastAPI Pool)"]
        API["REST API<br/>POST /runs · /cancel"]
        SSE["SSE Bridge<br/>GET /runs/{id}/events"]
    end

    subgraph Redis["Redis (Broker & Event-Buffer)"]
        CMD[("Stream: ai:runs:commands<br/>(Work Queue)")]
        EVT[("Stream: ai:runs:events:{run_id}<br/>(Replay-Log + TTL)")]
        CTRL[("Key: ai:runs:control:{run_id}<br/>(Cancel / HITL)")]
        DLQ[("Stream: ai:runs:dlq<br/>(Dead Letter Queue)")]
    end

    subgraph Workers["AI-Workflow Worker Pool (Consumer Group)"]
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
    CTRL -. "Cancel-Check" .-> W1
    W1 -- "4. XADD (State & Token-Batches)<br/>+ EXPIRE" --> EVT
    W1 -. "Retry > MAX_RETRIES" .-> DLQ
    W1 -- "Checkpoints & Final Result" --> DB

    EVT -- "5. XREAD BLOCK<br/>(ab cursor / Last-Event-ID)" --> SSE
    DB -. "Auth & Fallback GET /runs/{id}" .-> SSE
```

### End-to-end sequence diagram (including reconnect) 

```mermaid
sequenceDiagram
    autonumber
    actor Client as Frontend (Client)
    participant API as Stateless Backend (FastAPI)
    participant DB as PostgreSQL (SoR)
    participant Redis as Redis Streams
    participant Worker as AI-Worker (Consumer Group)
    The backend functions as a stateless interface and protocol translator, while Redis Streams serve as both a scalable work queue and a fault-tolerant replay buffer for Server-Sent Events (SSE).
    
    Since Redis is primarily designed as a high-speed transport mechanism and short-term buffer, the overall system also requires a persistent storage layer (e.g., PostgreSQL) to act as the system of record for final results, checkpoints, cost tracking, and audit logs.
    
    ## Component Overview and Responsibilities
    
    | Component	| Status | Core Responsibilities| Scaling & Operations |
    |---|---|---|---|
    | Frontend (Client) |	UI State | Initiates workflows via REST, consumes SSE streams, renders intermediate steps/token deltas, and manages reconnections (using Last-Event-ID) as well as terminations. | Static hosting / CDN; client-side state machine. |
    | Backend (API & SSE Bridge) | Stateless | Authentication, authorization, input validation, rate limiting, job creation, translation of Redis stream entries into SSE frames. | Horizontally scalable as needed (containers/serverless); no sticky sessions required. |
    | AI Workflow (Worker) | Stateful (per run)	| Consumes jobs via a consumer group, orchestrates LLM calls, tools, and guardrails, writes checkpoints, and emits status and output events. | Independent worker scaling based on queue depth (pending messages). |
    | Redis (Broker & Event Buffer) |	In-memory (ephemeral) |	Decoupling via command streams, ordered event delivery per run (including replay capability), and a signal channel for cancellations. | Managed Redis / cluster with strict TTLs and MAXLEN limits. |
    | Database (System of Record) |	Persistent | Stores job metadata, final outputs, workflow checkpoints (e.g., for resumption), and token/cost telemetry. | Relational DB (e.g., PostgreSQL); serves as a fallback after the Redis TTL has expired. |
    
    ## Redis Stream Topology
    The most critical architectural decision for a stateless backend using SSE concerns the return channel from the AI ​​workflow to the frontend. Redis Pub/Sub should not be used for this purpose: if the frontend briefly loses its connection or opens the SSE stream only milliseconds after a job has started (a race condition), any Pub/Sub messages will be lost irretrievably.
    
    Instead, using a dedicated event stream for each execution solves the problem elegantly while keeping the backend entirely stateless:
    
    
    | Redis Key / Stream	| Pattern |	Producer |	Consumer |	Retention / Cleanup |
    |---|---|---|---|---|
    |ai:runs:commands	| Work Queue (Consumer Group)	| Backend (XADD) |	AI-Worker-Pool (XREADGROUP + XACK) |	MAXLEN ~ 10000 (sliding window) |
    | ai:runs:events:{run_id} |	Dedicated event log per job |	AI-Worker (XADD) | Any backend instance (XREAD BLOCK) | MAXLEN ~ 2000 + EXPIRE (e.g. 30 min. after completion) |
    | ai:runs:control:{run_id} | Control channel (Cancel / HITL) |	Backend (SET / XADD) | Active AI worker (polling/checking between steps) |	EXPIRE analog zum Run |
    | ai:runs:dlq	| Dead Letter Queue |	Watchdog / Worker	| Monitoring / Ops-Prozess | Longer-term storage for error analysis |
    
    Why this works in a stateless manner: If an SSE connection is interrupted (e.g., due to a network change or a container restart), the frontend reconnects—potentially to any available backend instance—by including the `Last-Event-ID` HTTP header. Since the SSE event ID is identical to the Redis Stream ID (e.g., `1733840123456-0`), the new backend instance can resume reading seamlessly from that exact position.
    
    ## End-to-End Data Flow and Interfaces
    
    ### Workflow
    #### 1. Start workflow (REST)
    HTTP 202 Accepted - immediate, non-blocking response.The frontend sends POST /api/v1/runs with prompt, parameters and auth token. The backend validates the input, creates a data record in the DB (status = QUEUED, unguessable run_id as UUIDv4/ULID), writes the order via XADD to ai:runs:commands and immediately responds with 202 Accepted, run_id and stream_url.
    
    #### 2. Establishing an SSE connection
    Authentication must be verified before accessing the stream. The frontend opens the stream via a GET request to `/api/v1/runs/{run_id}/events`. The backend verifies that the authenticated user is the owner of the `run_id` and initiates a blocking read loop (`XREAD BLOCK 15000 STREAMS ai:runs:events:{run_id} 0-0`). Any events that the worker may have written prior to the SSE connection are delivered immediately.
    
    #### 3. Job acquisition by an AI worker
    Load balancing via a consumer group. An available worker retrieves the task using the command `XREADGROUP GROUP ai_workers worker_1 COUNT 1 BLOCK 5000 STREAMS ai:runs:commands >`. It then sets the database status to `RUNNING` and emits the initial status event (`workflow.started`) to `ai:runs:events:{run_id}`.
    
    #### 4. Workflow Execution and Event Streaming
    Token batching within the worker prevents Redis overload. The worker traverses the nodes of the AI ​​workflow (retrieval, tool calls, LLM generation, guardrails). State transitions (e.g., `step.started`, `tool.executed`) are emitted immediately; LLM token deltas are briefly buffered in the worker (e.g., for 50 ms or 5–10 tokens) and written in batches via `XADD`. The backend then forwards each entry to the frontend as an SSE (Server-Sent Events) frame.
    
    #### 5. Heartbeat and Reconnect Handling
    Protection against proxy and browser timeouts. If `XREAD BLOCK` does not return any new entries within 15 seconds (e.g., during a long-running tool call), the backend sends an SSE comment (`: keepalive\n\n`) to keep the TCP connection open. In the event of a connection loss, the frontend transmits the last received Redis ID as the `Last-Event-ID` upon reconnection.
    
    #### 6. Completion, Persistence, and Cleanup
    After the final step, the worker persists the ultimate result and token metrics in the database, writes the terminal event (workflow.completed or workflow.failed) to ai:runs:events:{run_id}, sets an EXPIRE (e.g., 1800 seconds) on the event stream, and acknowledges the original task using XACK in ai:runs:commands. The backend detects the terminal event and cleanly closes the SSE connection.
    
    ### REST Endpoints (Backend)
    `POST /api/v1/runs` – Starts a new AI workflow. Optionally supports an idempotency key header to prevent duplicate clicks/retries.
    
    `GET /api/v1/runs/{run_id}/events` – SSE stream (Content-Type: text/event-stream, Cache-Control: no-cache, X-Accel-Buffering: no).
    
    `GET /api/v1/runs/{run_id}` – Returns the current state and final result directly from the database (serves as a fallback for page reloads after the Redis TTL has expired).
    
    `POST /api/v1/runs/{run_id}/cancel` – Sets the cancellation flag in `ai:runs:control:{run_id}`; the worker checks this flag between workflow steps and during LLM streaming.
    
    `POST /api/v1/runs/{run_id}/resume` – (Optional, for "human-in-the-loop" scenarios) Submits user approvals or responses to queries when the workflow is paused in the `WAITING_FOR_INPUT` state.
    
    ### SSE Event Contract
    Using a consistent event schema decouples the UI representation from internal changes within the AI ​​workflow. The Redis stream ID is used directly as the SSE `id`:
    
    ```
    id: 1733840123456-0
    event: workflow.state
    data: {"run_id":"01JEX...","step":"research_agent","status":"running","progress":0.4}
    
    id: 1733840123510-0
    event: llm.delta
    data: {"run_id":"01JEX...","step":"synthesis","delta":"Die Analyse zeigt ","index":12}
    
    id: 1733840128900-0
    event: workflow.completed
    data: {"run_id":"01JEX...","status":"completed","result_url":"/api/v1/runs/01JEX..."}
    ```
    
    ## Production Readiness: Resilience, Scaling, and Common Pitfalls
    
    ### Choosing an SSE client (fetch instead of the native EventSource)
    The native browser API `EventSource` does not support custom HTTP headers (such as `Authorization: Bearer ...`). Unless `HttpOnly` session cookies are used, it is recommended to employ a `fetch`-based SSE client in the frontend (e.g., `@microsoft/fetch-event-source`), which properly handles authentication headers, retry backoff, and the `Last-Event-ID`.
    
    ### HTTP/2 and Proxy Configuration
    With HTTP/1.1, browsers limit parallel connections to 6 per domain—otherwise, multiple open tabs would block one another. HTTP/2 eliminates this limit through multiplexing. On reverse proxies (Nginx, Envoy, cloud load balancers), response buffering must be explicitly disabled (using `X-Accel-Buffering: no`); otherwise, SSE chunks may be delayed or fail to arrive altogether.
    
    ### Worker crashes and Dead Letter Queue (DLQ)
    If an AI worker crashes during processing, the message remains in the consumer group’s Pending Entries List (PEL) without an XACK. A periodic reclaimer task uses XAUTOCLAIM to reassign orphaned jobs after an idle timeout. If the delivery count exceeds a specified limit (e.g., 3 attempts), the reclaimer moves the job to `ai:runs:dlq`, marks it as `FAILED` in the database, and—crucially—writes a `workflow.failed` event to the event stream; otherwise, the frontend would wait until a timeout occurs.
    
    ### Serverless timeouts in an SSE backend
    If the stateless backend runs on a platform with a hard HTTP request timeout (e.g., 5 or 15 minutes), it will perform a controlled termination of the SSE stream shortly before the timeout occurs by sending a `stream.reconnect` event. The client then immediately establishes a new connection using the last event ID—a process that remains invisible to the user.
    
    ### Checkpointing for long-running AI workflows
    Since LLM calls are expensive and slow, the workflow should persist its state to the database after each completed step (node). If a worker has to resume a job—for instance, following a crash—it can use `XAUTOCLAIM` to take over the task, starting from the last checkpoint rather than from scratch.
    
    ### Backpressure and cost control
    Before the backend enqueues a new task using XADD, it can check the current queue length for `ai:runs:commands` via XLEN; in the event of an overload, it can respond proactively with a "429 Too Many Requests" or "503 Service Unavailable" status.
    
    ## Software Architecture
    
    The two Mermaid diagrams below illustrate the architecture from two perspectives: the system topology (components, Redis keys, and data flows) and the chronological sequence of operations, including token batching, heartbeats, and reconnection via the last event ID.
    
    ### System and Component Architecture
    
    ```mermaid
    flowchart LR
        subgraph Client["Frontend (Browser / Client)"]
            UI["UI & State Machine<br/>(REST + fetch-event-source)"]
        end
    
        subgraph Backend["Stateless Backend (FastAPI Pool)"]
            API["REST API<br/>POST /runs · /cancel"]
            SSE["SSE Bridge<br/>GET /runs/{id}/events"]
        end
    
        subgraph Redis["Redis (Broker & Event-Buffer)"]
            CMD[("Stream: ai:runs:commands<br/>(Work Queue)")]
            EVT[("Stream: ai:runs:events:{run_id}<br/>(Replay-Log + TTL)")]
            CTRL[("Key: ai:runs:control:{run_id}<br/>(Cancel / HITL)")]
            DLQ[("Stream: ai:runs:dlq<br/>(Dead Letter Queue)")]
        end
    
        subgraph Workers["AI-Workflow Worker Pool (Consumer Group)"]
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
        CTRL -. "Cancel-Check" .-> W1
        W1 -- "4. XADD (State & Token-Batches)<br/>+ EXPIRE" --> EVT
        W1 -. "Retry > MAX_RETRIES" .-> DLQ
        W1 -- "Checkpoints & Final Result" --> DB
    
        EVT -- "5. XREAD BLOCK<br/>(ab cursor / Last-Event-ID)" --> SSE
        DB -. "Auth & Fallback GET /runs/{id}" .-> SSE
    ```
    
    ### End-to-end sequence diagram (including reconnect) 
    
    ```mermaid
    sequenceDiagram
        autonumber
        actor Client as Frontend (Client)
        participant API as Stateless Backend (FastAPI)
        participant DB as PostgreSQL (SoR)
        participant Redis as Redis Streams
        participant Worker as AI-Worker (Consumer Group)
    
        Client->>API: POST /api/v1/runs (Prompt)
        API->>DB: INSERT run (status=QUEUED)
        API->>Redis: XADD ai:runs:commands
        API-->>Client: 202 Accepted (run_id, stream_url)
    
        par SSE-Stream öffnen
            Client->>API: GET /api/v1/runs/{id}/events
            API->>DB: Auth- & Run-Check
            API->>Redis: XREAD BLOCK 15s ai:runs:events:{id} 0-0
        and Job-Ausführung im Worker
            Worker->>Redis: XREADGROUP ai:runs:commands >
            Worker->>DB: UPDATE status=RUNNING
            Worker->>Redis: XADD events:{id} (workflow.started)
            Redis-->>API: Eintrag (ID: 1733...-0)
            API-->>Client: SSE id:1733...-0 / workflow.started
        end
    
        loop Workflow-Schritte & LLM-Streaming
            Worker->>Redis: GET control:{id} (Cancel-Check)
            Worker->>Worker: LLM-Tokens bündeln (TokenBatcher)
            Worker->>Redis: XADD events:{id} (step.started / llm.delta)
            Redis-->>API: Neue Stream-Einträge
            API-->>Client: SSE Frames
        end
    
        Note over API,Client: Keine Events nach 15s -> SSE ": keepalive"
    
        rect rgba(120, 140, 180, 0.15)
            Note over Client,API: Reconnect (beliebige Stateless Backend-Instanz)
            Client-xAPI: Verbindungsabbruch
            Client->>API: GET /events (Last-Event-ID: 1733...-5)
            API->>Redis: XREAD BLOCK events:{id} 1733...-5
            Redis-->>API: Lückenlose Events > 1733...-5
            API-->>Client: SSE Frames
        end
    
        Worker->>DB: UPDATE status=COMPLETED + Ergebnis
        Worker->>Redis: XADD events:{id} (workflow.completed)
        Worker->>Redis: EXPIRE events:{id} 1800s
        Worker->>Redis: XACK ai:runs:commands
        Redis-->>API: Terminales Event
        API-->>Client: SSE workflow.completed & Stream schließen
    ```
    
    ## Getting Started
    
    1. Start Redis and launch processes (in two terminals):
    
    ```bash
    docker run --rm -p 6379:6379 redis:7-alpine
    
    # Terminal 1: FastAPI Bridge
    uv run uvicorn api:app --reload --port 8000
    
    # Terminal 2: AI-Worker (für Parallelität beliebig oft startbar)
    uv run python worker.py
    ```
    
    2. Start workflow and live stream:
    
    ```bash
    RUN_ID=$(curl -s -X POST http://localhost:8000/api/v1/runs \
      -H "Content-Type: application/json" \
      -d '{"prompt":"Erkläre Redis Streams für LLM-Workflows"}' | jq -r .run_id)
    
    curl -N "http://localhost:8000/api/v1/runs/${RUN_ID}/events"
    ```
    
    3. Testing "Last Event ID" reconnection:
    Copy any `id:` value from the middle of the previous output (e.g., `1733840123510-0`) and call the endpoint again—even when connecting to a freshly restarted FastAPI instance, only the subsequent events will be delivered:
    
    ```
    curl -N -H "Last-Event-ID: 1733840123510-0" \
      "http://localhost:8000/api/v1/runs/${RUN_ID}/events"
    ```

    Client->>API: POST /api/v1/runs (Prompt)
    API->>DB: INSERT run (status=QUEUED)
    API->>Redis: XADD ai:runs:commands
    API-->>Client: 202 Accepted (run_id, stream_url)

    par SSE-Stream öffnen
        Client->>API: GET /api/v1/runs/{id}/events
        API->>DB: Auth- & Run-Check
        API->>Redis: XREAD BLOCK 15s ai:runs:events:{id} 0-0
    and Job-Ausführung im Worker
        Worker->>Redis: XREADGROUP ai:runs:commands >
        Worker->>DB: UPDATE status=RUNNING
        Worker->>Redis: XADD events:{id} (workflow.started)
        Redis-->>API: Eintrag (ID: 1733...-0)
        API-->>Client: SSE id:1733...-0 / workflow.started
    end

    loop Workflow-Schritte & LLM-Streaming
        Worker->>Redis: GET control:{id} (Cancel-Check)
        Worker->>Worker: LLM-Tokens bündeln (TokenBatcher)
        Worker->>Redis: XADD events:{id} (step.started / llm.delta)
        Redis-->>API: Neue Stream-Einträge
        API-->>Client: SSE Frames
    end

    Note over API,Client: Keine Events nach 15s -> SSE ": keepalive"

    rect rgba(120, 140, 180, 0.15)
        Note over Client,API: Reconnect (beliebige Stateless Backend-Instanz)
        Client-xAPI: Verbindungsabbruch
        Client->>API: GET /events (Last-Event-ID: 1733...-5)
        API->>Redis: XREAD BLOCK events:{id} 1733...-5
        Redis-->>API: Lückenlose Events > 1733...-5
        API-->>Client: SSE Frames
    end

    Worker->>DB: UPDATE status=COMPLETED + Ergebnis
    Worker->>Redis: XADD events:{id} (workflow.completed)
    Worker->>Redis: EXPIRE events:{id} 1800s
    Worker->>Redis: XACK ai:runs:commands
    Redis-->>API: Terminales Event
    API-->>Client: SSE workflow.completed & Stream schließen
```

## Getting Started

1. Start Redis and launch processes (in two terminals):

```bash
docker run --rm -p 6379:6379 redis:7-alpine

# Terminal 1: FastAPI Bridge
uv run uvicorn api:app --reload --port 8000

# Terminal 2: AI-Worker (für Parallelität beliebig oft startbar)
uv run python worker.py
```

2. Start workflow and live stream:

```bash
RUN_ID=$(curl -s -X POST http://localhost:8000/api/v1/runs \
  -H "Content-Type: application/json" \
  -d '{"prompt":"Erkläre Redis Streams für LLM-Workflows"}' | jq -r .run_id)

curl -N "http://localhost:8000/api/v1/runs/${RUN_ID}/events"
```

3. Testing "Last Event ID" reconnection:
Copy any `id:` value from the middle of the previous output (e.g., `1733840123510-0`) and call the endpoint again—even when connecting to a freshly restarted FastAPI instance, only the subsequent events will be delivered:

```
curl -N -H "Last-Event-ID: 1733840123510-0" \
  "http://localhost:8000/api/v1/runs/${RUN_ID}/events"
```
