[← Back to Architecture Catalog](../README.md)

# 04 · Stateful Actors (Edge Session / Virtual Actor Architecture)

## Overview & Problem Statement

Request/response HTTP proxies (Pattern 01), broker-mediated streams (Pattern 02), and durable workflow engines (Pattern 03) all assume a **turn-based, predominantly unidirectional** interaction model: a user submits a prompt, waits for the backend to finish or stream tokens, and submits the next turn.

That model breaks down immediately for **bidirectional, sub-second real-time AI**:
- **Voice agents with natural barge-in (interruptibility):** When a user speaks over an AI assistant mid-sentence, the backend must cancel the active LLM/TTS stream in milliseconds, truncate conversation memory to the exact words the user actually heard, and pivot immediately to the new utterance—without waiting for a queue round-trip or distributed lock.
- **Multi-user collaborative AI canvases & live rooms:** Multiple browser tabs or collaborators simultaneously edit shared context, see live presence, and talk to the same AI agent. Routing every mutation through a stateless REST tier plus external database locks introduces jitter, stale reads, and lost-update race conditions.

The **Stateful Actor (Virtual Actor / Edge Session)** pattern—exemplified by **Cloudflare Durable Objects**, **Ray Actors**, **Microsoft Orleans**, **Akka**, and **Elixir/OTP GenServers**—inverts the traditional stateless tier:
- **Single-activation addressable actor per `session_id`:** Every active session maps deterministically to **exactly one** live in-memory actor instance, providing a natural **single-writer guarantee** with zero distributed locks.
- **Single-threaded mailbox serialization:** Inbound WebSocket frames, tool callbacks, and control commands enter a bounded mailbox and mutate session state strictly sequentially—eliminating concurrency races between simultaneous peers or mid-stream interruptions.
- **Zero-broker-hop full-duplex transport:** Clients hold persistent **WebSocket** (or **WebRTC**) connections directly to the owning actor, delivering single-digit-millisecond round-trips, instant cancellation, and live multi-client fan-out straight from RAM.
- **Co-located persistence & idle passivation (hibernation):** State is checkpointed to co-located local durable storage (e.g., embedded **SQLite WAL**). Once all peers disconnect and an idle TTL expires, the runtime **passivates** (evicts) the actor from RAM—and transparently **rehydrates** it from disk on the next reconnect.

```mermaid
flowchart LR
    Clients["Clients (Multi-Tab / Voice)"] <-- "Full-Duplex WebSocket<br/>(Turns · Barge-In)" --> Router["Consistent-Hash Router"]
    Router <-- "Route by session_id" --> Actor["SessionActor (RAM)<br/>(Single-Writer Mailbox)"]
    Actor <-- "Checkpoint / Rehydrate" --> Storage[("Co-Located Storage<br/>(SQLite WAL)")]
```

### Pattern Profile

| Attribute | Value |
| --- | --- |
| **Typical Runtime** | Real-time & persistent (milliseconds per interaction; sessions spanning minutes to hours with idle hibernation) |
| **Client Protocol** | Full-duplex **WebSocket** (JSON/binary) or **WebRTC** (audio/video/data channels) + REST control/inspection API |
| **Backend State** | **Stateful in-memory actors** (single-writer per `session_id`) backed by co-located durable checkpoints (SQLite / Raft / KV) |
| **Core Infrastructure** | Virtual Actor Runtime + Consistent-Hash Edge Router (e.g., Cloudflare Durable Objects, Ray Actors, Orleans, or custom Python `asyncio` runtime) |
| **Compatible Control Flows** | Real-Time Voice / Turn-Taking State Machines, Collaborative Shared-Memory Agents, Interactive ReAct, Multi-Agent Room Supervisors |
| **Best For** | Voice agents (barge-in / VAD), multi-user collaborative AI canvases, live gaming NPCs, pair-programming & co-browsing rooms |

---

## Reference Implementation & Quickstart

The reference implementation in this directory provides a self-contained, zero-Docker **Python Virtual Actor Runtime** (`asyncio` + FastAPI WebSockets + embedded SQLite WAL) demonstrating every core Stateful Actor mechanism end-to-end:
- **Single-activation `ActorRegistry`** with per-session activation/passivation locks, lazy rehydration from SQLite, and a background **idle passivation sweeper**.
- **Single-threaded `SessionActor` mailbox** (`asyncio.Queue` with bounded backpressure) serializing turns, interruptions, presence changes, and shared scratchpad edits without locks.
- **Sub-millisecond Barge-In / Interruptibility**: sending `interrupt`, `barge_in`, or a new `user_message` while the assistant is streaming cancels the active generation coroutine immediately, commits only the exact partial text already delivered (`status: "interrupted"`), and broadcasts `turn.interrupted` (with measured `barge_in_latency_ms`) to all peers.
- **Multi-client real-time fan-out & slow-consumer isolation**: multiple tabs attached to the same `session_id` share live presence, a synchronized **Collaborative Scratchpad** (read directly by the agent on every turn), and isolated per-client bounded outbound queues.
- **In-memory ring buffer for `?last_seq=N` delta catch-up** on brief disconnects, seamlessly falling back to authoritative `session.snapshot` sync after passivation/rehydration.

### Code Structure

The layout maps directly to the Virtual Actor architecture—separating the **actor runtime & co-located storage (`actor/`)**, the **WebSocket & REST gateway (`backend/`)**, the **shared typed contract (`shared.py`)**, and the **standalone zero-build browser UI (`frontend/`)**:

| File | Component | Responsibility | Key Mechanisms Shown |
| --- | --- | --- | --- |
| [`shared.py`](./shared.py) | Shared | Config & Pydantic contract | Runtime env knobs (`ACTOR_IDLE_TTL_SECONDS`, mailbox bounds), `ActorLifecycleState` / `ActorPhase` / `TurnStatus` enums, `PersistedSessionState` & `ActorSnapshot` schemas |
| [`actor/storage.py`](./actor/storage.py) | Actor (Storage) | Co-located SQLite WAL store | Durable-Objects-style local SQLite WAL checkpointing (`load`, `save`, `delete`, `list_all`) offloaded cleanly via `asyncio.to_thread` |
| [`actor/generator.py`](./actor/generator.py) | Actor (Agent) | Interruptible token generator | Deterministic, context- & scratchpad-aware streaming generator with clean `asyncio.CancelledError` yield points for instant barge-in |
| [`actor/session_actor.py`](./actor/session_actor.py) | Actor (Instance) | Single-threaded session actor | Bounded mailbox loop, cancellable generation task, barge-in truncation & latency measurement, per-client outbound queues (slow-consumer eviction), ring-buffer delta replay |
| [`actor/registry.py`](./actor/registry.py) | Actor (Supervisor) | Virtual actor lifecycle manager | Per-session single-activation locks, lazy SQLite rehydration, automatic idle passivation sweeper, forced hibernation, graceful shutdown drain |
| [`backend/__init__.py`](./backend/__init__.py) | Backend (Gateway) | App factory & lifespan | FastAPI `app`, `ActorRegistry` startup/shutdown drain, scoped `CORSMiddleware`, router registration |
| [`backend/api.py`](./backend/api.py) | Backend (Gateway) | WebSocket & HTTP endpoints | `WS /ws/sessions/{id}` (full-duplex commands + fast-path `ping`/`pong`), `GET /api/v1/actors`, `GET /api/v1/sessions/{id}`, `POST .../passivate`, `DELETE`, `GET /health` |
| [`frontend/index.html`](./frontend/index.html) | Frontend (Client) | Standalone multi-tab UI | Zero-build HTML/JS UI: live WS RTT pill, **Open 2nd Tab** multi-user demo, **Interrupt (Esc)** & **Barge-In & Pivot**, synchronized **Shared Scratchpad**, **Hibernate Actor** button, live actor directory |

### Run Locally

Requires **Python 3.12+** and [`uv`](https://docs.astral.sh/uv/) (**no Docker or external services required**). Run the following from inside `04_stateful_actors/`:

```bash
# Terminal 1: Start the Stateful Actor runtime & WebSocket gateway (SQLite WAL stored in data/actors.sqlite3)
uv run uvicorn backend:app --reload --port 8000

# Optional: shorten the idle passivation TTL to 10 seconds to observe automatic hibernation quickly
ACTOR_IDLE_TTL_SECONDS=10 uv run uvicorn backend:app --reload --port 8000

# Terminal 2 (Optional): Serve the standalone static frontend on port 3000
python3 -m http.server 3000 --directory frontend
```

Then open **`http://localhost:3000`** in your browser and click **Connect**.

### Try the Core Capabilities (Browser & CLI)

**1. Multi-tab real-time collaboration & presence fan-out:**
- Click **Connect** on `room-alpha` as `Alice`, then click **Open 2nd Tab** (opens the exact same actor session as `Bob`).
- Type a note into the **Shared Collaborative Scratchpad** in one tab (e.g., `Budget cap: $1,500 · Q3 launch`) and watch it sync instantly in the second tab—then ask the agent a question and notice it immediately incorporates the shared scratchpad context.

**2. Sub-millisecond Barge-In / Interruptibility:**
- Click **Ask Long Answer (Test Barge-In)** to start a verbose streaming turn.
- Mid-sentence, press **`Esc`** (or click **Interrupt / Stop** or **Barge-In & Pivot**, or simply send a new message from either tab!).
- Watch the assistant stop immediately (typically `< 2 ms` server-side cancellation latency), mark the partial output `INTERRUPTED` across both tabs, checkpoint the truncated text to SQLite, and pivot straight to your follow-up.

**3. Co-located SQLite passivation (hibernation) & transparent rehydration:**
- Click **Hibernate Actor** (or trigger it via `curl` below)—or simply close all tabs and wait `ACTOR_IDLE_TTL_SECONDS` (`30s` default):

```bash
# Inspect all active (in-RAM) and passivated (on-disk) actors
curl -s http://localhost:8000/api/v1/actors | jq

# Force immediate checkpoint & RAM eviction for room-alpha
curl -s -X POST http://localhost:8000/api/v1/sessions/room-alpha/passivate | jq

# Inspect persisted state WITHOUT waking the passivated actor ("lifecycle": "PASSIVATED")
curl -s http://localhost:8000/api/v1/sessions/room-alpha | jq '{session_id, lifecycle, phase, turns: (.turns | length), scratchpad}'

# Check runtime health (active_actors vs passivated_actors)
curl -s http://localhost:8000/health | jq
```

- Now click **Connect** again in the browser: the actor transparently rehydrates from SQLite (`Activation #2 (rehydrated from SQLite)`) with all conversation turns and scratchpad notes intact!

**4. Quick CLI WebSocket smoke test (zero extra tools beyond `uv`):**

```bash
uv run python -c '
import asyncio, json, websockets

async def demo():
    async with websockets.connect("ws://localhost:8000/ws/sessions/cli-demo?name=CLI") as ws:
        snap = json.loads(await ws.recv())
        print("Attached:", snap["type"], "activation=", snap["snapshot"]["metrics"]["activation_count"])
        await ws.send(json.dumps({"type": "user_message", "text": "Hello actor!", "verbose": True}))
        for _ in range(8):
            ev = json.loads(await ws.recv())
            if ev["type"] == "turn.delta":
                print(ev["delta"], end="", flush=True)
        print("\n--- Sending Barge-In ---")
        await ws.send(json.dumps({"type": "barge_in", "text": "Keep it brief!"}))
        while True:
            ev = json.loads(await ws.recv())
            if ev["type"] == "turn.interrupted":
                print(f"[INTERRUPTED in {ev[\"barge_in_latency_ms\"]} ms]")
            elif ev["type"] == "turn.delta":
                print(ev["delta"], end="", flush=True)
            elif ev["type"] == "turn.completed":
                print("\n[COMPLETED]")
                break

asyncio.run(demo())
'
```

---

## Architecture & Pattern Breakdown

### System Topology

```mermaid
flowchart LR
    subgraph Clients["Connected Clients (Multi-Tab / Voice / Canvas)"]
        C1["Client A (Alice)<br/>Persistent WebSocket"]
        C2["Client B (Bob)<br/>Persistent WebSocket"]
    end

    subgraph Edge["Routing & Gateway Layer (FastAPI / Edge Proxy)"]
        RT["Consistent-Hash Router<br/>session_id -> Owning Node<br/>WS /ws/sessions/{id} · REST /api/v1"]
    end

    subgraph Runtime["Virtual Actor Runtime (Single-Node / Sharded Cluster)"]
        REG["ActorRegistry (Supervisor)<br/>Single-Activation Locks · Idle Sweeper"]
        subgraph Actor["SessionActor (session_id = room-alpha · 1 Live Instance)"]
            MB["Bounded Mailbox<br/>(asyncio.Queue · Serialized Writes)"]
            MEM["In-Memory Authoritative State<br/>Turns · Scratchpad · Presence · Ring Buffer"]
            GEN["Cancellable Generation Task<br/>(Instant Barge-In Interrupt)"]
            OUT["Per-Client Outbound Queues<br/>(Slow-Consumer Isolation)"]
        end
    end

    subgraph Storage["Co-Located Durable Storage"]
        SQL[("Embedded SQLite WAL<br/>(Checkpoint & Rehydration)")]
    end

    subgraph External["AI / Media Providers"]
        LLM["Realtime LLM / Voice API<br/>(Streaming Inference)"]
    end

    C1 <== "Full-Duplex WS<br/>(Zero Broker Hops)" ==> RT
    C2 <== "Full-Duplex WS<br/>(Zero Broker Hops)" ==> RT
    RT -- "1. Route / Activate" --> REG
    REG -- "2. Single Activation" --> MB
    MB --> MEM
    MEM <--> GEN
    GEN -- "3. Streaming Inference<br/>(Cancellable)" --> LLM
    MEM -- "4. Fan-Out Broadcast" --> OUT
    OUT -- "Deltas · Presence · Scratchpad" --> RT
    MEM <-- "5. Checkpoint / Rehydrate<br/>(Sub-ms Local WAL)" --> SQL
```

### End-to-End Sequence (Multi-Client Fan-Out, Barge-In & Passivation/Rehydration)

```mermaid
sequenceDiagram
    autonumber
    actor Alice as Client A (Alice)
    actor Bob as Client B (Bob)
    participant Reg as ActorRegistry (Supervisor)
    participant Act as SessionActor (room-alpha)
    participant DB as Co-Located SQLite WAL

    Alice->>Reg: WS Connect /ws/sessions/room-alpha?name=Alice
    Reg->>DB: load("room-alpha")
    DB-->>Reg: None (fresh session)
    Reg->>Act: Activate in RAM (activation #1)
    Act-->>Alice: session.snapshot (turns=[], seq=0)

    Bob->>Reg: WS Connect /ws/sessions/room-alpha?name=Bob
    Reg-->>Bob: Route to existing in-RAM SessionActor
    Act-->>Bob: session.snapshot (peers=[Alice, Bob])
    Act-->>Alice: presence.updated (Bob joined)

    Alice->>Act: user_message ("Walk through architecture...", verbose=true)
    Act->>Act: Mailbox serializes turn -> spawns cancellable _gen_task
    Act-->>Alice: turn.started + turn.delta (streaming...)
    Act-->>Bob: turn.started + turn.delta (live fan-out!)

    rect rgba(245, 158, 11, 0.14)
        Note over Bob,Act: Real-Time Barge-In Mid-Sentence (< 5 ms)
        Bob->>Act: barge_in ("Hold on—summarize our scratchpad instead!")
        Act->>Act: Cancel _gen_task immediately & drop stale deltas
        Act->>DB: Checkpoint truncated turn (status=INTERRUPTED)
        Act-->>Alice: turn.interrupted (truncated_text, latency_ms)
        Act-->>Bob: turn.interrupted (truncated_text, latency_ms)
        Act->>Act: Immediately spawn next turn pivoting to Bob's prompt
        Act-->>Alice: turn.started + turn.delta + turn.completed
        Act-->>Bob: turn.started + turn.delta + turn.completed
    end

    Alice-xAct: Disconnect
    Bob-xAct: Disconnect
    Note over Act: 0 peers connected -> idle timer starts

    rect rgba(56, 189, 248, 0.12)
        Note over Reg,DB: Idle Passivation (Hibernation) & Lazy Rehydration
        Reg->>Act: try_passivate_if_idle() (TTL elapsed)
        Act->>DB: Final WAL checkpoint
        Reg->>Reg: Evict SessionActor from RAM (0 MB used)
        Alice->>Reg: Reconnect /ws/sessions/room-alpha
        Reg->>DB: load("room-alpha")
        DB-->>Reg: PersistedSessionState (turns, scratchpad, metrics)
        Reg->>Act: Rehydrate in RAM (activation #2)
        Act-->>Alice: session.snapshot (rehydrated_from_disk=true)
    end
```

### Component Responsibilities

| Component | State | Core Responsibilities | Scaling Strategy |
| --- | --- | --- | --- |
| **Frontend (Client)** | Ephemeral UI state | Maintains persistent WebSocket (or WebRTC) connection, sends user turns / barge-ins / scratchpad edits, renders live deltas & peer presence, handles auto-reconnect with `last_seq`. | Static hosting / CDN. |
| **Routing & Gateway Layer** | Stateless routing table | Authenticates connections, validates `session_id`, and routes every WebSocket/REST call for a given `session_id` to the **single node** owning that actor (via consistent hashing or platform placement). | Edge proxy / Envoy consistent hash / Cloudflare edge network. |
| **ActorRegistry (Supervisor)** | In-memory directory + locks | Enforces single activation per `session_id`, lazily rehydrates passivated actors from storage, sweeps idle actors out of RAM, and drains/checkpoints gracefully on shutdown. | Horizontally sharded across nodes by `session_id` (millions of actors distributed across cluster nodes). |
| **SessionActor** | Authoritative RAM + local WAL | Serializes all mutations via bounded mailbox, executes cancellable LLM/voice generation, fans out events via isolated per-client outbound queues, and checkpoints durable milestones. | Scales **out** across sessions (1 actor = 1 session); vertically bounded per single room. |
| **Co-Located Storage (SQLite WAL)** | Durable per-actor state | Persists session history, shared workspace state, and metadata with sub-millisecond local commits so actors survive hibernation and restarts. | Embedded local disk / replicated WAL (Litestream, Cloudflare DO SQLite, or FoundationDB/Raft). |

### Stateful Actor Primitives

Understanding six core primitives unlocks Stateful Actors across every production actor platform:

| Primitive | Role in This Reference Implementation | Cloudflare Durable Objects | Ray Actors | Orleans / Akka / Elixir OTP |
| --- | --- | --- | --- | --- |
| **Virtual Actor Identity** | Addressable `session_id` routed to one live `SessionActor` via `ActorRegistry`. | `env.ROOM.idFromName(sessionId)` (globally unique) | Named detached actor (`ray.get_actor(name)`) | Orleans Grain ID · Akka Cluster Sharding Entity · Elixir Registry |
| **Single-Threaded Mailbox** | Bounded `asyncio.Queue` (`ACTOR_MAILBOX_MAXSIZE=64`) serializing every state write. | Single-threaded JS isolate + Input/Output Gates | Single-threaded actor execution loop (or `asyncio` actor) | Grain Turn-Based Execution · Akka Actor Mailbox · GenServer Process |
| **Full-Duplex Connections** | Persistent FastAPI WebSockets attached directly to `SessionActor._connections`. | WebSocket Hibernation API (`ctx.acceptWebSocket`) | Ray Serve / WebSocket proxy to actor handle | SignalR + Orleans Streams · Phoenix Channels + GenServer |
| **Cancellable In-Flight Task** | `_gen_task` cancelled immediately on `barge_in` / `interrupt` with active-turn fencing. | `AbortController` inside DO fetch/stream handler | `asyncio.Task.cancel()` inside async Ray Actor | CancellationToken / Task supervision |
| **Co-Located Persistence** | Embedded SQLite WAL (`ActorStateStore`) written on turn & scratchpad checkpoints. | Built-in DO SQLite Storage (`ctx.storage.sql`) | External store (Redis/Postgres) or object store checkpoint | Orleans Grain Storage · Akka Persistence Event Sourcing · ETS + Mnesia |
| **Passivation & Rehydration** | Idle TTL sweeper (`ACTOR_IDLE_TTL_SECONDS`) evicts RAM & rehydrates transparently on reconnect. | Automatic DO eviction + WebSocket Hibernation (zero CPU billed while idle!) | Idle actor termination + lazy recreation | Orleans Grain Deactivation · Akka Cluster Sharding Passivation |

### End-to-End Lifecycle

1. **Lazy Activation & Single-Writer Routing**: When the first client opens `WS /ws/sessions/{session_id}`, `ActorRegistry.get_or_activate()` acquires the per-session lock, checks RAM, and—if absent—loads the last snapshot from SQLite (or creates a fresh `PersistedSessionState`), increments `activation_count`, and starts the actor's single-threaded `_mailbox_loop()`.
2. **Authoritative Sync or Delta Catch-Up**: On attach, if the client supplies `?last_seq=N` and `N` falls within the actor's in-memory event ring buffer, the actor emits `session.resumed` plus only the missed frames (`replayed: true`). Otherwise—including right after hibernation/rehydration—it emits a complete `session.snapshot`.
3. **Serialized Mutations & Cancellable Streaming**: Inbound `user_message`, `scratchpad_update`, and `reset` frames enter the bounded mailbox. When a turn starts, the actor records the user turn, allocates an assistant turn, checkpoints to SQLite, and spawns a cancellable `_run_generation()` coroutine—keeping the mailbox immediately responsive while tokens stream.
4. **Sub-Millisecond Barge-In**: If any peer sends `interrupt`, `barge_in`, or a new `user_message` while `_active_turn_id` is running, the mailbox immediately clears `_active_turn_id` (fencing off any late deltas), cancels `_gen_task`, marks the turn `INTERRUPTED` with the exact partial text already delivered, checkpoints to SQLite, broadcasts `turn.interrupted` (including measured `barge_in_latency_ms`), and—if new text was provided—starts the pivoted turn right away.
5. **Isolated Multi-Client Fan-Out**: Every state transition increments monotonic `seq` and enqueues the frame onto each peer's independent bounded outbound queue (`ACTOR_OUTBOUND_QUEUE_MAXSIZE=128`). A slow or broken client overflows only its own queue and is disconnected cleanly without stalling healthy peers or the actor mailbox.
6. **Idle Passivation & Transparent Rehydration**: Once all peers disconnect and no turn is running, the actor starts its idle timer. After `ACTOR_IDLE_TTL_SECONDS` (or on `POST .../passivate`), the registry serializes passivation through the mailbox, flushes a final SQLite checkpoint, and removes the actor from RAM—reclaiming memory completely until the next client arrives.

### WebSocket & HTTP Contract

#### WebSocket Endpoint: `WS /ws/sessions/{session_id}?client_id=...&name=...&last_seq=...`

| Direction | `type` | Purpose |
| --- | --- | --- |
| **Client → Actor** | `user_message` | Send a prompt (`{"type":"user_message","text":"...","verbose":false}`); automatically barges in if assistant is speaking. |
| **Client → Actor** | `barge_in` | Explicitly interrupt active generation and optionally pivot immediately (`{"type":"barge_in","text":"..."}`). |
| **Client → Actor** | `interrupt` | Stop active generation immediately without starting a new turn (`{"type":"interrupt"}`). |
| **Client → Actor** | `scratchpad_update` | Update the shared collaborative scratchpad (`{"type":"scratchpad_update","content":"..."}`). |
| **Client → Actor** | `ping` | Measure direct zero-hop actor RTT (`{"type":"ping","client_ts":...}`). |
| **Client → Actor** | `reset` | Cancel any active generation and clear conversation turns & scratchpad. |
| **Actor → Client** | `session.snapshot` / `session.resumed` | Full authoritative actor state on attach, or delta catch-up header when `?last_seq` is in-buffer. |
| **Actor → Client** | `presence.updated` | Broadcast whenever a peer joins or leaves the session. |
| **Actor → Client** | `turn.user` / `turn.started` / `turn.delta` / `turn.completed` | Live turn lifecycle and streaming token deltas fanned out to all connected peers. |
| **Actor → Client** | `turn.interrupted` | Broadcast on barge-in with `truncated_text`, `interrupted_by`, `tokens_emitted`, and `barge_in_latency_ms`. |
| **Actor → Client** | `scratchpad.updated` | Live collaborative scratchpad sync (`content`, `version`, `updated_by`). |
| **Actor → Client** | `actor.passivating` | Graceful pre-close notification (followed by WS close code `4001`) before hibernation or shutdown. |
| **Actor → Client** | `pong` / `error` | Direct RTT reply (with `mailbox_depth`) or structured error (`mailbox_full`, `invalid_json`, etc.). |

Example `turn.interrupted` wire frame emitted on barge-in:

```json
{
  "type": "turn.interrupted",
  "session_id": "room-alpha",
  "seq": 34,
  "ts": "2026-12-11T11:20:04.182311+00:00",
  "turn_id": 2,
  "interrupted_by": "Bob",
  "truncated_text": "Addressing \"Walk me through the architecture...\": This session actor holds",
  "tokens_emitted": 11,
  "barge_in_latency_ms": 0.42,
  "barge_in_count": 1
}
```

#### HTTP Control & Inspection Endpoints

| Endpoint | Purpose |
| --- | --- |
| `GET /api/v1/actors` | List all known actors—distinguishing `ACTIVE` (in RAM) vs. `PASSIVATED` (on disk) with peer counts, activations, and barge-ins. |
| `GET /api/v1/sessions/{session_id}` | Inspect a session's authoritative state (`ActorSnapshot`) **without waking** a passivated actor. |
| `POST /api/v1/sessions/{session_id}/passivate` | Force immediate checkpoint to SQLite and RAM eviction (demonstrates hibernation & rehydration). |
| `DELETE /api/v1/sessions/{session_id}` | Evict the actor from RAM (if active) and delete its persisted SQLite record. |
| `GET /health` | Readiness probe reporting `active_actors`, `passivated_actors`, `total_connections`, `db_path`, and `idle_ttl_seconds`. |

---

## Typical Use Cases

Use **Stateful Actors** whenever an AI or interactive workload requires **sub-second bidirectional communication, instant interruptibility, or lock-free multi-user shared session state**.

### AI & Agentic Workloads
- **Real-Time Voice Agents (Barge-In & Turn-Taking):** Full-duplex voice assistants (WebRTC/WebSocket + VAD + STT + streaming LLM + TTS) where the actor tracks audio playback position, cancels LLM & TTS pipelines the instant the user speaks over them, and trims conversation context to what was actually spoken.
- **Collaborative Multi-User AI Canvases & Whiteboards:** Design boards, document co-editors, or planning rooms where several humans and an AI agent concurrently annotate, edit shared context, and observe live cursor/presence updates with zero broker lag.
- **Interactive Gaming NPCs & Persistent World Agents:** Each NPC, dungeon room, or game match runs as an addressable actor holding live spatial/memory state in RAM and reacting to player actions within milliseconds.
- **Live Pair-Programming & Co-Browsing Sessions:** Shared IDE or browser-control sessions where a developer can watch an agent act live, hit pause/steer mid-action, and hand control seamlessly back and forth.
- **Edge-Pinned Conversational Copilots:** Ultra-low-latency regional session actors (e.g., Cloudflare Durable Objects placed near the user) caching hot session context and tool state right at the edge.

### Classic Distributed Real-Time Systems
- **Multiplayer Game Rooms & Matchmaking:** One authoritative actor per lobby or match enforcing game physics/rules sequentially without database lock contention.
- **Collaborative Editors, Chat Rooms & Presence:** Live typing indicators, online rosters, and CRDT/OT state synchronization across connected browsers (e.g., Figma- or Slack-style room servers).
- **IoT Digital Twins:** Millions of virtual actors—one per physical device—aggregating telemetry streams in memory, detecting anomalies in real time, and hibernating when devices sleep.
- **Live Auctions, Bidding & Order-Book Rooms:** Strictly serialized bid acceptance and instant broadcast to all watchers without distributed transaction overhead.

---

## Trade-Offs & Boundaries

### Strengths
- **Ultra-low latency & true full-duplex interaction:** Eliminating message brokers and DB round-trips on the hot path keeps interaction and barge-in cancellation in the single-digit millisecond range.
- **Lock-free single-writer simplicity:** Because one actor owns one `session_id` and processes its mailbox sequentially, race conditions on conversation state, turn ordering, and collaborative edits disappear.
- **First-class multi-client fan-out & presence:** Broadcasting deltas, interruptions, and shared state across many peers is a direct in-memory loop over attached WebSockets.
- **Elastic memory via idle passivation:** Virtual actor runtimes keep only *active* sessions in RAM; idle rooms hibernate to disk/storage at near-zero compute cost and rehydrate seamlessly when needed.

### Limitations & Trade-Offs
- **Requires sticky / consistent-hash routing:** Unlike stateless REST gateways (Patterns 01–03), multi-node deployments cannot round-robin WebSockets to random pods—every connection for `session_id` must land on the exact node owning that actor (or proxy internally over the cluster mesh).
- **Single-actor vertical throughput ceiling (hot-room bottleneck):** Because one actor executes on a single thread/loop, one room with 50,000 concurrent chatters or heavy CPU-bound inference will saturate that actor. Large fan-out rooms need hierarchical fan-out actors or sharded read-replicas, and heavy compute must be offloaded outside the mailbox.
- **Crash recovery granularity vs. Durable Execution:** Stateful actors checkpoint at explicit milestones (e.g., per turn or scratchpad write) rather than journaling every step deterministically like Temporal. An abrupt host crash between checkpoints loses uncheckpointed in-memory deltas and drops live WebSocket connections (clients must auto-reconnect).
- **Operational & deployment complexity:** Rolling deploys require draining and migrating stateful connections gracefully (sending reconnect hints like close code `4001`) rather than simply killing stateless containers.

### When to Choose Another Pattern
- **Simple single-user chat / inline copilot (< 30 s, no multi-user state or barge-in):** Use [**01 · Direct Streaming (BFF)**](../01_direct_streaming/README.md) to avoid stateful routing complexity.
- **Asynchronous multi-step web agents (seconds–minutes) needing stateless horizontal scaling and resumable SSE:** Use [**02 · Redis Streams + SSE**](../02_redis_streams_plus_sse/README.md).
- **Long-lived business workflows (hours–weeks), HITL approvals, and Saga rollbacks:** Use [**03 · Durable Execution**](../03_durable_execution/README.md).
- **Many decoupled background agents reacting asynchronously to domain events:** Use [**05 · Event Mesh / Blackboard**](../05_event_mesh_blackboard/README.md).
- **Executing untrusted LLM-generated code, shell commands, or headless browsers:** Isolate execution in [**06 · Control Plane + MicroVM Sandbox**](../06_control_plane_plus_sandbox/README.md) (which an interactive actor can control over RPC/WebSocket).

---

## Failure Modes & Recovery

| Failure Mode | Impact Without Mitigation | Mitigation / Recovery Mechanism |
| --- | --- | --- |
| **Split-brain double activation (two nodes activate the same `session_id`)** | Divergent conversation histories, broken presence, and lost writes | Enforce single-activation leases/locks (per-session lock locally; consistent hashing + distributed lease / Raft / platform placement such as Cloudflare Durable Objects or Orleans directory in multi-node clusters). |
| **Slow or half-open WebSocket peer** | Slow `send()` stalls the actor mailbox and delays broadcasts to every healthy peer | Isolate every connection behind a **bounded per-client outbound queue** with a dedicated writer task; evict slow consumers (`1008`) without touching healthy peers. |
| **Inbound message flood / runaway client** | Unbounded mailbox growth leads to OOM and degraded latency | Cap the actor's mailbox (`ACTOR_MAILBOX_MAXSIZE`), reject excess commands immediately with structured `mailbox_full` errors, and enforce per-client rate limits. |
| **Stale token leak after barge-in cancellation** | Tokens from a cancelled LLM stream interleave into the next turn | Fence every delta emission with an explicit active-turn check (`self._active_turn_id == turn_id`) and clear `_active_turn_id` synchronously before cancelling the generation task. |
| **Brief mobile / Wi-Fi drop** | Client misses in-flight tokens or scratchpad edits | Attach monotonic `seq` numbers to every event and keep a bounded in-memory ring buffer so reconnecting clients with `?last_seq=N` catch up cleanly—or fall back to full `session.snapshot` if evicted. |
| **Abrupt node crash or pod OOM** | Active WebSockets drop; uncheckpointed deltas in RAM are lost | Checkpoint durable milestones (completed/interrupted turns, scratchpad edits) to replicated local/remote storage; clients auto-reconnect with exponential backoff + jitter and trigger transparent actor rehydration on a healthy node. |
| **Rolling deployment / scale-in** | Abrupt socket resets disrupt active sessions mid-turn | Handle `SIGTERM` by cancelling active turns gracefully, checkpointing state, sending an `actor.passivating` frame + custom close code (`4001`), and letting clients immediately reconnect to the new placement. |
| **Zombie actors leaking RAM after clients disappear** | Memory grows linearly with historical session count until OOM | Run a periodic **idle passivation sweeper** that serializes idle checks through the actor mailbox and evicts disconnected actors after `ACTOR_IDLE_TTL_SECONDS`. |

---

## Production Readiness Checklist

- **Enforce single-activation placement in multi-node deployments:** Use a managed Virtual Actor platform (Cloudflare Durable Objects, Ray Actors, Microsoft Orleans, Akka Cluster Sharding) or pair consistent-hash routing (Envoy / Hash Ring) with fenced storage epochs so two nodes never write to the same `session_id` simultaneously.
- **Never block the actor mailbox with slow I/O:** Keep mailbox handlers fast and non-blocking—spawn cancellable background tasks for LLM/TTS streaming and tool calls, offload synchronous disk I/O cleanly, and fence callbacks with monotonic `turn_id` / epoch tokens.
- **Bound every queue and isolate slow consumers:** Put hard caps on both the inbound actor mailbox (`ACTOR_MAILBOX_MAXSIZE`) and each peer's outbound send queue (`ACTOR_OUTBOUND_QUEUE_MAXSIZE`), disconnecting stalled sockets cleanly before memory pressure spreads.
- **Design clients for graceful reconnection & snapshot recovery:** Treat WebSocket drops and close code `4001` (passivation/deploy drain) as normal events—implement exponential backoff with jitter, pass `?last_seq=N` for delta catch-up, and handle `session.snapshot` as the authoritative source of truth.
- **Replicate co-located storage before relying on local disk:** Single-node SQLite WAL is ideal for local development or single-host edge deployments; in multi-node production, use platform-replicated actor storage (Cloudflare DO SQLite, Litestream/LiteFS, FoundationDB, or PostgreSQL/Redis checkpoints) so node loss never loses session history.
- **Authenticate on upgrade & monitor actor health metrics:** Validate JWTs/cookies during the WebSocket handshake (and enforce room-level authorization per `session_id`), while exporting per-node metrics for active actors, passivation rate, mailbox depth, barge-in latency, and outbound queue drops.
