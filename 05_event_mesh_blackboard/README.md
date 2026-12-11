[← Back to Architecture Catalog](../README.md)

# 05 · Event Mesh / Blackboard (Decentralized Multi-Agent Architecture)

## Overview & Problem Statement

Direct proxies (Pattern 01), worker queues (Pattern 02), durable workflow engines (Pattern 03), and single-session actors (Pattern 04) all assume a **centralized owner** that knows the execution plan: a BFF route, a worker loop, a deterministic workflow function, or a session actor coordinating every step.

That centralized model starts creating organizational and architectural friction once AI systems span **many independent teams, autonomous background agents, and asynchronous enterprise pipelines**:
- **Tight coupling to a central orchestrator:** Adding a new compliance checker, fraud detector, or CRM audit agent forces edits, testing, and redeployment of a central workflow graph owned by another team.
- **Rigid fan-out and partial-knowledge collaboration:** In complex investigations (incident triage, security response, due diligence, underwriting), specialists do not know in advance *who* else is contributing or *in what order* findings will arrive—they simply react to domain events, publish partial findings to a shared workspace, and let downstream synthesis converge asynchronously.
- **Independent scaling, fault domains, and replay:** A slow regulatory policy agent or flaky external enrichment service should never block ingestion, research, or auditing—and adding a brand-new observer agent later should be able to replay recent domain events cleanly.

The **Event Mesh / Blackboard** pattern—built on durable event backbones such as **NATS JetStream**, **Apache Kafka**, or **AWS EventBridge + SQS** paired with a versioned shared state store (**JetStream KV**, **PostgreSQL**, **Redis**, or **DynamoDB**)—replaces central orchestration with **choreography over two shared substrates**:
- **The Event Mesh (Durable Pub/Sub Stream):** Autonomous agents publish typed domain events (`mesh.cases.<case_id>.<event_type>`) without knowing who consumes them. Independent specialist agents attach via **durable wildcard subscriptions** and **competing consumer groups**, enabling fan-out across teams and horizontal scaling per specialist.
- **The Shared Blackboard (Versioned State Store):** A shared structured document keyed by `case_id` accumulates collective knowledge (triage metadata, specialist findings, operator notes, synthesis, webhook receipts). Concurrent agents merge updates safely using **Optimistic Concurrency Control (Compare-And-Swap / CAS)**—zero distributed locks, zero lost updates.
- **Choreographed Convergence & Guardrails:** Downstream synthesis activates naturally once all required slots on the Blackboard are populated. Production safety is enforced through **causation/correlation envelopes**, **hop-count loop guards (`max_hops`)**, **idempotent handlers**, **backoff retries**, and **Dead-Letter Queue (DLQ) escalation + replay**.

```mermaid
flowchart LR
    Client["Client / Gateway"] -- "Publish Intake (202)" --> Mesh[("Event Mesh<br/>(NATS JetStream)")]
    Mesh -- "Wildcard Pub/Sub" --> Agents["Autonomous Agents<br/>(No Orchestrator)"]
    Agents -- "Emit Domain Events" --> Mesh
    Agents <-- "CAS Read / Merge" --> BB[("Shared Blackboard<br/>(Versioned KV)")]
    Agents -- "Signed Webhook" --> Client
```

### Pattern Profile

| Attribute | Value |
| --- | --- |
| **Typical Runtime** | Asynchronous & batch (seconds to hours across loosely coupled background pipelines) |
| **Client Protocol** | **REST `202 Accepted` + Polling (`GET`) + Signed Outbound Webhooks** *(optional SSE observer bridge for operator dashboards)* |
| **Backend State** | **Stateless ingestion gateway**; persistent **Event Mesh stream** + versioned **Shared Blackboard (KV / DB)** |
| **Core Infrastructure** | Event Mesh Broker (**NATS JetStream**, **Apache Kafka**, or **EventBridge/SQS**) + CAS-capable Blackboard Store (**NATS KV**, **PostgreSQL**, or **DynamoDB**) |
| **Compatible Control Flows** | Decentralized Multi-Agent Choreography, Parallel Specialist Fan-Out / Blackboard Join, Event-Driven Evaluators, Background Enrichment Pipelines |
| **Best For** | Multi-team enterprise AI automation, autonomous incident/ticket triage, compliance & risk pipelines, async research & document intelligence |

---

## Reference Implementation & Quickstart

The reference implementation in this directory uses **NATS JetStream** (single ~20 MB container powering **both** the durable `AGENT_MESH` event stream and the CAS-versioned `BLACKBOARD` Key-Value store) with the official **`nats-py`** SDK to demonstrate five truly independent, zero-orchestrator agents end-to-end:

- **Zero central orchestrator (`agents/`):** `TriageAgent`, `ResearchAgent`, `ComplianceAgent`, `SynthesizerAgent`, and `NotifierAgent` never import, reference, or call one another. They communicate *exclusively* through hierarchical JetStream subjects and the shared `BLACKBOARD` KV bucket.
- **Parallel fan-out & real CAS conflict resolution (`mesh/blackboard.py`):** Both `ResearchAgent` and `ComplianceAgent` independently subscribe to `mesh.cases.*.triage.completed` and write concurrently to the same `<case_id>` Blackboard key via `kv.update(..., last=revision)`, retrying automatically on `KeyWrongLastSequenceError` and recording visible `cas_conflicts`.
- **Choreographed Blackboard Convergence (`agents/synthesizer.py`):** `SynthesizerAgent` subscribes to `mesh.cases.*.finding.*`, checks whether all `required_specialists` have populated the Blackboard, waits passively if incomplete, and commits the final synthesis atomically via CAS once converged.
- **Retries, Dead-Letter Queue (DLQ) & Operator Replay (`agents/base.py`, `backend/api.py`):** Demonstrates transient `nak(delay=...)` backoff auto-recovery (`compliance_fail_mode="transient"`), permanent poison-pill escalation to `terminal.dlq` after `max_deliver=3`, and one-click `POST /cases/{id}/replay` recovery.
- **Decentralized Loop Protection (`max_hops`):** Every `MeshEvent` carries `causation_id`, `hop_count`, and `max_hops`. Agents trip the loop guard cleanly before an accidental agent-to-agent cycle can spin infinitely.
- **Signed Async Webhooks (`agents/notifier.py`):** `NotifierAgent` subscribes to `mesh.cases.*.terminal.*`, delivers an **HMAC-SHA256-signed** HTTP callback (`X-Mesh-Signature`), and verifies it against the gateway's built-in `/api/v1/webhooks/sink`.

### Code Structure

The layout separates the **Event Mesh & CAS Blackboard substrate (`mesh/`)**, the **five independent specialist agents (`agents/`)**, the **stateless HTTP/Polling/Webhook gateway (`backend/`)**, the **typed event/blackboard contract (`shared.py`)**, and the **standalone zero-build browser UI (`frontend/`)**:

| File | Component | Responsibility | Key Mechanisms Shown |
| --- | --- | --- | --- |
| [`shared.py`](./shared.py) | Shared | Config & Pydantic contract | Hierarchical subject helpers (`mesh.cases.<id>.<type>`), `MeshEvent` causal envelope, `BlackboardState`, HMAC-SHA256 webhook signing |
| [`mesh/blackboard.py`](./mesh/blackboard.py) | Mesh (Blackboard) | Shared NATS KV store | Atomic `kv.create` (idempotent intake), `mutate_cas()` Compare-And-Swap loop retrying on `KeyWrongLastSequenceError`, conflict tracking |
| [`mesh/client.py`](./mesh/client.py) | Mesh (Broker) | NATS JetStream client | Auto-bootstrap of `AGENT_MESH` stream & `BLACKBOARD` KV bucket, `Nats-Msg-Id` deduplicated publishing, ordered case history reader, live consumer topology |
| [`agents/base.py`](./agents/base.py) | Agents (Runtime) | Autonomous agent base | Durable pull consumer (`max_deliver`, `ack_wait`), `hop_count >= max_hops` loop guard, `ack` / delayed `nak` / `term` + `terminal.dlq` escalation |
| [`agents/triage.py`](./agents/triage.py) | Agent · Triage | Intake classifier | Subscribes to `mesh.cases.*.intake.submitted`; writes severity + `required_specialists` via CAS; emits `triage.completed` |
| [`agents/research.py`](./agents/research.py) | Agent · Research | Domain investigator | Subscribes to `mesh.cases.*.triage.completed` in parallel with Compliance; posts finding via CAS; emits `finding.research` |
| [`agents/compliance.py`](./agents/compliance.py) | Agent · Compliance | Policy & risk specialist | Subscribes to `mesh.cases.*.triage.completed`; showcases transient NAK retries, poison-pill DLQ exhaustion, and parallel CAS races |
| [`agents/synthesizer.py`](./agents/synthesizer.py) | Agent · Synthesizer | Blackboard convergence | Subscribes to `mesh.cases.*.finding.*`; joins dynamically once all required slots exist; prevents double-synthesis via CAS; emits `terminal.converged` |
| [`agents/notifier.py`](./agents/notifier.py) | Agent · Notifier | Terminal observer & webhook | Subscribes to `mesh.cases.*.terminal.*`; sends HMAC-SHA256 HTTP webhook; records `WebhookReceipt` on Blackboard; emits `webhook.dispatched` |
| [`agents/main.py`](./agents/main.py) | Agents (Runner) | Multi- or single-agent CLI | `python -m agents` (all 5) or `--only compliance --instance-id c2` to run & scale each specialist as an independent process |
| [`backend/__init__.py`](./backend/__init__.py) | Backend (Gateway) | App factory & lifespan | FastAPI `app`, NATS JetStream connection lifecycle, CORS, in-memory webhook sink buffer |
| [`backend/api.py`](./backend/api.py) | Backend (Gateway) | Stateless HTTP / SSE API | `POST /cases` (`202`), `GET /cases/{id}` (poll), `GET .../events`, `GET .../stream` (live SSE observer), `POST .../replay`, `POST .../addendum`, `/mesh/topology`, `/webhooks/sink` |
| [`frontend/index.html`](./frontend/index.html) | Frontend (Client) | Standalone dashboard UI | Zero-build HTML/JS UI: 4 scenario presets, live 5-agent mesh view, Blackboard CAS inspector, DLQ replay, causal event log, HMAC webhook sink |

### Run Locally

Requires **Docker**, **Python 3.12+**, and [`uv`](https://docs.astral.sh/uv/). Run the following from inside `05_event_mesh_blackboard/`:

```bash
# Terminal 1: Start NATS Server with JetStream (-js) and HTTP monitoring (:8222)
docker run --rm -p 4222:4222 -p 8222:8222 nats:2-alpine -js -m 8222

# Terminal 2: Start the stateless FastAPI gateway (bootstraps AGENT_MESH stream & BLACKBOARD KV)
uv run uvicorn backend:app --reload --port 8000

# Terminal 3: Start all 5 autonomous specialist agents (each attaches its own durable consumer)
uv run python -m agents

# Terminal 4 (Optional): Serve the standalone static frontend on port 3000
python3 -m http.server 3000 --directory frontend
```

> **Proving True Process Decoupling & Horizontal Scaling:** Instead of Terminal 3 running all 5 agents together, you can run each specialist in its own terminal—and even launch multiple competing instances of the same role:
> ```bash
> uv run python -m agents --only triage
> uv run python -m agents --only research
> uv run python -m agents --only compliance --instance-id worker-1
> uv run python -m agents --only compliance --instance-id worker-2   # Competing consumer!
> uv run python -m agents --only synthesizer
> uv run python -m agents --only notifier
> ```

Then open:
- **`http://localhost:3000`** for the interactive Event Mesh & Blackboard dashboard, and
- **`http://localhost:8222/jsz`** for the live **NATS JetStream Monitoring** JSON view.

### Try the Core Capabilities (Browser & CLI)

**1. Submit an asynchronous case (`202 Accepted`), observe parallel fan-out, CAS merge, and HMAC webhook:**

```bash
CASE_ID=$(curl -s -X POST http://localhost:8000/api/v1/cases \
  -H "Content-Type: application/json" \
  -d '{
    "title": "Potential EU PII leak in export webhook",
    "customer": "ACME Europe GmbH",
    "description": "Unredacted emails seen in EU webhook payloads; requests GDPR check and SLA credit.",
    "simulate_cas_race": true
  }' | jq -r .case_id)

echo "Submitted case: ${CASE_ID}"

# Wait ~2 seconds for decentralized choreography to converge, then poll the Blackboard
sleep 2
curl -s "http://localhost:8000/api/v1/cases/${CASE_ID}" | jq '{case_id, status, revision, cas_conflicts, contributors, headline: .synthesis.headline, webhooks: (.webhook_receipts | length)}'

# Inspect the full causal JetStream event trail (notice causation_id & hop_count!)
curl -s "http://localhost:8000/api/v1/cases/${CASE_ID}/events" | jq '.[] | {seq: .stream_seq, subject, producer, hop: .hop_count, causation: .causation_id}'

# Inspect verified HMAC-SHA256 webhooks received by the local sink
curl -s http://localhost:8000/api/v1/webhooks/deliveries | jq '.[0] | {case_id, event_type, signature_valid}'
```

**2. Test transient retry backoff (`nak(delay=...)`) vs. permanent poison-pill DLQ + Replay:**

```bash
# Transient failure: Compliance fails Attempt #1 (429), NAKs with backoff, succeeds on Attempt #2!
curl -s -X POST http://localhost:8000/api/v1/cases \
  -H "Content-Type: application/json" \
  -d '{
    "case_id": "demo-transient-retry",
    "title": "Enterprise SLA latency breach",
    "description": "Triggers transient Compliance 429 on delivery #1.",
    "compliance_fail_mode": "transient"
  }' | jq

sleep 4
curl -s http://localhost:8000/api/v1/cases/demo-transient-retry | jq '{status, compliance_attempt: .findings.compliance.delivery_attempt}'

# Permanent poison pill: Compliance exhausts max_deliver=3 -> escalates to terminal.dlq
curl -s -X POST http://localhost:8000/api/v1/cases \
  -H "Content-Type: application/json" \
  -d '{
    "case_id": "demo-dlq-case",
    "title": "Malformed GDPR bundle",
    "description": "Triggers permanent schema error until max_deliver=3 -> DLQ.",
    "compliance_fail_mode": "permanent"
  }' | jq

sleep 5
curl -s http://localhost:8000/api/v1/cases/demo-dlq-case | jq '{status, dlq}'

# Recover via DLQ Replay: clears failure flag, re-publishes triage.completed, converges cleanly!
curl -s -X POST http://localhost:8000/api/v1/cases/demo-dlq-case/replay \
  -H "Content-Type: application/json" \
  -d '{"clear_failure_simulation": true, "note": "Fixed upstream policy schema"}' | jq
```

**3. Test the decentralized Loop Guard (`max_hops`) & Delayed Observer Catch-Up:**

```bash
# Loop Guard: starts at hop 1 with max_hops=2 -> downstream agents refuse to spin and escalate cleanly
curl -s -X POST http://localhost:8000/api/v1/cases \
  -H "Content-Type: application/json" \
  -d '{
    "case_id": "demo-loop-guard",
    "title": "Loop guard test",
    "description": "Verify max_hops stops runaway decentralized chains.",
    "max_hops": 2,
    "initial_hop_count": 1
  }' | jq

# Inspect live JetStream durable consumers & pending queues
curl -s http://localhost:8000/api/v1/mesh/topology | jq
```

> **Delayed Observer Replay Demo:** Stop `agents` (`Ctrl+C`), start only the core 4 agents (`uv run python -m agents --only triage research compliance synthesizer`), and submit a case. Notice it reaches `CONVERGED` with `webhook_receipts: []`. Now start `uv run python -m agents --only notifier` in another terminal—JetStream immediately delivers the missed `terminal.converged` event and dispatches the signed webhook!

---

## Architecture & Pattern Breakdown

### System Topology

```mermaid
flowchart LR
    subgraph Client["Caller / Operator / External Systems"]
        UI["Client / UI / External App<br/>POST 202 · Poll GET · Webhook Receiver"]
    end

    subgraph Gateway["Stateless Ingestion & Query Gateway (FastAPI)"]
        API["REST + Webhook Sink<br/>POST /cases · GET /cases/{id}<br/>POST /replay · /addendum"]
    end

    subgraph Substrate["NATS JetStream Shared Substrate"]
        MESH[("Event Mesh Stream: AGENT_MESH<br/>Subjects: mesh.cases.{id}.{event_type}<br/>Durable Pull Consumers · Dedup · Replay")]
        BB[("Shared Blackboard: KV BLACKBOARD<br/>Key: {case_id} · CAS Revisioning<br/>Triage · Findings · Synthesis · DLQ · Receipts")]
    end

    subgraph Agents["Autonomous, Decoupled Specialist Agents (No Central Orchestrator)"]
        A1["Triage Agent<br/>sub: *.intake.submitted<br/>durable: agent-triage"]
        A2["Research Agent<br/>sub: *.triage.completed<br/>durable: agent-research"]
        A3["Compliance Agent (xN)<br/>sub: *.triage.completed<br/>durable: agent-compliance"]
        A4["Synthesizer Agent<br/>sub: *.finding.*<br/>durable: agent-synthesizer"]
        A5["Notifier / Webhook Agent<br/>sub: *.terminal.*<br/>durable: agent-notifier"]
    end

    UI -- "1. POST /cases (202)<br/>Poll GET /cases/{id}" --> API
    API -- "2a. Atomic kv.create" --> BB
    API -- "2b. Publish intake.submitted" --> MESH

    MESH -- "intake.submitted" --> A1
    A1 -- "CAS write & emit triage.completed" --> MESH
    A1 <--> BB

    MESH -- "Parallel Fan-Out:<br/>triage.completed" --> A2
    MESH -- "Parallel Fan-Out:<br/>triage.completed" --> A3
    A2 -- "CAS merge & emit finding.research" --> MESH
    A3 -- "CAS merge & emit finding.compliance<br/>(or NAK retry -> terminal.dlq)" --> MESH
    A2 <--> BB
    A3 <--> BB

    MESH -- "finding.*" --> A4
    A4 -- "Blackboard Join -> CAS Synthesis<br/>& emit terminal.converged" --> MESH
    A4 <--> BB

    MESH -- "terminal.*" --> A5
    A5 <--> BB
    A5 -- "3. Signed HTTP POST<br/>(HMAC-SHA256 Webhook)" --> UI
```

### End-to-End Sequence (Parallel Fan-Out, CAS Merge, Blackboard Convergence & Webhook)

```mermaid
sequenceDiagram
    autonumber
    actor Caller as Client / External System
    participant API as Stateless Gateway (FastAPI)
    participant Mesh as Event Mesh (JetStream Stream)
    participant BB as Shared Blackboard (JetStream KV)
    participant Triage as Triage Agent
    participant Res as Research Agent
    participant Comp as Compliance Agent
    participant Synth as Synthesizer Agent
    participant Hook as Notifier Agent

    Caller->>API: POST /api/v1/cases (title, webhook_url)
    API->>BB: kv.create(case_id, status=OPEN) -> rev #1
    API->>Mesh: Publish mesh.cases.{id}.intake.submitted (hop=0)
    API-->>Caller: 202 Accepted (case_id, poll_url)

    Mesh->>Triage: Deliver intake.submitted (durable: agent-triage)
    Triage->>BB: CAS update (last=rev #1 -> rev #2, required=[research, compliance])
    Triage->>Mesh: Publish triage.completed (hop=1, causation=evt_intake)

    rect rgba(56, 189, 248, 0.12)
        Note over Mesh,Comp: Decentralized Parallel Fan-Out + Optimistic Concurrency (CAS)
        par Independent Consumer: agent-research
            Mesh->>Res: Deliver triage.completed
            Res->>BB: Read rev #2 -> CAS update (last=rev #2) -> rev #3 (Wins!)
            Res->>Mesh: Publish finding.research (hop=2)
        and Independent Consumer: agent-compliance
            Mesh->>Comp: Deliver triage.completed
            Comp->>BB: Read rev #2 -> CAS update (last=rev #2)
            BB--xComp: KeyWrongLastSequenceError (CAS Conflict #1!)
            Comp->>BB: Reload rev #3 (preserves Research!) -> CAS update (last=rev #3) -> rev #4
            Comp->>Mesh: Publish finding.compliance (hop=2)
        end
    end

    rect rgba(34, 197, 94, 0.12)
        Note over Mesh,Synth: Choreographed Blackboard Convergence (No Orchestrator)
        Mesh->>Synth: Deliver finding.research (only 1/2 findings on BB)
        Synth->>BB: Check required_specialists -> missing [compliance] -> ACK & wait
        Mesh->>Synth: Deliver finding.compliance (now 2/2 findings on BB!)
        Synth->>BB: CAS commit synthesis & status=CONVERGED (rev #5)
        Synth->>Mesh: Publish terminal.converged (hop=3)
    end

    Mesh->>Hook: Deliver terminal.converged (durable: agent-notifier)
    Hook->>Caller: HTTP POST webhook_url (X-Mesh-Signature: sha256=...)
    Hook->>BB: CAS append WebhookReceipt (rev #6)
    Hook->>Mesh: Publish webhook.dispatched (hop=4)
```

### Component Responsibilities

| Component | State | Core Responsibilities | Scaling Strategy |
| --- | --- | --- | --- |
| **Ingestion & Query Gateway (FastAPI)** | Stateless | Authenticates external callers, validates `case_id`, atomically seeds the Blackboard (`kv.create`), publishes `intake.submitted`, serves Polling / Topology / DLQ Replay APIs. | Horizontal autoscaling behind any load balancer; zero sticky state. |
| **Event Mesh (`AGENT_MESH` Stream)** | Durable append-only log | Persists domain events with `Nats-Msg-Id` deduplication, routes wildcard subscriptions, tracks per-agent durable consumer cursors, redelivers NAKed messages with backoff, enables historical replay. | Clustered JetStream (Raft replication) or partitioned Apache Kafka brokers. |
| **Shared Blackboard (`BLACKBOARD` KV)** | Versioned key-value state | Stores the evolving collective case state (`triage`, `findings`, `synthesis`, `dlq`, `webhook_receipts`) with monotonic revision numbers enforcing lock-free CAS updates. | Replicated JetStream KV, PostgreSQL with optimistic `version` column, or DynamoDB conditional writes. |
| **Autonomous Specialist Agents** | Stateless workers | Subscribe to narrow domain event filters, execute LLM/tool reasoning independently, merge findings idempotently via CAS, enforce `max_hops` loop protection, and emit downstream domain events. | Scale each agent role **independently** by launching more replicas on the same durable consumer group. |
| **Terminal Observer / Webhook Agent** | Stateless worker | Subscribes to `terminal.*` events, signs and delivers outbound HTTP webhooks, and records audit receipts—deployable and upgradeable without touching upstream specialists. | Competing consumers per webhook/audit tier; independent retry & rate-limit budgets. |

### Event Mesh & Blackboard Primitives

Understanding six core primitives maps this pattern cleanly across cloud-native messaging stacks:

| Primitive | Role in This Reference Implementation (NATS JetStream) | Apache Kafka + DB | AWS EventBridge + SQS + DynamoDB | RabbitMQ + Document Store |
| --- | --- | --- | --- | --- |
| **Event Backbone & Routing** | JetStream Stream `AGENT_MESH` with hierarchical wildcard subjects (`mesh.cases.*.triage.completed`). | Topics (`cases.intake`, `cases.triage`, `cases.findings`) partitioned by `case_id`. | EventBridge Rules filtering JSON `detail-type` into per-agent SQS queues. | Topic Exchange routing keys (`cases.*.triage.completed`) bound to durable queues. |
| **Fan-Out + Competing Consumers** | Separate `durable` pull consumers per role (`agent-research`, `agent-compliance`); multiple pods share a `durable` name. | Separate `group.id` per specialist team; multiple replicas share partitions inside one `group.id`. | Separate SQS queue per specialist role; multiple Lambda/ECS workers poll each queue. | Separate durable queue per specialist role; multiple consumers prefetch from each queue. |
| **Shared Blackboard & CAS** | JetStream KV bucket `BLACKBOARD` with `kv.update(key, val, last=rev)`. | PostgreSQL row with `UPDATE ... WHERE id=$1 AND version=$2` (or Redis `WATCH`/`MULTI`). | DynamoDB item with `ConditionExpression: version = :expected`. | MongoDB / Postgres JSONB optimistic version check (`findOneAndUpdate`). |
| **Deduplication & Idempotency** | `Nats-Msg-Id: event_id` stream window + idempotent Blackboard slot checks (`if "research" in bb.findings`). | Kafka idempotent producer + deduplication table / idempotent slot writes. | SQS FIFO `MessageDeduplicationId` + DynamoDB conditional writes. | Message ID + idempotent Blackboard mutations. |
| **Retry & Dead-Letter Queue** | `msg.nak(delay=...)` up to `max_deliver=3`, then `msg.term()` + `terminal.dlq` event & Blackboard DLQ record. | Retry topics + Dead-Letter Topic (`cases.dlq`) via consumer error handler. | SQS `maxReceiveCount` redrive policy to dedicated DLQ queue. | Dead-Letter Exchange (`x-dead-letter-exchange`) with TTL retry queues. |
| **Causal Audit & Replay** | `MeshEvent` envelope (`case_id`, `causation_id`, `hop_count`, `max_hops`) + `DeliverPolicy.ALL` replay. | CloudEvents headers + consumer offset reset (`seek`) for historical replay. | EventBridge Archive & Replay + CloudEvents correlation IDs. | Message headers (`x-causation-id`, `x-hop-count`) + event archive store. |

### End-to-End Lifecycle

1. **Decoupled Intake (`POST /api/v1/cases`)**: The stateless gateway atomically writes the initial `BlackboardState` via `kv.create(case_id, ...)` (returning `already_existed: true` cleanly if retried with the same `case_id`), publishes `mesh.cases.<case_id>.intake.submitted` (`Nats-Msg-Id = event_id`), and returns `202 Accepted` immediately.
2. **Autonomous Triage**: `TriageAgent` pulls `intake.submitted` from its durable consumer `agent-triage`, classifies severity and `required_specialists`, writes `state.triage` via CAS, and publishes `triage.completed`—having zero knowledge of which specialists will subscribe.
3. **Parallel Fan-Out & Lock-Free CAS Merge**: `ResearchAgent` (`agent-research`) and `ComplianceAgent` (`agent-compliance`) both receive `triage.completed` independently and work concurrently. When both attempt to write their findings to the same `<case_id>` Blackboard key at nearly the same instant, the second writer receives `KeyWrongLastSequenceError`, reloads the newer KV revision (preserving the first specialist's finding), merges its own finding, increments `cas_conflicts`, and commits cleanly.
4. **Retry Backoff & DLQ Protection**: If a specialist encounters a transient error (e.g., simulated HTTP `429`), it calls `msg.nak(delay=...)` and JetStream redelivers with backoff. If retries exhaust `max_deliver`—or if `event.hop_count >= event.max_hops` trips the loop guard—the agent terminates delivery (`msg.term()`), records a structured `DLQRecord` on the Blackboard (`ESCALATED_DLQ`), and publishes `terminal.dlq`.
5. **Choreographed Blackboard Convergence**: `SynthesizerAgent` subscribes to `mesh.cases.*.finding.*`. On each finding event, it checks whether every role listed in `state.triage.required_specialists` is now populated. When the last specialist writes its finding, the Synthesizer commits `state.synthesis` and transitions `status = CONVERGED` atomically inside a CAS closure (guaranteeing no double-synthesis even under concurrent arrivals) and publishes `terminal.converged`.
6. **Async Webhook Notification & Dynamic Extensibility**: `NotifierAgent` subscribes to `mesh.cases.*.terminal.*`, POSTs an HMAC-SHA256-signed callback (`X-Mesh-Signature`) to `webhook_url`, records a `WebhookReceipt` on the Blackboard, and emits `webhook.dispatched`. Operators can also inject new context (`POST /addendum`) or replay DLQ failures (`POST /replay`) dynamically onto the live mesh.

### Subject Hierarchy, Event Envelope & HTTP Contract

#### Hierarchical NATS Subject Taxonomy (`AGENT_MESH` Stream: `mesh.cases.>`)

| Subject Pattern | Producer | Subscribing Durable Consumer(s) | Meaning |
| --- | --- | --- | --- |
| `mesh.cases.<id>.intake.submitted` | `intake-gateway` | `agent-triage` (`mesh.cases.*.intake.submitted`) | New case seeded on Blackboard and accepted for processing. |
| `mesh.cases.<id>.triage.completed` | `triage-*` | `agent-research`, `agent-compliance` (`mesh.cases.*.triage.completed`) | Severity & required specialists written; triggers parallel fan-out. |
| `mesh.cases.<id>.finding.<role>` | `research-*`, `compliance-*`, `human:*` | `agent-synthesizer` (`mesh.cases.*.finding.*`) | Specialist (or human addendum) posted a finding to the Blackboard. |
| `mesh.cases.<id>.terminal.converged` | `synthesizer-*` | `agent-notifier` (`mesh.cases.*.terminal.*`) | All required findings converged into a final synthesized decision. |
| `mesh.cases.<id>.terminal.dlq` | Any failed agent | `agent-notifier` (`mesh.cases.*.terminal.*`) | Retry budget exhausted or `max_hops` loop guard tripped. |
| `mesh.cases.<id>.webhook.dispatched` | `notifier-*` | *(audit / external observers)* | Outbound HMAC-signed webhook attempt recorded on Blackboard. |

Example `MeshEvent` envelope published onto JetStream:

```json
{
  "event_id": "evt-8b2f19a4c031",
  "case_id": "case-4e1a9d7c2b",
  "causation_id": "evt-3a910e5d77f2",
  "event_type": "finding.compliance",
  "subject": "mesh.cases.case-4e1a9d7c2b.finding.compliance",
  "producer": "compliance-7c1e9a",
  "hop_count": 2,
  "max_hops": 8,
  "timestamp": "2026-12-11T12:18:44.912045+00:00",
  "payload": {
    "role": "compliance",
    "risk_score": 91,
    "delivery_attempt": 1,
    "cas_retries": 1,
    "blackboard_revision": 4
  }
}
```

#### HTTP Endpoints

| Endpoint | Purpose |
| --- | --- |
| `POST /api/v1/cases` | Accept a new case (`202 Accepted`), atomically seed Blackboard KV, and publish `intake.submitted`. Supports idempotent caller-supplied `case_id`. |
| `GET /api/v1/cases` | List all cases stored on the shared Blackboard (`CaseSummary`). |
| `GET /api/v1/cases/{case_id}` | Poll the authoritative `BlackboardState` (revision, CAS conflicts, triage, findings, synthesis, DLQ, webhook receipts). |
| `GET /api/v1/cases/{case_id}/events` | Fetch the complete ordered causal event trail (`MeshEventRecord[]`) from JetStream `AGENT_MESH`. |
| `GET /api/v1/cases/{case_id}/stream` | Optional live SSE observer bridging JetStream events + KV watch updates for the demo UI. |
| `POST /api/v1/cases/{case_id}/replay` | Recover a `ESCALATED_DLQ` case by resetting Blackboard failure state via CAS and re-publishing the failed event. |
| `POST /api/v1/cases/{case_id}/addendum` | Append a human/external note onto the Blackboard via CAS and optionally emit `finding.addendum` to re-trigger synthesis. |
| `GET /api/v1/mesh/topology` | Inspect live JetStream stream metrics, active durable consumers (`num_pending`, `num_ack_pending`), and Blackboard key count. |
| `POST /api/v1/webhooks/sink` | Built-in local webhook receiver verifying `X-Mesh-Signature` HMAC-SHA256 headers. |
| `GET /api/v1/webhooks/deliveries` | Inspect recent verified webhooks captured by `/api/v1/webhooks/sink`. |
| `GET /health` | Readiness probe reporting NATS JetStream connectivity, stream message count, and active consumers. |

---

## Typical Use Cases

Use **Event Mesh / Blackboard** whenever **multiple autonomous, independently deployed agents owned by different teams** must collaborate asynchronously on evolving shared context without tight coupling to a central orchestrator.

### AI & Agentic Workloads
- **Enterprise Incident, Security & SOC Triage Meshes:** Incoming security alerts fan out simultaneously to independent log-correlation, threat-intel, IAM-impact, and compliance agents that post findings to a shared incident blackboard until a synthesis agent publishes a containment brief and pages on-call via webhook.
- **Multi-Team Compliance, Legal & Risk Review Pipelines:** Each department (Privacy/GDPR, Finance, Legal, InfoSec) owns, prompts, deploys, and scales its own autonomous review agent reacting to `proposal.submitted` events—adding new policy agents without modifying upstream pipelines.
- **Autonomous Back-Office Document & Claims Intelligence:** Insurance claims, loan applications, or procurement RFPs flow asynchronously across OCR, fraud-detection, valuation, and underwriting specialist agents that converge incrementally onto a shared case dossier.
- **Continuous Background Research & Competitive Monitoring:** Market, regulatory, and telemetry events trigger autonomous research agents that enrich shared entity dossiers in the background and emit digests or Slack/CRM webhooks whenever material risk thresholds cross.
- **Pluggable AI Observability, Guardrails & Shadow Evaluation:** New evaluator, hallucination-auditor, or cost-tracking agents attach as read-only subscribers to the live event mesh (`mesh.cases.>`) with zero impact on production agents.

### Classic Distributed Event-Driven Systems
- **Enterprise Order-to-Cash & Supply Chain Choreography:** Independent inventory, fraud, billing, shipping, and loyalty microservices reacting to domain events over Kafka or NATS JetStream.
- **Fraud & Risk Scoring Engines:** Parallel heuristic, ML, and graph-scoring consumers contributing risk signals to a shared transaction record before a decisioning service approves or blocks.
- **IoT & Telemetry Enrichment Meshes:** High-throughput device events fanned out across anomaly detection, digital-twin state aggregation, alerting, and data-lake archival consumers.
- **Multi-System CRM / ERP Synchronization:** Event-driven change propagation with durable consumer catch-up, DLQ quarantine, and audit replay across heterogeneous enterprise SaaS tools.

---

## Trade-Offs & Boundaries

### Strengths
- **Maximum organizational & technical decoupling:** Publishers never know who consumes their events. Teams can deploy, upgrade, pause, or add brand-new specialist or observer agents without touching existing code.
- **Independent fault isolation & per-agent horizontal scaling:** A slow or failing compliance agent queues up only inside its own durable consumer (`agent-compliance`) while intake, triage, and research continue at full throughput—and you can scale `agent-compliance` to 10 replicas independently.
- **Natural parallel fan-out & replayability:** Every domain event is durably retained in the stream, enabling trivial parallel enrichment, shadow testing of new agent prompts against historical events, and full causal audit trails.
- **Lock-free collaboration via CAS Blackboard:** Specialist agents read and merge partial knowledge safely with optimistic revision checks—no distributed lock managers or bottlenecked central state coordinators.

### Limitations & Trade-Offs
- **Emergent behavior & harder end-to-end debugging:** Because no single file defines the entire execution graph, understanding *why* a case stalled requires reconstructing causal graphs (`case_id` + `causation_id`) and inspecting consumer lag across multiple agents.
- **Weak time-bounding & eventual convergence:** Without a central workflow timer, detecting that *Research succeeded 20 minutes ago but Compliance never arrived* requires an explicit **Blackboard watchdog / SLA sweeper** (or pairing with Pattern 03).
- **Risk of runaway agent loops & event storms:** If Agent A emits an event that triggers Agent B, which emits an event re-triggering Agent A, an unguarded mesh can burn unbounded LLM tokens in seconds—making strict `max_hops` budgets and idempotency guards mandatory.
- **Schema evolution discipline:** Breaking changes to `MeshEvent` or `BlackboardState` fields simultaneously affect every independent subscriber; production meshes require versioned schemas (Schema Registry / backwards-compatible additive evolution).

### When to Choose Another Pattern
- **Simple single-step chat or inline copilot (< 30 s):** Use [**01 · Direct Streaming (BFF)**](../01_direct_streaming/README.md) to avoid broker & event-design overhead.
- **User-facing multi-step web agent needing live token-by-token streaming with resumable SSE:** Use [**02 · Redis Streams + SSE**](../02_redis_streams_plus_sse/README.md).
- **Strict sequential business processes, deterministic Sagas, or multi-day HITL approval pauses owned by one team:** Use [**03 · Durable Execution**](../03_durable_execution/README.md) for explicit, readable orchestration and built-in durable timers.
- **Sub-second bidirectional voice (barge-in) or real-time multi-user rooms:** Use [**04 · Stateful Actors**](../04_stateful_actors/README.md).
- **Executing untrusted LLM-generated code, shell commands, or browser actions inside a specialist agent:** Isolate tool execution via [**06 · Control Plane + MicroVM Sandbox**](../06_control_plane_plus_sandbox/README.md).

---

## Failure Modes & Recovery

| Failure Mode | Impact Without Mitigation | Mitigation / Recovery Mechanism |
| --- | --- | --- |
| **Concurrent Blackboard write race (lost update)** | Research and Compliance read revision `#2` simultaneously; the second overwrite silently erases the first specialist's finding | Enforce **Optimistic Concurrency Control (CAS)** (`kv.update(..., last=rev)`); on `KeyWrongLastSequenceError`, reload the latest revision, re-apply only your slot, and retry cleanly. |
| **At-least-once duplicate event delivery** | An agent re-runs an expensive LLM call or posts duplicate findings/webhooks after a network blip | Pair broker deduplication (`Nats-Msg-Id = event_id`) with **idempotent Blackboard guards** (e.g., skip if `state.findings["research"]` or `receipt.delivery_id` already exists). |
| **Infinite decentralized agent ping-pong loop** | Two agents trigger each other endlessly, burning LLM budget and saturating the broker | Attach monotonic `hop_count` and strict `max_hops` to every `MeshEvent`; terminate (`msg.term()`) and escalate to `terminal.dlq` immediately when `hop_count >= max_hops`. |
| **Poison-pill message / permanent schema or policy failure** | Consumer retries forever, stalling partition progress and wasting compute | Set explicit `max_deliver` per durable consumer; route exhausted or non-retryable failures to `terminal.dlq` + Blackboard `DLQRecord` and expose an audited `POST /replay` endpoint. |
| **Partial convergence stall (missing specialist)** | One specialist crashes permanently or is undeployed; Synthesizer waits indefinitely for the missing slot | Monitor durable consumer `num_pending` lag, alert on `terminal.dlq`, and run a periodic Blackboard SLA watchdog that escalates cases stuck in `IN_PROGRESS` beyond an SLA threshold. |
| **Double synthesis under simultaneous finding arrivals** | Two replicas of `SynthesizerAgent` see 2/2 findings at the same millisecond and both emit `terminal.converged` | Re-verify `if bb.synthesis is not None: return False` **inside the CAS closure**; only the single replica that wins `kv.update(..., last=rev)` publishes `terminal.converged`. |
| **Downstream webhook endpoint temporarily unreachable** | Caller never learns the asynchronous case converged | Record delivery status in `webhook_receipts`; in production, raise `TransientAgentError` on 5xx/timeout so JetStream retries webhook delivery with exponential backoff and signs payloads with HMAC-SHA256. |
| **Observer/agent offline during traffic spike** | Events missed while a downstream team's agent is redeploying | Use **durable consumers** with stream retention (`RetentionPolicy.LIMITS` + `max_age`); when the agent returns, JetStream automatically delivers every missed event from its last ack floor. |

---

## Production Readiness Checklist

- **Enforce strict event contracts & causal metadata on every hop:** Require `event_id`, `case_id` (correlation ID), `causation_id`, `producer`, `hop_count`, `max_hops`, and explicit schema versions on every event, and propagate OpenTelemetry trace context (`traceparent`) in broker headers so distributed traces stitch together cleanly.
- **Make every Blackboard mutation CAS-protected and every handler idempotent:** Assume at-least-once delivery everywhere—use optimistic revision checks (`kv.update(..., last=rev)` / SQL `WHERE version = ?`) and check whether your agent's slot is already committed before calling LLMs or external tools.
- **Bound autonomy with hard loop guards, token budgets, and SLA watchdogs:** Cap `max_hops` per case, attach per-case LLM cost ceilings on the Blackboard, and run a lightweight watchdog that alerts or escalates any case stuck in `IN_PROGRESS` past its SLA.
- **Quarantine failures with `max_deliver`, DLQ topics, and safe replay tooling:** Separate retryable transient errors (`nak` with jittered backoff) from permanent poison pills (`term` → DLQ), and provide an audited replay path that preserves idempotency for already-completed sibling agents.
- **Harden outbound webhooks & tenant isolation:** Sign every webhook with HMAC-SHA256 + timestamp replay protection, enforce outbound SSRF allowlists on caller-supplied `webhook_url` values, and isolate multi-tenant traffic via NATS Accounts / subject permissions or dedicated Kafka ACLs.
- **Monitor consumer lag and CAS contention as first-class SLOs:** Export per-consumer `num_pending`, `num_ack_pending`, DLQ rate, time-to-convergence (p50/p95), and Blackboard CAS retry counts so bottlenecks and runaway loops surface before users notice.
