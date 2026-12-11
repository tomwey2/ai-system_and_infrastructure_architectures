# AI System and Infrastructure Architectures

[![License](https://img.shields.io/badge/License-Apache_2.0-blue.svg)](./LICENSE)

A practical guide and reference repository for **system and infrastructure architectures** powering production LLM systems and AI agents—with a particular focus on **strictly decoupling short-lived HTTP requests from long-running, stateful AI workflows**.

---

## Purpose & Scope

Most discussions around AI agents focus on prompts, models, and reasoning loops. Yet in production, reliability usually breaks down at the **infrastructure boundary**: proxy timeouts, dropped connections, lost intermediate progress, unscalable stateful backends, missing backpressure, or unsafe execution of model-generated code.

This repository addresses that gap by documenting **six core system and infrastructure patterns**, each pairing:
1. A focused, easy-to-follow architectural description (with Mermaid system and sequence diagrams, trade-offs, and production pitfalls).
2. A minimal, runnable reference implementation demonstrating the pattern end-to-end.

### The Two-Layer Separation Principle

When designing LLM and agentic systems, it pays to strictly separate two orthogonal architectural layers:

- [**Control Flow Architecture**](#control-flow-architectures) defines *how* an agent reasons, plans, invokes tools, manages memory, and enforces guardrails. Depending on the balance between determinism and autonomy a workload requires, this spans patterns from **Deterministic Pipelines (DAGs)** and **Cyclic State Machines** to **Evaluator-Optimizer** loops, hierarchical **Orchestrator-Worker** setups, and open **ReAct** tool-use loops.
- [**System and Infrastructure Architecture**](#system--infrastructure-architecture-catalog) *(the focus of this repository)* defines *how* work is accepted, queued, executed, streamed, resumed, scaled, and isolated across processes and machines. Its central design challenge is **decoupling short-lived HTTP requests from long-running, stateful AI workflows**, ensuring that network drops, proxy timeouts, or service restarts never lose progress or stall clients.

Keeping these two layers independent allows you to evolve agent logic without rewriting your transport and resilience layer—and vice versa.

---

## System & Infrastructure Architecture Catalog

| # | Architecture | Typical Runtime | Client Protocol | Core Strength | Typical Use Case | Status |
| --- | --- | --- | --- | --- | --- | --- |
| 01 | [**Direct Streaming (BFF)**](./01_direct_streaming/README.md) | Seconds | HTTP / SSE | Minimal complexity & latency | Chat assistants, simple RAG | Docs & Reference Code |
| 02 | [**Redis Streams + SSE**](./02_redis_streams_plus_sse/README.md) | Seconds to minutes | REST + Resumable SSE | Stateless backend, seamless reconnects, low infra overhead | Multi-step web agents, structured analysis workflows | Docs & Reference Code |
| 03 | [**Durable Execution (Temporal / Restate)**](./03_durable_execution/README.md) | Minutes to weeks | REST + SSE / Polling | Deterministic replay, long-lived wait states, strict fault tolerance | Business processes with HITL approvals, mission-critical pipelines | Docs & Reference Code |
| 04 | [**Stateful Actors**](./04_stateful_actors/README.md) | Real-time / persistent | WebSocket / WebRTC | Ultra-low latency, bidirectional interaction | Voice agents, live collaboration, gaming NPCs | Docs & Reference Code |
| 05 | [**Event Mesh / Blackboard**](./05_event_mesh_blackboard/README.md) | Asynchronous / Batch | Webhooks / Polling | Maximum decoupling of many independent agents | Background automation, multi-team enterprise systems | Docs & Reference Code |
| 06 | [**Control Plane + MicroVM Sandbox**](./06_control_plane_plus_sandbox/README.md) | Seconds to hours | REST + SSE / WebSocket | Secure execution of untrusted code & GUI actions | Autonomous coding agents, data analysis with a Python sandbox | Docs & Reference Code |

---

## Choosing the Right Architecture

Use the decision flow below as a starting point when selecting an infrastructure pattern for a new AI workload:

```mermaid
flowchart TD
    Start(["New LLM / Agent Workload"]) --> Untrusted{"Executes untrusted code,<br/>shell, or browser?"}
    Untrusted -- "Yes" --> P06["06 · Control Plane + MicroVM Sandbox<br/>(combinable with 02/03/04)"]
    Untrusted -- "No" --> Realtime{"Needs bidirectional<br/>sub-second real-time?"}
    Realtime -- "Yes" --> P04["04 · Stateful Actors"]
    Realtime -- "No" --> Simple{"Single-step LLM call<br/>< 30s, reconnect not critical?"}
    Simple -- "Yes" --> P01["01 · Direct Streaming (BFF)"]
    Simple -- "No" --> MultiAgent{"Many loosely coupled<br/>background agents?"}
    MultiAgent -- "Yes" --> P05["05 · Event Mesh / Blackboard"]
    MultiAgent -- "No" --> Durable{"Multi-hour/day waits (HITL)<br/>or strict durability?"}
    Durable -- "Yes" --> P03["03 · Durable Execution"]
    Durable -- "No" --> P02["02 · Redis Streams + SSE"]
```

> **Note:** Patterns are often combined in practice. For example, an autonomous coding agent may pair **Control Plane + MicroVM Sandbox (06)** for isolated code execution with **Redis Streams + SSE (02)** or **Durable Execution (03)** for client streaming and workflow orchestration.

---

## Control Flow Architectures

While this repository focuses on the **system and infrastructure layer**, every workflow running inside a worker, actor, or durable engine also implements a **control flow pattern** for the agent's internal logic. Ordered along the spectrum from deterministic control to open-ended autonomy, five foundational patterns cover most real-world agent systems:

1. **Deterministic Pipeline & Routing (DAG):** A fixed sequence of defined steps (e.g., Classification → Retrieval → Generation → Format Validation). A lightweight model or classifier routes requests to specialized paths. Maximally testable, low latency, and predictable in cost.
2. **Cyclic State Machine (Graph-Based):** Explicitly modeled nodes, a typed state schema, and conditional back-edges (e.g., for targeted retries, validation loops, or explicit Human-in-the-Loop breakpoints). Combines the flexibility of LLMs with hard guardrails and strict termination criteria.
3. **Evaluator-Optimizer (Reflection / Verification Loop):** A generator step produces an output (code, SQL, analysis); a separate verification step—ideally deterministic (compiler, unit tests, schema validator) or LLM-as-a-Judge—evaluates the result and feeds concrete feedback back until acceptance criteria are met or the retry budget is exhausted.
4. **Orchestrator-Worker / Supervisor (Hierarchical Multi-Agent System):** A planner LLM dynamically decomposes a complex task into subtasks, delegates them (often in parallel) to specialized sub-agents with tightly scoped toolsets and context windows, and synthesizes the individual results at the end.
5. **Open ReAct / Tool-Use Loop:** A single agent iteratively decides on its own in a *Thought → Action → Observation* loop which tool (e.g., via MCP) to invoke next until it considers the task solved. High adaptability for unstructured problems, but prone to infinite loops, context drift, and unpredictable token costs.

Because the two layers are orthogonal, any of these control flow patterns can be hosted on any of the infrastructure architectures above—for instance, running an **Evaluator-Optimizer** coding loop inside a **Control Plane + MicroVM Sandbox**, or a **Cyclic State Machine** with Human-in-the-Loop approvals on top of **Durable Execution**.

---

## Repository Structure

```text
.
├── 01_direct_streaming/           # Synchronous BFF / API proxy streaming
├── 02_redis_streams_plus_sse/     # Stateless API + Redis Streams + resumable SSE
├── 03_durable_execution/          # Durable workflow engines (Temporal / Restate / DBOS)
├── 04_stateful_actors/            # In-memory addressable actors + WebSocket / WebRTC
├── 05_event_mesh_blackboard/      # Decentralized multi-agent event mesh & shared state
├── 06_control_plane_plus_sandbox/ # Isolated execution sandboxes (MicroVMs / containers)
├── LICENSE
└── README.md
```

Each architecture directory is self-contained with its own `README.md`, Mermaid diagrams, and local setup instructions.

---

## Getting Started

Reference implementations are designed to stay lightweight and easy to run locally—typically using:
- **Python 3.12+** managed with [`uv`](https://docs.astral.sh/uv/)
- **Docker** for infrastructure components (e.g., Redis, Temporal, NATS, or sandboxes)

To try a complete reference implementation right away, start with [**01 · Direct Streaming (BFF)**](./01_direct_streaming/README.md) (zero external dependencies) or [**02 · Redis Streams + SSE**](./02_redis_streams_plus_sse/README.md).

---

## License

This project is licensed under the [Apache License 2.0](./LICENSE).
