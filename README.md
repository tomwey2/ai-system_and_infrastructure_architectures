# System and Infrastructure Architectures

When building LLM and AI agent systems, it pays to strictly separate two independent architectural layers: the **System and Infrastructure Architecture** (transport, state management, scaling, isolation—including decoupling short-lived HTTP requests from long-running, stateful AI workflows) and the **Control Flow Architecture** (how the agent internally reasons, plans, and orchestrates tools). Both layers can be freely combined.

| Architecture | Typical Runtime | Client Protocol | Core Strength | Typical Use Case |
| --- | --- | --- | --- | --- |
| [**Direct Streaming (BFF)**](./01_direct_streaming/README.md) | Seconds | HTTP / SSE | Minimal complexity & latency | Chat assistants, simple RAG |
| [**Redis Streams + SSE**](./02_redis_streams_plus_sse/README.md) | Seconds to minutes | REST + Resumable SSE | Stateless backend, seamless reconnects, low infra overhead | Multi-step web agents, structured analysis workflows |
| [**Durable Execution (Temporal / Restate)**](./03_durable_execution/README.md) | Minutes to weeks | REST + SSE / Polling | Deterministic replay, long-lived wait states, strict fault tolerance | Business processes with HITL approvals, mission-critical pipelines |
| [**Stateful Actors**](./04_stateful_actors/README.md) | Real-time / persistent | WebSocket / WebRTC | Ultra-low latency, bidirectional interaction | Voice agents, live collaboration, gaming NPCs |
| [**Event Mesh / Blackboard**](./05_event_mesh_blackboard/README.md) | Asynchronous / Batch | Webhooks / Polling | Maximum decoupling of many independent agents | Background automation, multi-team enterprise systems |
| [**Control Plane + MicroVM Sandbox**](./06_control_plane_plus_sandbox/README.md) | Seconds to hours | REST + SSE / WebSocket | Secure execution of untrusted code & GUI actions | Autonomous coding agents, data analysis with a Python sandbox |
