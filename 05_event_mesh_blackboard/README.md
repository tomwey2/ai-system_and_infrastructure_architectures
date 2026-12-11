# Event-Driven Multi-Agent Mesh / Blackboard Architecture (e.g., Kafka, NATS JetStream)

Instead of a central orchestrator, autonomous, specialized agents publish and consume events over shared topics or operate asynchronously on a shared state store (blackboard). This enables high decoupling for background enterprise pipelines (e.g., automated triage, research, compliance checks), though it is harder to debug and time-bound.
