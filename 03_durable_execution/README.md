# Durable Execution Architecture (e.g., Temporal, Restate, DBOS, Inngest)

Instead of manually building queues, checkpointing, retries, and reclaim logic on top of Redis and databases, a Durable Execution Engine manages the entire workflow state via a persistent event log with deterministic replay. An agent can pause right in the middle of its code to wait for human approval (Human-in-the-Loop)—even for days—without occupying a worker process or holding memory.
