# Control Plane / Sandboxed Execution Architecture (e.g., Firecracker MicroVMs, E2B, Docker-per-Session)

A mandatory architecture for coding and computer-use agents that execute generated code, shell commands, or browser sessions. Orchestration (Control Plane) runs strictly isolated from ephemeral, network-isolated execution sandboxes (Data Plane), which are connected via RPC or MCP.
