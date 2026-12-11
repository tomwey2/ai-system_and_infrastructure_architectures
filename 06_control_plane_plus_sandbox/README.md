## Control-Plane / Sandboxed-Execution-Architektur (z. B. Firecracker MicroVMs, E2B, Docker-per-Session)
Pflichtarchitektur für Coding- und Computer-Use-Agenten, die generierten Code, Shell-Befehle oder Browser ausführen. Die Orchestrierung (Control Plane) läuft strikt getrennt von ephemeren, netzwerklich isolierten Ausführungs-Sandboxen (Data Plane), die über RPC oder MCP angebunden sind.
