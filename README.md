# System- und Infrastruktur-Architekturen
Bei LLM- und Agenten-Systemen lohnt sich eine strikte Trennung in zwei unabhängige Architekturebenen: die System- und Infrastruktur-Architektur (Transport, Zustandshaltung, Skalierung, Isolation) und die Kontrollfluss-Architektur (wie der Agent intern denkt, plant und Tools steuert). Beide Ebenen lassen sich frei kombinieren.

| Architektur | Typische Laufzeit | Client-Protokoll | Kernstärke | Typischer Einsatzfall| 
|---|---|---|---|---|
| **Direct-Streaming (BFF)** | Sekunden | HTTP / SSE | Minimale Komplexität & Latenz | Chat-Assistenten, einfaches RAG | 
| **Redis Streams + SSE** | Sekunden bis Minuten | REST + Resumable SSE | Stateless Backend, lückenlose Reconnects, geringe Infra-Last| Mehrstufige Web-Agenten, strukturierte Analyse-Workflows | 
| **Durable Execution (Temporal / Restate)** | Minuten bis Wochen | REST + SSE / Polling | Deterministisches Replay, langlebige Wartezustände, strenge Fehlertoleranz | Geschäftsprozesse mit HITL-Freigaben, geschäftskritische Pipelines | 
| **Stateful Actors** | Echtzeit / dauerhaft | WebSocket / WebRTC | Ultraniedrige Latenz, bidirektionale Interaktion | Voice-Agenten, Live-Kollaboration, Gaming-NPCs | 
| **Event-Mesh / Blackboard** | Asynchron / BatchWebhooks / Polling | Maximale Entkopplung vieler unabhängiger Agenten | Hintergrund-Automatisierung, Multi-Team-Enterprise-Systeme | 
| **Control-Plane + MicroVM Sandbox** | Sekunden bis Stunden | REST + SSE / WebSocket | Sichere Ausführung von untrusted Code & GUI-Aktionen | Autonomous Coding Agents, Datenanalyse mit Python-Sandbox |
