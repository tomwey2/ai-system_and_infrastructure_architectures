# Synchronous Direct Streaming (BFF / API Proxy Pattern)

During the HTTP request, the backend directly opens a stream to the LLM provider and relays chunks 1:1 to the frontend via SSE. No broker, no worker pool, minimal latency. If the client or a proxy disconnects, the run is lost. Well suited for classic chatbots and single-step RAG with runtimes under 30 seconds.
