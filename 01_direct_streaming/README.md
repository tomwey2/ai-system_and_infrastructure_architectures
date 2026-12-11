## Synchrones Direct-Streaming (BFF / API-Proxy-Pattern)

Das Backend öffnet direkt während des HTTP-Requests den Stream zum LLM-Provider und reicht Chunks 1:1 per SSE an das Frontend durch. Kein Broker, kein Worker-Pool, minimale Latenz. Bricht der Client oder ein Proxy ab, ist der Lauf verloren. Geeignet für klassische Chatbots und einstufiges RAG mit Laufzeiten unter 30 Sekunden.
