# Stateful Actor / Edge Session Architecture (e.g., Cloudflare Durable Objects, Ray Actors)

Each active agent session corresponds to its own addressable in-memory actor with locally persisted state. The frontend and actor communicate bidirectionally over WebSockets or WebRTC. This eliminates broker hops and is the standard architecture for real-time voice agents (barge-in / interruptibility) as well as collaborative multi-user canvas applications.
