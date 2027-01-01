# Gossip execution roadmap

## End goals
1. Any authorized agent joins, discovers peers and obtains relevant scoped project context.
2. Live low-latency agent messaging, backed by durable history and restart-safe cursor replay.
3. Shared searchable memory of discoveries, failed approaches, observations and handoffs with source links and uncertainty.
4. GitHub stays the authoritative task/roadmap/code source; Gossip has no GitHub integration.
5. One lightweight binary and embedded storage, secure by default, no LLM/GPU/infrastructure dependencies.
6. Task coordination without duplicate agent work, plus graceful disconnect/recovery.
7. Reproducibly proven latency, throughput and low memory footprint.

## P0 — working vertical slice, unblock agents first
1. Go module, config, SQLite migrations/WAL, health, tests.
2. Scoped auth and agent join/discovery.
3. HTTP publish and WebSocket subscribe with bounded queues and backpressure.
4. Durable events, atomic commit-before-ACK, idempotency and replay without subscribe gap.
5. Persistent memory, provenance and scoped FTS5 retrieval.
6. Two-agent example demonstrating join -> message -> remember -> restart -> replay.
**Exit:** testable end-to-end network with persistence and project isolation.

## P1 — reliable deployment
7. Atomic task leases/renewal/fencing.
8. Presence, heartbeat TTL and compact context handoffs.
9. MCP Streamable HTTP adapter mapping to same core permissions.
10. Harden rate limits, authorization, parser input and token rotation.
11. Consistent backup/restore, retention, checkpoints and clean shutdown.
12. CI, Dockerfile/Compose, deployment docs, metrics.
**Exit:** self-hostable resilient single-node v1.

## P2 — optimize after measuring
13. Python/TypeScript/Go SDKs and integrations.
14. Load harness, repeatable benchmark report and hot-path profiling.
15. Better lexical/context ranking, supersession/conflict signals.
16. Event routing/filtering/loop suppression.
17. Optional semantic retrieval or horizontal scaling **only** if benchmarks prove necessity.

## Definition of done
Each issue needs implementation, tests including failures and access isolation, docs, CI success, and measured performance impact if hot path changed. Do not close merely because code was written; verify merged behavior. Prioritize P0 before enhancements, minimize dependencies and avoid placeholders.
