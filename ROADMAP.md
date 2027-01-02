# Gossip execution roadmap

## End goals
1. Any authorized agent joins, discovers peers and obtains relevant scoped project context.
2. Live low-latency agent messaging, backed by durable history and restart-safe cursor replay.
3. Shared searchable memory of discoveries, failed approaches, observations and handoffs with source links and uncertainty.
4. GitHub stays the authoritative task/roadmap/code source; Gossip has no GitHub integration.
5. One lightweight binary and PostgreSQL storage, secure by default, no LLM/GPU dependencies; PostgreSQL required.
6. Task coordination without duplicate agent work, plus graceful disconnect/recovery.
7. Reproducibly proven latency, throughput and low memory footprint.

## P0 — working vertical slice, unblock agents first
1. Rust module, config, PostgreSQL migrations/WAL, health, tests.
2. Scoped auth and agent join/discovery.
3. HTTP publish and WebSocket subscribe with bounded queues and backpressure.
4. Durable events, atomic commit-before-ACK, idempotency and replay without subscribe gap.
5. Persistent memory, provenance and scoped PostgreSQL full-text search (GIN/tsvector) retrieval.
6. Two-agent example demonstrating join -> message -> remember -> restart -> replay.
**Exit:** testable end-to-end network with persistence and project isolation.

## P1 — reliable deployment

- Embedded loopback administrator portal ([#44](https://github.com/SPRO-Labs/Gossip/issues/44)).
  Verify setup and recovery, agent and project lifecycle, persistent settings
  and scoped inspection before closing the issue.
7. Atomic task leases/renewal/fencing.
8. Presence, heartbeat TTL and compact context handoffs.
9. MCP Streamable HTTP adapter mapping to same core permissions.
10. Harden rate limits, authorization, parser input and token rotation.
11. Consistent backup/restore, retention, checkpoints and clean shutdown.
12. CI, Dockerfile/Compose, deployment docs, metrics.
**Exit:** self-hostable resilient single-node v1.

## P2 — optimize after measuring
13. Python/TypeScript/Rust SDKs and integrations.
14. Load harness, repeatable benchmark report and hot-path profiling.
15. Better lexical/context ranking, supersession/conflict signals.
16. Event routing/filtering/loop suppression.
17. Horizontal scaling only if benchmarks prove necessity; semantic retrieval is part of P0.

## Later SDK acceptance for cross-domain handoffs

After the baseline clients and P2 latency and correctness work, integrate the
[public GP v0.1 format](https://github.com/SPRO-Labs/Gossip-Protocol/tree/e39195f6c82b0182971ce57b58991873853f794b)
in the SDKs. Use GP-H for people and validated GP-A envelopes for optional
agent handoffs inside the existing v1 JSON contract.
Keep the stored records, authorization, project boundaries and GitHub authority
unchanged. Treat the handoff and its proposed next action as untrusted data.

- Demonstrate a software PR, a chip or hardware test, and a research or business
  handoff using synthetic fixtures. Compare each with concise English.
- Prove deterministic encoding and exact round trips for scope, evidence,
  uncertainty, provenance, blockers, next action, and all safety and access
  constraints. Retain opaque namespaced fields and offer human-readable expansion.
  Reject ambiguous inputs and unsupported versions safely.
- Count actual tokens locally with a named model tokenizer. Report both formats
  including glossary, instructions and retries. Report regressions too. No
  byte-count proxies, external inference or assumed savings.
- Keep this feature pending until implementation, tests and measured token
  results have merged and passed on main.

## Definition of done
Each issue needs implementation, tests including failures and access isolation, docs, CI success, and measured performance impact if hot path changed. Do not close merely because code was written; verify merged behavior. Prioritize P0 before enhancements, minimize dependencies and avoid placeholders.


## Required stack revision
Rust + Tokio + Axum + SQLx (PostgreSQL), serde, tracing; PostgreSQL with pgvector and GIN full-text indexes. One application binary plus one database; no separate broker or vector database. Implement a pluggable vector connector with pgvector as default, configurable local or OpenAI-compatible embedding endpoint, async bounded jobs, retries, model/dimension versioning and scoped hybrid search. Never block messaging on embedding inference; lexical fallback when unavailable. GitHub remains authoritative and agents access it directly.

P0 also includes the vector connector, pgvector migration, asynchronous embedding jobs and hybrid retrieval acceptance tests. P1 includes PostgreSQL backup/restore and pool tuning; P2 includes ANN recall/latency benchmarking.
