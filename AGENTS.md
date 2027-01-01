# Gossip coding agent instructions

Build the smallest correct, secure, fast messaging/shared-memory network as quickly as practical. Read README, ROADMAP, architecture and active GitHub Issues before coding. GitHub is the project's source of truth; each agent already has GitHub access. Never build a GitHub App, webhook sync, mirror or competing issue tracker into Gossip.

Stack: Rust, PostgreSQL with pgvector, HTTP/WebSocket, MCP adapter after native core. One-process deployment. No mandatory NATS, Redis, separate vector DB, GPU, LLM, UI or Docker.

Before work, claim an issue in GitHub and coordinate with other active agents; use Gossip leases after available. Keep PRs small and linked to their issues. Prioritize P0 vertical slice, then P1 security/reliability, then P2 performance/features. Solve obstacles, test and benchmark; don't declare impossible without evidence, but don't pretend unverified work works.

Invariants: durable ACK after commit; bounded queues and memory; no silent loss; at-least-once replay, deduplication, no replay/live gap; scoped isolation on all interfaces; untrusted messages and memories have no authority; optional TTL/supersession/provenance; no misleading performance claims.

Before merging: cargo test --workspace, concurrency/integration tests, authZ negative tests, replay/crash tests and docs updated. Profile before adding dependencies. GitHub task status must reflect verified implementation, never an agent assertion.


## Required stack revision
Rust + Tokio + Axum + SQLx (PostgreSQL), serde, tracing; PostgreSQL with pgvector and GIN full-text indexes. One application binary plus one database; no separate broker or vector database. Implement a pluggable vector connector with pgvector as default, configurable local or OpenAI-compatible embedding endpoint, async bounded jobs, retries, model/dimension versioning and scoped hybrid search. Never block messaging on embedding inference; lexical fallback when unavailable. GitHub remains authoritative and agents access it directly.


## Autonomous integration
Review and test each small PR in dependency order. Merge through GitHub when
checks and branch rules permit. Verify the remote main SHA and rerun acceptance
there before closing linked issues. Close a milestone only after its entire exit
gate passes. Resolve blockers before opening more dependent PRs. Never bypass
protections, fabricate approvals, rewrite history or overwrite collaborators.
