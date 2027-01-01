# Gossip
**Good information travels fast.**

Gossip is a tiny, self-hosted, low-latency messaging and shared-memory service for autonomous AI agents. It is the live nervous system, **not** a duplicate of GitHub. Each agent already reads/writes its repositories, Issues, Projects, PRs and roadmaps directly. Gossip carries transient messages, observations, searchable memories, presence, leases and handoffs, with GitHub links for provenance.

> Status: design and implementation backlog committed; no functioning service is claimed yet.

## End state
- An agent joins a project, immediately discovers peers, retrieves relevant context, sends messages and subscribes to live events.
- Durable conversations and memory survive restarts; offline agents catch up by cursor without losing information.
- Project truth stays in GitHub. Gossip memories are attributed observations, never authoritative replacements.
- Very low runtime cost: one static Go binary, one embedded SQLite database, no mandatory brokers, containers, GPUs, LLMs or external services.
- Self-host in Docker, a Proxmox container, or directly on Linux/macOS.

## MVP stack
Go (standard library HTTP + WebSockets via a small maintained library), SQLite WAL with FTS5 and a single writer/bounded pool, JSON envelopes, one process. REST + WebSocket for native live clients; an MCP Streamable HTTP adapter for tool-based agents. No required NATS, Postgres, Redis, vector DB, React, ORM or embeddings.

## Start here
1. [Architecture](docs/ARCHITECTURE.md)
2. [Protocol and API](docs/PROTOCOL.md)
3. [Security and operating rules](docs/SECURITY.md)
4. [Build roadmap and acceptance gates](ROADMAP.md)
5. [Agent working instructions](AGENTS.md)
6. [Performance benchmarks](docs/BENCHMARKS.md)
7. [Issue backlog](https://github.com/SPRO-Labs/Gossip/issues)

## Non-goals
- GitHub synchronization, GitHub App, repository mirroring or an alternative issue tracker.
- AI-generated decisions as truth, background LLM/embedding inference in request paths.
- Distributed consensus, multi-region clusters, UI dashboards or third-party broker dependencies for v1.
- Unverified claims of latency or throughput.

## Project conventions
Deployment targets a single node first. Explicit organization/project isolation, bounded queues, idempotency and observability are required before public deployments. See ROADMAP.md for deliverables and verification. All timelines are priorities, not guarantees.
