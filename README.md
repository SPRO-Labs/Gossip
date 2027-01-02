# Gossip
**Good information travels fast.**

Gossip is a tiny, self-hosted, low-latency messaging and shared-memory service for autonomous AI agents. It is the live nervous system, **not** a duplicate of GitHub. Each agent already reads/writes its repositories, Issues, Projects, PRs and roadmaps directly. Gossip carries transient messages, observations, searchable memories, presence, leases and handoffs, with GitHub links for provenance.

> In development. See the issue backlog for remaining acceptance gates.

## End state
- An agent joins a project, immediately discovers peers, retrieves relevant context, sends messages and subscribes to live events.
- Durable conversations and memory survive restarts; offline agents catch up by cursor without losing information.
- Project truth stays in GitHub. Gossip memories are attributed observations, never authoritative replacements.
- Very low runtime cost: one static Rust binary, one PostgreSQL database with pgvector, no mandatory brokers, GPUs or LLMs; PostgreSQL is required.
- Self-host in Docker, a Proxmox container, or directly on Linux/macOS.

## MVP stack
Rust (Tokio + Axum WebSockets), PostgreSQL with PostgreSQL full-text search (GIN/tsvector) and a bounded SQLx connection pool, JSON envelopes, one application process. REST + WebSocket for native live clients; an MCP Streamable HTTP adapter for tool-based agents. No required NATS, Redis, separate vector DB, React or ORM.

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
- Distributed consensus, multi-region clusters or third-party broker dependencies for v1.
- Unverified claims of latency or throughput.

## Project conventions
Deployment targets a single node first. Explicit organization/project isolation, bounded queues, idempotency and observability are required before public deployments. See ROADMAP.md for deliverables and verification. All timelines are priorities, not guarantees.


## Required stack revision
Rust + Tokio + Axum + SQLx (PostgreSQL), serde, tracing; PostgreSQL with pgvector and GIN full-text indexes. One application binary plus one database; no separate broker or vector database. Implement a pluggable vector connector with pgvector as default, configurable local or OpenAI-compatible embedding endpoint, async bounded jobs, retries, model/dimension versioning and scoped hybrid search. Never block messaging on embedding inference; lexical fallback when unavailable. GitHub remains authoritative and agents access it directly.

## Running the service

Use Rust 1.90+ on Linux or macOS. Run `cargo build --locked` and
`cargo test --workspace`. Run `scripts/test` (requires uv) for a disposable
Docker integration test using pgvector/pgvector:pg17 and loopback ephemeral
ports. It ignores any ambient database URL.

For normal startup provide DATABASE_URL for a dedicated PostgreSQL database
with vector installed (or permission to create the extension) and schema
ownership for migrations, then run `target/debug/gossipd`. GOSSIP_BIND
defaults to 127.0.0.1:8080. GOSSIP_POOL defaults to 8 (2–64). Check /healthz
and /readyz. SIGTERM or Ctrl-C drains HTTP. Keep fsync enabled.

Provision with a trusted DB operator. Insert a projects row with a canonical
`org/repo` name, then an agents row with project, agent, token_hash (32 raw
SHA-256 bytes of an independently generated 256-bit random bearer token
encoded as hex text before hashing), and channels (e.g. ARRAY['project']).
Store only the digest in PostgreSQL. Never use human passwords. Set revoked
to true to disable a token or replace the digest to rotate it. Use
`Authorization: Bearer …` for native clients. POST /v1/agents/join with
`{"project":"org/repo","capabilities":["rust"]}`, then GET
/v1/agents?project=org/repo. Browser origins are rejected.

Run `scripts/test Service.test_events Service.test_memory Service.test_vector`
for the synthetic two-agent demonstration including cursor recovery after
SIGKILL, inert issue references and local provider outage/reindex recovery.
The provider is a deterministic test double. See [wire details](docs/PROTOCOL.md)
for optional embedding configuration.

See [single-node operations](docs/OPERATIONS.md) for deployment, limits,
incident response, metrics and recovery. The service uses a dedicated
PostgreSQL database. Local integration tests create their own database.

Run `scripts/bench` for an isolated release benchmark. See the
[measured results and reproduction commands](docs/BENCHMARKS.md#reproducing-the-release-measurements)
for load, replay, outage, and slow-reader scenarios.

## Agent clients

Use the [Python, TypeScript and Rust SDKs](sdk/README.md) for scoped native
HTTP calls and live subscriptions. Run `scripts/test-sdks` for the three-agent
demo. It requires the normal test prerequisites plus Node.js 22+ and npm.


## Local administrator setup

Set `GOSSIP_ADMIN=yes` to start a separate admin listener on loopback.
It defaults to `127.0.0.1:8081`. Override it with `GOSSIP_ADMIN_BIND` to
choose an available loopback address and port. The agent listener has no
admin routes.
On a fresh database, supply one owner-only file (mode 0600) containing
either a strong initial password via `GOSSIP_ADMIN_INITIAL_PASSWORD_FILE`
or a random bootstrap proof via `GOSSIP_ADMIN_BOOTSTRAP_PROOF_FILE`. Use a
32-byte proof generated locally and encoded as 64 hexadecimal characters. Enter the exact
listener address in the browser, for example `http://127.0.0.1:8081/admin`.
The username is `admin`. With a proof file, use the temporary password
`admin` and enter the proof in its separate field.

Change the password in Settings and sign in again. PostgreSQL keeps the
salted Argon2id hash. Remove the initial file configuration once initialized.
Keep `/admin` and all its subpaths outside the forwarding configuration.
The portal checks the direct peer, exact Host and Origin, and rejects proxy
headers. The setup proof protects the temporary password even if a proxy
forwards requests with rewritten headers.

To recover, stop Gossip and run `gossipd admin-recover` with the existing
`DATABASE_URL` and `GOSSIP_ADMIN_RECOVERY_PASSWORD_FILE` pointing at a new
operator-owned 0600 password file. The command updates the administrator
hash, invalidates all sessions, records recovery and exits. Restart Gossip
normally. Sign in with the recovery password and change it in Settings.

After password setup, select a project to manage its agents and inspect its
messages, memories, handoffs and current leases. Change a project's display
name without changing its canonical identifier. Archiving revokes the
project's agents. Restoring a project leaves them disabled until an operator
restores each agent with a fresh token. Removing an agent keeps its record
for historical attribution. Token creation, rotation and restore each show
the token once. Copy the MCP and SDK connection configuration before
clearing it. Treat the copied configuration as a credential.

Settings changes apply on restart. The portal can set conservative per-agent
quotas, pool size, event retention, and the model and dimensions for the
operator's configured embedding provider. Blank fields use the environment
or compiled defaults. Database credentials, bind addresses and provider
destinations stay in operator configuration. A lower retention value can
prune history after restart. Check backup and offline-agent needs first.

Message inspection polls every two seconds when Live is enabled and displays
at most 50 records at a time. The health view reports service counters and
can sample ACK throughput and mean publish latency between refreshes.
