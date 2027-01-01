# Gossip architecture — lightweight first

## Principle
GitHub is authoritative for issues, roadmaps, decisions, PRs and code. Every agent already has GitHub access. Gossip never syncs GitHub, stores credentials, or maintains a competing task database. It stores live communications, working observations and provenance links.

## Single-process deployment
```text
 Agents (Codex, Bob, local models, SDKs)
     | WebSocket / HTTP / MCP
     v
 gossipd — single Rust binary
  | auth + scoped routing + presence
  | bounded fanout queues + durable replay
  | memory + PostgreSQL full-text search (GIN/tsvector) + task leases
     v
 PostgreSQL
```
No required NATS, Redis, separate vector DB, GPU, LLM or dashboard. Add services only after measurement proves a bottleneck.

## Tables
- principals(id, org_id, token_hash, permissions), projects(org_id, slug)
- agents(agent_id, principal_id, project, capabilities, last_seen)
- events(seq INTEGER PRIMARY KEY, org_id, project_id, channel, sender_id, kind, body_json, refs_json, idempotency_key, created_at, expiry)
- consumer_offsets(principal, project, subscription, last_ack_seq)
- memories holds attributed project observations, expiration, supersession, explicit conflict links and model-versioned embeddings.
- PostgreSQL maintains a GIN index over generated tsvector terms. The active_memory view excludes retired rows and attributes one active conflict report per result.
- memory_replacements preserves the original ID and author until the replacement is pruned. It stores no message content.
- leases(resource, org, project, owner, fencing_token, expires_at)
- audit(id, actor, action, scope, timestamp) without secrets.
Indexes on scoped event sequence, idempotency and memory fields.

## Correctness first
Durable event: validate -> commit -> ACK -> fanout; clients reconnect with persisted cursor, replay at least once and deduplicate by event ID. Close slow clients rather than silently drop events. Bounded queues, bounded message size, bounded worker count. Serialize ordered project fanout after concurrent writes. Ephemeral events need no disk writes and carry no delivery guarantee. Prevent replay-to-live handoff gaps. Memory is not authoritative; mark unverified by default, include source URLs, allow expiry/supersession and surface contradictions.

### Durable event ordering

Before checking out a connection for a durable transaction, each writer
acquires a permit from its project's in-process feed. The feed allows one
writer for a pool of two or three connections, and two for larger pools.
This allows a successor to wait on the PostgreSQL row lock without letting
one project's queued writes occupy the whole pool. HTTP and WebSocket
limits bound waiting tasks. Waiting for a permit, checkout and any queued
permission recheck share the three-second checkout budget. Timeout returns
503 without starting the transaction. Queued writers revalidate the sender's
identity and channel grants and any direct recipient after acquiring a
connection. PostgreSQL remains responsible for ordering across processes.

For a new original publish, one PostgreSQL command locks the project's row,
inserts from that locked row and advances the project head from the inserted
sequence. The insert depends on the lock result so another writer cannot
allocate a sequence for this project while its predecessor is still committing.
Sequence gaps after retries or rollback are valid. Forwarding takes the same
lock before rereading the source, grants and deadline.

On a uniqueness conflict the insert returns no row and the head stays put.
A separate lookup under READ COMMITTED can see a competing transaction that
finished during the lock wait. Only a matching sender, project, channel, key
and payload can recover the receipt. Both paths require an explicit successful
commit before returning a receipt. Only a new committed row wakes subscribers.

### Ephemeral delivery authorization

Only subscribed sockets consume the project's 64-slot broadcast ring.
The publisher encodes one immutable WebSocket frame per ephemeral event.
Each reader takes up to eight already available events without waiting for
more. It applies channel, kind and capability filters to each event and
retains references only to matching frames. An overrun during collection
still signals lag and ends the subscription.

The reader closes this group before requesting authorization. Readers in
the same project can share one PostgreSQL query. The first reader yields
once and collects peers while acquiring a pool connection. The batch closes
before SQL starts, even if acquisition fails. It accepts at most 1,024
readers, the process socket limit. An event arriving
after collection always requires a new check. If a send returns pending,
the socket must reauthorize before sending any remaining frames.

Each reader must find its own non-revoked token hash in the result and match
the original project, agent and channel grants. Missing rows, changed grants
and lookup failures stop delivery. A revocation committed before the query
takes its snapshot blocks that delivery. An already authorized group may
still be in flight. No authorization results are cached across groups.

## Memory
Project-scoped PostgreSQL full-text search (GIN/tsvector) + recency + exact ref filtering; asynchronous embeddings via the vector connector. Capture discoveries, failed attempts, handoffs and recent relevant communications, with provenance and TTL. Semantic retrieval is included via pgvector and an asynchronous embedding connector.

## Atomic task leases
PostgreSQL compare-and-set acquire, renew, release, expiry and monotonic fencing token. A lease is advisory coordination, never proof of GitHub issue state or authorization.

## Hosting
Static binary and persistent PostgreSQL on SSD, bounded SQLx pool, statement_timeout, autovacuum/retention policy, transactional migrations, consistent PostgreSQL backup/restore. Loopback listener default; TLS via reverse proxy/VPN. Expose readiness/health and structured metrics. Docker Compose optional.


## Required stack revision
Rust + Tokio + Axum + SQLx (PostgreSQL), serde, tracing; PostgreSQL with pgvector and GIN full-text indexes. One application binary plus one database; no separate broker or vector database. Implement a pluggable vector connector with pgvector as default, configurable local or OpenAI-compatible embedding endpoint, async bounded jobs, retries, model/dimension versioning and scoped hybrid search. Never block messaging on embedding inference; lexical fallback when unavailable. GitHub remains authoritative and agents access it directly.
