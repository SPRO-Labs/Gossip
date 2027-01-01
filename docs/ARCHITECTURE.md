# Gossip architecture — lightweight first

## Principle
GitHub is authoritative for issues, roadmaps, decisions, PRs and code. Every agent already has GitHub access. Gossip never syncs GitHub, stores credentials, or maintains a competing task database. It stores live communications, working observations and provenance links.

## Single-process deployment
```text
 Agents (Codex, Bob, local models, SDKs)
     | WebSocket / HTTP / MCP
     v
 gossipd — single Go binary
  | auth + scoped routing + presence
  | bounded fanout queues + durable replay
  | memory + FTS5 + task leases
     v
 SQLite (WAL, indexed events, memories, leases)
```
No required NATS, PostgreSQL, Redis, vector DB, container runtime, GPU, LLM or dashboard. Add services only after measurement proves a bottleneck.

## Tables
- principals(id, org_id, token_hash, permissions), projects(org_id, slug)
- agents(agent_id, principal_id, project, capabilities, last_seen)
- events(seq INTEGER PRIMARY KEY, org_id, project_id, channel, sender_id, kind, body_json, refs_json, idempotency_key, created_at, expiry)
- consumer_offsets(principal, project, subscription, last_ack_seq)
- memories(id, org_id, project, author, kind, text, refs_json, verification_state, created_at, updated_at, expires_at, superseded_by)
- memories_fts via SQLite FTS5, transactionally kept in sync
- leases(resource, org, project, owner, fencing_token, expires_at)
- audit(id, actor, action, scope, timestamp) without secrets.
Indexes on scoped event sequence, idempotency and memory fields.

## Correctness first
Durable event: validate -> commit -> ACK -> fanout; clients reconnect with persisted cursor, replay at least once and deduplicate by event ID. Close slow clients rather than silently drop events. Bounded queues, bounded message size, bounded worker count. Serialize ordered project fanout after concurrent writes. Ephemeral events need no disk writes and carry no delivery guarantee. Prevent replay-to-live handoff gaps. Memory is not authoritative; mark unverified by default, include source URLs, allow expiry/supersession and surface contradictions.

## Memory
Project-scoped FTS5 + recency + exact ref filtering; no required embeddings. Capture discoveries, failed attempts, handoffs and recent relevant communications, with provenance and TTL. Optional semantic search only if retrieval evaluation justifies cost.

## Atomic task leases
SQLite compare-and-set acquire, renew, release, expiry and monotonic fencing token. A lease is advisory coordination, never proof of GitHub issue state or authorization.

## Hosting
Static binary and persistent SQLite file on local SSD, WAL, busy_timeout, checkpoint/retention policy, transactional migrations, consistent SQLite backup/restore. Loopback listener default; TLS via reverse proxy/VPN. Expose readiness/health and structured metrics. Docker Compose optional.
