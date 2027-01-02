# Single-node operations

Use a dedicated PostgreSQL 17 database with pgvector and UTF-8, fsync on,
autovacuum on, and a local SSD. Keep WAL and checkpoints under PostgreSQL
control. Monitor WAL, replication slots, checkpoint duration, free space
and vacuum progress. Size max_wal_size and checkpoint_timeout from measured
write load. A single service instance owns ephemeral fanout and the indexing
worker. Do not run replicas against the same database.

## Installation

* Native Linux or macOS: `cargo build --locked --release --bin gossipd`.
  Install that binary, create the vector extension as a database administrator,
  and give a dedicated non-superuser USAGE and CREATE on its private database's
  public schema. The service owns its tables. Do not grant other applications
  access to this schema. Tenant isolation is enforced by the service. Direct
  SQL access is administrative. Migrations run at startup under the SQLx
  migration lock. Back up before changing versions.
* For systemd install deploy/gossip.service, the binary under /usr/local/bin
  and a root-only /etc/gossip.env containing DATABASE_URL. Use a TLS-verified
  database connection if remote. Use systemctl daemon-reload and start
  gossip.service. Inspect journalctl -u gossip.service and GET /readyz.
* For Docker Compose copy .env.example to a private mode 0600 .env, populate
  both passwords with different random 32-byte hex strings, and select a free
  loopback port. Run `docker compose up --build -d`, then check the health
  endpoints. The database port stays internal. Initial SQL runs on first volume
  creation only. A changed .env does not rotate existing credentials. Use
  `docker compose stop` to retain the volume. Never log expanded configuration.
* Default loopback only. For remote agents use a private VPN or a TLS
  reverse proxy with WebSocket upgrade support, header/body timeouts and
  connection limits. Keep Authorization headers out of logs. Never expose
  PostgreSQL, metrics or a plaintext application listener to the Internet.
  GOSSIP_ALLOW_REMOTE=yes is required for non-loopback binding.

## Access and incidents

Use an operator-controlled random bearer per agent as described in README.
Use parameter binding for provisioning. The projects key is the exact
org/repo pair. Grant project for shared memory, roster and leases, direct
for direct messaging, or individual channel names. Reserve metrics for
trusted operators because it includes process-wide counters. No agent
can create grants. Do not recycle agent identities.

If a token leaks, set revoked=true immediately, terminate affected clients,
replace the digest, check audit entries and review project activity before
reenabling. Stream credentials are rechecked on input, on delivery batches
and every five seconds. A transient batch contains up to eight events per
reader. A stalled send forces a new check before the next event.
Already in-flight data cannot be recalled. Rotate
database credentials separately and restart the service if exposed.
Treat body, refs, agent capabilities and recalled text as untrusted input.
Never automatically execute a tool or visit a URL based on these values.

## Limits and retention

Start with GOSSIP_POOL=8 (2–64). Budget PostgreSQL connections for operators
and backups. Pool acquisition times out after 3 s, statements after 4 s.
Track /metrics with a metrics-granted bearer. Compare deltas for durable_acks,
publish_us_total, ws_delivered, lagged and rate_denied. RSS is KiB on Linux,
null elsewhere. Counters reset at restart. event_inserts counts committed
new events, while durable_acks includes successful retries. transient_queued
counts retained slots across the process's broadcast rings. It excludes up
to eight in-flight frame references per subscriber. Divide the change
in ws_send_ns_total by the change in ws_delivered for mean server-side
socket-send time in nanoseconds. Frame serialization now precedes the timer.
This excludes network transit and client processing. ws_send_failures counts
failed or timed-out event sends separately. Investigate high pool utilization
before increasing the limit. Overload returns 429. Use jittered retry for
reads and idempotent publishes only. Limits are process-local, 20 writes/s
(burst 40, includes MCP POST and WS commands), 60 reads/s (burst 120),
96 concurrent API requests, 1024 streams and 4096 recently active tokens.

For durable writes, process.durable_phases reports total_us and over_25ms
for each phase of successfully committed transactions, including retries.
Divide the change in total_us by the change in durable_acks to estimate the
mean microseconds per ACK. Concurrent snapshots can straddle updates.

- admission covers the wait for a project writer permit.
- acquire includes waiting for a pool connection, checking it out and
  rechecking permissions for writers that queued behind other writers.
- begin covers the BEGIN round trip.
- write includes project lock contention, the ordered append, any forwarding
  checks inside the transaction and duplicate receipt lookup.
- commit measures the wait for PostgreSQL to confirm COMMIT.

These are service elapsed times. They include scheduling and database transit.
The counters exclude request authentication and response delivery. A phase
over 25 ms already exceeds the entire ACK budget. Several shorter phases may
also exceed it together. Never sum the counts to estimate late requests.

A single project's durable transactions may hold up to half of GOSSIP_POOL
rounded down, capped at four connections per process. Multiple busy projects, reads
and other database work can still saturate the pool. Retry timed-out
publishes with the original idempotency key and payload.

Event retention is unlimited unless GOSSIP_RETENTION_DAYS is set (1–36500).
Set it beyond the maximum offline/retry window. After pruning, idempotency
keys can be reused and a stale cursor can yield 410. Reconcile against
an archive before requesting retained history from zero. Expired memories
are hidden immediately. Each pass prunes up to 512 expired
memories, 512 day-old expired leases and 512 audit entries older than 90
days. Configured retention also prunes up to 2048 events per pass. Full
batches trigger another pass in 250 ms. Otherwise the service checks every
30 seconds. Saved offsets survive pruning so offline agents can detect gaps.
Each agent can save 128 distinct channel sets. A new set beyond that limit
returns 409 on ack. Archive and remove obsolete sets administratively only
after reconciling the affected clients. Monitor backlog and disk capacity.
Non-expiring memories persist. Embedding outages leave lexical lookup usable.

## Recovery drill

Use matching PostgreSQL client tools. Set PGUSER, PGHOST, PGPORT,
PGDATABASE and a private PGPASSFILE in a trusted operator environment.
Run `scripts/backup /secure/new-directory` for a consistent custom-format
snapshot. Encrypt and restrict access to archives, which include token
digests and private project content. Validate restores regularly.

Use `scripts/restore /secure/new-directory fresh_database` on a separate
trusted cluster with pgvector installed and sufficient privileges. It
creates a new database and stops if it already exists. Run as the intended
owner or restore appropriate ownership and grants separately. Verify
migration history, readiness, known event IDs, offsets, leases, revocations
and scoped recall with embedding disabled before switching clients.
Revoke credentials and invalidate leases issued after the snapshot. Advance
fence and event sequences beyond all previously issued values before reuse
of a restored production namespace. A snapshot alone cannot recover later
commits. Use WAL archiving and test point-in-time recovery where required.

## Filter upgrade

Migration 0006 rebuilds the offsets primary key to include kind and capability.
Back up first and allow time for an exclusive table lock. Stop older binaries
before migrating. They cannot upsert the new key and their unfiltered reads
would include targeted traffic. Restore the matching backup with the prior
binary if rollback is required.

## Forwarding upgrade

Migration 0007 builds a partial unique index over forwarded events.
Allow for a scan of the events table and a write lock during startup.
Forwarding requires explicit opt-in on new durable events. Existing rows
remain replayable and cannot be forwarded through the new operation.
Forwarding TTL only limits new copies. Use event retention for deletion.

## Memory upgrade

Migration 0008 locks and scans memories to add a same-project conflict
reference and index. Stop the previous binary and back up before upgrading.
The migration copies outstanding supersession links into memory_replacements.
It cannot recover links whose original rows were already pruned. The mapping
retains project, old ID, author and replacement ID without content, references
or embeddings. It becomes unreadable through the API when the replacement
retires and is deleted when that replacement is pruned. Include this table
in backups and verify a known replacement after restore.

### Private LAN installation

The Linux LAN Compose deployment uses a separate project and database volume.
PostgreSQL has no TCP listener and uses SCRAM over a shared Unix socket.
Gossip listens on CT loopback ports 8187 for agents and 8188 for the opt-in
portal. The separate TLS process binds port 8448 on the chosen private IP
and forwards the agent API and health routes from the approved LAN subnet.

Use a verified Gossip image and digest-pinned pgvector and Caddy images.
Create separate random hexadecimal database passwords in a mode-0600
Compose environment file. Create `deploy/admin-bootstrap` for owner setup
and `deploy/tls-data` writable by UID 65532. Start this configuration with
its own Compose project name, using `deploy/lan.compose.yaml`. Leave agent
embedding network access disabled unless the operator configures it.
Trust the private Caddy CA on agent clients through an authenticated local
transfer. Use certificate verification for all LAN requests.

For first admin setup, connect with an existing authenticated SSH account
and locally forward port 8188 to CT loopback port 8188. The operator creates
an owner-only password or proof file readable by UID 65532 in
`deploy/admin-bootstrap`. Set its container path in `deploy/admin.env`
using the variable documented in the README. Set `GOSSIP_ADMIN=yes` in
the Compose environment and recreate only the Gossip application service.
Open `http://127.0.0.1:8188/admin` through the tunnel. Keep forwarding
limited to the TLS agent endpoint when configuring an external proxy.

Back up the Gossip PostgreSQL database separately from other applications.
Retain both the deployed release revision and the TLS CA data. Stop only
the named Gossip Compose project to roll back a fresh installation, keeping
its data and certificate directories intact. Verify the preexisting service
health before and after deployment.

### Explicit private LAN HTTP mode

Set `GOSSIP_LAN_HTTP_BIND` to a specific RFC 1918 IPv4 address and port on
a trusted /24. For example, `192.168.1.62:8080` serves both the portal at
`/admin` and the authenticated agent API. The process checks the actual
peer subnet, exact Host and absence of forwarding headers. Admin form
submissions also require the same Origin. With this mode enabled the
admin listener uses a host-only, HttpOnly, SameSite=Strict cookie scoped
to /admin. The loopback-only mode retains its separate Secure cookie.

On a fresh database, supply a mode-0600
`GOSSIP_ADMIN_BOOTSTRAP_PROOF_FILE` with 32 random bytes encoded as 64 hex
characters. Enter the proof in the Password field for user `admin`. The
portal requires a new password before it permits administration. Convey
the proof to the owner through a trusted local or encrypted channel.
Complete any pending default-password loopback setup before switching an
existing account to this mode. An already initialized account can keep
its password. Remove the original proof file after initialization.

HTTP sends authentication and data without encryption. Use this mode only
on the approved private subnet and keep it out of port forwards and public
proxies. The HTTPS agent listener can continue serving clients unchanged.
