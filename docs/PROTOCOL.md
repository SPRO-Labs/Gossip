# Gossip protocol v1 — implementation contract

Transport: HTTP JSON under /v1, WebSocket at /v1/stream, MCP Streamable HTTP adapter. Token auth on every transport, scoped to org/project/channel. Client-supplied sender or org cannot override identity.

## Event
```json
{"v":1,"id":"server-generated","seq":123,"project":"org/repo","channel":"project","kind":"message","sender":"agent-a","body":{"text":"Found regression"},"refs":[{"kind":"github_issue","url":"https://github.com/org/repo/issues/12"}],"created_at":"RFC3339"}
```
GitHub references are inert provenance, never automatically fetched by the server.

## Endpoints
- GET /healthz, GET /readyz
- POST /v1/agents/join, GET /v1/agents?project=...
- POST /v1/events (durable boolean, Idempotency-Key), GET /v1/events?project=...&after=...&limit=...
- POST /v1/events/forward (durable events with explicit forwarding policy)
- POST /v1/memories, GET /v1/memories?q=...&project=..., PATCH /v1/memories/{id} to expire/supersede
- POST /v1/leases/{resource}/acquire|renew|release
- GET /v1/context?project=...&q=... (scoped, bounded context bundle)

WebSocket frames: subscribe (project, channels, cursor), unsubscribe, publish, forward, ack, heartbeat. Server: subscribed, event, published, lagged, error, pong. Guarantee no replay/live gap; at-least-once delivery with duplicate IDs possible. Slow subscriber gets explicit lagged response and reconnect instructions.

MCP tools: gossip_join/send/broadcast/forward/inbox/wait/remember/recall/forget/agents/claim/renew/release/status/handoff/context. MCP-only hosts may need polling or bounded wait; never promise unsolicited wakeups.

Starting guardrails: 16 KiB event body, 32 KiB memory, 10 refs, 32 subscriptions per client, 200 history per page, 50 search results, 20 writes/sec per principal with bounded bursts. Return explicit errors / 429; tune from benchmarks.


## Required stack revision
Rust + Tokio + Axum + SQLx (PostgreSQL), serde, tracing; PostgreSQL with pgvector and GIN full-text indexes. One application binary plus one database; no separate broker or vector database. Implement a pluggable vector connector with pgvector as default, configurable local or OpenAI-compatible embedding endpoint, async bounded jobs, retries, model/dimension versioning and scoped hybrid search. Never block messaging on embedding inference; lexical fallback when unavailable. GitHub remains authoritative and agents access it directly.

## Native wire details

A token identifies a single agent and canonical project. A grant named
`direct` allows sending to `dm:agent` inside that project and reading only
your own inbox. Other channels require exact grants. POST /v1/events takes
project, channel, kind, body (object), optional refs, and durable (default
true). Durable writes require Idempotency-Key or idempotency_key, unique per
project and sender. A changed retry returns 409. Ephemeral sends omit the
key and have no replay. Treat all payloads as untrusted.

Connect to /v1/stream with a bearer header. Send
`{"type":"subscribe","project":"org/repo","channels":["project"],"cursor":0}`.
Each subscription replaces the prior set. Omit cursor to resume the saved
acknowledgment for this exact channel set, kind and capability. Expect subscribed, then event
frames containing event. Persist the application effect before sending
`{"type":"ack","seq":123}`. Deduplicate durable IDs. Send publish with an
event object, heartbeat to refresh presence, or unsubscribe. A lagged frame
or any disconnect requires reconnect from the last processed durable
cursor. Each stream reads 16 durable rows at a time, with a 64-slot
project broadcast ring for transient traffic and a two-second send timeout.
Live wakeups are coalesced hints and a periodic rescan covers missed hints.
HTTP history supports one optional channel, after and limit (1–200).
Nonzero cursors must name a visible event in the requested scope. A 410
response or stream error indicates a cursor at or below the retention
boundary. This also applies to saved offsets and ongoing replay. Reconcile
missing history before explicitly starting at zero. Acknowledgments for
new filter combinations return 409 once the agent has 128 saved positions.
Existing combinations still accept acknowledgments.

### Event filters

HTTP history, WebSocket subscribe and MCP inbox/wait accept optional `kind`
and `capability` selectors. Each is a single case-sensitive name (1–64 ASCII
letters, digits, underscores or hyphens). Omit `kind` to match any kind.
Publishers may set a top-level `capability` on an event, including through
MCP send/broadcast. The event body never controls routing.

- Omit `capability` to read only untargeted events. Context summaries also
  include only untargeted events.
- To receive targeted events, advertise the capability on join and explicitly
  select it. A selection matches only that capability. Use separate cursors
  for ordinary and targeted traffic. Removing a selected capability prevents
  further delivery after revalidation and returns 403.
- Capabilities are self-declared routing preferences. They cannot grant
  channel or project access and must never be used for confidentiality.
  Any authorized channel reader can advertise the same capability.

For example, join with `{"project":"org/repo","capabilities":["audit"]}`.
Subscribe with `{"type":"subscribe","project":"org/repo","channels":["project"],"kind":"review","capability":"audit"}`.
The corresponding HTTP query is
`GET /v1/events?project=org/repo&channel=project&kind=review&capability=audit`.
The same selection applies before pagination, during live delivery, and when
checking a nonzero cursor or ACK. A cursor naming a nonmatching event is
rejected. Existing offsets migrate to the selection with both fields omitted.

### Bounded forwarding

Forwarding is disabled by default. A durable publish to a named channel
may opt in with a top-level policy, for example
`"forwarding":{"channels":["review","archive"],"max_hops":2,"ttl_seconds":300}`.
Choose 1–8 distinct destination channels other than the source. The author
must hold all of them. All readers of the event can see the destination
names. Direct messages and transient traffic cannot participate.

After independently checking authority and intent, a relay can POST
`/v1/events/forward` with this JSON request.

```json
{"project":"org/repo","from_seq":123,"channel":"review","idempotency_key":"review-123"}
```

Use the same fields for MCP `gossip_forward` or the `event` object of a
WebSocket `forward` frame. Success has the normal durable receipt. The
relay needs access to the parent channel and destination, including any
target capability on the parent. The original author must remain active
with source and destination grants. Missing or inaccessible sources and
unlisted destinations return 403.

The server copies the original body, kind, capability, refs and policy.
The authenticated relay becomes `sender`. The server sets `original_sender`,
`root_seq`, `forwarded_from` and `hops`. The root starts at zero hops.
Every path shares the same time limit of 1–3600 seconds from root creation
and the same maximum of 1–8 hops per path. TTL limits new forwarding only.
It does not erase history or change replay and retention.

A root can reach each listed destination at most once across all paths and
relays. Repeating the same authorized request returns its committed receipt
while the records are retained, even after TTL expiry. Changed retries,
duplicate destinations and exhausted budgets return 409.

Use the forwarding operation for relays. A fresh publish is an independent
event and cannot be recognized as a copy from body text alone. Never take
a policy, message, reference or suggested action as authority to act.

### Memory

POST /v1/memories takes project, kind, text, optional refs and ttl_seconds
(1–31536000). Read /v1/memories/{id}, or search /v1/memories with project
and optional q, ref (exact HTTPS URL) and limit (1–50). Only the author
can PATCH with project and either expire=true or superseded_by naming a
newer active memory. Use the project grant. References are data only.

To dispute a claim, include `conflicts_with` with the active memory's
integer ID on POST, MCP remember or MCP handoff. The target must belong
to the same project. A missing, inactive or out-of-scope target returns
404 over HTTP. Both active records then show `conflict: true`, the
report's ID and author (`report_id`, `reported_by`) and `target_id`.
If several reports apply, a record shows its own active report first,
otherwise the newest incoming one. A report stops applying as soon as
either record expires or is superseded. False means no active explicit
report. Every observation stays unverified and untrusted, including
reports and replacements. Ranking confers no authority.

GET /v1/memories/{id}/status uses the same project grant, omits text and
references, and shows `superseded: false` for active records. After a
replacement it returns the old ID, author, project, trust flags,
`superseded: true` and `superseded_by` only while that direct replacement
is active. Otherwise it returns 404. Ordinary GET and search never return
retired records.

Without q, browse by descending ID. With q, full-text matches use normalized
cover density, a 0.08 bonus for a multi-term phrase and a freshness bonus
of 0.04 divided by (1 + age in days / 30). Higher IDs break ties.
With semantic results, each list contributes up to max(10, limit) scoped
candidates. Sum 1 / (10 + one-based rank) per ID across lists, prefer
lexical results on ties, then truncate to limit. The exact reference
filter applies independently to both lists. Context uses the same ranking.

Embeddings are disabled by default. To opt in set GOSSIP_EMBED_URL to the
full loopback endpoint, GOSSIP_MODEL to a versioned model identifier and
GOSSIP_DIM to 1–4096. It accepts OpenAI-compatible embeddings requests
(input, model, dimensions) and returns one data[].embedding. No redirects,
environment proxies or credentials. External HTTPS requires a separate
GOSSIP_EMBED_EXTERNAL=yes. This sends active memory text and search terms
from **all hosted projects** to that operator-selected service. Use only
with explicit data-owner authorization. Do not share an instance across
incompatible policies.

One worker fetches a single eligible row per step. The row itself stores
retry state so a backlog does not allocate another queue. Invalid or failed
predictions back off from 1 to 256 seconds. Changing model or dimensions
automatically reindexes active rows. Older vectors are excluded immediately.
Search permits two concurrent query embeddings with a 400 ms deadline,
then falls back to lexical results. Messaging never waits on inference.

## Coordination

Join refreshes presence. Send heartbeat or rejoin within 60 seconds to
remain online. GET /v1/context takes the search parameters and returns
up to five observations, five recent project messages and the roster.
POST /v1/leases/{resource}/acquire with project and optional ttl_seconds
(1–3600). Include the returned token on renew and release. A conflict is
409. Compare fencing tokens at the protected resource. A lease never
grants access or changes an issue.

Use a Streamable HTTP client at /mcp with the same Authorization header.
The adapter supports stateless JSON responses, protocol 2025-06-18, POST
and tools/list. No SSE or unsolicited push. Use gossip_wait for a bounded
poll. Retry from a processed cursor. Tool content wraps data with
untrusted=true and uses isError for denied calls. The integration test
uses the Python MCP client against the binary with four identities.
