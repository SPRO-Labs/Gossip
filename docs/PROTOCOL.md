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
- POST /v1/memories, GET /v1/memories?q=...&project=..., PATCH /v1/memories/{id} to expire/supersede
- POST /v1/leases/{resource}/acquire|renew|release
- GET /v1/context?project=...&q=... (scoped, bounded context bundle)

WebSocket frames: subscribe (project, channels, cursor), unsubscribe, publish, ack, heartbeat. Server: subscribed, event, published, lagged, error, pong. Guarantee no replay/live gap; at-least-once delivery with duplicate IDs possible. Slow subscriber gets explicit lagged response and reconnect instructions.

MCP tools: gossip_join/send/broadcast/inbox/wait/remember/recall/forget/agents/claim/renew/release/status/handoff/context. MCP-only hosts may need polling or bounded wait; never promise unsolicited wakeups.

Starting guardrails: 16 KiB event body, 32 KiB memory, 10 refs, 32 subscriptions per client, 200 history per page, 50 search results, 20 writes/sec per principal with bounded bursts. Return explicit errors / 429; tune from benchmarks.


## Required stack revision
Rust + Tokio + Axum + SQLx (PostgreSQL), serde, tracing; PostgreSQL with pgvector and GIN full-text indexes. One application binary plus one database; no separate broker or vector database. Implement a pluggable vector connector with pgvector as default, configurable local or OpenAI-compatible embedding endpoint, async bounded jobs, retries, model/dimension versioning and scoped hybrid search. Never block messaging on embedding inference; lexical fallback when unavailable. GitHub remains authoritative and agents access it directly.
