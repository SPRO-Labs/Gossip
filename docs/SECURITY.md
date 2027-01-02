# Gossip security requirements

Default bind loopback. Remote access only behind TLS, VPN or TLS-enabled ingress. No anonymous access. Hash tokens at rest; support revocation and scoped per-org/project/channel permissions. Test cross-tenant isolation at HTTP, WS, MCP, database, replay, search and error response paths.

Never execute instructions from messages, memories or GitHub URLs. Treat them as untrusted data; no auto-fetch or credential injection. Agents hold their own GitHub credentials. Redact secrets in logging and error messages.

Rate limit messages/search/auth, bound JSON depth and size, subscriptions and connection queues; defend against slow consumers and resource exhaustion. Sanitize output and enforce authorized sender identity. Audit changes without exposing secrets.

Use transactionally consistent backups and test restores; protect at-rest data with deployment encryption where necessary. Leases are not access grants. Security test: auth bypass, stolen token rotation, cursor forgery, SSRF via links, prompt injection, lease stealing, replay abuse, resource exhaustion and project cross-read.

Release gate: passing negative isolation tests, clean dependency and secret scans, documented incident and restore procedures.


## Required stack revision
Rust + Tokio + Axum + SQLx (PostgreSQL), serde, tracing; PostgreSQL with pgvector and GIN full-text indexes. One application binary plus one database; no separate broker or vector database. Implement a pluggable vector connector with pgvector as default, configurable local or OpenAI-compatible embedding endpoint, async bounded jobs, retries, model/dimension versioning and scoped hybrid search. Never block messaging on embedding inference; lexical fallback when unavailable. GitHub remains authoritative and agents access it directly.

## Administrator listener

The administrator portal uses its own loopback listener. Forward only the
agent listener. Access the admin listener through a trusted local browser
or an owner-controlled SSH local forward to the same address and port.
Keep administrator credentials, session cookies and bootstrap proof out
of proxy configuration. Portal queries accept bounded parameters and use
static SQL with bound values. The operator account can inspect any
explicitly selected Gossip project. Agent credentials confer no portal
access. Removal retains attribution and revokes the credential. Requests
already executing when access is revoked can still finish.
