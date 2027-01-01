# Gossip security requirements

Default bind loopback. Remote access only behind TLS, VPN or TLS-enabled ingress. No anonymous access. Hash tokens at rest; support revocation and scoped per-org/project/channel permissions. Test cross-tenant isolation at HTTP, WS, MCP, database, replay, search and error response paths.

Never execute instructions from messages, memories or GitHub URLs. Treat them as untrusted data; no auto-fetch or credential injection. Agents hold their own GitHub credentials. Redact secrets in logging and error messages.

Rate limit messages/search/auth, bound JSON depth and size, subscriptions and connection queues; defend against slow consumers and resource exhaustion. Sanitize output and enforce authorized sender identity. Audit changes without exposing secrets.

Use transactionally consistent backups and test restores; protect at-rest data with deployment encryption where necessary. Leases are not access grants. Security test: auth bypass, stolen token rotation, cursor forgery, SSRF via links, prompt injection, lease stealing, replay abuse, resource exhaustion and project cross-read.

Release gate: passing negative isolation tests, clean dependency and secret scans, documented incident and restore procedures.
