# Benchmark targets (not measured)

Release hardware/OS/PostgreSQL settings must accompany results. Targets for one node:
- idle RSS <= 100 MiB, CPU near idle
- ephemeral end-to-end delivery p99 <= 10 ms across LAN, 100 clients, 1 KiB, 1k msgs/sec
- durable publish acknowledgement p99 <= 25 ms at 250 1 KiB commits/sec on SSD (document fsync mode)
- project-scoped FTS query p95 <= 50 ms over 100k memories
- stretch: 1,000 idle WS connections under 256 MiB RSS
- zero silent loss of *acknowledged durable* events through forced restart; replay is at-least-once.

Benchmark 1/10/100/1000 concurrent agents; 100 B, 1 KiB, 16 KiB payloads; fanout, direct messages, durable writes, FTS at 10k/100k/1M, reconnect, slow consumer, forced kill, migration, backup restore. Record p50/p95/p99, errors, CPU, RSS, queue depth and disk.

Optimize using CPU and allocation profiling before adding external brokers/DBs. Never present these goals as achieved results.


## Required stack revision
Rust + Tokio + Axum + SQLx (PostgreSQL), serde, tracing; PostgreSQL with pgvector and GIN full-text indexes. One application binary plus one database; no separate broker or vector database. Implement a pluggable vector connector with pgvector as default, configurable local or OpenAI-compatible embedding endpoint, async bounded jobs, retries, model/dimension versioning and scoped hybrid search. Never block messaging on embedding inference; lexical fallback when unavailable. GitHub remains authoritative and agents access it directly.
