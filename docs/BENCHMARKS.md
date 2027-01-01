# Benchmark targets (not measured)

Release hardware/OS/SQLite settings must accompany results. Targets for one node:
- idle RSS <= 100 MiB, CPU near idle
- ephemeral end-to-end delivery p99 <= 10 ms across LAN, 100 clients, 1 KiB, 1k msgs/sec
- durable publish acknowledgement p99 <= 25 ms at 250 1 KiB commits/sec on SSD (document fsync mode)
- project-scoped FTS query p95 <= 50 ms over 100k memories
- stretch: 1,000 idle WS connections under 256 MiB RSS
- zero silent loss of *acknowledged durable* events through forced restart; replay is at-least-once.

Benchmark 1/10/100/1000 concurrent agents; 100 B, 1 KiB, 16 KiB payloads; fanout, direct messages, durable writes, FTS at 10k/100k/1M, reconnect, slow consumer, forced kill, migration, backup restore. Record p50/p95/p99, errors, CPU, RSS, queue depth and disk.

Optimize using CPU and allocation profiling before adding external brokers/DBs. Never present these goals as achieved results.
