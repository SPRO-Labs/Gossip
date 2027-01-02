# Benchmark targets and measurements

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

## Reproducing the release measurements

Run these commands from the checkout root, one at a time, with Rust, Docker,
uv, and the ps utility available. Each invocation builds the release binary,
creates a separate disposable PostgreSQL instance, uses synthetic tokens and
loopback ports, and cleans up its own fixture. It ignores the caller's database
and embedding configuration. Allow enough file descriptors for the idle run.
The largest dataset used about 461 MB for the database alone.

```sh
scripts/bench --clients 1 --bytes 100 --rows 1000000 --samples 30
scripts/bench --clients 10 --bytes 16384 --rows 10000 --samples 30 --extras
scripts/bench --clients 100 --bytes 1024 --rows 100000 --samples 250
scripts/bench --clients 1000
scripts/bench --clients 100 --samples 100 --rows 10000 --profile
```

Output is newline-delimited JSON. Redirect stdout to save a run. The harness
stops on the first unexpected failure, records a failure row and exits nonzero.
The 1,000-client mode measures idle sockets only. Other modes rotate HTTP
publishers across agent identities and read all WebSocket subscribers in
sequence before sending another ephemeral message. Latency includes the Python
client, fresh HTTP requests and JSON parsing. Durable tests close those sockets,
use up to 16 publishing threads, pace requests at min(250, 18 × agents) per
second, then kill gossipd and compare every receipt with ordered HTTP replay.
The database remains running. Percentiles use nearest rank. At 30 samples,
p99 is the maximum. CPU and RSS are gossipd snapshots from ps, excluding the
database and clients. These runs are short diagnostics on a shared machine.

## Measured 2027-01-01

Service revision `b858646`, Rust 1.90.0 release, Python 3.13.17 with
websockets 17.4, Apple M1 with 16 GiB RAM, macOS 26.5.2. PostgreSQL 17.12
arm64 and pgvector 1.0.0 ran under Docker Desktop, one CPU, 384 MiB memory
limit, shared_buffers 32 MB, fsync and synchronous_commit on, default SQLx
pool of 8. All message sizes refer to the compact JSON body in bytes.
The storage path was a Docker-managed volume. LAN performance and sustained
SSD throughput remain unverified.

| Operation | Agents | Bytes | Samples | p50 ms | p95 ms | p99 ms | Ops/s | RSS KiB | CPU % |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Ephemeral to last reader | 1 | 100 | 30 | 4.758 | 8.048 | 43.914 | 18.0 | 10,096 | 1.9 |
| Durable HTTP ACK | 1 | 100 | 30 | 9.259 | 12.429 | 15.829 | 18.5 | 9,952 | 1.7 |
| Ephemeral to last reader | 10 | 16,384 | 30 | 3.451 | 3.902 | 11.661 | 179.4 | 12,720 | 11.8 |
| Durable HTTP ACK | 10 | 16,384 | 30 | 3.986 | 8.682 | 9.438 | 179.5 | 12,880 | 14.6 |
| Ephemeral to last reader | 100 | 1,024 | 250 | 20.931 | 27.974 | 57.402 | 45.2 | 24,016 | 40.8 |
| Durable HTTP ACK | 100 | 1,024 | 250 | 2.686 | 19.241 | 53.390 | 249.4 | 24,640 | 10.5 |

The three runs above had zero request errors. Startup including migrations on
an empty database took 374.991, 401.732 and 394.638 ms respectively. After
SIGKILL, restart and complete replay took 54.796, 39.329 and 47.513 ms.
All 310 durable IDs were recovered. The 100-agent run missed the 25 ms
durable p99 target. Fanout exceeded 10 ms p99 even at 45.2 messages/s.
This closed-loop test cannot certify the 1,000 messages/s LAN target.
In the separate idle run, RSS rose from 9,104 KiB at startup to 141,472 KiB
with 1,000 open subscriptions after six seconds, below the 256 MiB target.
The CPU snapshot then was 0.0%. Longer soak testing remains necessary.

| Scoped HTTP full-text search | Samples | p50 ms | p95 ms | p99 ms | DB bytes | RSS KiB | CPU % |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 10,000 memories | 30 | 2.725 | 4.531 | 4.965 | 13,170,355 | 11,728 | 6.5 |
| 100,000 memories | 100 | 4.637 | 6.906 | 7.564 | 55,236,275 | 10,064 | 9.2 |
| 1,000,000 memories | 30 | 9.246 | 24.560 | 43.625 | 461,158,067 | 9,072 | 3.2 |

Each term matches one row in 1,000. Searches returned results with zero errors.
The 100k p95 was below 50 ms. EXPLAIN ANALYZE of the scoped term predicate
showed a sequential scan at 10k and a GIN bitmap scan at 100k and 1M.
The separate 100k-run vector fixture used 10,000 synthetic 16-dimensional
vectors and 30 queries excluding the query row. Server-side cosine top-10
p50/p95/p99 was 1.548/1.615/1.718 ms exact and 0.218/0.303/0.589 ms with
an HNSW index and sequential scans discouraged. Recall@10 was 300/300.
This isolated fixture does not measure the service's filtered hybrid search
or establish recall for production embeddings.

### Failure and recovery exercises

The extras run used 16 KiB direct WebSocket publishes between two agents.
For 30 messages per mode, sender ACK p50/p95/p99 was 4.385/7.256/7.854 ms
ephemeral and 10.521/15.147/16.032 ms durable. Time through reading the
recipient frame after the ACK was 6.282/9.591/9.738 ms and
14.310/20.754/24.941 ms respectively. All 60 arrived.

A deliberately stalled reader filled the ring to 64 observed slots.
One socket send failed and the queue drained to zero. All 400 ephemeral HTTP
publishes succeeded with p50/p95/p99 of 1.863/2.779/7.027 ms. No delivery
guarantee applies to those transient messages. The snapshot took 230.610 ms
and restoration into a fresh database took 290.894 ms. Counts and maximum
IDs matched for events and memories. With a local provider returning HTTP 503,
30 durable publishes measured 8.791/12.395/14.189 ms and 30 lexical fallback
queries measured 5.423/7.191/8.596 ms, with no service errors.

### Single-node decision

Keep PostgreSQL as the only persistent service. The profile command loads
pg_stat_statements in the disposable database only. It counted 10,101
identity lookups during 100 broadcasts to 100 readers, including one
metrics read. Their PostgreSQL execution time totaled 100.293 ms.
The profile delivered 10,000 frames at 43.5 broadcasts/s. This points to
repeated authorization round trips as a candidate for batching. Test that
change with immediate revocation, channel changes and project boundaries.
The Python reader and connection setup also contribute to latency.

A broker would still need scoped delivery, fencing, and recovery after a
commit succeeds but notification fails. A second vector store would require
separate reindex, expiration and restore coordination. Neither cost is
justified by these samples. Before revisiting scaling, isolate the load driver
on another host, profile CPU and allocations, and repeat sustained workloads.
If fanout still dominates, an optional notifier could carry project-scoped
high-water marks only. Subscribers would reauthorize and replay from the
same durable log. Keep inference asynchronous and evaluate filtered recall
by model and tenant before selecting any alternative vector backend.

### Batched ephemeral authorization, 2027-01-01

Compared baseline `6e5fe95` and batched `8e1c4b7` on the same loopback setup
described above. Run `scripts/bench --clients 100 --samples 250 --rows 10000 --profile`
on each revision, then repeat in reverse order. The profile counts both
individual and batched identity queries, including publisher lookups, the
metrics sample and periodic checks. Each run delivered 25,000 frames with 1 KiB JSON bodies
without observed lag or send failure. The table follows execution order.

| Revision | Broadcasts/s | Last reader p50 / p95 / p99 ms | Identity queries | RSS KiB | CPU % | Durable ACK p99 ms | ACKs/s |
| --- | ---: | --- | ---: | ---: | ---: | ---: | ---: |
| Baseline | 33.0 | 22.687 / 73.910 / 139.680 | 25,351 | 23,664 | 27.9 | 27.464 | 249.6 |
| Batched | 208.7 | 4.470 / 6.051 / 12.416 | 783 | 24,208 | 38.6 | 104.435 | 249.7 |
| Batched | 217.0 | 4.455 / 5.696 / 9.699 | 787 | 24,896 | 42.1 | 28.932 | 244.6 |
| Baseline | 36.1 | 21.082 / 60.243 / 182.948 | 25,351 | 23,632 | 31.3 | 23.714 | 249.8 |

Fanout used fewer database round trips in both pairs. The CPU and RSS
snapshots during fanout were higher. A shorter 100-sample profile measured
10,101 versus 309 identity queries and 51.020 versus 6.718 ms last-reader
p99. The closed-loop Python client cannot demonstrate 1,000 broadcasts/s
on a LAN. One longer batched run also exceeded 10 ms at the lower rate.

The separate durable phase closes all subscribers before writing. Both
250-sample batched runs missed the 25 ms target and had worse tail latency
than their baselines. The 100-sample runs measured 6.645 ms baseline and
4.715 ms batched durable p99. This change leaves the commit path intact.
The source of the variation remains unresolved. Profile commit and pool
waits separately before drawing conclusions about durable latency.
All runs recovered every acknowledged ID after forced restart.

The 10-client 16 KiB extras command above also passed. The stalled socket
reached 64 sampled slots, timed out once and left zero queued frames after
400 successful publishes. Direct ephemeral delivery p99 was 93.592 ms in
30 samples. Direct durable delivery p99 was 16.307 ms. These small samples
include the sender's wait for its receipt and cannot establish a direct
delivery latency guarantee.

### Capability routing, 2027-01-01

Run `scripts/bench --clients 100 --samples 250 --rows 10000 --profile --filtered`
on the same loopback setup. With service revision `9e9d775`, all 100 synthetic
agents advertised two capabilities. Each subscribed to one capability and
the same event kind. Alternating 1 KiB messages went to 50 readers each.
The harness checks each numbered body and capability and then checks the
next frame on every socket for a heartbeat response.

All 12,500 intended frames arrived, with zero unexpected frames or send
failures. Last-reader p50/p95/p99 was 3.324/5.804/8.802 ms at 263.8 publishes/s.
Service RSS was 24,080 KiB and CPU was 32.2% at sampling. The profile counted
684 identity queries. The separate unfiltered durable phase measured
3.078/4.852/7.852 ms at 250.0 ACKs/s and recovered 250/250 IDs on restart.
This short test halves the intended audience per message. It cannot establish
full broadcast performance, sustained durable latency or LAN throughput.

### Forwarding, 2027-01-01

Run `scripts/bench --clients 10 --bytes 16384 --samples 30 --rows 10000 --extras`.
For service revision `9fdbe1d` on the loopback setup above, the harness
created 30 distinct durable roots. A second agent forwarded each to a
permitted channel, with one hop allowed and a 60-second deadline. HTTP
forward ACK p50/p95/p99 was 8.178/12.393/13.824 ms, excluding the original
publish. All 30 copies replayed with the expected root, sequence, body and
hop count. RSS was 13,328 KiB and sampled CPU was 3.6%. The cumulative
socket failure came from the preceding stalled-reader test. No forwarding
request failed. The run was paced at up to 18 pairs/s and p99 is the maximum.

The 100-client filtered profile above on this revision delivered 12,500
frames at 278.2 publishes/s with p99 of 5.983 ms. Its separate durable
phase measured 5.517 ms ACK p99 at 249.6 ACKs/s and recovered 250/250 IDs
after a forced restart. The same commands on the preceding revision
`c51c77b` gave 26.766 ms filtered p99 and 26.091 ms durable p99. The
variation between short runs prevents a causal speedup claim.

### Memory ranking, 2027-01-01

Build release binaries for baseline `6b7cf69` and candidate `8a01add` on
the loopback setup above. Keep the baseline separately and run
`python3 tests/retrieval.py --baseline /path/to/old/gossipd --check` from
the candidate checkout. Omit --baseline for the single-build CI check.

The fixture contains 10,000 unrelated notes and two matches for each of
12 queries. Four favor terms in order, four favor a newer observation
inserted before an older one and four control for proximity. The test
clones the baseline database, migrates the copy and alternates which
build receives each HTTP query first. One warm-up round precedes ten
timed rounds per build. RSS is the maximum of 11 process samples.

Each pair improved first-place hits from 4/12 to 12/12 and mean reciprocal
rank from 0.6667 to 1.0000. The labels encode specific preferences. This
test covers lexical retrieval only. The integration suite separately tests
hybrid ranking, model changes, attribution and fallback with a local stub.

| Pair | Build | p50 / p95 / p99 ms, 120 queries | RSS KiB |
| --- | --- | --- | ---: |
| 1 | Baseline | 4.681 / 15.075 / 25.030 | 9,616 |
| 1 | Candidate | 4.807 / 19.735 / 95.070 | 10,016 |
| 2 | Baseline | 2.869 / 5.326 / 8.082 | 10,576 |
| 2 | Candidate | 2.944 / 6.008 / 17.396 | 10,464 |
| 3 | Baseline | 4.257 / 23.936 / 32.520 | 10,528 |
| 3 | Candidate | 4.230 / 22.860 / 35.115 | 10,480 |

Separate `scripts/bench --clients 10 --samples 120 --rows 100000` runs
use 100 single-term queries per build with 100 matches each. All 400
succeeded. Rows follow execution order.

| Build | p50 / p95 / p99 ms | RSS KiB | CPU % | Database bytes |
| --- | --- | ---: | ---: | ---: |
| Baseline | 7.434 / 18.101 / 23.462 | 9,856 | 3.3 | 55,072,435 |
| Candidate | 5.082 / 25.028 / 50.904 | 9,696 | 2.5 | 55,072,435 |
| Candidate | 4.740 / 6.767 / 9.662 | 9,728 | 10.3 | 55,072,435 |
| Baseline | 6.947 / 12.262 / 22.083 | 9,824 | 4.8 | 55,064,243 |

Both candidate 100k runs met the 50 ms p95 target. Median paired latency
changed by at most 0.126 ms and sampled RSS rose by at most 400 KiB.
Paired p99 was higher in all three runs, particularly in the first pair.
These short shared-host measurements cannot rule out a tail regression.

### Paced durable writes and restart replay, 2027-01-01

Run `scripts/bench --clients 100 --bytes 1024 --samples 1000 --rows 10000`.
The harness schedules durable publishes at fixed intervals, keeping at most
min(16, clients) jobs outstanding. A late start keeps its original due time.
The scheduler catches up when workers become free. This can produce bursts.
The rate is completed ACKs divided by time from the first deadline through
the last response. It includes time waiting for workers.

- `durable_dispatch` measures delay from scheduled time until the client
  starts the HTTP call, including scheduling and worker contention.
- `durable_http` preserves the request-to-ACK measurement, including client
  serialization and response parsing.
- `durable_scheduled_ack` measures each ACK from its original scheduled time.
  This includes backlogs hidden by timing HTTP calls alone. Compute percentiles
  directly on this series. Adding component percentiles gives a different result.

The service must return a durable receipt with a unique positive sequence
and matching string ID. After SIGKILL, the client reads ordered pages through
an empty final page. It matches each sequence to the original publisher,
project, channel, kind and numbered fixed-size body, even when requests
commit out of submission order. The final check also requires untrusted
records. Run `python3 tests/test_durable_bench.py` for synthetic delays,
malformed receipts, duplicate IDs and corrupt or incomplete replay.

The runs below used service `3c57b57` on the release loopback setup above,
with fsync and synchronous_commit on. Each scheduled 1,000 writes targeting
250/s after closing the 100 subscribers. All latency columns show p50 / p95 /
p99 in ms. RSS and CPU are service snapshots after the durable phase.

| Run | Dispatch | HTTP ACK | Scheduled ACK | ACKs/s | RSS KiB | CPU % | Restart and replay ms |
| --- | --- | --- | --- | ---: | ---: | ---: | ---: |
| 1 | 38.908 / 611.730 / 655.923 | 32.169 / 150.964 / 354.964 | 110.776 / 678.894 / 721.273 | 224.1 | 24,864 | 15.9 | 92.263 |
| 2 | 0.681 / 60.143 / 86.507 | 5.682 / 86.417 / 144.554 | 6.458 / 129.192 / 156.651 | 249.9 | 24,528 | 10.7 | 110.606 |
| 3 | 0.735 / 2.024 / 2.622 | 4.657 / 25.050 / 41.195 | 5.631 / 25.980 / 41.405 | 249.4 | 10,784 | 16.2 | 174.621 |

All three runs missed 25 ms p99, even when counting HTTP alone.
The driver fell behind most in run 1. Run 3 still missed with little
dispatch delay. These samples include client, host and database overhead.
Profile pool wait, project locking and commit latency separately before
attributing the slowdown. Keep fsync, synchronous commit and ordering intact.

All 3,000 ACKs matched replay after forced service restart, with zero request
errors. Run 3 additionally checked the untrusted flag and page shape.
The preceding closed-loop fanout phases each delivered 100,000 frames with
zero observed lag or socket failures. Last-reader p99 was 57.408, 20.378
and 25.793 ms at 97.0, 157.7 and 133.9 broadcasts/s respectively. The LAN
target remains unverified.

### Durable append profile, 2027-01-01

Run `scripts/bench --clients 100 --samples 1000 --rows 10000 --profile`.
To compare with a saved release binary of `ef05ab6` using the same driver,
run the following from the candidate checkout.

```sh
GOSSIP_BIN=/path/to/baseline/gossipd uv run --isolated --with websockets==17.4 \
  python tests/bench.py --clients 100 --samples 1000 --rows 10000 --profile
```

The driver resets pg_stat_statements inside its disposable database after
fanout. It reports aggregate command counts and PostgreSQL execution time.
The write column sums the project lock, insert and head update on the
baseline and the single combined statement on `204f044`. It excludes
authentication, BEGIN and COMMIT. Each run recorded 1,000 explicit commits.
The command timings cannot isolate pool waits, network latency or WAL flush
time. They include contention and can overlap across client sessions.

Each release run scheduled 1,000 original 1 KiB writes at 250/s on the same
loopback setup with fsync and synchronous commit on. Results follow run order.
HTTP and scheduled latency columns show p50 / p95 / p99 in ms.

| Build | Write calls | Write ms total | HTTP ACK | Scheduled ACK | ACKs/s | RSS KiB | CPU % |
| --- | ---: | ---: | --- | --- | ---: | ---: | ---: |
| Baseline | 3,000 | 600.491 | 3.155 / 13.550 / 59.031 | 4.582 / 14.781 / 60.811 | 250.0 | 24,656 | 18.1 |
| Candidate | 1,000 | 114.426 | 2.783 / 6.517 / 9.955 | 4.102 / 7.123 / 10.500 | 249.9 | 24,416 | 19.4 |
| Candidate | 1,000 | 1,643.120 | 2.821 / 52.841 / 124.342 | 4.177 / 70.404 / 132.060 | 249.4 | 12,256 | 15.9 |
| Baseline | 3,000 | 1,484.329 | 3.130 / 36.031 / 75.798 | 4.497 / 43.129 / 80.149 | 249.9 | 24,992 | 20.9 |

Both pairs eliminated two database commands per new event and showed lower
median ACK latency. The baseline lock alone took 514.833 and 1,384.995 ms
in aggregate. The second candidate exceeded both baseline p99 values.
Only one run came in under 25 ms p99. The reduction in calls is repeatable,
but the measurements cannot establish a sustained tail improvement.
All 4,000 receipts matched after forced restart with zero request errors.

### Independently paced WebSocket fanout, 2027-01-01

Each command runs a separate synthetic loopback trial. The overload case
can exit nonzero. Keep its JSON output, including the failure row.

```sh
scripts/bench --clients 100 --samples 100 --paced-rate 100
scripts/bench --clients 100 --samples 250 --paced-rate 250
scripts/bench --clients 100 --samples 1000 --paced-rate 1000
```

Each agent subscribes before timing starts, uses the same socket for sending
and reading, and takes turns publishing 1 KiB numbered ephemeral messages.
One asyncio task schedules sends without waiting for receipts or reader
completion. Each reader checks sender, project, channel, kind, trust flag,
exact body and uniqueness. Different publishers can arrive out of order.
The driver and service share a host. Dispatch includes Python scheduling
delays, and reader times include JSON decoding. This mode measures neither
an isolated service nor LAN latency.

Use 1, 10 or 100 agents. The rate is bounded by 1,000/s and 18/s per agent.
Each run schedules up to 1,000 broadcasts over at most ten seconds, with five
additional seconds for draining. WebSocket flow control can delay a send.
Failures, incomplete delivery, missing receipts, lag or mismatched counts
fail the trial. CI exercises a small delivery check without a timing threshold.

- An attempt starts immediately before sending, even if the socket then
  closes. A receipt indicates that the service accepted an ephemeral publish.
- A complete broadcast reached every reader. Percentiles for last-reader
  latency use only complete broadcasts. The two clocks start at actual send
  and scheduled send respectively. The missed-deadline count includes every
  incomplete or unsent broadcast. Only complete trials report throughput.
- Unobserved frames count attempts times readers minus observed deliveries.
  This includes failed attempts. It cannot establish loss after acceptance.

The same release setup as above ran service `526c224` with 100 readers.
All times are in ms. CPU and RSS were sampled after the trial.

| Target/s | Attempted | Receipts | Frames | Complete | Late or incomplete | Scheduled p50 / p95 / p99 | RSS KiB | CPU % |
| ---: | ---: | ---: | ---: | ---: | ---: | --- | ---: | ---: |
| 100 | 100 | 100 | 10,000 | 100 | 6 | 5.379 / 10.427 / 17.393 | 24,384 | 26.3 |
| 250 | 250 | 250 | 25,000 | 250 | 16 | 3.643 / 12.359 / 17.709 | 25,216 | 48.4 |
| 1,000 | 157 | 99 | 1,896 | 16 | 999 | 39.798 / 118.260 / 118.260 | 19,312 | 0.0 |

The two complete trials delivered 100.3 and 250.0 broadcasts/s. Actual-send
p99 was 15.784 and 15.049 ms respectively. A preliminary 250/s run also
overloaded, completing just 85 broadcasts. Results vary under shared load.

The 1,000/s run failed. Dispatch p99 was 0.775 ms for the 157 attempts.
The service recorded 100 lagged readers. There were 141 incomplete attempts,
843 unsent broadcasts and 13,804 unobserved frames after attempts. The
16 completions are a biased subset. CPU sampled after timeout does not
describe peak load. The 10 ms target remains unmet.

### Bounded ephemeral groups, 2027-01-01

The release setup above compared main `8f10010` with `bde4328` using the
latter's driver for both. To repeat, save the baseline release binary before
switching to the candidate. Set BASELINE to its absolute path. Run separately
on loopback with 1 KiB bodies.

```sh
GOSSIP_BIN="$BASELINE" uv run --isolated --with websockets==17.4 python tests/bench.py --clients 100 --samples 250 --paced-rate 250 --profile
scripts/bench --clients 100 --samples 250 --paced-rate 250 --profile
```

The 250/s pair ran baseline first. For the 1,000/s pair set both samples
and paced rate to 1000 and run the candidate first. For the smaller check
set all three numbers to 10, candidate first with both commands under nice -n 12.
The delivery profile counts only batched identity lookups in the disposable
database. SQL ms sums execution time across calls and excludes pool wait
and network time. Scheduled percentiles in ms exclude incomplete broadcasts.

| Build | Readers | Target/s | Receipts | Frames | Complete | Late or incomplete | Calls | SQL ms | Scheduled p50 / p95 / p99 | RSS KiB | CPU % |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | --- | ---: | ---: |
| Main | 100 | 250 | 116 | 2,217 | 18 | 250 | 397 | 65.750 | 165.636 / 465.838 / 465.838 | 8,096 | 0.0 |
| Candidate | 100 | 250 | 250 | 25,000 | 250 | 144 | 411 | 51.214 | 11.283 / 64.835 / 85.268 | 24,336 | 35.9 |
| Main | 100 | 1,000 | 99 | 2,290 | 17 | 999 | 397 | 15.665 | 48.541 / 90.417 / 90.417 | 10,096 | 0.0 |
| Candidate | 100 | 1,000 | 303 | 20,047 | 144 | 1,000 | 223 | 22.789 | 57.629 / 131.278 / 155.136 | 13,232 | 0.0 |
| Main | 10 | 10 | 10 | 100 | 10 | 7 | 28 | 0.783 | 11.384 / 115.810 / 115.810 | 11,520 | 2.1 |
| Candidate | 10 | 10 | 10 | 100 | 10 | 5 | 20 | 0.605 | 9.893 / 32.314 / 32.314 | 11,456 | 1.4 |

The 250/s baseline failed after 228 attempts with 22 unsent and 100
lagged readers. Its resource snapshot came after timeout. The candidate
completed 237.6 broadcasts/s with zero lagged readers. Its dispatch p99
alone reached 18.427 ms. Load on the shared host varied substantially.
Neither the failed baseline nor ten successful small broadcasts establish
a repeatable latency improvement.

Both 1,000/s trials failed with lag and timeouts. Main attempted 142 sends
and left 858 unsent. The candidate attempted 344 and left 656 unsent.
The service reported 100 and 77 lagged readers respectively. Dispatch p99
rose from 0.893 to 127.059 ms as the shared Python client processed more
frames. The driver observed 20,047 of 20,117 candidate socket writes.
Neither completion subset gives a valid full-run p99. The 1,000/s LAN
target remains open.

### Durable transaction phases, 2027-01-01

Use `--durable-only` to skip fanout and retrieval. This keeps the paced
HTTP driver, bounded concurrency, rate limits, forced service kill and
exact replay checks. The profile includes a `durable_service` row when
the binary exposes the process counters described in OPERATIONS.md.
Set `BASELINE` to the absolute path of the saved `ee59b2c` binary for comparison
with `dc823e9`. Run the commands separately from the candidate checkout.

```sh
scripts/bench --clients 100 --samples 1000 --durable-only --profile
GOSSIP_BIN="$BASELINE" uv run --isolated --with websockets==17.4 python tests/bench.py --clients 100 --samples 1000 --durable-only --profile
```

These four release trials used the M1 and disposable Docker PostgreSQL
setup above. Each scheduled 1,000 writes of 1 KiB to one project at 250/s
with 100 synthetic identities and 16 workers. Both fsync and synchronous
commit were on. Rows follow run order. Latencies are p50 / p95 / p99 in
ms. CPU and RSS are snapshots after the writes.

| Build | Dispatch | HTTP ACK | Scheduled ACK | ACKs/s | RSS KiB | CPU % | Replay ms |
| --- | --- | --- | --- | ---: | ---: | ---: | ---: |
| Candidate A | 1.366 / 1.998 / 2.227 | 2.832 / 4.587 / 13.403 | 4.186 / 6.031 / 14.641 | 250.0 | 10,496 | 17.1 | 87.256 |
| Main A | 3,579.707 / 3,835.591 / 3,879.674 | 53.593 / 446.916 / 712.625 | 3,639.058 / 3,897.864 / 3,943.566 | 131.4 | 10,624 | 9.8 | 347.637 |
| Main B | 1.932 / 1,939.800 / 1,974.144 | 24.591 / 217.882 / 627.571 | 26.406 / 2,004.519 / 2,036.628 | 167.0 | 10,800 | 9.2 | 155.802 |
| Candidate B | 29.238 / 603.355 / 638.963 | 40.700 / 156.168 / 200.535 | 95.717 / 668.042 / 707.508 | 217.5 | 10,736 | 12.1 | 373.358 |

Each phase below shows total elapsed ms across successful transactions
and the number of individual phase durations above 25 ms. Times can
overlap across requests. Main did not expose these counters.

| Build | Pool acquisition | BEGIN | Ordered write | COMMIT |
| --- | ---: | ---: | ---: | ---: |
| Candidate A | 367.851 / 0 | 282.438 / 0 | 509.440 / 0 | 451.326 / 0 |
| Candidate B | 15,107.223 / 205 | 1,910.199 / 1 | 12,320.961 / 148 | 3,091.197 / 2 |

All 4,000 receipts matched restart replay with zero request errors. Only
the first trial met the scheduled p99 threshold. In candidate B the pool
and write phases frequently exceeded the entire budget. Write time includes
project lock waits and SQL execution together. The measurements cannot
attribute contention to the lock alone. Dispatch also fell behind, and
shared host load varied. These samples establish neither a sustained SSD
result nor a speedup from instrumentation.

### Project writer contention, 2027-01-01

On the same release setup with eight pool connections, an external
transaction held one synthetic project's row with SELECT FOR UPDATE.
Eight concurrent HTTP writes targeted that project. After 350 ms, the
probe counted blocked append statements in pg_stat_activity, timed a
durable HTTP write to another project, then rolled back the blocker.

- Main `02af0e7` had eight blocked statements. The unrelated write returned
  HTTP 503 after 3,003.474 ms.
- Candidate `dbed5f7` had two blocked statements. The unrelated write
  committed in 5.714 ms.
- Candidate `4fd59c4` had four blocked statements. The unrelated write
  committed in 6.236 ms. All three probes confirmed the eight original
  writes committed after release.

Run `scripts/test Service.test_write_contention` for the regression test.
It waits for four blocked writers, adds four more requests, checks the other
project can commit and revokes a sender who is also a direct recipient.
It verifies five original writes succeed and three queued writes are denied.
The timing probe above kept all grants intact. These observations cover
one busy project. Multiple projects can still fill the pool.

For single-project load, repeat the durable-only profile above with
`02af0e7` as the baseline. Each row represents 1,000 scheduled writes of
1 KiB at 250/s with 100 agents and 16 workers. Times are in ms. Admission
and checkout columns count phase durations over 25 ms. Checkout includes
queued identity rechecks. Main had no admission phase.

| Build | Dispatch p99 | HTTP p99 | Scheduled p50 / p95 / p99 | ACKs/s | Admission | Checkout | RSS KiB | CPU % |
| --- | ---: | ---: | --- | ---: | ---: | ---: | ---: | ---: |
| Main A | 2.045 | 10.694 | 4.016 / 5.358 / 12.711 | 250.0 | — | 0 | 10,416 | 14.9 |
| Two A | 2.048 | 31.340 | 4.067 / 6.984 / 32.138 | 250.0 | 5 | 0 | 10,656 | 19.6 |
| Two B | 44.985 | 95.508 | 4.350 / 75.759 / 108.786 | 249.9 | 107 | 2 | 10,768 | 17.4 |
| Main B | 9.459 | 74.075 | 4.197 / 14.348 / 75.276 | 250.0 | — | 3 | 10,976 | 14.9 |
| Four C | 2.122 | 9.725 | 4.040 / 5.161 / 10.696 | 250.0 | 0 | 0 | 11,328 | 17.9 |
| Main C | 16.050 | 78.919 | 4.168 / 14.038 / 80.486 | 250.0 | — | 7 | 10,688 | 15.5 |
| Main D | 2.061 | 45.945 | 4.176 / 10.169 / 47.412 | 250.0 | — | 3 | 11,680 | 19.3 |
| Four D | 2.089 | 23.347 | 4.195 / 9.965 / 23.955 | 249.6 | 0 | 0 | 10,368 | 15.3 |

All 8,000 receipts matched replay after forced service restart. Rows follow
run order. Two and Four identify the per-project permit limits on `dbed5f7`
and `4fd59c4` respectively. With two permits, both trials had higher p99
than their paired baselines. Four preserved capacity for the other project
and no individual admission exceeded 25 ms in these two trials. Keep the
four-permit cap for the default pool. Shared host load varied and each run
scheduled only four seconds of traffic. This does not prove a repeatable
latency gain or satisfy the sustained SSD or LAN requirements.

### One-minute durable trials, 2027-01-01

Run the following command separately for each trial. Use the release setup
above with a fresh synthetic project and disposable database each time.

```sh
scripts/bench --clients 100 --durable-seconds 60 --profile
```

The duration option selects only the durable workload. It accepts 1–60
whole seconds, 100 identities and 1 KiB bodies. It excludes explicit
sample counts, fanout, filtering and extras. Each second adds 250 writes
to the schedule, up to 15,000. The same 16-worker limit applies. This mode
reuses up to 16 loopback HTTP connections to avoid creating thousands of
short-lived sockets. Each request carries its own actor's bearer token.
The driver never retries or follows redirects. The existing sample-count
mode still opens fresh connections, so compare like transports.

Each `durable_window` covers up to ten seconds of original deadlines.
A delayed ACK stays in the window where its send was due. `over_25ms`
counts scheduled ACKs above 25 ms before rounding. The full-run percentiles
use all observations directly. The benchmark exits nonzero on transport,
receipt or replay errors. The timing target is reported separately from
correctness. CI uses a one-second smoke run without timing thresholds.

The same M1 and disposable Docker setup ran service `d2c3ccb` twice with
fsync and synchronous commit enabled. Latencies and restart plus replay
times are in ms. CPU and RSS are service snapshots after writes.

| Run | Dispatch p99 | HTTP p99 | Scheduled p50 / p95 / p99 | Over 25 ms | ACKs/s | RSS KiB | CPU % | Replay ms |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| A | 375.738 | 127.399 | 3.880 / 151.898 / 439.808 | 2107 | 250.0 | 10480 | 6.4 | 1250.311 |
| B | 3595.245 | 333.979 | 28.421 / 1959.899 / 3659.709 | 7584 | 236.1 | 10048 | 11.8 | 1950.374 |

Each cell shows scheduled p99 in ms and the count over 25 ms for
2,500 writes. Column headings give seconds from the first deadline.

| Run | 0–10 | 10–20 | 20–30 | 30–40 | 40–50 | 50–60 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| A | 163.603 / 542 | 274.223 / 400 | 136.434 / 196 | 74.565 / 160 | 679.690 / 587 | 139.646 / 222 |
| B | 616.051 / 575 | 552.069 / 330 | 101.873 / 201 | 1115.201 / 2154 | 1504.401 / 2213 | 3876.396 / 2111 |

Counts of individual service phases over 25 ms can overlap within a write.

| Run | Admission | Checkout | BEGIN | Write | COMMIT |
| --- | ---: | ---: | ---: | ---: | ---: |
| A | 953 | 31 | 16 | 64 | 19 |
| B | 3933 | 178 | 61 | 336 | 125 |

Both trials verified 15,000 appends and commits in PostgreSQL. All
30,000 receipts matched ordered replay after forced process restart,
with zero request errors. All twelve windows missed the 25 ms p99 target.
Run B fell behind the schedule and finished below the requested rate.
The host was heavily loaded. Dispatch includes time waiting for a free
worker and can reflect slow requests as well as client scheduling.
Project admission also frequently exceeded the budget. These observations
cannot isolate a single cause. Storage was Docker-managed and the network
was loopback. Sustained SSD and LAN acceptance remain open.

### Administrator listener disabled, 2027-01-01

Compared service `1267385` with `1a023e4` in two serial synthetic
loopback runs with the admin listener disabled. Each fresh PostgreSQL
fixture used 100 agents, 1,000 original 1 KiB writes scheduled at 250/s
and the existing `--durable-only --profile` mode. All 2,000 receipts
matched ordered replay after forced restart.

| Build | ACKs/s | Scheduled p50 / p95 / p99 ms | Over 25 ms | Replay ms |
| --- | ---: | --- | ---: | ---: |
| Main | 250.0 | 4.147 / 6.981 / 23.119 | 6 | 82.185 |
| Admin foundation | 250.1 | 4.139 / 6.370 / 12.481 | 5 | 80.458 |

These short runs exercise the agent path with the portal off. Measuring
contention during concurrent administrator activity remains part of #44.
