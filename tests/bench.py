"""Release-only loopback harness. Writes NDJSON and fails on transport errors."""

import argparse
import asyncio
import hashlib
import json
import math
import platform
import secrets
import subprocess as sp
import time
from contextlib import ExitStack, nullcontext

from durable_bench import (
    DURABLE_RATE, numbered, persistent_posts, publish, scheduled_windows, verify_replay,
)
from service import P, Service
from websockets.asyncio.client import connect

parser = argparse.ArgumentParser()
parser.add_argument("--clients", type=int, default=10, choices=(1, 10, 100, 1000))
parser.add_argument("--bytes", type=int, default=1024, choices=(100, 1024, 16384))
parser.add_argument("--rows", type=int, default=10000, choices=(10000, 100000, 1000000))
length = parser.add_mutually_exclusive_group()
length.add_argument("--samples", type=int, default=30)
length.add_argument(
    "--durable-seconds", type=int,
    help="run only 1–60 seconds of scheduled 1 KiB durable writes at 250/s with 100 agents",
)
parser.add_argument(
    "--extras",
    action="store_true",
    help="also test direct messages, a stalled socket, restore and an offline provider",
)
parser.add_argument(
    "--profile",
    action="store_true",
    help="profile fanout authorization and durable writes in the disposable database",
)
parser.add_argument(
    "--filtered",
    action="store_true",
    help="alternate two equal capability groups during ephemeral fanout",
)
parser.add_argument(
    "--paced-rate",
    type=int,
    help="run only numbered WebSocket fanout at this many scheduled broadcasts/s",
)
parser.add_argument(
    "--durable-only", action="store_true",
    help="run only paced HTTP writes and forced restart replay",
)
args = parser.parse_args()
if args.durable_seconds is not None:
    if args.clients != 100 or args.bytes != 1024 or not 1 <= args.durable_seconds <= 60:
        parser.error("durable-seconds requires 100 agents, 1 KiB and 1–60 seconds")
    args.durable_only = True
    args.samples = args.durable_seconds * DURABLE_RATE
if args.durable_only and (args.paced_rate is not None or args.filtered or args.extras or args.clients == 1000):
    parser.error("durable-only runs separately with 1, 10 or 100 agents")
if args.paced_rate is not None:
    if args.filtered or args.extras or args.clients == 1000:
        parser.error("paced fanout runs separately with 1, 10 or 100 agents")
    if args.bytes != 1024 or not 1 <= args.paced_rate <= min(1000, 18 * args.clients):
        parser.error("use 1 KiB and a positive rate up to min(1000, 18 per agent)")
    if args.samples > args.paced_rate * 10:
        parser.error("limit each paced trial to ten seconds")
if args.filtered and args.clients not in (10, 100):
    parser.error("--filtered requires 10 or 100 clients")
if args.extras and args.clients not in (10, 100):
    parser.error("--extras requires 10 or 100 clients")
if args.durable_seconds is None and not 5 <= args.samples <= 1000:
    parser.error("use between 5 and 1000 samples")
if args.profile and args.clients == 1000:
    parser.error("1000 clients measures idle connections only")
if not __debug__:
    parser.error("benchmark verification requires Python assertions")
now = time.perf_counter


def report(**row):
    print(json.dumps(row), flush=True)


def stats(label, samples, elapsed=None, **extra):
    values = sorted(samples)
    p = [round(values[math.ceil(q * len(values)) - 1], 3) for q in (0.50, 0.95, 0.99)]
    report(
        test=label,
        n=len(values),
        p50_p95_p99_ms=p,
        errors=0,
        per_second=round(len(values) / elapsed, 1) if elapsed else None,
        **extra,
    )


class Bench(Service):
    if args.profile:
        postgres_options = ("-c", "shared_preload_libraries=pg_stat_statements")

    @classmethod
    def start(cls, **options):
        t = now()
        super().start(**options)
        cls.start_ms = round(1000 * (now() - t), 3)

    def usage(self):
        data = sp.check_output(
            ["ps", "-p", str(self.proc.pid), "-o", "rss=,%cpu="], text=True
        ).split()
        usage = {"rss_kib": int(data[0]), "cpu_snapshot_pct": float(data[1])}
        if getattr(self, "monitor", False):
            counters = self.api("/metrics", who="carl")["process"]
            usage.update(
                {
                    key: counters[key]
                    for key in (
                        "transient_queued",
                        "lagged",
                        "ws_send_failures",
                        "ws_delivered",
                    )
                }
            )
        return usage

    async def idle(self):
        clients = []

        async def open_one(i):
            ws = await connect(
                self.url.replace("http:", "ws:") + "/v1/stream",
                additional_headers={"Authorization": "Bearer " + self.tokens[f"a{i}"]},
                proxy=None,
                close_timeout=1,
            )
            clients.append(ws)
            await ws.send(
                json.dumps(
                    {
                        "type": "subscribe",
                        "project": P,
                        "channels": ["project"],
                        "cursor": 0,
                    }
                )
            )
            assert (
                json.loads(await asyncio.wait_for(ws.recv(), 10))["type"]
                == "subscribed"
            )

        try:
            for first in range(0, 1000, 8):
                await asyncio.gather(*(open_one(i) for i in range(first, first + 8)))
                await asyncio.sleep(0.02)
            await asyncio.sleep(6)
            assert all(ws.close_code is None for ws in clients)
            report(test="idle1000", **self.usage())
        finally:
            for i in range(0, len(clients), 25):
                await asyncio.gather(*(ws.close() for ws in clients[i : i + 25]))

    def run_load(self):
        report(
            args=vars(args),
            os=platform.platform(),
            startup_ms=self.start_ms,
            db=self.sql(
                "SELECT version(),extversion,current_setting('fsync'),current_setting('synchronous_commit'),current_setting('shared_buffers') FROM pg_extension WHERE extname='vector'"
            ),
            **self.usage(),
        )
        self.sql("UPDATE agents SET channels=ARRAY['metrics'] WHERE agent='carl'")
        self.monitor = True
        rows = []
        for i in range(args.clients):
            token = self.tokens[f"a{i}"] = secrets.token_hex(32)
            digest = hashlib.sha256(token.encode()).hexdigest()
            rows.append(f"('{P}','a{i}',decode('{digest}','hex'),'{{project,direct}}')")
        self.sql(
            "INSERT INTO agents(project,agent,token_hash,channels) VALUES "
            + ",".join(rows)
        )
        body = {"v": "x" * (args.bytes - 8)}
        assert len(json.dumps(body, separators=(",", ":"))) == args.bytes
        event = {"project": P, "channel": "project", "kind": "bench", "body": body}
        if args.clients == 1000:
            asyncio.run(self.idle())
            return
        if args.paced_rate is not None:
            from paced import Fanout

            if args.profile:
                self.sql("CREATE EXTENSION pg_stat_statements; SELECT pg_stat_statements_reset()")
            trial = Fanout(event, args.clients, args.samples, args.paced_rate)
            result = asyncio.run(trial.run(self))
            usage = self.usage()
            if args.profile:
                counts = self.sql("""SELECT coalesce(sum(calls),0),coalesce(sum(total_exec_time),0)
                    FROM pg_stat_statements WHERE query LIKE
                    'SELECT project,agent,channels,token_hash%FROM agents%token_hash=ANY%'""")
                calls, ms = counts.split("|")
                report(test="delivery_profile", calls=int(calls), db_exec_ms=round(float(ms), 3))
                assert int(calls) > 0 or not result["frames"]
            report(**result, **usage)
            assert not result["failures"] and result["complete"] == args.samples
            assert result["receipts"] == args.samples
            assert usage["ws_delivered"] == args.samples * args.clients
            assert not usage["lagged"] and not usage["ws_send_failures"]
            return
        if args.durable_only:
            if args.profile:
                self.sql("CREATE EXTENSION pg_stat_statements")
            self.durable(event)
            return
        groups = ("audit", "read")
        if args.filtered:
            self.sql(f"UPDATE agents SET capabilities=ARRAY['audit','read'] WHERE project='{P}'")
        with ExitStack() as stack:
            clients = []
            for i in range(args.clients):
                ws = stack.enter_context(self.stream(f"a{i}"))
                filters = {"kind": "bench", "capability": groups[i % 2]} if args.filtered else {}
                ws.send(
                    json.dumps(
                        {
                            "type": "subscribe",
                            "project": P,
                            "channels": ["project"],
                            "cursor": 0,
                            **filters,
                        }
                    )
                )
                assert json.loads(ws.recv(timeout=8))["type"] == "subscribed"
                clients.append(ws)
            report(test="subscribed", **self.usage())
            if args.profile:
                self.sql(
                    "CREATE EXTENSION pg_stat_statements; SELECT pg_stat_statements_reset()"
                )
            times = []
            start = now()
            for i in range(args.samples):
                t = now()
                msg = dict(numbered(event, i), durable=False)
                readers = clients
                if args.filtered:
                    msg["capability"] = groups[i % 2]
                    readers = clients[i % 2 :: 2]
                self.api("/v1/events", msg, f"a{i % args.clients}")
                for ws in readers:
                    received = json.loads(ws.recv(timeout=8))["event"]
                    assert received["body"] == msg["body"]
                    assert received.get("capability") == msg.get("capability")
                times.append((now() - t) * 1000)
                time.sleep(max(0, (i + 1) / (18 * args.clients) - (now() - start)))
            label = "filtered_to_last_reader" if args.filtered else "ephemeral_to_last_reader"
            stats(label, times, now() - start, **self.usage())

            if args.profile:
                counts = self.sql("""SELECT coalesce(sum(calls),0),coalesce(sum(total_exec_time),0)
                    FROM pg_stat_statements WHERE query LIKE 'SELECT project,agent,channels,token_hash%FROM agents%'""")
                calls, ms = counts.split("|")
                report(
                    test="identity_profile",
                    calls=int(calls),
                    db_exec_ms=round(float(ms), 3),
                )

            if args.filtered:
                # Each final marker must be next, with no extra frames queued.
                for ws in clients:
                    ws.send(json.dumps({"type": "heartbeat"}))
                    assert json.loads(ws.recv(timeout=8))["type"] == "pong"

        last = self.durable(event)
        for first in range(1, args.rows + 1, 10000):
            time.sleep(0.05)
            self.sql(f"""INSERT INTO memories(project,author,kind,content,refs)
                SELECT '{P}','alice','note','term'||(i%1000)||' observation '||i,'[]'
                FROM generate_series({first},{first + 9999}) i""")
        self.sql("ANALYZE memories")
        times = []
        for i in range(min(100, args.samples)):
            t = now()
            assert self.api(f"/v1/memories?project={P}&q=term{i}")["results"]
            times.append(1000 * (now() - t))
        stats(
            "fts_http",
            times,
            db_bytes=int(self.sql("SELECT pg_database_size(current_database())")),
            **self.usage(),
        )
        report(
            test="query_plan",
            plan=self.sql("""EXPLAIN (ANALYZE,BUFFERS) SELECT id FROM memories
            WHERE project='synthetic/gossip' AND terms @@ plainto_tsquery('simple','term9')"""),
        )
        if args.extras:
            self.direct(event)
            self.slow_reader(last)
            self.forwarding(event)
            self.restore()
        self.ann()
        if args.extras:
            self.outage()

    def durable(self, event):
        if args.profile:
            self.sql("SELECT pg_stat_statements_reset()")
        transport = persistent_posts(self.url, self.tokens) if args.durable_seconds else nullcontext(self.api)
        with transport as api:
            acks, elapsed, rate = publish(api, event, args.clients, args.samples)
        stats("durable_dispatch", [(a.sent - a.due) * 1000 for a in acks])
        stats(
            "durable_http",
            [(a.received - a.sent) * 1000 for a in acks],
            elapsed,
            **self.usage(),
        )
        stats(
            "durable_scheduled_ack",
            [(a.received - a.due) * 1000 for a in acks],
            elapsed,
            target_per_second=rate,
            over_25ms=sum(a.received > a.due + 0.025 for a in acks),
        )
        if args.durable_seconds:
            for start, group in scheduled_windows(acks, rate):
                stats(
                    "durable_window",
                    [(a.received - a.due) * 1000 for a in group],
                    start_second=start,
                    over_25ms=sum(a.received > a.due + 0.025 for a in group),
                )
        if args.profile:
            self.write_profile()
        self.stop(crash=True)
        t = now()
        self.start()
        last = verify_replay(self.api, event, args.clients, acks)
        report(test="restart_replay", rows=len(acks), ms=round(1000 * (now() - t), 3))
        return last

    def write_profile(self):
        # Fresh fixture, no durable writes before this trial. Preserve support
        # for older baseline binaries without service phase counters.
        metrics = self.api("/metrics", who="carl")["process"]
        if "durable_phases" in metrics:
            phases = metrics["durable_phases"]
            assert metrics["durable_acks"] == metrics["event_inserts"] == args.samples
            expected = {"acquire", "begin", "write", "commit"}
            assert set(phases) in (expected, expected | {"admission"})
            assert sum(p["total_us"] for p in phases.values()) <= metrics["publish_us_total"]
            assert all(0 <= p["over_25ms"] <= args.samples for p in phases.values())
            report(test="durable_service", n=args.samples, phases=phases,
                   publish_us_total=metrics["publish_us_total"])

        # Return only aggregate counters, never query text or parameters.
        rows = self.sql("""WITH measured AS (
            SELECT CASE
                WHEN query LIKE 'SELECT FROM projects%FOR UPDATE%' THEN 'lock'
                WHEN query LIKE 'INSERT INTO events%' THEN 'insert'
                WHEN query LIKE 'UPDATE projects SET head%' THEN 'advance'
                WHEN query LIKE 'WITH locked_project AS%' THEN 'append'
                WHEN query = 'COMMIT' THEN 'commit'
            END AS phase, calls, total_exec_time
            FROM pg_stat_statements WHERE toplevel
        )
        SELECT phase,sum(calls),sum(total_exec_time) FROM measured
        WHERE phase IS NOT NULL GROUP BY phase ORDER BY phase""")
        phases = {}
        for line in rows.splitlines():
            phase, calls, ms = line.split("|")
            phases[phase] = {"calls": int(calls), "db_exec_ms": round(float(ms), 3)}
        report(test="durable_profile", phases=phases)
        writes = {k: v["calls"] for k, v in phases.items() if k != "commit"}
        # Support measuring the same harness against the three-command baseline.
        assert writes in (
            {"append": args.samples},
            {k: args.samples for k in ("lock", "insert", "advance")},
        ), writes

    def direct(self, event):
        # Measure sender acknowledgements separately from receipt by a live reader.
        with self.stream("alice") as sender, self.stream("bob") as reader:
            reader.send(
                json.dumps(
                    {
                        "type": "subscribe",
                        "project": P,
                        "channels": ["dm:bob"],
                        "cursor": 0,
                    }
                )
            )
            assert json.loads(reader.recv(timeout=8))["type"] == "subscribed"
            for durable in (False, True):
                ack, received = [], []
                for i in range(min(100, args.samples)):
                    msg = dict(event, channel="dm:bob", durable=durable)
                    if durable:
                        msg["idempotency_key"] = f"ws-{i}"
                    start = now()
                    sender.send(json.dumps({"type": "publish", "event": msg}))
                    receipt = json.loads(sender.recv(timeout=8))["receipt"]
                    ack.append(1000 * (now() - start))
                    delivered = json.loads(reader.recv(timeout=8))["event"]
                    received.append(1000 * (now() - start))
                    assert (
                        delivered["body"] == msg["body"]
                        and receipt["durable"] == durable
                    )
                    if durable:
                        assert delivered["seq"] == receipt["seq"]
                    time.sleep(max(0, 1 / 18 - (now() - start)))
                mode = "durable" if durable else "ephemeral"
                stats(f"ws_{mode}_ack", ack, **self.usage())
                stats(f"ws_{mode}_direct", received, **self.usage())

    def slow_reader(self, cursor):
        import socket

        from websockets.sync.client import connect as sync_connect

        # Deliberately stop reading from a small receive window. The service
        # must signal lag or time out the writer without blocking publishers.
        port = int(self.url.rsplit(":", 1)[1])
        with socket.socket() as sock:
            sock.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 4096)
            sock.settimeout(5)
            sock.connect(("127.0.0.1", port))
            with sync_connect(
                self.url.replace("http:", "ws:") + "/v1/stream",
                sock=sock,
                additional_headers={"Authorization": "Bearer " + self.tokens["bob"]},
                max_queue=1,
                close_timeout=1,
                proxy=None,
            ) as ws:
                ws.send(
                    json.dumps(
                        {
                            "type": "subscribe",
                            "project": P,
                            "channels": ["project"],
                            "cursor": cursor,
                        }
                    )
                )
                assert json.loads(ws.recv(timeout=8))["type"] == "subscribed"
                before = self.usage()
                peak = 0
                start = now()
                times = []
                for i in range(512):
                    t = now()
                    self.api(
                        "/v1/events",
                        {
                            "project": P,
                            "channel": "project",
                            "kind": "slow",
                            "durable": False,
                            "body": {"v": "s" * 16376},
                        },
                        f"a{i % args.clients}",
                    )
                    times.append(1000 * (now() - t))
                    if (i + 1) % 16 == 0:
                        sample = self.usage()
                        peak = max(peak, sample["transient_queued"])
                        if sample["lagged"] or sample["ws_send_failures"]:
                            break
                    time.sleep(
                        max(0, (i + 1) / min(180, 18 * args.clients) - (now() - start))
                    )
                time.sleep(2.2)
                after = self.usage()
                assert peak <= 64
                assert (
                    after["lagged"] + after["ws_send_failures"]
                    > before["lagged"] + before["ws_send_failures"]
                )
                stats("stalled_reader_publish", times, peak_sampled_slots=peak, **after)

    def forwarding(self, event):
        self.sql(f"""UPDATE agents SET channels=array_append(channels,'review')
            WHERE project='{P}' AND agent IN ('alice','bob')""")
        times, copies = [], []
        policy = dict(channels=["review"], max_hops=1, ttl_seconds=60)
        for i in range(min(100, args.samples)):
            start = now()
            root = self.api("/v1/events", dict(event, forwarding=policy, idempotency_key=f"root-{i}"))
            msg = dict(project=P, channel="review", from_seq=root["seq"], idempotency_key=f"copy-{i}")
            t = now()
            ack = self.api("/v1/events/forward", msg, "bob")
            times.append(1000 * (now() - t))
            copies.append((root["seq"], ack["seq"]))
            time.sleep(max(0, 1 / 18 - (now() - start)))
        rows = self.api(f"/v1/events?project={P}&channel=review&limit=100")
        assert [(r["root_seq"], r["seq"]) for r in rows] == copies
        assert all(r["body"] == event["body"] and r["hops"] == 1 for r in rows)
        stats("forward_http_ack", times, **self.usage())

    def restore(self):
        from pathlib import Path

        for name, extra in [("backup", []), ("restore", ["recovered"])]:
            t = now()
            sp.run(
                [
                    "docker",
                    "exec",
                    "-i",
                    self.container,
                    "env",
                    "PGUSER=postgres",
                    "PGDATABASE=postgres",
                    "sh",
                    "-s",
                    "--",
                    "/tmp/bench",
                    *extra,
                ],
                input=Path("scripts", name).read_bytes(),
                check=True,
            )
            report(test=name, ms=round((now() - t) * 1000, 3))
        for stmt in [
            "SELECT count(*),max(id) FROM memories",
            "SELECT count(*),max(seq) FROM events",
        ]:
            assert self.sql(stmt) == self.sql(stmt, db="recovered")

    def outage(self):
        # A loopback-only fixture returns HTTP 503. Never use an external model.
        from http.server import BaseHTTPRequestHandler, HTTPServer
        from threading import Thread

        class Offline(BaseHTTPRequestHandler):
            def log_message(self, *args):
                pass

            def do_POST(self):
                self.rfile.read(int(self.headers["Content-Length"]))
                self.send_error(503)

        with HTTPServer(("127.0.0.1", 0), Offline) as server:
            Thread(target=server.serve_forever, daemon=True).start()
            try:
                self.stop()
                self.start(
                    GOSSIP_EMBED_URL=f"http://127.0.0.1:{server.server_port}/v1/embeddings",
                    GOSSIP_MODEL="outage",
                    GOSSIP_DIM="16",
                )
                self.api(
                    "/v1/memories", {"project": P, "kind": "test", "text": "fallback"}
                )
                publish, search = [], []
                for i in range(min(args.samples, 30)):
                    t = now()
                    self.api(
                        "/v1/events",
                        {
                            "project": P,
                            "channel": "project",
                            "kind": "test",
                            "body": {"text": "offline"},
                            "idempotency_key": f"outage-{i}",
                        },
                    )
                    publish.append((now() - t) * 1000)
                    t = now()
                    data = self.api(
                        "/v1/memories?project=" + P + "&q=fallback", who="bob"
                    )
                    search.append((now() - t) * 1000)
                    assert data["mode"] == "lexical" and data["results"]
                    time.sleep(0.055)
                stats("outage_publish", publish, **self.usage())
                stats("outage_search", search, **self.usage())
            finally:
                server.shutdown()

    def ann(self):
        # Compare identical queries with/without the HNSW index. Timings are server-side.
        output = self.sql("""
            SELECT setseed(0.125);
            CREATE TABLE corpus AS SELECT i AS id, array_agg(random()::real ORDER BY d)::vector(16) AS v
                FROM generate_series(1,10000) i CROSS JOIN generate_series(1,16) d GROUP BY i ORDER BY i;
            CREATE TABLE queries AS SELECT id,v FROM corpus WHERE id<=30;
            CREATE TABLE timings(mode text,q int,ids int[],ms float);
            CREATE FUNCTION measure(label text) RETURNS void LANGUAGE plpgsql AS $$
            DECLARE r record; t timestamptz; matches int[];
            BEGIN
              FOR r IN SELECT * FROM queries LOOP
                t:=clock_timestamp();
                SELECT array_agg(id) INTO matches FROM
                 (SELECT id FROM corpus WHERE id<>r.id ORDER BY v <=> r.v LIMIT 10) topk;
                INSERT INTO timings VALUES(label,r.id,matches,extract(epoch FROM clock_timestamp()-t)*1000);
              END LOOP;
            END $$;
            SELECT measure('exact');
            SET maintenance_work_mem='16MB';
            SET max_parallel_maintenance_workers=0;
            CREATE INDEX vec_idx ON corpus USING hnsw(v vector_cosine_ops);
            ANALYZE corpus;
            SET enable_seqscan=off;
            SELECT measure('ann');
            SELECT mode,percentile_disc(array[.5,.95,.99]) WITHIN GROUP (ORDER BY ms) FROM timings GROUP BY mode;
            SELECT count(*)/300.0 FROM timings a JOIN timings b USING(q),unnest(a.ids) x
                WHERE a.mode='ann' AND b.mode='exact' AND x=ANY(b.ids);
            EXPLAIN SELECT id FROM corpus ORDER BY v <=> (SELECT v FROM queries WHERE id=1) LIMIT 10;
        """)
        lines = output.splitlines()
        assert len(lines) >= 4 and any(
            "Index Scan using vec_idx" in line for line in lines
        )
        report(
            test="ann_vs_exact",
            result=lines[:2],
            recall_at_10=float(lines[2]),
            plan=lines[3:],
        )


if __name__ == "__main__":
    try:
        Bench.setUpClass()
        Bench().run_load()
    except Exception as exc:
        report(test="failed", error_type=type(exc).__name__, errors=1)
        raise
    finally:
        Bench.doClassCleanups()
