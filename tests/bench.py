"""Release-only loopback harness. Writes NDJSON and fails on transport errors."""
import argparse
import asyncio
from websockets.asyncio.client import connect
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
import hashlib
import json
import math
import platform
import secrets
import subprocess as sp
import time

from service import P, Service

parser=argparse.ArgumentParser()
parser.add_argument("--clients", type=int, default=10, choices=(1,10,100,1000))
parser.add_argument("--bytes", type=int, default=1024, choices=(100,1024,16384))
parser.add_argument("--rows", type=int, default=10000, choices=(10000,100000,1000000))
parser.add_argument("--samples", type=int, default=30)
args=parser.parse_args()
assert 5 <= args.samples <= 1000
now=time.perf_counter

def report(**row):
    print(json.dumps(row),flush=True)

def stats(label, samples, elapsed=None, **extra):
    values=sorted(samples)
    p=[round(values[math.ceil(q*len(values))-1],3) for q in (.50,.95,.99)]
    report(test=label,n=len(values),p50_p95_p99_ms=p,errors=0,
           per_second=round(len(values)/elapsed,1) if elapsed else None,**extra)


class Bench(Service):
    def usage(self):
        data=sp.check_output(["ps","-p",str(self.proc.pid),"-o","rss=,%cpu="],text=True).split()
        return dict(rss_kib=int(data[0]),cpu_snapshot_pct=float(data[1]))

    async def idle(self):
        clients=[]
        async def open_one(i):
            ws=await connect(self.url.replace("http:","ws:")+"/v1/stream",
                             additional_headers={"Authorization":"Bearer "+self.tokens[f"a{i}"]},
                             proxy=None,close_timeout=1)
            clients.append(ws)
            await ws.send(json.dumps(dict(type="subscribe",project=P,channels=["project"],cursor=0)))
            assert json.loads(await asyncio.wait_for(ws.recv(),10))["type"]=="subscribed"
        try:
            for first in range(0,1000,8):
                await asyncio.gather(*(open_one(i) for i in range(first,first+8)))
                await asyncio.sleep(.02)
            await asyncio.sleep(6)
            assert all(ws.close_code is None for ws in clients)
            report(test="idle1000",**self.usage())
        finally:
            for i in range(0,len(clients),25):
                await asyncio.gather(*(ws.close() for ws in clients[i:i+25]))

    def run_load(self):
        report(args=vars(args),os=platform.platform(),db=self.sql(
            "SELECT version(),extversion,current_setting('fsync'),current_setting('synchronous_commit'),current_setting('shared_buffers') FROM pg_extension WHERE extname='vector'"),
            **self.usage())
        rows=[]
        for i in range(args.clients):
            token=self.tokens[f"a{i}"]=secrets.token_hex(32)
            digest=hashlib.sha256(token.encode()).hexdigest()
            rows.append(f"('{P}','a{i}',decode('{digest}','hex'),'{{project,direct}}')")
        self.sql("INSERT INTO agents(project,agent,token_hash,channels) VALUES "+",".join(rows))
        body={"v":"x"*(args.bytes-8)}
        assert len(json.dumps(body,separators=(",",":")))==args.bytes
        event=dict(project=P,channel="project",kind="bench",body=body)
        if args.clients==1000:
            asyncio.run(self.idle())
            return
        with ExitStack() as stack:
            clients=[]
            for i in range(args.clients):
                ws=stack.enter_context(self.stream(f"a{i}"))
                ws.send(json.dumps(dict(type="subscribe",project=P,channels=["project"],cursor=0)))
                assert json.loads(ws.recv(timeout=8))["type"]=="subscribed"
                clients.append(ws)
            report(test="subscribed",**self.usage())
            if args.clients<=100:
                times=[]
                start=now()
                for i in range(args.samples):
                    t=now()
                    self.api("/v1/events",dict(event,durable=False),f"a{i%args.clients}")
                    for ws in clients:
                        assert json.loads(ws.recv(timeout=8))["event"]["body"]==body
                    times.append((now()-t)*1000)
                    time.sleep(max(0, (i+1)/(18*args.clients)-(now()-start)))
                stats("ephemeral_to_last_reader",times,now()-start,**self.usage())
        # At most 16 concurrent publishers. Pace within the actual write quota.
        def post(i):
            t=now()
            receipt=self.api("/v1/events",dict(event,idempotency_key=f"b{i}"),f"a{i%args.clients}")
            return (now()-t)*1000,receipt["seq"]
        with ThreadPoolExecutor(min(16,args.clients)) as pool:
            start=now()
            jobs=[]
            for i in range(args.samples):
                time.sleep(max(0,i/min(250,18*args.clients)-(now()-start)))
                jobs.append(pool.submit(post,i))
            results=[job.result() for job in jobs]
        stats("durable_http", [r[0] for r in results],now()-start,**self.usage())
        self.stop(crash=True)
        t=now()
        self.start()
        seen=[]
        while len(seen)<len(results):
            page=self.api(f"/v1/events?project={P}&after={seen[-1] if seen else 0}&limit=200")
            assert page
            seen.extend(e["seq"] for e in page)
        assert seen==sorted(r[1] for r in results)
        report(test="restart_replay",rows=len(seen),ms=round(1000*(now()-t),3))
        for first in range(1,args.rows+1,10000):
            time.sleep(.05)
            self.sql(f"""INSERT INTO memories(project,author,kind,content,refs)
                SELECT '{P}','alice','note','term'||(i%1000)||' observation '||i,'[]'
                FROM generate_series({first},{first+9999}) i""")
        self.sql("ANALYZE memories")
        times=[]
        for i in range(min(100,args.samples)):
            t=now()
            assert self.api(f"/v1/memories?project={P}&q=term{i}")["results"]
            times.append(1000*(now()-t))
        stats("fts_http",times,db_bytes=int(self.sql("SELECT pg_database_size(current_database())")),**self.usage())
        report(test="query_plan",plan=self.sql("""EXPLAIN (ANALYZE,BUFFERS) SELECT id FROM memories
            WHERE project='synthetic/gossip' AND terms @@ plainto_tsquery('simple','term9')"""))
        self.ann()

    def ann(self):
        # Compare identical queries with/without the HNSW index. Timings are server-side.
        output=self.sql("""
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
        report(test="ann_vs_exact",result=output.splitlines())


if __name__=="__main__":
    try:
        Bench.setUpClass()
        Bench().run_load()
    finally:
        Bench.doClassCleanups()
