"""Synthetic release benchmark. Optionally compare a baseline on a cloned fixture."""

import argparse
import json
import math
import os
import subprocess
import time
from urllib.parse import urlencode

from service import P, Service

# Query, preferred record, age in days, alternative, age in days.
# Ordered terms, timestamps independent of ingestion order, and controls.
CASES = [
    ("release review", "release review passed", 5, "review release status", 1),
    ("timing margin", "timing margin improved", 8, "margin timing diagram", 1),
    ("sample variance", "sample variance estimate", 4, "variance sample index", 1),
    ("budget forecast", "budget forecast revised", 1, "forecast budget archive", 1),
    ("build status", "build status current", 1, "build status archived", 120),
    ("probe drift", "probe drift current", 2, "probe drift baseline", 90),
    ("trial count", "trial count revised", 0, "trial count initial", 80),
    ("invoice total", "invoice total corrected", 3, "invoice total draft", 60),
    ("cursor replay", "cursor replay checked", 7, "cursor reset before replay", 1),
    ("board voltage", "board voltage measured", 2, "board supply voltage", 5),
    ("field notes", "field notes reviewed", 3, "field data and notes", 0),
    ("stock levels", "stock levels updated", 2, "stock replenishment levels", 3),
]


def seed():
    service = Service()
    paths, expected, ages = [], [], []
    for query, preferred, days, alternative, age in CASES:
        paths.append("/v1/memories?" + urlencode({"project": P, "q": query}))
        for text, old in ((preferred, days), (alternative, age)):
            result = service.api(
                "/v1/memories", {"project": P, "kind": "note", "text": text}
            )
            if text == preferred:
                expected.append(result["id"])
            ages.append(f"({result['id']},{old})")
    service.sql(f"""UPDATE memories SET created_at=now()-age*interval '1 day'
        FROM (VALUES {",".join(ages)}) AS fixture(mid,age) WHERE id=mid;
        INSERT INTO memories(project,author,kind,content,refs)
        SELECT '{P}','bob','note','control observation '||i,'[]'
        FROM generate_series(1,10000) i;
        ANALYZE memories""")
    return paths, expected


class Candidate(Service):
    """Second process on the same disposable cluster, with its own migrations."""


def compare(baseline):
    candidate = os.environ.get("GOSSIP_BIN", "target/release/gossipd")
    os.environ["GOSSIP_BIN"] = baseline or candidate
    Service.setUpClass()
    paths, expected = seed()
    services = [Service()]
    if baseline:
        Service.stop()
        try:
            Service.sql("CREATE DATABASE candidate TEMPLATE postgres", db="template1")
        finally:
            Service.start()
        os.environ["GOSSIP_BIN"] = candidate
        Candidate.db = Service.db.rsplit("/", 1)[0] + "/candidate"
        Candidate.start()
        Service.addClassCleanup(Candidate.stop)
        Candidate.sql("ANALYZE memories", db="candidate")
        services.append(Candidate())

    for service in services:
        service.ranks, service.timings, service.rss = [], [], []
    for iteration in range(11):
        for i, path in enumerate(paths):
            # Reverse order each round so each query runs first on each build equally often.
            for service in services[:: (-1 if (i + iteration) % 2 else 1)]:
                t = time.perf_counter()
                hits = service.api(path, who=("alice", "bob")[i % 2])["results"]
                elapsed = (time.perf_counter() - t) * 1000
                assert len(hits) == 2 and all(h["project"] == P for h in hits)
                rank = [h["id"] for h in hits].index(expected[i]) + 1
                if iteration:
                    assert rank == service.ranks[i]
                    service.timings.append(elapsed)
                else:
                    service.ranks.append(rank)
        for service in services:
            service.rss.append(
                int(
                    subprocess.check_output(
                        ["ps", "-p", str(service.proc.pid), "-o", "rss="]
                    )
                )
            )
    for service in services:
        ranks = service.ranks
        timings = sorted(service.timings)
        print(
            json.dumps(
                {
                    "build": "candidate" if service is services[-1] else "baseline",
                    "ranks": ranks,
                    "top1": ranks.count(1),
                    "mrr": round(sum(1 / r for r in ranks) / len(ranks), 4),
                    "requests": len(timings),
                    "max_sampled_rss_kib": max(service.rss),
                    "p50_p95_p99_ms": [
                        round(timings[math.ceil(p * len(timings)) - 1], 3)
                        for p in (0.5, 0.95, 0.99)
                    ],
                }
            )
        )
    return services[-1].ranks


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("Assertions required")
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "--check", action="store_true", help="require all preferred results at rank one"
    )
    parser.add_argument("--baseline", help="path to the previous release binary")
    args = parser.parse_args()

    try:
        ranks = compare(args.baseline)
        if args.check:
            assert ranks == [1] * len(CASES), ranks
    finally:
        Service.doClassCleanups()
