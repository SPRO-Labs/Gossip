"""Paced, bounded HTTP writes and exact verification against restart replay."""

import json
import time
from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, wait
from contextlib import ExitStack, contextmanager
from dataclasses import dataclass
from http.client import HTTPConnection
from queue import LifoQueue
from urllib.parse import urlsplit


MAX_WORKERS = 16
DURABLE_RATE = 250


@dataclass(frozen=True)
class Ack:
    seq: int
    index: int
    due: float
    sent: float
    received: float


def numbered(event, i):
    # Preserve the four-digit fanout prefix and allow longer durable runs.
    tag = f"{i:04d}"
    return {**event, "body": {"v": tag + event["body"]["v"][len(tag):]}}


@contextmanager
def persistent_posts(url, tokens):
    """Reuse loopback sockets across synthetic actors. Never follow redirects."""
    target = urlsplit(url)
    if target.scheme != "http" or target.hostname != "127.0.0.1" or not target.port:
        raise ValueError("expected the disposable loopback service")
    pool = LifoQueue(MAX_WORKERS)
    with ExitStack() as stack:
        for _ in range(MAX_WORKERS):
            conn = HTTPConnection(target.hostname, target.port, timeout=8)
            stack.callback(conn.close)
            pool.put_nowait(conn)

        def api(path, data, actor):
            conn = pool.get_nowait()
            try:
                headers = {"Content-Type": "application/json",
                           "Authorization": "Bearer " + tokens[actor]}
                conn.request("POST", path, json.dumps(data), headers)
                with conn.getresponse() as response:
                    if response.status != 200:
                        raise RuntimeError(f"publish returned HTTP {response.status}")
                    return json.loads(response.read())
            except Exception:
                conn.close()
                raise
            finally:
                pool.put_nowait(conn)

        yield api


def scheduled_windows(acks, rate):
    """Partition by original send slot, even when responses arrive out of order."""
    ordered = sorted(acks, key=lambda a: a.index)
    assert all(a.index == i for i, a in enumerate(ordered))
    width = 10 * rate
    for start in range(0, len(ordered), width):
        yield start // rate, ordered[start:start + width]


def post(api, event, clients, i, due):
    data = {**numbered(event, i), "idempotency_key": f"b{i}"}
    actor = f"a{i % clients}"
    sent = time.perf_counter()
    receipt = api("/v1/events", data, actor)
    received = time.perf_counter()
    seq = receipt["seq"]
    assert receipt["durable"] is True and type(seq) is int and seq > 0
    assert receipt["id"] == str(seq)
    return Ack(seq, i, due, sent, received)


def publish(api, event, clients, samples):
    workers = min(MAX_WORKERS, clients)
    rate = min(DURABLE_RATE, 18 * clients)
    pending = set()
    acks = []
    with ThreadPoolExecutor(workers) as pool:
        start = time.perf_counter()
        for i in range(samples):
            # Keep the original deadline even when all workers are occupied.
            due = start + i / rate
            if len(pending) == workers:
                done, pending = wait(pending, return_when=FIRST_COMPLETED)
                acks.extend(job.result() for job in done)
            delay = due - time.perf_counter()
            if delay > 0:
                time.sleep(delay)
            pending.add(pool.submit(post, api, event, clients, i, due))
        acks.extend(job.result() for job in pending)
    assert len(acks) == len({ack.seq for ack in acks}) == samples
    return acks, max(ack.received for ack in acks) - start, rate


def verify_replay(api, event, clients, acks):
    ordered = sorted(acks, key=lambda ack: ack.seq)
    cursor = count = 0
    while True:
        page = api(f"/v1/events?project={event['project']}&after={cursor}&limit=200")
        assert isinstance(page, list) and len(page) <= 200
        if not page:
            assert count == len(ordered)
            return cursor
        for row in page:
            assert count < len(ordered)
            ack = ordered[count]
            assert type(row["seq"]) is int and row["untrusted"] is True
            assert row["seq"] == ack.seq > cursor and row["id"] == str(ack.seq)
            assert row["sender"] == f"a{ack.index % clients}"
            for key, value in numbered(event, ack.index).items():
                assert row[key] == value, (ack.seq, key)
            cursor = ack.seq
            count += 1
