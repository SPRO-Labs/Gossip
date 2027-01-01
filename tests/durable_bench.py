"""Paced, bounded HTTP writes and exact verification against restart replay."""

import time
from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, wait
from dataclasses import dataclass


@dataclass(frozen=True)
class Ack:
    seq: int
    index: int
    due: float
    sent: float
    received: float


def numbered(event, i):
    # The harness caps sample count at 1,000. Preserve compact JSON size.
    return {**event, "body": {"v": f"{i:04d}" + event["body"]["v"][4:]}}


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
    workers = min(16, clients)
    rate = min(250, 18 * clients)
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
