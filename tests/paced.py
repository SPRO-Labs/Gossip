"""Loopback-only paced fanout experiment. Each agent publishes and reads."""

import asyncio
import json
import math
import time
from contextlib import AsyncExitStack

from durable_bench import numbered


def percentiles(values):
    values = sorted(values)
    if not values:
        return None
    return [
        round(values[math.ceil(len(values) * q) - 1] * 1000, 3)
        for q in (0.5, 0.95, 0.99)
    ]


class Fanout:
    def __init__(self, event, clients, samples, rate):
        self.clients = clients
        self.rate = rate
        self.messages = [numbered(event, i) for i in range(samples)]
        self.sent = []
        self.receipts = [0] * clients
        self.seen = [set() for _ in range(clients)]
        self.counts = [0] * samples
        self.last = [0.0] * samples

    def accept(self, reader, frame, received):
        if frame["type"] == "published":
            assert frame["receipt"]["durable"] is False
            index = self.receipts[reader] * self.clients + reader
            assert index < len(self.sent)
            self.receipts[reader] += 1
            return
        assert frame["type"] == "event"
        event = frame["event"]
        i = int(event["body"]["v"][:4])
        assert 0 <= i < len(self.sent) and i not in self.seen[reader]
        assert event["untrusted"] is True and "seq" not in event
        assert event["sender"] == f"a{i % self.clients}"
        assert all(event[key] == value for key, value in self.messages[i].items())
        self.seen[reader].add(i)
        self.counts[i] += 1
        self.last[i] = max(self.last[i], received)

    async def read(self, ws, reader):
        expected = len(range(reader, len(self.messages), self.clients))
        while (
            len(self.seen[reader]) < len(self.messages)
            or self.receipts[reader] < expected
        ):
            frame = json.loads(await ws.recv())
            if frame["type"] in ("lagged", "error"):
                return frame["type"]
            self.accept(reader, frame, time.perf_counter())
        return None

    async def send(self, sockets):
        for i, message in enumerate(self.messages):
            payload = json.dumps(
                {"type": "publish", "event": {**message, "durable": False}}
            )
            # Readers never gate the next send. Preserve deadlines under backpressure.
            await asyncio.sleep(
                max(0, self.start + i / self.rate - time.perf_counter())
            )
            self.sent.append(time.perf_counter())
            await sockets[i % self.clients].send(payload)

    async def run(self, service):
        from websockets.asyncio.client import connect
        from websockets.exceptions import ConnectionClosed

        async with AsyncExitStack() as stack:
            sockets = []
            for i in range(self.clients):
                ws = await stack.enter_async_context(
                    connect(
                        service.url.replace("http:", "ws:") + "/v1/stream",
                        additional_headers={
                            "Authorization": "Bearer " + service.tokens[f"a{i}"]
                        },
                        compression=None,
                        proxy=None,
                        close_timeout=1,
                        max_queue=64,
                    )
                )
                await ws.send(
                    json.dumps(
                        {
                            "type": "subscribe",
                            "project": self.messages[0]["project"],
                            "channels": ["project"],
                            "cursor": 0,
                        }
                    )
                )
                assert (
                    json.loads(await asyncio.wait_for(ws.recv(), 8))["type"]
                    == "subscribed"
                )
                sockets.append(ws)

            readers = [
                asyncio.create_task(self.read(ws, i)) for i, ws in enumerate(sockets)
            ]
            self.start = time.perf_counter()
            tasks = [*readers, asyncio.create_task(self.send(sockets))]
            try:
                await asyncio.wait(tasks, timeout=len(self.messages) / self.rate + 5)
            finally:
                for task in tasks:
                    if not task.done():
                        task.cancel()
                outcomes = await asyncio.gather(*tasks, return_exceptions=True)
            failures = []
            for result in outcomes:
                if isinstance(result, asyncio.CancelledError):
                    failures.append("timeout")
                elif isinstance(result, ConnectionClosed):
                    failures.append("closed")
                elif isinstance(result, BaseException):
                    raise result
                elif result:
                    failures.append(result)
            return self.summary(failures)

    def summary(self, failures):
        complete = [i for i, n in enumerate(self.counts) if n == self.clients]
        due = [self.start + i / self.rate for i in range(len(self.sent))]
        scheduled = [self.last[i] - due[i] for i in complete]
        elapsed = max(self.last) - self.start
        return {
            "test": "paced_fanout",
            "target_per_second": self.rate,
            "attempted": len(self.sent),
            "receipts": sum(self.receipts),
            "unsent": len(self.messages) - len(self.sent),
            "frames": sum(self.counts),
            "unobserved_after_attempt": len(self.sent) * self.clients
            - sum(self.counts),
            "complete": len(complete),
            "incomplete_attempts": len(self.sent) - len(complete),
            "complete_per_second": round(len(complete) / elapsed, 1)
            if len(complete) == len(self.messages) and not failures
            else None,
            "dispatch_p50_p95_p99_ms": percentiles(
                t - due[i] for i, t in enumerate(self.sent)
            ),
            "last_reader_p50_p95_p99_ms": percentiles(
                self.last[i] - self.sent[i] for i in complete
            ),
            "scheduled_p50_p95_p99_ms": percentiles(scheduled),
            "over_10ms_or_incomplete": len(self.messages)
            - sum(t <= 0.010 for t in scheduled),
            "failures": {name: failures.count(name) for name in sorted(set(failures))},
        }
