"""Deterministic checks for the load driver, without a service or network."""

import json
import unittest
from unittest.mock import MagicMock, Mock, patch

from durable_bench import (
    Ack, numbered, persistent_posts, post, publish, scheduled_windows, verify_replay,
)

EVENT = {
    "project": "synthetic/test",
    "channel": "project",
    "kind": "bench",
    "body": {"v": "x" * 92},
}


class DurableBench(unittest.TestCase):
    def test_worker_delay_keeps_original_schedule(self):
        # At 18/s one worker blocked for 100 ms falls behind immediately.
        with patch("durable_bench.time") as clock:
            clock.perf_counter.return_value = 0.0

            def api(path, data, actor):
                clock.perf_counter.return_value += 0.1
                seq = int(data["idempotency_key"][1:]) + 1
                return {"durable": True, "seq": seq, "id": str(seq)}

            acks, elapsed, rate = publish(api, EVENT, 1, 2)
            clock.sleep.assert_not_called()
        self.assertEqual(rate, 18)
        self.assertEqual(elapsed, 0.2)
        second = acks[1]
        self.assertAlmostEqual(second.sent - second.due, 0.1 - 1 / 18)
        self.assertAlmostEqual(second.received - second.sent, 0.1)
        self.assertAlmostEqual(second.received - second.due, 0.2 - 1 / 18)

    def test_receipt_integrity(self):
        receipt = {"durable": True, "seq": 1, "id": "1"}
        for bad in (
            {"durable": False},
            {"seq": True},
            {"id": "2"},
            {"seq": 0, "id": "0"},
        ):
            with self.subTest(bad=bad), self.assertRaises(AssertionError):
                post(Mock(return_value={**receipt, **bad}), EVENT, 1, 0, 0)
        with self.assertRaises(AssertionError):
            publish(Mock(return_value=receipt), EVENT, 2, 2)

    def test_numbered_size(self):
        for size in (100, 1024, 16384):
            event = {**EVENT, "body": {"v": "x" * (size - 8)}}
            for i in (0, 999, 9999, 10000, 14999):
                body = numbered(event, i)["body"]
                self.assertEqual(
                    len(json.dumps(body, separators=(",", ":")).encode()), size
                )
                self.assertEqual(body["v"].rstrip("x"), f"{i:04d}")

    def test_windows_preserve_late_acks_and_partial_tail(self):
        acks = [Ack(i + 1, i, i / 2, i / 2, i / 2) for i in range(21)]
        acks[19] = Ack(20, 19, 9.5, 11.0, 12.0)
        windows = list(scheduled_windows(list(reversed(acks)), 2))
        self.assertEqual(windows, [(0, acks[:20]), (10, acks[20:])])
        for broken in (acks[1:], acks + [acks[-1]]):
            with self.assertRaises(AssertionError):
                list(scheduled_windows(broken, 2))

    def test_persistent_connection_rotates_sender_without_retry(self):
        connections = []

        def connection(*args, **kwargs):
            conn = MagicMock()
            connections.append(conn)
            return conn

        with patch("durable_bench.HTTPConnection", side_effect=connection):
            with persistent_posts("http://127.0.0.1:9876", {"a0": "first", "a1": "second"}) as send:
                conn = connections[-1]
                reply = conn.getresponse.return_value.__enter__.return_value
                reply.status = 200
                reply.read.return_value = b'{"ok":true}'
                for actor in ("a0", "a1"):
                    self.assertEqual(send("/v1/events", {}, actor), {"ok": True})
                self.assertEqual([c.args[3]["Authorization"] for c in conn.request.call_args_list],
                                 ["Bearer first", "Bearer second"])
                reply.status = 307
                with self.assertRaises(RuntimeError):
                    send("/v1/events", {}, "a0")
                self.assertEqual(conn.request.call_count, 3)
            self.assertTrue(all(c.close.called for c in connections))

    def test_only_fixture_loopback_is_allowed(self):
        for url in ("http://example.invalid:123", "http://127.0.0.1", "https://127.0.0.1:123"):
            with self.assertRaises(ValueError), persistent_posts(url, {}):
                self.fail("unexpected benchmark target")

    def test_replay_by_committed_order_across_pages(self):
        acks = [Ack(9, 0, 0, 0, 0), Ack(4, 1, 0, 0, 0)]
        first = {
            **numbered(EVENT, 1),
            "untrusted": True,
            "sender": "a1",
            "seq": 4,
            "id": "4",
        }
        last = {
            **numbered(EVENT, 0),
            "untrusted": True,
            "sender": "a0",
            "seq": 9,
            "id": "9",
        }
        read = Mock(side_effect=[[first], [last], []])
        self.assertEqual(verify_replay(read, EVENT, 2, acks), 9)
        self.assertEqual(read.call_count, 3)
        for index, cursor in enumerate([0, 4, 9]):
            self.assertIn(f"&after={cursor}&", read.call_args_list[index].args[0])
        for rows in ([first], [last, first], [first, first], [first, last, last]):
            with self.assertRaises(AssertionError):
                verify_replay(Mock(side_effect=[rows, []]), EVENT, 2, acks)
        with self.assertRaises(AssertionError):
            verify_replay(Mock(side_effect=[[first, last], None]), EVENT, 2, acks)
        for key in ("body", "project", "sender", "channel", "kind", "id", "untrusted"):
            with self.subTest(key=key), self.assertRaises(AssertionError):
                verify_replay(
                    Mock(side_effect=[[first, {**last, key: "wrong"}], []]),
                    EVENT,
                    2,
                    acks,
                )


if __name__ == "__main__":
    unittest.main()
