"""Deterministic checks for the paced fanout driver."""

import unittest

from paced import Fanout


class Paced(unittest.TestCase):
    def setUp(self):
        event = {
            "project": "synthetic/demo",
            "channel": "project",
            "kind": "bench",
            "body": {"v": "xxxxvalue"},
        }
        self.run_data = Fanout(event, 2, 2, 10)
        self.run_data.start = 0
        self.run_data.sent = [0.001, 0.105]

    def frame(self, i, **changes):
        event = {
            **self.run_data.messages[i],
            "sender": f"a{i}",
            "untrusted": True,
            **changes,
        }
        return {"type": "event", "event": event}

    def test_last_reader_keeps_schedule_and_matches_by_number(self):
        trial = self.run_data
        for reader in (0, 1):
            trial.accept(
                reader, {"type": "published", "receipt": {"durable": False}}, 0.12
            )
        trial.accept(0, self.frame(0), 0.003)
        trial.accept(0, self.frame(1), 0.107)
        trial.accept(1, self.frame(1), 0.108)
        trial.accept(1, self.frame(0), 0.110)
        result = trial.summary([])
        self.assertEqual(result["complete"], 2)
        self.assertEqual(result["receipts"], 2)
        self.assertEqual(result["scheduled_p50_p95_p99_ms"], [8, 110, 110])
        self.assertEqual(result["last_reader_p50_p95_p99_ms"], [3, 109, 109])
        self.assertEqual(result["over_10ms_or_incomplete"], 1)

    def test_unsent_and_incomplete_are_distinct(self):
        trial = self.run_data
        trial.sent.pop()
        trial.accept(0, self.frame(0), 0.003)
        result = trial.summary(["lagged"])
        self.assertEqual(result["unsent"], 1)
        self.assertEqual(result["incomplete_attempts"], 1)
        self.assertEqual(result["unobserved_after_attempt"], 1)
        self.assertEqual(result["over_10ms_or_incomplete"], 2)
        self.assertIsNone(result["scheduled_p50_p95_p99_ms"])
        self.assertIsNone(result["complete_per_second"])
        with self.assertRaises(AssertionError):
            trial.accept(0, self.frame(1), 0.1)

    def test_wrong_payload_scope_sender_and_duplicates_fail(self):
        trial = self.run_data
        for changes in (
            {"body": {"v": "0000wrong"}},
            {"project": "other/demo"},
            {"sender": "a1"},
            {"untrusted": False},
            {"seq": 1},
        ):
            with self.subTest(changes=changes), self.assertRaises(AssertionError):
                trial.accept(0, self.frame(0, **changes), 0.1)
        trial.accept(0, self.frame(0), 0.1)
        with self.assertRaises(AssertionError):
            trial.accept(0, self.frame(0), 0.2)


if __name__ == "__main__":
    unittest.main()
