"""Event-time counts must survive retries and disorder inside a key."""

import unittest

from streaming_ml.domain.models import StreamEvent
from streaming_ml.rules.window_engine import SlidingWindowRuleEngine


def event(t, key="shop", eid=None, amount=10):
    return StreamEvent(eid or str(t), key, "partner", amount, t)


class WindowTest(unittest.TestCase):
    def test_late_arrival_cannot_hide_behind_a_newer_event(self):
        for times in ((10, 100, 110), (100, 10, 110), (100, 70, 110, 10)):
            with self.subTest(times=times):
                engine = SlidingWindowRuleEngine(window_seconds=60)
                for t in times:
                    _, f = engine.evaluate(event(t))
                expected = [t for t in times if max(times) - 60 <= t]
                self.assertEqual(f["tx_count_window"], len(expected))
                self.assertEqual(f["window_sum"], 10 * len(expected))

    def test_edges_keys_and_replay(self):
        engine = SlidingWindowRuleEngine(window_seconds=60, max_events_in_window=1)
        engine.evaluate(event(110))
        engine.evaluate(event(1_000, "other"))
        alerts, f = engine.evaluate(event(50))
        self.assertEqual(len(alerts), 1)
        self.assertEqual(f["tx_count_window"], 2)
        self.assertEqual(engine.evaluate(event(50)), ([], f))
        with self.assertRaises(ValueError):
            engine.evaluate(event(50, amount=15))
        self.assertEqual(engine.evaluate(event(49, amount=20_000))[0], [])
        self.assertEqual(engine.evaluate(event(111))[1]["tx_count_window"], 2)

    def test_simultaneous_distinct_events_count(self):
        engine = SlidingWindowRuleEngine(window_seconds=60)
        engine.evaluate(event(25, eid="d1"))
        self.assertEqual(engine.evaluate(event(25, eid="d2"))[1]["window_sum"], 20)
