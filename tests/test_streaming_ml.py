"""Unit tests for sliding-window streaming rules and low-latency ML scoring."""

from __future__ import annotations

import unittest

from streaming_ml.domain.models import StreamEvent
from streaming_ml.pipeline.processor import RealtimeDecisionPipeline
from streaming_ml.rules.window_engine import SlidingWindowRuleEngine


class TestStreamingMlPipeline(unittest.TestCase):
    def test_sliding_window_expires_old_events_and_flags_fanout(self) -> None:
        engine = SlidingWindowRuleEngine(
            window_seconds=60,
            max_events_in_window=3,
            high_amount_threshold=5000.0,
            max_distinct_counterparties=2,
        )
        engine.evaluate(StreamEvent("e1", "ent-1", "cp-a", 100.0, 1000))
        engine.evaluate(StreamEvent("e2", "ent-1", "cp-b", 200.0, 1010))
        engine.evaluate(StreamEvent("e3", "ent-1", "cp-c", 300.0, 1020))
        alerts, features = engine.evaluate(StreamEvent("e4", "ent-1", "cp-d", 6000.0, 1030))

        rule_ids = {a.rule_id for a in alerts}
        self.assertEqual(
            rule_ids,
            {"VELOCITY_SPIKE", "HIGH_VALUE_EVENT", "COUNTERPARTY_FANOUT"},
        )
        self.assertEqual(features["tx_count_window"], 4.0)

        # Advance past 60s window: previous 4 events expire
        later_alerts, later_features = engine.evaluate(
            StreamEvent("e5", "ent-1", "cp-a", 50.0, 1200)
        )
        self.assertEqual(later_alerts, [])
        self.assertEqual(later_features["tx_count_window"], 1.0)

    def test_realtime_decision_pipeline_meets_low_latency_sla(self) -> None:
        pipeline = RealtimeDecisionPipeline()
        for idx in range(5):
            res = pipeline.process(
                StreamEvent(f"ev-{idx}", "ent-9", f"cp-{idx}", 12_000.0, 2000 + idx)
            )
        self.assertEqual(res.tier, "HIGH_RISK")
        self.assertGreaterEqual(res.risk_score, 0.75)
        self.assertLess(res.latency_ms, 50.0)


if __name__ == "__main__":
    unittest.main()
