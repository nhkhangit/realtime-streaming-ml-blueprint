"""Unified real-time event processor combining Flink-style rules and ML scoring."""

from __future__ import annotations

import time

from streaming_ml.domain.models import ScoringResult, StreamEvent
from streaming_ml.rules.window_engine import SlidingWindowRuleEngine
from streaming_ml.scoring.model_scorer import LowLatencyTreeScorer


class RealtimeDecisionPipeline:
    def __init__(
        self,
        rule_engine: SlidingWindowRuleEngine | None = None,
        scorer: LowLatencyTreeScorer | None = None,
    ) -> None:
        self.rule_engine = rule_engine or SlidingWindowRuleEngine()
        self.scorer = scorer or LowLatencyTreeScorer()

    def process(self, event: StreamEvent) -> ScoringResult:
        t0 = time.perf_counter()
        alerts, features = self.rule_engine.evaluate(event)
        score, tier = self.scorer.score(features)
        latency_ms = round((time.perf_counter() - t0) * 1000.0, 3)
        return ScoringResult(
            event_id=event.event_id,
            entity_id=event.entity_id,
            risk_score=score,
            tier=tier,
            alerts=alerts,
            latency_ms=latency_ms,
        )
