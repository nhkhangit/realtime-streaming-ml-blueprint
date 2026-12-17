"""Stateful sliding-window rule engine mirroring Apache Flink keyed state."""

from __future__ import annotations

from collections import defaultdict, deque

from streaming_ml.domain.models import RuleAlert, StreamEvent


class SlidingWindowRuleEngine:
    """Evaluates composable streaming rules over a keyed sliding time window."""

    def __init__(
        self,
        window_seconds: int = 300,
        max_events_in_window: int = 5,
        high_amount_threshold: float = 10_000.0,
        max_distinct_counterparties: int = 3,
    ) -> None:
        self.window_seconds = window_seconds
        self.max_events_in_window = max_events_in_window
        self.high_amount_threshold = high_amount_threshold
        self.max_distinct_counterparties = max_distinct_counterparties
        self._state: dict[str, deque[StreamEvent]] = defaultdict(deque)

    def evaluate(self, event: StreamEvent) -> tuple[list[RuleAlert], dict[str, float]]:
        buf = self._state[event.entity_id]
        cutoff = event.timestamp_sec - self.window_seconds
        while buf and buf[0].timestamp_sec < cutoff:
            buf.popleft()
        buf.append(event)

        tx_count = len(buf)
        window_sum = sum(e.amount for e in buf)
        distinct_counterparties = len({e.counterparty_id for e in buf})

        alerts: list[RuleAlert] = []
        if tx_count > self.max_events_in_window:
            alerts.append(
                RuleAlert(
                    rule_id="VELOCITY_SPIKE",
                    severity="HIGH",
                    reason=f"{tx_count} events inside {self.window_seconds}s window",
                )
            )
        if event.amount >= self.high_amount_threshold:
            alerts.append(
                RuleAlert(
                    rule_id="HIGH_VALUE_EVENT",
                    severity="MEDIUM",
                    reason=f"amount {event.amount:.2f} >= {self.high_amount_threshold:.2f}",
                )
            )
        if distinct_counterparties > self.max_distinct_counterparties:
            alerts.append(
                RuleAlert(
                    rule_id="COUNTERPARTY_FANOUT",
                    severity="HIGH",
                    reason=f"{distinct_counterparties} distinct counterparties in window",
                )
            )

        features = {
            "tx_count_window": float(tx_count),
            "window_sum": float(window_sum),
            "distinct_counterparties": float(distinct_counterparties),
            "amount_ratio": event.amount / max(1.0, self.high_amount_threshold),
        }
        return alerts, features
