"""Stateful sliding-window rule engine mirroring Apache Flink keyed state."""

from __future__ import annotations

from bisect import insort_right
from collections import defaultdict, deque
from operator import attrgetter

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
        if window_seconds < 0:
            raise ValueError("window_seconds cannot be negative")
        self.window_seconds = window_seconds
        self.max_events_in_window = max_events_in_window
        self.high_amount_threshold = high_amount_threshold
        self.max_distinct_counterparties = max_distinct_counterparties
        self._state: dict[str, deque[StreamEvent]] = defaultdict(deque)

    def evaluate(self, event: StreamEvent) -> tuple[list[RuleAlert], dict[str, float]]:
        buf = self._state[event.entity_id]
        # Keep the inclusive window anchored at the newest timestamp for this entity.
        latest = max(event.timestamp_sec, buf[-1].timestamp_sec) if buf else event.timestamp_sec
        cutoff = latest - self.window_seconds
        while buf and buf[0].timestamp_sec < cutoff:
            buf.popleft()

        previous = next((e for e in buf if e.event_id == event.event_id), None)
        if previous is not None and previous != event:
            raise ValueError("conflicting payload for an active event ID")
        accepted = previous is None and event.timestamp_sec >= cutoff
        if accepted:
            if not buf or event.timestamp_sec >= buf[-1].timestamp_sec:
                buf.append(event)
            else:
                insort_right(buf, event, key=attrgetter("timestamp_sec"))

        tx_count = len(buf)
        window_sum = sum(e.amount for e in buf)
        distinct_counterparties = len({e.counterparty_id for e in buf})

        features = {
            "tx_count_window": float(tx_count),
            "window_sum": float(window_sum),
            "distinct_counterparties": float(distinct_counterparties),
            "amount_ratio": event.amount / max(1.0, self.high_amount_threshold),
        }
        if not accepted:
            return [], features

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

        return alerts, features
