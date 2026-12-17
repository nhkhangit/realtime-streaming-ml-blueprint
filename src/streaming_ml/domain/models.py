"""Domain entities for real-time rule evaluation and ML scoring."""

from __future__ import annotations

from dataclasses import dataclass, field


@dataclass(frozen=True)
class StreamEvent:
    event_id: str
    entity_id: str
    counterparty_id: str
    amount: float
    timestamp_sec: int
    channel: str = "API"


@dataclass(frozen=True)
class RuleAlert:
    rule_id: str
    severity: str
    reason: str


@dataclass(frozen=True)
class ScoringResult:
    event_id: str
    entity_id: str
    risk_score: float
    tier: str
    alerts: list[RuleAlert] = field(default_factory=list)
    latency_ms: float = 0.0
