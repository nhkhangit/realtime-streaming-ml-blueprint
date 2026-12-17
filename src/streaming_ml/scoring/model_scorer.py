"""Low-latency gradient-boosted tree ensemble scorer (XGBoost serving pattern)."""

from __future__ import annotations

import math


class LowLatencyTreeScorer:
    """Deterministic additive-tree risk scorer modeling real-time XGBoost inference."""

    def score(self, features: dict[str, float]) -> tuple[float, str]:
        margin = -2.1
        tx_count = features.get("tx_count_window", 0.0)
        distinct_cp = features.get("distinct_counterparties", 0.0)
        amount_ratio = features.get("amount_ratio", 0.0)

        # Tree 1: Velocity burst split
        margin += 1.35 if tx_count >= 5.0 else (-0.25 if tx_count <= 2.0 else 0.35)
        # Tree 2: Fan-out split
        margin += 1.20 if distinct_cp >= 4.0 else (0.20 if distinct_cp >= 2.0 else -0.30)
        # Tree 3: Normalized ticket-size split
        margin += 1.50 if amount_ratio >= 1.0 else (0.45 if amount_ratio >= 0.5 else -0.35)

        prob = 1.0 / (1.0 + math.exp(-margin))
        rounded = round(prob, 4)
        if rounded >= 0.75:
            tier = "HIGH_RISK"
        elif rounded >= 0.40:
            tier = "MEDIUM_RISK"
        else:
            tier = "LOW_RISK"
        return rounded, tier
