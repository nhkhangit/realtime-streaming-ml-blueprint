# Real-Time Streaming & Low-Latency ML Blueprint

[![Streaming ML CI](https://github.com/nhkhangit/realtime-streaming-ml-blueprint/actions/workflows/streaming-ci.yml/badge.svg)](https://github.com/nhkhangit/realtime-streaming-ml-blueprint/actions/workflows/streaming-ci.yml)

Reference architecture combining **Apache Flink–style stateful sliding windows**, **PySpark batch feature pipelines**, and **low-latency online ML scoring (XGBoost serving pattern)**.

---

## Can a worker crash change loyalty balances?

[Replay one million orders](lab/README.md) using Kafka, Flink, Spark, MinIO, Iceberg and ClickHouse. Kill a worker and compare every streaming decision with an independent batch reconstruction. The [saved run](lab/evidence/million.json) has 1,031,000 deliveries, 1,000,000 awards and zero missing or unexpected decisions.

## Dual-Path Streaming & Scoring Architecture

```mermaid
flowchart LR
    Kafka["Kafka Event Stream"] --> Flink["Keyed Sliding Window\n(Apache Flink Pattern)"]
    Flink --> Rules["Stateful Rule Engine\n(Velocity · Fan-Out · Value)"]
    Flink --> Scorer["Online Tree Scorer\n(Low-Latency ML Serving)"]
    Kafka --> S3["Object Storage (S3)"] --> PySpark["PySpark Batch Feature Store"]
    PySpark -. "Offline Baselines" .-> Scorer
```

[Edit this diagram in Geometal](https://tools.geometal.store/mermaid-sandbox#mau=streaming-ml) and add a freshness check between PySpark and the online scorer. What should the scorer do when the baseline is more than a day old?

## Implemented Modules

- [`window_engine.py`](./src/streaming_ml/rules/window_engine.py): Keyed sliding-window anomaly rules with automatic TTL eviction.
- [`model_scorer.py`](./src/streaming_ml/scoring/model_scorer.py): Sub-millisecond tree-ensemble risk scoring (`LOW_RISK`, `MEDIUM_RISK`, `HIGH_RISK`).
- [`processor.py`](./src/streaming_ml/pipeline/processor.py): Unified decision pipeline combining rule alerts and ML probability scores.
- [`dual_path_streaming.md`](./architecture/dual_path_streaming.md): Hot-path vs cold-path feature-store architecture notes.

## When an old payment arrives last

The Python rule engine tracks the newest timestamp per entity. With a 60-second
window, both `10 → 100 → 110` and `100 → 10 → 110` count two payments at second
110. An event exactly at second 50 still belongs in that snapshot. Advancing one
entity never expires another entity's history.

An exact retry of an active event or an expired arrival emits no new rule alert.
A changed payload for an active ID raises `ValueError`. Deduplication is scoped to
this in-memory window, so a durable reward ledger must still enforce one award
per order across restarts. [Regression cases](tests/test_event_time.py)

## Quick Verification

```bash
PYTHONPATH=src python -m unittest discover -s tests -v
```
