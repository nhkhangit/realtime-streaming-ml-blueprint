# Real-Time Streaming & Low-Latency ML Blueprint

[![Streaming ML CI](https://github.com/nhkhangit/realtime-streaming-ml-blueprint/actions/workflows/streaming-ci.yml/badge.svg)](https://github.com/nhkhangit/realtime-streaming-ml-blueprint/actions/workflows/streaming-ci.yml)

Reference architecture combining **Apache Flink–style stateful sliding windows**, **PySpark batch feature pipelines**, and **low-latency online ML scoring (XGBoost serving pattern)**.

---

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

## Quick Verification

```bash
PYTHONPATH=src python -m unittest discover -s tests -v
```
