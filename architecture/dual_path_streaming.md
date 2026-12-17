# Dual-Path Streaming & Low-Latency ML Serving Architecture

## Hot Path vs Cold Path Separation

1. **Hot Path (Sub-Second / Online):**
   - Events stream from Kafka topics into **Apache Flink** keyed sliding windows (`keyBy(entity_id)`).
   - Stateful rule evaluators check velocity spikes, distinct counterparty bursts, and amount thresholds in memory.
   - Normalized real-time features join precomputed offline entity profiles (from PostgreSQL/Redis) for low-latency tree-ensemble scoring (`XGBoost` pattern).
2. **Cold Path (Batch / Feature Engineering):**
   - Historical event logs land in object storage (S3) and are transformed by **PySpark** batch pipelines to compute 30/90-day baselines, model calibration metrics, and retraining datasets.
