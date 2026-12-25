# How many times can a delivered order earn points?

[Full run on one million orders](evidence/million.json) · [Source](stream/src/main/java/store/geometal/Rewards.java) · [Independent SQL](batch/src/main/java/store/geometal/Reconcile.java)

A courier can retry with the same delivery ID or send a fresh ID for the same purchase. Deduplicating only by delivery ID overpays the second case. Here the unit of work is one complete award per (shop, order). A changed amount of points creates a reconciliation item and preserves the first award.

## Reproduce with Docker Compose

From `lab/` on Linux x86-64, allow approximately 8 GiB of free memory for the build. The first run compiles MinIO from a pinned source revision and downloads Maven dependencies.

```sh
docker compose build replay
ORDERS=30000 docker compose up --abort-on-container-exit --exit-code-from replay
docker compose down
ORDERS=1000000 docker compose up --abort-on-container-exit --exit-code-from replay
docker compose down
```

Each run creates a new topic and an exclusive directory under `work/`. Read `report.json` there. The script starts a loopback MinIO server with random credentials for this run only. ClickHouse Local reads committed files in the same container. The broker lives on the Compose network. Remove old work directories after inspecting them.

## Native Linux path

Use Python 3.10+, JDK 17, Maven 3.9, Kafka 3.9.1 unpacked at `KAFKA_HOME`, MinIO and ClickHouse 25.8 on PATH. From `lab/` run:

```sh
mvn -B -ntp -f stream/pom.xml compile dependency:build-classpath -Dmdep.outputFile=target/classpath
mvn -B -ntp -f batch/pom.xml compile dependency:build-classpath -Dmdep.outputFile=target/classpath
python3 replay.py --orders 1000000 --minio --clickhouse
```

Omit both optional switches to use Iceberg on disk and the Spark oracle alone. The local launcher owns an ephemeral KRaft process, terminates the first Flink JVM, and restarts it with the completed checkpoint. It stops its processes at the end. The CI drill exercises the full Compose path on a smaller input.

## Data contract and failure drill

1. [Produce](stream/src/main/java/store/geometal/Produce.java) writes an ordered CSV and four Kafka partitions. It retries every 50th delivery, changes the delivery ID every 100th order, and adds a conflicting points request every 1,000th order. Every 97th timestamp trails by 12 seconds. All messages for a shop use the same partition.
2. Flink timestamps messages, assigns a five-second out-of-orderness allowance, and partitions state by shop. A message behind the operator watermark is counted and still processed for financial correctness. The high-value flag is a reproducible rule of 99,000 cents or more on an accepted order. It is a signal for review, not a finding of fraud.
3. [The harness](replay.py) waits for a completed checkpoint with records, kills the JVM and starts another JVM. It compares the restored task counters to that checkpoint, then waits for a durable file-sink commit of the entire finite input.
4. Spark reads the original CSV into an Iceberg table. It orders attempts by sequence, ranks them per business key and recomputes each decision. Bidirectional SQL `EXCEPT ALL` catches offsetting mistakes, lost messages and duplicate outputs. Iceberg stores the source and summary in MinIO with a local H2 catalog. [ClickHouse](reconcile.py) separately checks unique sequences, points, status counts, alerts and event-time diagnostics.

## What the measured run establishes

On 25 December 2026, one Linux host ran Java 17, Kafka 3.9.1, Flink 1.20.3, Spark 3.5.6, Iceberg 1.9.2, MinIO and ClickHouse Local. Spark matched all 1,031,000 decisions, including 30,000 retries and 1,000 conflicts. One million orders received 50,500,000 points. The worker resumed both subtasks 5.911 s after the kill. The end-to-end Flink interval includes start-up, deliberate first-pass pacing and restart. Input generation and Spark reconciliation run outside that interval.

The backlog at checkpoint counts produced records minus snapshotted decisions. The per-shop skew counts event-time regressions. The behind-watermark count also depends on scheduling and partition progress. It can vary between runs. The finite ledger grows with distinct orders. A long-running service needs an explicit retention and replay policy backed by a durable business key. The local drill measures process recovery on one host with intact storage.

## Thực hành tiếng Việt

Thử đổi khoảng trễ watermark và chạy lại cùng số đơn. So sánh số bản ghi đến muộn với số lần cộng điểm. Kết quả phải giữ nguyên tổng điểm, kể cả khi Flink phải đọc lại dữ liệu sau sự cố. Mở báo cáo và xác nhận hai số `verified_missing`, `verified_unexpected` cùng bằng 0.
