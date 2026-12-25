"""Inspect committed Flink output with Spark, Iceberg and ClickHouse."""
import argparse
import json
import os
import secrets
import subprocess
import time
import urllib.request
from contextlib import contextmanager
from pathlib import Path

from local_broker import free_port
from replay import java, job


@contextmanager
def object_store(root):
    """Only share synthetic local credentials with the MinIO and Spark children."""
    endpoint = f"127.0.0.1:{free_port()}"
    env = dict(os.environ, MINIO_ENDPOINT=f"http://{endpoint}",
               MINIO_ROOT_USER="lab" + secrets.token_hex(5),
               MINIO_ROOT_PASSWORD=secrets.token_hex(24),
               MINIO_BROWSER="off", MINIO_UPDATE="off", AWS_EC2_METADATA_DISABLED="true")
    with (root / "minio.log").open("w") as log:
        proc = subprocess.Popen(["minio", "server", "--address", endpoint, root / "objects"],
                                env=env, stdout=log, stderr=subprocess.STDOUT)
        try:
            for _ in range(100):
                if proc.poll() is not None:
                    raise RuntimeError(f"MinIO stopped. See {log.name}")
                try:
                    with urllib.request.urlopen(
                        env["MINIO_ENDPOINT"] + "/minio/health/ready", timeout=1
                    ):
                        break
                except OSError:
                    time.sleep(0.2)
            else:
                raise TimeoutError("MinIO did not start")
            yield env
        finally:
            proc.terminate()
            try:
                proc.wait(timeout=10)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait()


def clickhouse(root, expected):
    sql = """
        SELECT count() AS deliveries, uniqExact(seq) AS distinct_seq,
          countIf(outcome = 'applied') AS awarded,
          countIf(outcome = 'duplicate') AS duplicates,
          countIf(outcome = 'conflict') AS conflicts, sum(points) AS points,
          sum(alert) AS high_value_alerts, sum(late) AS behind_watermark,
          countIf(skew > 0) AS out_of_order, max(skew) AS max_skew_ms
        FROM file('decisions/part-*', CSV,
          'seq UInt64, shop UInt32, order_id UInt64, outcome String, points UInt32,
           alert UInt8, late UInt8, skew UInt64')
        FORMAT JSONEachRow
    """
    result = subprocess.check_output(
        ["clickhouse", "local", "--max_threads=3", "--query", sql], cwd=root, text=True
    )
    counts = {k: int(v) for k, v in json.loads(result).items()}
    for key, count in counts.items():
        reference = expected["deliveries" if key == "distinct_seq" else key]
        if count != reference:
            raise ValueError(f"{key} has {count}, expected {reference}")
    return counts


def reconcile(root, use_minio=False, use_clickhouse=False):
    cmd = java("batch", "Reconcile", root)
    if use_minio:
        with object_store(root) as env:
            job(root, "spark", cmd, env=env)
    else:
        job(root, "spark", cmd)
    summary = json.loads((root / "reconciliation.json").read_text())
    stream = json.loads((root / "stream.json").read_text())
    if summary["awarded"] != stream["orders"] or summary["deliveries"] != stream["kafka_records"]:
        raise ValueError("Order count or delivery count changed during replay")
    report = {"flink": stream, "spark": summary}
    if use_clickhouse:
        report["clickhouse"] = clickhouse(root, summary)
    text = json.dumps(report, indent=2)
    (root / "report.json").write_text(text + "\n")
    print(text)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("directory", type=Path)
    parser.add_argument("--minio", action="store_true")
    parser.add_argument("--clickhouse", action="store_true")
    args = parser.parse_args()
    reconcile(args.directory.resolve(), args.minio, args.clickhouse)
