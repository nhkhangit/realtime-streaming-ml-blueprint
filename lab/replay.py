"""Produce one finite Kafka log, kill a Flink JVM and reconcile its committed output."""
import argparse
import json
import os
import subprocess
import time
import uuid
from contextlib import nullcontext
from datetime import datetime, timezone
from pathlib import Path

from local_broker import kafka

LAB = Path(__file__).resolve().parent
OPEN = ["java.lang", "java.util", "java.io", "java.nio", "java.net", "sun.nio.ch",
        "java.util.concurrent", "java.lang.invoke"]


def java(module, main, *args):
    target = LAB / module / "target"
    cp = os.pathsep.join([str(target / "classes"), (target / "classpath").read_text().strip()])
    return ["java", "-Xmx2304m", "-XX:ActiveProcessorCount=4", "-Duser.timezone=UTC",
            "-Dorg.slf4j.simpleLogger.defaultLogLevel=warn",
            *[f"--add-opens=java.base/{name}=ALL-UNNAMED" for name in OPEN],
            "-cp", cp, "store.geometal." + main, *map(str, args)]


def job(root, name, args, timeout=420, env=None):
    print(name, flush=True)
    with (root / f"{name}.log").open("w") as log:
        r = subprocess.run(args, cwd=root, timeout=timeout, stdout=log,
                           stderr=subprocess.STDOUT, env=env)
        if r.returncode:
            raise RuntimeError(f"Job failed. See {log.name}")


def wait_checkpoint(root, process, sent):
    deadline = time.monotonic() + 120
    while process.poll() is None and time.monotonic() < deadline:
        for meta in (root / "checkpoints").glob("*/chk-*/_metadata"):
            number = meta.parent.name.split("-")[1]
            counters = list(root.glob(f"checkpoint-{number}-*"))
            if len(counters) == 2:
                values = [file.read_text() for file in counters]
                if all(values) and sent // 20 <= sum(map(int, values)) < sent:
                    return meta.parent, sorted(map(int, values))
        time.sleep(0.04)
    raise RuntimeError(f"No non-empty checkpoint. See {root / 'first.log'}")


def stream(root, broker, count):
    topic = "rewards-" + uuid.uuid4().hex
    args = (broker, topic, root)
    job(root, "produce", java("stream", "Produce", *args, count))
    sent = int((root / "sent").read_text())
    command = java("stream", "Rewards", *args)
    print(f"Kafka accepted {sent} records. Waiting for a checkpoint.", flush=True)
    start = time.monotonic()
    with (root / "first.log").open("w") as log:
        worker = subprocess.Popen(command, cwd=root, stdout=log, stderr=subprocess.STDOUT)
        try:
            checkpoint, before = wait_checkpoint(root, worker, sent)
        finally:
            worker.kill()
            worker.wait()
    crash = time.time()
    print(f"Stopped worker after {sum(before)} deliveries at {checkpoint.name}", flush=True)
    job(root, "restore", [*command, str(checkpoint)])
    elapsed = time.monotonic() - start
    markers = list(root.glob("resumed-*"))
    restored = sorted(int(p.read_text()) for p in markers)
    if restored != before:
        raise RuntimeError(f"Unexpected restored state {restored}, expected {before}")
    seconds = max(file.stat().st_mtime for file in markers) - crash
    return {
        "orders": count, "kafka_records": sent, "partitions": 4, "parallelism": 2,
        "checkpoint": checkpoint.name, "snapshot_records": sum(before),
        "restored_records": sum(restored), "lag_at_checkpoint_records": sent - sum(before),
        "seconds_to_both_tasks_processing": round(seconds, 3),
        "flink_wall_seconds_including_restart": round(elapsed, 3),
        "records_per_second_including_restart": round(sent / elapsed, 1),
    }


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--orders", type=int, default=1000000)
    parser.add_argument("--broker", help="Kafka in the isolated Compose network")
    parser.add_argument("--out", type=Path, default=LAB / "work" / uuid.uuid4().hex[:12])
    parser.add_argument("--stream-only", action="store_true")
    parser.add_argument("--minio", action="store_true")
    parser.add_argument("--clickhouse", action="store_true")
    args = parser.parse_args()
    if not 20000 <= args.orders <= 2000000:
        parser.error("Use 20,000 to 2,000,000 orders for this bounded lab")
    root = args.out.resolve()
    root.mkdir(parents=True, exist_ok=False)
    print(f"Run directory {root}", flush=True)
    with (nullcontext(args.broker) if args.broker else kafka(root)) as broker:
        result = stream(root, broker, args.orders)
    result["timestamp_utc"] = datetime.now(timezone.utc).isoformat(timespec="seconds")
    (root / "stream.json").write_text(json.dumps(result, indent=2) + "\n")
    if not args.stream_only:
        from reconcile import reconcile

        reconcile(root, args.minio, args.clickhouse)
    else:
        print(json.dumps(result, indent=2))


if __name__ == "__main__":
    main()
