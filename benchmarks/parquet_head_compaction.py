"""PERF-P9 many-small-file compaction benchmark on local/disposable S3."""

from __future__ import annotations

import argparse
import gc
import hashlib
import json
import statistics
import subprocess
import sys
import tempfile
import threading
import time
import tracemalloc
import uuid
from pathlib import Path
from unittest.mock import patch

import pyarrow as pa

from supertable import processing


FILES = 64
ROWS_PER_FILE = 32


def _rss():
    with open("/proc/self/status", encoding="ascii") as status:
        for line in status:
            if line.startswith("VmRSS:"):
                return int(line.split()[1]) * 1024
    return 0


def _percentile(values, fraction):
    values = sorted(values)
    position = fraction * (len(values) - 1)
    low = int(position)
    high = min(low + 1, len(values) - 1)
    return values[low] + (values[high] - values[low]) * (position - low)


def _counters(storage, client=None):
    counts = {"exists": 0, "head": 0, "read_parquet": 0}
    original_exists = storage.exists
    original_read = storage.read_parquet

    def exists(path):
        counts["exists"] += 1
        return original_exists(path)

    def read(path, columns=None):
        counts["read_parquet"] += 1
        return original_read(path, columns=columns) if columns else original_read(path)

    storage.exists = exists
    storage.read_parquet = read
    if client is not None:
        original_stat = client.stat_object

        def stat(*args, **kwargs):
            counts["head"] += 1
            return original_stat(*args, **kwargs)

        client.stat_object = stat
    return counts


def _seed(storage):
    snapshot = {"resources": []}
    for index in range(FILES):
        table = pa.table({
            "id": pa.array(range(index * ROWS_PER_FILE, (index + 1) * ROWS_PER_FILE), type=pa.int64()),
            "value": pa.array([f"v-{row}" for row in range(index * ROWS_PER_FILE, (index + 1) * ROWS_PER_FILE)]),
        })
        path = f"source/file_{index:03d}.parquet"
        storage.write_parquet(table, path)
        snapshot["resources"].append({"file": path, "file_size": storage.size(path)})
    return snapshot


def _compact(storage, snapshot, repetition):
    with patch("supertable.processing._get_storage", return_value=storage):
        return processing.compact_resources(
            snapshot=snapshot,
            data_dir=f"merged/run_{repetition}",
            compression_level=1,
            table_config={"max_memory_chunk_size": 1024 * 1024},
            small_only=False,
            must_read=True,
        )


def _validate(storage, result):
    considered, total_rows, resources, sunset = result
    assert considered == FILES and total_rows == FILES * ROWS_PER_FILE
    assert len(sunset) == FILES and resources
    ids = []
    for resource in resources:
        ids.extend(storage.read_parquet(resource["file"]).column("id").to_pylist())
    assert sorted(ids) == list(range(FILES * ROWS_PER_FILE))
    return hashlib.sha256(json.dumps(sorted(ids), separators=(",", ":")).encode()).hexdigest()


def _measure(storage, snapshot, counts, repetition):
    for key in counts:
        counts[key] = 0
    gc.collect()
    baseline = _rss()
    peak = [baseline]
    stop = threading.Event()

    def sample():
        while not stop.wait(0.0005):
            peak[0] = max(peak[0], _rss())

    tracemalloc.start()
    started = time.perf_counter()
    tracer = threading.Thread(target=sample, daemon=True)
    tracer.start()
    result = _compact(storage, snapshot, repetition)
    elapsed = time.perf_counter() - started
    _, python_peak = tracemalloc.get_traced_memory()
    tracemalloc.stop()
    stop.set()
    tracer.join()
    request_counts = dict(counts)
    digest = _validate(storage, result)
    for resource in result[2]:
        storage.delete(resource["file"])
    return {
        "wall_seconds": elapsed,
        "python_peak_bytes": python_peak,
        "rss_peak_bytes": max(peak[0], _rss()),
        "rss_delta_bytes": max(0, peak[0] - baseline),
        "requests": request_counts,
        "digest": digest,
    }


def _summary(measurements):
    return {
        "repetitions": len(measurements),
        "median_wall_seconds": statistics.median(x["wall_seconds"] for x in measurements),
        "p95_wall_seconds": _percentile([x["wall_seconds"] for x in measurements], 0.95),
        "median_python_peak_bytes": statistics.median(x["python_peak_bytes"] for x in measurements),
        "max_python_peak_bytes": max(x["python_peak_bytes"] for x in measurements),
        "median_rss_peak_bytes": statistics.median(x["rss_peak_bytes"] for x in measurements),
        "median_exists_calls": statistics.median(x["requests"]["exists"] for x in measurements),
        "median_head_requests": statistics.median(x["requests"]["head"] for x in measurements),
        "median_compaction_reads": statistics.median(x["requests"]["read_parquet"] for x in measurements),
        "digests": sorted({x["digest"] for x in measurements}),
    }


def _run_local(repetitions):
    from supertable.storage.local_storage import LocalStorage

    with tempfile.TemporaryDirectory(prefix="st_perf_p9_") as root:
        storage = LocalStorage(root=root)
        snapshot = _seed(storage)
        counts = _counters(storage)
        warmup = _compact(storage, snapshot, "warmup")
        _validate(storage, warmup)
        for resource in warmup[2]:
            storage.delete(resource["file"])
        measurements = [_measure(storage, snapshot, counts, index) for index in range(repetitions)]
        return {"summary": _summary(measurements), "measurements": measurements}


def _run_s3(repetitions):
    from minio import Minio
    from supertable.storage.minio_storage import MinioStorage

    server = subprocess.Popen(
        [sys.executable, "-m", "moto.server", "-p", "5000"],
        stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
    )
    bucket = "st-perf-p9-" + uuid.uuid4().hex[:12]
    client = Minio("127.0.0.1:5000", access_key="test", secret_key="test", secure=False)
    try:
        deadline = time.time() + 30
        while True:
            try:
                if not client.list_buckets():
                    pass
                break
            except Exception:
                if time.time() >= deadline:
                    raise
                time.sleep(0.1)
        client.make_bucket(bucket)
        storage = MinioStorage(bucket, client, base_prefix="lake")
        snapshot = _seed(storage)
        counts = _counters(storage, client)
        warmup = _compact(storage, snapshot, "warmup")
        _validate(storage, warmup)
        for resource in warmup[2]:
            storage.delete(resource["file"])
        measurements = [_measure(storage, snapshot, counts, index) for index in range(repetitions)]
        return {"summary": _summary(measurements), "measurements": measurements}
    finally:
        try:
            for item in client.list_objects(bucket, recursive=True):
                client.remove_object(bucket, item.object_name)
            client.remove_bucket(bucket)
        finally:
            server.terminate()
            try:
                server.wait(timeout=10)
            except subprocess.TimeoutExpired:
                server.kill()
                server.wait()


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--backend", choices=("local", "s3", "both"), default="both")
    parser.add_argument("--repetitions", type=int, default=20)
    parser.add_argument("--output", required=True)
    args = parser.parse_args()
    report = {"files": FILES, "rows_per_file": ROWS_PER_FILE, "backends": {}}
    if args.backend in ("local", "both"):
        report["backends"]["local"] = _run_local(args.repetitions)
    if args.backend in ("s3", "both"):
        report["backends"]["s3_moto"] = _run_s3(args.repetitions)
    Path(args.output).write_text(json.dumps(report, indent=2), encoding="utf-8")
    print(json.dumps({name: value["summary"] for name, value in report["backends"].items()}, indent=2))


if __name__ == "__main__":
    main()
