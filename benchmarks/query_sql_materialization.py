"""Reproducible PERF-P2 benchmark; synthetic data only, no external services."""

from __future__ import annotations

import argparse
import gc
import hashlib
import json
import math
import statistics
import threading
import time
import tracemalloc
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

import pyarrow as pa
import polars as pl

from supertable.data_reader import Status
from supertable.engine.arrow_result import materialize


def _dataset(columns: int, rows: int = 96_000) -> pa.Table:
    data = {}
    for index in range(columns):
        if index % 4 == 0:
            data[f"int_{index}"] = pa.array([row + index for row in range(rows)], type=pa.int64())
        elif index % 4 == 1:
            data[f"float_{index}"] = pa.array([row * 0.25 + index for row in range(rows)], type=pa.float64())
        elif index % 4 == 2:
            data[f"text_{index}"] = pa.array([f"value-{row}-{index}" for row in range(rows)], type=pa.string())
        else:
            data[f"bool_{index}"] = pa.array([bool(row & 1) for row in range(rows)], type=pa.bool_())
    return pa.table(data)


class _Handle:
    def __init__(self, table: pa.Table, batch_rows: int = 8192):
        self.schema_as_read = table.schema
        self.schema = table.schema
        self.unsigned = ()
        self.unsigned_inside = ()
        self._table = table
        self._batch_rows = batch_rows
        self.closed = 0

    def batches_as_read(self):
        try:
            yield from self._table.to_batches(max_chunksize=self._batch_rows)
        finally:
            self.close()

    def batches(self):
        return self.batches_as_read()

    def close(self):
        self.closed += 1


class _Reader:
    def __init__(self, table):
        self.table = table
        self.query_plan_manager = SimpleNamespace(query_id="benchmark", query_hash="benchmark")
        self.plan_stats = SimpleNamespace(stats=[{"ENGINE": "duckdb"}])
        self.last_handle = None
        self.stream_kwargs = None

    def execute(self, **_kwargs):
        self.last_handle = _Handle(self.table)
        return materialize(self.last_handle), Status.OK, None

    def stream(self, **kwargs):
        self.stream_kwargs = kwargs
        self.last_handle = _Handle(self.table)
        return self.last_handle


def _tag(value):
    if isinstance(value, float):
        if math.isnan(value):
            return {"$number": "nan"}
        if math.isinf(value):
            return {"$number": "+inf" if value > 0 else "-inf"}
        return value
    if isinstance(value, list):
        return [_tag(item) for item in value]
    if isinstance(value, tuple):
        return tuple(_tag(item) for item in value)
    if isinstance(value, dict):
        return {key: _tag(item) for key, item in value.items()}
    return value


def _legacy(table):
    """The pre-PERF-P2 implementation, retained for same-process comparison."""
    from supertable.engine.arrow_result import as_python

    reader = _Reader(table)
    with patch("supertable.data_reader.DataReader", return_value=reader):
        frame, status, message = __import__("supertable.data_reader", fromlist=["DataReader"]).DataReader(
            organization="org", super_name="lake", query="SELECT * FROM t", source="sdk",
        ).execute(role_name="role", engine="duckdb", with_scan=False, row_cap=96_000)
    assert status is Status.OK, message
    columns = list(frame.columns)
    rows = [[_tag(value) for value in row] for row in as_python(frame)]
    meta = [{"name": column, "type": str(frame[column].dtype), "nullable": True} for column in columns]
    return columns, rows, meta


def _current(table):
    from supertable.data_reader import query_sql

    reader = _Reader(table)
    with patch("supertable.data_reader.DataReader", return_value=reader):
        result = query_sql("org", "lake", "SELECT * FROM t", 96_000, "duckdb", "role")
    assert reader.last_handle is not None
    return result


def _rss():
    with open("/proc/self/status", encoding="ascii") as status:
        for line in status:
            if line.startswith("VmRSS:"):
                return int(line.split()[1]) * 1024
    return 0


def _measure(function, table):
    gc.collect()
    baseline = _rss()
    peak = [baseline]
    stop = threading.Event()

    def sample():
        while not stop.wait(0.0005):
            peak[0] = max(peak[0], _rss())

    tracer = threading.Thread(target=sample, daemon=True)
    tracemalloc.start()
    started = time.perf_counter()
    tracer.start()
    result = function(table)
    elapsed = time.perf_counter() - started
    _, python_peak = tracemalloc.get_traced_memory()
    tracemalloc.stop()
    stop.set()
    tracer.join()
    peak[0] = max(peak[0], _rss())
    digest = hashlib.sha256(json.dumps(
        result, ensure_ascii=False, allow_nan=False, separators=(",", ":"),
    ).encode("utf-8")).hexdigest()
    del result
    return {
        "wall_seconds": elapsed,
        "python_peak_bytes": python_peak,
        "rss_peak_bytes": peak[0],
        "rss_delta_bytes": max(0, peak[0] - baseline),
        "digest": digest,
    }


def _summary(measurements):
    walls = sorted(item["wall_seconds"] for item in measurements)
    # Linear percentile, matching numpy.percentile's default interpolation.
    position = 0.95 * (len(walls) - 1)
    low = int(position)
    high = min(low + 1, len(walls) - 1)
    p95 = walls[low] + (walls[high] - walls[low]) * (position - low)
    return {
        "repetitions": len(walls),
        "median_wall_seconds": statistics.median(walls),
        "p95_wall_seconds": p95,
        "median_python_peak_bytes": statistics.median(item["python_peak_bytes"] for item in measurements),
        "max_python_peak_bytes": max(item["python_peak_bytes"] for item in measurements),
        "median_rss_peak_bytes": statistics.median(item["rss_peak_bytes"] for item in measurements),
        "max_rss_delta_bytes": max(item["rss_delta_bytes"] for item in measurements),
        "digests": sorted({item["digest"] for item in measurements}),
    }


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--implementation", choices=("current", "legacy", "compare"), default="current")
    parser.add_argument("--repetitions", type=int, default=20)
    parser.add_argument("--output", required=True)
    args = parser.parse_args()
    report = {"implementation": args.implementation, "datasets": {}}
    for columns in (11, 24):
        table = _dataset(columns)
        key = f"96000x{columns}"
        if args.implementation == "compare":
            functions = {"legacy": _legacy, "current": _current}
        else:
            functions = {args.implementation: _legacy if args.implementation == "legacy" else _current}
        report["datasets"][key] = {}
        for name, function in functions.items():
            _measure(function, table)  # warm-up, including imports and allocators
            measurements = [_measure(function, table) for _ in range(args.repetitions)]
            report["datasets"][key][name] = {
                "summary": _summary(measurements), "measurements": measurements,
            }
        del table
        gc.collect()
    Path(args.output).write_text(json.dumps(report, indent=2), encoding="utf-8")
    print(json.dumps({
        key: {name: value["summary"] for name, value in datasets.items()}
        for key, datasets in report["datasets"].items()
    }, indent=2))


if __name__ == "__main__":
    main()
