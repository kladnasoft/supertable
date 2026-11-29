"""
An upsert or a delete finds the same rows whichever way it looks for them.

Before a write reads a file for the rows it replaces, files are ruled out by
the stored bounds of their key columns and, for small files, by the key
values the process remembers of them; with ``SUPERTABLE_DUCKDB_WRITE_PROBE``
the rows are found by a DuckDB scan first.  Each is a faster way to the rows
that reading every file and matching in polars finds, and a file ruled out
that holds a matching row is a row the write did not replace: the old row
stays in the table beside the new one, or a delete leaves it.

Here the same writes are made three ways (as shipped, with nothing ruled
out, and with the write probe) for key values where a comparison is easy to
get wrong: NaN, the two zeros, infinities, the empty string, strings that
differ in case, accent or a trailing space, values at the ends of the integer
range, dates and times with and without a zone, decimals, NULL.  The three
tables have to hold the same rows, and for the kinds where equality is not in
question, the rows named here.
"""
from __future__ import annotations

import dataclasses
import datetime as dt
import uuid
from decimal import Decimal

import polars as pl
import pytest

import supertable.processing as processing
from supertable.config.settings import settings as real_settings
from supertable.data_reader import DataReader, engine
from supertable.data_writer import DataWriter
from supertable.super_table import SuperTable

ORG = "kladna-soft"
ROLE = "superadmin"
T = "facts"
NAN = float("nan")
UTC = dt.timezone.utc

# kind -> (the keys of the first file, the keys upserted or deleted, the type,
#          the first file's rows that are left, by position; None where the
#          answer is only required to be the same three ways)
CASES = {
    "nan": ([1.0, NAN, 3.0], [NAN], pl.Float64, None),
    "the two zeros": ([-0.0, 5.0], [0.0], pl.Float64, None),
    "infinities": ([float("inf"), 1.0, float("-inf")], [float("inf"), float("-inf")], pl.Float64, [1]),
    "empty string": (["", "b", "c"], [""], pl.Utf8, [1, 2]),
    "unicode": (["é", "z", "😀", "a"], ["😀", "é"], pl.Utf8, [1, 3]),
    "case": (["A", "a", "B", "b"], ["a", "B"], pl.Utf8, [0, 3]),
    "accent": (["e", "é", "E"], ["é"], pl.Utf8, [0, 2]),
    "trailing space": (["x", "x ", " x"], ["x"], pl.Utf8, [1, 2]),
    "bool": ([True, False], [False], pl.Boolean, [0]),
    "ends of the integers": ([2**63 - 1, -2**63, 0], [2**63 - 1, -2**63], pl.Int64, [2]),
    "date": ([dt.date(2024, 1, 1), dt.date(2025, 6, 1)], [dt.date(2025, 6, 1)], pl.Date, [0]),
    "datetime": ([dt.datetime(2024, 1, 1, 0, 0, 1), dt.datetime(2025, 6, 1)],
                 [dt.datetime(2025, 6, 1)], pl.Datetime("us"), [0]),
    "datetime with a zone": ([dt.datetime(2024, 1, 1, tzinfo=UTC), dt.datetime(2025, 6, 1, 23, 30, tzinfo=UTC)],
                             [dt.datetime(2025, 6, 1, 23, 30, tzinfo=UTC)], pl.Datetime("us", "UTC"), [0]),
    "datetime in nanoseconds": ([dt.datetime(2024, 1, 1, 0, 0, 0, 1), dt.datetime(2025, 6, 1, 0, 0, 0, 999999)],
                                [dt.datetime(2025, 6, 1, 0, 0, 0, 999999)], pl.Datetime("ns"), [0]),
    "decimal": ([Decimal("1.10"), Decimal("2.20")], [Decimal("2.20")], pl.Decimal(10, 2), [0]),
    "null among values": ([None, 1, 5], [None, 5], pl.Int64, [1]),
    "a key that is in no file": ([1, 2, 3], [7], pl.Int64, [0, 1, 2]),
    "every key": ([1, 2, 3], [3, 1, 2], pl.Int64, []),
}

WAYS = ["as shipped", "nothing ruled out", "write probe"]


class Lake:
    def __init__(self, monkeypatch, way):
        monkeypatch.setattr(processing, "settings", dataclasses.replace(
            real_settings, SUPERTABLE_DUCKDB_WRITE_PROBE=(way == "write probe")))
        if way == "nothing ruled out":
            keep = lambda overlapping_files, *args, **kwargs: overlapping_files     # noqa: E731
            monkeypatch.setattr("supertable.data_writer.prune_overlapping_files_by_stats", keep)
            monkeypatch.setattr(processing, "drop_files_without_incoming_keys", keep)
        self.sup = f"ways_{uuid.uuid4().hex[:10]}"
        SuperTable(self.sup, ORG)
        self.writer = DataWriter(super_name=self.sup, organization=ORG)
        self.writer.configure_table(role_name=ROLE, simple_name=T, max_memory_chunk_size=1024)

    def write(self, keys, dtype, label, **kwargs):
        frame = pl.DataFrame({"k": pl.Series("k", keys, dtype=dtype),
                              "val": [f"{label}{i}" for i in range(len(keys))]})
        return self.writer.write(role_name=ROLE, simple_name=T, data=frame, **kwargs)

    def another_process(self):
        """Nothing is remembered of the files: what rules them out is what is stored."""
        processing._TOMBSTONE_CACHE.clear()
        processing._STATS_CACHE.clear()
        processing._FILE_KEY_VALUES.clear()
        self.writer = DataWriter(super_name=self.sup, organization=ORG)

    def vals(self):
        frame, status, message = DataReader(
            super_name=self.sup, organization=ORG, query=f"SELECT val FROM {T}",
        ).execute(role_name=ROLE, engine=engine.DUCKDB)
        assert str(status).endswith("OK"), message
        return sorted(frame["val"].to_list())


def after(monkeypatch, kind, operation, remembered):
    """What the table holds after the operation, and what the write reported, each way."""
    first, second, dtype, _ = CASES[kind]
    out = {}
    for way in WAYS:
        with monkeypatch.context() as patched:
            lake = Lake(patched, way)
            lake.write(first, dtype, "old", overwrite_columns=[])
            # more files beside it, so that there is something to rule out
            lake.write(first[:1], dtype, "beside", overwrite_columns=[])
            lake.write(first[-1:], dtype, "after", overwrite_columns=[])
            if not remembered:
                lake.another_process()
            result = lake.write(second, dtype, "new", overwrite_columns=["k"],
                                delete_only=(operation == "delete"))
            out[way] = (lake.vals(), result[2], result[3])
            processing._FILE_KEY_VALUES.clear()
    return out


@pytest.mark.parametrize("operation, remembered", [
    ("upsert", False), ("upsert", True), ("delete", False),
], ids=["upsert, another process", "upsert, the process that wrote", "delete, another process"])
@pytest.mark.parametrize("kind", sorted(CASES))
def test_the_same_rows_whichever_way(monkeypatch, kind, operation, remembered):
    first, second, _, left = CASES[kind]
    out = after(monkeypatch, kind, operation, remembered)
    assert out["nothing ruled out"] == out["as shipped"], out
    assert out["write probe"] == out["as shipped"], out
    if left is None:
        return
    vals, inserted, deleted = out["as shipped"]
    # the rows written beside the first file have its first and its last key
    beside = [] if 0 not in left else ["beside0"]
    last = [] if (len(first) - 1) not in left else ["after0"]
    new = [f"new{i}" for i in range(len(second))] if operation == "upsert" else []
    assert vals == sorted([f"old{i}" for i in left] + beside + last + new)
    assert inserted == len(new)
    assert deleted == (len(first) - len(left)) + (1 - len(beside)) + (1 - len(last))


def test_the_ways_are_three_ways(monkeypatch):
    """The comparison above compares something: with the probe on the rows are found by the
    scan, and with nothing ruled out every file is read."""
    first, second, dtype, _ = CASES["case"]
    scans, files_read = [], {}
    real_scan = processing._duckdb_probe_overlap_matches
    real_read = processing._read_parquet_safe

    def scan(*args, **kwargs):
        found = real_scan(*args, **kwargs)
        scans.append(found)
        return found

    for way in WAYS:
        with monkeypatch.context() as patched:
            lake = Lake(patched, way)
            lake.write(first, dtype, "old", overwrite_columns=[])
            lake.write(["zz"], dtype, "beside", overwrite_columns=[])
            lake.another_process()
            read = files_read[way] = []
            patched.setattr(processing, "_duckdb_probe_overlap_matches", scan)
            patched.setattr(processing, "_read_parquet_safe",
                            lambda path, *a, **k: (read.append(path), real_read(path, *a, **k))[1])
            scans.clear()
            lake.write(second, dtype, "new", overwrite_columns=["k"])
            data = [p for p in read if "/data/" in p]
            if way == "write probe":
                assert len(scans) == 1 and scans[0] is not None and scans[0].height >= 2
                assert data == []                            # the scan found the rows; no file was read for them
            elif way == "nothing ruled out":
                assert scans == [] and len(data) == 2        # both files
            else:
                assert scans == [] and len(data) == 1        # the file of "zz" was ruled out by its bounds
