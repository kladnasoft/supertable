"""
An older file proved to hold no NaN in a float key is read once by a process.

A file without the current float statistics marker (written by 3.5.9, or by
``e02b658`` under ``nan_safe_v1``) can carry float bounds that leave finite
rows out, so a write keyed on a float column reads it whatever its bounds
say.  A read that finds no NaN in the key column proves the bounds right, and
the write that publishes records the proof in the snapshot
(``verified_float_key_columns``).

A write that publishes nothing recorded nothing: a ``newer_than`` write whose
rows are all stale read every such file again on every call (N29: 32 of 32
files where the release before read 1).  The proof is now kept by the process
as well, by the file's path and size (``processing._PROVED_FLOAT_COLUMNS``),
and the next write of the process that publishes records it with its commit.

The real writer and reader run here over the hermetic fake Redis on LOCAL
storage.  The older files are written by this writer under an older marker,
and every data file a write reads, or hands to the DuckDB scan, is recorded.

The sibling file
``test_a_float_column_that_holds_a_nan_is_never_proved_free_of_it_end_to_end.py``
holds the other half: a column that holds a NaN is never proved.
"""

from __future__ import annotations

import dataclasses
import uuid

import polars as pl
import pytest

from supertable import processing
from supertable.data_reader import DataReader, engine
from supertable.data_writer import DataWriter
from supertable.simple_table import SimpleTable
from supertable.super_table import SuperTable

ORG = "kladna-soft"
ROLE = "superadmin"
TABLE = "facts"
FILES = 5
ROWS = 3


@pytest.fixture
def lake():
    name = f"proved_{uuid.uuid4().hex[:8]}"
    return SuperTable(name, ORG), DataWriter(super_name=name, organization=ORG)


def _write(lake, frame, keys=(), **options):
    return lake[1].write(
        role_name=ROLE, simple_name=TABLE, data=frame, overwrite_columns=list(keys), **options,
    )


def _rows(lake):
    frame, status, message = DataReader(
        super_name=lake[0].super_name, organization=ORG,
        query=f"SELECT a, b, v, s FROM {TABLE}",
    ).execute(role_name=ROLE, engine=engine.DUCKDB)
    assert str(status).split(".")[-1] == "OK", message
    return sorted(frame.rows())


def _snapshot(lake):
    return SimpleTable(lake[0], TABLE).get_simple_table_snapshot()


def _older_rows(number):
    keys = [float(number * 10 + row) for row in range(ROWS)]
    return pl.DataFrame({
        "a": keys,
        "b": [key + 0.5 for key in keys],
        "v": pl.Series([5] * ROWS, dtype=pl.Int64),
        "s": [f"old{int(key)}" for key in keys],
    })


def _older_files(lake, monkeypatch, marker):
    """Five files with no NaN, written as a release before the marker wrote them."""
    # Nothing is small, so no write merges the older files into a new one.
    lake[1].configure_table(ROLE, TABLE, max_memory_chunk_size=1)
    with monkeypatch.context() as older:
        older.setattr(processing, "SAFE_FLOAT_STATISTICS", marker)
        for number in range(FILES):
            _write(lake, _older_rows(number))
    snapshot, _ = _snapshot(lake)
    files = [resource["file"] for resource in snapshot["resources"]]
    assert len(files) == FILES
    assert {resource.get("float_statistics") for resource in snapshot["resources"]} == {marker}
    return files


@pytest.fixture
def opened(monkeypatch):
    """``opened(files)`` records which of *files* a write reads or hands to the scan."""
    seen: list = []
    watched: set = set()
    read_parquet = processing._read_parquet_safe
    scan = processing._duckdb_probe_overlap_matches

    def tracked_read(path, *args, **kwargs):
        if path in watched:
            seen.append(path)
        return read_parquet(path, *args, **kwargs)

    def tracked_scan(files, *args, **kwargs):
        seen.extend(path for path, _size in files if path in watched)
        return scan(files, *args, **kwargs)

    monkeypatch.setattr(processing, "_read_parquet_safe", tracked_read)
    monkeypatch.setattr(processing, "_duckdb_probe_overlap_matches", tracked_scan)

    def start(files):
        watched.update(files)
        return seen

    return start


def _use_the_probe(monkeypatch, use_probe):
    monkeypatch.setattr(processing, "settings", dataclasses.replace(
        processing.settings, SUPERTABLE_DUCKDB_WRITE_PROBE=use_probe,
    ))


def _stale(key_a, key_b=None):
    """A row of an existing key with an older version than the table's 5."""
    return pl.DataFrame({
        "a": [key_a], "b": [key_a + 0.5 if key_b is None else key_b],
        "v": pl.Series([4], dtype=pl.Int64), "s": ["late"],
    })


@pytest.mark.parametrize("use_probe", [False, True], ids=["join", "probe"])
@pytest.mark.parametrize("marker", [None, "nan_safe_v1"], ids=["unmarked", "nan_safe_v1"])
def test_a_write_whose_rows_are_all_stale_reads_the_older_files_once(
        lake, monkeypatch, opened, marker, use_probe):
    files = _older_files(lake, monkeypatch, marker)
    before, before_path = _snapshot(lake)
    rows = _rows(lake)
    _use_the_probe(monkeypatch, use_probe)
    seen = opened(files)

    # The first write has no proof: it reads every older file.
    assert _write(lake, _stale(21.0), ["a"], newer_than="v") == (4, 0, 0, 0)
    assert sorted(seen) == sorted(files)

    # It published nothing, and the writes after it read the one file that
    # can hold their key (N29: every file, on every call).
    for key in (21.0, 40.0, 2.0):
        seen.clear()
        assert _write(lake, _stale(key), ["a"], newer_than="v") == (4, 0, 0, 0)
        assert seen == [files[int(key) // 10]]

    after, after_path = _snapshot(lake)
    assert after_path == before_path and after == before
    assert _rows(lake) == rows


def test_the_next_write_that_publishes_records_what_a_stale_write_proved(lake, monkeypatch, opened):
    files = _older_files(lake, monkeypatch, "nan_safe_v1")
    _use_the_probe(monkeypatch, False)
    seen = opened(files)
    assert _write(lake, _stale(21.0), ["a"], newer_than="v") == (4, 0, 0, 0)
    assert sorted(seen) == sorted(files)

    # A write that publishes: it reads one older file, and its snapshot says
    # of every older file what the process had proved.
    seen.clear()
    newer = pl.DataFrame({"a": [1.0], "b": [1.5], "v": pl.Series([9], dtype=pl.Int64), "s": ["new"]})
    assert _write(lake, newer, ["a"]) == (4, 1, 1, 1)
    assert seen == [files[0]]
    snapshot, _ = _snapshot(lake)
    recorded = {resource["file"]: resource.get(processing.VERIFIED_FLOAT_KEY_COLUMNS)
                for resource in snapshot["resources"]}
    assert [recorded[file] for file in files] == [["a"]] * FILES

    # A process that has proved nothing itself takes the snapshot's word.
    processing._PROVED_FLOAT_COLUMNS.clear()
    seen.clear()
    assert _write(lake, pl.DataFrame({"a": [31.0]}), ["a"], delete_only=True) == (1, 0, 0, 1)
    assert seen == [files[3]]

    expected = [tuple(row) for number in range(FILES) for row in _older_rows(number).rows()]
    expected = sorted([row for row in expected if row[0] not in (1.0, 31.0)] + [(1.0, 1.5, 9, "new")])
    assert _rows(lake) == expected


def test_what_is_proved_of_one_float_column_says_nothing_of_another(lake, monkeypatch, opened):
    files = _older_files(lake, monkeypatch, None)
    _use_the_probe(monkeypatch, False)
    seen = opened(files)

    assert _write(lake, _stale(21.0), ["a"], newer_than="v") == (4, 0, 0, 0)
    assert sorted(seen) == sorted(files)

    # ``a`` is proved; ``b`` has not been read as a key.
    seen.clear()
    assert _write(lake, _stale(21.0), ["b"], newer_than="v") == (4, 0, 0, 0)
    assert sorted(seen) == sorted(files)

    # Both are proved now, each by its own read.
    for keys in (["a", "b"], ["b"], ["a"]):
        seen.clear()
        assert _write(lake, _stale(21.0), keys, newer_than="v") == (4, 0, 0, 0)
        assert seen == [files[2]]


def test_no_more_files_are_kept_than_the_bound_allows(monkeypatch):
    monkeypatch.setattr(processing, "_PROVED_FLOAT_COLUMNS_MAX_FILES", 2)
    kept = processing._ProvedFloatColumns()
    for number in range(4):
        kept.add(f"data/{number}.parquet", 100 + number, ["a"])
    assert [kept.get(f"data/{number}.parquet", 100 + number) for number in range(4)] == [(), (), ("a",), ("a",)]

    # A file is known by its path and its size, and by each column proved of it.
    kept.add("data/3.parquet", 103, ["b"])
    assert kept.get("data/3.parquet", 103) == ("a", "b")
    assert kept.get("data/3.parquet", 104) == ()
    kept.clear()
    assert kept.get("data/3.parquet", 103) == ()
