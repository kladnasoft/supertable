"""
Which files a write keeps after their last row is deleted.

A read shows a user column spelled as a case variant of a system column under
a name it decides from every file that holds such a spelling, in the
snapshot's order (``engine.legacy_columns.file_projections``): a column for
each spelling where a file holds two spellings set in one row or of two
types, one column named by the first spelling met otherwise, and the suffixes
in the order the spellings are met.  Dropping a file can change that for the
files that stay.  ``files_kept_for_their_names`` keeps a dead file only where
its leaving would show a value of a row that stays under another name, and of
several only the fewest that leave every value where it was; every other
file leaves, as before.  It reads a file only where the names cannot answer.

``tests/characterization/test_a_delete_keeps_legacy_columns_as_they_were_read_end_to_end.py``
deletes the rows of such files through the writer.
"""
from __future__ import annotations

import os
from types import SimpleNamespace
from unittest.mock import patch

import polars as pl
import pytest

os.environ.setdefault("SUPERTABLE_ORGANIZATION", "test_org")
os.environ.setdefault("SUPERTABLE_SUPERUSER_TOKEN", "test_token")

from supertable import processing  # noqa: E402
from supertable.legacy_columns import NAMES_CHECKED_KEY  # noqa: E402
from supertable.processing import files_kept_for_their_names, reclaim_fully_dead_files  # noqa: E402
from supertable.storage.local_storage import LocalStorage  # noqa: E402

R, r, TS = "__ROWID__", "__RowId__", "__TIMESTAMP__"


class Files:
    """The table's files, read as the writer reads them, and what was read."""

    def __init__(self, monkeypatch):
        self.frames: dict = {}
        self.reads: list = []
        processing._SPELLINGS_APART.clear()
        processing._LIVE_VALUE_AT.clear()
        monkeypatch.setattr(processing, "_get_storage", lambda: SimpleNamespace(endpoint=None))
        monkeypatch.setattr(processing, "_read_parquet_safe", self.read)

    def read(self, path, profiler=None, file_size=0, columns=None, required=False, must_exist=False):
        self.reads.append((path, tuple(columns or ())))
        frame = self.frames[path]
        present = [c for c in (columns or frame.columns) if c in frame.columns]
        return frame.select(present or frame.columns)

    def table(self, **files):
        """A snapshot and statistics as 3.5.9 left them (no exact type, the
        system columns left out): *files* gives each file's rows, row ids
        included, in the snapshot's order."""
        resources, rows = [], []
        for name, data in files.items():
            frame = pl.DataFrame(data)
            self.frames[name] = frame
            user = [c for c in frame.columns if c not in ("__rowid__", "__timestamp__")]
            resources.append({"file": name, "rows": frame.height, "file_size": 1000, "columns": len(user) + 2})
            rows += [{"file_path": name, "row_group_id": 0, "column_name": c, "physical_type": "INT64",
                      "logical_type": ""} for c in user]
        return {"snapshot_version": 3, "resources": resources}, pl.DataFrame(rows)


def vector(*rowids):
    return pl.DataFrame({"__file__": ["?"] * len(rowids), "__rowid__": list(rowids)},
                        schema={"__file__": pl.String, "__rowid__": pl.Int64})


@pytest.fixture
def files(monkeypatch):
    return Files(monkeypatch)


# file A: k=1 with both spellings in one row (rowid 1); file B: k=2 __ROWID__, k=3 __RowId__
A = {"k": [1], R: [101], r: [201], "__rowid__": [1]}
B = {"k": [2, 3], R: [102, None], r: [None, 203], "__rowid__": [2, 3]}


def test_the_file_that_keeps_two_spellings_apart_stays_while_a_value_would_move(files):
    snapshot, stats = files.table(A=A, B=B)
    # without A, B's spellings are one column named __ROWID___1: 203 would move there
    assert files_kept_for_their_names(snapshot, stats, {"A"}, vector(1)) == {"A"}


def test_it_leaves_where_the_spelling_that_stays_keeps_its_name(files):
    snapshot, stats = files.table(A=A, B={"k": [2], R: [102], "__rowid__": [2]})
    # 102 is shown as __ROWID___1 with A and without it
    assert files_kept_for_their_names(snapshot, stats, {"A"}, vector(1)) == frozenset()


def test_it_stays_where_the_spelling_that_stays_would_take_the_first_name(files):
    snapshot, stats = files.table(A=A, B={"k": [3], r: [203], "__rowid__": [3]})
    assert files_kept_for_their_names(snapshot, stats, {"A"}, vector(1)) == {"A"}


def test_a_value_in_a_deleted_row_holds_no_file_back(files):
    snapshot, stats = files.table(A=A, B=B)
    assert files_kept_for_their_names(snapshot, stats, {"A"}, vector(1, 3)) == frozenset()


def test_the_first_file_to_hold_a_spelling_stays_where_the_suffixes_would_change_places(files):
    snapshot, stats = files.table(
        F1={"k": [1, 2], r: [201, 202], "__rowid__": [1, 2]},
        F2={"k": [3], R: [103], r: [203], "__rowid__": [3]},               # both in one row
        F3={"k": [4, 5], r: [204, 205], "__rowid__": [4, 5]})
    assert files_kept_for_their_names(snapshot, stats, {"F1"}, vector(1, 2)) == {"F1"}
    # F3 repeats a spelling F1 holds first: it leaves
    assert files_kept_for_their_names(snapshot, stats, {"F3"}, vector(1, 2, 4, 5)) == frozenset()


def test_the_first_spelling_met_names_the_one_column(files):
    snapshot, stats = files.table(L1={"k": [1, 2], R: [101, 102], "__rowid__": [1, 2]},
                                  L2={"k": [3, 4], r: [203, 204], "__rowid__": [3, 4]})
    # one column, __ROWID___1; without L1 it would be __RowId___1
    assert files_kept_for_their_names(snapshot, stats, {"L1"}, vector(1, 2)) == {"L1"}


def test_a_column_the_table_spells_one_way_reads_no_file(files):
    snapshot, stats = files.table(F1={"k": [1, 2], R: [101, 102], "__rowid__": [1, 2]},
                                  F2={"k": [3], R: [103], "__rowid__": [3]})
    assert files_kept_for_their_names(snapshot, stats, {"F1"}, vector(1, 2)) == frozenset()
    assert files.reads == []


def test_of_several_dead_files_only_the_fewest_stay(files):
    snapshot, stats = files.table(A=A, T={"k": [7], TS: [7], "__rowid__": [7]}, B=B)
    assert files_kept_for_their_names(snapshot, stats, {"A", "T"}, vector(1, 7)) == {"A"}


def test_two_types_keep_two_spellings_apart_without_a_row_holding_both(files):
    apart = pl.DataFrame({"k": [1, 2], R: [101, None], r: [None, "x"], "__rowid__": [1, 2]},
                         schema={"k": pl.Int64, R: pl.Int64, r: pl.String, "__rowid__": pl.Int64})
    snapshot, stats = files.table(A=apart, B={"k": [3], r: ["y"], "__rowid__": [3]})
    assert files_kept_for_their_names(snapshot, stats, {"A"}, vector(1, 2)) == {"A"}


def test_types_are_told_apart_as_duckdb_tells_them_apart(tmp_path):
    """The reader asks DuckDB (``engine.legacy_columns._check_file``)."""
    import datetime as dt

    import duckdb

    day, moment = dt.date(2020, 1, 1), dt.datetime(2020, 1, 1)
    columns = {
        "null": pl.Series([None], dtype=pl.Null), "i32": pl.Series([1], dtype=pl.Int32),
        "i64": pl.Series([1], dtype=pl.Int64), "u32": pl.Series([1], dtype=pl.UInt32),
        "f32": pl.Series([1.0], dtype=pl.Float32), "f64": pl.Series([1.0]),
        "str": pl.Series(["a"]), "cat": pl.Series(["a"], dtype=pl.Categorical),
        "enum": pl.Series(["a"], dtype=pl.Enum(["a"])), "bin": pl.Series([b"a"]),
        "dec10": pl.Series(["1.5"]).str.to_decimal(scale=2).cast(pl.Decimal(10, 2)),
        "dec12": pl.Series(["1.5"]).str.to_decimal(scale=2).cast(pl.Decimal(12, 2)),
        "date": pl.Series([day]), "time": pl.Series([dt.time(1, 2)]), "dur": pl.Series([dt.timedelta(1)]),
        "dur_ms": pl.Series([dt.timedelta(1)], dtype=pl.Duration("ms")),
        "ms": pl.Series([moment], dtype=pl.Datetime("ms")), "us": pl.Series([moment], dtype=pl.Datetime("us")),
        "ns": pl.Series([moment], dtype=pl.Datetime("ns")),
        "utc": pl.Series([moment], dtype=pl.Datetime("us", "UTC")),
        "bud": pl.Series([moment], dtype=pl.Datetime("ms", "Europe/Budapest")),
        "ns_utc": pl.Series([moment], dtype=pl.Datetime("ns", "UTC")),
        "list64": pl.Series([[1]]), "list32": pl.Series([[1]], dtype=pl.List(pl.Int32)),
        "listcat": pl.Series([["a"]], dtype=pl.List(pl.Categorical)), "liststr": pl.Series([["a"]]),
        "array": pl.Series([[1, 2]], dtype=pl.Array(pl.Int64, 2)), "u8": pl.Series([1], dtype=pl.UInt8),
        "i8": pl.Series([1], dtype=pl.Int8), "i16": pl.Series([1], dtype=pl.Int16),
        "struct": pl.Series([{"a": 1}]), "struct2": pl.Series([{"b": 1}]), "structms": pl.Series([{"a": moment}], dtype=pl.Struct({"a": pl.Datetime("ms")})),
        "structus": pl.Series([{"a": moment}], dtype=pl.Struct({"a": pl.Datetime("us")})),
        "bool": pl.Series([True]),
    }
    path = str(tmp_path / "types.parquet")
    pl.DataFrame(columns).write_parquet(path)
    read = pl.read_parquet(path)
    described = dict((row[0], row[1]) for row in duckdb.connect().execute(
        f"DESCRIBE SELECT * FROM read_parquet('{path}')").fetchall())
    for a in columns:
        for b in columns:
            same_here = processing._as_a_read_types_it(read.schema[a]) == processing._as_a_read_types_it(read.schema[b])
            assert same_here == (described[a] == described[b]), (a, b, described[a], described[b])


def test_what_was_read_once_is_not_read_again_while_it_holds(files):
    snapshot, stats = files.table(A=A, B=B)
    assert files_kept_for_their_names(snapshot, stats, {"A"}, vector(1)) == {"A"}
    reads = len(files.reads)
    assert files_kept_for_their_names(snapshot, stats, {"A"}, vector(1)) == {"A"}
    assert len(files.reads) == reads, "whether the spellings are apart, and a live row of B, are remembered"
    # the row remembered is deleted: B is asked again
    assert files_kept_for_their_names(snapshot, stats, {"A"}, vector(1, 3)) == frozenset()
    assert files.reads[reads:] == [("B", ("__RowId__", "__rowid__"))]


def test_an_ordinary_table_is_answered_from_its_snapshot_alone(files, monkeypatch):
    """The writes of every table go through this one."""
    snapshot, stats = files.table(F1={"k": [1], "v": [1], "__rowid__": [1]}, F2={"k": [2], "v": [2], "__rowid__": [2]})
    snapshot[NAMES_CHECKED_KEY] = snapshot["snapshot_version"]
    asked = []
    real = processing._column_kinds
    monkeypatch.setattr(processing, "_column_kinds", lambda frame: asked.append(1) or real(frame))
    assert files_kept_for_their_names(snapshot, stats, {"F1"}, vector(1)) == frozenset()
    assert asked == [] and files.reads == []


def test_names_the_statistics_do_not_tell_are_read_from_the_footer(files, monkeypatch):
    snapshot, stats = files.table(A=A, B=B)
    snapshot["resources"][1]["columns"] = 9                     # B: more columns than the statistics tell of
    footers = []

    def footer(path, profiler=None):
        footers.append(path)
        names = list(files.frames[path].columns)
        return SimpleNamespace(schema=SimpleNamespace(to_arrow_schema=lambda: SimpleNamespace(names=names)))

    monkeypatch.setattr(processing, "_read_footer_metadata", footer)
    assert files_kept_for_their_names(snapshot, stats, {"A"}, vector(1)) == {"A"}
    assert footers == ["B"]


def test_a_file_that_cannot_be_read_keeps_every_dead_file_with_a_spelling(files, monkeypatch):
    def broken(*args, **kwargs):
        raise OSError("storage down")

    snapshot, stats = files.table(A=A, P={"k": [5], "v": [5], "__rowid__": [5]}, B=B)
    monkeypatch.setattr(processing, "_read_parquet_safe", broken)
    assert files_kept_for_their_names(snapshot, stats, {"A", "P"}, vector(1, 5)) == {"A"}


def test_a_failed_value_read_protects_literal_suffixes_but_releases_unrelated_files(files, monkeypatch):
    snapshot, stats = files.table(A=A, P={"k": [5], "v": [5], "__rowid__": [5]},
                                  S={"k": [6], R + "_1": [6], "__rowid__": [6]}, B=B)

    def broken(*args, **kwargs):
        raise OSError("storage down")

    monkeypatch.setattr(processing, "_read_parquet_safe", broken)
    dead = {"A", "P", "S"}
    assert files_kept_for_their_names(snapshot, stats, dead, vector(1, 5, 6)) == {"A", "S"}

    # Without statistics or a footer the names cannot be checked.
    monkeypatch.setattr(processing, "_read_footer_metadata", broken)
    assert files_kept_for_their_names(snapshot, None, dead, vector(1, 5, 6)) == dead


@pytest.fixture
def storage():
    processing._storage = None
    with patch.object(processing, "get_storage", return_value=LocalStorage()):
        yield
    processing._storage = None


def test_the_reclaim_drops_what_keep_does_not_hold_back(storage, tmp_path):
    resources = [{"file": "A", "rows": 1}, {"file": "C", "rows": 1}, {"file": "D", "rows": 2}]
    dv = pl.DataFrame({"__file__": ["A", "C", "D"], "__rowid__": [1, 3, 4]})
    asked = []
    gone, path, left = reclaim_fully_dead_files(
        resources=resources, combined_dv=dv, tombstone_dir=str(tmp_path / "tombstone"), compression_level=1,
        names_are_true=True, keep=lambda dead: asked.append(dead) or {"A"})
    assert asked == [frozenset({"A", "C"})]
    assert gone == {"C"}
    assert sorted(left.get_column("__rowid__").to_list()) == [1, 4]          # A's rows stay hidden
