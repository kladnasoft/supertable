"""
A keyed write is refused, or carried out, the same whichever way the rows it
replaces are found.

A keyed write finds its rows by a join in polars, or by a scan in DuckDB that
stands in for it (``SUPERTABLE_DUCKDB_WRITE_PROBE``); before either, files are
ruled out by the statistics and by what this process remembers of small files.
Three places where the arrangement decided the outcome:

* **An Enum version beside a text version.**  The join refused the pair
  (``VersionNotComparable``).  The scan reads what the file holds, which is
  text for both, and compared them as texts.  They are compared as texts by
  the join as well.

* **A version column that is nested in a file.**  The statistics name a
  nested column by its leaves, so the question "what is this column in that
  file" found no row for it and nothing objected to the scan, which then
  declared every incoming row stale beside a struct.  The join refuses the
  write; a file that holds the column nested is left to the join.

* **A file remembered for another key.**  A file written by a write keyed on
  ``k`` is remembered for ``k``.  A later write keyed on ``k`` and ``g`` was
  ruled out of it by the values of ``k`` alone, and so never met the join
  that refuses its ``g`` (text beside the file's whole numbers): refused where
  its ``k`` lay in the file, carried out where it did not.  A file is ruled
  out only while it is known what every key column of the write is in it.

Held here on the parts; ``tests/characterization`` writes through the writer.
"""
from __future__ import annotations

import dataclasses

import polars as pl
import pyarrow.parquet as pq
import pytest

from supertable import processing as proc
from supertable.processing import (
    ROWID_COL,
    STATS_SCHEMA,
    VersionNotComparable,
    _is_newer,
    _stats_rows_for_metadata,
    _the_scan_compares_as_the_join,
    delete_pairs_to_list,
    drop_files_without_incoming_keys,
    remember_file_key_values,
    resolve_overwrite_writes,
)
from supertable.storage.local_storage import LocalStorage

AMZ = pl.Enum(["a", "m", "z"])
ZMA = pl.Enum(["z", "m", "a"])


def table(folder, frames):
    files, described, first = [], [], 0
    for number, frame in enumerate(frames):
        frame = frame.with_columns(pl.Series(ROWID_COL, range(first, first + frame.height), dtype=pl.Int64))
        first += frame.height
        path = str(folder / f"file_{number}.parquet")
        frame.write_parquet(path, statistics=True)
        files.append((path, True, (folder / f"file_{number}.parquet").stat().st_size))
        described.extend(_stats_rows_for_metadata(path, pq.read_metadata(path)))
    return files, pl.DataFrame(described, schema=STATS_SCHEMA)


@pytest.fixture(params=["the join", "the scan"])
def route(request, monkeypatch):
    from supertable.config.settings import settings
    monkeypatch.setattr(proc, "_get_storage", lambda: LocalStorage())
    monkeypatch.setattr(proc, "settings", dataclasses.replace(
        settings, SUPERTABLE_DUCKDB_WRITE_PROBE=request.param == "the scan"))
    return request.param


def resolve(incoming, files, stats, keys=("k",), newer_than="v"):
    filtered, pairs = resolve_overwrite_writes(
        incoming_df=incoming, overlapping_files=set(files), overwrite_columns=list(keys),
        newer_than_col=newer_than, statistics=stats)
    return filtered, sorted(rowid for _file, rowid in delete_pairs_to_list(pairs))


def versions(dtype, *values) -> pl.Series:
    return pl.Series("v", list(values), dtype=dtype)


# ---------------------------------------------------------------------------
# An Enum beside text
# ---------------------------------------------------------------------------

@pytest.mark.parametrize("incoming, existing", [
    (AMZ, pl.Utf8), (pl.Utf8, AMZ), (ZMA, pl.Utf8), (pl.Utf8, ZMA), (AMZ, pl.Categorical), (pl.Categorical, ZMA),
], ids=str)
def test_an_enum_beside_text_uses_the_incoming_order(incoming, existing):
    frame = pl.DataFrame({"a": pl.Series(["a", "m", "z", None], dtype=incoming),
                          "b": pl.Series(["m", "m", "m", "m"], dtype=existing)})

    newer = frame.select(_is_newer(pl.col("a"), pl.col("b"), frame.schema["a"], frame.schema["b"])).to_series()

    expected = [True, False, False, None] if incoming == ZMA else [False, False, True, None]
    assert newer.to_list() == expected


def test_two_enums_of_one_type_are_compared_in_their_own_order_as_before():
    frame = pl.DataFrame({"a": pl.Series(["a", "m", "z"], dtype=ZMA), "b": pl.Series(["m", "m", "m"], dtype=ZMA)})

    assert frame.select(_is_newer(pl.col("a"), pl.col("b"), ZMA, ZMA)).to_series().to_list() == [True, False, False]


def test_two_enums_of_two_types_are_refused_as_before():
    with pytest.raises(VersionNotComparable, match="'rev'"):
        _is_newer(pl.col("a"), pl.col("b"), AMZ, ZMA, column="rev")
    with pytest.raises(VersionNotComparable):
        _is_newer(pl.col("a"), pl.col("b"), AMZ, pl.Int64)


@pytest.mark.parametrize("stored, sent", [(pl.Utf8, AMZ), (AMZ, pl.Utf8), (ZMA, pl.Utf8), (pl.Utf8, ZMA)], ids=str)
def test_the_join_and_the_scan_take_such_a_write_alike(tmp_path, route, stored, sent):
    files, stats = table(tmp_path, [pl.DataFrame({"k": [1, 2, 3], "v": versions(stored, "m", "m", "m")})])
    incoming = pl.DataFrame({"k": [1, 2, 3], "v": versions(sent, "a", "m", "z"), "tag": ["x", "y", "z"]})

    filtered, deleted = resolve(incoming, files, stats)

    kept = 1 if sent == ZMA else 3
    assert filtered["k"].to_list() == [kept] and deleted == [kept - 1]


# ---------------------------------------------------------------------------
# A version column that is nested in a file
# ---------------------------------------------------------------------------

def nested(kind: str, *texts) -> pl.Series:
    if kind == "struct":
        return pl.Series("v", [{"a": text} for text in texts], dtype=pl.Struct({"a": pl.Utf8}))
    return pl.Series("v", [[text] for text in texts], dtype=pl.List(pl.Utf8))


@pytest.mark.parametrize("kind", ["struct", "list"])
def test_a_version_that_is_nested_in_the_file_is_refused_on_both_routes(tmp_path, route, kind):
    files, stats = table(tmp_path, [pl.DataFrame({"k": [1, 2, 3], "v": nested(kind, "m", "m", "m")})])
    incoming = pl.DataFrame({"k": [1, 2, 3], "v": ["a", "m", "z"]})

    with pytest.raises(VersionNotComparable):
        resolve(incoming, files, stats)                      # the scan, beside a struct: every row stale, no error


@pytest.mark.parametrize("kind", ["struct", "list"])
def test_the_scan_does_not_stand_in_beside_a_file_that_holds_the_column_nested(tmp_path, monkeypatch, kind):
    monkeypatch.setattr(proc, "_get_storage", lambda: LocalStorage())
    plain = pl.DataFrame({"k": [1, 2], "v": ["m", "m"]})
    incoming = pl.DataFrame({"k": [1, 2], "v": ["a", "z"]})
    one, stats_one = table(tmp_path, [plain])
    two, stats_two = table(tmp_path, [plain, pl.DataFrame({"k": [3], "v": nested(kind, "m")})])

    def stands_in(files, stats, columns=("k", "v")):
        return _the_scan_compares_as_the_join(incoming, list(columns), [(f, size) for f, _o, size in files], stats)

    assert stands_in(one, stats_one) is True
    assert stands_in(two, stats_two) is False                # was True
    assert stands_in(two, stats_two, columns=("k",)) is True, "the key is plain in both files"


def test_a_dotted_name_from_before_the_exact_type_may_be_a_field_of_the_column(tmp_path, monkeypatch):
    monkeypatch.setattr(proc, "_get_storage", lambda: LocalStorage())
    files, stats = table(tmp_path, [pl.DataFrame({"k": [1], "v": nested("struct", "m")})])
    before = stats.with_columns(pl.lit(None, dtype=pl.Utf8).alias("exact_type"))
    incoming = pl.DataFrame({"k": [1], "v": ["z"]})

    assert _the_scan_compares_as_the_join(
        incoming, ["k", "v"], [(f, size) for f, _o, size in files], before) is False


# ---------------------------------------------------------------------------
# A key or a version column named like the vector's file column
# ---------------------------------------------------------------------------

FILE = proc.TOMBSTONE_FILE_COL


@pytest.mark.parametrize("columns", [[FILE], ["k", FILE], ["k", "__FILE__"]])
def test_the_scan_does_not_stand_in_for_a_column_named_like_the_vectors_file_column(tmp_path, monkeypatch, columns):
    """The scan returns each row's file under that name: a key or a version
    column of the name was returned under it instead, and the caller's
    values became the file names of the pairs."""
    monkeypatch.setattr(proc, "_get_storage", lambda: LocalStorage())
    frame = pl.DataFrame({name: [1, 2] for name in dict.fromkeys(columns + ["k"])})
    files, stats = table(tmp_path, [frame])

    assert _the_scan_compares_as_the_join(frame, columns, [(f, size) for f, _o, size in files], stats) is False
    assert _the_scan_compares_as_the_join(frame, ["k"], [(f, size) for f, _o, size in files], stats) is True


def test_the_pairs_of_such_a_write_name_the_tables_files_on_both_routes(tmp_path, route):
    files, stats = table(tmp_path, [pl.DataFrame({FILE: [1, 2, 3], "uid": [0, 1, 2]})])
    incoming = pl.DataFrame({FILE: [2, 3], "uid": [10, 11]})

    _filtered, pairs = resolve_overwrite_writes(
        incoming_df=incoming, overlapping_files=set(files), overwrite_columns=[FILE],
        newer_than_col=None, statistics=stats)

    assert sorted(delete_pairs_to_list(pairs)) == [(files[0][0], 1), (files[0][0], 2)]   # the scan: ('2', 1), ('3', 2)


# ---------------------------------------------------------------------------
# A file remembered for another key
# ---------------------------------------------------------------------------

@pytest.fixture
def nothing_remembered():
    proc._FILE_KEY_VALUES.clear()
    yield
    proc._FILE_KEY_VALUES.clear()


def test_a_file_is_not_ruled_out_while_one_of_the_writes_key_columns_is_not_known_in_it(nothing_remembered):
    entry = ("file.parquet", True, 1000)
    held = pl.DataFrame({"k": [1, 2], "g": [10, 20]})
    remember_file_key_values("file.parquet", 1000, held, ["k"])                  # met by a write keyed on k
    far = pl.DataFrame({"k": [50], "g": ["text"]})

    assert drop_files_without_incoming_keys([entry], far.select("k"), ["k"]) == []       # k = 50 is not in it
    assert drop_files_without_incoming_keys([entry], far, ["k", "g"]) == [entry]         # was []: g never met the join


def test_once_the_file_is_known_for_every_key_it_is_ruled_out_or_left_for_the_join(nothing_remembered):
    entry = ("file.parquet", True, 1000)
    held = pl.DataFrame({"k": [1, 2], "g": [10, 20]})
    remember_file_key_values("file.parquet", 1000, held, ["k", "g"])

    assert drop_files_without_incoming_keys([entry], pl.DataFrame({"k": [50], "g": [10]}), ["k", "g"]) == []
    assert drop_files_without_incoming_keys([entry], pl.DataFrame({"k": [1], "g": [10]}), ["k", "g"]) == [entry]
    # text beside the file's whole numbers: left for the join, wherever k lies
    for k in (1, 50):
        assert drop_files_without_incoming_keys(
            [entry], pl.DataFrame({"k": [k], "g": ["text"]}), ["k", "g"]) == [entry]


def test_a_file_that_is_not_remembered_is_kept_as_before(nothing_remembered):
    entry = ("other.parquet", True, 1000)

    assert drop_files_without_incoming_keys([entry], pl.DataFrame({"k": [50]}), ["k"]) == [entry]
