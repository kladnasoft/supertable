"""
A float key column that holds a NaN is never proved free of it.

polars writes wrong float bounds for a row group of several pages when one
page holds a NaN: the bounds are those of the other page (N01).  A file
without the current float statistics marker can be such a file, so a write
keyed on a float column reads it whatever its bounds say.  Only a read that
finds no NaN in the key column lets later writes trust the bounds
(``verified_float_key_columns`` in the snapshot, and what the process keeps
of its own reads).

Here the file holds a NaN: in the first page or the second, in a live row or
in one that has been deleted and still lies in the file.  Every row asked for
below lies in the page the wrong bounds leave out.  A write that took the
file for proved would not find it: a stale row would be written beside the
row it is older than, a delete would delete nothing, an upsert would leave
the old row beside the new one, each reporting success.

The real writer and reader run over the hermetic fake Redis on LOCAL storage;
the older file is written by this writer's polars encoder under an older
marker, as ``test_n01_a_finite_delete_matches_rows_in_an_old_multi_page_float_file``
writes it.
"""

from __future__ import annotations

import dataclasses
import io
import uuid

import polars as pl
import pyarrow.parquet as pq
import pytest

from supertable import processing
from supertable.data_reader import DataReader, engine
from supertable.data_writer import DataWriter
from supertable.simple_table import SimpleTable
from supertable.super_table import SuperTable

ORG = "kladna-soft"
ROLE = "superadmin"
TABLE = "facts"
ROWS = 150_000
#: A row group of 122,880 Float64 values is two pages: 116,508 values and the rest.
PAGE = 116_508
GROUP = 122_880


@pytest.fixture
def lake():
    name = f"nan_{uuid.uuid4().hex[:8]}"
    return SuperTable(name, ORG), DataWriter(super_name=name, organization=ORG)


def _write(lake, frame, keys=(), **options):
    return lake[1].write(
        role_name=ROLE, simple_name=TABLE, data=frame, overwrite_columns=list(keys), **options,
    )


def _read(lake, query, **options):
    frame, status, message = DataReader(
        super_name=lake[0].super_name, organization=ORG, query=query,
    ).execute(role_name=ROLE, engine=engine.DUCKDB, **options)
    assert str(status).split(".")[-1] == "OK", message
    return frame


def _snapshot(lake):
    return SimpleTable(lake[0], TABLE).get_simple_table_snapshot()[0]


def _use_the_probe(monkeypatch, use_probe):
    monkeypatch.setattr(processing, "settings", dataclasses.replace(
        processing.settings, SUPERTABLE_DUCKDB_WRITE_PROBE=use_probe,
    ))


def _older_file_with_a_nan(lake, monkeypatch, marker, nan_row):
    """One file of two row groups whose ``value`` holds a NaN in row *nan_row*,
    written with the bounds polars gives it; returns the file."""
    lake[1].configure_table(ROLE, TABLE, max_memory_chunk_size=1)
    values = pl.Series("value", range(ROWS), dtype=pl.Float64).scatter(nan_row, float("nan"))
    frame = pl.DataFrame({
        "value": values,
        "k": pl.Series(range(ROWS), dtype=pl.Int64),
        "v": pl.Series([5] * ROWS, dtype=pl.Int64),
    })
    with monkeypatch.context() as older:
        older.setattr(processing, "SAFE_FLOAT_STATISTICS", marker)
        older.setattr(processing, "parquet_statistics_are_safe", lambda _frame: True)
        _write(lake, frame)
    resource, = _snapshot(lake)["resources"]
    assert resource.get("float_statistics") == marker

    # The file is the one N01 is about: the bounds of the first row group
    # are those of the page that holds no NaN, and leave the other page out.
    footer = pq.read_metadata(io.BytesIO(processing._get_storage().read_bytes(resource["file"])))
    group = footer.row_group(0)
    bounds = next(group.column(i).statistics for i in range(group.num_columns)
                  if group.column(i).path_in_schema == "value")
    assert group.num_rows == GROUP
    assert (bounds.min, bounds.max) == ((PAGE, GROUP - 1) if nan_row < PAGE else (0, PAGE - 1))
    return resource["file"]


def _is_proved(lake, file):
    resource = next(r for r in _snapshot(lake)["resources"] if r["file"] == file)
    return "value" in (resource.get(processing.VERIFIED_FLOAT_KEY_COLUMNS) or ())


@pytest.mark.parametrize("nan_is_dead", [False, True], ids=["live", "deleted"])
@pytest.mark.parametrize("nan_row", [3, 120_000], ids=["first_page", "second_page"])
@pytest.mark.parametrize("marker", [None, "nan_safe_v1"], ids=["unmarked", "nan_safe_v1"])
def test_keyed_writes_find_the_rows_the_wrong_bounds_leave_out(
        lake, monkeypatch, marker, nan_row, nan_is_dead):
    file = _older_file_with_a_nan(lake, monkeypatch, marker, nan_row)
    # Six rows of the page the bounds leave out.
    first = 10 if nan_row < PAGE else PAGE + 10
    hidden = [float(first + step) for step in range(6)]
    gone = set()
    if nan_is_dead:
        # Deleted by another key: the NaN is in no row of the table any more,
        # and in the file as before.
        assert _write(lake, pl.DataFrame({"k": [nan_row]}), ["k"], delete_only=True) == (1, 0, 0, 1)
        gone.add(nan_row)

    def stale(value):
        return pl.DataFrame({"value": [value], "k": pl.Series([-1], dtype=pl.Int64),
                             "v": pl.Series([4], dtype=pl.Int64)})

    upserted = []
    for use_probe, (stale_key, deleted_key, replaced_key) in zip((False, True), (hidden[:3], hidden[3:])):
        _use_the_probe(monkeypatch, use_probe)
        # Stale twice: the first read of the file proves nothing of it, and
        # the second write must find the row again.
        for _ in range(2):
            assert _write(lake, stale(stale_key), ["value"], newer_than="v") == (3, 0, 0, 0)
        assert _write(lake, pl.DataFrame({"value": [deleted_key]}), ["value"], delete_only=True) == (1, 0, 0, 1)
        gone.add(int(deleted_key))
        # After a write that read the file and published: still every row is found.
        assert _write(lake, stale(stale_key), ["value"], newer_than="v") == (3, 0, 0, 0)
        replacement = pl.DataFrame({"value": [replaced_key], "k": pl.Series([-int(replaced_key)], dtype=pl.Int64),
                                    "v": pl.Series([7], dtype=pl.Int64)})
        assert _write(lake, replacement, ["value"]) == (3, 1, 1, 1)
        gone.add(int(replaced_key))
        upserted.append((replaced_key, -int(replaced_key), 7))

    assert not _is_proved(lake, file)
    assert _read(lake, f"SELECT count(*) FROM {TABLE}").item() == ROWS - len(gone) + len(upserted)
    low, high = first - 1, first + 6
    expected = sorted(
        [(float(k), k, 5) for k in range(low, high + 1) if k not in gone and k != nan_row] + upserted)
    query = f"SELECT value, k, v FROM {TABLE} WHERE value BETWEEN {low} AND {high}"
    for fullscan in (False, True):
        assert sorted(_read(lake, query, fullscan=fullscan).rows()) == expected


def test_a_file_free_of_nan_is_proved_beside_one_that_is_not(lake, monkeypatch):
    with_nan = _older_file_with_a_nan(lake, monkeypatch, "nan_safe_v1", 3)
    with monkeypatch.context() as older:
        older.setattr(processing, "SAFE_FLOAT_STATISTICS", "nan_safe_v1")
        _write(lake, pl.DataFrame({
            "value": [200_000.0, 200_001.0], "k": pl.Series([200_000, 200_001], dtype=pl.Int64),
            "v": pl.Series([5, 5], dtype=pl.Int64),
        }))
    without_nan = next(r["file"] for r in _snapshot(lake)["resources"] if r["file"] != with_nan)
    _use_the_probe(monkeypatch, False)

    assert _write(lake, pl.DataFrame({"value": [10.0]}), ["value"], delete_only=True) == (1, 0, 0, 1)
    assert _is_proved(lake, without_nan) and not _is_proved(lake, with_nan)
    assert _write(lake, pl.DataFrame({"value": [11.0, 200_001.0]}), ["value"], delete_only=True) == (1, 0, 0, 2)
    assert _is_proved(lake, without_nan) and not _is_proved(lake, with_nan)
    assert sorted(_read(lake, f"SELECT k FROM {TABLE} WHERE k < 13 OR k >= 200000")["k"].to_list()) == (
        [0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 12, 200_000])
