"""
A float key column whose only NaN lies in the SECOND row group of an older file.

Same shape as the patch's T18 test, but the file has three row groups and the NaN sits in the first page of
group 1 (rows 122,880..245,759), so the wrong bounds of group 1 hide the rows 122,880..239,387.  A NaN check
that looked only at part of the column (the first row group) would take the column for proved and lose those
rows.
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
ROWS = 300_000
PAGE = 116_508
GROUP = 122_880
NAN_ROW = GROUP + 10


@pytest.fixture
def lake():
    name = f"rb_{uuid.uuid4().hex[:8]}"
    return SuperTable(name, ORG), DataWriter(super_name=name, organization=ORG)


def _write(lake, frame, keys=(), **options):
    return lake[1].write(role_name=ROLE, simple_name=TABLE, data=frame, overwrite_columns=list(keys), **options)


def _read(lake, query, **options):
    frame, status, message = DataReader(super_name=lake[0].super_name, organization=ORG, query=query).execute(
        role_name=ROLE, engine=engine.DUCKDB, **options)
    assert str(status).split(".")[-1] == "OK", message
    return frame


def _snapshot(lake):
    return SimpleTable(lake[0], TABLE).get_simple_table_snapshot()[0]


@pytest.mark.parametrize("use_probe", [False, True], ids=["join", "probe"])
@pytest.mark.parametrize("marker", [None, "nan_safe_v1"], ids=["unmarked", "nan_safe_v1"])
def test_a_nan_in_a_later_row_group_keeps_the_file_guarded(lake, monkeypatch, marker, use_probe):
    lake[1].configure_table(ROLE, TABLE, max_memory_chunk_size=1)
    values = pl.Series("value", range(ROWS), dtype=pl.Float64).scatter(NAN_ROW, float("nan"))
    frame = pl.DataFrame({"value": values, "k": pl.Series(range(ROWS), dtype=pl.Int64),
                          "v": pl.Series([5] * ROWS, dtype=pl.Int64)})
    with monkeypatch.context() as older:
        older.setattr(processing, "SAFE_FLOAT_STATISTICS", marker)
        older.setattr(processing, "parquet_statistics_are_safe", lambda _frame: True)
        _write(lake, frame)
    resource, = _snapshot(lake)["resources"]
    footer = pq.read_metadata(io.BytesIO(processing._get_storage().read_bytes(resource["file"])))
    assert footer.num_row_groups == 3
    group = footer.row_group(1)
    bounds = next(group.column(i).statistics for i in range(group.num_columns)
                  if group.column(i).path_in_schema == "value")
    # N01's wrong bounds: those of the page without the NaN.
    assert (bounds.min, bounds.max) == (GROUP + PAGE, 2 * GROUP - 1)
    monkeypatch.setattr(processing, "settings", dataclasses.replace(
        processing.settings, SUPERTABLE_DUCKDB_WRITE_PROBE=use_probe))
    hidden = float(GROUP + 500)

    def stale(value):
        return pl.DataFrame({"value": [value], "k": pl.Series([-1], dtype=pl.Int64),
                             "v": pl.Series([4], dtype=pl.Int64)})

    for _ in range(2):
        assert _write(lake, stale(hidden), ["value"], newer_than="v") == (3, 0, 0, 0)
    assert _write(lake, pl.DataFrame({"value": [hidden + 1]}), ["value"], delete_only=True) == (1, 0, 0, 1)
    assert _write(lake, stale(hidden), ["value"], newer_than="v") == (3, 0, 0, 0)
    assert "value" not in (_snapshot(lake)["resources"][0].get(processing.VERIFIED_FLOAT_KEY_COLUMNS) or ())
    rows = sorted(_read(lake, f"SELECT k FROM {TABLE} WHERE value BETWEEN {hidden - 1} AND {hidden + 2}")["k"].to_list())
    assert rows == [GROUP + 499, GROUP + 500, GROUP + 502]
