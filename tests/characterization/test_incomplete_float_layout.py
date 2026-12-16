"""
A layout the statistics do not fully describe stays guarded whole.

One file of 150,000 rows with a float `value` whose first row group carries N01's wrong bounds (a NaN in page 1),
beside an Int64 struct `payload` (a leaf the 3.5.9 statistics cannot place).  The statistics are then made as
3.5.9 left them (no exact type, no float marker) and, in addition, without any row for `value`: they do not
describe that column.  uncertified_float_columns must return None here (the column count does not add up), so
the read decodes the table before filtering.  A guard that skipped the count would let DuckDB prune by the
wrong footer bounds.
"""

from __future__ import annotations

import io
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
ROWS = 150_000


@pytest.fixture
def lake():
    name = f"rbt16_{uuid.uuid4().hex[:8]}"
    return SuperTable(name, ORG), DataWriter(super_name=name, organization=ORG)


def test_a_float_the_statistics_do_not_describe_guards_the_table(lake, monkeypatch):
    lake[1].configure_table(ROLE, TABLE, max_memory_chunk_size=1)
    values = pl.Series("value", range(ROWS), dtype=pl.Float64).scatter(3, float("nan"))
    frame = pl.DataFrame({
        "k": pl.Series(range(ROWS), dtype=pl.Int64),
        "payload": pl.Series([{"key": 1, "label": "a"}] * ROWS,
                             dtype=pl.Struct({"key": pl.Int64, "label": pl.String})),
        "value": values,
    })
    with monkeypatch.context() as older:
        older.setattr(processing, "SAFE_FLOAT_STATISTICS", None)
        older.setattr(processing, "parquet_statistics_are_safe", lambda _frame: True)
        lake[1].write(role_name=ROLE, simple_name=TABLE, data=frame, overwrite_columns=[])
    snapshot, path = SimpleTable(lake[0], TABLE).get_simple_table_snapshot()
    for field in ("column_names_checked_at", "files_with_unchecked_column_names"):
        snapshot.pop(field, None)
    for resource in snapshot["resources"]:
        resource.pop("float_statistics", None)
    stats = processing.load_stats(snapshot["stats_file"], allow_cache=False)
    described = io.BytesIO()
    stats.drop("exact_type").filter(pl.col("column_name") != "value").write_parquet(described)
    lake[0].storage.write_bytes(snapshot["stats_file"], described.getvalue())
    processing._STATS_CACHE.clear()
    processing.forget_stats_derived()
    lake[1].catalog.set_leaf_payload_cas(ORG, lake[0].super_name, TABLE, snapshot, path)

    frame, status, message = DataReader(
        super_name=lake[0].super_name, organization=ORG,
        query=f"SELECT k FROM {TABLE} WHERE value < 10 ORDER BY k",
    ).execute(role_name=ROLE, engine=engine.DUCKDB)
    assert str(status).split(".")[-1] == "OK", message
    assert frame["k"].to_list() == [0, 1, 2, 4, 5, 6, 7, 8, 9]
