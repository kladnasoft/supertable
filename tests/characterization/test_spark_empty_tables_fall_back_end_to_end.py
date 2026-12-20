"""KIMI-04: forced Spark and AUTO preserve empty-table SQL semantics."""

import uuid

import polars as pl
import pytest

from supertable.data_reader import DataReader, engine
from supertable.data_writer import DataWriter
from supertable.super_table import SuperTable
from tests.characterization.raw_files_oracle import ORG

ROLE = "superadmin"


def _read(sup, sql, requested):
    frame, status, message = DataReader(
        super_name=sup, organization=ORG, query=sql,
    ).execute(role_name=ROLE, engine=requested)
    assert str(status).endswith("OK"), f"{sql}: {message}"
    return frame


@pytest.mark.parametrize("requested", [engine.SPARK_SQL, engine.AUTO])
def test_empty_projections_aggregates_and_joins(requested, monkeypatch):
    # AUTO would otherwise select Spark even for this zero-byte snapshot.
    monkeypatch.setattr(
        "supertable.engine.executor.Executor._auto_pick",
        lambda *_args: engine.SPARK_SQL,
    )
    sup = f"empty_spark_{uuid.uuid4().hex[:10]}"
    SuperTable(sup, ORG)
    writer = DataWriter(super_name=sup, organization=ORG)
    schema = {
        "id": pl.Int64,
        "amount": pl.Decimal(18, 2),
        "event_ts": pl.Datetime("us", "UTC"),
    }
    for table in ("empty_a", "empty_b"):
        writer.write(
            role_name=ROLE, simple_name=table,
            data=pl.DataFrame(schema=schema), overwrite_columns=[],
        )
    writer.write(
        role_name=ROLE, simple_name="live",
        data=pl.DataFrame({"id": [7], "amount": [3], "event_ts": [None]}, schema=schema),
        overwrite_columns=[],
    )

    projected = _read(sup, "SELECT id, event_ts FROM empty_a", requested)
    assert projected.height == 0
    assert projected.schema == {"id": pl.Int64, "event_ts": pl.Datetime("us", "UTC")}
    assert _read(sup, "SELECT COUNT(*) AS n FROM empty_a", requested).rows() == [(0,)]
    assert _read(
        sup,
        "SELECT COUNT(id) AS n, SUM(id) AS total, AVG(amount) AS mean, "
        "MIN(event_ts) AS first FROM empty_a",
        requested,
    ).rows() == [(0, None, None, None)]
    both = _read(
        sup,
        "SELECT empty_a.id, empty_b.id AS other_id FROM empty_a "
        "CROSS JOIN empty_b",
        requested,
    )
    assert both.height == 0 and both.columns == ["id", "other_id"]
    joined = _read(
        sup,
        "SELECT live.id, empty_a.id AS missing_id FROM live "
        "LEFT JOIN empty_a ON live.id = empty_a.id",
        requested,
    )
    assert joined.rows() == [(7, None)]
