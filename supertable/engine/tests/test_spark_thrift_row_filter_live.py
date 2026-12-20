"""Opt-in proof of the Spark RBAC view predicate through real Thrift."""

import os

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from supertable.data_classes import RbacViewDef
from supertable.engine.spark_thrift import _spark_create_parquet_view, _spark_create_rbac_view


pytestmark = pytest.mark.skipif(
    os.environ.get("SUPERTABLE_RUN_THRIFT_TESTS") != "1",
    reason="real Spark Thrift tests require SUPERTABLE_RUN_THRIFT_TESTS=1",
)


def test_thrift_row_filter_view_returns_only_permitted_regions(tmp_path):
    path = str(tmp_path / "regions.parquet")
    pq.write_table(pa.table({
        "id": [1, 2, 3],
        "region": ["EU", "US", "EU"],
        "__rowid__": [1, 2, 3],
        "__timestamp__": [0, 0, 0],
    }), path)

    from pyhive import hive
    connection = hive.connect(
        host=os.environ["SUPERTABLE_SPARK_THRIFT_HOST"],
        port=int(os.environ.get("SUPERTABLE_SPARK_THRIFT_PORT", "10000")),
        auth="NONE",
    )
    cursor = connection.cursor()
    try:
        _spark_create_parquet_view(cursor, "st_row_filter_source", [path])
        _spark_create_rbac_view(
            cursor, "st_row_filter_source", "st_row_filter_policy",
            RbacViewDef(where_clause='"region" = \'EU\''),
        )
        cursor.execute("SELECT id, region FROM st_row_filter_policy ORDER BY id")
        assert cursor.fetchall() == [(1, "EU"), (3, "EU")]
    finally:
        cursor.close()
        connection.close()
