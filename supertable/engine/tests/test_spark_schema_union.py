"""Independent Parquet schemas are projected into one name-aligned union."""

from collections import OrderedDict
from types import SimpleNamespace
from unittest.mock import MagicMock

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from supertable.engine import spark_thrift as spark


def _write(path, columns):
    pq.write_table(pa.table(columns), path)
    return str(path)


def test_every_file_is_projected_onto_one_name_aligned_schema(tmp_path):
    first = _write(tmp_path / "one.parquet", {"id": [1], "value": ["one"]})
    second = _write(tmp_path / "two.parquet", {
        "value": ["two"], "extra": [20], "id": [2],
    })
    third = _write(tmp_path / "three.parquet", {"id": [3]})
    fourth = _write(tmp_path / "four.parquet", {"id": [4]})
    cursor = MagicMock()
    cursor.fetchall.return_value = [("Location: InMemoryFileIndex(2 paths)[...]",)]

    intermediate = spark._spark_create_parquet_view(
        cursor, "spark_table", [first, second, third, fourth],
    )

    # One relation for each set of columns, not for each file: the last two are one.
    statements = [call.args[0] for call in cursor.execute.call_args_list]
    assert [sql.split(" USING")[0] for sql in statements[:2]] == [
        "CREATE OR REPLACE TEMPORARY VIEW spark_table_f0 (`id` BIGINT, `value` STRING)",
        "CREATE OR REPLACE TEMPORARY VIEW spark_table_f1 (`id` BIGINT, `value` STRING, `extra` BIGINT)",
    ]
    assert statements[2] == (
        "CREATE OR REPLACE TEMPORARY VIEW spark_table_f2 (`id` BIGINT) "
        f"USING parquet OPTIONS (path '{tmp_path}/{{three.parquet,four.parquet}}')"
    )
    sql = statements[-1]
    assert sql.count(" UNION ALL ") == 2
    assert "SELECT `id`, `value`, CAST(NULL AS BIGINT) AS `extra` FROM spark_table_f0" in sql
    assert "SELECT `id`, `value`, `extra` FROM spark_table_f1" in sql
    assert "SELECT `id`, CAST(NULL AS STRING) AS `value`, CAST(NULL AS BIGINT) AS `extra` FROM spark_table_f2" in sql
    assert "UNION ALL BY NAME" not in sql
    assert intermediate == ["spark_table_f0", "spark_table_f1", "spark_table_f2"]


def test_the_statements_do_not_grow_with_the_files(tmp_path, monkeypatch):
    """P-01: every file was a relation of its own, and Spark ran a job for each to find its schema."""
    schema = pa.schema([("id", pa.int64())])
    monkeypatch.setattr(spark, "_read_parquet_schema", lambda _storage, _path: schema)
    counts = []
    for files in (2, 2000):
        cursor = MagicMock()
        cursor.fetchall.return_value = [(f"InMemoryFileIndex({files} paths)",)]
        spark._spark_create_parquet_view(cursor, "t", [f"/lake/t/data/f{i}.parquet" for i in range(files)])
        counts.append(cursor.execute.call_count)
    assert counts[0] == counts[1] == 3


def test_a_schema_is_held_once_for_all_reads(monkeypatch):
    """Every write adds a file, and a read of the new snapshot its footer: a
    quarter of a megabyte each time for a table of 200 columns."""
    storage = SimpleNamespace(bucket_name="lake", endpoint_url=None)
    monkeypatch.setattr(spark, "_FOOTERS", OrderedDict())
    monkeypatch.setattr(spark, "_read_parquet_schema", lambda _storage, path: pa.schema(
        [("id", pa.int64())] + [("late", pa.string())] * path.endswith("9")))
    for number in range(20):
        spark._read_footers(storage, [f"s3://lake/f{number}"], {})
    assert len(spark._FOOTERS) == 20
    assert len({id(schema) for schema in spark._FOOTERS.values()}) == 2


def test_a_file_spark_does_not_find_stops_the_read(monkeypatch):
    monkeypatch.setattr(spark, "_read_parquet_schema", lambda _storage, _path: pa.schema([("id", pa.int64())]))
    cursor = MagicMock()
    cursor.fetchall.return_value = [("InMemoryFileIndex(1 paths)",)]
    with pytest.raises(RuntimeError, match="Spark found 1 of the 2 files"):
        spark._spark_create_parquet_view(cursor, "t", ["/lake/a.parquet", "/lake/b.parquet"])


def test_many_sets_of_columns_are_joined_in_batches(monkeypatch):
    """Spark's parser goes one call deeper for each branch of a UNION, and overflowed at about a thousand."""
    monkeypatch.setattr(spark, "_read_parquet_schema", lambda _storage, path: pa.schema([
        ("id", pa.int64()), (path[1:-8], pa.int64()),
    ]))
    cursor = MagicMock()
    spark._spark_create_parquet_view(cursor, "t", [f"/c{i}.parquet" for i in range(120)])
    unions = [call.args[0].count(" UNION ALL ") for call in cursor.execute.call_args_list
              if " AS SELECT" in call.args[0]]
    assert unions == [49, 49, 19, 2]


@pytest.mark.parametrize("path", ["/lake/{a,b}.parquet", "/lake/a*.parquet", "/lake/[ab].parquet", "/lake/a'b.parquet"])
def test_a_path_that_means_more_in_a_glob_is_read_by_itself(path, monkeypatch):
    monkeypatch.setattr(spark, "_read_parquet_schema", lambda _storage, _path: pa.schema([("id", pa.int64())]))
    cursor = MagicMock()
    spark._spark_create_parquet_view(cursor, "t", [path, "/lake/c.parquet"])
    statements = [call.args[0] for call in cursor.execute.call_args_list]
    assert f"FROM parquet.`{path}`" in statements[-1]
    assert not any("OPTIONS" in sql and path in sql for sql in statements)
