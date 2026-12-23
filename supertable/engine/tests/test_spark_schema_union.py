"""Independent Parquet schemas are projected into one name-aligned union."""

from unittest.mock import MagicMock

import pyarrow as pa
import pyarrow.parquet as pq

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
    cursor = MagicMock()

    intermediate = spark._spark_create_parquet_view(
        cursor, "spark_table", [first, second, third],
    )

    cursor.execute.assert_called_once()
    sql = cursor.execute.call_args.args[0]
    assert sql.count(" UNION ALL ") == 2
    assert "SELECT `id`, `value`, CAST(NULL AS BIGINT) AS `extra` FROM parquet." in sql
    assert "SELECT `id`, `value`, `extra` FROM parquet." in sql
    assert "SELECT `id`, CAST(NULL AS STRING) AS `value`, CAST(NULL AS BIGINT) AS `extra` FROM parquet." in sql
    assert "UNION ALL BY NAME" not in sql
    assert intermediate == []
