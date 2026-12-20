"""KIMI-01: independent Parquet schemas must be unioned by column name."""

from types import SimpleNamespace

from supertable.engine import spark_thrift as spark


class Cursor:
    """A cursor whose three files have reordered, added, and missing columns."""

    def __init__(self):
        self.statements = []
        self.describing = ""

    def execute(self, sql):
        self.statements.append(sql)
        if sql.startswith("DESCRIBE "):
            self.describing = sql.split()[1]

    def fetchall(self):
        schemas = {
            "__spark_table_b0p0__": [("id", "bigint"), ("value", "string")],
            "__spark_table_b0p1__": [("value", "string"), ("extra", "bigint"), ("id", "bigint")],
            "__spark_table_b1p0__": [("id", "bigint")],
        }
        return schemas[self.describing]


def test_every_file_is_projected_onto_one_name_aligned_schema(monkeypatch):
    monkeypatch.setattr(spark, "settings", SimpleNamespace(SUPERTABLE_SPARK_BATCH_SIZE=2))
    cursor = Cursor()
    intermediate = spark._spark_create_parquet_view(
        cursor, "spark_table", ["/one.parquet", "/two.parquet", "/three.parquet"]
    )

    creates = [sql for sql in cursor.statements if sql.startswith("CREATE")]
    first_batch = next(sql for sql in creates if "batch0__ AS" in sql)
    second_batch = next(sql for sql in creates if "batch1__ AS" in sql)
    final = creates[-1]

    assert "SELECT * FROM __spark_table_b0p0__" not in first_batch
    assert "__spark_table_b0p0__.`id` AS `id`" in first_batch
    assert "__spark_table_b0p1__.`id` AS `id`" in first_batch
    assert first_batch.index("__spark_table_b0p0__.`value`") < first_batch.index(
        "CAST(NULL AS bigint) AS `extra`"
    )
    assert "CAST(NULL AS string) AS `value`" in second_batch
    assert "CAST(NULL AS bigint) AS `extra`" in second_batch
    assert "UNION ALL BY NAME" not in "\n".join(creates)
    assert "SELECT * FROM __spark_table_batch0__ UNION ALL SELECT * FROM __spark_table_batch1__" in final
    assert len(intermediate) == 5  # three part views and two batch views
