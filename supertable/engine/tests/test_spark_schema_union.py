"""KIMI-01: independent Parquet schemas must be unioned by column name."""

import re
from types import SimpleNamespace

from supertable.engine import spark_thrift as spark


class Cursor:
    def __init__(self):
        self.statements = []

    def execute(self, sql):
        self.statements.append(sql)


def test_every_file_and_batch_union_is_name_aligned(monkeypatch):
    monkeypatch.setattr(spark, "settings", SimpleNamespace(SUPERTABLE_SPARK_BATCH_SIZE=2))
    cursor = Cursor()
    intermediate = spark._spark_create_parquet_view(
        cursor, "spark_table", ["/one.parquet", "/two.parquet", "/three.parquet"]
    )

    union_statements = [sql for sql in cursor.statements if " UNION ALL" in sql]
    assert len(union_statements) == 2  # the two-file batch and the final batch union
    assert all("UNION ALL BY NAME" in sql for sql in union_statements)
    assert not any(re.search(r"UNION ALL(?! BY NAME)", sql) for sql in union_statements)
    assert len(intermediate) == 5  # three part views and two batch views
