"""
On Spark, the deletion vector is applied to every reflection that can hold a
row it names.

``_spark_create_tombstone_view`` puts a view over a table's reflection that
leaves out the rows the deletion vector names, by ``__rowid__``, every part
of the vector.  It learns the reflection's columns from ``DESCRIBE``, and a
``DESCRIBE`` that fails fails the query: guessing the columns left the vector
out.

A reflection without ``__rowid__`` is read without the vector, and that is
the right answer, not a gap. Canonical projections align files by name; a file
written before row ids existed gets NULL for ``__rowid__`` when newer files
have it, and NULL does not match the anti-join. The writer makes a pair of the vector
only from a row it reads with its row id, so no row of such a file is named
by it.  (Refusing such a read, which this file's first version asked for,
would have failed a correct one.)
"""
from __future__ import annotations

import os

import pytest

os.environ.setdefault("SUPERTABLE_ORGANIZATION", "test_org")
os.environ.setdefault("SUPERTABLE_SUPERUSER_TOKEN", "test_token")

from supertable.data_classes import TombstoneDef  # noqa: E402
from supertable.engine.spark_thrift import _spark_create_tombstone_view  # noqa: E402


class Cursor:
    """Enough of a PyHive cursor: ``DESCRIBE`` answers with *columns*."""

    def __init__(self, columns, describe_fails=False):
        self.columns = columns
        self.describe_fails = describe_fails
        self.executed = []

    def execute(self, sql):
        self.executed.append(sql)
        if sql.startswith("DESCRIBE") and self.describe_fails:
            raise RuntimeError("Table or view not found")

    def fetchall(self):
        return [(name, "string", None) for name in self.columns]

    def views(self):
        return [sql for sql in self.executed if sql.startswith("CREATE")]


def view(columns, tombstone, **cursor_options):
    cursor = Cursor(columns, **cursor_options)
    _spark_create_tombstone_view(cursor, "st_abc", "tv_abc", tombstone)
    return cursor


PARTS = ["s3://lake/org/sup/tables/t/tombstone/part-1.parquet",
         "s3://lake/org/sup/tables/t/tombstone/part-2.parquet"]


def test_a_vector_is_anti_joined_by_row_id_every_part_of_it():
    cursor = view(["id", "name", "__rowid__", "__timestamp__"], TombstoneDef(tombstone_path=PARTS))
    (sql,) = cursor.views()
    assert "LEFT ANTI JOIN (SELECT DISTINCT `__rowid__` FROM (" in sql
    assert sql.count("UNION ALL") == 1
    for part in PARTS:
        assert f"parquet.`{part.replace('s3://', 's3a://')}`" in sql
    assert "ON src.`__rowid__` = __dv__.`__rowid__`" in sql
    assert "SELECT src.`id`, src.`name` FROM st_abc AS src" in sql      # the system columns stay out


def test_a_vector_of_one_file_as_older_snapshots_name_it():
    cursor = view(["id", "__rowid__"], TombstoneDef(tombstone_path=PARTS[0]))
    (sql,) = cursor.views()
    assert "LEFT ANTI JOIN" in sql and "UNION ALL" not in sql and "part-1.parquet" in sql


@pytest.mark.parametrize("columns", [["id", "name", "__timestamp__"], ["id", "name"]])
def test_a_reflection_without_row_ids_holds_no_row_the_vector_names(columns):
    """Its files were written before row ids existed, and the writer makes no pair for their
    rows: read without the vector, it is read whole and right."""
    cursor = view(columns, TombstoneDef(tombstone_path=PARTS))
    (sql,) = cursor.views()
    assert sql == "CREATE OR REPLACE TEMPORARY VIEW tv_abc AS SELECT src.`id`, src.`name` FROM st_abc AS src"


def test_a_describe_that_fails_fails_the_query():
    cursor = Cursor(["id"], describe_fails=True)
    with pytest.raises(RuntimeError, match="cannot describe st_abc"):
        _spark_create_tombstone_view(cursor, "st_abc", "tv_abc", TombstoneDef(tombstone_path=PARTS))
    assert cursor.views() == []


@pytest.mark.parametrize("tombstone", [None, TombstoneDef(), TombstoneDef(tombstone_path=None),
                                       TombstoneDef(tombstone_path=[]), TombstoneDef(tombstone_path="")])
@pytest.mark.parametrize("columns", [["id", "name", "__rowid__", "__timestamp__"], ["id", "name"]])
def test_a_table_without_a_vector_is_read_as_it_was(tombstone, columns):
    """With row ids or, as a table written before they existed, without."""
    cursor = view(columns, tombstone)
    (sql,) = cursor.views()
    assert sql == "CREATE OR REPLACE TEMPORARY VIEW tv_abc AS SELECT src.`id`, src.`name` FROM st_abc AS src"
