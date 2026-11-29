"""
A read of files written before row ids existed needs no deletion vector.

The view a read goes through anti-joins the table's deletion vector on
``__rowid__``.  When every file the read was given predates row ids, the
reflection has no such column and DuckDB refuses the view: a table that has
such files and has been deleted from since could not be read wherever the
read's files were only the old ones (a predicate that prunes to them is
enough).

No row of such a file is named by the vector: the writer makes a pair only
from a row it reads with its row id.  So the view is made without the
anti-join, when and only when DuckDB says, of this source, that it has no
``__rowid__`` column (``source_has_no_rowid``).  A file that has the column
gives it to the whole reflection, which unions its files by name, and the
vector is applied as before.
"""
from __future__ import annotations

import os

import duckdb
import polars as pl
import pytest

os.environ.setdefault("SUPERTABLE_ORGANIZATION", "test_org")
os.environ.setdefault("SUPERTABLE_SUPERUSER_TOKEN", "test_token")

from supertable.data_classes import TombstoneDef  # noqa: E402
from supertable.engine.engine_common import (  # noqa: E402
    create_tombstone_view,
    source_has_no_rowid,
    tombstone_select,
)


@pytest.fixture
def con():
    connection = duckdb.connect()
    connection.execute("CREATE TABLE old_rows AS SELECT range AS k, 'v' || range AS val FROM range(4)")
    connection.execute('CREATE TABLE new_rows AS SELECT range AS k, range + 100 AS "__rowid__" FROM range(4)')
    connection.execute('CREATE TABLE dv AS SELECT 101 AS "__rowid__"')
    yield connection
    connection.close()


def refusal(con, sql):
    with pytest.raises(duckdb.Error) as raised:
        con.execute(sql)
    return raised.value


class TestTheRefusal:

    def test_duckdb_refuses_an_anti_join_on_a_column_the_source_has_not(self, con):
        error = refusal(con, "CREATE VIEW v AS " + tombstone_select("old_rows", "old_rows", dv_table="dv"))
        assert source_has_no_rowid(error, "old_rows")

    def test_over_a_subquery_as_the_one_view_of_a_table_is_made(self, con):
        select = tombstone_select("(SELECT * FROM old_rows) AS st_abc", "st_abc", dv_table="dv")
        assert source_has_no_rowid(refusal(con, "CREATE VIEW v AS " + select), "st_abc")

    def test_it_is_about_this_source(self, con):
        error = refusal(con, "CREATE VIEW v AS " + tombstone_select("old_rows", "old_rows", dv_table="dv"))
        assert not source_has_no_rowid(error, "another_source")
        assert not source_has_no_rowid(error, "old_row")             # not a part of a name either

    def test_another_column_is_another_error(self, con):
        error = refusal(con, "SELECT new_rows.nothing FROM new_rows")
        assert isinstance(error, duckdb.BinderException) and not source_has_no_rowid(error, "new_rows")

    def test_a_vector_table_without_the_column_is_another_error(self, con):
        con.execute("CREATE TABLE bad_dv AS SELECT 1 AS something")
        error = refusal(con, "CREATE VIEW v AS " + tombstone_select("new_rows", "new_rows", dv_table="bad_dv"))
        assert not source_has_no_rowid(error, "new_rows")

    @pytest.mark.parametrize("error", [
        RuntimeError('"old_rows" does not have a column named "__rowid__"'),     # the words, not the binder
        duckdb.IOException("No files found"),
        duckdb.CatalogException("Table with name old_rows does not exist!"),
    ])
    def test_nothing_else_counts(self, error):
        assert not source_has_no_rowid(error, "old_rows")


class TestTheViewOverOneLayer:
    """``create_tombstone_view``: the view of a reflection that is a table or a view of its own."""

    def rows(self, con, view):
        return con.execute(f"SELECT * FROM {view} ORDER BY k").fetchall()

    def test_a_source_without_row_ids_is_read_whole(self, con):
        assert create_tombstone_view(con, "old_rows", "tv", TombstoneDef(), dv_table="dv") is False
        assert self.rows(con, "tv") == [(0, "v0"), (1, "v1"), (2, "v2"), (3, "v3")]

    def test_a_source_with_row_ids_loses_the_rows_the_vector_names(self, con):
        create_tombstone_view(con, "new_rows", "tv", TombstoneDef(), dv_table="dv")
        assert self.rows(con, "tv") == [(0,), (2,), (3,)]            # row id 101 is k = 1

    def test_with_the_vector_read_from_its_parts(self, con, tmp_path):
        part = str(tmp_path / "part.parquet")
        pl.DataFrame({"__file__": ["f"], "__rowid__": [101]}).write_parquet(part)
        vector = TombstoneDef(tombstone_path=[part])
        create_tombstone_view(con, "old_rows", "tv_old", vector)
        create_tombstone_view(con, "new_rows", "tv_new", vector)
        assert len(self.rows(con, "tv_old")) == 4 and self.rows(con, "tv_new") == [(0,), (2,), (3,)]

    def test_a_part_that_is_not_there_is_not_passed_over(self, con, tmp_path):
        """Not for a source with row ids, where the part decides which rows are read."""
        vector = TombstoneDef(tombstone_path=[str(tmp_path / "gone.parquet")])
        with pytest.raises(duckdb.Error):
            create_tombstone_view(con, "new_rows", "tv", vector)
        assert con.execute("SELECT count(*) FROM duckdb_views() WHERE view_name = 'tv'").fetchone() == (0,)

    def test_another_binder_error_is_raised(self, con):
        con.execute("CREATE TABLE bad_dv AS SELECT 1 AS something")
        with pytest.raises(duckdb.BinderException):
            create_tombstone_view(con, "new_rows", "tv", TombstoneDef(), dv_table="bad_dv")

    def test_a_source_without_a_vector_was_never_refused(self, con):
        create_tombstone_view(con, "old_rows", "tv", None)
        assert len(self.rows(con, "tv")) == 4

    def test_a_source_that_has_the_column_from_one_of_its_files_keeps_the_vector(self, con, tmp_path):
        """A reflection unions its files by name: one file with row ids gives the column to all,
        NULL for the rows of the files without, and the anti-join takes out the rows it names."""
        old, new = str(tmp_path / "old.parquet"), str(tmp_path / "new.parquet")
        pl.DataFrame({"k": [0, 1]}).write_parquet(old)
        pl.DataFrame({"k": [10, 11], "__rowid__": [100, 101]}).write_parquet(new)
        con.execute(f"CREATE VIEW both_files AS SELECT * FROM read_parquet(['{old}', '{new}'], union_by_name=true)")
        create_tombstone_view(con, "both_files", "tv", TombstoneDef(), dv_table="dv")
        assert self.rows(con, "tv") == [(0,), (1,), (10,)]
