"""
A name is shown in a table's view where the table's files hold a column of
that name.

A narrowed view shows the columns the query names for its table, and every
other name the query reads in the place of a column *if the table has it*
(``TableDefinition.possible_columns``): a name written without its table is
then bound where DuckDB would bind it with every column there.

Whether the table has it was asked of the snapshot's schema.  In a table
last written by a library from before the schema lists what the files hold
(``simple_table.schema_covers_the_files``), that is the columns of the last
write.  A column that only an older file holds is not in it, so the name was
left out of this table's view, shown in the view of another table that has a
column so named, and bound there:

    SELECT o.k FROM outer_t o
     WHERE o.k IN (SELECT i.k FROM inner_t i WHERE extra = 'x')

answered with ``outer_t.extra``.  The view asks its own files now, when
DuckDB binds it: the names go into the ``COLUMNS(c -> ...)`` that already
asks for the system columns, where a name no file holds is no error.

The functions that write those statements are held here against real files,
read by DuckDB.  ``tests/characterization`` holds the reader against them.
"""
from __future__ import annotations

import os

import duckdb
import polars as pl
import pytest

os.environ.setdefault("SUPERTABLE_ORGANIZATION", "test_org")
os.environ.setdefault("SUPERTABLE_SUPERUSER_TOKEN", "test_token")

from supertable.data_classes import RbacViewDef  # noqa: E402
from supertable.engine import engine_common  # noqa: E402
from supertable.engine.engine_common import (  # noqa: E402
    _empty_relation_select,
    _reflection_select_cols,
    create_rbac_view,
    create_reflection_table,
    create_reflection_view,
    hashed_table_name,
    rbac_view_select,
    reflection_view_select,
    tombstone_select,
)
from supertable.utils.engine_reading import name_as_compared  # noqa: E402

SYSTEM = ["__rowid__", "__timestamp__"]


@pytest.fixture
def files(tmp_path):
    """Two files of one table: the older holds ``extra`` and ``Straße``, the
    one written last does not."""
    older = tmp_path / "older.parquet"
    newer = tmp_path / "newer.parquet"
    pl.DataFrame({"k": [1, 2], "a": [10, 20], "extra": ["x", "y"], "Straße": ["s1", "s2"],
                  "É": [7, 8], "__rowid__": [1, 2], "__timestamp__": [0, 0]}).write_parquet(older)
    pl.DataFrame({"k": [3], "a": [30], "__rowid__": [3], "__timestamp__": [0]}).write_parquet(newer)
    return [str(older), str(newer)]


@pytest.fixture
def con():
    connection = duckdb.connect()
    yield connection
    connection.close()


def columns_of(con, relation):
    return [row[0] for row in con.execute(f"DESCRIBE {relation}").fetchall()]


# ---------------------------------------------------------------------------
# How DuckDB compares names
# ---------------------------------------------------------------------------

@pytest.mark.parametrize("one, other, same", [
    ("extra", "EXTRA", True),
    ("Straße", "STRAßE", True),
    ("Straße", "STRASSE", False),            # casefold makes these one
    ("É", "é", False),                       # lower makes these one
    ("İd", "id", False),
    ("a b", "A B", True),
])
def test_names_are_one_where_duckdb_takes_them_for_one(con, one, other, same):
    assert (name_as_compared(one) == name_as_compared(other)) is same
    con.execute(f'CREATE TABLE t AS SELECT 1 AS "{one}"')
    try:
        con.execute(f'SELECT "{other}" FROM t')
        found = True
    except duckdb.BinderException:
        found = False
    assert found is same


def test_the_name_in_sql_is_the_name_in_python(con):
    names = ["Straße", "STRASSE", "É", "é", "İd", "ID", "plain", "Mixed_Case 9", "a'b"]
    for name in names:
        in_sql = con.execute(
            f"SELECT {engine_common._NAME_AS_COMPARED_SQL} FROM (SELECT ? AS c)", [name]).fetchone()[0]
        assert in_sql == name_as_compared(name)


# ---------------------------------------------------------------------------
# The reflection
# ---------------------------------------------------------------------------

def test_a_reflection_without_such_names_is_written_as_it_was():
    assert _reflection_select_cols(["k"] + SYSTEM) == \
        "\"k\", COLUMNS(c -> c IN ('__rowid__', '__timestamp__'))"
    assert _reflection_select_cols(["k"] + SYSTEM, []) == _reflection_select_cols(["k"] + SYSTEM)
    assert _reflection_select_cols([], ["extra"]) == "*"           # read in full: all is shown


def test_a_name_the_files_hold_is_shown_and_one_they_do_not_is_no_error(con, files):
    create_reflection_view(con, "v", files, ["k"] + SYSTEM, possible=["extra", "nowhere", "o"])
    assert columns_of(con, "v") == ["k", "extra", "__rowid__", "__timestamp__"]
    # the older file's values, and NULL for the rows of the file without it
    assert con.execute("SELECT k, extra FROM v ORDER BY k").fetchall() == [(1, "x"), (2, "y"), (3, None)]


def test_no_name_of_them_in_any_file_is_no_error(con, files):
    create_reflection_view(con, "v", files, ["k"] + SYSTEM, possible=["nowhere", "o", "i"])
    assert columns_of(con, "v") == ["k", "__rowid__", "__timestamp__"]


def test_a_name_is_found_as_duckdb_finds_it(con, files):
    create_reflection_view(con, "v", files, ["k"] + SYSTEM,
                           possible=["EXTRA", "STRAßE", "é", "strasse"])
    # EXTRA is extra and STRAßE is Straße; é is not É and strasse is not Straße
    assert columns_of(con, "v") == ["k", "extra", "Straße", "__rowid__", "__timestamp__"]


def test_a_column_listed_by_name_is_not_shown_twice(con, files):
    create_reflection_view(con, "v", files, ["k", "a"] + SYSTEM, possible=["A", "K", "extra"])
    assert columns_of(con, "v") == ["k", "a", "extra", "__rowid__", "__timestamp__"]


def test_a_name_with_a_quote_in_it_is_written_as_text(con, files):
    text = _reflection_select_cols(["k"] + SYSTEM, ["it's", "extra"])
    assert "'it''s'" in text
    create_reflection_view(con, "v", files, ["k"] + SYSTEM, possible=["it's", "extra"])
    assert "extra" in columns_of(con, "v")


def test_the_name_binds_in_the_table_that_holds_it(con, files, tmp_path):
    """The query of the finding, over the views the read is given."""
    outer = tmp_path / "outer.parquet"
    pl.DataFrame({"k": [1, 2, 3], "extra": ["OUTER"] * 3,
                  "__rowid__": [1, 2, 3], "__timestamp__": [0, 0, 0]}).write_parquet(outer)
    sql = "SELECT o.k FROM outer_t o WHERE o.k IN (SELECT i.k FROM inner_t i WHERE extra = 'x')"

    # as it was: the schema of inner_t (k, a) has no extra, so only outer_t showed it
    create_reflection_view(con, "inner_t", files, ["k"] + SYSTEM)
    create_reflection_view(con, "outer_t", [str(outer)], ["k", "extra"] + SYSTEM)
    assert con.execute(sql).fetchall() == []                       # outer_t.extra = 'x': no row

    # as it is: each view is asked for the name, and the files answer
    create_reflection_view(con, "inner_t", files, ["k"] + SYSTEM, possible=["extra", "i", "o"])
    create_reflection_view(con, "outer_t", [str(outer)], ["k"] + SYSTEM, possible=["extra", "i", "o"])
    assert con.execute(sql).fetchall() == [(1,)]


def test_the_layer_above_passes_the_name_on(con, files):
    select = reflection_view_select("r", files, ["k"] + SYSTEM, possible=["extra"])
    con.execute(f"CREATE VIEW v AS {tombstone_select(f'({select}) AS r', 'r')}")
    assert columns_of(con, "v") == ["k", "extra"]


def test_a_materialised_reflection_holds_it_too(con, files):
    create_reflection_table(con, "m", files, ["k"] + SYSTEM, possible=["extra", "nowhere"])
    assert columns_of(con, "m") == ["k", "extra", "__rowid__", "__timestamp__"]


def test_the_two_reflections_have_two_names():
    plain = hashed_table_name("lake", "t", 3, ["k"] + SYSTEM)
    assert hashed_table_name("lake", "t", 3, ["k"] + SYSTEM, possible=[]) == plain
    assert hashed_table_name("lake", "t", 3, ["k"] + SYSTEM, possible=None) == plain
    with_extra = hashed_table_name("lake", "t", 3, ["k"] + SYSTEM, possible=["extra"])
    assert with_extra != plain
    assert hashed_table_name("lake", "t", 3, ["k"] + SYSTEM, possible=["EXTRA"]) == with_extra
    assert hashed_table_name("lake", "t", 3, ["k"] + SYSTEM, possible=["other"]) != with_extra
    # a column that is listed is another reflection than a name that is asked for
    assert hashed_table_name("lake", "t", 3, ["extra", "k"] + SYSTEM) != with_extra
    # read in full, nothing is asked for
    assert hashed_table_name("lake", "t", 3, [], possible=["extra"]) == hashed_table_name("lake", "t", 3, [])


# ---------------------------------------------------------------------------
# A table without files
# ---------------------------------------------------------------------------

def test_a_table_without_files_shows_what_its_schema_declares():
    declared = {"k": "Int64", "Extra": "String", "other": "Int64"}
    assert _empty_relation_select(["k"], declared) == 'CAST(NULL AS BIGINT) AS "k"'
    assert _empty_relation_select(["k"], declared, ["extra", "nowhere"]) == \
        'CAST(NULL AS BIGINT) AS "k", CAST(NULL AS VARCHAR) AS "Extra"'
    # a name that is listed already is not there twice; read in full, all is there
    assert _empty_relation_select(["k"], declared, ["K"]) == 'CAST(NULL AS BIGINT) AS "k"'
    assert _empty_relation_select([], declared, ["extra"]) == _empty_relation_select([], declared)


def test_the_name_binds_in_an_empty_table_that_declares_it(con, tmp_path):
    outer = tmp_path / "outer.parquet"
    pl.DataFrame({"k": [1, 2], "status": ["open", "shut"],
                  "__rowid__": [1, 2], "__timestamp__": [0, 0]}).write_parquet(outer)
    declared = {"k": "Int64", "status": "String"}
    create_reflection_view(con, "outer_t", [str(outer)], ["k"] + SYSTEM, possible=["status"])
    # MAX(status) of no row is NULL; of outer_t's own column it is not a query at all
    sql = "SELECT o.k, (SELECT MAX(status) FROM empty_t e) AS m FROM outer_t o ORDER BY 1"

    create_reflection_view(con, "empty_t", [], ["k"], declared, possible=["status"])
    assert con.execute(sql).fetchall() == [(1, None), (2, None)]


# ---------------------------------------------------------------------------
# A role's view
# ---------------------------------------------------------------------------

def role(*columns, where=""):
    return RbacViewDef(allowed_columns=list(columns), where_clause=where)


def test_a_role_that_sees_every_column_passes_on_what_is_there():
    assert rbac_view_select("base", role("*"), ["k"] + SYSTEM, possible_columns=["extra"]) == \
        "SELECT * FROM base"


def test_a_roles_view_without_such_names_is_written_as_it_was():
    assert rbac_view_select("base", role("k", "a"), ["k"] + SYSTEM) == 'SELECT "k" FROM base'
    assert rbac_view_select("base", role("k", "a"), ["k"] + SYSTEM, possible_columns=[]) == \
        'SELECT "k" FROM base'
    # none of the names is one the role may see
    assert rbac_view_select("base", role("k", "a"), ["k"] + SYSTEM, possible_columns=["extra"]) == \
        'SELECT "k" FROM base'


def test_a_role_passes_on_the_names_it_may_see(con, files):
    select = reflection_view_select("r", files, ["k"] + SYSTEM, possible=["extra", "a"])
    con.execute(f"CREATE VIEW base AS {tombstone_select(f'({select}) AS r', 'r')}")
    assert columns_of(con, "base") == ["k", "a", "extra"]

    create_rbac_view(con, "base", "seen", role("k", "EXTRA", "nowhere"), ["k"] + SYSTEM,
                     possible_columns=["extra", "a"])
    assert columns_of(con, "seen") == ["k", "extra"]               # a is not the role's to see
    assert con.execute("SELECT k, extra FROM seen ORDER BY k").fetchall() == \
        [(1, "x"), (2, "y"), (3, None)]


def test_a_role_passes_on_a_name_that_is_in_no_file_without_an_error(con, files):
    select = reflection_view_select("r", files, ["k"] + SYSTEM, possible=["nowhere"])
    con.execute(f"CREATE VIEW base AS {tombstone_select(f'({select}) AS r', 'r')}")
    create_rbac_view(con, "base", "seen", role("k", "nowhere"), ["k"] + SYSTEM,
                     possible_columns=["nowhere"])
    assert columns_of(con, "seen") == ["k"]


def test_a_roles_row_filter_is_applied_all_the_same(con, files):
    select = reflection_view_select("r", files, ["k", "a"] + SYSTEM, possible=["extra"])
    con.execute(f"CREATE VIEW base AS {tombstone_select(f'({select}) AS r', 'r')}")
    create_rbac_view(con, "base", "seen", role("k", "extra", where="a >= 20"), ["k", "a"] + SYSTEM,
                     filter_only_columns=["a"], possible_columns=["extra"])
    assert columns_of(con, "seen") == ["k", "extra"]               # a was read for the filter only
    assert con.execute("SELECT k, extra FROM seen ORDER BY k").fetchall() == [(2, "y"), (3, None)]
