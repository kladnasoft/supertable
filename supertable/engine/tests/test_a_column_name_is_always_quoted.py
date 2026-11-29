"""
A column is read whatever it is called.

The library writes column names into SQL of its own: the list of columns a
read's reflection selects, the columns a role may see, the columns of a table
that has no file, the key columns of the write probe.  It quoted a name only
when the name had a character other than a letter, a digit or an underscore
(``quote_if_needed``), so a column named with a word of the SQL grammar, or
with a literal, went into those statements bare:

  * ``order``, ``group``, ``from``, ``to``, ``end``, ``desc``, ``left`` and
    about a hundred more could not be read by name, however the query quoted
    them: the reflection's own statement did not parse;
  * ``null`` read as NULL in every row, and ``2024`` as the number 2024;
  * ``true``, ``false`` and ``1st`` did not bind.

Every name is quoted now.  DuckDB's own list of keywords is asked for here
(``duckdb_keywords()``), not written down: whatever the installed DuckDB
reserves, a column named so has to come back with its own values.
"""
from __future__ import annotations

import os

import duckdb
import polars as pl
import pytest

os.environ.setdefault("SUPERTABLE_ORGANIZATION", "test_org")
os.environ.setdefault("SUPERTABLE_SUPERUSER_TOKEN", "test_token")

from supertable.data_classes import RbacViewDef  # noqa: E402
from supertable.engine.engine_common import (  # noqa: E402
    _reflection_select_cols,
    create_rbac_view,
    create_reflection_view,
    quote_if_needed,
    reflection_view_select,
)

OTHER_NAMES = [
    "1st", "2024", "2024_sales", "007", "1e5", "0x10", "_x", "__", "current_date", "current_timestamp",
    "current_user", "session_user", "localtime", "rowid", "Mixed", "UPPER", "é", "naïve", "a b", "a-b",
    "a.b", 'q"uote', "semi;colon", "per%cent", "sin'gle", "back`tick", "count", "sum", "id",
]


def keywords():
    con = duckdb.connect()
    try:
        return [row[0] for row in con.execute(
            "SELECT DISTINCT keyword_name FROM duckdb_keywords() ORDER BY 1").fetchall()]
    finally:
        con.close()


def every_name():
    names, seen = [], set()
    for name in keywords() + OTHER_NAMES:
        if name.lower() not in seen:                         # DuckDB tells columns apart without regard to case
            seen.add(name.lower())
            names.append(name)
    return names


@pytest.fixture(scope="module")
def table(tmp_path_factory):
    """One file with a column for every name; column i holds 1000 + i and 2000 + i."""
    names = every_name()
    data = {"k": [1, 2]}
    for i, name in enumerate(names):
        data[name] = [1000 + i, 2000 + i]
    path = str(tmp_path_factory.mktemp("names") / "data.parquet")
    pl.DataFrame(data).write_parquet(path)
    return path, names


@pytest.fixture
def con():
    connection = duckdb.connect()
    yield connection
    connection.close()


# ---------------------------------------------------------------------------
# The name as it is written
# ---------------------------------------------------------------------------

class TestTheNameAsItIsWritten:

    @pytest.mark.parametrize("name, written", [
        ("age", '"age"'), ("first_name", '"first_name"'), ("order", '"order"'), ("null", '"null"'),
        ("2024", '"2024"'), ("1st", '"1st"'), ("Mixed", '"Mixed"'), ("é", '"é"'),
        ("first name", '"first name"'), ("my-col", '"my-col"'), ('col"x', '"col""x"'),
        ('"quoted"', '"""quoted"""'), ("  age  ", '"age"'),
    ])
    def test_in_double_quotes(self, name, written):
        assert quote_if_needed(name) == written

    def test_a_star_is_a_star(self):
        assert quote_if_needed("*") == "*" and quote_if_needed(" * ") == "*"

    @pytest.mark.parametrize("name", ["", "   "])
    def test_no_name_is_no_name(self, name):
        assert quote_if_needed(name) == ""

    def test_the_columns_of_a_reflection(self):
        assert _reflection_select_cols(["order", "k", "2024"]) == '"order", "k", "2024"'

    def test_the_system_columns_are_asked_for_as_they_were(self):
        """By a pattern, so that a file without them is read as well."""
        assert _reflection_select_cols(["order", "__rowid__", "__timestamp__"]) == (
            "\"order\", COLUMNS(c -> c IN ('__rowid__', '__timestamp__'))")

    def test_every_column_is_every_column(self):
        assert _reflection_select_cols(None) == "*" and _reflection_select_cols([]) == "*"


# ---------------------------------------------------------------------------
# Every name DuckDB knows as a word, and some it does not
# ---------------------------------------------------------------------------

class TestEveryNameIsItsOwnColumn:

    def test_there_are_words_that_cannot_stand_bare(self, con):
        """What this file is about, asked of the installed DuckDB: some of its keywords are
        refused as a bare column, and some are read as something else."""
        refused, something_else = [], []
        for name in keywords():
            con.execute(f'CREATE OR REPLACE TABLE t AS SELECT 7 AS "{name}"')
            try:
                got = con.execute(f"SELECT {name} FROM t").fetchone()[0]
            except duckdb.Error:
                refused.append(name)
            else:
                if got != 7:
                    something_else.append(name)
        assert len(refused) >= 50 and "order" in refused and "from" in refused
        assert "null" in something_else

    def test_a_reflection_reads_each_column_by_its_name(self, con, table):
        path, names = table
        con.execute("CREATE VIEW st_all AS " + reflection_view_select("st_all", [path], names))
        row = con.execute("SELECT * FROM st_all ORDER BY 1").fetchall()
        described = [c[0] for c in con.execute("SELECT * FROM st_all").description]
        assert described == names                            # named as the file names them
        assert list(row[0]) == [1000 + i for i in range(len(names))]
        assert list(row[1]) == [2000 + i for i in range(len(names))]

    def test_one_at_a_time_as_a_query_asks_for_them(self, con, table):
        path, names = table
        wrong = []
        for i, name in enumerate(names):
            create_reflection_view(con, "st_one", [path], ["k", name])
            got = con.execute("SELECT * FROM st_one ORDER BY 1").fetchall()
            if got != [(1, 1000 + i), (2, 2000 + i)]:
                wrong.append((name, got))
        assert wrong == []

    def test_whatever_case_the_query_writes_it_in(self, con, table):
        path, names = table
        i = names.index("Mixed")
        for spelled in ("mixed", "MIXED", "Mixed"):
            create_reflection_view(con, "st_case", [path], [spelled])
            result = con.execute("SELECT * FROM st_case ORDER BY 1")
            assert [c[0] for c in result.description] == ["Mixed"]
            assert result.fetchall() == [(1000 + i,), (2000 + i,)]

    def test_a_roles_columns(self, con, table):
        """The view a role reads through lists the columns it may see."""
        path, names = table
        con.execute(f"CREATE VIEW base AS SELECT * FROM read_parquet('{path}')")
        allowed = ["order", "null", "true", "2024", "1st", "from", "a b"]
        create_rbac_view(con, "base", "role_view", RbacViewDef(allowed_columns=allowed, where_clause=""))
        result = con.execute("SELECT * FROM role_view ORDER BY 1")
        assert [c[0] for c in result.description] == allowed
        assert result.fetchall() == [tuple(1000 + names.index(n) for n in allowed),
                                     tuple(2000 + names.index(n) for n in allowed)]

    def test_a_table_without_a_file(self, con):
        """Its columns are made up from the snapshot's schema, each under its name."""
        names = ["order", "null", "true", "2024", "1st", "group", "plain"]
        select = reflection_view_select("st_empty", [], names, {name: "Int64" for name in names})
        result = con.execute(select)
        assert [c[0] for c in result.description] == names and result.fetchall() == []
