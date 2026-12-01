"""
A column's name is compared with the names a view may show on its bytes.

A view of a table shows some of its columns by a test of their names, where
it cannot list them: ``COLUMNS(c -> <the name is one of these>)``.  The
reflection asks that way for the names a query reads without their table,
and a role's view for those of them the role may see.

Two names are one column to DuckDB by the case of A to Z and nothing else:
``É`` and ``é`` are two columns of a table.  The test of a name compared it
as text, and the library's connections compare text without regard to case
(``default_collation='nocase'``), of every letter:

    inner_t(k, "é" public, "É" secret)       role: columns ["k", "é"]

    SELECT o.k, (SELECT max("É") FROM inner_t i
                  WHERE i.k = o.k AND "é" IS NOT NULL) AS x
      FROM outer_t o
    -> [(1, 'SECRET1'), (2, 'SECRET2'), (3, 'SECRET3')]

The role's view was asked for the names ``k`` and ``é`` and showed ``É``
with them.  The names are compared as the bytes they are now
(``_is_one_of``: ``encode(...) IN (encode('k'), encode('é'))``).

And the check before the views (``restrict_read_access``) folded the names a
query asks for and the names a role is allowed with ``lower()``, which makes
``É`` the allowed ``é``: a query that named ``i."É"`` passed it and was
refused only later, by a binder error.  It folds as DuckDB does.

Held here against DuckDB, on a connection set up as the library's.
``tests/characterization`` reads such a table under such a role.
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
    _is_one_of,
    _names_as_compared,
    rbac_view_select,
    reflection_view_select,
)
from supertable.utils.helper import fold_column_name  # noqa: E402

SYSTEM = ["__rowid__", "__timestamp__"]

#: columns of one table, as two to DuckDB wherever they differ by more than the case of A to Z
COLUMNS = ["k", "É", "é", "ABC", "Straße", "STRASSE", "ǅ", "ǆ", "naïve", "NAÏVE", "ı", "I", "ſ", "S",
           "a'b", "a\\x41b", "tab\there"]


@pytest.fixture(params=["nocase", "nocase.noaccent", "no collation"])
def con(request):
    """A connection that compares text as the library's does, and as two
    other settings would."""
    connection = duckdb.connect()
    if request.param != "no collation":
        connection.execute(f"PRAGMA default_collation='{request.param}'")
    connection.execute("CREATE TABLE t AS SELECT " + ", ".join(
        f'{number} AS "{name}"' for number, name in enumerate(COLUMNS)))
    yield connection
    connection.close()


def shown(con, names):
    """The columns of ``t`` a ``COLUMNS(c -> ...)`` asked for *names* shows."""
    asked = _names_as_compared(names)
    try:
        return [d[0] for d in con.execute(f"SELECT COLUMNS(c -> {_is_one_of(asked)}) FROM t").description]
    except duckdb.BinderException as nothing:
        assert "resulted in an empty set" in str(nothing) or "No matching columns" in str(nothing), nothing
        return []


@pytest.mark.parametrize("names", [
    ["k", "é"], ["É"], ["abc", "straße"], ["STRASSE"], ["ǆ"], ["naïve"], ["i", "s"], ["ı", "ſ"],
    ["a'b", "a\\x41b", "tab\there"], ["K", "É", "é", "Abc"], ["nope"],
])
def test_the_columns_shown_are_those_duckdb_takes_the_names_for(con, names):
    meant = [c for c in COLUMNS if fold_column_name(c) in {fold_column_name(n) for n in names}]
    assert shown(con, names) == meant
    # which is what naming each of them in a query finds
    for name in names:
        quoted = '"' + name.replace('"', '""') + '"'
        try:
            found = con.execute(f"SELECT {quoted} FROM t").description[0][0]
        except duckdb.BinderException:
            found = None
        assert (found in shown(con, [name])) if found else shown(con, [name]) == []


def test_the_check_would_see_the_names_compared_as_text():
    """As it was written before, under the library's collation: asked for
    ``é`` it shows ``É`` as well."""
    connection = duckdb.connect()
    connection.execute("PRAGMA default_collation='nocase'")
    connection.execute('CREATE TABLE t AS SELECT 1 AS "k", 2 AS "É", 3 AS "é"')
    as_it_was = f"{engine_common._NAME_AS_COMPARED_SQL} IN ('k', 'é')"
    got = [d[0] for d in connection.execute(f"SELECT COLUMNS(c -> {as_it_was}) FROM t").description]
    if got == ["k", "é"]:
        pytest.skip(f"DuckDB {duckdb.__version__} compares the names of a COLUMNS lambda without the collation")
    assert got == ["k", "É", "é"]


def test_the_statement():
    assert _is_one_of(["k", "é", "a'b"]) == (
        "encode(translate(c, 'ABCDEFGHIJKLMNOPQRSTUVWXYZ', 'abcdefghijklmnopqrstuvwxyz')) "
        "IN (encode('k'), encode('é'), encode('a''b'))")


# ---------------------------------------------------------------------------
# The views that ask
# ---------------------------------------------------------------------------

@pytest.fixture
def files(tmp_path):
    inner = tmp_path / "inner.parquet"
    pl.DataFrame({"k": [1, 2, 3], "é": ["pub1", "pub2", "pub3"], "É": ["SECRET1", "SECRET2", "SECRET3"],
                  "__rowid__": [1, 2, 3]}).write_parquet(inner)
    outer = tmp_path / "outer.parquet"
    pl.DataFrame({"k": [1, 2, 3], "w": ["x", "y", "z"], "__rowid__": [1, 2, 3]}).write_parquet(outer)
    return str(inner), str(outer)


def library_connection():
    connection = duckdb.connect()
    connection.execute("PRAGMA default_collation='nocase'")
    return connection


def role(*columns):
    return RbacViewDef(allowed_columns=list(columns), where_clause="")


def test_a_roles_view_shows_the_names_the_role_may_see_and_no_other(files):
    """The reported read: the query names ``k`` of ``inner_t`` with its
    table, and ``"É"`` and ``"é"`` without."""
    inner, outer = files
    con = library_connection()
    possible = ["é", "É"]
    con.execute(f"CREATE VIEW reflected AS {reflection_view_select('inner_t', [inner], ['k'] + SYSTEM, possible=possible)}")
    assert [d[0] for d in con.execute("SELECT * FROM reflected").description] == ["k", "é", "É", "__rowid__"]
    con.execute("CREATE VIEW i AS " + rbac_view_select("reflected", role("k", "é"), ["k"] + SYSTEM,
                                                        possible_columns=possible))
    assert [d[0] for d in con.execute("SELECT * FROM i").description] == ["k", "é"]        # was k, é, É
    con.execute(f"CREATE VIEW o AS {reflection_view_select('outer_t', [outer], ['k'] + SYSTEM)}")
    with pytest.raises(duckdb.BinderException, match='"É"'):
        con.execute('SELECT o.k, (SELECT max("É") FROM i WHERE i.k = o.k AND "é" IS NOT NULL) AS x FROM o')
    assert con.execute(
        'SELECT o.k, (SELECT max("é") FROM i WHERE i.k = o.k) AS x FROM o ORDER BY 1').fetchall() == [
        (1, "pub1"), (2, "pub2"), (3, "pub3")]


def test_a_role_allowed_the_other_spelling_is_shown_that_one(files):
    inner, _outer = files
    con = library_connection()
    possible = ["é", "É"]
    con.execute(f"CREATE VIEW reflected AS {reflection_view_select('inner_t', [inner], ['k'] + SYSTEM, possible=possible)}")
    con.execute("CREATE VIEW i AS " + rbac_view_select("reflected", role("k", "É"), ["k"] + SYSTEM,
                                                        possible_columns=possible))
    assert [d[0] for d in con.execute("SELECT * FROM i").description] == ["k", "É"]


def test_a_reflection_is_asked_for_a_name_as_duckdb_would_find_it(files):
    """Asked for ``é`` alone it shows ``é`` alone, where it showed both."""
    inner, _outer = files
    con = library_connection()
    for possible, expected in ((["é"], ["k", "é", "__rowid__"]), (["É"], ["k", "É", "__rowid__"]),
                               (["K", "nowhere"], ["k", "__rowid__"])):
        con.execute(f"CREATE OR REPLACE VIEW reflected AS "
                    f"{reflection_view_select('inner_t', [inner], ['k'] + SYSTEM, possible=possible)}")
        assert [d[0] for d in con.execute("SELECT * FROM reflected").description] == expected
