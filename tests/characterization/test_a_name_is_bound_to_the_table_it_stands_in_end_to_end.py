"""
A name is bound to the table it would be bound to with every column there.

A table's view shows the columns the query names for that table, and those
were worked out from SQLGlot's reading alone.  A column left out of a view is
no error to the engine: the name is looked for in the next table, and bound
to that one's column of the same name.

  * An unqualified column of a subquery, in a query of two tables, was
    attributed to neither table.  ``WHERE o.customer_id IN (SELECT c.id FROM
    customers c WHERE status = 'active')`` then compared ``orders.status``:
    no row, or the wrong rows, without an error.
  * A star that was not in the outermost SELECT list was not seen: in a CTE,
    in a branch of a UNION, in a subquery without an alias, ``COLUMNS(...)``.
    It expanded to the columns named elsewhere in the query, so ``SELECT
    DISTINCT *`` counted the values of one column and ``x.*`` returned one.
  * So did everything else that depends on what a table has: a NATURAL join,
    a row read as a whole (``SELECT t FROM t``), columns renamed by position.

The names and the stars are taken from DuckDB's own reading of the query now
(``supertable.utils.engine_reading``): a view shows every name of the query
its table has, and a table the query depends on every column of is read in
full.

Whether a table has a name is asked of its files, by DuckDB as it binds the
view.  It was asked of the snapshot's schema.  In a table last written by a
library from before the schema lists what the files hold, that is the
columns of the last write: a column only an older file holds was then shown
in the other table's view alone, and the name was bound there after all (the
second half of this file).

Here the real writer and reader run over the hermetic fake Redis, on tables
with deletion vectors, and every answer is held against plain DuckDB reading
the same text over the tables' files.
"""
from __future__ import annotations

import contextlib
import dataclasses
import os
import uuid

import duckdb
import polars as pl
import pytest

from supertable.config.settings import settings as real_settings
from supertable.data_reader import DataReader, engine
from supertable.data_writer import DataWriter
from supertable.simple_table import schema_covers_the_files
from supertable.engine import duckdb as engine_duckdb
from supertable.engine import engine_common
from supertable.rbac.role_manager import RoleManager
from supertable.storage.local_storage import LocalStorage
from supertable.super_table import SuperTable
from supertable.utils.sql_parser import SQLParser
from tests.characterization.raw_files_oracle import (
    ORG, names_of, oracle, pins_its_order, rows_of, snapshot_of,
)

ROLE = "superadmin"
TABLES = ["t", "u", "orders", "customers"]


@pytest.fixture
def lake():
    sup = f"names_{uuid.uuid4().hex[:10]}"
    SuperTable(sup, ORG)
    writer = DataWriter(super_name=sup, organization=ORG)

    def write(table, data, keys=("k",), **options):
        writer.write(role_name=ROLE, simple_name=table, data=pl.DataFrame(data),
                     overwrite_columns=list(keys), **options)

    # t and u share every column name; (grp, v) repeat in t, w tells rows apart
    write("t", {"k": list(range(12)), "grp": [i % 3 for i in range(12)],
                "v": [i % 2 for i in range(12)], "w": [f"w{i}" for i in range(12)],
                "name": [f"t{i}" for i in range(12)], "status": ["new", "old"] * 6})
    write("t", {"k": list(range(12, 20)), "grp": [i % 3 for i in range(12, 20)],
                "v": [i % 2 for i in range(12, 20)], "w": [f"w{i}" for i in range(12, 20)],
                "name": [f"t{i}" for i in range(12, 20)], "status": ["new", "old"] * 4})
    write("t", {"k": [1, 13]}, delete_only=True)
    write("u", {"k": list(range(10)), "grp": [i % 3 for i in range(10)],
                "v": [(i % 2) * 5 for i in range(10)],
                "w": [f"w{i}" if i % 2 == 0 else f"other{i}" for i in range(10)],
                "name": [f"u{i}" for i in range(10)], "status": ["old", "new", "new", "old", "new"] * 2})
    write("u", {"k": [4]}, delete_only=True)
    write("orders", {"id": [1, 2, 3, 4], "customer_id": [10, 20, 30, 40],
                     "status": ["open", "open", "closed", "closed"]}, keys=("id",))
    write("customers", {"id": [10, 20, 30, 40],
                        "status": ["active", "blocked", "active", "blocked"]}, keys=("id",))
    return sup


def execute(sup, sql, fullscan=False, role=ROLE):
    return DataReader(super_name=sup, organization=ORG, query=sql).execute(
        role_name=role, engine=engine.DUCKDB, fullscan=fullscan)


def read(sup, sql, fullscan=False, role=ROLE):
    frame, status, message = execute(sup, sql, fullscan, role)
    assert str(status).endswith("OK"), f"{message} :: {sql}"
    return frame


#: A name without its table, in a query of more than one table.
UNQUALIFIED = [
    "SELECT o.id, o.status FROM orders o WHERE o.customer_id IN (SELECT c.id FROM customers c WHERE status = 'active')",
    "SELECT o.id FROM orders o WHERE o.customer_id IN (SELECT c.id FROM customers c WHERE status = 'active')",
    "SELECT * FROM orders o WHERE o.customer_id IN (SELECT c.id FROM customers c WHERE status = 'active')",
    "SELECT t.k, t.name FROM t WHERE t.k IN (SELECT u.k FROM u WHERE name LIKE 'u%')",
    "SELECT t.k, t.name FROM t WHERE EXISTS (SELECT 1 FROM u WHERE u.k = t.k AND name = 'u2')",
    "SELECT t.k, t.status FROM t WHERE EXISTS (SELECT 1 FROM u WHERE u.k = t.k AND status = 'new')",
    "SELECT t.k, t.v, (SELECT COUNT(*) FROM u WHERE u.k <= t.k AND v >= 2) AS n FROM t",
    "SELECT t.k, t.v FROM t WHERE t.v > (SELECT MAX(u.v) FROM u WHERE status = 'none')",
    "SELECT t.k, t.status FROM t WHERE t.k NOT IN (SELECT u.k FROM u WHERE status = 'old')",
    "SELECT t.k, t.name, x.c FROM t, LATERAL (SELECT COUNT(*) AS c FROM u WHERE u.k = t.k AND name <> 'u2') x",
    "SELECT t.k, t.v FROM t JOIN (SELECT u.k FROM u WHERE v > 1) s ON s.k = t.k",
    "SELECT t.k, t.status FROM t WHERE t.k IN (SELECT u.k FROM u WHERE status = t.status)",
    "SELECT o.id FROM orders o JOIN customers c ON c.id = customer_id WHERE customer_id > 10",
]

#: A star, or something else that depends on every column a table has.
STARS = [
    "SELECT COLUMNS('k|w') FROM t WHERE k < 4",
    "SELECT COLUMNS(*) FROM t WHERE k < 4",
    "SELECT COLUMNS(c -> c <> 'grp') FROM t WHERE k < 4",
    "SELECT MAX(COLUMNS(*)) FROM t WHERE grp = 1",
    "SELECT COUNT(*) AS n FROM (SELECT DISTINCT * FROM t WHERE grp = 1)",
    "WITH x AS (SELECT DISTINCT * FROM t WHERE grp = 1) SELECT COUNT(*) AS n FROM x",
    "WITH x AS (SELECT * FROM t WHERE grp = 1) SELECT x.* FROM x",
    "WITH x AS (SELECT * FROM t WHERE grp = 1) SELECT x.k, x.w FROM x",
    "WITH x AS (SELECT * FROM t WHERE grp = 1) SELECT COUNT(*) AS n, SUM(x.v) AS s FROM x",
    "SELECT COUNT(*) AS n FROM (SELECT * FROM t WHERE t.k < 10 EXCEPT SELECT * FROM u WHERE u.k < 10) s",
    "SELECT COUNT(*) AS n FROM (SELECT * FROM t WHERE t.k < 10 INTERSECT SELECT * FROM u WHERE u.k < 10) s",
    "SELECT COUNT(*) AS n FROM (SELECT * FROM t WHERE t.k < 10 UNION SELECT * FROM u WHERE u.k < 10) s",
    "SELECT x.* FROM (SELECT * FROM t WHERE t.grp = 1 UNION ALL SELECT * FROM u WHERE u.grp = 1) x",
    "SELECT x.k, x.w FROM (SELECT * FROM t WHERE t.grp = 1 UNION ALL SELECT * FROM u WHERE u.grp = 1) x",
    "SELECT grp, COUNT(*) AS n FROM (SELECT DISTINCT * FROM t) GROUP BY grp",
    "SELECT n FROM (SELECT COUNT(*) AS n FROM (SELECT DISTINCT * FROM t WHERE v = 0))",
    "SELECT k, (SELECT COUNT(*) FROM (SELECT DISTINCT * FROM u WHERE u.grp = t.grp)) AS c FROM t WHERE k < 4",
    "SELECT * LIKE 'g%' FROM t WHERE k < 3",
    "SELECT t.* EXCLUDE (w) FROM t WHERE k < 3",
    "SELECT COUNT(*) AS n FROM t NATURAL JOIN u",
    "SELECT t.k FROM t NATURAL JOIN u WHERE t.k < 9",
    "SELECT t.v, u.w FROM t JOIN u USING (k) WHERE t.grp = 1",
    "SELECT t FROM t WHERE k < 3",
    "SELECT COUNT(DISTINCT x) AS n FROM t AS x WHERE x.grp >= 0",
    "SELECT to_json(x) AS j FROM t AS x WHERE x.k = 2",
    "SELECT x.a, x.b FROM t AS x(a, b) WHERE x.a < 3",
    "SELECT k, grp FROM t WHERE k < 5 ORDER BY ALL",
]


@pytest.mark.parametrize("sql", UNQUALIFIED + STARS)
def test_the_reader_answers_as_duckdb_does_over_the_tables_files(lake, sql):
    expected = oracle(lake, TABLES).execute(sql)
    ordered = pins_its_order(sql)
    for fullscan in (False, True):
        frame = read(lake, sql, fullscan=fullscan)
        assert rows_of(frame, ordered) == rows_of(expected.execute(sql), ordered)
        assert names_of(frame) == names_of(expected)


def test_the_first_of_them_as_it_was_found(lake):
    """The reviewer's query: two orders have an active customer.  It
    answered with none: ``status`` was read from ``orders``."""
    sql = UNQUALIFIED[0]
    assert rows_of(read(lake, sql)) == [(1, "open"), (3, "closed")]


def test_a_name_the_role_may_not_read_is_not_shown_and_not_bound_elsewhere(lake, monkeypatch):
    """A role that may not read ``customers.status``.  The name is then no
    column of ``customers`` to that role, and DuckDB binds what the role can
    see: the outer table's column of the same name, passed off as the inner
    one's.  The query is refused, as it is with the table's name before the
    column (``utils.hidden_names``).  With that setting off it is the role's
    own query, as it always was: here over ``orders.status``."""
    RoleManager(super_name=lake, organization=ORG, actor_role_name=ROLE).create_role({
        "role_name": "no_status", "role": "reader", "tables": {
            "orders": {"columns": ["*"], "filters": ["*"]},
            "customers": {"columns": ["id"], "filters": ["*"]}}})
    sql = UNQUALIFIED[1]
    frame, status, message = execute(lake, sql, role="no_status")
    assert not str(status).endswith("OK"), f"answered: {frame}"
    assert "don't have permission to columns: {'status'} in table 'customers'" in str(message)
    # and a column of customers named with its table is refused as it always was
    with pytest.raises(PermissionError, match="status"):
        execute(lake, "SELECT c.status FROM customers c JOIN orders o ON o.customer_id = c.id",
                role="no_status")
    monkeypatch.setattr(engine_duckdb, "settings", dataclasses.replace(
        real_settings, SUPERTABLE_RBAC_REFUSE_HIDDEN_NAMES=False))
    # to this role customers is (id): what DuckDB answers over such a table
    con = oracle(lake, ["orders"])
    con.execute("CREATE TABLE customers AS SELECT 10 AS id UNION ALL SELECT 20 "
                "UNION ALL SELECT 30 UNION ALL SELECT 40")
    assert rows_of(read(lake, sql, role="no_status")) == rows_of(con.execute(sql))


def test_a_column_asked_of_a_table_by_its_name_has_to_be_that_tables(lake):
    """``t.nope`` in the SELECT that names ``t``: DuckDB looks in ``t``
    first, and would go on to look for a struct called ``t`` in ``u``.  The
    read is refused, as it was before any of this: the view of ``u`` is not
    asked for a column ``t``, and so is the view every query of ``u.k``
    reads through, whatever it calls the other table."""
    frame, status, message = execute(lake, "SELECT t.nope FROM t JOIN u ON u.k = t.k")
    assert not str(status).endswith("OK"), f"answered: {frame}"
    assert "nope" in str(message) and "Missing required column" in str(message)

    def tables(sql):
        return {t.alias: (t.columns, t.possible_columns)
                for t in SQLParser(lake, sql, "duckdb").get_table_tuples()}

    # nothing is asked of a view but its columns: one view for both queries
    assert tables("SELECT a.k, b.w FROM t a JOIN u b ON b.k = a.k") == {
        "a": (["k"], []), "b": (["k", "w"], [])}
    assert tables("SELECT x.k, y.w FROM t x JOIN u y ON y.k = x.k ORDER BY x.k") == {
        "x": (["k"], []), "y": (["k", "w"], [])}
    # a name from the query around a subquery is looked for in the subquery's table first
    assert tables("SELECT t.k FROM t WHERE EXISTS (SELECT 1 FROM u WHERE u.k = t.k)") == {
        "t": (["k"], ["t"]), "u": (["k"], ["t"])}


def test_what_the_parser_carries_for_a_query(lake):
    """The names are carried for each narrowed table as possible columns; a
    table the query depends on every column of is not narrowed."""
    def tables(sql):
        return {t.alias: (t.columns, t.possible_columns)
                for t in SQLParser(lake, sql, "duckdb").get_table_tuples()}

    carried = tables(UNQUALIFIED[1])
    assert carried["o"][0] == ["customer_id", "id"] and "status" in carried["o"][1]
    assert carried["c"][0] == ["id"] and "status" in carried["c"][1]

    carried = tables("WITH x AS (SELECT * FROM t WHERE grp = 1) SELECT x.k FROM x JOIN u ON u.k = x.k")
    assert carried["t"] == ([], []) and carried["u"][0] == ["k"]
    assert tables("SELECT t.k FROM t NATURAL JOIN u") == {"t": ([], []), "u": ([], [])}
    assert tables("SELECT COLUMNS('k|w') FROM t WHERE k < 4") == {"t": ([], [])}
    # nothing here depends on what else the table has
    assert tables("SELECT COUNT(*) AS n FROM t WHERE grp = 1")["t"][0] == ["grp"]
    assert tables("SELECT k, grp FROM t ORDER BY ALL")["t"][0] == ["grp", "k"]


# ---------------------------------------------------------------------------
# A column only an older file holds
# ---------------------------------------------------------------------------

@contextlib.contextmanager
def a_library_from_before(monkeypatch):
    """Writes made within record their own frame as the schema and say
    nothing of the table's files, as every library did before a schema
    listed what the files hold (``DataWriter._columns_the_files_hold``).
    Every table such a library wrote last is in that state until its next
    write."""
    with monkeypatch.context() as before:
        before.setattr(DataWriter, "_columns_the_files_hold", lambda self, **told: None)
        yield


@pytest.fixture
def older(monkeypatch):
    """``inner_t`` was first written with ``extra`` and ``only_old``, and
    last without them by a library from before the schema lists what the
    files hold: its snapshot's schema is the columns of that last write, and
    the first file holds the two all the same.  ``outer_t`` has an ``extra``
    of its own.  A row of each is deleted."""
    sup = f"older_{uuid.uuid4().hex[:10]}"
    SuperTable(sup, ORG)
    writer = DataWriter(super_name=sup, organization=ORG)

    def write(table, data, keys=(), **options):
        writer.write(role_name=ROLE, simple_name=table, data=pl.DataFrame(data),
                     overwrite_columns=list(keys), **options)

    write("inner_t", {"k": [1, 2, 5, 6], "a": [10, 20, 50, 60], "extra": ["x", "y", "x", "x"],
                      "only_old": ["p", "q", "r", "s"]})
    with a_library_from_before(monkeypatch):
        write("inner_t", {"k": [3, 4], "a": [30, 40]})
        write("inner_t", {"k": [6]}, keys=("k",), delete_only=True)
    write("outer_t", {"k": [1, 2, 3, 4, 5, 7], "extra": ["OUTER", "x", "x", "OUTER", "y", "x"]})
    write("outer_t", {"k": [7]}, keys=("k",), delete_only=True)
    return sup


OLDER_TABLES = ["inner_t", "outer_t"]

#: ``extra`` without its table, where ``inner_t`` is the nearest table that
#: holds one: in a file its schema does not speak of.
IN_AN_OLDER_FILE = [
    "SELECT o.k FROM outer_t o WHERE o.k IN (SELECT i.k FROM inner_t i WHERE extra = 'x')",
    "SELECT o.k, o.extra FROM outer_t o WHERE EXISTS (SELECT 1 FROM inner_t i WHERE i.k = o.k AND extra = 'y')",
    "SELECT o.k FROM outer_t o WHERE o.k NOT IN (SELECT i.k FROM inner_t i WHERE extra = 'x')",
    "SELECT o.k, (SELECT COUNT(*) FROM inner_t i WHERE i.k <= o.k AND extra IS NOT NULL) AS n FROM outer_t o",
    "SELECT o.k, x.c FROM outer_t o, LATERAL (SELECT COUNT(*) AS c FROM inner_t i WHERE i.k = o.k AND extra = o.extra) x",
    "SELECT o.k, (SELECT MAX(extra) FROM inner_t i WHERE i.a > 15) AS m FROM outer_t o",
    # a name no other table has: it was shown nowhere, and the read was refused
    "SELECT o.k, only_old FROM outer_t o JOIN inner_t i ON i.k = o.k",
    "SELECT o.k FROM outer_t o WHERE o.k IN (SELECT i.k FROM inner_t i WHERE only_old IN ('p', 'r'))",
    # the name of a result's column, where the table holds a column of that name
    "SELECT MIN(i.k) AS extra, COUNT(*) AS n FROM inner_t i GROUP BY extra",
    "SELECT i.k AS extra FROM inner_t i ORDER BY extra",
]


def test_the_schema_of_that_table_does_not_list_the_column(older):
    """What makes the queries below a test: where the schema lists every
    column a file holds they are answered either way.  This one does not,
    and does not say that it does."""
    snapshot = snapshot_of(older, "inner_t")
    listed = {str(name).lower() for name in snapshot.get("schema") or []}
    assert "k" in listed and "extra" not in listed and "only_old" not in listed
    assert not schema_covers_the_files(snapshot)
    # the other table was written as tables are now: its schema says what it lists
    assert schema_covers_the_files(snapshot_of(older, "outer_t"))


@pytest.mark.parametrize("sql", IN_AN_OLDER_FILE)
def test_a_name_is_bound_to_a_column_only_an_older_file_holds(older, sql):
    expected = oracle(older, OLDER_TABLES)
    ordered = pins_its_order(sql)
    for fullscan in (False, True):
        frame = read(older, sql, fullscan=fullscan)
        assert rows_of(frame, ordered) == rows_of(expected.execute(sql), ordered)
        assert names_of(frame) == names_of(expected.execute(sql))


def test_the_first_of_those_as_it_was_found(older):
    """It answered with no row: ``extra`` was read from ``outer_t``, whose
    view showed it, where ``inner_t``'s did not."""
    assert rows_of(read(older, IN_AN_OLDER_FILE[0])) == [(1,), (5,)]


def test_a_name_two_tables_hold_is_refused_as_duckdb_refuses_it(older):
    """``extra`` of a join of the two is either one's.  DuckDB refuses the
    query; it was answered, with ``outer_t``'s."""
    sql = "SELECT i.k FROM inner_t i JOIN outer_t o ON o.k = i.k WHERE extra = 'x'"
    with pytest.raises(duckdb.BinderException, match="(?i)ambiguous"):
        oracle(older, OLDER_TABLES).execute(sql)
    frame, status, message = execute(older, sql)
    assert not str(status).endswith("OK"), f"answered: {frame}"
    assert "ambiguous" in str(message).lower()


@pytest.fixture
def roles(older):
    manager = RoleManager(super_name=older, organization=ORG, actor_role_name=ROLE)
    manager.create_role({"role_name": "sees_extra", "role": "reader", "tables": {
        "outer_t": {"columns": ["*"], "filters": ["*"]},
        "inner_t": {"columns": ["k", "a", "extra"], "filters": ["*"]}}})
    manager.create_role({"role_name": "no_extra", "role": "reader", "tables": {
        "outer_t": {"columns": ["*"], "filters": ["*"]},
        "inner_t": {"columns": ["k", "a"], "filters": ["*"]}}})
    manager.create_role({"role_name": "some_rows", "role": "reader", "tables": {
        "outer_t": {"columns": ["*"], "filters": ["*"]},
        "inner_t": {"columns": ["k", "extra"],
                    "filters": [{"a": {"operation": "<", "type": "value", "value": 50}}]}}})
    return older


def test_a_role_that_may_see_the_column_is_answered_with_it(roles):
    """The role's view lists the columns it may see.  The name is passed on
    through it as the reflection shows it: where the files hold it."""
    expected = oracle(roles, OLDER_TABLES)
    for sql in IN_AN_OLDER_FILE[:6]:
        assert rows_of(read(roles, sql, role="sees_extra")) == rows_of(expected.execute(sql)), sql


def test_a_role_that_may_not_see_the_column_is_refused_by_its_bare_name(roles):
    """The schema does not list ``extra``; the statistics of the files do."""
    for sql in IN_AN_OLDER_FILE[:6]:
        frame, status, message = execute(roles, sql, role="no_extra")
        assert not str(status).endswith("OK"), f"answered: {frame}"
        assert "don't have permission to columns: {'extra'} in table 'inner_t'" in str(message), sql


def test_a_role_that_may_not_see_the_column_has_a_table_without_it(roles, monkeypatch):
    """With that refusal off: to that role ``inner_t`` is (k, a), and the
    query is DuckDB's over such a table, where ``extra`` is ``outer_t``'s."""
    _settings(monkeypatch, SUPERTABLE_RBAC_REFUSE_HIDDEN_NAMES=False)
    expected = oracle(roles, ["outer_t"])
    whole = oracle(roles, ["inner_t"])
    rows = whole.execute("SELECT k, a FROM inner_t").fetchall()
    expected.execute("CREATE TABLE inner_t (k BIGINT, a BIGINT)")
    expected.executemany("INSERT INTO inner_t VALUES (?, ?)", rows)
    for sql in IN_AN_OLDER_FILE[:5]:
        assert rows_of(read(roles, sql, role="no_extra")) == rows_of(expected.execute(sql)), sql


def test_a_role_with_a_row_filter_is_answered_from_its_rows(roles):
    """The rows of ``inner_t`` with ``a < 50``, and of them the columns the
    role may see.  ``a`` is read for the filter and is not the role's."""
    expected = oracle(roles, ["outer_t"])
    whole = oracle(roles, ["inner_t"])
    rows = whole.execute("SELECT k, extra FROM inner_t WHERE a < 50").fetchall()
    expected.execute("CREATE TABLE inner_t (k BIGINT, extra VARCHAR)")
    expected.executemany("INSERT INTO inner_t VALUES (?, ?)", rows)
    for sql in IN_AN_OLDER_FILE[:5]:
        assert rows_of(read(roles, sql, role="some_rows")) == rows_of(expected.execute(sql)), sql


def _settings(monkeypatch, **changed):
    replaced = dataclasses.replace(real_settings, **changed)
    monkeypatch.setattr(engine_common, "settings", replaced)
    monkeypatch.setattr(engine_duckdb, "settings", replaced)


def _files_by_url(monkeypatch):
    home = os.environ["SUPERTABLE_HOME"]
    monkeypatch.setattr(
        LocalStorage, "to_duckdb_path",
        lambda self, key: key if "://" in key else "file://" + (
            key if os.path.isabs(key) else os.path.join(home, key)),
        raising=False)


#: The ways a table's files become what the query reads.
WAYS = {
    "local files, views kept": lambda mp: None,
    "files by URL": lambda mp: (_settings(mp, SUPERTABLE_DUCKDB_FILE_ACCESS_LOCK=False),
                                _files_by_url(mp)),
    "materialised": lambda mp: _settings(mp, SUPERTABLE_DUCKDB_MATERIALIZE="table"),
    "no view kept": lambda mp: _settings(mp, SUPERTABLE_DUCKDB_VIEW_CACHE_MAX=0),
    "vector not kept": lambda mp: _settings(mp, SUPERTABLE_DUCKDB_TOMBSTONE_CACHE_MAX_PER_TABLE=0),
    "a view for each layer": lambda mp: mp.setattr(
        engine_duckdb.DuckDBEngine, "_reads_vector_from_a_store", lambda self, definition: True),
}


@pytest.mark.parametrize("way", sorted(WAYS))
def test_every_way_of_reading_shows_the_older_files_column(older, roles, monkeypatch, way):
    engine_duckdb.reset_shared_duckdb_state()
    WAYS[way](monkeypatch)
    try:
        expected = oracle(older, OLDER_TABLES)
        for sql in IN_AN_OLDER_FILE[:2] + IN_AN_OLDER_FILE[6:7]:
            for _ in range(2):                                # the second read finds what the first kept
                assert rows_of(read(older, sql)) == rows_of(expected.execute(sql)), sql
        for sql in IN_AN_OLDER_FILE[:2]:                      # and through a role's view of its columns
            assert rows_of(read(older, sql, role="sees_extra")) == rows_of(expected.execute(sql)), sql
    finally:
        engine_duckdb.reset_shared_duckdb_state()


def test_a_read_spared_the_older_file_is_shown_its_column_all_the_same(monkeypatch):
    """The condition on ``i.k`` rules the older file out: it holds no such
    row.  The table has ``extra`` whichever files a read is handed
    (``processing._with_the_columns_of_all`` hands that file over for its
    column), so the name is ``inner_t``'s, NULL in the rows read, and no row
    is answered.  Bound to ``outer_t.extra`` it answered with 3."""
    sup = f"spared_{uuid.uuid4().hex[:10]}"
    SuperTable(sup, ORG)
    writer = DataWriter(super_name=sup, organization=ORG)

    def write(table, data):
        writer.write(role_name=ROLE, simple_name=table, data=pl.DataFrame(data), overwrite_columns=[])

    write("inner_t", {"k": [1, 2], "a": [10, 20], "extra": ["x", "y"]})
    with a_library_from_before(monkeypatch):
        write("inner_t", {"k": [3, 4], "a": [30, 40]})
    write("outer_t", {"k": [1, 2, 3, 4], "extra": ["OUTER", "OUTER", "x", "OUTER"]})
    assert "extra" not in snapshot_of(sup, "inner_t")["schema"]

    sql = "SELECT o.k FROM outer_t o WHERE o.k IN (SELECT i.k FROM inner_t i WHERE i.k >= 3 AND extra = 'x')"
    expected = oracle(sup, OLDER_TABLES)
    assert rows_of(expected.execute(sql)) == []
    for fullscan in (False, True):
        assert rows_of(read(sup, sql, fullscan=fullscan)) == []
    # and the rows of the older file are found where the condition is on them
    sql = "SELECT o.k FROM outer_t o WHERE o.k IN (SELECT i.k FROM inner_t i WHERE i.k < 3 AND extra = 'x')"
    for fullscan in (False, True):
        assert rows_of(read(sup, sql, fullscan=fullscan)) == rows_of(expected.execute(sql)) == [(1,)]


def test_two_queries_of_one_table_do_not_share_a_view_that_differs(older):
    """Both read ``inner_t`` narrowed to ``k``.  One asks its files for
    ``extra`` and the other for nothing: two SELECTs, and two views, of
    which the second must not be read through the first one's."""
    with_it = IN_AN_OLDER_FILE[0]
    without = "SELECT o.k FROM outer_t o WHERE o.k IN (SELECT i.k FROM inner_t i WHERE i.k < 3)"
    expected = oracle(older, OLDER_TABLES)
    for sql in (without, with_it, without, with_it):
        assert rows_of(read(older, sql)) == rows_of(expected.execute(sql)), sql


def test_an_emptied_table_shows_the_columns_its_schema_declares():
    """A table without files holds what its schema says.  ``status`` in the
    subquery is that table's column: the greatest of no row is NULL."""
    sup = f"emptied_{uuid.uuid4().hex[:10]}"
    SuperTable(sup, ORG)
    writer = DataWriter(super_name=sup, organization=ORG)
    writer.write(role_name=ROLE, simple_name="orders", overwrite_columns=[],
                 data=pl.DataFrame({"id": [1, 2], "status": ["open", "shut"]}))
    writer.write(role_name=ROLE, simple_name="gone", overwrite_columns=[],
                 data=pl.DataFrame({"id": [1, 2], "status": ["a", "b"]}))
    writer.write(role_name=ROLE, simple_name="gone", data=pl.DataFrame({"id": [0]}),
                 overwrite_columns=[], delete_only=True)          # every row
    assert not snapshot_of(sup, "gone").get("resources")

    expected = oracle(sup, ["orders"])
    expected.execute("CREATE TABLE gone (id BIGINT, status VARCHAR)")
    for sql in ["SELECT o.id, (SELECT MAX(status) FROM gone g) AS m FROM orders o",
                "SELECT o.id FROM orders o WHERE NOT EXISTS (SELECT 1 FROM gone g WHERE status = 'open')",
                "SELECT o.id, (SELECT COUNT(status) FROM gone g WHERE g.id = o.id) AS n FROM orders o"]:
        assert rows_of(read(sup, sql)) == rows_of(expected.execute(sql)), sql


# ---------------------------------------------------------------------------
# A hidden name where the FROM is a PIVOT, or a SEMI or ANTI JOIN
# ---------------------------------------------------------------------------

@pytest.fixture
def hides_status(lake):
    """``customers.status`` and ``u.v`` are hidden; ``orders`` and ``t`` have
    columns of these names."""
    everything = {"columns": ["*"], "filters": ["*"]}
    RoleManager(super_name=lake, organization=ORG, actor_role_name=ROLE).create_role({
        "role_name": "no_status", "role": "reader", "tables": {
            "orders": everything, "t": everything, "customers": {"columns": ["id"], "filters": ["*"]},
            "u": {"columns": ["k", "grp", "w", "name", "status"], "filters": ["*"]}}})
    return lake


@pytest.mark.parametrize("inner, hidden", [
    # what stands under a PIVOT is a query of its own
    ("SELECT id FROM (SELECT c.id, 1 AS n, 'a' AS kind FROM customers c WHERE status = 'active') "
     "PIVOT (sum(n) FOR kind IN ('a'))", "'status'} in table 'customers'"),
    ("SELECT id FROM customers PIVOT (count(*) FOR status IN ('active' AS a) GROUP BY id) WHERE a > 0",
     "'status'} in table 'customers'"),
    ("SELECT max(a) FROM u PIVOT (max(v) FOR status IN ('new' AS a) GROUP BY k)", "'v'} in table 'u'"),
    ("SELECT id FROM customers PIVOT (count(*) FOR id IN (10 AS a) GROUP BY status)", "'status'} in table 'customers'"),
    ("SELECT id FROM (SELECT * FROM customers) PIVOT (count(*) FOR id IN (10 AS a)) WHERE status = 'active'",
     "'status'} in table 'customers'"),
    # the right side of these joins answers nothing after the join
    ("SELECT id FROM customers SEMI JOIN (SELECT k * 10 AS id, status FROM t) x USING (id) WHERE status = 'active'",
     "'status'} in table 'customers'"),
    ("SELECT id FROM customers ANTI JOIN (SELECT k AS id, status FROM t) x USING (id) WHERE status = 'active'",
     "'status'} in table 'customers'"),
])
def test_a_hidden_name_is_refused_in_a_pivot_and_beside_a_semi_join(hides_status, inner, hidden):
    """Each was answered with a column of ``orders`` or ``t``."""
    outer = "t" if "FROM u " in inner else "orders"
    key = "k" if outer == "t" else "customer_id"
    _, status, message = execute(hides_status, f"SELECT count(*) FROM {outer} o WHERE o.{key} IN ({inner})",
                                 role="no_status")
    assert not str(status).endswith("OK") and f"don't have permission to columns: {{{hidden}" in str(message)


@pytest.mark.parametrize("sql", [
    # a name of the PIVOT's own source, beside a table that hides one like it
    "SELECT c.id, p.open FROM customers c JOIN (SELECT customer_id, status, id FROM orders) "
    "PIVOT (count(id) FOR status IN ('open', 'closed')) p ON p.customer_id = c.id",
    "SELECT u.k, p.a FROM u JOIN t PIVOT (sum(v) FOR grp IN (0 AS a) GROUP BY k) p ON p.k = u.k",
    # a column a PIVOT makes that is called like a hidden one
    "SELECT id, status FROM (SELECT id, 1 AS n, 'a' AS kind FROM customers) PIVOT (sum(n) FOR kind IN ('a' AS status))",
    "SELECT k, v FROM (SELECT k, grp, name FROM u) PIVOT (max(name) FOR grp IN (1 AS v))",
    "SELECT k, v_n FROM (SELECT k, grp, name FROM u) PIVOT (max(name) AS n FOR grp IN (1 AS v))",
    "SELECT name, v FROM (SELECT k, grp FROM u) UNPIVOT (v FOR name IN (k, grp)) WHERE v > 1",
    # the condition of the join does see its right side
    "SELECT id FROM customers SEMI JOIN (SELECT k * 10 AS k10, status FROM t) x ON k10 = id AND x.status = 'old'",
    "SELECT o.id FROM orders o WHERE o.customer_id IN (SELECT id FROM orders ANTI JOIN customers USING (id) "
    "WHERE status = 'open')",
])
def test_a_permitted_name_there_is_answered(hides_status, sql):
    expected = oracle(hides_status, TABLES)
    assert rows_of(read(hides_status, sql, role="no_status")) == rows_of(expected.execute(sql))
