"""
A name the reader is not shown takes no rows out of a pruned read.

A file is ruled out by a condition of the query on one of its table's columns,
held against the bounds the statistics keep of that column.  The condition is
one on that table's rows only while the engine binds the column's name to the
table, and the engine binds it to the view the reader is given.  A column that
a role's column list, its exclusions or a share's ``_allowed_columns`` leave
out is not in that view; the name is then bound to whatever the query has
further out:

    SELECT (SELECT list(id ORDER BY id) FROM t WHERE secret BETWEEN 40 AND 1000)
      FROM (SELECT 40 AS secret) AS w

To a role that is shown ``id`` alone, ``secret`` is ``w.secret`` and every row
of ``t`` is listed.  The files of ``t`` were ruled out by ``t.secret`` all the
same (every release, 3.5.9 included): the pruned read returned the rows whose
hidden ``secret`` is at least 40 where a full scan returned all six, and by
moving the constant a role read the hidden column file by file.  Asking for
``secret`` of ``t`` itself was refused all along.

Such a query is refused now (``utils.hidden_names``).  What is told of the
files is held here with that refusal off (``the_name_may_leave``), and that it
is refused with it on.

Here the real writer and reader run over the hermetic fake Redis.  Every
answer is held against plain DuckDB over tables that hold what the reader is
shown, and against the full scan.  The readers that are shown the column keep
their pruning.
"""
from __future__ import annotations

import dataclasses
import uuid

import duckdb
import polars as pl
import pytest

from supertable.config.settings import settings as real_settings
from supertable.data_reader import DataReader, Status, engine, query_sql
from supertable.data_writer import DataWriter
from supertable.engine import duckdb as engine_duckdb
from supertable.rbac.role_manager import RoleManager
from supertable.redis_catalog import RedisCatalog
from supertable.super_table import SuperTable

ORG = "kladna-soft"
ADMIN = "superadmin"

#: One row a file.  ``a`` is shown to every reader, ``secret`` to some.
SECRETS = {1: 17, 2: 42, 3: 3, 4: 88, 5: 58, 6: 71}
T_ROWS = [(i, 10 * i, s) for i, s in SECRETS.items()]
W_ROWS = [(1, 42), (2, 0)]

#: reader -> (the role it reads under, the table it reads, whether it is shown ``secret``)
READERS = {
    "column list": ("only_id", "t", False),
    "exclusion": ("excl", "t", False),
    "column list and row filter": ("colrow", "t", False),
    "legacy padded column list": ("legacy", "t", False),
    "share's column list": (ADMIN, "ts", False),
    "superadmin": (ADMIN, "t", True),
    "role that is shown it": ("sees", "t", True),
}
HIDDEN = [name for name, (_, _, shown) in READERS.items() if not shown]
SHOWN = [name for name, (_, _, shown) in READERS.items() if shown]

#: The name is bound outside the table for a reader that is not shown it.
QUERIES = {
    "derived outer": "SELECT (SELECT list(id ORDER BY id) FROM {t} WHERE secret BETWEEN 40 AND 1000) AS ids "
                     "FROM (SELECT 40 AS secret) AS w",
    "outer table": "SELECT k, (SELECT count(*) FROM {t} WHERE secret = 42) AS n FROM w ORDER BY k",
    "in": "SELECT k FROM w WHERE k IN (SELECT id FROM {t} WHERE secret = 42) ORDER BY k",
    "exists": "SELECT k FROM w WHERE EXISTS (SELECT 1 FROM {t} WHERE secret = 42 AND id = 6) ORDER BY k",
    "lateral": "SELECT k, n FROM w, LATERAL (SELECT max(id) AS n FROM {t} WHERE secret <= 42) ORDER BY k",
    "item without a name": "SELECT k, (SELECT count(*) FROM {t} WHERE secret = 42) FROM w ORDER BY k",
    "the table's own name": "SELECT (SELECT count(*) FROM {t} WHERE {t}.secret = 42) AS n "
                            "FROM (SELECT 42 AS secret) AS {t}",
    "an alias of the table": "SELECT (SELECT count(*) FROM {t} AS x WHERE secret = 42) AS n "
                             "FROM (SELECT 42 AS secret) AS w",
    "beside a shown column": "SELECT (SELECT count(*) FROM {t} WHERE secret = 42 AND a >= 40) AS n "
                             "FROM (SELECT 42 AS secret) AS w",
}


@pytest.fixture
def lake():
    name = f"hidden_{uuid.uuid4().hex[:8]}"
    SuperTable(name, ORG)
    writer = DataWriter(super_name=name, organization=ORG)
    schema = {"id": pl.Int64, "a": pl.Int64, "secret": pl.Int64}
    for table in ("t", "ts"):
        for row in T_ROWS:
            writer.write(role_name=ADMIN, simple_name=table,
                         data=pl.DataFrame([row], schema=schema, orient="row"), overwrite_columns=[])
    writer.write(role_name=ADMIN, simple_name="w", overwrite_columns=[],
                 data=pl.DataFrame(W_ROWS, schema={"k": pl.Int64, "secret": pl.Int64}, orient="row"))

    roles = RoleManager(super_name=name, organization=ORG, actor_role_name=ADMIN)
    # The filter is on the hidden column itself: read for the filter, shown to nobody.
    positive = {"secret": {"operation": ">", "type": "value", "value": "0"}}
    for role, entry in {
        "only_id": {"columns": ["id", "a"]},
        "excl": {"exclude_columns": ["secret"]},
        "colrow": {"columns": ["id", "a"], "filters": [positive]},
        "sees": {"columns": ["id", "a", "secret"]},
    }.items():
        roles.create_role({"role": "reader", "role_name": role, "tables": {"*": {}, "t": entry}})
    # As a client from before the exact mark saved it: the names as they were typed.
    RedisCatalog().rbac_create_role(ORG, name, uuid.uuid4().hex, {
        "role": "reader", "role_name": "legacy",
        "tables": {"*": {"columns": ["*"], "filters": ["*"]}, "t": {"columns": ["id", "a "], "filters": ["*"]}},
    })
    catalog = RedisCatalog()
    leaf = catalog.get_leaf(ORG, name, "ts")
    catalog.set_leaf_payload_cas(ORG, name, "ts", {**leaf["payload"], "_allowed_columns": ["id", "a"]}, leaf["path"])
    return name


@pytest.fixture
def the_name_may_leave(monkeypatch):
    monkeypatch.setattr(engine_duckdb, "settings", dataclasses.replace(
        real_settings, SUPERTABLE_RBAC_REFUSE_HIDDEN_NAMES=False))


def shown_to(reader):
    """Plain DuckDB holding what *reader* is shown: the oracle."""
    _, table, sees_secret = READERS[reader]
    con = duckdb.connect()
    if sees_secret:
        con.execute(f"CREATE TABLE {table} (id BIGINT, a BIGINT, secret BIGINT)")
        con.executemany(f"INSERT INTO {table} VALUES (?, ?, ?)", T_ROWS)
    else:
        con.execute(f"CREATE TABLE {table} (id BIGINT, a BIGINT)")
        con.executemany(f"INSERT INTO {table} VALUES (?, ?)", [row[:2] for row in T_ROWS])
    con.execute("CREATE TABLE w (k BIGINT, secret BIGINT)")
    con.executemany("INSERT INTO w VALUES (?, ?)", W_ROWS)
    return con


def plain(value):
    return tuple(plain(v) for v in value) if isinstance(value, (list, tuple)) else value


def rows(result):
    return [plain(row) for row in result]


def execute(lake, sql, role, fullscan=False):
    reader = DataReader(super_name=lake, organization=ORG, query=sql)
    frame, status, message = reader.execute(role_name=role, engine=engine.DUCKDB, fullscan=fullscan)
    assert status is Status.OK, f"{message} :: {sql}"
    counts = {key: value for stat in reader.plan_stats.stats for key, value in stat.items()}
    return rows(frame.rows()), counts


def stream(lake, sql, role):
    with DataReader(super_name=lake, organization=ORG, query=sql).stream(role_name=role, engine=engine.DUCKDB) as handle:
        return rows(tuple(row.values()) for batch in handle.batches() for row in batch.to_pylist())


@pytest.mark.parametrize("reader", HIDDEN)
def test_the_name_is_refused_and_tells_nothing_of_the_files(lake, reader):
    role, table, _ = READERS[reader]
    for shape, text in QUERIES.items():
        asked = DataReader(super_name=lake, organization=ORG, query=text.format(t=table))
        try:
            frame, status, message = asked.execute(role_name=role, engine=engine.DUCKDB)
        except PermissionError as refused:
            frame, status, message = pl.DataFrame(), Status.ERROR, str(refused)
        assert status is Status.ERROR and frame.is_empty(), shape
        assert "don't have permission to columns: {'secret'}" in message, shape
        counts = {key: value for stat in asked.plan_stats.stats for key, value in stat.items()}
        assert counts.get("FILES_PRUNED", 0) == {"exists": 5, "beside a shown column": 3}.get(shape, 0), shape


@pytest.mark.parametrize("reader", HIDDEN)
def test_a_pruned_read_returns_what_the_reader_is_shown(lake, the_name_may_leave, reader):
    role, table, _ = READERS[reader]
    oracle = shown_to(reader)
    for shape, text in QUERIES.items():
        sql = text.format(t=table)
        want = rows(oracle.execute(sql).fetchall())

        pruned, counts = execute(lake, sql, role)
        full, _ = execute(lake, sql, role, fullscan=True)

        assert full == want, shape
        assert pruned == want, shape            # was the answer over the files the hidden column left
        assert stream(lake, sql, role) == want, shape
        assert rows(query_sql(ORG, lake, sql, 1000, engine.DUCKDB, role)[1]) == want, shape
        # No file of the table is ruled out by the hidden column; the shown
        # columns beside it rule out what they did (id = 6: five, a >= 40: three).
        assert counts["FILES_PRUNED"] == {"exists": 5, "beside a shown column": 3}.get(shape, 0), shape


def test_the_answers_are_the_ones_worked_out_by_hand(lake, the_name_may_leave):
    """The oracle above is DuckDB; these are counted on the rows themselves."""
    read = lambda shape, role="only_id": execute(lake, QUERIES[shape].format(t="t"), role)[0]
    assert read("derived outer") == [((1, 2, 3, 4, 5, 6),)]     # 40 BETWEEN 40 AND 1000, for every row
    assert read("outer table") == [(1, 6), (2, 0)]              # w.secret = 42 for k = 1 alone
    assert read("in") == [(1,)]
    assert read("lateral") == [(1, 6), (2, 6)]
    assert read("beside a shown column") == [(3,)]              # a >= 40: ids 4, 5, 6
    # and to a reader who is shown the column they are the table's own
    assert read("derived outer", ADMIN) == [((2, 4, 5, 6),)]
    assert read("outer table", ADMIN) == [(1, 1), (2, 1)]
    assert read("in", ADMIN) == [(2,)]


def test_the_answer_does_not_move_with_the_constant(lake, the_name_may_leave):
    """What a role read the hidden column with: each constant gave the rows of
    the files whose bounds of ``secret`` hold it."""
    for reader in HIDDEN:
        role, table, _ = READERS[reader]
        seen = set()
        for x in (0, 3, 17, 18, 42, 58, 59, 88, 89):
            sql = (f"SELECT (SELECT list(id ORDER BY id) FROM {table} WHERE secret BETWEEN {x} AND 1000) AS ids "
                   f"FROM (SELECT {x} AS secret) AS w")
            result, counts = execute(lake, sql, role)
            seen.add((tuple(result), counts["FILES_PRUNED"], counts["FILES_KEPT"]))
        assert seen == {((((1, 2, 3, 4, 5, 6),),), 0, 6)}, reader


def test_a_reader_who_is_shown_the_column_keeps_its_pruning(lake):
    for reader in SHOWN:
        role, table, _ = READERS[reader]
        for shape in ("derived outer", "outer table", "in", "lateral", "beside a shown column"):
            sql = QUERIES[shape].format(t=table)
            want = rows(shown_to(reader).execute(sql).fetchall())
            pruned, counts = execute(lake, sql, role)
            assert pruned == want == execute(lake, sql, role, fullscan=True)[0], (reader, shape)
            assert counts["FILES_PRUNED"] > 0, (reader, shape)


def test_a_shown_column_prunes_under_every_role(lake):
    """The roles that hide ``secret`` are shown ``a``, and a bound on it rules
    files out as before."""
    for reader in HIDDEN:
        role, table, _ = READERS[reader]
        result, counts = execute(lake, f"SELECT id FROM {table} WHERE a >= 50 ORDER BY id", role)
        assert result == [(5,), (6,)]
        assert counts["FILES_PRUNED"] == 4, reader


def test_a_name_the_select_list_gives_is_not_the_shares_hidden_column(lake):
    """``WHERE secret ...`` beside ``id AS secret``: with no ``secret`` shown
    of the table the condition is on the item of that name, and it was the
    table's hidden column that ruled the files out."""
    sql = "SELECT id AS secret FROM ts WHERE secret BETWEEN 3 AND 20 ORDER BY 1"
    want = rows(shown_to("share's column list").execute(sql).fetchall())
    assert want == [(3,), (4,), (5,), (6,)]
    pruned, counts = execute(lake, sql, ADMIN)
    assert pruned == want == execute(lake, sql, ADMIN, fullscan=True)[0]     # was []
    assert counts["FILES_PRUNED"] == 0
    # shown the column, it is the table's: ids 1 (17) and 3 (3)
    assert execute(lake, sql.replace("ts", "t"), ADMIN)[0] == [(1,), (3,)]


def test_the_hidden_column_asked_of_its_table_stays_refused(lake):
    for role in ("only_id", "excl", "colrow", "legacy"):
        with pytest.raises(PermissionError, match="secret"):
            DataReader(super_name=lake, organization=ORG, query="SELECT count(*) FROM t WHERE secret = 42").execute(
                role_name=role, engine=engine.DUCKDB)
        # By the table's name, with nothing else called so: there is no such
        # column to the engine either, and no rows come back.
        reader = DataReader(super_name=lake, organization=ORG, query=(
            "SELECT (SELECT count(*) FROM t WHERE t.secret = 42) AS n FROM (SELECT 42 AS secret) AS w"))
        frame, status, _ = reader.execute(role_name=role, engine=engine.DUCKDB)
        assert status is Status.ERROR and frame.is_empty(), role
        counts = {key: value for stat in reader.plan_stats.stats for key, value in stat.items()}
        assert counts["FILES_PRUNED"] == 0, role    # was 5: the files whose hidden bounds do not hold 42
