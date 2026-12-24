"""
A table's view is kept on the reading connection, and a write is still seen.

A read makes a view over its table's files and reads through it.  Creating
that view is a whole pass over the files (DuckDB opens each one to bind it),
and on a connection whose file access is locked each open has its path
resolved folder by folder.  A view over local files is now kept when its query
ends, and the next read that would create a view with the same SELECT (the
same snapshot, columns, file order, deletion vector and role) reads through
the kept one.

Here the real writer appends, upserts and deletes and the real reader reads,
over the hermetic fake Redis.  What is checked is that every read is right
whatever was read before it, for the administrator and for a role with a
column list and a row filter, and that a read through a kept view returns
what the same read returns with nothing kept.  What is counted is what the
reading thread's connection is sent.
"""

from __future__ import annotations

import dataclasses
import re
import uuid
from types import SimpleNamespace

import polars as pl
import pytest

from supertable.config.settings import settings
from supertable.data_reader import DataReader, Status
from supertable.data_writer import DataWriter
from supertable.engine import duckdb as engine_duckdb
from supertable.engine.engine_enum import Engine
from supertable.rbac.role_manager import RoleManager
from supertable.super_table import SuperTable
import supertable.processing as processing

ORG = "kladna-soft"
ADMIN = "superadmin"
#: Reads ``id`` and ``amount`` of the rows whose region is ``eu``.
EU_READER = "eu_two_columns"
#: Reads ``id`` and ``amount`` of the rows whose region is ``us``.
US_READER = "us_two_columns"
FILES = 4
ROWS_A_FILE = 50
ROWS = FILES * ROWS_A_FILE

ONE_VIEW = re.compile(r"st_[0-9a-f]{16}_[0-9a-f]{8}")


class _Recording:
    """The thread's connection, recording what it is sent."""

    def __init__(self, con):
        self._con = con
        self.sql = []

    def execute(self, sql, *args, **kwargs):
        self.sql.append(str(sql))
        return self._con.execute(sql, *args, **kwargs)

    def cursor(self):
        cursor = type(self)(self._con.cursor())
        cursor.sql = self.sql
        return cursor

    def sent(self, starting_with):
        return [sql for sql in self.sql if sql.startswith(starting_with)]

    def created(self):
        return self.sent("CREATE OR REPLACE VIEW")

    def forget(self):
        self.sql = []

    def __getattr__(self, name):
        return getattr(self._con, name)


def _region(i: int) -> str:
    return ("eu", "us", "apac")[i % 3]


def _frame(ids, amount=10) -> pl.DataFrame:
    ids = list(ids)
    return pl.DataFrame({"id": ids, "region": [_region(i) for i in ids],
                         "amount": [i * amount for i in ids]})


def _forget_everything():
    engine_duckdb.reset_shared_duckdb_state()
    processing._STATS_CACHE.clear()
    processing.forget_stats_derived()


@pytest.fixture
def lake(hermetic_fakeredis, monkeypatch):
    _forget_everything()
    name = f"keptview_{uuid.uuid4().hex[:10]}"
    SuperTable(name, ORG)
    writer = DataWriter(super_name=name, organization=ORG)
    for table in ("orders", "customers"):
        for part in range(FILES):                             # a file a write
            writer.write(role_name=ADMIN, simple_name=table, overwrite_columns=[],
                         data=_frame(range(part * ROWS_A_FILE, (part + 1) * ROWS_A_FILE)))
    roles = RoleManager(super_name=name, organization=ORG, actor_role_name=ADMIN)
    for role, region in ((EU_READER, "eu"), (US_READER, "us")):
        roles.create_role({
            "role_name": role, "role": "reader", "tables": {"orders": {
                "columns": ["id", "amount"],
                "filters": [{"region": {"operation": "=", "type": "value", "value": region}}]}}})

    def read(sql: str, role: str = ADMIN, fullscan: bool = False) -> pl.DataFrame:
        frame, status, message = DataReader(
            super_name=name, organization=ORG, query=sql,
        ).execute(role_name=role, engine=Engine.DUCKDB, fullscan=fullscan)
        assert status == Status.OK, message
        return frame

    def append(table: str, ids) -> None:
        writer.write(role_name=ADMIN, simple_name=table, overwrite_columns=[], data=_frame(ids))

    def upsert(table: str, ids, amount: int) -> None:
        writer.write(role_name=ADMIN, simple_name=table, overwrite_columns=["id"],
                     data=_frame(ids, amount=amount))

    def delete(table: str, keys) -> None:
        writer.write(role_name=ADMIN, simple_name=table, overwrite_columns=["id"],
                     data=pl.DataFrame({"id": list(keys)}), delete_only=True)

    def keep(views: int) -> None:
        """How many views a connection keeps, for the connections made from here on."""
        monkeypatch.setattr(engine_duckdb, "settings", dataclasses.replace(
            settings, SUPERTABLE_DUCKDB_VIEW_CACHE_MAX=views))
        engine_duckdb.reset_shared_duckdb_state()

    yield SimpleNamespace(name=name, read=read, append=append, upsert=upsert, delete=delete,
                          keep=keep)
    _forget_everything()


def _recorded(lake):
    """Make the thread's connection (a first read), then record on it."""
    assert lake.read("SELECT COUNT(*) AS n FROM customers")["n"][0] == ROWS
    state = engine_duckdb._shared_state()
    state["con"] = _Recording(state["con"])
    return state["con"]


def _views(con):
    return sorted(name for (name,) in con.execute(
        "SELECT view_name FROM duckdb_views() WHERE NOT internal").fetchall())


def _held():
    return engine_duckdb._shared_state()["kept_views"].snapshot()


COUNT = "SELECT COUNT(*) AS n FROM orders"


def test_the_first_read_makes_the_view_and_the_next_reads_read_through_it(lake):
    con = _recorded(lake)
    con.forget()

    assert lake.read(COUNT)["n"][0] == ROWS
    (created,) = con.created()
    view = created.split()[4]
    assert ONE_VIEW.fullmatch(view) and created.count(".parquet'") == FILES
    assert con.sent("DROP VIEW") == [] and view in _views(con)

    con.forget()
    for _ in range(5):
        assert lake.read(COUNT)["n"][0] == ROWS
    assert con.created() == [] and con.sent("DROP VIEW") == []
    # nothing reads now: the view is held, and by nobody
    assert [(entry["name"], entry["ref_count"]) for entry in _held()
            if entry["name"] == view] == [(view, 0)]


def test_other_reads_of_the_same_columns_share_the_view(lake):
    con = _recorded(lake)
    con.forget()
    assert lake.read("SELECT id, amount FROM orders WHERE id = 137").to_dicts() == [
        {"id": 137, "amount": 1370}]
    made = len(con.created())
    assert made == 1
    # another key in the same file: the same file list, the same columns
    assert lake.read("SELECT id, amount FROM orders WHERE id = 138").to_dicts() == [
        {"id": 138, "amount": 1380}]
    assert len(con.created()) == made
    # a key in another file: other files are another view
    assert lake.read("SELECT id, amount FROM orders WHERE id = 7").to_dicts() == [
        {"id": 7, "amount": 70}]
    assert len(con.created()) == made + 1
    for key in (137, 7, 138):
        assert lake.read(f"SELECT id, amount FROM orders WHERE id = {key}")["amount"][0] == key * 10
    assert len(con.created()) == made + 1


def test_an_append_is_seen_by_the_next_read(lake):
    con = _recorded(lake)
    con.forget()
    for _ in range(2):
        assert lake.read(COUNT)["n"][0] == ROWS
    (made,) = con.created()
    old = made.split()[4]
    assert old in _views(con)
    con.forget()

    lake.append("orders", range(ROWS, ROWS + 10))
    assert lake.read(COUNT)["n"][0] == ROWS + 10
    assert lake.read("SELECT MAX(id) AS m FROM orders")["m"][0] == ROWS + 9
    assert lake.read(COUNT)["n"][0] == ROWS + 10
    created = con.created()
    assert len(created) == 2                                  # count(*) and max(id): two column sets
    assert all(sql.count(".parquet'") == FILES + 1 for sql in created)
    # the view of the snapshot before the append went when the next one was read
    assert any(old in sql for sql in con.sent("DROP VIEW"))
    assert old not in _views(con)


def test_an_upsert_is_seen_by_the_next_read(lake):
    _recorded(lake)
    total = "SELECT SUM(amount) AS s FROM orders"
    before = sum(i * 10 for i in range(ROWS))
    for _ in range(2):
        assert lake.read(total)["s"][0] == before
    lake.upsert("orders", [5, 60, 199], amount=1000)
    after = before + sum(i * 990 for i in (5, 60, 199))
    for _ in range(2):
        assert lake.read(total)["s"][0] == after
    assert lake.read("SELECT amount FROM orders WHERE id = 60")["amount"][0] == 60_000
    assert lake.read(COUNT)["n"][0] == ROWS


def test_a_delete_is_seen_by_the_next_read_and_stays_seen(lake):
    con = _recorded(lake)
    ids = "SELECT id FROM orders ORDER BY id"
    for _ in range(2):
        assert lake.read(ids)["id"].to_list() == list(range(ROWS))

    gone = [3, 77]
    lake.delete("orders", gone)
    con.forget()
    for _ in range(3):
        assert lake.read(ids)["id"].to_list() == [i for i in range(ROWS) if i not in gone]
    (created,) = con.created()
    assert "ANTI JOIN dv_" in created
    assert len(con.sent("CREATE TABLE IF NOT EXISTS dv_")) == 1

    gone += [150, 151]                                        # a second part of the vector
    lake.delete("orders", gone[2:])
    con.forget()
    for _ in range(3):
        assert lake.read(ids)["id"].to_list() == [i for i in range(ROWS) if i not in gone]
        assert lake.read(COUNT)["n"][0] == ROWS - 4
    assert len(con.created()) == 2                            # the ids, and the count
    # the other table has no vector and is as it was
    assert lake.read("SELECT COUNT(*) AS n FROM customers")["n"][0] == ROWS


def test_writes_and_reads_in_turns_are_each_right(lake):
    _recorded(lake)
    expected = {i: i * 10 for i in range(ROWS)}
    check = "SELECT id, amount FROM orders ORDER BY id"

    def right():
        frame = lake.read(check)
        assert dict(zip(frame["id"].to_list(), frame["amount"].to_list())) == expected
        assert lake.read(COUNT)["n"][0] == len(expected)

    right()
    for step in range(4):
        new = range(ROWS + step * 5, ROWS + step * 5 + 5)
        lake.append("orders", new)
        expected.update({i: i * 10 for i in new})
        right()
        right()
        lake.upsert("orders", [step, ROWS + step * 5], amount=7)
        expected[step] = step * 7
        expected[ROWS + step * 5] = (ROWS + step * 5) * 7
        right()
        lake.delete("orders", [100 + step])
        del expected[100 + step]
        right()
        right()
    # However many snapshots were read, the connection holds the views of the
    # last one: the rows, the count, and the other table's count.
    assert len(_held()) == 3 and all(entry["ref_count"] == 0 for entry in _held())


def test_each_role_reads_its_rows_through_its_own_materialized_policy(lake):
    con = _recorded(lake)
    lake.delete("orders", [0, 1])                             # an eu row and a us row
    eu = [i for i in range(ROWS) if _region(i) == "eu" and i != 0]
    us = [i for i in range(ROWS) if _region(i) == "us" and i != 1]
    query = "SELECT id, amount FROM orders ORDER BY id"
    con.forget()

    for _ in range(3):
        frame = lake.read(query, role=EU_READER)
        assert frame["id"].to_list() == eu and frame["amount"].to_list() == [i * 10 for i in eu]
        assert lake.read(query, role=US_READER)["id"].to_list() == us
        assert lake.read(query)["id"].to_list() == [i for i in range(ROWS) if i not in (0, 1)]
    policies = con.sent("CREATE TABLE rbac_")
    assert len(policies) == 6 and all("WHERE" in sql for sql in policies)
    assert len(con.sent("DROP TABLE IF EXISTS rbac_")) == 6
    # The one over each role's rows goes with them; the tables' views are kept.
    assert len(con.sent("DROP VIEW IF EXISTS rbac_")) == len(con.sent("DROP VIEW")) == 6

    # what a role may not read it still cannot, kept view or not
    for sql in ("SELECT region FROM orders", "SELECT id FROM orders WHERE region = 'us'"):
        with pytest.raises(PermissionError, match="region"):
            DataReader(super_name=lake.name, organization=ORG, query=sql).execute(
                role_name=EU_READER, engine=Engine.DUCKDB)
    assert lake.read("SELECT COUNT(*) AS n FROM orders", role=EU_READER)["n"][0] == len(eu)
    assert lake.read("SELECT COUNT(*) AS n FROM orders", role=US_READER)["n"][0] == len(us)


def test_a_role_sees_a_write_through_its_kept_view(lake):
    _recorded(lake)
    count = "SELECT COUNT(*) AS n FROM orders"
    eu = sum(_region(i) == "eu" for i in range(ROWS))
    for _ in range(2):
        assert lake.read(count, role=EU_READER)["n"][0] == eu
    lake.append("orders", range(ROWS, ROWS + 9))              # three more of each region
    for _ in range(2):
        assert lake.read(count, role=EU_READER)["n"][0] == eu + 3
    lake.delete("orders", [0, 3, 6])                          # three eu rows
    for _ in range(2):
        assert lake.read(count, role=EU_READER)["n"][0] == eu
        assert lake.read(count)["n"][0] == ROWS + 6


def test_a_join_keeps_a_view_for_each_table_and_a_self_join_one(lake):
    con = _recorded(lake)
    lake.delete("orders", [5])
    con.forget()
    join = ("SELECT o.id, c.amount FROM orders o JOIN customers c ON o.id = c.id "
            "WHERE o.id IN (4, 5, 6) ORDER BY o.id")
    self_join = ("SELECT a.id, b.amount FROM orders a JOIN orders b ON a.id = b.id "
                 "WHERE a.id IN (4, 5, 6) ORDER BY a.id")
    for _ in range(3):
        assert lake.read(join).to_dicts() == [{"id": 4, "amount": 40}, {"id": 6, "amount": 60}]
    assert len(con.created()) == 2
    con.forget()
    for _ in range(3):
        assert lake.read(self_join).to_dicts() == [{"id": 4, "amount": 40}, {"id": 6, "amount": 60}]
    assert len(con.created()) <= 1                            # one view, or the join's again
    assert all(entry["ref_count"] == 0 for entry in _held())


QUERIES = [
    "SELECT COUNT(*) AS n FROM orders",
    "SELECT * FROM orders ORDER BY id",
    "SELECT region, COUNT(*) AS n, SUM(amount) AS s FROM orders GROUP BY region ORDER BY region",
    "SELECT id, amount FROM orders WHERE id BETWEEN 40 AND 60 ORDER BY id",
    "SELECT id FROM orders WHERE region = 'us' AND amount > 900 ORDER BY id",
    "SELECT id, amount FROM orders ORDER BY id DESC LIMIT 7",
    "SELECT o.id, c.region FROM orders o JOIN customers c ON o.id = c.id WHERE o.id < 9 ORDER BY o.id",
]


@pytest.mark.parametrize("role", [ADMIN, EU_READER])
def test_a_read_through_a_kept_view_is_the_read_with_nothing_kept(lake, role):
    queries = [q for q in QUERIES if role == ADMIN or ("region" not in q and "customers" not in q
                                                       and "*" not in q)]
    lake.delete("orders", [44, 45, 120])
    lake.upsert("orders", [50, 51], amount=3)

    lake.keep(0)
    con = _recorded(lake)
    own = [lake.read(query, role=role) for query in queries]
    assert [name for name in _views(con)] == []               # nothing was kept

    lake.keep(settings.SUPERTABLE_DUCKDB_VIEW_CACHE_MAX)
    con = _recorded(lake)
    first = [lake.read(query, role=role) for query in queries]
    con.forget()
    again = [lake.read(query, role=role) for query in queries]
    assert con.created() == []                                # every view was there
    listed = [lake.read(query, role=role, fullscan=True) for query in queries]
    for query, a, b, c, d in zip(queries, own, first, again, listed):
        assert a.columns == b.columns == c.columns == d.columns, query
        assert a.to_dicts() == b.to_dicts() == c.to_dicts() == d.to_dicts(), query


def test_with_no_place_for_a_view_every_read_makes_its_own_and_drops_it(lake):
    lake.keep(0)
    con = _recorded(lake)
    con.forget()
    for _ in range(3):
        assert lake.read(COUNT)["n"][0] == ROWS
        assert lake.read(COUNT, role=EU_READER)["n"][0] == sum(
            _region(i) == "eu" for i in range(ROWS))
    # and one more over the rows of the role's table
    assert len(con.created()) == 6 and len(con.sent("CREATE VIEW rbac_")) == 3
    assert len(con.sent("DROP VIEW")) == 9
    assert len(con.sent("CREATE TABLE rbac_")) == 3
    assert len(con.sent("DROP TABLE IF EXISTS rbac_")) == 3
    assert _views(con) == [] and _held() == []


def test_the_views_a_connection_holds_stay_few(lake):
    lake.keep(4)
    con = _recorded(lake)
    columns = ["id", "amount", "region", "id, amount", "id, region", "amount, region", "*"]
    for _ in range(2):
        for cols in columns:
            assert lake.read(f"SELECT {cols} FROM orders").height == ROWS
            assert lake.read(f"SELECT {cols} FROM customers").height == ROWS
            assert len(_views(con)) <= 4 and len(_held()) <= 4
    assert len(_views(con)) == 4 and sorted(e["name"] for e in _held()) == _views(con)
