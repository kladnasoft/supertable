"""
A share's row filter and column list narrow a read wherever they are written,
or the read is refused, behind a real reader.

``supertable/tests/test_a_shares_filter_and_columns_are_taken_from_the_snapshot_alone.py``
says what was wrong.  One table, a filter ``k >= 3``, written in each of the
places an entry of the catalog could carry it:

    in the payload that holds the snapshot          rows 3, 4     (as before)
    in the snapshot file of a path-only entry       rows 3, 4     (as before)
    on the entry itself, beside the payload         every row     now refused
    in a payload that holds no snapshot             every row     now refused

and a column list ``["k"]``, which nothing read: ``SELECT *`` returned every
column.

The table is written with the real writer on LOCAL storage; the entries are
then written into the catalog as they would be found.
"""
from __future__ import annotations

import json
import uuid

import polars as pl
import pytest

from supertable import redis_keys as RK
from supertable import system_query
from supertable.data_reader import DataReader, Status
from supertable.data_writer import DataWriter
from supertable.engine import duckdb as engine_duckdb
from supertable.engine.engine_enum import Engine
from supertable.rbac.role_manager import RoleManager
from supertable.redis_catalog import RedisCatalog
from supertable.super_table import SuperTable

ORG = "kladna-soft"
ADMIN = "superadmin"
T = "t"


class Share:
    def __init__(self):
        self.sup = f"placed_{uuid.uuid4().hex[:12]}"
        self.super_table = SuperTable(self.sup, ORG)
        DataWriter(super_name=self.sup, organization=ORG).write(
            role_name=ADMIN, simple_name=T, overwrite_columns=["k"],
            data=pl.DataFrame({"k": [1, 2, 3, 4], "v": ["a", "b", "c", "d"], "region": ["eu", "us", "eu", "us"]}))
        self.catalog = RedisCatalog()
        self.key = RK.meta_leaf(ORG, self.sup, T)
        self.entry = json.loads(self.catalog.r.get(self.key))
        self.snapshot = dict(self.entry["payload"])

    def publish(self, entry: dict) -> None:
        self.catalog.r.set(self.key, json.dumps(entry))

    def a_snapshot_file_with(self, **more) -> str:
        """The table's snapshot with *more* in it, written beside the one it has."""
        path = self.entry["path"].replace(".json", f"_{uuid.uuid4().hex[:6]}.json")
        self.super_table.storage.write_json(path, dict(self.snapshot, **more))
        return path

    def attempt(self, sql: str, role: str = ADMIN):
        frame, status, message = DataReader(
            super_name=self.sup, organization=ORG, query=sql,
        ).execute(role_name=role, engine=Engine.DUCKDB)
        return status, str(message), frame

    def keys(self, sql: str = f"SELECT k FROM {T} ORDER BY k", role: str = ADMIN) -> list:
        status, message, frame = self.attempt(sql, role)
        assert status is Status.OK, message
        return frame["k"].to_list()

    def refused(self, sql: str = f"SELECT k FROM {T} ORDER BY k", role: str = ADMIN) -> str:
        status, message, frame = self.attempt(sql, role)
        assert status is Status.ERROR and frame.height == 0, f"answered: {frame.rows()}"
        return message


@pytest.fixture
def share(hermetic_fakeredis):
    engine_duckdb.reset_shared_duckdb_state()
    system_query._admit_row_predicate.cache_clear()
    yield Share()
    engine_duckdb.reset_shared_duckdb_state()
    system_query._admit_row_predicate.cache_clear()


# ---------------------------------------------------------------------------
# The row filter
# ---------------------------------------------------------------------------

def test_in_the_snapshot_it_is_applied_as_before(share):
    share.publish(dict(share.entry, payload=dict(share.snapshot, _row_filter="k >= 3")))
    assert share.keys() == [3, 4]

    path_only = {name: value for name, value in share.entry.items() if name != "payload"}
    share.publish(dict(path_only, path=share.a_snapshot_file_with(_row_filter="k >= 3")))
    assert share.keys() == [3, 4]


def test_on_the_entry_itself_the_read_is_refused(share):
    share.publish(dict(share.entry, _row_filter="k >= 3"))

    message = share.refused()                                # every row was returned

    assert "cannot establish the share row filter" in message
    assert "_row_filter on the catalog entry itself" in message
    assert "'eu'" not in message and share.refused("SELECT count(*) AS n FROM t")


def test_in_a_payload_that_holds_no_snapshot_the_read_is_refused(share):
    share.publish(dict(share.entry, payload={"_linked_share": True, "_row_filter": "k >= 3"}))

    message = share.refused()                                # every row was returned

    assert "_row_filter in a payload that holds no snapshot" in message


def test_a_join_with_such_a_table_is_refused_whole(share):
    DataWriter(super_name=share.sup, organization=ORG).write(
        role_name=ADMIN, simple_name="other", overwrite_columns=[], data=pl.DataFrame({"k": [1, 3]}))
    share.publish(dict(share.entry, _row_filter="k >= 3"))

    share.refused("SELECT o.k FROM other o JOIN t ON t.k = o.k")
    assert share.keys("SELECT k FROM other ORDER BY k") == [1, 3]


def test_an_entry_without_a_filter_is_read_as_before(share):
    assert share.keys() == [1, 2, 3, 4]
    path_only = {name: value for name, value in share.entry.items() if name != "payload"}
    share.publish(path_only)
    assert share.keys() == [1, 2, 3, 4]
    share.publish(dict(share.entry, _row_filter="", _allowed_columns=None))
    assert "cannot establish the share row filter" in share.refused()
    # Intentional unrestricted shares migrate explicitly; empty text never does.
    share.publish(dict(share.entry, payload=dict(share.snapshot, _row_filter="TRUE"), _allowed_columns=None))
    assert share.keys() == [1, 2, 3, 4]


# ---------------------------------------------------------------------------
# The column list
# ---------------------------------------------------------------------------

def test_a_star_shows_the_columns_the_share_lets_be_read(share):
    share.publish(dict(share.entry, payload=dict(share.snapshot, _allowed_columns=["k", "region"])))

    status, message, frame = share.attempt("SELECT * FROM t ORDER BY k")

    assert status is Status.OK, message
    assert frame.columns == ["k", "region"]                  # ['k', 'v', 'region']
    assert frame.rows() == [(1, "eu"), (2, "us"), (3, "eu"), (4, "us")]


def test_a_column_the_share_does_not_let_be_read_is_refused(share):
    share.publish(dict(share.entry, payload=dict(share.snapshot, _allowed_columns=["k"])))

    share.refused("SELECT k, v FROM t ORDER BY k")                           # was answered
    share.refused("SELECT k FROM t WHERE v = 'b'")                           # told which row holds 'b'
    assert share.keys() == [1, 2, 3, 4]


def test_the_list_and_the_filter_together_and_under_a_role(share):
    RoleManager(super_name=share.sup, organization=ORG, actor_role_name=ADMIN).create_role(
        {"role_name": "eu", "role": "reader", "tables": {
            T: {"columns": ["k", "v"], "filters": {"region": {"operation": "=", "type": "value", "value": "eu"}}}}})
    share.publish(dict(share.entry, payload=dict(share.snapshot, _allowed_columns=["k", "region"], _row_filter="k >= 2")))

    status, message, frame = share.attempt("SELECT * FROM t ORDER BY k")
    assert status is Status.OK, message
    assert (frame.columns, frame.rows()) == (["k", "region"], [(2, "us"), (3, "eu"), (4, "us")])
    # the role may read k and v, the share k and region: k is what both allow
    status, message, frame = share.attempt("SELECT * FROM t ORDER BY k", role="eu")
    assert status is Status.OK, message
    assert (frame.columns, frame.rows()) == (["k"], [(3,)])


def test_a_list_that_leaves_no_column_or_is_misplaced_refuses_the_read(share):
    share.publish(dict(share.entry, payload=dict(share.snapshot, _allowed_columns=[])))
    assert "cannot establish the share row filter" in share.refused()

    share.publish(dict(share.entry, _allowed_columns=["k"]))
    assert "_allowed_columns on the catalog entry itself" in share.refused()

    share.publish(dict(share.entry, payload=dict(share.snapshot, _allowed_columns={"k": True})))
    share.refused()
