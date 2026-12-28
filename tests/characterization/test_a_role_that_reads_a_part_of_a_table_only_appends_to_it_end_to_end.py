"""
A role with a row filter or hidden columns on a table does not write to it by key.

An upsert and a delete look at every row, whatever the role is shown: a writer
that does not see ``ssn`` deleted by ``ssn`` and was told 1 for a value that is
stored and 0 for one that is not, and the row was gone.  Such a role appends.
A write that was made before the role was limited is still answered from its
receipt, so a job that broke off half way can be finished.
"""
from __future__ import annotations

import json
import threading
import uuid

import polars as pl
import pytest
import redis

from supertable.data_reader import DataReader, Status
from supertable.data_writer import DataWriter
from supertable.engine import duckdb as engine_duckdb
from supertable.engine.engine_enum import Engine
from supertable.errors import OperationReceiptError
from supertable.rbac.access_control import check_write_access
from supertable.rbac.role_manager import RoleManager
from supertable.redis_catalog import RedisCatalog
from supertable.simple_table import SimpleTable
from supertable.super_pipe import SuperPipe
from supertable.super_table import SuperTable

ORG = "kladna-soft"
ALL = {"columns": ["*"], "filters": ["*"]}
EU = [{"region": {"operation": "=", "type": "value", "value": "EU"}}]
LIMITED = {
    "a column list": {"customers": {"columns": ["id", "region"]}},
    "a row filter": {"customers": {"filters": EU}},
    "a hidden column": {"customers": {"exclude_columns": ["ssn"]}},
    "a column list for every table": {"*": {"columns": ["id", "region"]}},
    "a table beside all others": {"*": ALL, "customers": {"filters": EU}},
}
UNLIMITED = {
    "every table": {"*": ALL},
    "the table": {"customers": ALL},
    "limited on another table": {"*": ALL, "payroll": {"access": "deny"}, "orders": {"columns": ["id"]}},
}
STORED = [(1, "EU", "S-1"), (2, "US", "S-2"), (3, "EU", "S-3")]


def _frame(*rows):
    return pl.DataFrame(list(rows), schema=["id", "region", "ssn"], orient="row")


#: (data, keys, delete_only) of a write that replaces or removes rows.
KEYED = {
    "an upsert": (_frame((2, "US", "new")), ["id"], False),
    "an upsert of a new key": (_frame((9, "EU", "new")), ["id"], False),
    "a delete by a key that is there": (pl.DataFrame({"ssn": ["S-3"]}), ["ssn"], True),
    "a delete by a key that is not": (pl.DataFrame({"ssn": ["S-9"]}), ["ssn"], True),
    "a delete of every row": (_frame((0, "", "")), [], True),
}


class Lake:
    def __init__(self):
        self.name = f"appends_{uuid.uuid4().hex[:12]}"
        SuperTable(self.name, ORG)
        self.roles = RoleManager(super_name=self.name, organization=ORG, actor_role_name="superadmin")
        self.writer = DataWriter(super_name=self.name, organization=ORG)
        self.writer.write("superadmin", "customers", _frame(*STORED), [])

    def role(self, tables: dict, kind: str = "writer") -> str:
        name = f"r{uuid.uuid4().hex[:10]}"
        self.roles.create_role({"role": kind, "role_name": name, "tables": json.loads(json.dumps(tables))})
        return name

    def limit(self, role: str) -> None:
        self.roles.update_role(self.roles.get_role_by_name(role)["role_id"],
                               {"tables": {"*": ALL, "customers": {"filters": EU}}})

    def rows(self) -> list:
        frame, status, message = DataReader(
            super_name=self.name, organization=ORG, query="SELECT id, region, ssn FROM customers ORDER BY id",
        ).execute(role_name="superadmin", engine=Engine.DUCKDB)
        assert status is Status.OK, message
        return frame.rows()

    def version(self) -> tuple:
        leaf = RedisCatalog().get_leaf(ORG, self.name, "customers")
        return leaf["version"], leaf["path"]


@pytest.fixture
def lake(hermetic_fakeredis):
    engine_duckdb.reset_shared_duckdb_state()
    yield Lake()
    engine_duckdb.reset_shared_duckdb_state()


@pytest.fixture(params=["on one read", "on five"])
def looked_up(request, monkeypatch):
    """Both ways the access check finds a role."""
    if request.param == "on five":
        monkeypatch.setattr(RoleManager, "read_for_access_check", None)


@pytest.mark.parametrize("kind", ["writer", "admin"])
@pytest.mark.parametrize("tables", LIMITED)
def test_a_limited_role_is_refused_every_write_by_key_with_one_answer(lake, looked_up, tables, kind):
    role, before, answers = lake.role(LIMITED[tables], kind), lake.version(), set()

    for data, keys, delete_only in KEYED.values():
        with pytest.raises(PermissionError) as refusal:
            told = lake.writer.write(role, "customers", data, keys, delete_only=delete_only)
            pytest.fail(f"answered: {told}")
        answers.add(str(refusal.value))

    assert answers == {f"Role '{role}' does not read every row and column of table 'customers'. "
                       "It may append to it, but not replace or delete rows of it."}
    assert (lake.version(), lake.rows()) == (before, STORED)


@pytest.mark.parametrize("tables", LIMITED)
def test_a_limited_role_appends_and_compacts_as_before(lake, looked_up, tables):
    role = lake.role(LIMITED[tables])
    assert lake.writer.write(role, "customers", _frame((4, "US", "S-4")), []) == (3, 1, 1, 0)
    lake.writer.compact(role, "customers")
    assert lake.rows() == [*STORED, (4, "US", "S-4")]


@pytest.mark.parametrize("tables", [*UNLIMITED, None])
def test_a_role_that_reads_the_whole_table_writes_by_key_as_before(lake, looked_up, tables):
    role = lake.role(UNLIMITED[tables]) if tables else "superadmin"
    counts = [lake.writer.write(role, "customers", data, keys, delete_only=delete_only)[1:]
              for data, keys, delete_only in KEYED.values()]
    assert counts == [(1, 1, 1), (1, 1, 0), (0, 0, 1), (0, 0, 0), (0, 0, 3)]
    assert lake.rows() == []


def test_the_superadmin_is_held_by_no_entry(lake, looked_up):
    lake.roles.update_role(lake.roles.get_superadmin_role_id(), {"tables": {"*": ALL, "customers": {"filters": EU}}})
    assert lake.writer.write("superadmin", "customers", _frame((2, "US", "new")), ["id"])[2:] == (1, 1)


def test_a_limited_writer_drops_its_table_as_before(lake):
    """Dropping a table goes by the table's grant, as making it does (docs/11_rbac.md, section 6)."""
    role = lake.role(LIMITED["a table beside all others"])
    SimpleTable(SuperTable(lake.name, ORG), "customers").delete(role)
    assert RedisCatalog().get_leaf(ORG, lake.name, "customers") is None


def test_an_entry_that_may_be_meant_for_the_table_holds_a_write_by_key(lake, looked_up):
    """As it holds a read: the role is not shown the table under ``"*"``."""
    name = "stored_by_an_older_release"
    RedisCatalog().rbac_create_role(ORG, lake.name, name, {
        "role": "writer", "role_id": name, "role_name": name, "tables": {"*": ALL, "cust*": {"columns": ["id"]}}})
    check_write_access(lake.name, ORG, name, "customers")
    with pytest.raises(PermissionError, match="has an entry 'cust\\*', which names no table"):
        check_write_access(lake.name, ORG, name, "customers", keyed=True)


# ---------------------------------------------------------------------------
# Again, and half way
# ---------------------------------------------------------------------------

def test_a_write_made_before_the_role_was_limited_is_answered_from_its_receipt(lake):
    role = lake.role({"*": ALL})
    data, keys, _ = KEYED["an upsert"]
    saved = lake.writer.prepare_operation(role, "customers")
    told = lake.writer.write(role, "customers", data, keys, operation_id=saved)
    lake.limit(role)
    after = lake.version()

    assert lake.writer.write(role, "customers", data, keys, operation_id=saved) == told
    assert lake.version() == after
    # The ID stands for that one write.
    with pytest.raises(OperationReceiptError, match="different request"):
        lake.writer.write(role, "customers", _frame((3, "EU", "x")), keys, operation_id=saved)
    with pytest.raises(PermissionError, match="may append"):
        lake.writer.write(role, "customers", data, keys)
    assert lake.version() == after


def test_a_replace_that_broke_off_after_its_delete_is_finished(lake):
    """A replace is a delete of every row and its appends, each with its ID."""
    role, every_row = lake.role({"*": ALL}), KEYED["a delete of every row"][0]
    first, second = (lake.writer.prepare_operation(role, "customers") for _ in range(2))
    lake.writer.write(role, "customers", every_row, [], delete_only=True, operation_id=first)
    lake.limit(role)

    lake.writer.write(role, "customers", every_row, [], delete_only=True, operation_id=first)
    lake.writer.write(role, "customers", _frame((7, "EU", "S-7")), [], operation_id=second)
    lake.writer.write(role, "customers", _frame((7, "EU", "S-7")), [], operation_id=second)

    assert lake.rows() == [(7, "EU", "S-7")]


@pytest.mark.parametrize("outage", [redis.ConnectionError, redis.TimeoutError])
def test_an_outage_while_the_receipt_is_read_is_no_refusal(lake, monkeypatch, outage):
    """The refusal is final, and a job that takes it leaves the table empty."""
    role, every_row = lake.role({"*": ALL}), KEYED["a delete of every row"][0]
    saved = lake.writer.prepare_operation(role, "customers")
    told = lake.writer.write(role, "customers", every_row, [], delete_only=True, operation_id=saved)
    lake.limit(role)

    with monkeypatch.context() as down:
        down.setattr(lake.writer.catalog, "get_operation_receipt",
                     lambda *_a, **_k: (_ for _ in ()).throw(outage("down for a moment")))
        with pytest.raises(outage):
            lake.writer.write(role, "customers", every_row, [], delete_only=True, operation_id=saved)

    assert lake.writer.write(role, "customers", every_row, [], delete_only=True, operation_id=saved) == told


def test_a_retry_that_meets_the_first_call_still_at_work_waits_for_its_answer(lake, monkeypatch):
    """The caller gave up waiting, not the write: it is made while the retry asks."""
    role = lake.role({"*": ALL})
    data, keys, _ = KEYED["an upsert"]
    saved = lake.writer.prepare_operation(role, "customers")
    about_to_publish, go_on, told = threading.Event(), threading.Event(), []
    publish = lake.writer._publish_snapshot

    def held(*args, **kwargs):
        about_to_publish.set()
        assert go_on.wait(30)
        return publish(*args, **kwargs)

    monkeypatch.setattr(lake.writer, "_publish_snapshot", held)
    first = threading.Thread(
        target=lambda: told.append(lake.writer.write(role, "customers", data, keys, operation_id=saved)), daemon=True)
    first.start()
    try:
        assert about_to_publish.wait(30)
        lake.limit(role)
        retry = DataWriter(super_name=lake.name, organization=ORG)
        lock = retry.catalog.acquire_simple_lock
        monkeypatch.setattr(retry.catalog, "acquire_simple_lock", lambda *a, **k: (go_on.set(), lock(*a, **k))[1])
        again = retry.write(role, "customers", data, keys, operation_id=saved)
    finally:
        go_on.set()
        first.join(60)
    assert [again] == told
    assert lake.rows() == [STORED[0], (2, "US", "new"), STORED[2]]


@pytest.mark.parametrize("begun", [False, True])
def test_a_write_that_was_not_made_is_not_made_by_its_retry(lake, monkeypatch, begun):
    role = lake.role({"*": ALL})
    data, keys, _ = KEYED["an upsert"]
    saved = lake.writer.prepare_operation(role, "customers")
    if begun:
        with monkeypatch.context() as broken:
            broken.setattr(lake.writer, "_publish_snapshot", lambda *_a, **_k: (_ for _ in ()).throw(OSError("gone")))
            with pytest.raises(OSError, match="gone"):
                lake.writer.write(role, "customers", data, keys, operation_id=saved)
    lake.limit(role)

    with pytest.raises(PermissionError, match="may append"):
        lake.writer.write(role, "customers", data, keys, operation_id=saved)

    assert lake.writer.get_operation_receipt(role, "customers", saved)["state"] == ("fenced" if begun else "prepared")
    assert lake.rows() == STORED
    assert RedisCatalog().acquire_simple_lock(ORG, lake.name, "customers", timeout_s=0)


def test_a_receipt_that_is_not_there_for_the_claim_lets_nothing_through(lake, monkeypatch):
    role = lake.role({"*": ALL})
    data, keys, _ = KEYED["an upsert"]
    saved = lake.writer.prepare_operation(role, "customers")
    lake.writer.write(role, "customers", data, keys, operation_id=saved)
    lake.limit(role)
    after = lake.version()
    monkeypatch.setattr(lake.writer.catalog, "claim_operation", lambda *_args: None)

    with pytest.raises(PermissionError, match="may append"):
        lake.writer.write(role, "customers", data, keys, operation_id=saved)
    assert lake.version() == after


def test_a_role_that_lost_the_table_is_refused_its_retry_as_before(lake):
    role = lake.role({"*": ALL})
    data, keys, _ = KEYED["an upsert"]
    saved = lake.writer.prepare_operation(role, "customers")
    lake.writer.write(role, "customers", data, keys, operation_id=saved)
    lake.roles.update_role(lake.roles.get_role_by_name(role)["role_id"], {"tables": {"orders": ALL}})
    with pytest.raises(PermissionError, match="permission to write to this table"):
        lake.writer.write(role, "customers", data, keys, operation_id=saved)


# ---------------------------------------------------------------------------
# Pipes
# ---------------------------------------------------------------------------

def test_a_limited_role_makes_and_turns_on_no_pipe_that_upserts(lake):
    RedisCatalog().upsert_staging_meta(ORG, lake.name, "landing", {"staging_name": "landing"})
    pipe = SuperPipe(organization=ORG, super_name=lake.name, staging_name="landing")
    limited, whole = lake.role(LIMITED["a table beside all others"]), lake.role({"*": ALL})

    def create(role, name, keys):
        return pipe.create(role_name=role, pipe_name=name, simple_name="customers", user_hash="u", overwrite_columns=keys)

    with pytest.raises(PermissionError, match="may append"):
        create(limited, "upserts", ["id"])
    create(limited, "appends", [])
    create(whole, "upserts", ["id"])

    pipe.set_enabled("upserts", False, limited)
    with pytest.raises(PermissionError, match="may append"):
        pipe.set_enabled("upserts", True, limited)
    assert pipe.read("upserts", limited)["enabled"] is False
    pipe.set_enabled("upserts", True, whole)
    pipe.set_enabled("appends", False, limited)
    pipe.set_enabled("appends", True, limited)
    pipe.delete("upserts", limited)
    with pytest.raises(FileNotFoundError):
        pipe.set_enabled("missing", True, limited)
