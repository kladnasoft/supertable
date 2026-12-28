"""
A role's "*" entry does not lead round what its other entries hold back.

Three ways did, each beside ``{"*": <everything>}``:

    the history of the quality checks     holds the largest salary; read under "*"
    a staged file of a restricted table   read whole, only the "*" entry was asked
    an entry no table can have the name   {"hr_*": deny} was stored, never found, and
    of                                    hr_salaries was read under "*"
"""
from __future__ import annotations

import logging
import uuid

import polars as pl
import pytest

from supertable.data_reader import DataReader, Status
from supertable.data_writer import DataWriter
from supertable.engine import duckdb as engine_duckdb
from supertable.engine.engine_enum import Engine
from supertable.quality.history import HISTORY_TABLE
from supertable.rbac import access_control
from supertable.rbac.access_control import check_meta_access, check_read_access, check_write_access
from supertable.rbac.role_manager import RoleManager
from supertable.redis_catalog import RedisCatalog
from supertable.super_table import SuperTable

ORG = "kladna-soft"
ADMIN = "superadmin"
ALL = {"columns": ["*"], "filters": ["*"]}
DENY = {"access": "deny"}
MASK = {"columns": ["id"]}
FILTER = {"filters": [{"id": {"operation": "=", "type": "value", "value": 2}}]}


class Lake:
    def __init__(self):
        self.name = f"beside_{uuid.uuid4().hex[:12]}"
        SuperTable(self.name, ORG)
        self.roles = RoleManager(super_name=self.name, organization=ORG, actor_role_name=ADMIN)
        writer = DataWriter(super_name=self.name, organization=ORG)
        for table, columns in {
            "hr_salaries": {"id": [1, 2], "salary": [90_000, 50_000]},
            "orders": {"id": [1, 2], "amount": [10, 20]},
            HISTORY_TABLE: {"table_name": ["hr_salaries", "orders"], "column_stats_json": ['{"max": 90000}', '{"max": 20}']},
        }.items():
            writer.write(role_name=ADMIN, simple_name=table, data=pl.DataFrame(columns), overwrite_columns=[])

    def role(self, tables: dict, role: str = "reader") -> str:
        name = f"r{uuid.uuid4().hex[:10]}"
        self.roles.create_role({"role": role, "role_name": name, "tables": tables})
        return name

    def stored_role(self, tables: dict, role: str = "reader") -> str:
        """A role as an older release stored it."""
        name = f"r{uuid.uuid4().hex[:10]}"
        RedisCatalog().rbac_create_role(
            ORG, self.name, name, {"role": role, "role_id": name, "role_name": name, "tables": tables})
        return name

    def rows(self, sql: str, role: str) -> list:
        frame, status, message = DataReader(
            super_name=self.name, organization=ORG, query=sql).execute(role_name=role, engine=Engine.DUCKDB)
        if status is not Status.OK:
            raise PermissionError(message)
        return frame.rows()

    def refused(self, sql: str, role: str) -> str:
        with pytest.raises(PermissionError) as refusal:
            answer = self.rows(sql, role)
            pytest.fail(f"answered: {answer}")
        return str(refusal.value)


@pytest.fixture
def lake(hermetic_fakeredis):
    engine_duckdb.reset_shared_duckdb_state()
    yield Lake()
    engine_duckdb.reset_shared_duckdb_state()


# ---------------------------------------------------------------------------
# The history of the quality checks
# ---------------------------------------------------------------------------

HISTORY = f"SELECT column_stats_json FROM {HISTORY_TABLE} ORDER BY table_name"
BOTH = [('{"max": 90000}',), ('{"max": 20}',)]


def test_the_name_the_access_checks_know_is_the_name_of_the_history():
    assert access_control._QUALITY_HISTORY == HISTORY_TABLE


@pytest.mark.parametrize("entry", [DENY, MASK, FILTER, {"exclude_columns": ["salary"]}])
def test_the_history_is_not_read_under_the_all_tables_entry_of_a_restricted_role(lake, entry):
    role = lake.role({"*": ALL, "hr_salaries": entry})

    message = lake.refused(HISTORY, role)                    # was: the largest salary

    assert f"permission to read table '{HISTORY_TABLE}'" in message
    assert f"Add an entry '{HISTORY_TABLE}' to the role" in message
    assert lake.rows("SELECT amount FROM orders ORDER BY id", role) == [(10,), (20,)]
    with pytest.raises(PermissionError, match="does not cover it"):
        check_meta_access(lake.name, ORG, role, HISTORY_TABLE)


def test_nor_when_the_all_tables_entry_itself_is_the_restricted_one(lake):
    lake.refused(HISTORY, lake.role({"*": {"exclude_columns": ["salary"]}}))


def test_a_role_that_sees_every_table_whole_reads_the_history_as_before(lake):
    for role in (
        ADMIN,
        lake.role({"*": ALL}),
        lake.role({"*": ALL, "orders": ALL}),
        lake.role({"*": ALL}, role="admin"),
    ):
        assert lake.rows(HISTORY, role) == BOTH


def test_an_entry_of_its_own_opens_the_history_to_a_restricted_role(lake):
    only_orders = {"filters": [{"table_name": {"operation": "=", "type": "value", "value": "orders"}}]}
    role = lake.role({"*": ALL, "hr_salaries": MASK, HISTORY_TABLE: only_orders})
    assert lake.rows(HISTORY, role) == BOTH[1:]


def test_a_restricted_admin_is_held_and_a_writer_does_not_write_the_history(lake):
    for entry in (DENY, MASK, FILTER):
        lake.refused(HISTORY, lake.role({"*": ALL, "hr_salaries": entry}, role="admin"))
    writer = lake.role({"*": ALL, "hr_salaries": DENY}, role="writer")
    with pytest.raises(PermissionError, match="does not cover it"):
        check_write_access(lake.name, ORG, writer, HISTORY_TABLE)
    check_write_access(lake.name, ORG, writer, "orders")


# ---------------------------------------------------------------------------
# Raw staged rows
# ---------------------------------------------------------------------------

def _staged_rows_are_shown(lake, role: str, table: str) -> bool:
    try:
        check_read_access(lake.name, ORG, role, table, require_unfiltered=True)
    except PermissionError as refusal:
        assert "unfiltered staging object" in str(refusal) or "permission to read table" in str(refusal)
        return False
    return True


@pytest.mark.parametrize("entry", [DENY, MASK, FILTER, {"exclude_columns": ["salary"]}])
def test_a_role_restricted_on_one_table_is_not_shown_a_staged_file(lake, entry):
    role = lake.role({"*": ALL, "hr_salaries": entry})
    assert not _staged_rows_are_shown(lake, role, "*")               # was shown
    assert not _staged_rows_are_shown(lake, role, lake.name)         # was shown
    # A caller that knows which table the rows are of is answered for that one.
    assert not _staged_rows_are_shown(lake, role, "hr_salaries")
    assert _staged_rows_are_shown(lake, role, "orders")
    # What the role may do elsewhere is what it was.
    check_read_access(lake.name, ORG, role, "*")


def test_a_role_with_one_table_named_as_the_lake_is_not_shown_it_either(lake):
    assert not _staged_rows_are_shown(lake, lake.role({lake.name: ALL}), lake.name)


def test_a_role_that_sees_every_table_whole_is_shown_a_staged_file_as_before(lake):
    for role in (ADMIN, lake.role({"*": ALL}), lake.role({"*": ALL, "orders": ALL}),
                 lake.role({"*": ALL}, role="admin")):
        assert _staged_rows_are_shown(lake, role, "*") and _staged_rows_are_shown(lake, role, lake.name)
    for entry in (DENY, MASK, FILTER):
        assert not _staged_rows_are_shown(lake, lake.role({"*": ALL, "hr_salaries": entry}, role="admin"), "*")


# ---------------------------------------------------------------------------
# An entry under a name no table can have
# ---------------------------------------------------------------------------

def _keys(lake) -> list:
    return ["hr_*", "hr_%", "*salar*", f"{lake.name}.hr_salaries", f'"{lake.name}"."hr_salaries"',
            " hr_salaries", "hr_salaries ", '"hr_salaries"', "HR_* ", "hr salaries"]


def test_such_an_entry_is_refused_when_a_role_is_written(lake):
    existing = lake.role({"*": ALL})
    for key in _keys(lake) + ["", "a/b", "_hr"]:
        for entry in (DENY, MASK, ALL):
            with pytest.raises(ValueError, match="no table can have it, so the entry would restrict nothing"):
                lake.role({"*": ALL, key: entry})
            with pytest.raises(ValueError, match="under its simple name"):
                lake.roles.update_role(lake.roles.get_role_by_name(existing)["role_id"],
                                       {"tables": {"*": ALL, key: entry}})
    # Names in any case and with a hyphen are names of tables.
    lake.role({"*": ALL, "HR_Salaries": DENY, "hr-salaries": DENY, "2hr_": DENY, HISTORY_TABLE: DENY})


def test_without_an_all_tables_entry_it_is_stored_and_opens_nothing(lake):
    role = lake.role({"orders": ALL, "hr_*": ALL, "tételek": MASK})

    assert lake.rows("SELECT amount FROM orders ORDER BY id", role) == [(10,), (20,)]
    assert "don't have permission" in lake.refused("SELECT * FROM hr_salaries", role)


def test_a_stored_role_with_one_is_not_read_under_the_all_tables_entry(lake):
    for key in _keys(lake):
        for entry in (DENY, MASK):
            role = lake.stored_role({"*": ALL, key: entry})

            message = lake.refused("SELECT * FROM hr_salaries", role)            # was: every row and column

            assert f"an entry {key!r}, which names no table and may be meant for this one" in message
            # The other tables are read as before, so the role goes on working.
            assert lake.rows("SELECT amount FROM orders ORDER BY id", role) == [(10,), (20,)]


@pytest.mark.parametrize("key", [
    "hr_salaries,orders", "orders, hr_salaries", "hr_salaries|orders", "hr_salaries orders",
    "hr_salaries;orders", "lake.orders,lake.hr_salaries", '"orders","hr_*"'])
def test_a_stored_key_that_lists_several_tables_is_meant_for_each(lake, key):
    role = lake.stored_role({"*": ALL, key: DENY})
    for table in ("hr_salaries", "orders"):
        assert "may be meant for this one" in lake.refused(f"SELECT * FROM {table}", role)   # was: every row


def test_a_stored_entry_that_only_narrows_reads_leaves_a_writer_its_tables(lake):
    """As such an entry does under the name of the table itself."""
    for tables in ({"*": ALL, "hr_*": MASK}, {"*": ALL, "hr_salaries": MASK}):
        writer = lake.stored_role(tables, role="writer")
        check_write_access(lake.name, ORG, writer, "hr_salaries")
        to_append = pl.DataFrame({"id": [3], "salary": [1]})
        table = DataWriter(super_name=lake.name, organization=ORG)
        table.write(role_name=writer, simple_name="hr_salaries", overwrite_columns=[], data=to_append)
        with pytest.raises(PermissionError, match="may append"):       # (goes through the rows it is not shown)
            table.write(role_name=writer, simple_name="hr_salaries", overwrite_columns=["id"], data=to_append)

    denied = lake.stored_role({"*": ALL, "hr_*": DENY}, role="writer")
    with pytest.raises(PermissionError, match="may be meant for this one"):
        check_write_access(lake.name, ORG, denied, "hr_salaries")
    check_write_access(lake.name, ORG, denied, "orders")


def test_a_stored_role_whose_entry_restricts_nothing_or_is_repaired_works_as_before(lake):
    everything = [(1, 90_000), (2, 50_000)]
    assert lake.rows("SELECT * FROM hr_salaries ORDER BY id", lake.stored_role({"*": ALL, "hr_*": ALL})) == everything
    assert lake.rows("SELECT * FROM hr_salaries ORDER BY id",
                     lake.stored_role({"*": ALL, "hr_*": DENY, "hr_salaries": ALL})) == everything


def test_such_an_entry_is_reported_once(lake, monkeypatch):
    said = []
    monkeypatch.setattr(access_control.logger, "warning", said.append)
    role = lake.stored_role({"*": ALL, "hr_*": DENY})

    for _ in range(3):
        lake.rows("SELECT amount FROM orders", role)

    assert len([text for text in said if "'hr_*'" in text and role in text]) == 1
