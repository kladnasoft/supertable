"""
A role's row filter that is not understood as a whole is refused: when the
role is saved, and when a role saved before that is read.

A part of a condition the library did not know was left out without a word,
and the role saw the rows that part was there to hide.  ``BETWEEN`` was taken
with its one value and swallowed the ``AND`` of the condition after it.
"""
from __future__ import annotations

import dataclasses
import uuid

import polars as pl
import pytest

from supertable.config.settings import settings as real_settings
from supertable.data_reader import DataReader, engine
from supertable.data_writer import DataWriter
from supertable.rbac import filter_builder, row_column_security
from supertable.rbac.role_manager import RoleManager
from supertable.super_table import SuperTable
from tests.characterization.raw_files_oracle import ORG

ADMIN = "superadmin"


def is_(operation, value, **more):
    return {"operation": operation, "type": "value", "value": value, **more}


#: What a role could hold, and what the refusal has to name.
NOT_UNDERSTOOD = {
    "escape of an equality": ({"name": is_("=", "x_1", escape="\\")}, "escape"),
    "a second comparison in one object": ({"n": is_(">=", 1, **{"and": is_("<=", 2)})}, "and"),
    "a comparison beside a range": ({"n": {**is_("<=", 2), "range": [is_(">=", 1)]}}, "range"),
    "an unknown word in a range": ({"n": {"range": [is_(">=", 1, inclusive=False)]}}, "inclusive"),
    "a list as the value": ({"n": is_("=", [1, 2])}, "OR group"),
    "nothing as the value": ({"n": is_("=", None)}, "needs a text"),
    "a value beside null": ({"n": {"operation": "IS NOT", "type": "null", "value": 3}}, "null"),
    "a number no type holds": ({"n": is_("<=", "1." + "9" * 40)}, "37 digits"),
    "a number no type holds once rounded": ({"n": is_("<=", "0." + "9" * 38)}, "37 digits"),
    "a whole number no type holds": ({"n": is_("<=", 10 ** 38 + 1)}, "38 digits"),
}
NEVER_WORKED = {
    "between": ([{"n": is_("NOT BETWEEN", "1 AND 100")}, {"tenant": is_("=", 1)}], "range with >= and <="),
    "between in one object": ({"n": is_("BETWEEN", 1), "tenant": is_("=", 1)}, "range with >= and <="),
    "between in a range": ({"n": {"range": [is_("BETWEEN", 1), is_("<=", 1)]}}, "range with >= and <="),
    "between two columns": ({"n": {"operation": "BETWEEN", "type": "reference", "value": "tenant"}}, "range"),
    "in one value": ({"n": is_("IN", 1)}, "OR group"),
    "is a value": ({"n": is_("IS", "x")}, "null"),
}


@pytest.fixture
def lake():
    sup = f"strict_{uuid.uuid4().hex[:10]}"
    SuperTable(sup, ORG)
    DataWriter(super_name=sup, organization=ORG).write(
        role_name=ADMIN, simple_name="t", overwrite_columns=["id"], data=pl.DataFrame({
            "id": [1, 2, 3, 4], "n": [1, 2, 3, 200], "tenant": [1, 1, 2, 2],
            "name": ["x_1", "xa1", "b", "c"]}))
    return sup


def save(lake, filters):
    name = f"r{uuid.uuid4().hex[:10]}"
    RoleManager(super_name=lake, organization=ORG, actor_role_name=ADMIN).create_role(
        {"role": "reader", "role_name": name, "tables": {"t": {"columns": ["*"], "filters": filters}}})
    return name


def read(lake, role):
    frame, status, message = DataReader(lake, ORG, "SELECT id FROM t ORDER BY id").execute(
        role_name=role, engine=engine.DUCKDB)
    assert str(status).endswith("OK"), message
    return frame["id"].to_list()


@pytest.mark.parametrize("filters, named", [*NOT_UNDERSTOOD.values(), *NEVER_WORKED.values()],
                         ids=[*NOT_UNDERSTOOD, *NEVER_WORKED])
def test_it_is_refused_when_saved_and_when_read(lake, monkeypatch, filters, named):
    with pytest.raises(ValueError, match="Invalid filters for table 't'") as refused:
        save(lake, filters)
    assert named in str(refused.value)
    # as a release that did not look at it stored it
    with monkeypatch.context() as before:
        before.setattr(row_column_security, "FilterBuilder", lambda *args, **more: None)
        stored = save(lake, filters)
    with pytest.raises(PermissionError, match="row filter of role .* cannot be applied"):
        read(lake, stored)


def test_the_setting_brings_back_what_was_left_out_without_a_word(lake, monkeypatch):
    lenient = dataclasses.replace(real_settings, SUPERTABLE_RBAC_STRICT_FILTERS=False)
    monkeypatch.setattr(filter_builder, "settings", lenient)
    said = []
    monkeypatch.setattr(filter_builder.logger, "warning", said.append)
    role = save(lake, NOT_UNDERSTOOD["a second comparison in one object"][0])
    assert read(lake, role) == [1, 2, 3, 4]
    assert "'n'" in said[-1] and "SUPERTABLE_RBAC_STRICT_FILTERS" in said[-1]
    for filters, _ in NEVER_WORKED.values():
        with pytest.raises(ValueError):
            save(lake, filters)


@pytest.mark.parametrize("filters, shown", [
    ({"name": is_("NOT LIKE", "x\\_%", escape="\\")}, [2, 3, 4]),
    ({"name": is_("LIKE", "x!_%", escape="!")}, [1]),
    ({"name": is_("NOT ILIKE", "X\\_%", escape="\\")}, [2, 3, 4]),
    ({"n": {"range": [is_(">=", 2), is_("<=", 3)]}}, [2, 3]),
    ({"name": {"operation": "IS NOT", "type": "null", "value": None}}, [1, 2, 3, 4]),
    ({"n": {"operation": "=", "type": "reference", "value": "tenant"}}, [1]),
    ({"OR": [{"n": is_("=", 1)}, {"n": is_("=", 200)}]}, [1, 4]),
    ({"name": is_("!=", "7" * 45)}, [1, 2, 3, 4]),          # an identifier of many digits
])
def test_what_is_understood_is_applied_as_a_whole(lake, filters, shown):
    assert read(lake, save(lake, filters)) == shown
