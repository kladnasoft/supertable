"""An update of a role changes what it names, and brings nothing back.

``update_role`` read the whole role, and wrote its type and its table grants
back with every update, also when the caller had named neither.  An
administrator who renamed a role at the moment another one took its grants
away wrote the grants back: both calls returned as if done, and the role read
the tables again.
"""
from __future__ import annotations

import threading

import pytest
from fakeredis import FakeRedis

from supertable import redis_catalog
from supertable import redis_keys as RK
from supertable.rbac import role_manager as role_manager_module
from supertable.rbac.role_manager import RoleManager
from supertable.redis_catalog import RedisCatalog

ORG = "test_org"
SUP = "test_super"
ALL = {"columns": ["*"], "filters": ["*"]}


@pytest.fixture()
def catalog():
    client = FakeRedis(decode_responses=True)
    connector = type("Connector", (), {"__init__": lambda self, options=None: setattr(self, "r", client)})
    with pytest.MonkeyPatch.context() as patch:
        patch.setattr("supertable.redis_catalog.RedisConnector", connector)
        yield RedisCatalog()


def _manager(catalog) -> RoleManager:
    return RoleManager(super_name=SUP, organization=ORG, redis_catalog=catalog, actor_role_name="superadmin")


@pytest.fixture()
def manager(catalog):
    return _manager(catalog)


@pytest.fixture()
def analyst(manager):
    return manager.create_role({"role": "reader", "role_name": "analyst", "tables": {"payroll": ALL}})


def _just_before_the_write(manager, monkeypatch, act, times=1):
    """Run *act* between the read an update makes and its write."""
    write, left = manager._catalog.rbac_update_role, [times]

    def after_the_other(*args, **kwargs):
        if left[0]:
            left[0] -= 1
            monkeypatch.setattr(manager._catalog, "rbac_update_role", write)
            act()
            monkeypatch.setattr(manager._catalog, "rbac_update_role", after_the_other)
        return write(*args, **kwargs)

    monkeypatch.setattr(manager._catalog, "rbac_update_role", after_the_other)


def test_a_rename_does_not_bring_back_grants_revoked_meanwhile(manager, analyst, monkeypatch):
    _just_before_the_write(manager, monkeypatch, lambda: manager.update_role(analyst, {"tables": {}}))

    manager.update_role(analyst, {"role_name": "analyst_eu"})

    role = manager.get_role(analyst)
    assert role["tables"] == {}                              # was {"payroll": ...}
    assert role["role_name"] == "analyst_eu"


def test_a_change_of_type_does_not_bring_them_back_either(manager, analyst, monkeypatch):
    _just_before_the_write(manager, monkeypatch, lambda: manager.update_role(analyst, {"tables": {}}))

    returned = manager.update_role(analyst, {"role": "writer"})

    role = manager.get_role(analyst)
    assert (role["tables"], role["role"]) == ({}, "writer")
    # The hash is the one of what is stored, which is what the update returns.
    assert role["content_hash"] == returned == manager.update_role(analyst, {"role": "writer", "tables": {}})
    assert analyst in manager._catalog.rbac_get_role_ids_by_type(ORG, SUP, "writer")


def test_new_grants_do_not_bring_back_a_type_taken_away_meanwhile(manager, monkeypatch):
    role_id = manager.create_role({"role": "writer", "role_name": "loader", "tables": {"orders": ALL}})
    _just_before_the_write(manager, monkeypatch, lambda: manager.update_role(role_id, {"role": "reader"}))

    manager.update_role(role_id, {"tables": {"orders": ALL, "customers": ALL}})

    role = manager.get_role(role_id)
    assert role["role"] == "reader"                          # was "writer"
    assert set(role["tables"]) == {"orders", "customers"}


def test_threads_that_rename_and_revoke_at_once_lose_no_revocation(catalog, manager):
    kept = 0
    for turn in range(15):
        role_id = manager.create_role({"role": "reader", "role_name": f"x{turn}", "tables": {"payroll": ALL}})
        start = threading.Barrier(2)

        def update(data):
            own = _manager(catalog)
            start.wait(timeout=30)
            own.update_role(role_id, data)

        threads = [threading.Thread(target=update, args=(data,))
                   for data in ({"role_name": f"y{turn}"}, {"tables": {}})]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(timeout=30)
        role = manager.get_role(role_id)
        assert role["role_name"] == f"y{turn}"
        kept += bool(role["tables"])
    assert kept == 0


def test_two_updates_within_one_millisecond_are_told_apart(manager, analyst, monkeypatch):
    # A direct writer of the catalog that leaves the hash as it was: the time
    # is all that shows its update.
    monkeypatch.setattr("supertable.redis_catalog._now_ms", lambda: 1_700_000_000_000)
    manager.update_role(analyst, {"tables": {"payroll": ALL, "orders": ALL}})
    read = manager.get_role(analyst)

    manager._catalog.rbac_update_role(ORG, SUP, analyst, {"tables": {}})

    with pytest.raises(redis_catalog.RoleChangedError, match="changed by somebody else"):
        manager._catalog.rbac_update_role(ORG, SUP, analyst, {"tables": read["tables"]}, built_from=read)
    assert manager.get_role(analyst)["tables"] == {}


def test_an_update_that_never_gets_its_turn_says_so_and_writes_nothing(manager, analyst, monkeypatch):
    def another_update():
        manager._catalog.rbac_update_role(ORG, SUP, analyst, {"description": "touched"})

    _just_before_the_write(manager, monkeypatch, another_update, times=1000)

    with pytest.raises(ValueError, match="Nothing was written; read the role and update it again"):
        manager.update_role(analyst, {"tables": {}})
    assert manager.get_role(analyst)["tables"] == {"payroll": ALL}


@pytest.mark.parametrize("tables", [
    {"*": ALL, "hr_*": {"access": "deny"}},                  # a key no table can have
    {"payroll": {"columns": ["id"], "filters": ["*"], "note": "from the console"}},
])
def test_a_role_of_an_older_release_is_renamed_as_it_is(manager, tables):
    manager._catalog.rbac_create_role(ORG, SUP, "old", {
        "role": "reader", "role_id": "old", "role_name": "old", "tables": tables, "content_hash": "h",
    })

    assert manager.update_role("old", {"role_name": "older"}) == "h"

    role = manager.get_role("old")
    assert (role["role_name"], role["tables"], role["content_hash"]) == ("older", tables, "h")
    assert manager.get_role_by_name("older")["role_id"] == "old" and manager.get_role_by_name("old") == {}


def test_an_entry_for_a_table_that_is_not_there_is_reported(manager, monkeypatch):
    said = []
    monkeypatch.setattr(role_manager_module.logger, "warning", said.append)
    manager._catalog.r.set(RK.meta_leaf(ORG, SUP, "hr_salaries"), "{}")

    manager.create_role({"role": "reader", "role_name": "clerk", "tables": {
        "*": ALL, "hr_salaries": {"access": "deny"}, "hr-salaries": {"access": "deny"}}})
    assert len(said) == 1 and "'hr-salaries'" in said[0] and "'hr_salaries'" not in said[0]

    # Without a "*" entry the table is refused to the role, whatever its name.
    manager.create_role({"role": "reader", "role_name": "clerk2", "tables": {"hr-salaries": {"columns": ["id"]}}})
    assert len(said) == 1
