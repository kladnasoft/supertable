"""A user without roles has an empty list of them, in Redis too.

Redis's cjson writes an empty Lua table as the object ``{}``.  Taking a user's
last role away, or deleting the only role somebody had, stored that as the
user's role list.  A host that reads the user documents itself refuses it, and
with it the user pages of the whole lake.

The two scripts store ``[]`` now, readers of the library give ``[]`` for what an
older release left, and constructing a ``UserManager`` mends it in Redis.
"""
from __future__ import annotations

import logging
from types import SimpleNamespace

import fakeredis
import pytest
import redis
from fakeredis.commands_mixins import scripting_mixin

from supertable import redis_catalog
from supertable import redis_keys as RK
from supertable.rbac import user_manager
from supertable.rbac.role_manager import RoleManager
from supertable.rbac.user_manager import UserManager
from supertable.redis_catalog import RedisCatalog

ORG, LAKE = "acme", "lake"


@pytest.fixture
def lake(monkeypatch):
    # fakeredis's stand-in for cjson writes an empty table as "[]"; Redis's as "{}".
    encode = scripting_mixin._lua_cjson_encode
    monkeypatch.setattr(scripting_mixin, "_lua_cjson_encode",
                        lambda *args: b"{}" if encode(*args) == b"[]" else encode(*args))
    client = fakeredis.FakeRedis(decode_responses=True)
    monkeypatch.setattr(redis_catalog, "RedisConnector", lambda options=None: SimpleNamespace(r=client))
    RedisCatalog().ensure_root(ORG, LAKE)
    roles = RoleManager(super_name=LAKE, organization=ORG, actor_role_name="superadmin")
    users = UserManager(super_name=LAKE, organization=ORG, actor_role_name="superadmin")
    reader, writer = (roles.create_role({"role": kind, "role_name": kind, "tables": {"*": {}}})
                      for kind in ("reader", "writer"))
    one, two = (users.create_user({"username": name, "roles": given})
                for name, given in (("bob", [reader]), ("eve", [reader, writer])))
    return SimpleNamespace(client=client, roles=roles, users=users, reader=reader, writer=writer, one=one, two=two,
                           stored=lambda user: client.hget(RK.rbac_user_doc(ORG, LAKE, user), "roles"),
                           version=lambda: int(client.hget(RK.rbac_user_meta(ORG, LAKE), "version")))


def test_the_last_role_taken_away_leaves_an_empty_list(lake):
    assert lake.users.remove_role(lake.one, lake.reader)
    assert lake.stored(lake.one) == "[]"
    assert lake.users.get_user(lake.one)["roles"] == []
    assert lake.users.add_role(lake.one, lake.writer)
    assert lake.users.get_user(lake.one)["roles"] == [lake.writer]


def test_the_only_role_deleted_leaves_an_empty_list(lake):
    assert lake.roles.delete_role(lake.reader)
    assert lake.stored(lake.one) == "[]"
    assert lake.users.get_user(lake.two)["roles"] == [lake.writer]
    assert all(isinstance(user["roles"], list) for user in lake.users.list_users())


@pytest.fixture
def damaged(lake):
    """The lake as an older release left it."""
    lake.client.hset(RK.rbac_user_doc(ORG, LAKE, lake.one), "roles", "{}")
    return lake


def test_the_readers_give_a_list_for_what_an_older_release_stored(damaged):
    catalog = RedisCatalog()
    assert catalog.get_user_details(ORG, LAKE, damaged.one)["roles"] == []
    assert {user["username"]: user["roles"] for user in catalog.get_users(ORG, LAKE)}["bob"] == []


def test_constructing_a_user_manager_mends_what_is_stored(damaged):
    others, version = damaged.stored(damaged.two), damaged.version()
    UserManager(super_name=LAKE, organization=ORG)
    assert damaged.stored(damaged.one) == "[]"
    assert damaged.stored(damaged.two) == others
    assert damaged.version() == version + 1
    # Nothing is left to mend, and nothing is written.
    UserManager(super_name=LAKE, organization=ORG)
    assert damaged.version() == version + 1
    assert RedisCatalog().rbac_repair_role_lists(ORG, LAKE) == 0


def test_a_redis_that_takes_no_writes_still_lets_users_be_read(damaged, monkeypatch, caplog):
    def refused(self, org, sup):
        raise redis.ReadOnlyError("You can't write against a read only replica.")

    monkeypatch.setattr(RedisCatalog, "rbac_repair_role_lists", refused)
    with caplog.at_level(logging.WARNING, logger=user_manager.logger.name):
        users = UserManager(super_name=LAKE, organization=ORG)
    assert users.get_user(damaged.one)["roles"] == []
    assert "not checked" in caplog.text
