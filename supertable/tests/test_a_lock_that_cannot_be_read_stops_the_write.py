"""A lake's read-only flag that Redis does not hand out is not "not read-only".

The guard returned when reading the lake's root failed, on the reasoning that
the role lookup after it needs Redis too.  A connection that was dropped for
the two reads of the root and back for the role let a write, a drop and a
change of roles into a locked lake.
"""
from __future__ import annotations

from types import SimpleNamespace

import fakeredis
import pytest
import redis

from supertable import redis_catalog
from supertable.rbac import access_control
from supertable.rbac.role_manager import RoleManager
from supertable.redis_catalog import RedisCatalog

ORG, LAKE = "acme", "lake"

CHECKS = {
    "write": lambda: access_control.check_write_access(LAKE, ORG, "superadmin", "orders"),
    "control": lambda: access_control.check_control_access(LAKE, ORG, "superadmin", "orders"),
    "roles": lambda: access_control.check_rbac_access(LAKE, ORG, "superadmin"),
}


@pytest.fixture
def server(monkeypatch):
    """A locked lake whose Redis refuses what names its root with ``failure``, ``times`` times."""
    client = fakeredis.FakeRedis(decode_responses=True)
    state = SimpleNamespace(failure=None, times=0)
    real = client.execute_command

    def execute(*args, **options):
        if state.times and any(str(arg).endswith(f"{LAKE}:meta:root") for arg in args):
            state.times -= 1
            raise state.failure
        return real(*args, **options)

    monkeypatch.setattr(redis_catalog, "RedisConnector", lambda options=None: SimpleNamespace(r=client))
    catalog = RedisCatalog()
    catalog.ensure_root(ORG, LAKE)
    RoleManager(super_name=LAKE, organization=ORG)
    catalog.update_root_flags(ORG, LAKE, {"read_only": True})
    client.execute_command = execute
    return state


@pytest.mark.parametrize("check", CHECKS.values(), ids=CHECKS)
@pytest.mark.parametrize("kind", [redis.ConnectionError, redis.TimeoutError])
def test_an_outage_that_ends_before_the_role_is_read_does_not_open_the_lake(server, check, kind):
    server.failure = kind("dropped")
    for times in (1, 2, 3):
        server.times = times
        with pytest.raises((PermissionError, kind), match="is locked|whether this SuperTable is read-only"):
            check()
    server.times = 0
    with pytest.raises(PermissionError, match="is locked"):
        check()


@pytest.mark.parametrize("check", CHECKS.values(), ids=CHECKS)
@pytest.mark.parametrize("refusal", [
    redis.exceptions.NoPermissionError("No permissions to access a key"),
    redis.ResponseError("WRONGTYPE Operation against a key holding the wrong kind of value"),
], ids=["missing rights", "another type of key"])
def test_a_root_redis_will_not_hand_out_is_a_refusal(server, check, refusal):
    server.failure, server.times = refusal, 10
    with pytest.raises(PermissionError, match="Cannot verify whether this SuperTable is read-only"):
        check()


def test_another_failure_of_redis_is_a_redis_error(server):
    server.failure, server.times = redis.ResponseError("MASTERDOWN Link with MASTER is down"), 10
    with pytest.raises(redis.RedisError, match="Retry the request") as raised:
        CHECKS["write"]()
    assert not isinstance(raised.value, (redis.ConnectionError, redis.TimeoutError))
    assert raised.value.__cause__ is server.failure
