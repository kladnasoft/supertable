from __future__ import annotations

import os
import threading
import uuid
from concurrent.futures import ThreadPoolExecutor

import pytest
import redis
from fakeredis import FakeRedis

from supertable import redis_keys as RK
from supertable.redis_catalog import RedisCatalog
from supertable.rbac.role_manager import RoleManager
from supertable.rbac.user_manager import UserManager


ORG = "atomic_org"
SUP = "atomic_lake"


def _catalog(client=None):
    catalog = RedisCatalog.__new__(RedisCatalog)
    catalog.r = client or FakeRedis(decode_responses=True)
    return catalog


def _role_manager(catalog):
    manager = RoleManager.__new__(RoleManager)
    manager.organization = ORG
    manager.super_name = SUP
    manager._catalog = catalog
    return manager


def _user_manager(catalog):
    manager = UserManager.__new__(UserManager)
    manager.organization = ORG
    manager.super_name = SUP
    manager._catalog = catalog
    return manager


def _concurrently(calls):
    barrier = threading.Barrier(len(calls))

    def invoke(call):
        barrier.wait()
        try:
            return call()
        except ValueError as error:
            return error

    with ThreadPoolExecutor(max_workers=len(calls)) as pool:
        return list(pool.map(invoke, calls))


def _role_data(name="shared", role="reader", table="orders"):
    return {
        "role": role,
        "role_name": name,
        "tables": {table: {"columns": ["id"], "filters": ["*"]}},
    }


def _user_data(username="alice"):
    return {
        "username": username,
        "roles": [],
        "created_ms": "1",
        "modified_ms": "1",
    }


def test_role_creation_reserves_a_case_insensitive_name_atomically():
    catalog = _catalog()
    ids = [f"role-{index}" for index in range(12)]

    results = _concurrently([
        lambda role_id=role_id: catalog.rbac_create_role(
            ORG, SUP, role_id, _role_data(name="SharedName")
        )
        for role_id in ids
    ])

    assert sum(not isinstance(result, ValueError) for result in results) == 1
    winner = catalog.rbac_get_role_id_by_name(ORG, SUP, "sharedname")
    assert winner in ids
    assert catalog.r.smembers(RK.rbac_role_index(ORG, SUP)) == {winner}
    assert catalog.r.smembers(RK.rbac_role_type_index(ORG, SUP, "reader")) == {winner}


def test_identical_role_retries_return_the_winning_role():
    catalog = _catalog()
    manager = _role_manager(catalog)

    results = _concurrently([
        lambda: manager._create_role(_role_data()) for _ in range(10)
    ])

    assert not any(isinstance(result, ValueError) for result in results)
    assert len(set(results)) == 1
    assert catalog.rbac_get_role_id_by_name(ORG, SUP, "shared") == results[0]


def test_conflicting_role_retries_do_not_replace_the_winner():
    catalog = _catalog()
    manager = _role_manager(catalog)
    requests = [
        _role_data(role="reader", table="orders"),
        _role_data(role="writer", table="payments"),
    ]

    results = _concurrently([
        lambda request=request: manager._create_role(request) for request in requests
    ])

    assert sum(isinstance(result, ValueError) for result in results) == 1
    winner_id = next(result for result in results if not isinstance(result, ValueError))
    winner = catalog.get_role_details(ORG, SUP, winner_id)
    assert winner_id == catalog.rbac_get_role_id_by_name(ORG, SUP, "shared")
    assert set(winner["tables"]) in ({"orders"}, {"payments"})


def test_role_rename_collision_changes_no_document_index_or_version():
    catalog = _catalog()
    catalog.rbac_create_role(ORG, SUP, "r1", _role_data(name="first"))
    catalog.rbac_create_role(ORG, SUP, "r2", _role_data(name="second"))
    doc_key = RK.rbac_role_doc(ORG, SUP, "r2")
    meta_key = RK.rbac_role_meta(ORG, SUP)
    before_doc = catalog.r.hgetall(doc_key)
    before_version = catalog.r.hget(meta_key, "version")

    with pytest.raises(ValueError, match="already taken"):
        catalog.rbac_update_role(ORG, SUP, "r2", {
            "role_name": "FIRST", "role": "writer",
        })

    assert catalog.r.hgetall(doc_key) == before_doc
    assert catalog.r.hget(meta_key, "version") == before_version
    assert catalog.rbac_get_role_id_by_name(ORG, SUP, "first") == "r1"
    assert catalog.rbac_get_role_id_by_name(ORG, SUP, "second") == "r2"
    assert "r2" in catalog.r.smembers(RK.rbac_role_type_index(ORG, SUP, "reader"))
    assert "r2" not in catalog.r.smembers(RK.rbac_role_type_index(ORG, SUP, "writer"))


def test_role_rename_redis_failure_leaves_old_name_and_document(monkeypatch):
    catalog = _catalog()
    catalog.rbac_create_role(ORG, SUP, "r1", _role_data(name="before"))
    before = catalog.r.hgetall(RK.rbac_role_doc(ORG, SUP, "r1"))

    def unavailable(script):
        return lambda **kwargs: (_ for _ in ()).throw(redis.ConnectionError("offline"))

    monkeypatch.setattr(catalog, "_claim_script", unavailable)
    with pytest.raises(redis.ConnectionError, match="offline"):
        catalog.rbac_update_role(ORG, SUP, "r1", {"role_name": "after"})

    assert catalog.r.hgetall(RK.rbac_role_doc(ORG, SUP, "r1")) == before
    assert catalog.rbac_get_role_id_by_name(ORG, SUP, "before") == "r1"
    assert catalog.rbac_get_role_id_by_name(ORG, SUP, "after") is None


def test_user_creation_is_atomic_and_manager_retries_are_idempotent():
    catalog = _catalog()
    manager = _user_manager(catalog)

    results = _concurrently([
        lambda: manager._create_user({"username": "Alice", "roles": []})
        for _ in range(12)
    ])

    assert not any(isinstance(result, ValueError) for result in results)
    assert len(set(results)) == 1
    assert catalog.rbac_get_user_id_by_username(ORG, SUP, "alice") == results[0]
    assert catalog.r.smembers(RK.rbac_user_index(ORG, SUP)) == {results[0]}


def test_direct_conflicting_user_create_cannot_steal_the_name():
    catalog = _catalog()
    catalog.rbac_create_user(ORG, SUP, "u1", _user_data())

    with pytest.raises(ValueError, match="already taken"):
        catalog.rbac_create_user(ORG, SUP, "u2", _user_data(username="ALICE"))

    assert catalog.rbac_get_user_id_by_username(ORG, SUP, "alice") == "u1"
    assert catalog.get_user_details(ORG, SUP, "u2") is None


def test_user_rename_collision_is_atomic_and_direct_rename_updates_document():
    catalog = _catalog()
    catalog.rbac_create_user(ORG, SUP, "u1", _user_data("first"))
    catalog.rbac_create_user(ORG, SUP, "u2", _user_data("second"))
    before = catalog.r.hgetall(RK.rbac_user_doc(ORG, SUP, "u2"))

    with pytest.raises(ValueError, match="already taken"):
        catalog.rbac_update_user(ORG, SUP, "u2", {
            "username": "FIRST", "display_name": "changed",
        })

    assert catalog.r.hgetall(RK.rbac_user_doc(ORG, SUP, "u2")) == before
    assert catalog.rbac_get_user_id_by_username(ORG, SUP, "first") == "u1"
    assert catalog.rbac_get_user_id_by_username(ORG, SUP, "second") == "u2"

    catalog.rbac_rename_user(ORG, SUP, "u2", "ignored-stale-name", "renamed")
    assert catalog.get_user_details(ORG, SUP, "u2")["username"] == "renamed"
    assert catalog.rbac_get_user_id_by_username(ORG, SUP, "second") is None
    assert catalog.rbac_get_user_id_by_username(ORG, SUP, "renamed") == "u2"


@pytest.mark.parametrize("role_type", ["superadmin", "SuperAdmin", "SUPERADMIN"])
def test_delete_guards_are_final_script_conditions(role_type):
    catalog = _catalog()
    catalog.rbac_create_role(ORG, SUP, "sa", _role_data(name="superadmin", role=role_type))
    catalog.rbac_create_user(ORG, SUP, "su", _user_data("superuser"))

    with pytest.raises(ValueError, match="cannot be deleted"):
        catalog.rbac_delete_role(ORG, SUP, "sa")
    with pytest.raises(ValueError, match="cannot be deleted"):
        catalog.rbac_delete_user(ORG, SUP, "su")

    assert catalog.rbac_role_exists(ORG, SUP, "sa")
    assert catalog.rbac_get_user_id_by_username(ORG, SUP, "superuser") == "su"


def test_real_redis_concurrent_role_and_user_creation():
    host = os.environ.get("SUPERTABLE_TEST_REDIS_HOST")
    if not host:
        pytest.skip("Set SUPERTABLE_TEST_REDIS_HOST for the disposable Redis integration test")
    client = redis.Redis(
        host=host,
        port=int(os.environ.get("SUPERTABLE_TEST_REDIS_PORT", "6379")),
        decode_responses=True,
        socket_timeout=2,
        socket_connect_timeout=2,
    )
    client.ping()
    catalog = _catalog(client)
    org = f"atomic_{uuid.uuid4().hex}"
    sup = "lake"
    try:
        role_ids = [f"r-{index}" for index in range(16)]
        roles = _concurrently([
            lambda role_id=role_id: catalog.rbac_create_role(
                org, sup, role_id, _role_data(name="real_shared")
            )
            for role_id in role_ids
        ])
        users = _concurrently([
            lambda user_id=f"u-{index}": catalog.rbac_create_user(
                org, sup, user_id, _user_data("real_alice")
            )
            for index in range(16)
        ])

        assert sum(not isinstance(result, ValueError) for result in roles) == 1
        assert sum(not isinstance(result, ValueError) for result in users) == 1
        assert catalog.rbac_get_role_id_by_name(org, sup, "real_shared") in role_ids
        assert catalog.rbac_get_user_id_by_username(org, sup, "real_alice").startswith("u-")
    finally:
        client.close()
