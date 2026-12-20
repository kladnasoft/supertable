"""M7: table deletion removes every table-owned catalog marker on real Redis."""

import uuid

import pytest

from supertable.redis_catalog import RedisCatalog
from supertable import redis_keys as RK


@pytest.fixture
def catalog():
    instance = RedisCatalog()
    yield instance
    instance.r.close()


def _seed(catalog, org, lake, table):
    catalog.r.set(RK.schema(org, lake, table), '{"id":"Int64"}')
    catalog.r.sadd(RK.meta_table_names(org, lake), table)
    catalog.r.set(RK.meta_leaf(org, lake, table), '{"version":1,"path":"snapshot.json"}')
    catalog.r.set(RK.meta_operation_generation(org, lake, table), "generation")
    catalog.r.zadd(RK.meta_parquet_generation_index(org, lake, table), {
        RK.meta_parquet_manifest(org, lake, table) + ":generation:1": 1,
    })


def _assert_gone(catalog, org, lake, table, sibling):
    assert catalog.r.exists(RK.schema(org, lake, table)) == 0
    assert catalog.r.exists(RK.meta_leaf(org, lake, table)) == 0
    assert catalog.r.exists(RK.meta_operation_generation(org, lake, table)) == 0
    assert catalog.r.exists(RK.meta_parquet_generation_index(org, lake, table)) == 0
    assert catalog.r.sismember(RK.meta_table_names(org, lake), table) == 0
    assert catalog.r.sismember(RK.meta_table_names(org, lake), sibling) == 1
    assert catalog.r.get(RK.schema(org, lake, sibling)) == '{"id":"Int64"}'


def test_owned_drop_and_unowned_retry_remove_schema_and_name(catalog):
    org, lake, table, sibling = "m7-" + uuid.uuid4().hex[:10], "lake", "events", "orders"
    try:
        _seed(catalog, org, lake, table)
        _seed(catalog, org, lake, sibling)
        token = catalog.acquire_simple_lock(org, lake, table, for_write=True, timeout_s=1)
        assert token
        catalog.begin_table_deletion(org, lake, table, token)

        assert catalog.delete_simple_table(org, lake, table, lock_token=token) is True
        _assert_gone(catalog, org, lake, table, sibling)
        catalog.release_simple_lock(org, lake, table, token)

        # A retry after the first attempt's lock is gone is deliberately idempotent.
        assert catalog.delete_simple_table(org, lake, table) is True
        _assert_gone(catalog, org, lake, table, sibling)
    finally:
        keys = catalog.r.keys(f"*{org}*")
        if keys:
            catalog.r.delete(*keys)


def test_unowned_drop_is_idempotent_and_does_not_touch_siblings(catalog):
    org, lake, table, sibling = "m7-open-" + uuid.uuid4().hex[:10], "lake", "events", "orders"
    try:
        _seed(catalog, org, lake, table)
        _seed(catalog, org, lake, sibling)
        assert catalog.delete_simple_table(org, lake, table) is True
        assert catalog.delete_simple_table(org, lake, table) is True
        _assert_gone(catalog, org, lake, table, sibling)
    finally:
        keys = catalog.r.keys(f"*{org}*")
        if keys:
            catalog.r.delete(*keys)
