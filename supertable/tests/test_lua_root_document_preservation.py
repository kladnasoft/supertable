"""M3: real Redis root updates preserve all non-version metadata exactly."""

import json
import uuid

import pytest
import redis

from supertable.redis_catalog import RedisCatalog
from supertable import redis_keys as RK


@pytest.fixture
def catalog():
    instance = RedisCatalog()
    yield instance
    instance.r.close()


def _names(prefix):
    return prefix, "lake", "table"


def test_real_redis_preserves_raw_metadata_across_bumps_and_atomic_commits(catalog):
    org, lake, table = _names("m3-" + uuid.uuid4().hex[:10])
    root = RK.meta_root(org, lake)
    leaf = RK.meta_leaf(org, lake, table)
    lock = RK.lock_leaf(org, lake, table)
    raw = (
        '{"version":7,"ts":1,"empty":[],"big":9007199254740993,'
        '"i64":9223372036854775807,"decimal":1.234567890123456789,'
        '"unicode":"árvíz","bool":true,"nothing":null,'
        '"nested":{"version":999,"ts":"nested","duplicate":1,"duplicate":2},'
        '"text":"version=4, ts=8, \\"version\\": 5",'
        '"flags":{"replica_tables":[],"custom":true}}'
    )
    catalog.r.set(root, raw)
    try:
        assert catalog.bump_root(org, lake, now_ms=1000) == 8
        first = catalog.r.get(root)
        assert '"empty":[]' in first
        assert '"big":9007199254740993' in first
        assert '"i64":9223372036854775807' in first
        assert '"decimal":1.234567890123456789' in first
        assert '"nested":{"version":999,"ts":"nested","duplicate":1,"duplicate":2}' in first
        assert '"text":"version=4, ts=8, \\"version\\": 5"' in first
        assert json.loads(first)["unicode"] == "árvíz"

        catalog.r.set(lock, "token")
        assert catalog.commit_leaf_and_bump_root(
            org, lake, table, {"resources": []}, "m3-snapshot.json",
            now_ms=2000, lock_token="token",
        ) == (0, 9)
        second = catalog.r.get(root)
        assert json.loads(second)["version"] == 9
        assert json.loads(second)["ts"] == 2000
        for fragment in (
            '"empty":[]', '"big":9007199254740993', '"i64":9223372036854775807',
            '"decimal":1.234567890123456789',
            '"nested":{"version":999,"ts":"nested","duplicate":1,"duplicate":2}',
            '"text":"version=4, ts=8, \\"version\\": 5"',
            '"flags":{"replica_tables":[],"custom":true}',
        ):
            assert fragment in second

        assert catalog.commit_leaf_and_bump_root(
            org, lake, table, None, "m3-path-only.json", path_only=True,
            now_ms=3000, lock_token="token", expected_version=0,
        ) == (1, 10)
        third = json.loads(catalog.r.get(root))
        assert third["version"] == 10 and third["big"] == 9007199254740993
        assert third["empty"] == [] and third["i64"] == 9223372036854775807
    finally:
        catalog.r.delete(root, leaf, lock)


@pytest.mark.parametrize("raw", [
    "[]", "{}", '{"ts":1}', '{"version":"7"}', '{"version":1.5}',
    '{"version":1,"version":2}', "not json", '{"version":1,}',
    '{"version":9007199254740992}',
])
def test_invalid_or_unsafe_top_level_version_fails_without_mutation(catalog, raw):
    org, lake, _table = _names("m3-bad-" + uuid.uuid4().hex[:10])
    root = RK.meta_root(org, lake)
    catalog.r.set(root, raw)
    try:
        with pytest.raises(redis.ResponseError):
            catalog.bump_root(org, lake, now_ms=1000)
        assert catalog.r.get(root) == raw
    finally:
        catalog.r.delete(root)
