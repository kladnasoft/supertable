"""A listing that Redis did not finish is not a short list.

A connection that dropped between two SCAN pages, or at a batch of values,
ended the table listing as if there were no more tables: a backup of 12 tables
reported success with 6.  ``list_tables`` and ``list_supers`` answered that
there were none at all.

One dropped connection is made up for now, by listing from the start again; a
listing that still cannot be finished raises.
"""
from __future__ import annotations

from types import SimpleNamespace

import fakeredis
import pytest
import redis

from supertable import meta_reader, redis_catalog
from supertable import redis_keys as RK
from supertable.rbac.role_manager import RoleManager
from supertable.redis_catalog import RedisCatalog

ORG, LAKE, TABLES = "acme", "lake", [f"t{number}" for number in range(12)]


@pytest.fixture
def server(monkeypatch):
    """A lake of 12 tables in a Redis that fails the calls it is told to, two keys to a page."""
    client = fakeredis.FakeRedis(decode_responses=True)
    monkeypatch.setattr(redis_catalog, "RedisConnector", lambda options=None: SimpleNamespace(r=client))
    catalog = RedisCatalog()
    catalog.ensure_root(ORG, LAKE)
    RoleManager(super_name=LAKE, organization=ORG)
    for table in TABLES:
        catalog.set_leaf_payload_cas(ORG, LAKE, table, {"schema": [{"name": table, "type": "BIGINT"}],
                                                        "resources": []}, f"{table}.json")
        catalog.ensure_root(ORG, f"clone-{table}")
        catalog.update_root_flags(ORG, f"clone-{table}", {"read_only": True, "cloned_from": LAKE})
        catalog.r.set(RK.pipe_doc(ORG, LAKE, "stage", table), "{}")
    state = SimpleNamespace(catalog=catalog, client=client, fail={}, cursors=[])
    keys = sorted(client.keys("*"))
    real_get, real_mget, real_pipeline = client.get, client.mget, client.pipeline

    def broken(what):
        errors = state.fail.get(what)
        error = errors.pop(0) if errors else None
        if error is not None:
            raise error

    def scan(cursor=0, match=None, count=None):
        state.cursors.append(cursor)
        broken("scan")
        matching = {key for key in client.keys(match)}
        page = [key for key in keys[cursor:cursor + 9] if key in matching]
        return (cursor + 9 if cursor + 9 < len(keys) else 0), page

    def pipeline(*args, **kwargs):
        pipe = real_pipeline(*args, **kwargs)
        real_execute = pipe.execute

        def execute(*a, **k):
            broken("batch")
            return real_execute(*a, **k)

        pipe.execute = execute
        return pipe

    client.scan, client.pipeline = scan, pipeline
    client.get = lambda key: (broken("get"), real_get(key))[1]
    client.mget = lambda *a: (broken("mget"), real_mget(*a))[1]
    return state


def _reader():
    reader = meta_reader.MetaReader.__new__(meta_reader.MetaReader)
    reader.super_table = SimpleNamespace(organization=ORG, super_name=LAKE)
    reader.catalog = RedisCatalog()
    return reader


LISTINGS = {
    "scan_leaf_keys": (lambda c: [key.rsplit(":", 1)[-1] for key in c.scan_leaf_keys(ORG, LAKE, count=2)], TABLES),
    "scan_leaf_items": (lambda c: [item["simple"] for item in c.scan_leaf_items(ORG, LAKE, count=2)], TABLES),
    "find_readonly_clones": (lambda c: c.find_readonly_clones(ORG, LAKE), [f"clone-{t}" for t in TABLES]),
    "list_pipes": (lambda c: c.list_pipes(ORG, LAKE, "stage"), TABLES),
    "list_tables": (lambda c: meta_reader.list_tables(ORG, LAKE, "superadmin"), TABLES),
    "MetaReader": (lambda c: _reader()._get_all_tables(), TABLES),
}
LISTED = pytest.mark.parametrize("listing, whole", LISTINGS.values(), ids=LISTINGS)
DROPPED = [redis.ConnectionError("dropped"), redis.TimeoutError("no answer")]


@LISTED
@pytest.mark.parametrize("dropped", DROPPED, ids=["dropped", "timed out"])
@pytest.mark.parametrize("page", [0, 1, 3])
def test_one_lost_page_is_made_up_for_from_the_start(server, listing, whole, dropped, page):
    server.fail["scan"] = [None] * page + [dropped]
    assert sorted(listing(server.catalog)) == sorted(whole)
    # The cursor of the lost page means nothing to the server that answers next.
    assert server.cursors[page + 1] == 0


@LISTED
@pytest.mark.parametrize("errors", [
    [DROPPED[0], None, DROPPED[1]],
    [redis.ResponseError("NOPERM this user has no permissions to run the 'scan' command")],
], ids=["dropped twice", "refused"])
def test_a_listing_that_cannot_be_finished_raises(server, listing, whole, errors):
    server.fail["scan"] = [None, *errors]
    with pytest.raises(type(errors[-1])):
        listing(server.catalog)


def test_a_lost_batch_of_leaves_is_read_again_and_then_raises(server):
    server.fail["batch"] = [None, DROPPED[0]]
    items = list(server.catalog.scan_leaf_items(ORG, LAKE, count=2))
    assert sorted(item["simple"] for item in items) == sorted(TABLES)
    server.fail["batch"] = [None, DROPPED[0], DROPPED[1]]
    with pytest.raises(redis.TimeoutError):
        list(server.catalog.scan_leaf_items(ORG, LAKE, count=2))


def test_a_clone_whose_root_cannot_be_read_is_not_left_out(server):
    server.fail["get"] = [None, DROPPED[0]]
    with pytest.raises(redis.ConnectionError):
        server.catalog.find_readonly_clones(ORG, LAKE)


def test_no_lakes_is_not_the_answer_to_an_error(server):
    assert LAKE in meta_reader.list_supers(ORG, "superadmin")
    server.fail["scan"] = [*DROPPED]
    with pytest.raises(redis.TimeoutError):
        meta_reader.list_supers(ORG, "superadmin")


def test_a_lakes_schema_does_not_come_out_empty(server, monkeypatch):
    whole = sorted(TABLES)
    monkeypatch.setattr(meta_reader, "SimpleTable", lambda _lake, table, create_if_missing: SimpleNamespace(
        get_simple_table_snapshot=lambda: (server.catalog.get_leaf(ORG, LAKE, table)["payload"], "")))
    assert sorted(_reader().get_table_schema(LAKE, "superadmin")[0]) == whole
    server.fail["mget"] = [DROPPED[0]]
    assert sorted(_reader().get_table_schema(LAKE, "superadmin")[0]) == whole
