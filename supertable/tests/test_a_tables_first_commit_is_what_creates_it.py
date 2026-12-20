"""
A table comes into being with its first commit.

A first write used to create its table before it wrote anything: an entry of
version 0 naming an empty snapshot (``RedisCatalog.create_leaf_if_absent``),
which its commit then replaced.  A write that failed in between left that
entry wherever it could not take it back (the process had died, Redis had
stopped answering): an empty table under a name that was unknown before a
write that had raised.

``commit_leaf_and_bump_root(over_nothing=True)`` publishes the first snapshot
of a table that does not exist, and that publication is what creates the
table.  The comparison here is with the two calls it stands for, which are
still there: for every state the root can be in, the one call must leave in
Redis, byte for byte, what creating the table and then committing to it left,
and return the versions that commit returned.  Then what it must not do:
publish over an entry that is there, or without the lock.

``tests/characterization/test_a_failed_first_write_leaves_no_table_end_to_end.py``
and ``test_a_commit_is_in_or_it_is_not_end_to_end.py`` run the real writer.
"""
from __future__ import annotations

import json

import pytest

from supertable import redis_keys as RK
from supertable.errors import LockLostError, SnapshotSupersededError
from supertable.redis_catalog import RedisCatalog, _as_a_tables_first_commit
from supertable.tests.test_a_commit_checks_the_lock_and_bumps_the_root_in_one_script import (  # noqa: F401
    COMMIT_KEYS, LAKE, LEAF, LEAVES, LOCK, NOW, ORG, PATH, ROOT, ROOTS, SNAPSHOT, TABLE, TOKEN,
    _one_call, _run, side, twin,
)

EMPTY = {"simple_name": TABLE, "snapshot_version": 0, "schema": [], "resources": [],
         "tombstone": None, "tombstone_rows": 0, "stats_file": None, "stats_rows": 0}
CREATED_WITH = "acme/sales/tables/orders/snapshots/first_tables.json"
FIRST = dict(SNAPSHOT, snapshot_version=1, previous_snapshot=None)
FIRST_KEYS = COMMIT_KEYS + (RK.unpublished_first_write(ORG, LEAF, TOKEN),)
ENTRIES = sorted(set(LEAVES) - {"no leaf", "an empty value"})


def _created_and_then_committed_to(catalog: RedisCatalog, payload, **options):
    """The table's first commit as it was made: over the entry of an empty
    table, stored a moment before."""
    assert catalog.create_leaf_if_absent(ORG, LAKE, TABLE, EMPTY, CREATED_WITH, now_ms=NOW - 5) is True
    return _one_call(catalog, payload, expected_version=0, **options)


# ---------------------------------------------------------------------------
# The entry and the root are the ones the two calls left
# ---------------------------------------------------------------------------

@pytest.mark.parametrize("root", sorted(ROOTS))
def test_it_leaves_what_creating_the_table_and_committing_to_it_left(twin, root):
    was_side, now_side = twin
    for one in twin:
        one.put(None, ROOTS[root])

    before = now_side.state()
    was = _run(_created_and_then_committed_to, was_side.catalog, FIRST)
    now = _run(_one_call, now_side.catalog, FIRST, over_nothing=True)

    assert now == was
    valid_root = root in {
        "no root", "a root", "a root as the script writes it", "a root with flags",
        "a root at version 0", "an empty value",
    }
    if valid_root:
        assert now[0] == "returned" and now[1][0] == 1, "the version a table's first commit has always had"
        assert now_side.state() == was_side.state(), "byte for byte"
        assert now_side.trips == [("EVALSHA", FIRST_KEYS)], "one round trip"
    else:
        assert now[:2] == was[:2] == ("raised", "ResponseError")
        assert now_side.state() == before, "invalid root: no table or root mutation"


@pytest.mark.parametrize("root", ["no root", "a root", "a root with flags"])
def test_without_payload_too(twin, root):
    """A snapshot the entry cannot hold, published as an entry that names
    its file."""
    was_side, now_side = twin
    for one in twin:
        one.put(None, ROOTS[root])

    was = _run(_created_and_then_committed_to, was_side.catalog, FIRST, path_only=True)
    now = _run(_one_call, now_side.catalog, FIRST, over_nothing=True, path_only=True)

    assert now == was and now[1][0] == 1
    assert now_side.state() == was_side.state(), "byte for byte"
    assert "payload" not in json.loads(now_side.state()[LEAF])


def test_the_table_is_then_committed_to_as_any_other(side):
    side.put(None, ROOTS["a root"])
    _one_call(side.catalog, FIRST, over_nothing=True)

    second = _one_call(side.catalog, dict(SNAPSHOT, snapshot_version=2), "second.json", expected_version=1)

    assert second == (2, 5)
    assert json.loads(side.client.get(LEAF))["path"] == "second.json"


def test_an_empty_value_is_no_entry(side):
    """As to the script that creates a table, and to a reader: ``get_leaf``
    answers ``None`` for it."""
    side.put(LEAVES["an empty value"], ROOTS["a root"])

    assert _one_call(side.catalog, FIRST, over_nothing=True) == (1, 4)

    assert json.loads(side.client.get(LEAF))["path"] == PATH


def test_the_version_a_caller_names_is_not_looked_at(side):
    """There is no entry whose version it could be."""
    side.put(None, ROOTS["a root"])

    assert _one_call(side.catalog, FIRST, over_nothing=True, expected_version=41) == (1, 4)


# ---------------------------------------------------------------------------
# Over an entry that is there, nothing
# ---------------------------------------------------------------------------

@pytest.mark.parametrize("path_only", [False, True], ids=["with payload", "without payload"])
@pytest.mark.parametrize("leaf", ENTRIES)
def test_over_an_entry_that_is_there_it_writes_nothing(side, leaf, path_only):
    """Whatever the entry holds: another writer's commit, the empty table an
    earlier release created, something that is not JSON."""
    side.put(LEAVES[leaf], ROOTS["a root with flags"])
    before = side.state()

    with pytest.raises(SnapshotSupersededError) as refused:
        _one_call(side.catalog, FIRST, over_nothing=True, path_only=path_only)

    assert side.state() == before, "neither the entry nor the root"
    assert refused.value.built_from_no_table is True
    assert "built from no table, found an entry of version" in str(refused.value)
    assert side.trips == [("EVALSHA", FIRST_KEYS)]


def test_the_empty_table_of_an_earlier_release_is_such_an_entry(side):
    """Left by a first write that failed where it could not be taken back.
    It is a table: the writer opens it and commits to it, and a first commit
    that meets it has lost a race."""
    side.put(None, ROOTS["a root"])
    side.catalog.create_leaf_if_absent(ORG, LAKE, TABLE, EMPTY, CREATED_WITH, now_ms=NOW - 5)
    before = side.state()

    with pytest.raises(SnapshotSupersededError) as refused:
        _one_call(side.catalog, FIRST, over_nothing=True)

    assert refused.value.found_version == 0 and side.state() == before
    assert _one_call(side.catalog, FIRST, expected_version=0) == (1, 4)


def test_the_same_commit_sent_twice_is_refused_the_second_time(side):
    """Its answer did not arrive and it is sent again: the first one stands,
    and the entry names this snapshot, which is how the writer tells."""
    side.put(None, ROOTS["a root"])
    assert _one_call(side.catalog, FIRST, over_nothing=True) == (1, 4)
    after_the_first = side.state()

    with pytest.raises(SnapshotSupersededError) as refused:
        _one_call(side.catalog, FIRST, over_nothing=True)

    assert refused.value.found_version == 1
    assert side.state() == after_the_first
    assert json.loads(side.client.get(LEAF))["path"] == PATH


def test_the_refusal_survives_being_passed_between_processes(side):
    import pickle
    side.put(LEAVES["a leaf this release wrote"], ROOTS["a root"])
    with pytest.raises(SnapshotSupersededError) as refused:
        _one_call(side.catalog, FIRST, over_nothing=True)

    again = pickle.loads(pickle.dumps(refused.value))

    assert str(again) == str(refused.value) and again.built_from_no_table is True
    assert (again.expected_version, again.found_version) == (None, 41)


# ---------------------------------------------------------------------------
# The lock
# ---------------------------------------------------------------------------

@pytest.mark.parametrize("held_by", ["nobody", "another writer"])
@pytest.mark.parametrize("leaf", ["no leaf", "a leaf this release wrote"])
def test_a_token_that_does_not_hold_the_lock_creates_nothing(side, leaf, held_by):
    """The lock is asked before the entry is: a writer that has lost it is
    told so, whether or not a table has appeared."""
    side.put(LEAVES[leaf], ROOTS["a root"], lock=None if held_by == "nobody" else "f" * 32)
    before = side.state()

    with pytest.raises(LockLostError) as refused:
        _one_call(side.catalog, FIRST, over_nothing=True)

    assert type(refused.value) is LockLostError
    assert side.state() == before


def test_without_a_token_only_the_entry_is_asked(side):
    side.put(None, ROOTS["a root"], lock="f" * 32)

    assert _one_call(side.catalog, FIRST, token=None, over_nothing=True) == (1, 4)


# ---------------------------------------------------------------------------
# The script
# ---------------------------------------------------------------------------

def test_the_first_entry_is_stored_by_the_lines_that_store_every_entry():
    """With the version given, where they count it from the entry that is
    there: not a second way of writing an entry."""
    with_payload, without = RedisCatalog._LUA_LEAF_PAYLOAD_DOCUMENT, RedisCatalog._LUA_LEAF_PATH_DOCUMENT
    counted, given = "local new_version = old_version + 1", "local new_version = 1"
    script = RedisCatalog._LUA_LEAF_COMMIT_FENCED

    first = _as_a_tables_first_commit(with_payload, RedisCatalog._LUA_LEAF_OLD_VERSION)
    first_path = _as_a_tables_first_commit(without)

    assert first == with_payload.replace(RedisCatalog._LUA_LEAF_OLD_VERSION + counted, given)
    assert first_path == without.replace(counted, given)
    assert first in script and first_path in script
    assert "old_version" not in first, "it reads no entry: there is none"
    # and the commit of every other snapshot is made of the scripts as they are
    assert with_payload in script and without in script


def test_a_leaf_script_that_counts_its_version_elsewhere_is_not_taken():
    with pytest.raises(AssertionError):
        _as_a_tables_first_commit("local key = KEYS[1]\nredis.call('SET', key, ARGV[1])\nreturn 0\n")
    with pytest.raises(AssertionError):
        _as_a_tables_first_commit("local new_version = old_version + 1\n", "lines that are not there\n")
