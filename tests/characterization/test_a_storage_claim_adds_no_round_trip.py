"""The storage claims of mirror steps, compactions and drops, in the round trips those make anyway.

A claim and its release used to be two scripts of their own, sent as text: two round trips more on every
mirrored write and on every compaction, with a mirror or without one, and three more on a table drop.  The
claim now comes with the script that stores the schema (a write), with the read of the mirror formats (a
compaction) or with the script that sets the drop's intent, and it goes with the lock.  A compaction of a
table without a mirror claims nothing: it has nothing to write or remove.

Sequences over the hermetic fake Redis, counted as in
``test_the_round_trips_of_a_write_to_redis.py``, whose harness this uses.
"""

from __future__ import annotations

import polars as pl
import pytest

from supertable.engine import duckdb as engine_duckdb
from supertable.mirroring.mirror_formats import MirrorFormats
from supertable.simple_table import SimpleTable

from tests.characterization.test_the_round_trips_of_a_write_to_redis import (
    ACCESS, AFTER_THE_COMMIT, APPEND, COMMIT, LOCK_KEYS, TABLE, _lake, _rows,
)

UNLOCK = "EVALSHA lock:leaf:doc:orders"
UNLOCK_AND_RELEASE = f"{UNLOCK} meta:deletion-intent:workers"
AFTER_THE_COMMIT_MIRRORED = f"{AFTER_THE_COMMIT} meta:deletion-intent:workers"
CLEAR_REPAIR = "DEL meta:root:operations:orders:output-repair:current"
DROP_KEYS = ("lock:leaf:doc:orders meta:deletion-intent:table:orders meta:mirrors:parquet:orders "
             "meta:root:operations:orders:generation")
BEGIN_DROP = f"EVALSHA {DROP_KEYS} meta:deletion-intent:workers meta:deletion-intent"
REMOVE_ENTRY = (f"EVALSHA lock:leaf:doc:orders meta:deletion-intent:table:orders meta:leaf:doc:orders "
                f"meta:mirrors:parquet:orders meta:root:operations:orders:generation "
                f"meta:mirrors:parquet:orders:generation_index meta:deletion-intent:workers "
                f"supertable:kladna-soft:system:retired_leaf:<id> schema:doc:orders meta:table_names")


@pytest.fixture
def lake(hermetic_fakeredis, monkeypatch):
    yield _lake(monkeypatch)
    engine_duckdb.reset_shared_duckdb_state()


def _recorded(lake, operation) -> list:
    lake.trips.clear()
    lake.state["recording"] = True
    try:
        operation()
    finally:
        lake.state["recording"] = False
    return list(lake.trips)


def _drop(lake) -> list:
    table = SimpleTable(lake.super_table, TABLE)           # opening it reads its entry, as it did
    return _recorded(lake, lambda: table.delete("superadmin"))


@pytest.mark.parametrize("formats", [["DELTA"], ["PARQUET"], ["DELTA", "ICEBERG", "PARQUET"]])
def test_a_mirrored_write_goes_to_redis_as_often_as_one_that_is_not(lake, formats):
    lake.write(_rows(0))
    MirrorFormats.set_with_lock(lake.super_table, formats)
    lake.write(_rows(3))                                   # this process learns that the lake is mirrored
    _result, trips = lake.write(_rows(6))
    assert trips == APPEND[:-3] + [AFTER_THE_COMMIT_MIRRORED, CLEAR_REPAIR, UNLOCK_AND_RELEASE]
    _result, upsert = lake.write(pl.DataFrame({"id": [1], "region": ["eu"], "amount": [-1]}),
                                 overwrite_columns=["id"])
    assert upsert == trips


@pytest.mark.parametrize("formats", [[], ["DELTA"]])
def test_a_compaction_claims_with_its_read_of_the_mirrors_and_only_where_one_is_on(lake, formats):
    for first in (0, 3, 6):
        lake.write(_rows(first))
    MirrorFormats.set_with_lock(lake.super_table, formats)
    for _ in range(2):                                     # with files to merge, and with none
        _result, trips = lake.compact()
        after = trips[trips.index(COMMIT) + 1:] if COMMIT in trips else trips[-2:]
        assert after == [f"EVALSHA {LOCK_KEYS} meta:mirrors meta:deletion-intent:workers",
                         CLEAR_REPAIR, UNLOCK_AND_RELEASE if formats else UNLOCK]
        assert "GET meta:mirrors" not in trips
        assert len(trips) == 13
        lake.write(_rows(20))


def test_a_table_drop_claims_with_its_intent_and_gives_up_with_its_entry(lake, monkeypatch):
    from supertable.mirroring import mirror_manifest
    listed = []
    monkeypatch.setattr(mirror_manifest, "published_generations", lambda *a: listed.append(a) or [])
    lake.write(_rows(0))
    # The claim, not the lock, fences the drop once it has begun: the lock is not read again.
    assert _drop(lake) == [ACCESS, "SET lock:leaf:doc:orders", BEGIN_DROP, REMOVE_ENTRY, UNLOCK]
    assert not listed, "a table that never had a versioned mirror has no generation to name"


def test_a_drop_of_a_versioned_mirror_names_its_generations_once(lake):
    MirrorFormats.set_with_lock(lake.super_table, ["PARQUET_MANIFEST"])
    lake.write(_rows(0))
    lake.write(_rows(3))
    trips = _drop(lake)
    assert len(trips) == 6
    assert trips[3].startswith("EVALSHA lock:leaf:doc:orders meta:deletion-intent:table:orders "
                               "meta:deletion-intent:workers meta:mirrors:parquet:orders:generation_index "
                               "meta:mirrors:parquet:orders:generation:")
    assert not any(trip.startswith("ZRANGE") for trip in trips)
    assert lake.client.keys("*:generation:*") == []


def test_the_first_write_of_a_process_to_a_mirrored_lake_claims_with_the_schema(lake):
    """It claimed by itself, a round trip more than the writes after it: every process that writes once
    paid it on every write."""
    from supertable import redis_catalog
    MirrorFormats.set_with_lock(lake.super_table, ["DELTA"])
    lake.write(_rows(0))
    for hint in ("_UNMIRRORED_LAKES", "_MIRRORED_LAKES"):  # what this process knows: nothing, as a new one
        getattr(redis_catalog, hint, set()).clear()
    _result, trips = lake.write(_rows(3))
    assert trips == APPEND[:-3] + [AFTER_THE_COMMIT_MIRRORED, CLEAR_REPAIR, UNLOCK_AND_RELEASE]


def test_an_unmirrored_write_names_no_claim(lake):
    lake.write(_rows(0))
    _result, trips = lake.write(_rows(3))
    assert trips == APPEND and AFTER_THE_COMMIT in trips
    assert not any("workers" in trip for trip in trips)
