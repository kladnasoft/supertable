"""
A table's view is kept on the connection and read through again.

A read makes a view over its table's files (the files and the deletion vector
are one view), and for a role with a column list or a row filter a second
view over it.  DuckDB resolves a view's files when the view is created and
again when the query is bound, and opens every file each time, so creating
the view is one whole pass over the table's files more than the query needs.
On a connection whose file access is locked (the default) every one of those
opens also has its path resolved through each of its folders: six path
resolutions per file per read, two of them for the view.

A view over local files is therefore kept when its query ends
(``engine_common.KeptViews``), and the next read that would create a view
with the same SELECT reads through the kept one.  The SELECT names every
file in order, the columns, the deletion-vector table and the role's filter;
a view is found by that whole text and by nothing else, so a view found is
the view that would have been created.

Three groups: the registry by itself (a connection that only records, a
clock that is set), the functions beside it, and the engine's real stream
over real files.
"""

from __future__ import annotations

import dataclasses
import re
import threading
from types import SimpleNamespace

import pyarrow as pa
import pytest

import supertable.engine.duckdb as engine_duckdb
import supertable.engine.engine_common as ec
from supertable.config.settings import settings as real_settings
from supertable.data_classes import RbacViewDef, Reflection, SuperSnapshot, TombstoneDef
from supertable.engine.engine_config import EngineRuntimeConfig
from supertable.utils.sql_parser import SQLParser

RUNTIME = EngineRuntimeConfig(
    engine_lite_max_bytes=0, engine_spark_min_bytes=0, engine_freshness_sec=0,
    duckdb_memory_limit="256MB", duckdb_io_multiplier=1.0, duckdb_threads=2,
    duckdb_http_timeout=None, duckdb_external_cache_size="",
)


class _Recorder:
    """A connection that records what it is sent."""

    def __init__(self):
        self.sql = []

    def execute(self, sql, *args, **kwargs):
        self.sql.append(str(sql))
        return self

    def dropped(self):
        return [sql.split()[-1].rstrip(";") for sql in self.sql if sql.startswith("DROP VIEW")]


class _Clock:
    def __init__(self):
        self.now = 1000.0

    def __call__(self):
        return self.now


def _kept(capacity=8, ttl=300, max_chars=0):
    clock = _Clock()
    return ec.KeptViews(capacity, ttl, max_chars, time_fn=clock), _Recorder(), clock


def _names(kept):
    return sorted(entry["name"] for entry in kept.snapshot())


# --------------------------------------------------------------------------
# The registry by itself
# --------------------------------------------------------------------------

def test_a_view_is_found_by_the_select_it_was_created_with_and_by_nothing_else():
    kept, con, _ = _kept()
    assert kept.acquire(con, "SELECT 1") is None                       # nothing kept yet
    assert kept.keep(con, "v1", "SELECT * FROM parquet_scan(['a', 'b'])",
                     table_id="t", version=1) is True
    kept.release(con, "v1")

    assert kept.acquire(con, "SELECT * FROM parquet_scan(['a', 'b'])") == "v1"
    kept.release(con, "v1")
    for other in ("SELECT * FROM parquet_scan(['b', 'a'])",           # another order
                  "SELECT * FROM parquet_scan(['a', 'b', 'c'])",      # another file
                  "SELECT id FROM parquet_scan(['a', 'b'])",          # another column
                  "SELECT * FROM parquet_scan(['a', 'b']) ",          # not even a blank more
                  "select * from parquet_scan(['a', 'b'])", ""):
        assert kept.acquire(con, other) is None
    assert con.sql == []                                               # and nothing was dropped
    assert kept.holds("v1") is True and kept.holds("v2") is False and kept.holds(None) is False


def test_a_view_a_query_reads_through_is_never_dropped():
    kept, con, clock = _kept(capacity=1, ttl=10)
    kept.keep(con, "v1", "body 1", table_id="t", version=1)            # its query still reads
    clock.now += 1000                                                  # long past its idle time
    kept.keep(con, "v2", "body 2", table_id="t", version=2)            # a newer snapshot, over the cap
    assert _names(kept) == ["v1", "v2"] and con.dropped() == []
    kept.release(con, "v1", broken=True)
    assert con.dropped() == ["v1"]                                     # gone when its reader was
    assert _names(kept) == ["v2"]


def test_every_reader_counts():
    kept, con, clock = _kept(ttl=10)
    kept.keep(con, "v1", "body", table_id="t", version=1)
    assert kept.acquire(con, "body") == "v1" and kept.acquire(con, "body") == "v1"
    assert kept.snapshot()[0]["ref_count"] == 3
    clock.now += 11
    kept.release(con, "v1")
    kept.release(con, "v1")
    assert con.dropped() == [] and kept.snapshot()[0]["ref_count"] == 1
    kept.release(con, "v1", broken=True)
    assert con.dropped() == ["v1"] and kept.snapshot() == []
    assert kept.release(con, "v1") is False                            # not kept any more
    assert kept.release(con, "never") is False and kept.release(con, None) is False


def test_the_idle_time_runs_from_when_the_last_reader_finished():
    """A read that takes longer than the idle time does not leave a view
    that is dropped the moment it is handed back."""
    kept, con, clock = _kept(ttl=300)
    kept.keep(con, "v1", "body", table_id="t", version=1)
    clock.now += 1000                                                  # a long read
    kept.release(con, "v1")
    assert con.dropped() == [] and _names(kept) == ["v1"]
    clock.now += 299
    assert kept.acquire(con, "another") is None and con.dropped() == []
    clock.now += 2
    assert kept.acquire(con, "another") is None and con.dropped() == ["v1"]


def test_a_view_nobody_has_read_through_for_the_idle_time_is_dropped():
    kept, con, clock = _kept(ttl=300)
    kept.keep(con, "v1", "body 1", table_id="t1", version=1)
    kept.release(con, "v1")
    kept.keep(con, "v2", "body 2", table_id="t2", version=1)
    kept.release(con, "v2")

    clock.now += 299
    assert kept.acquire(con, "body 1") == "v1"                         # taken: its time starts again
    kept.release(con, "v1")
    clock.now += 2                                                     # 301 s for v2, 2 s for v1
    assert kept.acquire(con, "body 3") is None                         # any call sweeps
    assert con.dropped() == ["v2"] and _names(kept) == ["v1"]
    clock.now += 300
    kept.release(con, "never kept")                                    # a call for no view of ours
    assert _names(kept) == ["v1"] and con.dropped() == ["v2"]          # sweeps nothing
    kept.keep(con, "v9", "body 9", table_id="t9", version=1)           # the next read's does
    assert con.dropped() == ["v2", "v1"]


def test_a_view_past_its_idle_time_that_is_still_there_is_taken():
    """The idle time is when a view may be dropped, not how long it is right:
    a view is the SELECT it was created with for as long as it exists."""
    kept, con, clock = _kept(ttl=300)
    kept.keep(con, "v1", "body", table_id="t", version=1)
    kept.release(con, "v1")
    clock.now += 10_000
    assert kept.acquire(con, "body") == "v1" and con.dropped() == []
    kept.release(con, "v1")
    clock.now += 299
    assert kept.acquire(con, "another") is None and con.dropped() == []   # its time started again


def test_without_an_idle_time_a_view_lives_as_long_as_its_query():
    kept, con, _ = _kept(ttl=0)
    assert kept.keep(con, "v1", "body", table_id="t", version=1) is True
    assert kept.acquire(con, "body") == "v1"                           # a second reader meanwhile
    kept.release(con, "v1")
    assert con.dropped() == []
    kept.release(con, "v1")
    assert con.dropped() == ["v1"] and kept.acquire(con, "body") is None


def test_beyond_the_cap_the_view_longest_unused_goes_first():
    kept, con, _ = _kept(capacity=3)
    for n in (1, 2, 3):
        kept.keep(con, f"v{n}", f"body {n}", table_id=f"t{n}", version=1)
        kept.release(con, f"v{n}")
    assert kept.acquire(con, "body 1") == "v1"                         # v1 is now the most recent
    kept.release(con, "v1")
    kept.keep(con, "v4", "body 4", table_id="t4", version=1)
    assert con.dropped() == ["v2"] and _names(kept) == ["v1", "v3", "v4"]
    kept.keep(con, "v5", "body 5", table_id="t5", version=1)           # v4 is still read: v3 goes
    assert con.dropped() == ["v2", "v3"] and _names(kept) == ["v1", "v4", "v5"]


def test_the_texts_of_the_kept_views_are_bounded_together():
    """A view costs what its SELECT is long: a view of many files is many
    times a view of few, and the count alone would not bound them."""
    kept, con, _ = _kept(capacity=100, max_chars=100)
    for n in (1, 2):
        kept.keep(con, f"v{n}", f"{n}" * 40, table_id=f"t{n}", version=1)
        kept.release(con, f"v{n}")
    assert con.dropped() == []                                         # 80 characters
    kept.keep(con, "v3", "3" * 40, table_id="t3", version=1)           # 120: the oldest goes
    assert con.dropped() == ["v1"] and _names(kept) == ["v2", "v3"]
    kept.keep(con, "small", "s" * 20, table_id="t4", version=1)        # 100: it fits
    assert con.dropped() == ["v1"]
    kept.release(con, "v3")
    kept.release(con, "small")
    kept.keep(con, "big", "b" * 90, table_id="t5", version=1)          # 190: two go, the oldest first
    assert con.dropped() == ["v1", "v2", "v3", "small"] and _names(kept) == ["big"]


def test_a_view_longer_than_the_bound_is_not_taken_in_and_costs_no_other_view_its_place():
    kept, con, _ = _kept(capacity=100, max_chars=100)
    kept.keep(con, "v1", "1" * 60, table_id="t1", version=1)
    kept.release(con, "v1")
    assert kept.keep(con, "huge", "h" * 101, table_id="t2", version=1) is False
    assert con.sql == [] and _names(kept) == ["v1"]                    # its query drops it
    assert kept.acquire(con, "h" * 101) is None and kept.has_name("huge") is False
    assert kept.keep(con, "fits", "f" * 100, table_id="t3", version=1) is True
    assert con.dropped() == ["v1"]                                     # 160 characters: the older goes


@pytest.mark.parametrize("max_chars", [0, -1])
def test_without_a_bound_on_the_text_the_count_is_the_bound(max_chars):
    kept, con, _ = _kept(capacity=2, max_chars=max_chars)
    for n in (1, 2, 3):
        kept.keep(con, f"v{n}", f"{n}" * 100_000, table_id=f"t{n}", version=1)
        kept.release(con, f"v{n}")
    assert con.dropped() == ["v1"] and _names(kept) == ["v2", "v3"]
    assert [entry["body_chars"] for entry in kept.snapshot()] == [100_000, 100_000]


@pytest.mark.parametrize("capacity", [0, -1])
def test_a_cap_of_nothing_keeps_nothing(capacity):
    kept, con, _ = _kept(capacity=capacity)
    assert kept.enabled is False
    assert kept.keep(con, "v1", "body", table_id="t", version=1) is False
    assert kept.acquire(con, "body") is None and kept.holds("v1") is False
    assert kept.release(con, "v1") is False
    assert kept.snapshot() == [] and con.sql == []


def test_a_newer_snapshot_of_a_table_takes_the_place_of_the_older_ones():
    kept, con, _ = _kept()
    kept.keep(con, "t1_v1_a", "t1 v1 columns a", table_id="t1", version=1)
    kept.release(con, "t1_v1_a")
    kept.keep(con, "t1_v1_b", "t1 v1 columns b", table_id="t1", version=1)   # the same snapshot
    kept.release(con, "t1_v1_b")
    kept.keep(con, "t2_v1", "t2 v1", table_id="t2", version=1)               # another table
    kept.release(con, "t2_v1")
    assert con.dropped() == []

    kept.keep(con, "t1_v2", "t1 v2", table_id="t1", version=2)
    assert sorted(con.dropped()) == ["t1_v1_a", "t1_v1_b"]
    assert _names(kept) == ["t1_v2", "t2_v1"]
    # an older snapshot read again (time travel) takes the newer one's place in turn
    kept.release(con, "t1_v2")
    kept.keep(con, "t1_v1_c", "t1 v1 columns a", table_id="t1", version=1)
    assert con.dropped()[-1] == "t1_v2" and _names(kept) == ["t1_v1_c", "t2_v1"]


def test_a_view_whose_query_failed_is_found_by_no_later_query():
    kept, con, _ = _kept()
    kept.keep(con, "v1", "body", table_id="t", version=1)
    assert kept.acquire(con, "body") == "v1"                           # a second reader
    kept.release(con, "v1", broken=True)                               # the first one failed
    assert kept.holds("v1") is False and kept.acquire(con, "body") is None
    assert con.dropped() == []                                         # the second still reads
    # the next read makes its own, with the same SELECT, beside it
    assert kept.keep(con, "v2", "body", table_id="t", version=1) is True
    kept.release(con, "v1")
    assert con.dropped() == ["v1"]
    assert kept.acquire(con, "body") == "v2"


def test_the_registry_says_which_names_are_its_own():
    """Asked before a view is created: nothing is created under the name of
    a view the connection keeps, failed ones that are still read included."""
    kept, con, _ = _kept()
    assert kept.has_name("v1") is False and kept.has_name(None) is False
    kept.keep(con, "v1", "body", table_id="t", version=1)
    assert kept.acquire(con, "body") == "v1"
    assert kept.has_name("v1") is True and kept.has_name("v2") is False
    kept.release(con, "v1", broken=True)                               # failed, still read by one
    assert kept.holds("v1") is False and kept.has_name("v1") is True
    kept.release(con, "v1")
    assert kept.has_name("v1") is False                                # dropped: the name is free


def test_a_roles_view_is_kept_over_a_kept_view_and_goes_with_it():
    kept, con, _ = _kept()
    kept.keep(con, "t1", "table", table_id="t", version=7)
    assert kept.keep(con, "role_a", "SELECT id FROM t1 WHERE region = 'eu'", source="t1") is True
    assert kept.keep(con, "role_b", "SELECT id FROM t1 WHERE region = 'us'", source="t1") is True
    by_name = {entry["name"]: entry for entry in kept.snapshot()}
    assert by_name["role_a"]["source"] == "t1"
    assert (by_name["role_a"]["table_id"], by_name["role_a"]["version"]) == ("t", 7)

    for name in ("role_b", "role_a", "t1"):
        kept.release(con, name)
    assert con.dropped() == []
    # the table's view cannot go while a role's view over it is read through;
    # the other role's view, which nobody reads, goes with the older snapshot
    assert kept.acquire(con, "SELECT id FROM t1 WHERE region = 'eu'") == "role_a"
    kept.keep(con, "t2", "table, next snapshot", table_id="t", version=8)
    assert con.dropped() == ["role_b"] and _names(kept) == ["role_a", "t1", "t2"]
    kept.release(con, "role_a")
    kept.release(con, "t2")
    # ... and then it goes, the view over it first
    kept.keep(con, "t3", "table, third snapshot", table_id="t", version=9)
    dropped = con.dropped()
    assert sorted(dropped) == ["role_a", "role_b", "t1", "t2"]
    assert dropped.index("t1") > dropped.index("role_a")
    assert _names(kept) == ["t3"]


def test_a_view_goes_with_every_view_made_over_it():
    kept, con, _ = _kept()
    kept.keep(con, "t1", "table", table_id="t", version=1)
    kept.keep(con, "role_a", "role a over t1", source="t1")
    kept.keep(con, "role_b", "role b over t1", source="t1")
    kept.release(con, "role_a")
    kept.release(con, "role_b")
    kept.release(con, "t1", broken=True)                               # the query through t1 failed
    dropped = con.dropped()
    assert sorted(dropped) == ["role_a", "role_b", "t1"] and dropped[-1] == "t1"
    assert kept.snapshot() == []


def test_a_roles_view_is_not_kept_over_a_view_that_is_not():
    kept, con, _ = _kept()
    assert kept.keep(con, "role_a", "SELECT id FROM t1", source="t1") is False
    kept.keep(con, "t1", "table", table_id="t", version=1)
    kept.release(con, "t1", broken=True)                               # dropped: nothing reads it
    assert kept.keep(con, "role_a", "SELECT id FROM t1", source="t1") is False
    kept.keep(con, "t2", "table again", table_id="t", version=1)
    assert kept.acquire(con, "table again") == "t2"
    kept.release(con, "t2", broken=True)                               # failed, still read
    assert kept.keep(con, "role_a", "SELECT id FROM t2", source="t2") is False
    assert kept.snapshot()[0]["broken"] is True


def test_the_cap_counts_a_roles_view_and_drops_it_with_the_view_underneath():
    kept, con, _ = _kept(capacity=3)
    kept.keep(con, "t1", "table 1", table_id="t1", version=1)
    kept.keep(con, "role_1", "role over t1", source="t1")
    kept.release(con, "t1")                                            # handed back first: the oldest
    kept.release(con, "role_1")
    kept.keep(con, "t2", "table 2", table_id="t2", version=1)
    kept.release(con, "t2")
    kept.keep(con, "t3", "table 3", table_id="t3", version=1)          # four views: t1 goes, and its role's
    assert con.dropped() == ["role_1", "t1"] and _names(kept) == ["t2", "t3"]


def test_handed_back_as_a_read_does_a_roles_view_goes_before_the_view_underneath():
    """A read hands the role's view back first.  It is then the one longer
    unused, and the cap takes it and leaves the table's view to other roles."""
    kept, con, _ = _kept(capacity=3)
    kept.keep(con, "t1", "table 1", table_id="t1", version=1)
    kept.keep(con, "role_1", "role over t1", source="t1")
    kept.release(con, "role_1")
    kept.release(con, "t1")
    kept.keep(con, "t2", "table 2", table_id="t2", version=1)
    kept.release(con, "t2")
    kept.keep(con, "t3", "table 3", table_id="t3", version=1)
    assert con.dropped() == ["role_1"] and _names(kept) == ["t1", "t2", "t3"]


class _Vectors:
    """What ``KeptViews`` asks of a ``TombstoneCache``."""

    def __init__(self, table="dv_x", fail=False):
        self.table, self.fail, self.calls = table, fail, []

    def acquire(self, con, key, path, **_):
        self.calls.append(("acquire", key, path))
        if self.fail:
            raise RuntimeError("no such part")
        return self.table

    def release(self, con, key):
        self.calls.append(("release", key))


def test_a_view_holds_the_vector_table_it_reads_for_as_long_as_it_lives():
    kept, con, _ = _kept()
    vectors = _Vectors()
    assert kept.keep(con, "v1", "body", table_id="t", version=1,
                     tombstones=vectors, dv_key="k1", dv_path=["p1", "p2"]) is True
    assert vectors.calls == [("acquire", "k1", ["p1", "p2"])]
    assert kept.snapshot()[0]["dv_key"] == "k1"
    kept.release(con, "v1")
    assert kept.acquire(con, "body") == "v1"
    kept.release(con, "v1")
    assert vectors.calls == [("acquire", "k1", ["p1", "p2"])]          # held once, however often read
    kept.keep(con, "v2", "body, next snapshot", table_id="t", version=2)
    assert con.dropped() == ["v1"]
    assert vectors.calls == [("acquire", "k1", ["p1", "p2"]), ("release", "k1")]


@pytest.mark.parametrize("vectors", [None, _Vectors(table=None), _Vectors(fail=True)],
                         ids=["no cache", "the cache gives no table", "the cache fails"])
def test_a_view_whose_vector_table_cannot_be_held_is_not_kept(vectors):
    kept, con, _ = _kept()
    assert kept.keep(con, "v1", "body", table_id="t", version=1,
                     tombstones=vectors, dv_key="k1", dv_path=["p1"]) is False
    assert kept.snapshot() == [] and con.sql == []
    assert not vectors or ("release", "k1") not in vectors.calls


def test_a_name_or_a_select_is_kept_once():
    kept, con, _ = _kept()
    assert kept.keep(con, "v1", "body", table_id="t", version=1) is True
    assert kept.keep(con, "v1", "another body", table_id="t", version=1) is False
    assert kept.keep(con, "v2", "body", table_id="t", version=1) is False
    assert kept.keep(con, "", "x", table_id="t", version=1) is False
    assert kept.keep(con, "v3", "", table_id="t", version=1) is False
    assert kept.keep(con, "v3", "x", table_id="", version=1) is False
    assert _names(kept) == ["v1"] and kept.snapshot()[0]["ref_count"] == 1


def test_a_connection_that_is_gone_is_forgotten_without_a_statement():
    kept, con, _ = _kept()
    vectors = _Vectors()
    kept.keep(con, "v1", "body", table_id="t", version=1, tombstones=vectors, dv_key="k")
    kept.clear_registry()
    assert kept.snapshot() == [] and con.sql == []
    assert vectors.calls == [("acquire", "k", None)]                   # its cache is cleared beside it
    assert kept.acquire(con, "body") is None
    assert kept.release(con, "v1") is False                            # a reader of the old connection


def test_readers_on_many_threads_are_counted_one_by_one():
    kept, con, _ = _kept()
    kept.keep(con, "v1", "body", table_id="t", version=1)
    taken, errors = [], []

    def reader():
        try:
            for _ in range(200):
                name = kept.acquire(con, "body")
                taken.append(name)
                kept.release(con, name)
        except Exception as error:                                     # pragma: no cover
            errors.append(error)

    threads = [threading.Thread(target=reader) for _ in range(8)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()
    assert errors == [] and taken == ["v1"] * 1600
    assert kept.snapshot()[0]["ref_count"] == 1 and con.sql == []


# --------------------------------------------------------------------------
# The functions beside it
# --------------------------------------------------------------------------

@pytest.mark.parametrize("files, table", [
    (["acme/lake/tables/emp/data/year=2026/month=11/day=28/1_a_data.parquet"],
     "acme/lake/tables/emp/data"),
    (["acme/lake/tables/emp/data/year=2026/month=11/day=28/hour=07/1_a_data.parquet"],
     "acme/lake/tables/emp/data"),
    (["acme/lake/tables/emp/data/1_a_data.parquet", "elsewhere/x.parquet"],
     "acme/lake/tables/emp/data"),
    (["/abs/lake/tables/emp/data/year=2025/month=01/day=02/x.parquet"],
     "/abs/lake/tables/emp/data"),
    (["C:\\lake\\emp\\data\\year=2026\\month=11\\day=28\\x.parquet"], "C:\\lake\\emp\\data"),
    (["x.parquet"], "x.parquet"),
    ([], ""),
])
def test_which_table_a_view_is_of(files, table):
    assert ec.kept_view_table_id(files) == table


def test_two_days_of_one_table_are_one_table():
    one = ec.kept_view_table_id(["a/emp/data/year=2026/month=11/day=27/x.parquet"])
    other = ec.kept_view_table_id(["a/emp/data/year=2026/month=11/day=28/y.parquet"])
    assert one == other != ec.kept_view_table_id(["a/dept/data/year=2026/month=11/day=28/y.parquet"])


@pytest.mark.parametrize("role, projected, filter_only", [
    (RbacViewDef(), None, None),
    (RbacViewDef(where_clause="region = 'eu'"), None, None),
    (RbacViewDef(allowed_columns=["id", "amount"]), None, None),
    (RbacViewDef(allowed_columns=["id", "amount"], where_clause="region = 'eu'"),
     ["id", "region", "__rowid__", "__timestamp__"], ["region"]),
    (RbacViewDef(where_clause="region = 'eu'"), ["id", "region", "__rowid__"], ["Region"]),
    (RbacViewDef(allowed_columns=["note"]), ["id", "__rowid__"], None),
], ids=["no limits", "rows", "columns", "columns and rows, narrowed", "a filter column threaded",
        "nothing the role may see"])
def test_a_roles_view_is_created_with_the_select_it_is_found_by(role, projected, filter_only):
    con = _Recorder()
    ec.create_rbac_view(con, "st_x_q1", "rbac_st_x_q1_q1", role,
                        projected_columns=projected, filter_only_columns=filter_only)
    select = ec.rbac_view_select("st_x_q1", role, projected_columns=projected,
                                 filter_only_columns=filter_only)
    assert con.sql == [f"CREATE OR REPLACE VIEW rbac_st_x_q1_q1 AS {select};"]
    assert select.startswith("SELECT ") and " FROM st_x_q1" in select


def test_the_statement_of_a_roles_view_folds_names_as_the_engine_does():
    con = _Recorder()
    ec.create_rbac_view(
        con, "st_x_q1", "rbac_v", RbacViewDef(allowed_columns=["id", "amount"],
                                              where_clause="region = 'eu'"),
        projected_columns=["id", "region", "__rowid__", "__timestamp__"],
        filter_only_columns=["region"])
    ec.create_rbac_view(con, "st_x_q1", "rbac_w", RbacViewDef(where_clause="a > 1"),
                        projected_columns=["a", "b"], filter_only_columns=["b"])
    ec.create_rbac_view(con, "st_x_q1", "rbac_u", RbacViewDef())
    assert con.sql == [
        # text in a row filter is compared exactly, whatever the collation
        "CREATE OR REPLACE VIEW rbac_v AS SELECT \"id\" FROM st_x_q1 WHERE CASE  WHEN ((typeof(region) IN "
        "('VARCHAR', 'JSON'))) THEN ((CAST(region AS VARCHAR) COLLATE C = 'eu')) ELSE (region = 'eu') END;",
        "CREATE OR REPLACE VIEW rbac_w AS SELECT COLUMNS(c -> "
        "encode(translate(c, 'ABCDEFGHIJKLMNOPQRSTUVWXYZ', 'abcdefghijklmnopqrstuvwxyz')) "
        "NOT IN (encode('b'))) FROM st_x_q1 WHERE a > 1;",
        "CREATE OR REPLACE VIEW rbac_u AS SELECT * FROM st_x_q1;",
    ]


# --------------------------------------------------------------------------
# The engine's real stream
# --------------------------------------------------------------------------

@pytest.fixture
def table(tmp_path, duckdb_con):
    """Three files of one table and a deletion vector in two parts that takes
    three rows away; a fourth file for a later snapshot."""
    def write(name, sql):
        path = str(tmp_path / name)
        duckdb_con.execute(f"COPY ({sql}) TO '{path}' (FORMAT parquet)")
        return path

    files = [
        write("a.parquet", "SELECT i AS id, CASE WHEN i % 2 = 0 THEN 'eu' ELSE 'us' END AS region, "
                           "i * 10 AS amount, i AS __rowid__, 1000 + i AS __timestamp__ "
                           "FROM range(1, 5) t(i)"),
        write("b.parquet", "SELECT i AS id, 'eu' AS region, i * 10 AS amount, "
                           "i AS __rowid__, 2000 + i AS __timestamp__ FROM range(5, 9) t(i)"),
        write("c.parquet", "SELECT i AS id, 'apac' AS region, i * 10 AS amount, "
                           "i AS __rowid__, 3000 + i AS __timestamp__ FROM range(9, 11) t(i)"),
    ]
    later = write("d.parquet", "SELECT i AS id, 'us' AS region, i * 10 AS amount, "
                               "i AS __rowid__, 4000 + i AS __timestamp__ FROM range(11, 13) t(i)")
    parts = [
        write("dv-1.parquet", "SELECT 'a.parquet' AS __file__, 2 AS __rowid__"),
        write("dv-2.parquet", "SELECT 'b.parquet' AS __file__, r AS __rowid__ FROM (VALUES (7), (8)) v(r)"),
    ]
    more = write("dv-3.parquet", "SELECT 'c.parquet' AS __file__, 9 AS __rowid__")
    return SimpleNamespace(files=files, later=later, parts=parts, more=more)


def _settings(monkeypatch, **changes):
    values = dict(
        STORAGE_TYPE="LOCAL", STORAGE_BUCKET="", STORAGE_ENDPOINT_URL="",
        STORAGE_ACCESS_KEY="", STORAGE_SECRET_KEY="", STORAGE_SESSION_TOKEN="",
        SUPERTABLE_DUCKDB_FILE_ACCESS_LOCK=True,
        SUPERTABLE_DUCKDB_FILE_ACCESS_DIRECTORIES="",
        SUPERTABLE_DUCKDB_ALLOW_EXTENSION_DOWNLOAD=False,
        SUPERTABLE_DUCKDB_EXTERNAL_CACHE_SIZE="",
        SUPERTABLE_DUCKDB_MATERIALIZE="view",
        SUPERTABLE_DUCKDB_VIEW_CACHE_MAX=16,
        SUPERTABLE_DUCKDB_VIEW_CACHE_TTL_SEC=300,
        SUPERTABLE_DUCKDB_VIEW_CACHE_MAX_CHARS=4 * 1024 * 1024,
    )
    values.update(changes)
    changed = dataclasses.replace(real_settings, **values)
    monkeypatch.setattr(ec, "settings", changed)
    monkeypatch.setattr(engine_duckdb, "settings", changed)
    engine_duckdb.reset_shared_duckdb_state()


@pytest.fixture
def lake(tmp_path, monkeypatch, table):
    """``table``'s files as a table of a lake, read by the engine."""
    monkeypatch.setattr(ec, "get_app_home", lambda: str(tmp_path))
    monkeypatch.chdir(tmp_path)
    _settings(monkeypatch)
    ec.reset_httpfs_configuration()
    yield SimpleNamespace(tmp=tmp_path, files=table.files, later=table.later,
                          parts=table.parts, more=table.more, monkeypatch=monkeypatch)
    engine_duckdb.reset_shared_duckdb_state()
    ec.reset_httpfs_configuration()


class _Recording:
    """The engine's connection, recording what it is sent."""

    def __init__(self, con):
        self._con = con
        self.sql = []

    def execute(self, sql, *args, **kwargs):
        self.sql.append(str(sql))
        return self._con.execute(sql, *args, **kwargs)

    def cursor(self):
        cursor = type(self)(self._con.cursor())
        cursor.sql = self.sql
        return cursor

    def sent(self, starting_with):
        return [sql for sql in self.sql if sql.startswith(starting_with)]

    def created(self):
        return self.sent("CREATE OR REPLACE VIEW")

    def __getattr__(self, name):
        return getattr(self._con, name)


def _engine(lake):
    engine = engine_duckdb.DuckDBEngine()
    state = engine_duckdb._shared_state()
    if not isinstance(state["con"], _Recording):
        state["con"] = _Recording(engine._get_connection(temp_dir=str(lake.tmp / "spill")))
    return engine, state["con"]


def _stream(engine, lake, query, vector=None, cache_key=None, role=None, files=None,
            expose_rowid=False, tables=("emp",), version=1, ordered=None):
    supers = [SuperSnapshot(
        super_name="lake", simple_name=name, simple_version=version,
        files=list(lake.files if files is None else files),
        columns={"id", "region", "amount"},
        column_types={"id": "Int64", "region": "String", "amount": "Int64"},
        files_in_read_order=ordered,
    ) for name in tables]
    reflection = Reflection(storage_type="LOCAL", reflection_bytes=0,
                            total_reflections=len(supers), supers=supers)
    parser = SQLParser("lake", query, "duckdb")
    for definition in parser.get_table_tuples():
        if vector:
            reflection.tombstone_views[definition.alias] = TombstoneDef(
                tombstone_path=list(vector), cache_key=cache_key)
        if role:
            reflection.rbac_views[definition.alias] = role
    return engine.stream(
        reflection, parser, SimpleNamespace(temp_dir=str(lake.tmp / "spill")),
        lambda *_: None, engine_config=RUNTIME, batch_rows=4, expose_rowid=expose_rowid,
    )


def _rows(handle):
    return pa.Table.from_batches(list(handle.batches()), schema=handle.schema).to_pylist()


def _read(engine, lake, query, **kwargs):
    return _rows(_stream(engine, lake, query, **kwargs))


def _views(con):
    return sorted(name for (name,) in con.execute(
        "SELECT view_name FROM duckdb_views() WHERE NOT internal").fetchall())


def _held(engine):
    return {entry["name"]: entry for entry in engine._kept_views.snapshot()}


IDS = "SELECT id FROM emp ORDER BY id"
ONE_VIEW = re.compile(r"st_[0-9a-f]{16}_[0-9a-f]{8}")


def test_the_second_read_creates_no_view_and_reads_the_same_rows(lake):
    engine, con = _engine(lake)
    first = _read(engine, lake, IDS)
    assert len(con.created()) == 1 and con.sent("DROP VIEW") == []
    (view,) = _views(con)
    assert ONE_VIEW.fullmatch(view) and _held(engine)[view]["ref_count"] == 0

    for _ in range(5):
        # a new engine object for every query, as the reader makes one
        engine, con = _engine(lake)
        assert _read(engine, lake, IDS) == first == [{"id": n} for n in range(1, 11)]
    assert len(con.created()) == 1 and con.sent("DROP VIEW") == []
    assert _views(con) == [view] and _held(engine)[view]["ref_count"] == 0


def test_another_query_over_the_same_columns_reads_through_the_same_view(lake):
    """The view is of a table's files and columns, not of a query."""
    engine, con = _engine(lake)
    assert len(_read(engine, lake, IDS)) == 10
    (view,) = _views(con)
    assert _read(engine, lake, "SELECT count(*) AS n FROM emp WHERE id > 3") == [{"n": 7}]
    assert _read(engine, lake, "SELECT max(id) AS m FROM emp e") == [{"m": 10}]
    assert _read(engine, lake, "SELECT id FROM emp ORDER BY id DESC LIMIT 1") == [{"id": 10}]
    assert len(con.created()) == 1 and _views(con) == [view]


def test_other_columns_are_another_view_and_both_are_kept(lake):
    engine, con = _engine(lake)
    for _ in range(3):
        assert _read(engine, lake, IDS)[0] == {"id": 1}
        assert _read(engine, lake, "SELECT region, amount FROM emp ORDER BY amount")[0] \
            == {"region": "us", "amount": 10}
        assert _read(engine, lake, "SELECT * FROM emp ORDER BY id")[9] \
            == {"id": 10, "region": "apac", "amount": 100}
    assert len(con.created()) == 3 and len(_views(con)) == 3 and con.sent("DROP VIEW") == []


def test_the_same_files_in_another_order_are_another_view(lake):
    """A top-N read is handed its files in the order of its column; the view
    of a read that takes them as listed is not that view."""
    engine, con = _engine(lake)
    newest_first = list(reversed(lake.files))
    top = "SELECT id FROM emp ORDER BY id DESC LIMIT 2"
    for _ in range(2):
        assert _read(engine, lake, IDS)[0] == {"id": 1}
        assert _read(engine, lake, top, ordered=newest_first) == [{"id": 10}, {"id": 9}]
    created = con.created()
    assert len(created) == 2
    assert created[0].index("a.parquet") < created[0].index("c.parquet")
    assert created[1].index("c.parquet") < created[1].index("a.parquet")


def test_a_new_snapshot_has_its_own_view_and_the_old_one_goes(lake):
    engine, con = _engine(lake)
    assert len(_read(engine, lake, IDS)) == 10
    (old,) = _views(con)
    grown = lake.files + [lake.later]
    assert len(_read(engine, lake, IDS, files=grown, version=2)) == 12
    (new,) = _views(con)
    assert new != old and len(con.created()) == 2
    assert con.sent("DROP VIEW") == [f"DROP VIEW IF EXISTS {old};"]
    assert len(_read(engine, lake, IDS, files=grown, version=2)) == 12
    assert len(con.created()) == 2


def test_the_same_version_number_over_other_files_is_not_the_kept_view(lake):
    """Found by the files, never by a number: a snapshot that names other
    files is read through a view of those files."""
    engine, con = _engine(lake)
    assert len(_read(engine, lake, IDS)) == 10
    assert len(_read(engine, lake, IDS, files=lake.files[:2])) == 8
    assert len(_read(engine, lake, IDS, files=lake.files + [lake.later])) == 12
    assert len(con.created()) == 3


def test_a_view_with_a_cached_vector_is_kept_and_holds_the_vectors_table(lake):
    engine, con = _engine(lake)
    for _ in range(3):
        assert [row["id"] for row in _read(engine, lake, IDS, vector=lake.parts,
                                           cache_key="acme/emp/tombstone/v1")] \
            == [1, 3, 4, 5, 6, 9, 10]
    table = ec.dv_table_name("acme/emp/tombstone/v1")
    (created,) = con.created()
    assert f"ANTI JOIN {table} AS __dv__" in created
    assert len(con.sent("CREATE TABLE IF NOT EXISTS")) == 1
    # no query reads now; the kept view is what still holds the table
    assert [entry["ref_count"] for entry in engine._tombstone_cache.snapshot()] == [1]
    (held,) = _held(engine).values()
    assert held["dv_key"] == "acme/emp/tombstone/v1" and held["ref_count"] == 0


def test_a_new_version_of_the_vector_lets_go_of_the_old_ones_table(lake):
    engine, con = _engine(lake)
    old_key, new_key = "acme/emp/tombstone/v1", "acme/emp/tombstone/v2"
    assert len(_read(engine, lake, IDS, vector=lake.parts, cache_key=old_key)) == 7
    assert len(_read(engine, lake, IDS, vector=lake.parts + [lake.more], cache_key=new_key,
                     version=2)) == 6
    by_key = {entry["cache_key"]: entry["ref_count"]
              for entry in engine._tombstone_cache.snapshot()}
    assert by_key == {old_key: 0, new_key: 1}
    assert len(_views(con)) == 1 and len(con.sent("DROP VIEW")) == 1


def test_a_vector_read_in_place_is_kept_with_its_parts_in_the_select(lake):
    engine, con = _engine(lake)
    engine._tombstone_cache = ec.TombstoneCache(0)                     # the vector cache is off
    for _ in range(2):
        engine._tombstone_cache = ec.TombstoneCache(0)
        assert _read(engine, lake, "SELECT count(*) AS n FROM emp", vector=lake.parts,
                     cache_key="k") == [{"n": 7}]
        engine, con = _engine(lake)
    (created,) = con.created()
    assert "read_parquet(" in created and "dv-2.parquet" in created
    assert con.sent("CREATE TABLE") == []
    # one more part is another vector, and another view
    engine._tombstone_cache = ec.TombstoneCache(0)
    assert _read(engine, lake, "SELECT count(*) AS n FROM emp",
                 vector=lake.parts + [lake.more], cache_key="k", version=2) == [{"n": 6}]
    assert len(con.created()) == 2


def test_a_table_read_after_its_vector_changed_does_not_see_the_deleted_rows_again(lake):
    """The property the kept view must never cost: a delete is seen by the
    next read, whatever was read before it."""
    engine, con = _engine(lake)
    assert len(_read(engine, lake, IDS)) == 10                         # no vector yet
    assert len(_read(engine, lake, IDS)) == 10
    assert len(_read(engine, lake, IDS, vector=lake.parts[:1], cache_key="v1", version=2)) == 9
    assert len(_read(engine, lake, IDS, vector=lake.parts, cache_key="v2", version=3)) == 7
    assert len(_read(engine, lake, IDS, vector=lake.parts, cache_key="v2", version=3)) == 7
    assert len(con.created()) == 3


def test_a_column_mask_view_is_kept_over_the_tables_view(lake):
    engine, con = _engine(lake)
    role = RbacViewDef(allowed_columns=["id", "amount"])
    query = "SELECT id, amount FROM emp ORDER BY id"
    expected = [{"id": n, "amount": n * 10} for n in range(1, 11)]
    for _ in range(3):
        assert _read(engine, lake, query, role=role) == expected
    assert len(con.created()) == 2 and con.sent("DROP VIEW") == []
    views = _views(con)
    below = next(name for name in views if ONE_VIEW.fullmatch(name))
    assert views == sorted([below, f"rbac_{below}_{below[-8:]}"])
    assert _held(engine)[f"rbac_{below}_{below[-8:]}"]["source"] == below
    # a column the role may not read is still refused by the role's view
    with pytest.raises(Exception, match="region"):
        _read(engine, lake, "SELECT region FROM emp", role=role)


def test_each_row_policy_materializes_its_own_table(lake):
    engine, con = _engine(lake)
    europe = RbacViewDef(allowed_columns=["id", "amount"], where_clause="region = 'eu'")
    states = RbacViewDef(allowed_columns=["id", "amount"], where_clause="region = 'us'")
    query = "SELECT id FROM emp ORDER BY id"
    for _ in range(3):
        assert [row["id"] for row in _read(engine, lake, query, role=europe)] == [2, 4, 5, 6, 7, 8]
        assert [row["id"] for row in _read(engine, lake, query, role=states)] == [1, 3]
    created = con.created()
    assert len(created) == 1
    assert sum("parquet_scan(" in sql for sql in created) == 1
    policies = con.sent("CREATE TABLE rbac_")
    assert sum("ELSE (region = 'eu') END" in sql for sql in policies) == 3
    assert sum("ELSE (region = 'us') END" in sql for sql in policies) == 3
    assert len(con.sent("DROP TABLE IF EXISTS rbac_")) == 6


def test_a_role_never_reads_through_what_a_reader_without_one_left(lake):
    engine, con = _engine(lake)
    role = RbacViewDef(allowed_columns=["id", "amount"], where_clause="region = 'apac'")
    query = "SELECT id, amount FROM emp ORDER BY id"
    assert len(_read(engine, lake, query)) == 10                       # no role: every row
    assert _read(engine, lake, query, role=role) == [{"id": 9, "amount": 90},
                                                     {"id": 10, "amount": 100}]
    assert len(_read(engine, lake, query)) == 10
    assert _read(engine, lake, query, role=role) == [{"id": 9, "amount": 90},
                                                     {"id": 10, "amount": 100}]


def test_a_table_named_twice_is_read_through_one_kept_view(lake):
    engine, con = _engine(lake)
    join = ("SELECT a.id, b.id AS other FROM emp a JOIN emp b ON a.id = b.id "
            "WHERE a.id < 3 ORDER BY a.id")
    for _ in range(2):
        assert _read(engine, lake, join, vector=lake.parts, cache_key="k") \
            == [{"id": 1, "other": 1}]
    assert len(con.created()) == 1 and len(_views(con)) == 1
    (held,) = _held(engine).values()
    assert held["ref_count"] == 0                                      # taken once, handed back once
    # A row-filter table can be reused by aliases within the same query.
    role = RbacViewDef(allowed_columns=["id"], where_clause="id < 6")
    for _ in range(2):
        assert _read(engine, lake, join, vector=lake.parts, cache_key="k", role=role) \
            == [{"id": 1, "other": 1}]
    assert len(con.created()) == 1
    assert len(con.sent("CREATE TABLE rbac_")) == len(con.sent("DROP TABLE IF EXISTS rbac_")) == 2
    assert [entry["ref_count"] for entry in _held(engine).values()] == [0]


def test_two_reads_open_at_once_share_the_view_and_neither_takes_it_from_the_other(lake):
    engine, con = _engine(lake)
    first = _stream(engine, lake, IDS)
    second = _stream(engine, lake, IDS)
    (view,) = _views(con)
    assert len(con.created()) == 1 and _held(engine)[view]["ref_count"] == 2
    assert [row["id"] for row in _rows(first)] == list(range(1, 11))
    assert _views(con) == [view] and _held(engine)[view]["ref_count"] == 1
    assert [row["id"] for row in _rows(second)] == list(range(1, 11))
    assert _held(engine)[view]["ref_count"] == 0


def test_a_view_is_not_dropped_under_a_read_that_is_still_open(lake):
    _settings(lake.monkeypatch, SUPERTABLE_DUCKDB_VIEW_CACHE_MAX=1)
    engine, con = _engine(lake)
    open_read = _stream(engine, lake, IDS)                             # holds the only place
    assert len(_read(engine, lake, "SELECT amount FROM emp")) == 10    # over the cap: not kept long
    assert len(_read(engine, lake, IDS, files=lake.files + [lake.later], version=2)) == 12
    assert [row["id"] for row in _rows(open_read)] == list(range(1, 11))
    assert len(_views(con)) <= 1


class _SameSuffix:
    """``uuid4`` that says the same thing *times* times, then the truth."""

    def __init__(self, times):
        import uuid
        self._real, self.left = uuid.uuid4, times

    def uuid4(self):
        if self.left > 0:
            self.left -= 1
            return SimpleNamespace(hex="abcdef12" + "0" * 24)
        return self._real()


def test_a_view_is_never_created_under_the_name_of_a_kept_one(lake, monkeypatch):
    """The suffix of a view's name is random.  When the next view of the same
    table and columns draws the one a kept view has, it draws again: created
    over it, it would put its own SELECT under the name the kept one is found
    by."""
    engine, con = _engine(lake)
    monkeypatch.setattr(engine_duckdb, "_uuid", _SameSuffix(times=2))
    plain = _read(engine, lake, "SELECT * FROM emp ORDER BY id")
    (first,) = _views(con)
    assert first.endswith("_abcdef12")
    # the same table, version and columns, another SELECT (the row id is left in)
    with_id = _read(engine, lake, "SELECT * FROM emp ORDER BY id", expose_rowid=True)
    views = _views(con)
    assert len(views) == 2 and first in views
    assert "__rowid__" in with_id[0] and "__rowid__" not in plain[0]
    # ... and the first is still what it was created as
    assert _read(engine, lake, "SELECT * FROM emp ORDER BY id") == plain
    assert _read(engine, lake, "SELECT * FROM emp ORDER BY id", expose_rowid=True) == with_id
    assert len(con.created()) == 2 and con.sent("DROP VIEW") == []
    assert sum(sql.split()[4] == first for sql in con.created()) == 1


def test_a_roles_view_is_never_created_under_the_name_of_a_kept_one(lake, monkeypatch):
    engine, con = _engine(lake)
    ids = RbacViewDef(allowed_columns=["id"])
    amounts = RbacViewDef(allowed_columns=["amount"])
    monkeypatch.setattr(engine_duckdb, "_uuid", _SameSuffix(times=2))
    for _ in range(2):
        assert _read(engine, lake, "SELECT * FROM emp ORDER BY 1", role=ids) == [
            {"id": n} for n in range(1, 11)]
        assert _read(engine, lake, "SELECT * FROM emp ORDER BY 1", role=amounts) == [
            {"amount": n * 10} for n in range(1, 11)]
    created = [sql.split()[4] for sql in con.created()]
    assert len(created) == 3 and len(set(created)) == 3 and len(_views(con)) == 3


def test_a_table_named_twice_with_two_vectors_has_a_view_for_each_reading(lake):
    """Two aliases of one table are one view when they read the same; when
    the reader resolved them differently the second is not created over the
    first, which the connection keeps."""
    engine, con = _engine(lake)
    assert len(_read(engine, lake, IDS, vector=lake.parts[:1], cache_key="v1")) == 9
    supers = [SuperSnapshot(super_name="lake", simple_name="emp", simple_version=1,
                            files=list(lake.files), columns={"id", "region", "amount"},
                            column_types={"id": "Int64", "region": "String", "amount": "Int64"})]
    reflection = Reflection(storage_type="LOCAL", reflection_bytes=0, total_reflections=1,
                            supers=supers)
    parser = SQLParser("lake", "SELECT a.id, b.id AS other FROM emp a LEFT JOIN emp b "
                               "ON a.id = b.id WHERE a.id IN (2, 7, 8, 9) ORDER BY a.id", "duckdb")
    reflection.tombstone_views["a"] = TombstoneDef(tombstone_path=lake.parts[:1], cache_key="v1")
    reflection.tombstone_views["b"] = TombstoneDef(tombstone_path=list(lake.parts), cache_key="v2")
    handle = engine.stream(reflection, parser, SimpleNamespace(temp_dir=str(lake.tmp / "spill")),
                           lambda *_: None, engine_config=RUNTIME, batch_rows=4)
    # a: without row 2; b: without rows 2, 7 and 8
    assert _rows(handle) == [{"id": 7, "other": None}, {"id": 8, "other": None},
                             {"id": 9, "other": 9}]
    assert len(_views(con)) == 2 and len(con.created()) == 2
    # the view the first read left is still the view of the first vector
    assert len(_read(engine, lake, IDS, vector=lake.parts[:1], cache_key="v1")) == 9
    assert len(_read(engine, lake, IDS, vector=lake.parts, cache_key="v2")) == 7
    assert len(con.created()) == 2
    assert all(entry["ref_count"] == 0 for entry in _held(engine).values())


def test_an_interrupt_hands_the_views_back_too(lake, monkeypatch):
    """Ctrl-C is no ``Exception``.  A view left held by a query that was
    interrupted would never be dropped, nor the vector table it holds."""
    engine, con = _engine(lake)
    assert len(_read(engine, lake, IDS, vector=lake.parts, cache_key="k")) == 7
    assert len(_held(engine)) == 1

    def interrupted(*_args, **_kwargs):
        raise KeyboardInterrupt()

    monkeypatch.setattr(engine_duckdb, "apply_runtime_pragmas", interrupted)
    with pytest.raises(KeyboardInterrupt):
        _stream(engine, lake, IDS, vector=lake.parts, cache_key="k")
    with pytest.raises(KeyboardInterrupt):
        _stream(engine, lake, "SELECT amount FROM emp", vector=lake.parts, cache_key="k")
    monkeypatch.undo()
    assert _held(engine) == {} and _views(con) == []
    assert [entry["ref_count"] for entry in engine._tombstone_cache.snapshot()] == [0]
    assert len(_read(engine, lake, IDS, vector=lake.parts, cache_key="k")) == 7


def test_a_vector_table_its_cache_does_not_keep_is_not_held_by_a_view(lake):
    """With no idle time the vector cache holds a table for the length of a
    query.  A kept view over it would hold it for its own five minutes."""
    engine, con = _engine(lake)
    for _ in range(2):
        engine._tombstone_cache = ec.TombstoneCache(8, 0)
        assert len(_read(engine, lake, IDS, vector=lake.parts, cache_key="k")) == 7
        assert engine._tombstone_cache.snapshot() == []                # gone with its query
        assert _held(engine) == {} and _views(con) == []
        engine, con = _engine(lake)
    assert len(con.created()) == 2 and len(con.sent("DROP VIEW")) == 2
    # a table without a vector is kept as ever
    engine._tombstone_cache = ec.TombstoneCache(8, 0)
    for _ in range(2):
        assert len(_read(engine, lake, IDS)) == 10
    assert len(con.created()) == 3 and len(_held(engine)) == 1


def test_a_query_that_fails_gives_up_the_views_it_took(lake):
    engine, con = _engine(lake)
    assert len(_read(engine, lake, IDS)) == 10
    (view,) = _views(con)
    with pytest.raises(Exception):
        _read(engine, lake, "SELECT id / 'x' AS broken FROM emp")     # other columns: its own view
    with pytest.raises(Exception):
        _read(engine, lake, "SELECT id FROM emp WHERE id = 'x'")       # the kept view's columns
    assert _views(con) == [] and _held(engine) == {}
    assert len(_read(engine, lake, IDS)) == 10                         # made anew
    assert len(con.created()) == 3 and len(_views(con)) == 1


def test_a_read_that_fails_under_way_gives_up_its_views(lake):
    engine, con = _engine(lake)
    handle = _stream(engine, lake, IDS)

    class _Failing:
        schema = handle.reader.schema

        def __iter__(self):
            raise OSError("the file is gone")

        def close(self):
            pass

    real = handle.reader
    handle.reader = _Failing()
    with pytest.raises(OSError):
        list(handle.batches())
    real.close()
    assert _views(con) == [] and _held(engine) == {}
    assert len(_read(engine, lake, IDS)) == 10


def test_a_reader_that_stops_early_hands_its_view_back(lake):
    engine, con = _engine(lake)
    handle = _stream(engine, lake, IDS)
    batches = handle.batches()
    next(batches)
    batches.close()                                                    # the consumer has enough
    (view,) = _views(con)
    assert _held(engine)[view]["ref_count"] == 0 and _held(engine)[view]["broken"] is False
    handle = _stream(engine, lake, IDS)
    handle.close()                                                     # closed without a batch read
    assert _held(engine)[view]["ref_count"] == 0 and len(con.created()) == 1


@pytest.mark.parametrize("changes", [
    {"SUPERTABLE_DUCKDB_VIEW_CACHE_MAX": 0},
    {"SUPERTABLE_DUCKDB_VIEW_CACHE_TTL_SEC": 0},
], ids=["no place for a view", "no idle time"])
def test_switched_off_every_read_makes_its_view_and_drops_it(lake, changes):
    _settings(lake.monkeypatch, **changes)
    engine, con = _engine(lake)
    role = RbacViewDef(allowed_columns=["id"], where_clause="region = 'eu'")
    for _ in range(3):
        assert len(_read(engine, lake, IDS, vector=lake.parts, cache_key="k")) == 7
        assert len(_read(engine, lake, IDS, role=role)) == 6
        assert _views(con) == [] and _held(engine) == {}
    # One view a read, and over the rows of the role's table one more.
    assert len(con.created()) == 6 and len(con.sent("CREATE VIEW rbac_")) == 3
    assert len(con.sent("DROP VIEW")) == 9
    assert len(con.sent("CREATE TABLE rbac_")) == len(con.sent("DROP TABLE IF EXISTS rbac_")) == 3
    assert [entry["ref_count"] for entry in engine._tombstone_cache.snapshot()] == [0]


def test_no_more_views_are_held_than_the_cap(lake):
    _settings(lake.monkeypatch, SUPERTABLE_DUCKDB_VIEW_CACHE_MAX=3)
    engine, con = _engine(lake)
    queries = ["SELECT id FROM emp", "SELECT amount FROM emp", "SELECT region FROM emp",
               "SELECT id, amount FROM emp", "SELECT id, region FROM emp", "SELECT * FROM emp"]
    for _ in range(3):
        for query in queries:
            assert len(_read(engine, lake, query)) == 10
            assert len(_views(con)) <= 3 and len(_held(engine)) <= 3
    assert len(_views(con)) == 3
    assert len(con.created()) - len(con.sent("DROP VIEW")) == 3


def test_views_whose_texts_are_too_long_together_are_not_all_held(lake):
    """Three files a view here; the bound lets one view stay."""
    engine, con = _engine(lake)
    assert len(_read(engine, lake, IDS)) == 10
    one = _held(engine)[_views(con)[0]]["body_chars"]
    _settings(lake.monkeypatch, SUPERTABLE_DUCKDB_VIEW_CACHE_MAX_CHARS=one + 50)
    engine, con = _engine(lake)
    for _ in range(2):
        assert len(_read(engine, lake, IDS)) == 10
        assert len(_read(engine, lake, "SELECT amount FROM emp")) == 10
        assert len(_views(con)) == 1 and len(_held(engine)) == 1
    assert len(con.created()) == 4 and len(con.sent("DROP VIEW")) == 3
    # and a bound no view fits under keeps none beyond its query
    _settings(lake.monkeypatch, SUPERTABLE_DUCKDB_VIEW_CACHE_MAX_CHARS=10)
    engine, con = _engine(lake)
    for _ in range(2):
        assert len(_read(engine, lake, IDS)) == 10
        assert _views(con) == [] and _held(engine) == {}
    assert len(con.created()) == 2 and len(con.sent("DROP VIEW")) == 2


def test_the_engine_keeps_what_the_settings_say(lake):
    _settings(lake.monkeypatch, SUPERTABLE_DUCKDB_VIEW_CACHE_MAX=7,
              SUPERTABLE_DUCKDB_VIEW_CACHE_TTL_SEC=11,
              SUPERTABLE_DUCKDB_VIEW_CACHE_MAX_CHARS=1234)
    kept = engine_duckdb.DuckDBEngine()._kept_views
    assert (kept.capacity, kept.ttl_seconds, kept.max_chars) == (7, 11, 1234)
    assert (real_settings.SUPERTABLE_DUCKDB_VIEW_CACHE_MAX,
            real_settings.SUPERTABLE_DUCKDB_VIEW_CACHE_TTL_SEC,
            real_settings.SUPERTABLE_DUCKDB_VIEW_CACHE_MAX_CHARS) == (64, 300, 4 * 1024 * 1024)


def test_a_view_that_was_idle_too_long_is_made_anew(lake):
    engine, con = _engine(lake)
    clock = _Clock()
    engine._kept_views._time = clock
    assert len(_read(engine, lake, IDS)) == 10
    (idle,) = _views(con)
    clock.now += 299
    assert len(_read(engine, lake, IDS)) == 10
    assert len(con.created()) == 1
    clock.now += 301
    # a read of other columns: its own view, and the idle one goes
    assert len(_read(engine, lake, "SELECT amount FROM emp")) == 10
    assert con.sent("DROP VIEW") == [f"DROP VIEW IF EXISTS {idle};"] and len(_views(con)) == 1
    assert len(_read(engine, lake, IDS)) == 10
    assert len(con.created()) == 3


def test_the_row_id_asked_for_is_another_view(lake):
    engine, con = _engine(lake)
    plain = _read(engine, lake, "SELECT * FROM emp ORDER BY id")
    with_id = _read(engine, lake, "SELECT * FROM emp ORDER BY id", expose_rowid=True)
    assert "__rowid__" not in plain[0] and with_id[0]["__rowid__"] == 1
    assert "__rowid__" not in _read(engine, lake, "SELECT * FROM emp ORDER BY id")[0]
    assert len(con.created()) == 2


def test_an_empty_table_has_its_view_made_for_each_read(lake):
    engine, con = _engine(lake)
    for _ in range(2):
        assert _read(engine, lake, "SELECT count(*) AS n FROM emp", files=[]) == [{"n": 0}]
    assert len(con.created()) == 2 and _views(con) == [] and _held(engine) == {}


def test_a_materialised_reflection_is_not_kept(lake):
    _settings(lake.monkeypatch, SUPERTABLE_DUCKDB_MATERIALIZE="table")
    engine, con = _engine(lake)
    for _ in range(2):
        assert len(_read(engine, lake, IDS)) == 10
    assert _held(engine) == {} and _views(con) == []
    assert len(con.sent("CREATE TABLE st_")) == 2


def test_nothing_is_worked_out_for_a_roles_view_over_a_view_that_is_not_kept(lake, monkeypatch):
    """A read whose views are not kept (an object store's, a materialised
    reflection's) pays nothing for the keeping: the role's view is created as
    it always was, and its SELECT is not written a second time to look for it."""
    _settings(lake.monkeypatch, SUPERTABLE_DUCKDB_MATERIALIZE="table")
    engine, con = _engine(lake)
    asked = []
    real = engine_duckdb.rbac_view_select
    monkeypatch.setattr(engine_duckdb, "rbac_view_select",
                        lambda *args, **kwargs: asked.append(args) or real(*args, **kwargs))
    role = RbacViewDef(allowed_columns=["id"])
    for _ in range(2):
        assert len(_read(engine, lake, IDS, role=role)) == 10
    assert asked == [] and _held(engine) == {} and _views(con) == []
    # ... and over a kept view it is written, to find the role's view by
    _settings(lake.monkeypatch)
    engine, con = _engine(lake)
    for _ in range(2):
        assert len(_read(engine, lake, IDS, role=role)) == 10
    assert len(asked) == 2 and len(_held(engine)) == 2


def test_files_that_are_urls_are_never_kept(lake, monkeypatch):
    """A URL may be signed, and a signed URL differs with every read.  What
    is asked is whether a path is a URL, never whether it was signed."""
    engine, con = _engine(lake)
    urls = [f"https://store.example/bucket/emp/{name}.parquet?sig={name}" for name in "abc"]
    made = []
    real = engine_duckdb.create_reflection_view_with_presign_retry

    def local_view(con_, storage, name, files, cols, log_prefix="", **kwargs):
        # the store is not there: the view is made over the local files
        made.append(list(files))
        return real(con_, storage, name, lake.files, cols, log_prefix, **kwargs)

    monkeypatch.setattr(engine_duckdb, "create_reflection_view_with_presign_retry", local_view)
    monkeypatch.setattr(engine, "_ready_connection", lambda con_, temp_dir, paths: con_)
    for _ in range(2):
        assert len(_read(engine, lake, IDS, files=urls)) == 10
    assert made == [urls, urls] and _held(engine) == {} and _views(con) == []
    assert len(con.sent("DROP VIEW")) == 2


def test_a_vector_whose_parts_are_urls_keeps_no_view(lake, monkeypatch):
    engine, con = _engine(lake)
    monkeypatch.setattr(engine, "_reads_vector_from_a_store", lambda definition: False)
    parts = ["https://store.example/bucket/emp/tombstone/dv-1.parquet"]
    seen = {}
    real = engine_duckdb.tombstone_select

    def select(source, name, dv_table=None, parts=None, expose_rowid=False):
        seen["parts"] = parts
        return real(source, name, dv_table=None, parts=None, expose_rowid=expose_rowid)

    monkeypatch.setattr(engine_duckdb, "tombstone_select", select)
    monkeypatch.setattr(engine, "_ready_connection", lambda con_, temp_dir, paths: con_)
    engine._tombstone_cache = ec.TombstoneCache(0)
    assert len(_read(engine, lake, IDS, vector=parts, cache_key="k")) == 10
    assert seen["parts"] == parts and _held(engine) == {} and _views(con) == []


def test_a_connection_that_is_replaced_starts_with_no_view(lake):
    engine, con = _engine(lake)
    assert len(_read(engine, lake, IDS, vector=lake.parts, cache_key="k")) == 7
    assert len(_held(engine)) == 1
    engine._reset_connection()
    assert _held(engine) == {} and engine._tombstone_cache.snapshot() == []
    engine, con = _engine(lake)                                        # a new connection, recorded anew
    assert len(_read(engine, lake, IDS, vector=lake.parts, cache_key="k")) == 7
    assert len(con.created()) == 1 and len(_views(con)) == 1


def test_the_state_of_a_thread_is_reset_with_its_views(lake):
    engine, con = _engine(lake)
    assert len(_read(engine, lake, IDS)) == 10
    keeper = engine._kept_views
    engine_duckdb.reset_shared_duckdb_state()
    engine, con = _engine(lake)
    assert engine._kept_views is not keeper and _held(engine) == {}
    assert len(_read(engine, lake, IDS)) == 10 and len(con.created()) == 1


def test_another_thread_reads_through_the_view_this_one_left(lake):
    """The views are kept in a database, and a database is handed to
    whichever thread reads next (the pool): a thread's first read of a table
    another thread has read creates no view."""
    engine, con = _engine(lake)
    assert len(_read(engine, lake, IDS)) == 10
    seen = {}

    def other_thread():
        other = engine_duckdb.DuckDBEngine()
        seen["same registry"] = other._kept_views is engine._kept_views
        seen["rows"] = len(_read(other, lake, IDS))
        seen["held"] = len(other._kept_views.snapshot())

    thread = threading.Thread(target=other_thread)
    thread.start()
    thread.join()
    assert seen == {"same registry": True, "rows": 10, "held": 1}
    assert len(con.created()) == 1 and len(_held(engine)) == 1


def test_with_a_database_for_each_thread_each_thread_keeps_its_own_views(lake):
    _settings(lake.monkeypatch, SUPERTABLE_DUCKDB_POOL_ENABLED=False)
    engine, con = _engine(lake)
    assert len(_read(engine, lake, IDS)) == 10
    seen = {}
    # an engine's registry is that of the database its thread reads on, so
    # this thread's is taken here
    mine = engine._kept_views

    def other_thread():
        try:
            other = engine_duckdb.DuckDBEngine()
            seen["same registry"] = other._kept_views is mine
            seen["rows"] = len(_read(other, lake, IDS))
            seen["held"] = len(other._kept_views.snapshot())
        finally:
            engine_duckdb.reset_shared_duckdb_state()

    thread = threading.Thread(target=other_thread)
    thread.start()
    thread.join()
    assert seen == {"same registry": False, "rows": 10, "held": 1}
    assert len(_held(engine)) == 1


def test_a_query_cannot_name_a_view_that_was_kept(lake):
    """The kept view holds the table before any role's filter.  A query
    reaches a relation only by a table of its own snapshot: any other name
    is refused before the engine sees the statement."""
    engine, con = _engine(lake)
    role = RbacViewDef(allowed_columns=["id"], where_clause="region = 'apac'")
    assert [row["id"] for row in _read(engine, lake, IDS, role=role)] == [9, 10]
    below = next(name for name in _views(con) if ONE_VIEW.fullmatch(name))
    for query in (f"SELECT id FROM emp UNION ALL SELECT id FROM {below}",
                  f"SELECT id FROM emp WHERE id IN (SELECT id FROM {below})",
                  f"SELECT e.id FROM emp e JOIN main.{below} b ON e.id = b.id"):
        with pytest.raises(ValueError, match="not one this query was authorized to read"):
            _read(engine, lake, query, role=role)
    assert [row["id"] for row in _read(engine, lake, IDS, role=role)] == [9, 10]


QUERIES = [
    "SELECT * FROM emp ORDER BY id",
    "SELECT count(*) AS n, sum(amount) AS s FROM emp",
    "SELECT region, count(*) AS n FROM emp GROUP BY region ORDER BY region",
    "SELECT id FROM emp WHERE region = 'eu' AND amount > 30 ORDER BY id",
    "SELECT a.id, b.amount FROM emp a JOIN emp b ON a.id = b.id WHERE a.id < 4 ORDER BY a.id",
    "SELECT id FROM emp ORDER BY id DESC LIMIT 3",
    "SELECT id FROM emp WHERE amount IN (SELECT max(amount) FROM emp)",
]


@pytest.mark.parametrize("vector", [False, True], ids=["no vector", "vector"])
@pytest.mark.parametrize("role", [None, RbacViewDef(allowed_columns=["id", "amount", "region"],
                                                    where_clause="amount >= 30")],
                         ids=["no role", "role"])
def test_a_read_through_a_kept_view_returns_what_a_read_through_its_own_returns(lake, vector, role):
    kwargs = dict(role=role)
    if vector:
        kwargs.update(vector=lake.parts, cache_key="acme/emp/tombstone/v1")

    _settings(lake.monkeypatch, SUPERTABLE_DUCKDB_VIEW_CACHE_MAX=0)
    engine, con = _engine(lake)
    own = [_read(engine, lake, query, **kwargs) for query in QUERIES]
    assert _views(con) == []

    _settings(lake.monkeypatch)
    engine, con = _engine(lake)
    first = [_read(engine, lake, query, **kwargs) for query in QUERIES]
    created = len(con.created())
    again = [_read(engine, lake, query, **kwargs) for query in QUERIES]
    assert first == own and again == own
    assert len(con.created()) == created                               # every view was there
