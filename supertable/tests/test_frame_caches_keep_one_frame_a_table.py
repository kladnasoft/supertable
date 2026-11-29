"""
The process keeps the latest statistics frame and the latest deletion vector
of each table, one of each.

Both are kept by ``_PathKeyedFrameCache`` under the folder their file is in,
and found again only by the file's whole path, so what is found is never
stale: a write makes a new file.  The files are filed by the hour
(``.../stats/year=/month=/day=/hour=/...``, likewise ``tombstone/``), and the
key was that folder, hour and all.  A table then had an entry for every hour
it was written in.  Nothing asks for a past hour's file again, so its frame
was dead weight until as many newer entries as the cap allows (64) had pushed
it out: for a process writing a few tables, mostly frames of hours gone by.

The key is the table's folder, without the hour folders.
"""
from __future__ import annotations

import os

import polars as pl
import pytest

os.environ.setdefault("SUPERTABLE_ORGANIZATION", "test_org")
os.environ.setdefault("SUPERTABLE_SUPERUSER_TOKEN", "test_token")

from supertable import processing as proc  # noqa: E402
from supertable.processing import _PathKeyedFrameCache  # noqa: E402


def frame(n):
    return pl.DataFrame({"n": [n]})


def at(table, hour, name, kind="tombstone", day=28):
    return f"org/sup/tables/{table}/{kind}/year=2026/month=11/day={day:02d}/hour={hour:02d}/{name}.parquet"


@pytest.fixture
def cache():
    return _PathKeyedFrameCache(lambda: 4)


def test_a_table_written_in_many_hours_has_one_entry(cache):
    for hour in range(24):
        cache.put(at("t", hour, f"v{hour}"), frame(hour))
    assert len(cache._entries) == 1
    assert cache.get(at("t", 23, "v23"))["n"][0] == 23       # the latest
    assert cache.get(at("t", 22, "v22")) is None             # an earlier one is not kept


def test_over_days_too(cache):
    cache.put(at("t", 23, "a", day=27), frame(1))
    cache.put(at("t", 0, "b", day=28), frame(2))
    assert len(cache._entries) == 1 and cache.get(at("t", 0, "b", day=28))["n"][0] == 2


def test_what_is_found_is_found_by_the_whole_path(cache):
    """Never by the table alone: another file of the table is another version."""
    cache.put(at("t", 5, "v1"), frame(1))
    assert cache.get(at("t", 5, "v2")) is None
    assert cache.get(at("t", 6, "v1")) is None
    assert cache.get(at("t", 5, "v1"))["n"][0] == 1


def test_tables_do_not_share_an_entry(cache):
    cache.put(at("orders", 5, "v1"), frame(1))
    cache.put(at("orders_archive", 5, "v1"), frame(2))
    cache.put(at("orders", 5, "v1", kind="stats"), frame(3))  # another artifact of the same table
    assert len(cache._entries) == 3
    assert cache.get(at("orders", 5, "v1"))["n"][0] == 1
    assert cache.get(at("orders_archive", 5, "v1"))["n"][0] == 2


def test_the_cap_counts_tables_not_hours(cache):
    for table in ("a", "b", "c", "d"):
        for hour in range(6):
            cache.put(at(table, hour, f"v{hour}"), frame(hour))
    assert len(cache._entries) == 4
    for table in ("a", "b", "c", "d"):                       # every table's latest is still there
        assert cache.get(at(table, 5, "v5")) is not None
    cache.put(at("e", 0, "v0"), frame(0))                    # a fifth table: the least recently used goes
    assert len(cache._entries) == 4 and cache.get(at("a", 5, "v5")) is None


def test_a_file_that_is_not_filed_by_the_hour_is_kept_as_it_was(cache):
    cache.put("org/sup/tables/t/tombstone/v1.parquet", frame(1))
    assert cache.get("org/sup/tables/t/tombstone/v1.parquet")["n"][0] == 1
    cache.put(at("t", 3, "v2"), frame(2))                    # the same table, filed by the hour since
    assert len(cache._entries) == 1 and cache.get("org/sup/tables/t/tombstone/v1.parquet") is None


def test_a_folder_that_only_looks_like_an_hour_is_left_alone(cache):
    cache.put("org/sup/tables/year=2026/tombstone/v1.parquet", frame(1))
    cache.put("org/sup/tables/year=2027/tombstone/v1.parquet", frame(2))
    assert len(cache._entries) == 2                          # two tables, named like that


def test_windows_separators(cache):
    cache.put(r"org\sup\tables\t\tombstone\year=2026\month=11\day=28\hour=01\a.parquet", frame(1))
    cache.put(r"org\sup\tables\t\tombstone\year=2026\month=11\day=28\hour=02\b.parquet", frame(2))
    if os.sep == "\\":
        assert len(cache._entries) == 1


def test_the_vector_of_several_parts_is_under_its_table_too():
    """``_parts_cache_key`` files a vector of several parts under the folder of its last part."""
    parts_then = [at("t", 1, "a"), at("t", 1, "b")]
    parts_now = parts_then + [at("t", 2, "c")]
    cache = _PathKeyedFrameCache(lambda: 4)
    cache.put(proc._parts_cache_key(parts_then), frame(1))
    cache.put(proc._parts_cache_key(parts_now), frame(2))
    assert len(cache._entries) == 1
    assert cache.get(proc._parts_cache_key(parts_now))["n"][0] == 2
    assert cache.get(proc._parts_cache_key(parts_then)) is None


def test_the_two_caches_of_the_process_are_such_caches():
    assert isinstance(proc._TOMBSTONE_CACHE, _PathKeyedFrameCache)
    assert isinstance(proc._STATS_CACHE, _PathKeyedFrameCache)
