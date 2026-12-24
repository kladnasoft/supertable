"""
A keyed write takes the same rows out of the table whichever way it finds
them, through the public writer.

An upsert, a delete by key and a write with ``newer_than`` find the rows they
replace in steps that are meant to be faster ways to one answer: the
statistics rule files out, this process's memory of small files rules more
out, and the rows are then matched by a join or, with
``SUPERTABLE_DUCKDB_WRITE_PROBE``, by one scan in DuckDB.  Each test here is a
table on which they gave different answers, taken from an independent review
of the write path; each runs in the four arrangements (files ruled out or
not, join or scan) and expects the one answer in all of them.

The mechanisms are tested beside the code:
``test_a_key_column_a_file_lacks_is_null_to_a_keyed_write.py``,
``test_write_pruning_takes_a_key_for_the_column_it_is.py``,
``test_the_scan_stands_in_for_the_join_only_where_they_agree.py``,
``test_newer_than_is_decided_by_the_files_that_hold_the_key.py``.
"""
from __future__ import annotations

import dataclasses
import datetime as dt
import importlib
import uuid

import polars as pl
import pytest

import supertable.processing as processing
from supertable.data_writer import DataWriter
from supertable.simple_table import SimpleTable
from supertable.super_table import SuperTable

# The tables here hold files of several types, which a writer that compares
# types no longer makes.
pytestmark = pytest.mark.usefixtures("every_frame_is_taken_as_it_is")

data_writer = importlib.import_module("supertable.data_writer")

ORG = "kladna-soft"
ROLE = "superadmin"
T = "facts"


class Lake:
    def __init__(self):
        self.sup = f"keyed_{uuid.uuid4().hex[:10]}"
        self.super_table = SuperTable(self.sup, ORG)
        self.storage = self.super_table.storage
        self.writer = DataWriter(super_name=self.sup, organization=ORG)
        self.writer.configure_table(role_name=ROLE, simple_name=T, max_memory_chunk_size=1024)   # nothing is merged

    def write(self, frame, keys=(), **options):
        if not isinstance(frame, pl.DataFrame):
            frame = pl.DataFrame(frame)
        return tuple(self.writer.write(role_name=ROLE, simple_name=T, data=frame,
                                       overwrite_columns=list(keys), **options))[2:]

    def rows(self, *columns) -> list:
        """The live rows, read from the table's files and its deletion vector
        (not through the SQL reader, which is not what is tested here)."""
        import io
        snapshot = SimpleTable(self.super_table, T).get_simple_table_snapshot()[0]
        dead = set()
        if snapshot.get("tombstone"):
            dead = set(processing.load_tombstone(
                snapshot["tombstone"], allow_cache=False, required=True)[processing.ROWID_COL].to_list())
        out = []
        for resource in snapshot["resources"]:
            frame = pl.read_parquet(io.BytesIO(self.storage.read_bytes(resource["file"])))
            for row in frame.iter_rows(named=True):
                if row.get(processing.ROWID_COL) not in dead:
                    out.append(tuple(row.get(column) for column in columns))
        return sorted(out, key=repr)


@pytest.fixture(params=["as it is", "nothing ruled out", "the scan", "the scan, nothing ruled out"])
def lake(request, hermetic_fakeredis, monkeypatch):
    """The four ways a keyed write can find its rows."""
    if "scan" in request.param:
        monkeypatch.setattr(processing, "settings", dataclasses.replace(
            processing.settings, SUPERTABLE_DUCKDB_WRITE_PROBE=True))
    if "nothing ruled out" in request.param:
        monkeypatch.setattr(data_writer, "prune_overlapping_files_by_stats", lambda files, *a, **k: files)
        monkeypatch.setattr(processing, "drop_files_without_incoming_keys", lambda files, *a, **k: files)
    processing._STATS_CACHE.clear()
    processing._TOMBSTONE_CACHE.clear()
    yield Lake()
    processing._STATS_CACHE.clear()
    processing._TOMBSTONE_CACHE.clear()


# ---------------------------------------------------------------------------
# A key column that an older file does not have
# ---------------------------------------------------------------------------

def _evolved(lake) -> None:
    """An older file without the column ``g``, and newer ones that have it."""
    lake.write({"k": [1, 2], "rev": [5, 5], "val": ["old1", "old2"]})
    lake.write(pl.DataFrame({"k": [7], "g": ["x"], "rev": [5], "val": ["new7"]}))


def test_an_upsert_of_a_null_key_replaces_the_row_of_the_older_file(lake):
    """It left ``(1, NULL, 'old1')`` beside the row it wrote."""
    _evolved(lake)

    done = lake.write(pl.DataFrame({"k": [1], "g": [None], "rev": [9], "val": ["upserted"]},
                                   schema_overrides={"g": pl.Utf8}), keys=["k", "g"])

    assert done == (1, 1)
    assert lake.rows("k", "g", "val") == [(1, None, "upserted"), (2, None, "old2"), (7, "x", "new7")]


def test_a_delete_of_a_null_key_deletes_it(lake):
    """It deleted nothing, and returned 0 rows deleted."""
    _evolved(lake)

    done = lake.write(pl.DataFrame({"k": [2], "g": [None]}, schema_overrides={"g": pl.Utf8}),
                      keys=["k", "g"], delete_only=True)

    assert done == (0, 1)
    assert lake.rows("k", "val") == [(1, "old1"), (7, "new7")]


def test_an_older_version_of_a_null_key_is_stale(lake):
    """Incoming rev 1 against the stored rev 5: it was let in beside it."""
    _evolved(lake)

    done = lake.write(pl.DataFrame({"k": [1, 2], "g": [None, None], "rev": [1, 9], "val": ["stale", "newer"]},
                                   schema_overrides={"g": pl.Utf8}), keys=["k", "g"], newer_than="rev")

    assert done == (1, 1)
    assert lake.rows("k", "val") == [(1, "old1"), (2, "newer"), (7, "new7")]


def test_a_key_column_of_no_type(lake):
    """``pl.DataFrame({"g": [None]})``: the write failed with a ``SchemaError``."""
    _evolved(lake)
    untyped = pl.DataFrame({"k": [1], "g": pl.Series([None], dtype=pl.Null), "rev": [9], "val": ["upserted"]})

    assert lake.write(untyped, keys=["k", "g"]) == (1, 1)
    assert lake.rows("k", "val") == [(1, "upserted"), (2, "old2"), (7, "new7")]


# ---------------------------------------------------------------------------
# A key column named like a struct's field
# ---------------------------------------------------------------------------

def test_a_key_named_like_the_path_of_a_structs_field(lake):
    """Column ``"s.x"`` (1, 2, 3) and after it a struct ``s`` whose field ``x``
    holds 1000 to 3000: the file was ruled out by the struct's bounds."""
    lake.write(pl.DataFrame({"s.x": [1, 2, 3], "s": [{"x": 1000}, {"x": 2000}, {"x": 3000}], "v": ["a", "b", "c"]}))
    lake.write(pl.DataFrame({"s.x": [50], "s": [{"x": 5}], "v": ["far"]}))

    assert lake.write(pl.DataFrame({"s.x": [2], "s": [{"x": 0}], "v": ["b2"]}), keys=["s.x"]) == (1, 1)
    assert lake.write(pl.DataFrame({"s.x": [3]}), keys=["s.x"], delete_only=True) == (0, 1)
    assert lake.rows("s.x", "v") == [(1, "a"), (2, "b2"), (50, "far")]


# ---------------------------------------------------------------------------
# Timestamps
# ---------------------------------------------------------------------------

T_NS = 1_704_110_400_000_000_000


def _zoned_ns(*values) -> pl.Series:
    return pl.Series(list(values), dtype=pl.Int64).cast(pl.Datetime("ns")).dt.replace_time_zone("UTC")


def test_keys_a_nanosecond_apart_with_a_zone(lake, monkeypatch):
    """A fine delete key can address an exact legacy value."""
    with monkeypatch.context() as legacy:
        legacy.setattr(data_writer, "_refuse_instants_no_read_returns", lambda _frame: None)
        lake.write(pl.DataFrame({"k": _zoned_ns(T_NS, T_NS + 1, T_NS + 10 ** 12), "v": ["T", "T+1ns", "far"]}))

    assert lake.write(pl.DataFrame({"k": _zoned_ns(T_NS + 1)}), keys=["k"], delete_only=True) == (0, 1)
    assert lake.rows("v") == [("T",), ("far",)]


def test_an_older_fine_version_does_not_delete_a_legacy_row(lake, monkeypatch):
    with monkeypatch.context() as legacy:
        legacy.setattr(data_writer, "_refuse_instants_no_read_returns", lambda _frame: None)
        lake.write(pl.DataFrame({"k": [1], "rev": _zoned_ns(T_NS + 900), "v": ["newer, already there"]}))

    done = lake.write(pl.DataFrame({"k": [1], "rev": _zoned_ns(T_NS + 500), "v": ["older, incoming"]}),
                      keys=["k"], newer_than="rev", delete_only=True)

    assert done == (0, 0)
    assert lake.rows("v") == [("newer, already there",)]


def test_a_newer_version_beside_a_file_of_another_unit_that_holds_another_key(lake):
    """Microseconds, and a file of milliseconds for key 99: compared as
    milliseconds, the row that was newer by 500 us was dropped as stale."""
    microseconds = lambda value: pl.Series([value], dtype=pl.Int64).cast(pl.Datetime("us"))
    lake.write(pl.DataFrame({"k": [1], "rev": microseconds(T_NS // 1000), "v": ["old"]}))
    lake.write(pl.DataFrame({"k": [99], "rev": pl.Series([T_NS // 10 ** 6], dtype=pl.Int64).cast(pl.Datetime("ms")),
                             "v": ["unrelated"]}))

    done = lake.write(pl.DataFrame({"k": [1], "rev": microseconds(T_NS // 1000 + 500), "v": ["incoming"]}),
                      keys=["k"], newer_than="rev")

    assert done == (1, 1)
    assert lake.rows("k", "v") == [(1, "incoming"), (99, "unrelated")]


def test_a_key_in_a_year_python_cannot_hold(lake):
    """The write raised ``OverflowError`` once the table had statistics."""
    year_10000 = pl.Series([253_402_300_800_000_000], dtype=pl.Int64).cast(pl.Datetime("us"))
    ordinary = pl.Series([dt.datetime(2024, 1, 1)], dtype=pl.Datetime("us"))
    lake.write(pl.DataFrame({"k": ordinary, "v": ["ordinary"]}))
    lake.write(pl.DataFrame({"k": year_10000, "v": ["far"]}))

    assert lake.write(pl.DataFrame({"k": year_10000, "v": ["far, again"]}), keys=["k"]) == (1, 1)
    assert lake.write(pl.DataFrame({"k": year_10000}), keys=["k"], delete_only=True) == (0, 1)
    assert lake.rows("v") == [("ordinary",)]


@pytest.mark.parametrize("stored, incoming", [
    (pl.Datetime("us"), pl.Datetime("us", "UTC")),
    (pl.Datetime("us", "UTC"), pl.Datetime("us")),
    (pl.Date, pl.Datetime("us", "UTC")),
])
def test_a_key_with_a_zone_against_one_without_is_refused_wherever_its_values_lie(lake, stored, incoming):
    """Which instant a time without a zone is depends on the zone it is read
    in, and the two are not compared.  Refused by the join when a file was
    opened, and let through when the statistics had ruled every file out:
    one table, two answers, by where the key happened to lie."""
    day = dt.datetime(2024, 1, 1)
    lake.write(pl.DataFrame({"k": pl.Series([day], dtype=pl.Datetime("us")).cast(stored), "v": ["old"]}))
    before = lake.rows("v")

    for moment in (day, dt.datetime(2031, 5, 5)):                    # in the file's range, and far outside it
        with pytest.raises(ValueError, match="cannot be matched as a key"):
            lake.write(pl.DataFrame({"k": pl.Series([moment], dtype=pl.Datetime("us")).cast(incoming), "v": ["new"]}),
                       keys=["k"])
    assert lake.rows("v") == before, "nothing was written"


def test_a_key_in_nanoseconds_against_files_in_microseconds(lake):
    """What a pandas timestamp is, written to a table of microseconds.  It was
    refused when a file was opened and let through otherwise; the two units
    are compared exactly now: T matches T, and T + 1 ns matches nothing."""
    nanoseconds = lambda *values: pl.Series(list(values), dtype=pl.Int64).cast(pl.Datetime("ns"))
    microseconds = lambda *values: pl.Series(list(values), dtype=pl.Int64).cast(pl.Datetime("us"))
    lake.write(pl.DataFrame({"k": microseconds(T_NS // 1000, T_NS // 1000 + 7), "v": ["T", "T+7us"]}))

    assert lake.write(pl.DataFrame({"k": nanoseconds(T_NS), "v": ["T again"]}), keys=["k"]) == (1, 1)
    assert lake.write(pl.DataFrame({"k": nanoseconds(T_NS + 1), "v": ["T+1ns"]}), keys=["k"]) == (1, 0)
    assert lake.write(pl.DataFrame({"k": nanoseconds(T_NS + 7000)}), keys=["k"], delete_only=True) == (0, 1)
    assert lake.write(pl.DataFrame({"k": nanoseconds(T_NS + 10 ** 15), "v": ["far"]}), keys=["k"]) == (1, 0)
    assert lake.rows("v") == [("T again",), ("T+1ns",), ("far",)]
    # and the other way round: a key in microseconds finds the row stored in nanoseconds
    assert lake.write(pl.DataFrame({"k": microseconds(T_NS // 1000)}), keys=["k"], delete_only=True) == (0, 1)
    assert lake.rows("v") == [("T+1ns",), ("far",)]


def test_a_date_against_a_timestamp_without_a_zone(lake):
    """A date is that day's midnight, to the engine that reads the table too."""
    lake.write(pl.DataFrame({"k": [dt.date(2024, 1, 1), dt.date(2024, 1, 2)], "v": ["first", "second"]}))

    midnight = pl.Series([dt.datetime(2024, 1, 2)], dtype=pl.Datetime("us"))
    noon = pl.Series([dt.datetime(2024, 1, 1, 12)], dtype=pl.Datetime("us"))
    assert lake.write(pl.DataFrame({"k": midnight}), keys=["k"], delete_only=True) == (0, 1)
    assert lake.write(pl.DataFrame({"k": noon}), keys=["k"], delete_only=True) == (0, 0)
    assert lake.rows("v") == [("first",)]


def test_a_zoned_key_under_another_zones_name(lake):
    """Stored as shown in Budapest, asked for as shown in UTC: the same
    instants.  The join refused the two, when a file was opened."""
    instant = lambda value, zone: pl.Series([value], dtype=pl.Int64).cast(
        pl.Datetime("us")).dt.replace_time_zone("UTC").dt.convert_time_zone(zone)
    us = T_NS // 1000
    lake.write(pl.DataFrame({"k": instant(us, "Europe/Budapest"), "v": ["old"]}))
    lake.write(pl.DataFrame({"k": instant(us + 10 ** 12, "Europe/Budapest"), "v": ["far"]}))

    assert lake.write(pl.DataFrame({"k": instant(us, "UTC"), "v": ["new"]}), keys=["k"]) == (1, 1)
    assert lake.write(pl.DataFrame({"k": instant(us + 5, "UTC"), "v": ["other"]}), keys=["k"]) == (1, 0)
    assert lake.write(pl.DataFrame({"k": instant(us + 10 ** 12, "UTC")}), keys=["k"], delete_only=True) == (0, 1)
    assert lake.rows("v") == [("new",), ("other",)]


def test_a_text_key_against_a_file_that_stores_it_as_categories(lake):
    """A file stores both as text.  It was refused, or let through beside the
    old row when the file had been ruled out."""
    lake.write(pl.DataFrame({"k": pl.Series(["a", "b"], dtype=pl.Categorical), "v": ["old a", "old b"]}))

    assert lake.write(pl.DataFrame({"k": ["b"], "v": ["new b"]}), keys=["k"]) == (1, 1)
    assert lake.write(pl.DataFrame({"k": ["zz"], "v": ["new zz"]}), keys=["k"]) == (1, 0)
    assert lake.rows("v") == [("new b",), ("new zz",), ("old a",)]
