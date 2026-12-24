"""
Statistics that were lost are made again, over as many writes as it takes.

A table's statistics are one file, carried from write to write.  When a write
finds that file gone or unreadable, it reads the footers of the table's data
files again, as many as one write may (256 files, 512 MiB), and writes a new
one.  A table of more files than that was to be "described over several
writes".  It was not: from the second write on there was a statistics file
that could be read, so nothing looked for the files it had no row for.  A
table of 301 files stayed with 257 described until it was compacted, and a
table whose snapshot named no statistics at all was never described.

The snapshot now records how many files a write left without statistics
(``stats_files_not_described``), and a write that finds that number goes on
where the last one stopped.  (A table whose snapshot names no statistics at
all lost nothing; it is described by a compaction, as before.)

Run here with the bound set to 3 files, through the public writer.
"""
from __future__ import annotations

import uuid

import polars as pl
import pytest

import supertable.processing as processing
from supertable.data_reader import DataReader, engine
from supertable.data_writer import DataWriter
from supertable.redis_catalog import RedisCatalog
from supertable.simple_table import SimpleTable
from supertable.super_table import SuperTable
from tests.characterization.raw_files_oracle import ORG

ROLE = "superadmin"
T = "facts"
KEY = processing.STATS_NOT_DESCRIBED_KEY
FILES = 10


class Lake:
    def __init__(self):
        self.sup = f"again_{uuid.uuid4().hex[:10]}"
        self.super_table = SuperTable(self.sup, ORG)
        self.storage = self.super_table.storage
        self.writer = DataWriter(super_name=self.sup, organization=ORG)
        self.writer.configure_table(role_name=ROLE, simple_name=T, max_memory_chunk_size=1024,
                                    max_overlapping_files=10_000)             # nothing is merged
        self.next = 0

    def append(self, rows: int = 1):
        frame = pl.DataFrame({"k": list(range(self.next, self.next + rows)), "v": ["x"] * rows})
        self.next += rows
        return tuple(self.writer.write(role_name=ROLE, simple_name=T, data=frame, overwrite_columns=[]))

    def delete(self, *keys):
        return tuple(self.writer.write(role_name=ROLE, simple_name=T, data=pl.DataFrame({"k": list(keys)}),
                                       overwrite_columns=["k"], delete_only=True))

    def snapshot(self) -> dict:
        return SimpleTable(self.super_table, T).get_simple_table_snapshot()[0]

    def described(self) -> int:
        """How many of the table's files the statistics have a row for."""
        snapshot = self.snapshot()
        if not snapshot.get("stats_file"):
            return 0
        stats = processing.load_stats(snapshot["stats_file"], allow_cache=False)
        files = {resource["file"] for resource in snapshot["resources"]}
        return len(files & set(stats[processing.STATS_FILE_PATH_COL].unique().to_list()))

    def files(self) -> int:
        return len(self.snapshot()["resources"])

    def left(self):
        return self.snapshot().get(KEY)

    def lose_the_statistics(self) -> None:
        self.storage.delete(self.snapshot()["stats_file"])
        forget()

    def forget_that_there_were_statistics(self) -> None:
        """The snapshot as one that names no statistics at all."""
        leaf = RedisCatalog().get_leaf(ORG, self.sup, T)
        payload = dict(leaf["payload"], stats_file=None, stats_rows=0)
        RedisCatalog().set_leaf_payload_cas(ORG, self.sup, T, payload, leaf["path"])
        forget()

    def keys(self) -> list:
        frame, status, message = DataReader(
            super_name=self.sup, organization=ORG, query=f"SELECT k FROM {T} WHERE k >= 0 ORDER BY k",
        ).execute(role_name=ROLE, engine=engine.DUCKDB)
        assert str(status).endswith("OK"), message
        return frame["k"].to_list()


def forget():
    processing._STATS_CACHE.clear()
    processing.forget_stats_derived()


@pytest.fixture
def lake(monkeypatch):
    monkeypatch.setattr(processing, "_STATS_REBUILD_MAX_FILES", 3)
    forget()
    lake = Lake()
    for _ in range(FILES):
        lake.append()
    assert lake.files() == FILES and lake.described() == FILES and lake.left() is None
    yield lake
    forget()


def passes(monkeypatch) -> list:
    """How many files each pass over the statistics left, for the rest of the test."""
    real, seen = processing._rows_for_files_not_described, []

    def spy(*args, **kwargs):
        answer = real(*args, **kwargs)
        seen.append(answer[1])
        return answer
    monkeypatch.setattr(processing, "_rows_for_files_not_described", spy)
    return seen


def test_the_writes_that_follow_describe_the_rest(lake):
    lake.lose_the_statistics()

    lake.append()                                            # 3 files again, and its own
    assert (lake.files(), lake.described(), lake.left()) == (11, 4, 7)

    lake.append()                                            # was: its own, and no more for good
    assert (lake.described(), lake.left()) == (8, 4)
    lake.append()
    assert (lake.described(), lake.left()) == (12, 1)
    lake.append()
    assert (lake.files(), lake.described(), lake.left()) == (14, 14, None)
    assert lake.keys() == list(range(14))


def test_once_every_file_is_described_no_write_looks_again(lake, monkeypatch):
    lake.lose_the_statistics()
    for _ in range(4):
        lake.append()
    assert lake.left() is None
    seen = passes(monkeypatch)

    lake.append()
    lake.delete(0)

    assert seen == [] and lake.described() == lake.files()


def test_a_write_that_brings_no_file_describes_more_as_well(lake):
    lake.lose_the_statistics()
    lake.append(rows=3)                                      # keys 10, 11, 12 in one file
    assert (lake.described(), lake.left()) == (4, 7)

    assert lake.delete(11)[3] == 1                           # no file written, none removed

    assert (lake.files(), lake.described(), lake.left()) == (11, 7, 4)


def test_a_table_whose_snapshot_names_no_statistics_is_not_read_through_by_a_write(lake, monkeypatch):
    """As before: nothing was lost there, and a write does not start reading
    through a table that may be large.  (A compaction that rewrites a file
    describes what the statistics lack; one with nothing to do changes
    nothing.)"""
    lake.forget_that_there_were_statistics()
    assert lake.described() == 0
    seen = passes(monkeypatch)

    lake.append()
    lake.append()

    assert seen == [] and (lake.described(), lake.left()) == (2, None)
    assert lake.keys() == list(range(12))


def test_a_table_with_its_statistics_is_written_as_before(lake, monkeypatch):
    seen = passes(monkeypatch)

    lake.append()
    lake.delete(3)

    assert seen == [] and lake.left() is None and lake.described() == lake.files()


def test_a_compaction_describes_what_is_left_and_says_so(lake):
    lake.lose_the_statistics()
    lake.append()
    assert lake.left() == 7

    lake.writer.compact(role_name=ROLE, simple_name=T)

    assert lake.described() == lake.files() or lake.left() is not None
    for _ in range(4):
        lake.append()
    assert lake.described() == lake.files() and lake.left() is None


def test_a_failed_footer_is_left_for_later_writes_and_recovers(lake, monkeypatch):
    failed = lake.snapshot()["resources"][0]["file"]
    # Of the class: every test shares the storage object, and undoing a change
    # of a method on the object leaves a copy of the method there.
    store = type(lake.storage)
    original = store.read_bytes

    def failing(self, path):
        if path == failed:
            raise RuntimeError("injected transient footer failure")
        return original(self, path)

    lake.lose_the_statistics()
    monkeypatch.setattr(store, "read_bytes", failing)
    lake.append()
    # One selected footer failed and seven were not attempted. Its own file is
    # described, but the failed one must not be subtracted as if it were handled.
    assert (lake.files(), lake.described(), lake.left()) == (11, 3, 8)
    assert lake.keys() == list(range(11))

    monkeypatch.setattr(store, "read_bytes", original)
    lake.append()
    assert (lake.described(), lake.left()) == (7, 5)
    lake.append()
    assert (lake.described(), lake.left()) == (11, 2)
    lake.append()
    assert (lake.files(), lake.described(), lake.left()) == (14, 14, None)
    assert lake.keys() == list(range(14))
