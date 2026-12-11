"""
No row is given a row id that a row of the table already has.

A row's id comes from a counter in Redis (``reserve_rowids``, an INCRBY) and
stays with the row.  The deletion vector knows rows by that id alone, and so
does every read: two rows with one id are one row to a delete, and deleting
either hides both.

The counter is one key.  When it is lost (evicted, deleted, or Redis restored
from an older copy while the table's files are newer), it starts again at 1,
and the next writes handed out ids the table's rows already had.  A delete of
one of the new rows then took an old row out of every read as well.

The table's snapshot records the highest id ever reserved for it
(``rowid_high_watermark``).  A write whose block of ids is not above that
mark gives the block up and reserves another; when that one is not above the
mark either the counter was lost, and a block reaching past the mark is
reserved and its tail used, which leaves the counter where it belongs
(``DataWriter._reserve_rowids_above``, made of ``reserve_rowids`` alone).

Here the real writer and reader run over the hermetic fake Redis.
"""

from __future__ import annotations

import os
import threading
import uuid
from unittest.mock import patch

import polars as pl
import pytest

import supertable.processing as processing
from supertable import redis_keys as RK
from supertable.data_reader import DataReader, engine
from supertable.data_writer import DataWriter
from supertable.errors import RowIdCounterUnstableError
from supertable.odata import row_identity
from supertable.simple_table import SimpleTable
from supertable.super_table import SuperTable

ORG = "kladna-soft"
ROLE = "superadmin"
T = "facts"


class Lake:
    def __init__(self, **config):
        self.sup = f"rowid_{uuid.uuid4().hex[:10]}"
        SuperTable(self.sup, ORG)
        self.writer = DataWriter(super_name=self.sup, organization=ORG)
        self.catalog = self.writer.catalog
        self.key = RK.meta_rowid_seq(ORG, self.sup, T)
        if config:
            self.writer.configure_table(role_name=ROLE, simple_name=T, **config)

    def write(self, frame, keys=(), writer=None, **kwargs):
        return (writer or self.writer).write(role_name=ROLE, simple_name=T, data=frame,
                                             overwrite_columns=list(keys), **kwargs)

    def vals(self):
        frame, status, message = DataReader(
            super_name=self.sup, organization=ORG, query=f"SELECT * FROM {T}",
        ).execute(role_name=ROLE, engine=engine.DUCKDB)
        assert str(status).endswith("OK"), message
        return sorted(frame["val"].to_list())

    def snapshot(self):
        return SimpleTable(SuperTable(self.sup, ORG), T).get_simple_table_snapshot()[0]

    def ids(self):
        """val -> row id, of every row in the table's files."""
        out = {}
        for resource in self.snapshot()["resources"]:
            path = resource["file"]
            frame = pl.read_parquet(path if os.path.isabs(path) else os.path.join(os.getcwd(), path))
            for val, rowid in zip(frame["val"].to_list(), frame["__rowid__"].to_list()):
                assert val not in out
                out[val] = rowid
        return out

    def counter(self):
        return int(self.catalog.r.get(self.key) or 0)

    def mark(self):
        return row_identity.snapshot_watermark(self.snapshot())


def rows(keys, vals):
    return pl.DataFrame({"k": list(keys), "val": list(vals)})


@pytest.fixture
def lake():
    lake = Lake(max_memory_chunk_size=1024)                  # a file a write, none merged
    lake.write(rows(["a", "b", "c"], ["a1", "b1", "c1"]))
    assert lake.ids() == {"a1": 1, "b1": 2, "c1": 3} and lake.counter() == 3 and lake.mark() == 3
    return lake


def above(lake):
    """What ``_reserve_rowids_above`` was asked and answered, for the length of a ``with``."""
    real, calls = DataWriter._reserve_rowids_above, []

    def spy(self, simple_name, count, floor):
        answer = real(self, simple_name, count, floor)
        calls.append((count, floor, answer))
        return answer
    return patch.object(DataWriter, "_reserve_rowids_above", spy), calls


def reservations(lake):
    """How many ids each ``reserve_rowids`` asked for, for the length of a ``with``."""
    real, asked = lake.catalog.reserve_rowids, []

    def spy(org, sup, simple, count):
        asked.append(count)
        return real(org, sup, simple, count)
    return patch.object(lake.catalog, "reserve_rowids", spy), asked


@pytest.mark.parametrize("missing_part", [False, True])
def test_legacy_watermark_recovery_requires_all_live_objects(lake, missing_part):
    import supertable.data_writer as writer_module

    lake.write(rows(["d", "e"], ["d1", "e1"]))
    if missing_part:
        lake.write(rows(["b"], ["b1"]), keys=["k"], delete_only=True)
    leaf = lake.catalog.get_own_leaf(ORG, lake.sup, T)
    snapshot = leaf["payload"]
    snapshot.pop(row_identity.WATERMARK_KEY)
    lake.catalog.set_leaf_payload_cas(ORG, lake.sup, T, snapshot, leaf["path"])
    lake.catalog.r.delete(lake.key)

    module = processing if missing_part else writer_module
    path = (processing.tombstone_parts(snapshot["tombstone"])[0] if missing_part
            else snapshot["resources"][-1]["file"])
    read = module._read_parquet_safe

    def fail_one(file, *args, **kwargs):
        if file == path:
            raise OSError("temporary storage failure")
        return read(file, *args, **kwargs)

    processing._TOMBSTONE_CACHE.clear()
    with patch.object(module, "_read_parquet_safe", fail_one):
        with pytest.raises(RuntimeError, match="Cannot establish the row-id high-water mark"):
            lake.write(rows(["f"], ["f1"]))
    assert lake.catalog.get_own_leaf(ORG, lake.sup, T)["path"] == leaf["path"]

    assert lake.write(rows(["f"], ["f1"]))[2:] == (1, 0)
    ids = lake.ids()
    assert ids.pop("f1") > max(ids.values())
    assert ("b1" in lake.vals()) is (not missing_part)


# --------------------------------------------------------------------------
# The counter is lost
# --------------------------------------------------------------------------

def test_repeated_counter_resets_refuse_publication_and_allow_a_retry(lake):
    before = lake.catalog.get_own_leaf(ORG, lake.sup, T)
    reserve = lake.catalog.reserve_rowids

    def reset_before_reservation(*args):
        lake.catalog.r.delete(lake.key)
        return reserve(*args)

    incoming = rows(["x"], ["x1"])
    with patch.object(lake.catalog, "reserve_rowids", side_effect=reset_before_reservation) as retry:
        with pytest.raises(RowIdCounterUnstableError, match="high-water mark 3"):
            lake.write(incoming)
    assert retry.call_count == 6  # One before locking, then up to five during recovery.
    assert lake.catalog.get_own_leaf(ORG, lake.sup, T) == before
    assert lake.vals() == ["a1", "b1", "c1"]

    assert lake.write(incoming)[2:] == (1, 0)
    assert lake.ids() == {"a1": 1, "b1": 2, "c1": 3, "x1": 4}


def test_a_lost_counter_does_not_give_two_rows_one_id(lake):
    lake.catalog.r.delete(lake.key)                          # the counter key is gone
    patched, asked = reservations(lake)
    with patched, patch("supertable.data_writer.logger") as log:
        lake.write(rows(["x", "y"], ["x1", "y1"]))
    ids = lake.ids()
    assert len(set(ids.values())) == 5
    assert (ids["x1"], ids["y1"]) == (5, 6)                  # above every id the table has handed out
    assert lake.counter() == 6 and lake.mark() == 6          # and the counter is where it belongs
    # handed 1 and 2 before the lock; then 3 and 4, of which 3 is taken; then 5 and 6
    assert asked == [2, 2, 2]
    warned = [call.args[0] for call in log.warning.call_args_list]
    assert any("row-id counter" in said and "high-water mark 3" in said for said in warned)
    # deleting a new row hides that row and no other
    assert lake.write(rows(["x"], ["gone"]), keys=["k"], delete_only=True)[3] == 1
    assert lake.vals() == ["a1", "b1", "c1", "y1"]


def test_the_counter_is_back_where_it_belongs_for_the_writes_after(lake):
    lake.catalog.r.delete(lake.key)
    lake.write(rows(["x"], ["x1"]))
    patched, calls = above(lake)
    with patched:
        lake.write(rows(["y", "z"], ["y1", "z1"]))
    assert calls == []                                       # an ordinary write again: one reservation
    assert lake.ids() == {"a1": 1, "b1": 2, "c1": 3, "x1": 4, "y1": 5, "z1": 6}
    assert lake.counter() == 6 and lake.mark() == 6


def test_a_counter_from_an_older_copy_is_raised_past_the_mark(lake):
    for n in range(10):
        lake.write(rows([f"k{n}"], [f"more{n}"]))            # ids 4 to 13
    lake.catalog.r.set(lake.key, 1)                          # Redis as it was twelve rows ago
    with patch("supertable.data_writer.logger") as log:
        lake.write(rows(["x", "y", "z"], ["x1", "y1", "z1"]))    # handed 2 to 4, then 5 to 7
    ids = lake.ids()
    assert [ids[v] for v in ("x1", "y1", "z1")] == [14, 15, 16] and len(set(ids.values())) == 16
    assert lake.counter() == 16 and lake.mark() == 16
    warned = [call.args[0] for call in log.warning.call_args_list]
    assert any("row-id counter" in said and "high-water mark 13" in said for said in warned)


def test_an_upsert_after_a_lost_counter_replaces_the_row_it_names_only(lake):
    lake.catalog.r.delete(lake.key)
    assert lake.write(rows(["b", "x"], ["b2", "x1"]), keys=["k"])[2:] == (2, 1)
    assert lake.vals() == ["a1", "b2", "c1", "x1"]
    assert lake.write(rows(["x"], ["x2"]), keys=["k"])[2:] == (1, 1)
    assert lake.vals() == ["a1", "b2", "c1", "x2"]
    ids = lake.ids()                                         # the replaced rows are still in their files
    assert len(set(ids.values())) == len(ids) == 6


def test_a_block_that_overlaps_the_mark_is_given_up_whole(lake):
    """The counter is behind by one: the block handed out is 3 and 4, and 3 is taken.  Both are
    given up (4 is never used) and the next block, which the counter hands out above them, is
    above the mark: one more reservation."""
    lake.catalog.r.set(lake.key, 2)
    patched, asked = reservations(lake)
    with patched:
        lake.write(rows(["x", "y"], ["x1", "y1"]))
    ids = lake.ids()
    assert (ids["x1"], ids["y1"]) == (5, 6) and len(set(ids.values())) == 5
    assert lake.counter() == 6 and lake.mark() == 6 and asked == [2, 2]


# --------------------------------------------------------------------------
# No fault
# --------------------------------------------------------------------------

def test_an_ordinary_write_reserves_once(lake):
    patched, calls = above(lake)
    with patched:
        lake.write(rows(["d"], ["d1"]))
        lake.write(rows(["a"], ["a2"]), keys=["k"])
        lake.write(rows(["b"], ["gone"]), keys=["k"], delete_only=True)
    assert calls == []
    assert lake.counter() == 5 and lake.mark() == 5          # the delete reserved nothing


def test_a_delete_reserves_nothing_whatever_the_counter_says(lake):
    lake.catalog.r.delete(lake.key)
    patched, calls = above(lake)
    with patched:
        assert lake.write(rows(["a"], ["gone"]), keys=["k"], delete_only=True)[3] == 1
    assert calls == [] and lake.counter() == 0 and lake.mark() == 3
    lake.write(rows(["x"], ["x1"]))                          # the next insert finds the mark
    assert lake.ids()["x1"] == 4


def test_a_writer_that_reserved_before_another_committed_reserves_again(lake):
    """Ids are reserved before the table's lock is taken.  A second writer reserves after the
    first and commits before it: the first one's block is below the mark it then finds.  No
    fault, and nothing to warn about; the block is given up all the same, because a block below
    the mark cannot be told from one a lost counter handed out."""
    other = DataWriter(super_name=lake.sup, organization=ORG)
    real = lake.catalog.reserve_rowids
    nested = []

    def reserve_then_let_the_other_write(org, sup, simple, count):
        start = real(org, sup, simple, count)
        if not nested:
            nested.append(start)
            lake.write(rows(["o1", "o2"], ["other1", "other2"]), writer=other)
        return start

    patched, calls = above(lake)
    with patch.object(lake.catalog, "reserve_rowids", reserve_then_let_the_other_write), patched, \
            patch("supertable.data_writer.logger") as log:
        lake.write(rows(["x", "y"], ["x1", "y1"]))
    ids = lake.ids()
    assert nested == [4]                                     # the block that was given up: 4 and 5
    assert (ids["other1"], ids["other2"]) == (6, 7)
    assert (ids["x1"], ids["y1"]) == (8, 9) and len(set(ids.values())) == 7
    assert calls == [(2, 7, (8, False))]                     # one more reservation; the counter was not behind
    assert not [c for c in log.warning.call_args_list if "row-id counter" in c.args[0]]
    assert lake.counter() == 9 and lake.mark() == 9


def test_a_catalog_that_stands_in_needs_nothing_new(lake):
    """The second reservation is made with ``reserve_rowids``, which every catalog has."""
    assert not hasattr(lake.catalog, "reserve_rowids_above")
    lake.catalog.r.delete(lake.key)
    lake.write(rows(["x"], ["x1"]))
    assert lake.ids()["x1"] == 4                             # handed 1, then 2, then 3 and 4


def test_a_first_write_has_no_mark_to_look_at():
    lake = Lake()
    patched, calls = above(lake)
    with patched:
        lake.write(rows(["a"], ["a1"]))
    assert calls == [] and lake.ids() == {"a1": 1} and lake.mark() == 1


# --------------------------------------------------------------------------
# The reservation by itself
# --------------------------------------------------------------------------

class TestReservedAbove:

    @pytest.fixture
    def table(self):
        return Lake()

    def reserve(self, lake, count, floor):
        return lake.writer._reserve_rowids_above(T, count, floor)

    def test_a_counter_that_is_gone_ends_above_the_floor(self, table):
        assert self.reserve(table, 3, 100) == (101, True) and table.counter() == 103

    def test_a_counter_behind_the_floor_ends_above_it(self, table):
        table.catalog.r.set(table.key, 40)
        assert self.reserve(table, 5, 100) == (101, True) and table.counter() == 105

    def test_a_counter_reset_during_recovery_still_starts_above_the_floor(self, table):
        table.catalog.r.set(table.key, 40)
        reserve = table.catalog.reserve_rowids
        reset = False

        def reserve_and_reset(*args):
            nonlocal reset
            start = reserve(*args)
            if not reset:
                table.catalog.r.delete(table.key)
                reset = True
            return start

        with patch.object(table.catalog, "reserve_rowids", reserve_and_reset):
            assert self.reserve(table, 5, 100) == (101, True)
        assert table.counter() == 105

    def test_a_counter_just_behind_hands_out_a_block_that_reaches_the_floor(self, table):
        """The block is 98 to 100, not above the floor: the next one is, without any gap."""
        table.catalog.r.set(table.key, 97)
        assert self.reserve(table, 3, 100) == (101, True) and table.counter() == 103

    def test_a_block_that_reaches_past_the_floor_is_given_up_whole(self, table):
        """The block is 99 to 101: it starts under the floor, so none of it is used, and the
        block after it starts above."""
        table.catalog.r.set(table.key, 98)
        assert self.reserve(table, 3, 100) == (102, True) and table.counter() == 104

    def test_no_id_of_another_writer_is_used_when_a_block_reaches_past_the_floor(self, table):
        """The block is 99 to 101.  Another writer then reserves 102 to 111.  What this writer
        uses is its own next block, all of it: nothing of 102 to 111."""
        table.catalog.r.set(table.key, 98)
        real, theirs = table.catalog.reserve_rowids, []

        def reserve(org, sup, simple, count):
            start = real(org, sup, simple, count)
            if not theirs:
                theirs.append(real(org, sup, simple, 10))
            return start

        with patch.object(table.catalog, "reserve_rowids", reserve):
            start, behind = self.reserve(table, 3, 100)
        assert theirs == [102] and (start, behind) == (112, True) and table.counter() == 114

    def test_a_counter_at_the_floor_is_not_behind(self, table):
        table.catalog.r.set(table.key, 100)
        assert self.reserve(table, 5, 100) == (101, False) and table.counter() == 105

    def test_a_counter_above_the_floor_is_left_to_count(self, table):
        table.catalog.r.set(table.key, 250)
        assert self.reserve(table, 5, 100) == (251, False) and table.counter() == 255

    def test_no_floor_is_the_plain_reservation(self, table):
        assert self.reserve(table, 4, 0) == (1, False)
        assert table.catalog.reserve_rowids(ORG, table.sup, T, 2) == 5

    def test_a_reservation_by_another_writer_in_between_overlaps_nothing(self, table):
        """The counter is lost.  Between this writer's two reservations another writer takes ten
        ids.  The block that reaches past the floor is this writer's alone, and its tail is
        above the floor and above the other writer's ids."""
        real, theirs = table.catalog.reserve_rowids, []

        def reserve(org, sup, simple, count):
            start = real(org, sup, simple, count)
            if not theirs:                                   # right after the first of the two
                theirs.append(real(org, sup, simple, 10))    # another writer takes ten
            return start

        with patch.object(table.catalog, "reserve_rowids", reserve):
            start, behind = self.reserve(table, 3, 100)
        assert theirs == [4]                                 # theirs: 4 to 13, under the floor as well
        assert behind is True and start > 100
        assert start + 3 - 1 == table.counter()              # the tail of the last block

    def test_writers_at_once_get_blocks_of_their_own_above_the_floor(self, table):
        blocks, lock, start_together = [], threading.Lock(), threading.Barrier(8)

        def reserve(count):
            start_together.wait()
            start, _ = self.reserve(table, count, 1000)
            with lock:
                blocks.append(range(start, start + count))

        threads = [threading.Thread(target=reserve, args=(1 + n % 3,)) for n in range(8)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join()
        taken = [rowid for block in blocks for rowid in block]
        assert len(taken) == len(set(taken)) == sum(1 + n % 3 for n in range(8))
        assert min(taken) > 1000
