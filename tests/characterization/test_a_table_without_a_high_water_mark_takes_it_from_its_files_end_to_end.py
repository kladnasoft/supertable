"""
A table whose snapshot records no row-id high-water mark takes the mark from
what it holds.

``test_row_ids_are_reserved_above_the_tables_high_water_mark_end_to_end.py``
says why no row may be given an id another row has: the deletion vector knows
rows by their id alone, and deleting one of two rows with one id hides both.
The snapshot's mark is what a write checks its reserved ids against.

A snapshot written before the mark existed has none, and the check was then
skipped: with the counter lost as well, an append to such a table numbered its
rows from 1 again.

    files: k = 1, 2, 3 with row ids 1, 2, 3      no mark, the counter key gone
    append of k = 4, 5                             row ids 1 and 2 again
    delete of k = 4                                k = 1 was gone with it

A delete on such a table recorded a mark of 0 for it, which said as little and
was believed as well.  A write that brings rows to a table without a mark (or
with one of 0 beside files) now asks the table's files and its deletion vector
for the greatest row id they hold, once: the mark it then records covers them.

The table without a mark is made here by publishing the snapshot again
without the field; the real writer and reader run over the hermetic fake
Redis.
"""
from __future__ import annotations

import os
import uuid
from unittest.mock import patch

import polars as pl
import pytest

from supertable import redis_keys as RK
from supertable.data_reader import DataReader, engine
from supertable.data_writer import DataWriter
from supertable.odata import row_identity
from supertable.redis_catalog import RedisCatalog
from supertable.simple_table import SimpleTable
from supertable.super_table import SuperTable

ORG = "kladna-soft"
ROLE = "superadmin"
T = "facts"


class Lake:
    def __init__(self):
        self.sup = f"nomark_{uuid.uuid4().hex[:10]}"
        SuperTable(self.sup, ORG)
        self.writer = DataWriter(super_name=self.sup, organization=ORG)
        self.catalog = self.writer.catalog
        self.key = RK.meta_rowid_seq(ORG, self.sup, T)
        self.writer.configure_table(role_name=ROLE, simple_name=T, max_memory_chunk_size=1024)

    def write(self, frame, keys=(), **kwargs):
        return self.writer.write(role_name=ROLE, simple_name=T, data=frame,
                                 overwrite_columns=list(keys), **kwargs)

    def delete(self, *keys):
        return self.write(pl.DataFrame({"k": list(keys)}), keys=["k"], delete_only=True)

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

    def mark(self):
        return row_identity.snapshot_watermark(self.snapshot())

    def forget_the_mark(self):
        """The snapshot as a library from before the mark left it."""
        leaf = RedisCatalog().get_leaf(ORG, self.sup, T)
        payload = dict(leaf["payload"])
        payload.pop(row_identity.WATERMARK_KEY, None)
        RedisCatalog().set_leaf_payload_cas(ORG, self.sup, T, payload, leaf["path"])
        assert self.mark() is None

    def lose_the_counter(self):
        self.catalog.r.delete(self.key)


def rows(keys, vals):
    return pl.DataFrame({"k": list(keys), "val": list(vals)})


@pytest.fixture
def lake():
    lake = Lake()
    lake.write(rows(["a", "b", "c"], ["a1", "b1", "c1"]))
    assert lake.ids() == {"a1": 1, "b1": 2, "c1": 3} and lake.mark() == 3
    lake.forget_the_mark()
    return lake


def asked_of_the_files():
    """How often a write asked the files for their row ids, for the length of a ``with``."""
    real, calls = DataWriter._greatest_rowid_held, []

    def spy(self, snapshot, lp=None):
        answer = real(self, snapshot, lp)
        calls.append(answer)
        return answer
    return patch.object(DataWriter, "_greatest_rowid_held", spy), calls


def test_an_append_after_a_lost_counter_is_numbered_above_what_the_files_hold(lake):
    lake.lose_the_counter()

    lake.write(rows(["x", "y"], ["x1", "y1"]))

    ids = lake.ids()
    assert len(set(ids.values())) == 5                       # x1 and y1 were given 1 and 2 again
    assert min(ids["x1"], ids["y1"]) > 3
    assert lake.mark() == max(ids.values())

    assert lake.delete("x")[3] == 1
    assert lake.vals() == ["a1", "b1", "c1", "y1"]           # a1 was gone with x1


def test_an_upsert_after_a_lost_counter_replaces_the_row_it_names_only(lake):
    lake.lose_the_counter()

    lake.write(rows(["b"], ["b2"]), keys=["k"])

    assert lake.vals() == ["a1", "b2", "c1"]
    assert lake.delete("b")[3] == 1
    assert lake.vals() == ["a1", "c1"]


def test_the_files_are_asked_once_and_the_mark_is_recorded(lake):
    lake.lose_the_counter()
    patched, calls = asked_of_the_files()
    with patched:
        lake.write(rows(["x"], ["x1"]))
        first = lake.mark()
        lake.write(rows(["y"], ["y1"]))
        ids = lake.ids()
        lake.delete("y")

    assert calls == [3]                                      # the first write alone
    assert first is not None and first > 3
    assert len(set(ids.values())) == 5 and ids["y1"] > ids["x1"] > 3
    assert lake.vals() == ["a1", "b1", "c1", "x1"]


def test_a_delete_first_and_then_an_append(lake):
    """The delete stores no row and asks nothing; it used to leave a mark of
    0 behind, which the append after it believed."""
    lake.lose_the_counter()
    patched, calls = asked_of_the_files()
    with patched:
        assert lake.delete("a")[3] == 1
        assert calls == [] and not lake.mark()
        lake.write(rows(["x", "y"], ["x1", "y1"]))

    assert calls == [3]
    ids = lake.ids()
    assert min(ids["x1"], ids["y1"]) > 3 and len(set(ids.values())) == 5
    assert lake.delete("x")[3] == 1
    assert lake.vals() == ["b1", "c1", "y1"]


def test_a_counter_that_was_not_lost_is_used_as_it_is(lake):
    lake.write(rows(["x", "y"], ["x1", "y1"]))

    ids = lake.ids()
    assert (ids["x1"], ids["y1"]) == (4, 5) and lake.mark() == 5
    assert int(lake.catalog.r.get(lake.key)) == 5            # one reservation


def test_a_row_id_the_vector_names_counts():
    """The vector is asked as well as the files: a new row given an id it
    names would be hidden by it, whether or not a file still holds a row of
    that id (this library takes the pairs of a file out with the file; a
    vector written by another need not have been)."""
    lake = Lake()
    lake.write(rows(["a", "b"], ["a1", "b1"]))
    lake.write(rows(["c", "d"], ["c1", "d1"]))               # row ids 3 and 4, in a file of their own
    lake.delete("d")
    snapshot = lake.snapshot()
    first_file_only = dict(snapshot, resources=[
        resource for resource in snapshot["resources"]
        if "a1" in pl.read_parquet(resource["file"])["val"].to_list()])
    assert len(first_file_only["resources"]) == 1 and snapshot.get("tombstone")

    assert lake.writer._greatest_rowid_held(snapshot) == 4
    assert lake.writer._greatest_rowid_held(first_file_only) == 4      # from the vector
    assert lake.writer._greatest_rowid_held(dict(first_file_only, tombstone=None)) == 2
    assert lake.writer._greatest_rowid_held(dict(snapshot, resources=[])) == 4
    assert lake.writer._greatest_rowid_held({"resources": []}) is None


def test_a_table_with_its_mark_is_not_asked_its_files():
    lake = Lake()
    patched, calls = asked_of_the_files()
    with patched:
        lake.write(rows(["a", "b"], ["a1", "b1"]))           # a first write: there is nothing to ask
        lake.write(rows(["c"], ["c1"]))
        lake.write(rows(["a"], ["a2"]), keys=["k"])
        lake.delete("b")

    assert calls == [] and lake.mark() == 4


def test_a_table_that_was_made_by_a_frame_without_rows_has_no_file_to_ask():
    lake = Lake()
    lake.write(pl.DataFrame({"k": pl.Series([], dtype=pl.Utf8), "val": pl.Series([], dtype=pl.Utf8)}))
    assert not lake.mark()
    patched, calls = asked_of_the_files()
    with patched:
        lake.write(rows(["a"], ["a1"]))

    assert calls == [] and lake.ids() == {"a1": 1} and lake.mark() == 1
