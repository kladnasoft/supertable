"""
A drain keeps the pairs of the deletion vector it did not take out.

The deletion vector is pairs ``(__file__, __rowid__)``.  A drain
(``compact_tombstones``) rewrites the files the pairs name without the rows
the pairs name, and its callers then cleared the table's pointer to the
vector: every dead row was gone from the disk.

That holds when each pair names the file its row is in, which is how the
writer makes them: it drains before it merges small files, and it makes a
pair from the row as it reads it from its file.  It does not hold for a pair
that names a file the table no longer has (files merged by something that did
not drain first), whose row is in another file, hidden from reads only by the
vector, which knows rows by their id alone.  The drain found no file to
rewrite for such a pair, the caller cleared the pointer, and the row came
back.

So the drain says which pairs it did not take out (*left_out*), and the
caller keeps those as the table's vector (``undrained_vector``):

  * a pair that names a file the snapshot does not list stays as it is;
  * a pair whose row is not in the live file it names stays under
    ``TOMBSTONE_NO_FILE``.  Kept under the file's name it would be counted
    against the file: ``reclaim_fully_dead_files`` drops a file once the
    vector names as many of its rows as it has;
  * when the drain took nothing out, the vector and the pointer are the ones
    they were, and nothing is written;
  * for every table whose pairs name the file their row is in, nothing is
    left and the pointer is cleared as it always was.
"""
from __future__ import annotations

import os
from pathlib import Path
from typing import Dict, List, Tuple
from unittest.mock import patch

import polars as pl
import pyarrow.parquet as pq
import pytest

os.environ.setdefault("SUPERTABLE_ORGANIZATION", "test_org")
os.environ.setdefault("SUPERTABLE_SUPERUSER_TOKEN", "test_token")

from supertable import processing as proc  # noqa: E402
from supertable.processing import (  # noqa: E402
    ROWID_COL,
    TOMBSTONE_FILE_COL,
    TOMBSTONE_NO_FILE,
    compact_tombstones,
    reclaim_fully_dead_files,
    undrained_vector,
)
from supertable.storage.local_storage import LocalStorage  # noqa: E402
from supertable.utils.profiler import Profiler  # noqa: E402


@pytest.fixture
def data_dir(tmp_path):
    d = str(tmp_path / "warehouse" / "orders" / "data")
    os.makedirs(d, exist_ok=True)
    return d


@pytest.fixture
def tombstone_dir(tmp_path):
    return str(tmp_path / "warehouse" / "orders" / "tombstone")


@pytest.fixture(autouse=True)
def storage():
    proc._storage = None
    local = LocalStorage()
    with patch.object(proc, "get_storage", return_value=local):
        yield local
    proc._storage = None


def a_file(data_dir: str, name: str, rowids: List[int], with_rowids: bool = True) -> Dict:
    frame = pl.DataFrame({"v": [f"{name}-{r}" for r in rowids]})
    if with_rowids:
        frame = frame.with_columns(pl.Series(ROWID_COL, rowids, dtype=pl.Int64))
    path = os.path.join(data_dir, name)
    pq.write_table(frame.to_arrow(), path)
    return {"file": path, "file_size": os.path.getsize(path), "rows": len(rowids)}


def vector(pairs: List[Tuple[str, int]]) -> pl.DataFrame:
    return pl.DataFrame(
        {TOMBSTONE_FILE_COL: [f for f, _ in pairs], ROWID_COL: [r for _, r in pairs]},
        schema={TOMBSTONE_FILE_COL: pl.Utf8, ROWID_COL: pl.Int64})


def pairs_of(frames) -> List[Tuple[str, int]]:
    if frames is None:
        return []
    if isinstance(frames, pl.DataFrame):
        frames = [frames]
    out = []
    for frame in frames:
        out.extend(zip(frame[TOMBSTONE_FILE_COL].to_list(), frame[ROWID_COL].to_list()))
    return sorted(out)


def reads(monkeypatch) -> List[str]:
    real, seen = proc._read_parquet_safe, []

    def spy(path, *args, **kwargs):
        seen.append(path)
        return real(path, *args, **kwargs)
    monkeypatch.setattr(proc, "_read_parquet_safe", spy)
    return seen


def drain(snapshot, dv, data_dir, left):
    return compact_tombstones(snapshot=snapshot, tombstone_df=dv, data_dir=data_dir,
                              compression_level=1, left_out=left)


def rows_in(resources) -> List[int]:
    out = []
    for resource in resources:
        out.extend(pl.read_parquet(resource["file"])[ROWID_COL].to_list())
    return sorted(out)


# ---------------------------------------------------------------------------
# What the drain leaves
# ---------------------------------------------------------------------------

class TestWhatTheDrainLeaves:

    def test_nothing_when_every_pair_names_the_file_its_row_is_in(self, data_dir):
        f0, f1 = a_file(data_dir, "f0.parquet", [1, 2, 3]), a_file(data_dir, "f1.parquet", [10, 11])
        left: list = []
        removed, new, sunset = drain({"resources": [f0, f1]}, vector([(f0["file"], 2), (f1["file"], 10)]),
                                     data_dir, left)
        assert removed == 2 and sunset == {f0["file"], f1["file"]}
        assert left == [] and rows_in(new) == [1, 3, 11]

    def test_the_vector_is_partitioned_once_for_many_files(self, data_dir, monkeypatch):
        f0 = a_file(data_dir, "f0.parquet", [1, 2, 3])
        f1 = a_file(data_dir, "f1.parquet", [10, 11])
        calls = 0
        real = pl.DataFrame.partition_by

        def counted(frame, *args, **kwargs):
            nonlocal calls
            if args[:1] == (TOMBSTONE_FILE_COL,):
                calls += 1
            return real(frame, *args, **kwargs)

        monkeypatch.setattr(pl.DataFrame, "partition_by", counted)
        left: list = []
        removed, new, sunset = drain(
            {"resources": [f0, f1]},
            vector([(f0["file"], 2), (f1["file"], 10)]), data_dir, left,
        )

        assert calls == 1
        assert removed == 2 and sunset == {f0["file"], f1["file"]}
        assert left == [] and rows_in(new) == [1, 3, 11]

    def test_a_pair_that_names_a_file_the_snapshot_does_not_list(self, data_dir, monkeypatch):
        """The row is somewhere else: in the file the named one was merged into."""
        merged = a_file(data_dir, "merged.parquet", [1, 2, 3, 4])
        gone = os.path.join(data_dir, "merged-away.parquet")
        seen, left = reads(monkeypatch), []
        removed, new, sunset = drain({"resources": [merged]}, vector([(gone, 2), (gone, 3)]), data_dir, left)
        assert (removed, new, sunset) == (0, [], set())
        assert seen == []                                    # nothing is read for it
        assert pairs_of(left) == [(gone, 2), (gone, 3)]      # kept as they are

    def test_a_row_that_is_not_in_the_live_file_its_pair_names(self, data_dir):
        f0, f1 = a_file(data_dir, "f0.parquet", [1, 2, 3]), a_file(data_dir, "f1.parquet", [10, 11])
        left: list = []
        removed, new, sunset = drain(
            {"resources": [f0, f1]}, vector([(f0["file"], 2), (f0["file"], 11), (f0["file"], 99)]), data_dir, left)
        assert removed == 1 and sunset == {f0["file"]} and rows_in(new) == [1, 3]
        # 11 is in f1 and 99 is nowhere: neither is named after a file any more
        assert pairs_of(left) == [(TOMBSTONE_NO_FILE, 11), (TOMBSTONE_NO_FILE, 99)]

    def test_a_row_id_that_is_in_the_file_twice_does_not_make_up_for_one_that_is_not(self, data_dir):
        """Two rows of the file have row id 2 (a table whose row-id counter was once lost).  The
        vector names 2 and 99: two rows are taken out, as many as the pairs, and 99 is in no
        file.  Counted, nothing would be left; looked for id by id, 99 is."""
        frame = pl.DataFrame({"v": ["a", "b", "c"], ROWID_COL: pl.Series([1, 2, 2], dtype=pl.Int64)})
        path = os.path.join(data_dir, "twice.parquet")
        pq.write_table(frame.to_arrow(), path)
        twice = {"file": path, "file_size": os.path.getsize(path), "rows": 3}
        left: list = []
        removed, new, sunset = drain({"resources": [twice]}, vector([(path, 2), (path, 99)]), data_dir, left)
        assert removed == 2 and sunset == {path} and rows_in(new) == [1]
        assert pairs_of(left) == [(TOMBSTONE_NO_FILE, 99)]

    def test_a_file_none_of_whose_pairs_is_in_it_is_not_rewritten(self, data_dir):
        f0 = a_file(data_dir, "f0.parquet", [1, 2, 3])
        left: list = []
        removed, new, sunset = drain({"resources": [f0]}, vector([(f0["file"], 7), (f0["file"], 8)]), data_dir, left)
        assert (removed, new, sunset) == (0, [], set())
        assert pairs_of(left) == [(TOMBSTONE_NO_FILE, 7), (TOMBSTONE_NO_FILE, 8)]

    def test_a_file_without_row_ids_holds_no_row_a_pair_can_name(self, data_dir):
        old = a_file(data_dir, "old.parquet", [1, 2], with_rowids=False)
        left: list = []
        removed, new, sunset = drain({"resources": [old]}, vector([(old["file"], 1)]), data_dir, left)
        assert (removed, new, sunset) == (0, [], set())
        assert pairs_of(left) == [(TOMBSTONE_NO_FILE, 1)]

    def test_a_pair_with_no_file_name_at_all(self, data_dir):
        f0 = a_file(data_dir, "f0.parquet", [1, 2])
        dv = pl.DataFrame({TOMBSTONE_FILE_COL: [None, f0["file"]], ROWID_COL: [5, 1]},
                          schema={TOMBSTONE_FILE_COL: pl.Utf8, ROWID_COL: pl.Int64})
        left: list = []
        removed, new, _ = drain({"resources": [f0]}, dv, data_dir, left)
        assert removed == 1 and rows_in(new) == [2]
        assert pairs_of(left) == [(TOMBSTONE_NO_FILE, 5)]

    def test_the_pairs_left_and_the_rows_taken_out_are_the_whole_vector(self, data_dir):
        f0, f1 = a_file(data_dir, "f0.parquet", [1, 2, 3]), a_file(data_dir, "f1.parquet", [10, 11, 12])
        gone = os.path.join(data_dir, "gone.parquet")
        dv = vector([(f0["file"], 1), (f0["file"], 50), (f1["file"], 12), (gone, 60), (gone, 2)])
        left, prof = [], Profiler()
        removed, new, _ = compact_tombstones(
            snapshot={"resources": [f0, f1]}, tombstone_df=dv, data_dir=data_dir, compression_level=1,
            profiler=prof, left_out=left)
        assert removed == 2 and removed + sum(f.height for f in left) == dv.height
        assert prof.emit_counts()["tombstone_rows_left"] == 3
        # row 2 is still in a file, and still named by the vector
        assert rows_in(new) == [2, 3, 10, 11] and (gone, 2) in pairs_of(left)

    def test_the_frames_left_have_the_vectors_columns_and_types(self, data_dir):
        f0 = a_file(data_dir, "f0.parquet", [1, 2])
        dv = pl.DataFrame({TOMBSTONE_FILE_COL: [f0["file"], "gone"], ROWID_COL: [9, 4]},
                          schema={TOMBSTONE_FILE_COL: pl.Utf8, ROWID_COL: pl.Int32})
        left: list = []
        drain({"resources": [f0]}, dv, data_dir, left)
        assert len(left) == 2
        for frame in left:
            assert frame.schema == {TOMBSTONE_FILE_COL: pl.Utf8, ROWID_COL: pl.Int64}

    def test_without_the_list_the_drain_is_the_one_it_was(self, data_dir):
        f0 = a_file(data_dir, "f0.parquet", [1, 2, 3])
        gone = os.path.join(data_dir, "gone.parquet")
        removed, new, sunset = compact_tombstones(
            snapshot={"resources": [f0]}, tombstone_df=vector([(f0["file"], 2), (f0["file"], 9), (gone, 3)]),
            data_dir=data_dir, compression_level=1)
        assert removed == 1 and sunset == {f0["file"]} and rows_in(new) == [1, 3]

    def test_an_empty_vector_leaves_nothing(self, data_dir):
        left: list = []
        assert drain({"resources": []}, vector([]), data_dir, left) == (0, [], set())
        assert drain({"resources": []}, None, data_dir, left) == (0, [], set())
        assert left == []


# ---------------------------------------------------------------------------
# The vector that is left
# ---------------------------------------------------------------------------

class TestTheVectorThatIsLeft:

    def test_nothing_left_is_no_vector(self, tombstone_dir):
        assert undrained_vector([], tombstone_dir, 1) == (None, None)
        assert undrained_vector(None, tombstone_dir, 1) == (None, None)
        assert undrained_vector([vector([])], tombstone_dir, 1) == (None, None)
        assert not os.path.exists(tombstone_dir)             # and no file

    def test_the_pairs_left_are_written_as_one_part(self, tombstone_dir):
        left = [vector([("gone-a", 4), ("gone-a", 5)]), vector([(TOMBSTONE_NO_FILE, 9)])]
        with patch.object(proc.logging, "warning") as warned:
            parts, frame = undrained_vector(left, tombstone_dir, 1)
        assert isinstance(parts, list) and len(parts) == 1
        written = pl.read_parquet(parts[0])
        assert pairs_of(written) == pairs_of(frame) == [("", 9), ("gone-a", 4), ("gone-a", 5)]
        assert written.schema == {TOMBSTONE_FILE_COL: pl.Utf8, ROWID_COL: pl.Int64}
        # where every part of a vector goes: under the hour it was written in
        relative = Path(parts[0]).relative_to(tombstone_dir).parts
        assert [p.split("=")[0] for p in relative[:-1]] == ["year", "month", "day", "hour"]
        (said,), _ = warned.call_args                         # and the operator is told
        assert "3 row(s) of the deletion vector were not where" in said and parts[0] in said

    def test_a_row_id_is_in_it_once(self, tombstone_dir):
        parts, frame = undrained_vector(
            [vector([("gone-a", 4)]), vector([(TOMBSTONE_NO_FILE, 4), ("gone-b", 6)])], tombstone_dir, 1)
        assert sorted(frame[ROWID_COL].to_list()) == [4, 6]

    def test_a_pair_without_a_row_id_names_no_row_and_is_not_kept(self, tombstone_dir):
        nameless = pl.DataFrame({TOMBSTONE_FILE_COL: ["gone", "gone"], ROWID_COL: [None, 4]},
                                schema={TOMBSTONE_FILE_COL: pl.Utf8, ROWID_COL: pl.Int64})
        parts, frame = undrained_vector([nameless], tombstone_dir, 1)
        assert pairs_of(frame) == [("gone", 4)] and pairs_of(pl.read_parquet(parts[0])) == [("gone", 4)]
        assert undrained_vector([nameless.head(1)], tombstone_dir, 1) == (None, None)

    def test_what_is_written_is_counted_by_the_callers_profiler(self, tombstone_dir):
        prof = Profiler()
        undrained_vector([vector([("gone", 1)])], tombstone_dir, 1, profiler=prof)
        assert prof.emit_counts().get("files_written") == 1

    @pytest.mark.parametrize("pointer", [["tombstone/part-1.parquet", "tombstone/part-2.parquet"],
                                         "tombstone/one-legacy-file.parquet"])
    def test_a_drain_that_took_nothing_out_leaves_the_vector_and_the_pointer_it_had(self, tombstone_dir, pointer):
        was = vector([("gone", 1), (TOMBSTONE_NO_FILE, 2), ("gone", 3)])
        left = [vector([("gone", 3), ("gone", 1)]), vector([(TOMBSTONE_NO_FILE, 2)])]
        got_pointer, got_frame = undrained_vector(left, tombstone_dir, 1, drained=was, pointer=pointer)
        assert got_pointer is pointer and got_frame is was
        assert not os.path.exists(tombstone_dir)             # nothing was written

    def test_what_is_left_is_the_vector_the_table_had_before_the_write_that_drained(self, tombstone_dir):
        """A write adds its own pairs, drains them, and what stays is what was there before:
        that file is the table's vector again, and none is written."""
        before = vector([("gone", 1), (TOMBSTONE_NO_FILE, 2)])
        before_pointer = ["tombstone/kept.parquet"]
        drained = vector([("gone", 1), (TOMBSTONE_NO_FILE, 2), ("f0.parquet", 7), ("f0.parquet", 8)])
        left = [vector([("gone", 1)]), vector([(TOMBSTONE_NO_FILE, 2)])]
        got_pointer, got_frame = undrained_vector(
            left, tombstone_dir, 1, drained=drained, pointer=["tombstone/kept.parquet", "tombstone/delta.parquet"],
            earlier=before, earlier_pointer=before_pointer)
        assert got_pointer is before_pointer and got_frame is before
        assert not os.path.exists(tombstone_dir)

    def test_an_earlier_vector_that_is_not_what_is_left_is_not_taken(self, tombstone_dir):
        before = vector([("gone", 1), ("f0.parquet", 5)])           # 5 was drained by this write too
        drained = vector([("gone", 1), ("f0.parquet", 5), ("f0.parquet", 7)])
        parts, frame = undrained_vector(
            [vector([("gone", 1)])], tombstone_dir, 1, drained=drained, pointer=["tombstone/now.parquet"],
            earlier=before, earlier_pointer=["tombstone/before.parquet"])
        assert parts not in (["tombstone/now.parquet"], ["tombstone/before.parquet"])
        assert pairs_of(frame) == [("gone", 1)] and os.path.exists(parts[0])

    @pytest.mark.parametrize("earlier", [
        None,
        pl.DataFrame({ROWID_COL: [1]}, schema={ROWID_COL: pl.Int64}),           # a frame without file names
    ])
    def test_an_earlier_vector_that_cannot_be_compared_is_not_taken(self, tombstone_dir, earlier):
        parts, _ = undrained_vector([vector([("gone", 1)])], tombstone_dir, 1,
                                    earlier=earlier, earlier_pointer=["tombstone/before.parquet"])
        assert parts != ["tombstone/before.parquet"] and os.path.exists(parts[0])

    def test_a_pair_that_was_renamed_is_written_down(self, tombstone_dir):
        """The same row ids under another file name are not the same vector."""
        was = vector([("f0.parquet", 7)])
        parts, frame = undrained_vector([vector([(TOMBSTONE_NO_FILE, 7)])], tombstone_dir, 1,
                                        drained=was, pointer=["tombstone/part-1.parquet"])
        assert parts != ["tombstone/part-1.parquet"] and pairs_of(frame) == [(TOMBSTONE_NO_FILE, 7)]
        assert pairs_of(pl.read_parquet(parts[0])) == [(TOMBSTONE_NO_FILE, 7)]

    def test_a_vector_some_of_which_was_taken_out_is_written_down(self, tombstone_dir):
        was = vector([("gone", 1), ("f0.parquet", 2)])
        parts, frame = undrained_vector([vector([("gone", 1)])], tombstone_dir, 1,
                                        drained=was, pointer=["tombstone/part-1.parquet"])
        assert parts != ["tombstone/part-1.parquet"] and pairs_of(frame) == [("gone", 1)]

    def test_a_vector_that_named_a_row_twice_is_written_down_once(self, tombstone_dir):
        was = vector([("gone", 1), ("gone", 1)])
        parts, frame = undrained_vector([vector([("gone", 1), ("gone", 1)])], tombstone_dir, 1,
                                        drained=was, pointer=["tombstone/part-1.parquet"])
        assert parts != ["tombstone/part-1.parquet"] and pairs_of(frame) == [("gone", 1)]

    def test_without_a_pointer_the_pairs_are_written(self, tombstone_dir):
        was = vector([("gone", 1)])
        parts, _ = undrained_vector([vector([("gone", 1)])], tombstone_dir, 1, drained=was, pointer=None)
        assert parts and os.path.exists(parts[0])

    def test_row_ids_of_another_width_are_compared_as_numbers(self, tombstone_dir):
        was = pl.DataFrame({TOMBSTONE_FILE_COL: ["gone"], ROWID_COL: [1]},
                           schema={TOMBSTONE_FILE_COL: pl.Utf8, ROWID_COL: pl.Int32})
        pointer = ["tombstone/part-1.parquet"]
        got, _ = undrained_vector([vector([("gone", 1)])], tombstone_dir, 1, drained=was, pointer=pointer)
        assert got is pointer


# ---------------------------------------------------------------------------
# Drained again, and counted
# ---------------------------------------------------------------------------

class TestDrainedAgain:

    def test_the_vector_that_was_left_is_left_again_and_reads_no_file(self, data_dir, tombstone_dir, monkeypatch):
        merged = a_file(data_dir, "merged.parquet", [1, 2, 3, 4])
        f1 = a_file(data_dir, "f1.parquet", [10, 11])
        gone = os.path.join(data_dir, "merged-away.parquet")
        snapshot = {"resources": [merged, f1]}
        left: list = []
        drain(snapshot, vector([(gone, 2), (f1["file"], 3)]), data_dir, left)
        parts, kept = undrained_vector(left, tombstone_dir, 1)
        assert pairs_of(kept) == [(TOMBSTONE_NO_FILE, 3), (gone, 2)]

        seen, again = reads(monkeypatch), []
        assert drain(snapshot, kept, data_dir, again) == (0, [], set())
        assert seen == []                                                # no file is read for them
        pointer, frame = undrained_vector(again, tombstone_dir, 1, drained=kept, pointer=parts)
        assert pointer is parts and frame is kept                        # and no vector file is written
        assert len(list(Path(tombstone_dir).rglob("*.parquet"))) == 1

    def test_a_pair_under_no_file_is_not_counted_against_a_file(self, data_dir, tombstone_dir):
        """f1 has two rows.  The vector names one of them, and says of row 3 (which is in another
        file) that it is in f1 too.  Counted by the name, that is two of two: a dead file.

        The reclaim counted so, and dropped f1 with row 11 in it, alive.  It asks a file that the
        count says may be dead for its row ids now
        (``test_the_reclaim_drops_a_file_only_when_its_own_rows_are_dead.py``), and keeps f1."""
        f1 = a_file(data_dir, "f1.parquet", [10, 11])
        other = a_file(data_dir, "other.parquet", [3, 4])
        resources = [f1, other]
        as_it_was = vector([(f1["file"], 3), (f1["file"], 10)])
        assert reclaim_fully_dead_files(resources, as_it_was, tombstone_dir, 1) == (set(), None, None)

        left: list = []
        drain({"resources": resources}, vector([(f1["file"], 3)]), data_dir, left)
        _, kept = undrained_vector(left, tombstone_dir, 1)
        after_a_drain = pl.concat([kept, vector([(f1["file"], 10)])])
        assert reclaim_fully_dead_files(resources, after_a_drain, tombstone_dir, 1) == (set(), None, None)

    def test_a_pair_without_a_file_name_stays_when_a_dead_file_is_dropped(self, data_dir, tombstone_dir):
        """Every row of f1 is in the vector, so f1 is dropped with its pairs.  A pair that names
        no file at all (as a vector not written by this library may) is not one of them."""
        f1 = a_file(data_dir, "f1.parquet", [10, 11])
        other = a_file(data_dir, "other.parquet", [3, 4])
        dv = pl.DataFrame({TOMBSTONE_FILE_COL: [f1["file"], f1["file"], None, TOMBSTONE_NO_FILE],
                           ROWID_COL: [10, 11, 3, 4]},
                          schema={TOMBSTONE_FILE_COL: pl.Utf8, ROWID_COL: pl.Int64})
        dropped, path, survivors = reclaim_fully_dead_files([f1, other], dv, tombstone_dir, 1)
        assert dropped == {f1["file"]}
        assert sorted(survivors[ROWID_COL].to_list()) == [3, 4]          # both still hidden
        assert sorted(pl.read_parquet(path)[ROWID_COL].to_list()) == [3, 4]

    def test_no_data_file_is_named_like_a_pair_without_a_file(self, data_dir, tombstone_dir):
        """A resource with an empty name is not a file, to the drain or to the reclaim."""
        nameless = {"file": TOMBSTONE_NO_FILE, "file_size": 10, "rows": 1}
        dv = vector([(TOMBSTONE_NO_FILE, 1)])
        left: list = []
        assert drain({"resources": [nameless]}, dv, data_dir, left) == (0, [], set())
        assert pairs_of(left) == [(TOMBSTONE_NO_FILE, 1)]
        assert reclaim_fully_dead_files([nameless], dv, tombstone_dir, 1) == (set(), None, None)
