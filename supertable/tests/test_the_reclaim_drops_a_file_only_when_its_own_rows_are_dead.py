"""
A file leaves the table as "fully dead" only when every row it holds is in the
deletion vector, and a delete of everything counts the rows it took.

``reclaim_fully_dead_files`` drops a file all of whose rows are deleted,
without rewriting anything.  It told by a count: as many pairs under the file's
name as the file has rows.  A pair names a file by what its part of the vector
says, and a part this library did not write (an earlier one, another tool) can
name a file for a row id the file does not hold, or name a row twice:

    file 2 holds row ids 4, 5, 6
    the vector: (file 2, 1) from such a part, then (file 2, 5), (file 2, 6)
    three pairs, three rows: file 2 was dropped, with row 4 in it, alive,
    and row 1, which the first pair did hide, was read again

The count now only says which files may be dead.  A file all of whose rows
this very write named is dead without being asked; any other is asked for its
row ids.  And the pairs that leave the vector are those of the row ids that
left with a file.

``rows_the_vector_hides`` is what a delete of everything subtracts from the
rows of the files: it subtracted the vector's height, and a pair that names a
file no longer listed, or a row that is in no file, hides no row of the table.

``tests/characterization`` runs writes that reclaim.
"""
from __future__ import annotations

import os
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
    reclaim_fully_dead_files,
    rows_the_vector_hides,
)
from supertable.storage.local_storage import LocalStorage  # noqa: E402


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


def pairs_of(frame) -> List[Tuple[str, int]]:
    return [] if frame is None else sorted(zip(frame[TOMBSTONE_FILE_COL].to_list(), frame[ROWID_COL].to_list()))


def files_asked(monkeypatch) -> List[str]:
    real, seen = proc._read_parquet_safe, []

    def spy(path, *args, **kwargs):
        seen.append(os.path.basename(path))
        return real(path, *args, **kwargs)
    monkeypatch.setattr(proc, "_read_parquet_safe", spy)
    return seen


@pytest.fixture
def two(data_dir):
    return a_file(data_dir, "one.parquet", [1, 2, 3]), a_file(data_dir, "two.parquet", [4, 5, 6])


# ---------------------------------------------------------------------------
# A pair that names a file for a row it does not hold
# ---------------------------------------------------------------------------

def test_a_file_with_a_live_row_is_kept(two, tombstone_dir):
    one, other = two
    dv = vector([(other["file"], 1), (other["file"], 5), (other["file"], 6)])       # row 1 is in the first file

    assert reclaim_fully_dead_files([one, other], dv, tombstone_dir, 1) == (set(), None, None)   # dropped the second


def test_a_row_named_twice_is_one_row(two, tombstone_dir):
    one, other = two
    dv = vector([(one["file"], 1), (other["file"], 1), (other["file"], 5), (other["file"], 6)])

    assert reclaim_fully_dead_files([one, other], dv, tombstone_dir, 1) == (set(), None, None)
    twice = vector([(other["file"], 5), (other["file"], 5), (other["file"], 6)])
    assert reclaim_fully_dead_files([one, other], twice, tombstone_dir, 1) == (set(), None, None)


def test_a_dead_file_goes_and_a_pair_that_named_it_for_another_files_row_stays(two, tombstone_dir):
    """Row 1 is hidden by a pair that names the second file.  The second
    file is dead and is dropped; row 1 is still in the first, and still
    hidden."""
    one, other = two
    dv = vector([(other["file"], 1), (other["file"], 4), (other["file"], 5), (other["file"], 6), (one["file"], 2)])

    dropped, path, survivors = reclaim_fully_dead_files([one, other], dv, tombstone_dir, 1)

    assert dropped == {other["file"]}
    assert pairs_of(survivors) == [(one["file"], 2), (other["file"], 1)]             # (other, 1) went with the file
    assert pairs_of(pl.read_parquet(path)) == pairs_of(survivors)


def test_the_pairs_of_the_rows_that_left_go_under_whichever_name(two, tombstone_dir):
    one, other = two
    dv = vector([(other["file"], 4), (other["file"], 5), (TOMBSTONE_NO_FILE, 6), (one["file"], 6), (TOMBSTONE_NO_FILE, 2)])

    dropped, _path, survivors = reclaim_fully_dead_files([one, other], dv, tombstone_dir, 1)

    assert dropped == set(), "two pairs under its name, three rows: the count does not reach it"
    dv = pl.concat([dv, vector([(other["file"], 6)])])
    dropped, _path, survivors = reclaim_fully_dead_files([one, other], dv, tombstone_dir, 1)
    assert dropped == {other["file"]}
    assert pairs_of(survivors) == [(TOMBSTONE_NO_FILE, 2)]                           # every pair of row 6 is gone


# ---------------------------------------------------------------------------
# What it costs
# ---------------------------------------------------------------------------

def test_a_file_whose_rows_this_write_named_is_not_asked(two, tombstone_dir, monkeypatch):
    one, other = two
    this_write = vector([(other["file"], 4), (other["file"], 5), (other["file"], 6)])
    dv = pl.concat([vector([(one["file"], 1)]), this_write])
    asked = files_asked(monkeypatch)

    dropped, _path, survivors = reclaim_fully_dead_files(
        [one, other], dv, tombstone_dir, 1, named_by_this_write=this_write)

    assert dropped == {other["file"]} and asked == []
    assert pairs_of(survivors) == [(one["file"], 1)]


def test_a_file_that_died_over_several_writes_is_asked_once_for_one_column(two, tombstone_dir, monkeypatch):
    one, other = two
    this_write = vector([(other["file"], 6)])
    dv = pl.concat([vector([(other["file"], 4), (other["file"], 5)]), this_write])
    real, seen = proc._read_parquet_safe, []

    def spy(path, *args, **kwargs):
        seen.append((os.path.basename(path), kwargs.get("columns")))
        return real(path, *args, **kwargs)
    monkeypatch.setattr(proc, "_read_parquet_safe", spy)

    dropped, _path, survivors = reclaim_fully_dead_files(
        [one, other], dv, tombstone_dir, 1, named_by_this_write=this_write)

    assert dropped == {other["file"]} and survivors is None
    assert seen == [("two.parquet", [ROWID_COL])]


def test_no_file_is_asked_while_the_count_does_not_reach_it(two, tombstone_dir, monkeypatch):
    one, other = two
    asked = files_asked(monkeypatch)

    assert reclaim_fully_dead_files(
        [one, other], vector([(one["file"], 1), (other["file"], 4), (other["file"], 5)]), tombstone_dir, 1,
    ) == (set(), None, None)
    assert asked == []


def test_a_file_that_cannot_be_asked_is_kept(data_dir, tombstone_dir):
    here = a_file(data_dir, "here.parquet", [1, 2])
    gone = {"file": os.path.join(data_dir, "gone.parquet"), "file_size": 10, "rows": 1}
    without_ids = a_file(data_dir, "old.parquet", [7], with_rowids=False)
    dv = vector([(here["file"], 1), (here["file"], 2), (gone["file"], 9), (without_ids["file"], 7)])

    dropped, _path, survivors = reclaim_fully_dead_files([here, gone, without_ids], dv, tombstone_dir, 1)

    assert dropped == {here["file"]}
    assert pairs_of(survivors) == [(gone["file"], 9), (without_ids["file"], 7)]


def test_this_writes_pairs_are_believed_only_for_all_of_a_files_rows(two, tombstone_dir, monkeypatch):
    """Two of three named by this write: the file is asked like any other."""
    one, other = two
    this_write = vector([(other["file"], 5), (other["file"], 6)])
    dv = pl.concat([vector([(other["file"], 1)]), this_write])                       # (other, 1): not its row
    asked = files_asked(monkeypatch)

    assert reclaim_fully_dead_files(
        [one, other], dv, tombstone_dir, 1, named_by_this_write=this_write) == (set(), None, None)
    assert asked == ["two.parquet"]


# ---------------------------------------------------------------------------
# A vector the writer vouches for
# ---------------------------------------------------------------------------

def test_a_vector_that_is_vouched_for_is_believed_by_name_and_no_file_is_asked(two, tombstone_dir, monkeypatch):
    """Every pair of such a vector names the file its row was read from:
    this is every table the library wrote, and it reads nothing more than it
    did."""
    one, other = two
    dv = vector([(one["file"], 2), (other["file"], 4), (other["file"], 5), (other["file"], 6)])
    asked = files_asked(monkeypatch)

    dropped, _path, survivors = reclaim_fully_dead_files([one, other], dv, tombstone_dir, 1, names_are_true=True)

    assert dropped == {other["file"]} and asked == []
    assert pairs_of(survivors) == [(one["file"], 2)]


def test_which_vector_is_vouched_for():
    parts = ["t/tombstone/a_deleted.parquet", "t/tombstone/b_deleted.parquet"]
    snapshot = {"tombstone": list(parts)}

    assert proc.vector_is_vouched_for({"tombstone": None}) is True          # no vector: no name to doubt
    assert proc.vector_is_vouched_for({"resources": []}) is True
    assert proc.vector_is_vouched_for(snapshot) is False                    # a snapshot from before the mark
    proc.mark_the_vector(snapshot, vouched=True)
    assert proc.vector_is_vouched_for(snapshot) is True
    assert snapshot[proc.TOMBSTONE_VOUCHED_KEY] == proc.vouch_for(parts) != proc.vouch_for(parts[:1])

    # a part added, replaced or taken away by something that did not mark it
    for parts_now in (parts + ["t/by_hand.parquet"], [parts[0], "t/other.parquet"], parts[:1], parts[::-1]):
        assert proc.vector_is_vouched_for(dict(snapshot, tombstone=parts_now)) is False
    # one part, as the pointer of an older snapshot names it
    single = {"tombstone": parts[0]}
    proc.mark_the_vector(single, vouched=True)
    assert proc.vector_is_vouched_for(dict(single, tombstone=[parts[0]])) is True


def test_a_vector_that_was_not_vouched_for_stays_so_until_it_is_empty():
    snapshot = {"tombstone": ["t/a.parquet"], proc.TOMBSTONE_VOUCHED_KEY: "stale"}

    proc.mark_the_vector(snapshot, vouched=False)
    assert proc.TOMBSTONE_VOUCHED_KEY not in snapshot and proc.vector_is_vouched_for(snapshot) is False

    snapshot["tombstone"] = None                             # drained: the next vector starts from nothing
    proc.mark_the_vector(snapshot, vouched=False)
    assert proc.vector_is_vouched_for(snapshot) is True
    assert proc.vector_is_vouched_for(None) is False


# ---------------------------------------------------------------------------
# What a delete of everything counts
# ---------------------------------------------------------------------------

def test_a_pair_hides_a_row_of_the_file_it_names(two):
    one, other = two
    resources = [one, other]

    assert rows_the_vector_hides(vector([(one["file"], 1), (other["file"], 4)]), resources) == 2
    assert rows_the_vector_hides(None, resources) == 0
    assert rows_the_vector_hides(vector([]), resources) == 0


def test_a_pair_that_names_a_file_no_longer_listed_hides_none(two, data_dir, monkeypatch):
    one, other = two
    gone = os.path.join(data_dir, "merged-away.parquet")
    asked = files_asked(monkeypatch)

    assert rows_the_vector_hides(
        vector([(gone, 900_001), (gone, 900_002), (one["file"], 2)]), [one, other]) == 1    # was counted as 3
    assert asked == [], "no file is read while every pair names a file"


def test_a_file_hides_no_more_rows_than_it_has(two):
    one, other = two
    dv = vector([(one["file"], 1), (one["file"], 2), (one["file"], 3), (one["file"], 77), (one["file"], 1)])

    assert rows_the_vector_hides(dv, [one, other]) == 3


def test_a_pair_without_a_file_name_is_looked_up_in_the_files(two, monkeypatch):
    one, other = two
    resources = [one, other]

    assert rows_the_vector_hides(vector([(TOMBSTONE_NO_FILE, 5)]), resources) == 1          # a row of the second file
    assert rows_the_vector_hides(vector([(TOMBSTONE_NO_FILE, 800), (TOMBSTONE_NO_FILE, 801)]), resources) == 0
    # a row hidden under a name and without one is hidden once
    assert rows_the_vector_hides(vector([(other["file"], 5), (TOMBSTONE_NO_FILE, 5), (TOMBSTONE_NO_FILE, 1)]),
                                 resources) == 2
    nameless = pl.DataFrame({TOMBSTONE_FILE_COL: pl.Series([None], dtype=pl.Utf8), ROWID_COL: [4]})
    assert rows_the_vector_hides(nameless, resources) == 1
