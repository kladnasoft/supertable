"""
A write with ``newer_than`` compares versions the same way whichever way it
finds the rows: by the join or, with ``SUPERTABLE_DUCKDB_WRITE_PROBE``, by
one scan in DuckDB; with files ruled out before or not; with a key's rows in
one file or in two.

Two ways in which it did not, through the public writer:

* **A version column a file spells in another case** (``V`` in the file,
  ``v`` in the frame; one column to a read).  With the probe on, the scan
  returned the column under the file's spelling, nothing was compared, and
  an older row replaced a newer one: ``write`` returned ``(3, 1, 1, 1)``
  for a stale row.  With a key column of two spellings and two types (``k``
  whole numbers, ``K`` text) a delete took the text row out or was refused,
  by the order of a set.
  (``supertable/tests/test_the_scan_gives_its_columns_the_names_they_are_asked_by.py``)

* **A version that is NaN.**  NaN is the greatest version, as it is to the
  engine.  For a key whose live versions are NaN and 1.0, an incoming 2.0
  was stale when the two rows lay in two files, got in when they lay in one,
  and always got in with the probe on.
  (``supertable/tests/test_the_greatest_version_of_a_key_has_nan_above_every_number.py``)

Each test runs in the four arrangements and expects the one answer in all.
"""
from __future__ import annotations

import dataclasses
import importlib
import io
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
NAN = float("nan")


class Lake:
    def __init__(self):
        self.sup = f"versions_{uuid.uuid4().hex[:10]}"
        self.super_table = SuperTable(self.sup, ORG)
        self.storage = self.super_table.storage
        self.writer = DataWriter(super_name=self.sup, organization=ORG)
        self.writer.configure_table(role_name=ROLE, simple_name=T, max_memory_chunk_size=1024)   # nothing is merged

    def write(self, frame, keys=(), **options):
        """``(rows inserted, rows deleted)`` of the write."""
        return tuple(self.writer.write(role_name=ROLE, simple_name=T, data=frame,
                                       overwrite_columns=list(keys), **options))[2:]

    def tags(self) -> list:
        """The ``tag`` of every live row, from the table's files and its
        deletion vector (not through the SQL reader)."""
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
                    out.append(row["tag"])
        return sorted(out)


@pytest.fixture(params=["the join", "the join, nothing ruled out", "the scan", "the scan, nothing ruled out"])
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
# A version column a file spells in another case
# ---------------------------------------------------------------------------

def test_an_older_row_does_not_replace_a_newer_one_spelled_another_way(lake):
    lake.write(pl.DataFrame({"k": [1], "V": [5], "tag": ["e5"]}), keys=["k"])

    done = lake.write(pl.DataFrame({"k": [1], "v": [3], "tag": ["i3"]}), keys=["k"], newer_than="v")

    assert done == (0, 0)                      # with the scan: was (1, 1)
    assert lake.tags() == ["e5"]               # with the scan: was ["i3"]


def test_a_newer_row_replaces_it(lake):
    lake.write(pl.DataFrame({"k": [1], "V": [5], "tag": ["e5"]}), keys=["k"])

    done = lake.write(pl.DataFrame({"k": [1], "v": [7], "tag": ["i7"]}), keys=["k"], newer_than="v")

    assert done == (1, 1)
    assert lake.tags() == ["i7"]


@pytest.mark.parametrize("first", ["V", "v"])
def test_files_of_both_spellings(lake, first):
    """Whichever file was written first, and whichever the scan is handed first."""
    second = "v" if first == "V" else "V"
    lake.write(pl.DataFrame({"k": [1], first: [5], "tag": ["e5"]}), keys=["k"])
    lake.write(pl.DataFrame({"k": [2], second: [5], "tag": ["f5"]}), keys=["k"])

    done = lake.write(pl.DataFrame({"k": [1, 2, 3], "v": [3, 9, 3], "tag": ["i3", "i9", "new"]}),
                      keys=["k"], newer_than="v")

    assert done == (2, 1)
    assert lake.tags() == ["e5", "i9", "new"]


def test_the_frame_spells_it_in_upper_case_and_the_file_in_lower(lake):
    lake.write(pl.DataFrame({"k": [1, 2], "v": [5, 5], "tag": ["e5", "f5"]}), keys=["k"])

    done = lake.write(pl.DataFrame({"k": [1, 2], "V": [3, 6], "tag": ["i3", "i6"]}),
                      keys=["k"], newer_than="V")

    assert done == (1, 1)
    assert lake.tags() == ["e5", "i6"]


def test_a_key_column_spelled_in_another_case(lake):
    lake.write(pl.DataFrame({"K": [1, 2], "v": [5, 5], "tag": ["e5", "f5"]}), keys=["K"])

    assert lake.write(pl.DataFrame({"k": [1, 2], "v": [3, 6], "tag": ["i3", "i6"]}),
                      keys=["k"], newer_than="v") == (1, 1)
    assert lake.tags() == ["e5", "i6"]
    assert lake.write(pl.DataFrame({"k": [1]}), keys=["k"], delete_only=True) == (0, 1)
    assert lake.tags() == ["i6"]


def test_a_key_of_two_spellings_and_two_types_is_refused_and_takes_nothing_out(lake):
    """``k`` whole numbers in one file, ``K`` text in another.  A delete of
    ``k = 3`` took the row ``K = '3'`` out in two of eight runs with the
    scan, and was refused in the others."""
    lake.write(pl.DataFrame({"k": [1, 5], "tag": ["n1", "n5"]}), keys=["k"])
    lake.write(pl.DataFrame({"K": ["3", "4"], "tag": ["t3", "t4"]}))

    with pytest.raises(ValueError, match="cannot be matched as a key"):
        lake.write(pl.DataFrame({"k": [3]}), keys=["k"], delete_only=True)

    assert lake.tags() == ["n1", "n5", "t3", "t4"]


def test_a_column_that_is_a_key_and_the_version(lake):
    lake.write(pl.DataFrame({"k": [1, 1], "v": [5, 6], "tag": ["e5", "e6"]}), keys=["k", "v"])

    done = lake.write(pl.DataFrame({"k": [1, 1], "v": [5, 7], "tag": ["i5", "i7"]}),
                      keys=["k", "v"], newer_than="v")

    assert done == (1, 0)                      # (1, 5) is there and is not newer than itself
    assert lake.tags() == ["e5", "e6", "i7"]


# ---------------------------------------------------------------------------
# A version that is NaN
# ---------------------------------------------------------------------------

def held(dtype, *groups) -> list:
    """A frame for each group of ``(version, tag)`` rows of the key 1."""
    return [pl.DataFrame({"k": [1] * len(group),
                          "v": pl.Series([v for v, _tag in group], dtype=dtype),
                          "tag": [tag for _v, tag in group]})
            for group in groups]


def incoming(dtype, version) -> pl.DataFrame:
    return pl.DataFrame({"k": [1], "v": pl.Series([version], dtype=dtype), "tag": ["new"]})


#: name -> (the files of the table, the incoming version, whether it gets in)
NAN_CASES = {
    "a NaN alone": ([[(NAN, "e1")]], 2.0, False),
    "a NaN and a number in one file": ([[(NAN, "e1"), (1.0, "e2")]], 2.0, False),          # the join: got in
    "a number and a NaN in one file": ([[(1.0, "e1"), (NAN, "e2")]], 2.0, False),
    "a NaN and a number in two files": ([[(NAN, "e1")], [(1.0, "e2")]], 2.0, False),       # the scan: got in
    "a number and a NaN in two files": ([[(1.0, "e1")], [(NAN, "e2")]], 2.0, False),
    "a NaN comes in over a number": ([[(1.0, "e1")]], NAN, True),
    "a NaN comes in over a NaN": ([[(NAN, "e1")]], NAN, False),
    "numbers only": ([[(5.0, "e1"), (1.0, "e2")]], 2.0, False),
    "numbers only, a greater one comes in": ([[(5.0, "e1")], [(1.0, "e2")]], 6.0, True),
}


@pytest.mark.parametrize("dtype", [pl.Float64, pl.Float32], ids=["double", "float"])
@pytest.mark.parametrize("case", list(NAN_CASES))
def test_a_nan_is_the_greatest_version_wherever_the_rows_lie(lake, dtype, case):
    files, version, gets_in = NAN_CASES[case]
    before = []
    for frame in held(dtype, *files):
        lake.write(frame)                      # appended: several live rows of one key
        before.extend(frame.get_column("tag").to_list())

    done = lake.write(incoming(dtype, version), keys=["k"], newer_than="v")

    if gets_in:
        assert done == (1, len(before))
        assert lake.tags() == ["new"]
    else:
        assert done == (0, 0)
        assert lake.tags() == sorted(before)
