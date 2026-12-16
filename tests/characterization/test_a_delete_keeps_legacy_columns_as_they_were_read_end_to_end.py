"""
A delete that empties a legacy file leaves the table's legacy columns as they
were read, through the public writer and reader.

Until a5c33c3 a frame could hold a user column spelled as a case variant of a
system column (``__ROWID__``).  A read shows it under a suffix it decides from
every such file of the table: whether two spellings are one column or two, and
which comes first.  A write that deletes the last row of a file drops the file,
and dropped such a file too:

    file 1: k=1 with __ROWID__ = 101 and __RowId__ = 201    (both in one row)
    file 2: k=2 with __ROWID__ = 102, k=3 with __RowId__ = 203
    read:   k, __ROWID___1, __RowId___2
    delete k=1, read again:
            k, __ROWID___1    with 203 under __ROWID___1

Compaction keeps such a file and its pairs of the deletion vector
(``compact_tombstones``), and so does the write now, where its leaving would
show a value of a row that stays under another name
(``processing.files_kept_for_their_names``).  Every other file leaves with its
last row as before: one no read decides by, one whose spelling the table holds
in no other way, one whose leaving leaves the remaining spellings their names,
and one whose rows are all that held a value that would move.  The pairs of a
kept file do not count toward the table's ``max_tombstone_rows``: no drain
takes them out.
"""
from __future__ import annotations

import contextlib
import dataclasses
import uuid

import polars as pl
import pytest

import supertable.data_writer as data_writer
import supertable.processing as processing
from supertable.data_reader import DataReader, engine
from supertable.data_writer import DataWriter
from supertable.simple_table import SimpleTable
from supertable.super_table import SuperTable
from tests.characterization.raw_files_oracle import ORG

ROLE = "superadmin"
T = "facts"
STAR = f"SELECT * FROM {T} ORDER BY k"


class Lake:
    def __init__(self, monkeypatch):
        self.sup = f"legacy_delete_{uuid.uuid4().hex[:10]}"
        self.super_table = SuperTable(self.sup, ORG)
        self.writer = DataWriter(super_name=self.sup, organization=ORG)
        self.monkeypatch = monkeypatch
        self.configure()

    def configure(self, **options):
        self.writer.configure_table(role_name=ROLE, simple_name=T, max_memory_chunk_size=1024,   # nothing is merged
                                    **options)

    def write(self, frame, keys=(), **options):
        return tuple(self.writer.write(role_name=ROLE, simple_name=T, data=pl.DataFrame(frame),
                                       overwrite_columns=list(keys), **options))[2:]

    @contextlib.contextmanager
    def before(self, described=True):
        """Writes as an earlier release made them: such a frame was stored.
        3.5.9 also recorded no exact type (*described* False)."""
        with self.monkeypatch.context() as patch:
            patch.setattr(DataWriter, "_refuse_columns_a_read_takes_for_one", staticmethod(lambda columns: None))
            if not described:
                patch.setattr(processing, "_exact_types", lambda md: [None] * int(md.num_columns))
            yield

    def delete(self, *ks):
        return self.write({"k": list(ks)}, keys=["k"], delete_only=True)

    def compact(self):
        self.writer.compact(role_name=ROLE, simple_name=T, small_only=False)

    def rows_of_files(self) -> list:
        return [r["rows"] for r in SimpleTable(self.super_table, T).get_simple_table_snapshot()[0]["resources"]]

    def read(self, sql: str, **options) -> pl.DataFrame:
        frame, status, message = DataReader(super_name=self.sup, organization=ORG, query=sql).execute(
            role_name=ROLE, engine=engine.DUCKDB, **options)
        assert str(status).endswith("OK"), message
        return frame

    def refuses(self, sql: str, saying: str) -> None:
        with pytest.raises(AssertionError, match=saying):
            self.read(sql)


def _clear() -> None:
    processing._STATS_CACHE.clear()
    processing._TOMBSTONE_CACHE.clear()


@pytest.fixture(params=["join", "scan"])
def lake(request, monkeypatch):
    if request.param == "scan":
        monkeypatch.setattr(processing, "settings", dataclasses.replace(
            processing.settings, SUPERTABLE_DUCKDB_WRITE_PROBE=True))
    _clear()
    yield Lake(monkeypatch)
    _clear()


@pytest.mark.parametrize("described", [True, False], ids=["described exactly", "described by 3.5.9"])
def test_deleting_the_only_overlapping_row_keeps_both_columns(lake, described):
    with lake.before(described):
        lake.write({"k": [1], "__ROWID__": [101], "__RowId__": [201]})
        lake.write({"k": [2, 3], "__ROWID__": [102, None], "__RowId__": [None, 203]})
    read = lake.read(STAR)
    assert read.columns == ["k", "__ROWID___1", "__RowId___2"]

    assert lake.delete(1) == (0, 1)

    after = lake.read(STAR)
    assert after.equals(read.slice(1)), f"203 was written as __RowId__: {after}"
    lake.refuses(f'SELECT "__ROWID___1" FROM {T}', "physical spellings")
    lake.compact()
    assert lake.read(STAR, fullscan=True).equals(read.slice(1))
    assert lake.write({"k": [4]}) == (1, 0)
    assert lake.delete(2) == (0, 1)
    assert lake.read(STAR).rows() == [(3, None, 203), (4, None, None)]


def test_the_first_file_to_hold_a_spelling_fixes_the_order_of_the_suffixes(lake):
    with lake.before():
        lake.write({"k": [1, 2], "__RowId__": [201, 202]})
        lake.write({"k": [3], "__ROWID__": [103], "__RowId__": [203]})
        lake.write({"k": [4, 5], "__RowId__": [204, 205]})
    read = lake.read(STAR)
    assert read.columns == ["k", "__RowId___1", "__ROWID___2"]

    assert lake.delete(1, 2) == (0, 2)

    assert lake.read(STAR).equals(read.slice(2)), "the two columns had changed places"
    assert lake.rows_of_files() == [2, 1, 2]
    assert lake.delete(4, 5) == (0, 2)
    assert lake.read(STAR).equals(read.slice(2, 1))
    assert lake.rows_of_files() == [2, 1], "a spelling an earlier file holds is not held back"


def test_the_first_file_to_hold_a_spelling_names_the_column_both_are_shown_as(lake):
    """Spellings that never meet in a row are one column, named by the first
    file to hold one of them."""
    with lake.before(described=False):
        lake.write({"k": [1, 2], "__ROWID__": [101, 102]})
        lake.write({"k": [3, 4], "__RowId__": [203, 204]})
    read = lake.read(STAR)
    assert read.columns == ["k", "__ROWID___1"]

    assert lake.delete(1, 2) == (0, 2)

    assert lake.read(STAR).equals(read.slice(2)), "the column was renamed"
    assert lake.read(f'SELECT sum("__ROWID___1") AS s FROM {T}').rows() == [(407,)]


def test_an_upsert_that_replaces_every_row_of_a_legacy_file_keeps_its_columns(lake):
    with lake.before():
        lake.write({"k": [1], "__ROWID__": [101], "__RowId__": [201], "v": ["a"]})
        lake.write({"k": [2, 3], "__ROWID__": [102, None], "__RowId__": [None, 203], "v": ["b", "c"]})
    columns = lake.read(STAR).columns

    assert lake.write({"k": [1], "v": ["a2"]}, keys=["k"]) == (1, 1)

    after = lake.read(STAR)
    assert after.columns == columns
    assert after.rows() == [(1, None, None, "a2"), (2, 102, None, "b"), (3, None, 203, "c")]


@pytest.mark.parametrize("described", [True, False], ids=["described exactly", "described by 3.5.9"])
def test_a_column_the_table_spells_one_way_leaves_with_its_files(lake, described):
    """Whichever file holds it, one spelling is shown under one name: its
    files leave with their last row, as on a5c33c3."""
    with lake.before(described):
        lake.write({"k": [1, 2], "__ROWID__": [101, 102]})
        lake.write({"k": [3], "__ROWID__": [103]})

    assert lake.delete(1, 2) == (0, 2)

    assert lake.rows_of_files() == [1]
    assert lake.read(STAR).columns == ["k", "__ROWID___1"]
    assert lake.read(STAR).rows() == [(3, 103)]


@pytest.mark.parametrize("described", [True, False], ids=["described exactly", "described by 3.5.9"])
def test_a_file_no_read_decides_by_leaves_with_its_last_row(lake, described):
    with lake.before(described):
        lake.write({"k": [1], "Amt": [10], "amt": [11]})                    # a user column spelled two ways
        lake.write({"k": [2], "v": ["b"]})
        lake.write({"k": [3], "__ROWID__": [103]})
        lake.write({"k": [4], "__ROWID__": [104]})

    for k, left in ((1, [1, 1, 1]), (2, [1, 1]), (4, [1])):
        assert lake.delete(k) == (0, 1)
        assert lake.rows_of_files() == left
    assert lake.read(STAR).rows() == [(3, 103)]


@pytest.mark.parametrize("described", [True, False], ids=["described exactly", "described by 3.5.9"])
def test_the_files_leave_once_no_row_is_left_to_be_shown_otherwise(lake, described):
    with lake.before(described):
        lake.write({"k": [1], "__ROWID__": [101], "__RowId__": [201]})
        lake.write({"k": [2, 3], "__ROWID__": [102, None], "__RowId__": [None, 203]})
        lake.write({"k": [4], "v": ["d"]})

    assert lake.delete(1) == (0, 1)
    assert lake.rows_of_files() == [1, 2, 1]                # the first file stays while the second lives
    assert lake.delete(2, 3) == (0, 2)
    assert lake.rows_of_files() == [1]
    assert lake.read(STAR).columns == ["k", "v"]
    assert lake.read(STAR).rows() == [(4, "d")]


@pytest.mark.parametrize("described", [True, False], ids=["described exactly", "described by 3.5.9"])
def test_a_file_whose_leaving_moves_no_value_leaves(lake, described):
    """The spelling that stays is shown under the name it had: the file
    leaves, and the column can be read by name again, as on a5c33c3."""
    with lake.before(described):
        lake.write({"k": [1], "__ROWID__": [101], "__RowId__": [201]})
        lake.write({"k": [2], "__ROWID__": [102]})
    assert lake.read(STAR).columns == ["k", "__ROWID___1", "__RowId___2"]

    assert lake.delete(1) == (0, 1)

    assert lake.rows_of_files() == [1]
    assert lake.read(STAR).columns == ["k", "__ROWID___1"]
    assert lake.read(f'SELECT k, "__ROWID___1" FROM {T}').rows() == [(2, 102)]


def test_a_file_whose_leaving_gives_the_spelling_that_stays_another_name_stays(lake):
    with lake.before():
        lake.write({"k": [1], "__ROWID__": [101], "__RowId__": [201]})
        lake.write({"k": [3], "__RowId__": [203]})
    read = lake.read(STAR)

    assert lake.delete(1) == (0, 1)

    assert lake.rows_of_files() == [1, 1]
    assert lake.read(STAR).equals(read.slice(1)), "203 was shown as __RowId___2"


@pytest.mark.parametrize("described", [True, False], ids=["described exactly", "described by 3.5.9"])
def test_a_file_leaves_once_the_value_it_kept_in_place_is_deleted(lake, described):
    with lake.before(described):
        lake.write({"k": [1], "__ROWID__": [101], "__RowId__": [201]})
        lake.write({"k": [2, 3], "__ROWID__": [102, None], "__RowId__": [None, 203]})
    assert lake.delete(1) == (0, 1)
    assert lake.rows_of_files() == [1, 2]

    assert lake.delete(3) == (0, 1)

    assert lake.rows_of_files() == [2], "no value is left that would be shown under another name"
    assert lake.read(STAR).rows() == [(2, 102)]
    assert lake.read(f'SELECT k, "__ROWID___1" FROM {T}').rows() == [(2, 102)]


def test_the_pairs_of_a_kept_file_start_no_drain(lake, monkeypatch):
    lake.configure(max_tombstone_rows=3)
    with lake.before():
        lake.write({"k": [1, 2, 3], "__ROWID__": [101, 102, 103], "__RowId__": [201, 202, 203]})
        lake.write({"k": [4, 5], "__ROWID__": [104, None], "__RowId__": [None, 205]})
    lake.write({"k": list(range(10, 20))})
    drains = []
    real = data_writer.compact_tombstones
    monkeypatch.setattr(data_writer, "compact_tombstones", lambda *a, **k: drains.append(1) or real(*a, **k))

    assert lake.delete(1, 2, 3) == (0, 3)
    assert lake.rows_of_files() == [3, 2, 10]
    for k in (10, 11):
        assert lake.delete(k) == (0, 1)
    assert drains == [], "the three pairs of the kept file are not the table's to drain"
    assert lake.delete(12) == (0, 1)
    assert drains == [1]
    assert lake.read(STAR).rows() == [(4, 104, None), (5, None, 205)] + [(k, None, None) for k in range(13, 20)]


def test_a_literal_suffix_reserves_its_name_after_delete_and_compaction(lake):
    with lake.before(False):
        lake.write({"k": [1, 2], "__ROWID___1": [901, 902]})
        lake.write({"k": [3], "__ROWID__": [103]})
        lake.write({"k": [4], "v": [4]})
    assert lake.read(STAR)["__ROWID___2"].to_list() == [None, None, 103, None]
    lake.delete(1, 2)
    for compact in (False, True):
        if compact:
            lake.compact()
        assert lake.read(STAR)["__ROWID___2"].to_list() == [103, None]
        assert lake.read(STAR)["__ROWID___1"].to_list() == [None, None]
