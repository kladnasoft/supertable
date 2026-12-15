"""
A frame two of whose columns are one column to a read is refused, and a
column spelled in another case than the table's files have it is not,
through the public writer and reader.

A table's files are read by column name, and the engine compares names
without the case of the letters A to Z.  So:

*Two spellings in one frame* (``ID`` and ``id``) were written as they are and
read back as ``ID`` and ``id_1``; a query naming ``id`` was given the values
of ``ID``.  A frame with ``__ROWID__`` beside the ``__rowid__`` the writer
adds did worse: after

    write k = 1, 2, 3 with __ROWID__ = 100, 1, 2        delete k = 2

a read returned ``k = 1, 2``: the row ids the delete had named were looked
for in the caller's column.  Such a frame is refused now
(``DataWriter.validation``), before anything is reserved or written.

*One spelling in the frame, another in the files* is one column, to a read
and to a write: an upsert keyed on ``id`` replaces the row of a file that
spells it ``ID``, a delete deletes it, and a version column decides whichever
way it is spelled.  That is not refused; it is tested here in the four ways a
keyed write finds its rows (files ruled out or not, join or scan), which must
all give the one answer.

The refusal itself is tested in
``supertable/tests/test_a_frame_whose_columns_a_read_takes_for_one_is_refused.py``,
the binding of a column by its name in
``supertable/tests/test_a_keyed_write_takes_a_column_by_its_name_as_a_read_does.py``.
"""
from __future__ import annotations

import dataclasses
import importlib
import uuid

import polars as pl
import pytest

import supertable.processing as processing
from supertable.data_reader import DataReader, engine
from supertable.data_writer import DataWriter
from supertable.simple_table import SimpleTable
from supertable.super_table import SuperTable

data_writer = importlib.import_module("supertable.data_writer")

ORG = "kladna-soft"
ROLE = "superadmin"
T = "facts"


class Lake:
    def __init__(self):
        self.sup = f"spelled_{uuid.uuid4().hex[:10]}"
        self.super_table = SuperTable(self.sup, ORG)
        self.storage = self.super_table.storage
        self.writer = DataWriter(super_name=self.sup, organization=ORG)
        self.writer.configure_table(role_name=ROLE, simple_name=T, max_memory_chunk_size=1024)   # nothing is merged

    def write(self, frame, keys=(), **options):
        if not isinstance(frame, pl.DataFrame):
            frame = pl.DataFrame(frame)
        return tuple(self.writer.write(role_name=ROLE, simple_name=T, data=frame,
                                       overwrite_columns=list(keys), **options))[2:]

    def exists(self) -> bool:
        return bool(self.writer.catalog.leaf_exists(ORG, self.sup, T))

    def snapshot(self):
        return SimpleTable(self.super_table, T).get_simple_table_snapshot()

    def files(self) -> list:
        return [r["file"] for r in self.snapshot()[0]["resources"]]

    def stored(self) -> list:
        """The table's files as they are: the columns and the rows of each."""
        return [(pl.read_parquet(path).drop("__timestamp__").columns,
                 pl.read_parquet(path).drop("__timestamp__").rows()) for path in self.files()]

    def read(self, sql: str) -> pl.DataFrame:
        frame, status, message = DataReader(super_name=self.sup, organization=ORG, query=sql).execute(
            role_name=ROLE, engine=engine.DUCKDB, fullscan=True)
        assert str(status).endswith("OK"), message
        return frame


def _clear() -> None:
    processing._STATS_CACHE.clear()
    processing._TOMBSTONE_CACHE.clear()


@pytest.fixture
def lake(hermetic_fakeredis):
    _clear()
    yield Lake()
    _clear()


@pytest.fixture(params=["as it is", "nothing ruled out", "the scan", "the scan, nothing ruled out"])
def lake_each_way(request, hermetic_fakeredis, monkeypatch):
    """The four ways a keyed write can find its rows."""
    if "scan" in request.param:
        monkeypatch.setattr(processing, "settings", dataclasses.replace(
            processing.settings, SUPERTABLE_DUCKDB_WRITE_PROBE=True))
    if "nothing ruled out" in request.param:
        monkeypatch.setattr(data_writer, "prune_overlapping_files_by_stats", lambda files, *a, **k: files)
        monkeypatch.setattr(processing, "drop_files_without_incoming_keys", lambda files, *a, **k: files)
    _clear()
    yield Lake()
    _clear()


# ---------------------------------------------------------------------------
# Two spellings in one frame
# ---------------------------------------------------------------------------

def test_a_first_write_of_such_a_frame_makes_no_table(lake):
    with pytest.raises(ValueError, match="'ID' and 'id'"):
        lake.write({"ID": [1, 2], "id": [10, 20], "v": ["a", "b"]})

    assert not lake.exists(), "refused before the table is created"
    assert lake.write({"id": [1, 2], "v": ["a", "b"]}) == (2, 0)
    assert lake.read(f"SELECT * FROM {T} ORDER BY id").columns == ["id", "v"]


def test_a_table_is_as_it_was_after_the_refusal(lake):
    lake.write({"id": [1, 2], "v": ["a", "b"]})
    before, path = lake.snapshot()
    held = lake.stored()

    for frame, keys, options in (
            ({"ID": [3], "id": [3], "v": ["c"]}, (), {}),                       # an append
            ({"id": [1], "v": ["a2"], "V": ["a3"]}, ("id",), {}),               # an upsert
            ({"id": [1], "Id": [2]}, ("id",), {"delete_only": True}),           # a delete
            ({"id": [1], "v": ["x"], "rev": [1], "REV": [2]}, ("id",), {"newer_than": "rev"}),
    ):
        with pytest.raises(ValueError, match="differ only in the case"):
            lake.write(frame, keys=keys, **options)

    after, path_after = lake.snapshot()
    assert path_after == path and after["snapshot_version"] == before["snapshot_version"]
    assert lake.stored() == held


def test_no_row_id_is_used_up_by_a_refused_frame(lake):
    """The refusal comes before the ids are reserved."""
    lake.write({"id": [1, 2], "v": ["a", "b"]})
    with pytest.raises(ValueError):
        lake.write({"ID": list(range(50)), "id": list(range(50))})
    lake.write({"id": [3], "v": ["c"]})

    ids = sorted(i for path in lake.files() for i in pl.read_parquet(path)["__rowid__"].to_list())
    assert ids[2] == ids[1] + 1, "the row written after it has the id that follows"


def test_a_column_that_is_a_system_column_in_another_case_is_refused(lake):
    """With ``__ROWID__ = 100, 1, 2`` in the frame, a read after the delete of
    ``k = 2`` returned ``k = 1, 2``: the row ids were looked for in it."""
    with pytest.raises(ValueError, match="'__ROWID__'.*system column '__rowid__'"):
        lake.write({"k": [1, 2, 3], "__ROWID__": [100, 1, 2]})
    with pytest.raises(ValueError, match="'__Timestamp__'.*system column '__timestamp__'"):
        lake.write({"k": [1, 2, 3], "__Timestamp__": ["a", "b", "c"]})
    assert not lake.exists()


def test_a_column_named_exactly_as_a_system_column_is_written_with_the_writers_values(lake):
    """As it always was: the two system columns are the writer's."""
    lake.write({"k": [1, 2, 3], "__rowid__": [100, 1, 2]})
    assert lake.write({"k": [2]}, keys=["k"], delete_only=True) == (0, 1)

    assert [row[0] for row in lake.read(f"SELECT k FROM {T} ORDER BY k").rows()] == [1, 3]
    (columns, rows), = lake.stored()
    assert columns == ["k", "__rowid__"] and [row[1] for row in rows] != [100, 1, 2]


def test_a_table_that_holds_such_a_file_from_before_goes_on_taking_frames(lake, monkeypatch):
    """A file written before the refusal stays the file it is, read as it
    was; the table is not closed to writes for it."""
    with monkeypatch.context() as before:
        before.setattr(DataWriter, "_refuse_columns_a_read_takes_for_one", staticmethod(lambda columns: None))
        lake.write({"ID": [1], "id": [10], "v": ["old"]})
    was = lake.read(f"SELECT * FROM {T}")
    assert was.columns == ["ID", "id_1", "v"]

    assert lake.write({"ID": [2], "v": ["new"]}) == (1, 0)

    after = lake.read(f"SELECT * FROM {T} ORDER BY v DESC")
    assert after.columns == was.columns and after.rows() == [(1, 10, "old"), (2, None, "new")]
    with pytest.raises(AssertionError, match="multiple physical columns"):
        lake.read(f"SELECT ID FROM {T}")
    with pytest.raises(ValueError, match="'ID' and 'id'"):
        lake.write({"ID": [3], "id": [30], "v": ["refused"]})


def test_disjoint_legacy_spellings_are_read_and_matched_as_one_column(lake_each_way, monkeypatch):
    lake = lake_each_way
    with monkeypatch.context() as before:
        before.setattr(DataWriter, "_refuse_columns_a_read_takes_for_one", staticmethod(lambda columns: None))
        lake.write({"k": [1, 2], "v": [None, 7], "V": [5, None]})

    assert lake.read(f"SELECT k, V FROM {T} ORDER BY k").rows() == [(1, 5), (2, 7)]
    assert lake.write({"k": [1], "v": [3]}, keys=["k"], newer_than="v") == (0, 0)
    lake.writer.compact(role_name=ROLE, simple_name=T, small_only=False)
    assert lake.read(f"SELECT k, v FROM {T} ORDER BY k").rows() == [(1, 5), (2, 7)]


def test_the_vector_uses_the_physical_system_row_id(lake_each_way, monkeypatch):
    lake = lake_each_way
    with monkeypatch.context() as before:
        before.setattr(DataWriter, "_refuse_columns_a_read_takes_for_one", staticmethod(lambda columns: None))
        lake.write({"k": [1, 2, 3], "__ROWID__": [3, 1, 2]})

    assert lake.write({"k": [2]}, keys=["k"], delete_only=True) == (0, 1)
    frame = lake.read(f"SELECT * FROM {T} ORDER BY k")
    assert frame.columns == ["k", "__ROWID___1"] and frame.rows() == [(1, 3), (3, 2)]
    lake.writer.compact(role_name=ROLE, simple_name=T, small_only=False)
    assert lake.write({"k": [3]}, keys=["k"], delete_only=True) == (0, 1)
    assert lake.read(f"SELECT * FROM {T}").rows() == [(1, 3)]


def test_b29_legacy_spellings_share_one_named_user_column(lake, monkeypatch):
    with monkeypatch.context() as before:
        before.setattr(DataWriter, "_refuse_columns_a_read_takes_for_one", staticmethod(lambda columns: None))
        lake.write({"k": [1, 2], "__ROWID__": [900, 901]})
        lake.write({"k": [3], "__RowId__": [902]})

    frame = lake.read(f"SELECT * FROM {T} ORDER BY k")
    assert frame.width == 2 and frame.rows() == [(1, 900), (2, 901), (3, 902)]
    virtual = frame.columns[1]
    assert lake.read(f'SELECT "{virtual}" FROM {T} ORDER BY k').rows() == [(900,), (901,), (902,)]
    assert lake.write({"k": [2]}, keys=["k"], delete_only=True) == (0, 1)
    assert lake.read(f'SELECT k, "{virtual}" FROM {T} ORDER BY k').rows() == [(1, 900), (3, 902)]


def test_legacy_merged_reserved_spellings_share_one_user_column(lake_each_way, monkeypatch):
    lake = lake_each_way
    with monkeypatch.context() as before:
        before.setattr(DataWriter, "_refuse_columns_a_read_takes_for_one", staticmethod(lambda columns: None))
        lake.write({"k": [1, 2], "__ROWID__": [900, None], "__RowId__": [None, 901]})
        lake.write({"k": [3], "__RowId__": [902]})
    star = lake.read(f"SELECT * FROM {T} ORDER BY k")
    assert star.width == 2 and star.rows() == [(1, 900), (2, 901), (3, 902)]
    name = star.columns[1]
    assert lake.read(f'SELECT "{name}" FROM {T} WHERE "{name}" >= 901 ORDER BY k').rows() == [(901,), (902,)]
    assert lake.read(f'SELECT sum("{name}") FROM {T}').rows() == [(2703,)]
    assert lake.write({"k": [1]}, keys=["k"], delete_only=True) == (0, 1)
    lake.writer.compact(role_name=ROLE, simple_name=T, small_only=False)
    assert lake.read(f'SELECT k, "{name}" FROM {T} ORDER BY k').rows() == [(2, 901), (3, 902)]
    assert lake.read(f"SELECT * FROM {T} ORDER BY k").columns == star.columns


@pytest.mark.parametrize("other", [[910, None], [None, "older text"]])
def test_compaction_keeps_ambiguous_legacy_system_columns_refused_by_name(lake, monkeypatch, other):
    with monkeypatch.context() as before:
        before.setattr(DataWriter, "_refuse_columns_a_read_takes_for_one", staticmethod(lambda columns: None))
        lake.write({"k": [1, 2], "__ROWID__": [900, None], "__RowId__": other})
    star = lake.read(f"SELECT * FROM {T} ORDER BY k")
    name = star.columns[1]
    assert star.width == 3
    assert lake.read(f"SELECT k FROM {T} ORDER BY k").rows() == [(1,), (2,)]
    with pytest.raises(AssertionError, match="physical spellings"):
        lake.read(f'SELECT "{name}" FROM {T}')
    assert lake.write({"k": [2]}, keys=["k"], delete_only=True) == (0, 1)
    assert lake.read(f"SELECT * FROM {T} ORDER BY k").equals(star.head(1))
    lake.writer.compact(role_name=ROLE, simple_name=T, small_only=False)
    assert lake.read(f"SELECT * FROM {T} ORDER BY k").equals(star.head(1))
    with pytest.raises(AssertionError, match="physical spellings"):
        lake.read(f'SELECT "{name}" FROM {T}')


def test_compaction_keeps_both_spellings_in_every_file_of_a_mixed_legacy_table(lake_each_way, monkeypatch):
    lake = lake_each_way
    with monkeypatch.context() as legacy:
        legacy.setattr(DataWriter, "_refuse_columns_a_read_takes_for_one", staticmethod(lambda columns: None))
        lake.write({"k": [1, 2], "__ROWID__": [101, None], "__RowId__": [201, 202]})
        lake.write({"k": [3, 4], "__ROWID__": [None, 104], "__RowId__": [203, None]})
    lake.write({"k": [5]})
    sql = f"SELECT * FROM {T} ORDER BY k"
    before = lake.read(sql)
    assert before.columns == ["k", "__ROWID___1", "__RowId___2"]
    assert before.rows() == [(1, 101, 201), (2, None, 202), (3, None, 203), (4, 104, None), (5, None, None)]

    lake.writer.compact(role_name=ROLE, simple_name=T, small_only=False)
    assert lake.read(sql).equals(before)
    # Row 1 is the only overlap. It stays hidden by the vector, and
    # compaction preserves the read layout that its source file establishes.
    assert lake.write({"k": [1]}, keys=["k"], delete_only=True) == (0, 1)
    for _ in range(2):
        lake.writer.compact(role_name=ROLE, simple_name=T, small_only=False)
        assert lake.read(sql).equals(before.slice(1))
        with pytest.raises(AssertionError, match="physical spellings"):
            lake.read(f'SELECT "{before.columns[2]}" FROM {T}')


# ---------------------------------------------------------------------------
# One spelling in the frame, another in the table's files: one column
# ---------------------------------------------------------------------------

def test_an_upsert_replaces_the_row_of_a_file_that_spells_the_key_otherwise(lake_each_way):
    lake = lake_each_way
    lake.write({"ID": [1, 2, 3], "v": ["one", "two", "three"]})

    assert lake.write({"id": [2, 9], "v": ["two again", "nine"]}, keys=["id"]) == (2, 1)

    assert lake.read(f"SELECT id, v FROM {T} ORDER BY id").rows() == [
        (1, "one"), (2, "two again"), (3, "three"), (9, "nine")]


def test_a_delete_deletes_it(lake_each_way):
    lake = lake_each_way
    lake.write({"ID": [1, 2, 3], "v": ["one", "two", "three"]})
    lake.write({"id": [7], "v": ["seven"]})

    assert lake.write({"Id": [2, 7, 8]}, keys=["Id"], delete_only=True) == (0, 2)

    assert lake.read(f"SELECT id, v FROM {T} ORDER BY id").rows() == [(1, "one"), (3, "three")]


def test_a_version_column_decides_whichever_way_it_is_spelled(lake_each_way):
    lake = lake_each_way
    lake.write({"id": [1, 2], "rev": [5, 5], "v": ["one", "two"]})

    done = lake.write({"ID": [1, 2], "REV": [1, 9], "v": ["stale", "newer"]}, keys=["ID"], newer_than="REV")

    assert done == (1, 1)
    assert lake.read(f"SELECT id, rev, v FROM {T} ORDER BY id").rows() == [(1, 5, "one"), (2, 9, "newer")]


def test_one_part_of_a_key_spelled_otherwise(lake_each_way):
    lake = lake_each_way
    lake.write({"k": [1, 1, 2], "Region": ["eu", "us", "eu"], "v": ["1/eu", "1/us", "2/eu"]})

    assert lake.write({"k": [1], "region": ["us"], "v": ["1/us again"]}, keys=["k", "region"]) == (1, 1)

    assert lake.read(f"SELECT k, region, v FROM {T} ORDER BY k, region").rows() == [
        (1, "eu", "1/eu"), (1, "us", "1/us again"), (2, "eu", "2/eu")]


def test_a_column_that_is_no_key_is_one_column_of_the_table(lake):
    """Written as the frame spells it; a read takes the two for one, under
    the spelling of the file it meets first."""
    lake.write({"k": [1], "Amount": [10]})
    lake.write({"k": [2], "amount": [20]})

    frame = lake.read(f"SELECT * FROM {T} ORDER BY k")
    assert frame.columns == ["k", "Amount"] and frame.rows() == [(1, 10), (2, 20)]
    assert lake.read(f"SELECT k, AMOUNT FROM {T} ORDER BY k").rows() == [(1, 10), (2, 20)]
