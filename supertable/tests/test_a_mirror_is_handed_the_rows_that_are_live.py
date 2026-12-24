"""
A mirror is handed files that hold the table's live rows.

A delete or an upsert does not rewrite the files holding the rows it takes
out; it names them in the table's deletion vector, and every read leaves them
out.  The mirrors (Parquet, Delta, Iceberg) are copies of the table's files
for readers that know nothing of the vector, and they copied the files as
they are: a mirror showed every deleted row, and after an upsert both the row
that was replaced and the one that replaced it, until a compaction happened
to drain the vector.

``mirror_live.live_snapshot`` gives the mirror writers the snapshot to copy:
every file the vector names rows of is replaced by a file of the rows that
are left.  Tested here with real files; the mirrors themselves, through the
writer, in
``tests/characterization/test_a_mirror_holds_the_rows_of_the_table_end_to_end.py``.
"""
from __future__ import annotations

import os
import re
from types import SimpleNamespace

import polars as pl
import pytest

from supertable import processing
from supertable.mirroring import mirror_live
from supertable.mirroring.mirror_live import live_snapshot
from supertable.processing import ROWID_COL, TOMBSTONE_FILE_COL, TOMBSTONE_NO_FILE, SnapshotFileMissing
from supertable.storage.local_storage import LocalStorage

T = "facts"


class _Lake:
    """Data files and deletion-vector parts of one table on a local disk."""

    def __init__(self, folder, monkeypatch):
        self.storage = LocalStorage()
        monkeypatch.setattr(processing, "_get_storage", lambda: self.storage)
        processing._TOMBSTONE_CACHE.clear()
        self.super_table = SimpleNamespace(
            organization=str(folder / "org"), super_name="lake", storage=self.storage)
        self.table_dir = os.path.join(self.super_table.organization, "lake", "tables", T)
        os.makedirs(os.path.join(self.table_dir, "data"))
        os.makedirs(os.path.join(self.table_dir, "tombstone"))
        self.resources, self.parts = [], []

    def file(self, name: str, frame: pl.DataFrame) -> str:
        path = os.path.join(self.table_dir, "data", name)
        frame.write_parquet(path)
        self.resources.append({"file": path, "file_size": os.path.getsize(path),
                               "rows": frame.height, "columns": frame.width})
        return path

    def delete(self, *pairs) -> None:
        """One more part of the vector, naming ``(file, row id)`` pairs."""
        path = os.path.join(self.table_dir, "tombstone", f"part_{len(self.parts)}.parquet")
        pl.DataFrame({TOMBSTONE_FILE_COL: [f for f, _ in pairs], ROWID_COL: [i for _, i in pairs]},
                     schema={TOMBSTONE_FILE_COL: pl.Utf8, ROWID_COL: pl.Int64}).write_parquet(path)
        self.parts.append(path)

    def snapshot(self) -> dict:
        return {"snapshot_version": 7, "resources": list(self.resources), "tombstone": list(self.parts) or None,
                "tombstone_rows": 0, "schema": {"k": "Int64"}}

    def live(self) -> dict:
        return live_snapshot(self.super_table, T, self.snapshot())

    def made(self) -> list:
        folder = mirror_live.live_dir(self.super_table, T)
        return sorted(os.listdir(folder)) if os.path.isdir(folder) else []


@pytest.fixture
def lake(tmp_path, monkeypatch):
    lake = _Lake(tmp_path, monkeypatch)
    yield lake
    processing._TOMBSTONE_CACHE.clear()


def _rows(first: int, count: int) -> pl.DataFrame:
    ids = list(range(first, first + count))
    return pl.DataFrame({"k": ids, "v": [f"row {i}" for i in ids], ROWID_COL: ids, "__timestamp__": ids})


def _mirrored(snapshot: dict) -> list:
    """The ``k`` of every row a reader of the files finds, sorted."""
    return sorted(k for r in snapshot["resources"] for k in pl.read_parquet(r["file"])["k"].to_list())


# ---------------------------------------------------------------------------

def test_a_table_without_a_vector_is_handed_over_as_it_is(lake):
    lake.file("a.parquet", _rows(0, 3))
    snapshot = lake.snapshot()

    assert live_snapshot(lake.super_table, T, snapshot) is snapshot
    assert lake.made() == []


def test_a_file_the_vector_names_rows_of_is_replaced_by_its_live_rows(lake):
    a = lake.file("a.parquet", _rows(0, 4))
    lake.file("b.parquet", _rows(10, 2))
    lake.delete((a, 1), (a, 3))
    snapshot = lake.snapshot()

    live = live_snapshot(lake.super_table, T, snapshot)

    assert _mirrored(live) == [0, 2, 10, 11]
    assert live is not snapshot and snapshot["resources"][0]["file"] == a, "the table's own snapshot is not touched"
    assert live["resources"][1] == snapshot["resources"][1], "a file with no row taken out is handed over as it is"
    replaced = live["resources"][0]
    assert replaced["file"] != a and replaced["file"].startswith(mirror_live.live_dir(lake.super_table, T))
    assert (replaced["rows"], replaced["file_size"]) == (2, os.path.getsize(replaced["file"]))
    assert replaced["columns"] == snapshot["resources"][0]["columns"]
    assert ({key: value for key, value in live.items() if key != "resources"}
            == {key: value for key, value in snapshot.items() if key != "resources"})


def test_the_name_says_what_the_file_holds(lake):
    a = lake.file("a.parquet", _rows(0, 4))
    lake.delete((a, 1))

    live = lake.live()

    (name,) = lake.made()
    found = re.fullmatch(r"[0-9a-f]{16}_r(\d+)_s(\d+)_a\.parquet", name)
    assert found, name
    assert (int(found.group(1)), int(found.group(2))) == (3, os.path.getsize(live["resources"][0]["file"]))
    assert pl.read_parquet(live["resources"][0]["file"]).columns == ["k", "v", ROWID_COL, "__timestamp__"]


def test_the_same_state_is_found_again_and_nothing_is_read_or_written(lake, monkeypatch):
    a = lake.file("a.parquet", _rows(0, 4))
    lake.delete((a, 1))
    first = lake.live()

    reads, writes = [], []
    real_read = processing._read_parquet_safe
    monkeypatch.setattr(processing, "_read_parquet_safe", lambda *a, **k: reads.append(a[0]) or real_read(*a, **k))
    monkeypatch.setattr(lake.storage, "write_bytes", lambda *a, **k: writes.append(a[0]))
    again = lake.live()

    assert again["resources"] == first["resources"]
    assert [path for path in reads if path.endswith("a.parquet")] == [] and writes == []


def test_a_file_whose_write_was_cut_off_is_made_again(lake):
    """A process was killed, or the disk was full, while the file was written
    in place.  Its name says how many bytes it has, and it was found by its
    name by every mirror after that: a Parquet mirror held a file no reader
    opens, under writes that returned with the status ``ok``."""
    a = lake.file("a.parquet", _rows(0, 4))
    lake.delete((a, 1))
    path = lake.live()["resources"][0]["file"]
    whole = open(path, "rb").read()
    with open(path, "wb") as cut_off:
        cut_off.write(whole[:len(whole) // 2])

    live = lake.live()

    assert _mirrored(live) == [0, 2, 3] and live["resources"][0]["file"] == path
    assert os.path.getsize(path) == live["resources"][0]["file_size"] == len(whole)


def test_a_write_that_is_cut_off_leaves_no_file_under_the_name(lake, monkeypatch):
    a = lake.file("a.parquet", _rows(0, 4))
    lake.delete((a, 1))
    real_fdopen, real_write = os.fdopen, LocalStorage.write_bytes

    class _FullDisk:
        def __init__(self, file):
            self.file = file

        def __enter__(self):
            return self

        def __exit__(self, *raised):
            self.file.close()

        def write(self, data):
            self.file.write(data[:len(data) // 2])
            raise OSError(28, "No space left on device")

    def in_place(storage, path, data):
        real_write(storage, path, data[:len(data) // 2])
        raise OSError(28, "No space left on device")

    with monkeypatch.context() as full:
        full.setattr(os, "fdopen", lambda *args, **kwargs: _FullDisk(real_fdopen(*args, **kwargs)))
        full.setattr(LocalStorage, "write_bytes", in_place)
        with pytest.raises(OSError, match="No space left"):
            lake.live()

    assert lake.made() == []
    assert _mirrored(lake.live()) == [0, 2, 3]


def test_more_rows_deleted_from_a_file_make_it_again_and_the_old_one_goes(lake):
    a = lake.file("a.parquet", _rows(0, 4))
    lake.delete((a, 1))
    assert _mirrored(lake.live()) == [0, 2, 3]
    before = lake.made()
    assert len(before) == 1
    lake.delete((a, 2))

    live = lake.live()

    assert _mirrored(live) == [0, 3], "not the file made for one deleted row, found again"
    after = lake.made()
    assert len(after) == 1 and after != before, "and that one is removed"


def test_a_file_with_no_row_left_is_not_handed_over(lake):
    a = lake.file("a.parquet", _rows(0, 2))
    b = lake.file("b.parquet", _rows(10, 1))
    lake.delete((a, 0), (a, 1))

    live = lake.live()

    assert [r["file"] for r in live["resources"]] == [b]
    (name,) = lake.made()
    assert "_r0_s0_" in name, "its name says so, for the next mirror"
    reads = []
    real_read = processing._read_parquet_safe
    processing._read_parquet_safe = lambda *a, **k: reads.append(a[0]) or real_read(*a, **k)
    try:
        assert [r["file"] for r in lake.live()["resources"]] == [b] and reads == []
    finally:
        processing._read_parquet_safe = real_read


def test_when_the_vector_is_gone_so_are_the_files_made_for_it(lake):
    a = lake.file("a.parquet", _rows(0, 4))
    lake.delete((a, 1))
    lake.live()
    assert len(lake.made()) == 1

    lake.parts.clear()                                   # drained
    snapshot = lake.snapshot()

    assert live_snapshot(lake.super_table, T, snapshot) is snapshot
    assert lake.made() == []


def test_a_pair_that_names_no_file_of_the_table_hides_its_row_wherever_it_is(lake):
    """As for a read, which knows rows by their id alone."""
    a = lake.file("a.parquet", _rows(0, 2))
    lake.file("b.parquet", _rows(10, 2))
    lake.delete((TOMBSTONE_NO_FILE, 11), ("gone.parquet", 0), (a, 1))

    assert _mirrored(lake.live()) == [10]


def test_n15_a_legacy_delete_only_reopens_files_with_possible_row_ids(lake, monkeypatch):
    a = lake.file("a.parquet", _rows(0, 3))
    b = lake.file("b.parquet", _rows(10, 2))
    c = lake.file("c.parquet", _rows(20, 2))
    lake.delete((b, 1))
    assert _mirrored(lake.live()) == [0, 2, 10, 11, 20, 21]

    reads = []
    real_read = processing._read_parquet_safe
    monkeypatch.setattr(processing, "_read_parquet_safe", lambda *a, **k: reads.append(a[0]) or real_read(*a, **k))
    lake.delete((c, 2))
    assert _mirrored(lake.live()) == [0, 10, 11, 20, 21]
    assert [path for path in reads if path in (a, b, c)] == [a]


@pytest.mark.parametrize("verified", [False, True])
def test_legacy_mirror_reuses_live_files_across_warm_and_cold_lookups(lake, monkeypatch, verified):
    left = lake.file("left.parquet", _rows(0, 3))
    right = lake.file("right.parquet", _rows(10, 3))
    lake.delete((left, 1), (right, 11))

    def paths():
        return [r["file"] for r in live_snapshot(lake.super_table, T, lake.snapshot(), verified=verified)["resources"]]

    prior = paths()
    assert left not in prior and right not in prior

    def unexpected_read(*args, **kwargs):
        pytest.fail("The mirror reopened a data file for an unchanged deletion set")

    monkeypatch.setattr(processing, "_read_parquet_safe", unexpected_read)
    assert paths() == prior
    mirror_live._ROW_ID_RANGES.pop(lake.storage, None)
    mirror_live._UNTOUCHED_STATES.pop(lake.storage, None)
    assert paths() == prior


def test_a_file_from_before_row_ids_is_handed_over_as_it_is(lake):
    old = lake.file("old.parquet", pl.DataFrame({"k": [1, 2], "v": ["x", "y"]}))
    new = lake.file("new.parquet", _rows(10, 2))
    lake.delete((new, 10), (TOMBSTONE_NO_FILE, 99))

    live = lake.live()

    assert live["resources"][0]["file"] == old
    assert _mirrored(live) == [1, 2, 11]


def test_row_ids_stored_in_another_width(lake):
    a = lake.file("a.parquet", _rows(0, 3).with_columns(pl.col(ROWID_COL).cast(pl.Int32)))
    lake.delete((a, 2))

    assert _mirrored(lake.live()) == [0, 1]


def test_a_vector_that_cannot_be_read_makes_no_mirror(lake):
    """Raised, and the last mirror stays: copying the files as they are is
    what put deleted rows into mirrors."""
    a = lake.file("a.parquet", _rows(0, 2))
    lake.delete((a, 1))
    with open(lake.parts[0], "wb") as damaged:
        damaged.write(b"not a parquet file")

    with pytest.raises(Exception):
        lake.live()
    assert lake.made() == []


def test_a_data_file_that_is_gone_makes_no_mirror(lake):
    a = lake.file("a.parquet", _rows(0, 2))
    lake.delete((a, 1))
    os.remove(a)

    with pytest.raises(SnapshotFileMissing):
        lake.live()


def test_a_single_string_for_the_vector_as_older_snapshots_have_it(lake):
    a = lake.file("a.parquet", _rows(0, 3))
    lake.delete((a, 0))
    snapshot = {**lake.snapshot(), "tombstone": lake.parts[0]}

    assert _mirrored(live_snapshot(lake.super_table, T, snapshot)) == [1, 2]


def test_the_live_rows_keep_their_order_and_a_row_without_an_id_stays(lake):
    frame = pl.DataFrame({"k": [5, 4, 3, 2, 1, 0], ROWID_COL: [10, None, 12, 13, None, 15]},
                         schema={"k": pl.Int64, ROWID_COL: pl.Int64})
    a = lake.file("a.parquet", frame)
    lake.delete((a, 12), (a, 15))

    live = lake.live()

    assert pl.read_parquet(live["resources"][0]["file"])["k"].to_list() == [5, 4, 2, 1]


# ---------------------------------------------------------------------------
# A file the library's own reader of a whole file refuses
# ---------------------------------------------------------------------------

def _with_a_list_of_a_fixed_size() -> pl.DataFrame:
    return pl.DataFrame({
        "k": [1, 2, 3], ROWID_COL: [0, 1, 2],
        "pair": pl.Series([[1, 2], None, [5, 6]], dtype=pl.Array(pl.Int64, 2)),
    })


def test_a_file_arrow_refuses_is_read_by_the_engine_that_wrote_it(lake):
    """A list of a fixed size holding a NULL is written by the engine and
    refused by the reader that goes through Arrow.  The mirror was then not
    made, for that write and for every one after it.

    (What is refused is asked of the storage's reader, which is Arrow's: the
    library's own reader of a whole file, which this used to ask, now reads
    such a file itself, by the engine's reader; see
    ``test_a_file_arrow_refuses_is_read_by_the_engine.py``.)"""
    a = lake.file("a.parquet", _with_a_list_of_a_fixed_size())
    with pytest.raises(Exception):                                  # what makes this needed
        lake.storage.read_parquet(a)
    lake.delete((a, 1))

    live = lake.live()

    frame = pl.read_parquet(live["resources"][0]["file"])
    assert frame["k"].to_list() == [1, 3]
    assert frame.schema["pair"] == pl.Array(pl.Int64, 2) and frame["pair"].to_list() == [[1, 2], [5, 6]]
    assert live["resources"][0]["rows"] == 2


def test_a_file_no_reader_reads_makes_no_mirror(lake):
    a = lake.file("a.parquet", _rows(0, 3))
    lake.delete((a, 0))
    with open(a, "wb") as broken:
        broken.write(b"not a parquet file")

    with pytest.raises(Exception) as refusal:
        lake.live()
    assert "Failed to read Parquet" in str(refusal.value), "what the library's reader said, not the other's"
    assert lake.made() == []


# ---------------------------------------------------------------------------
# What is left behind
# ---------------------------------------------------------------------------

def test_the_files_made_for_a_table_that_is_no_longer_mirrored_can_be_removed(lake):
    a, b = lake.file("a.parquet", _rows(0, 3)), lake.file("b.parquet", _rows(3, 3))
    lake.delete((a, 0), (b, 4))
    lake.live()
    assert len(lake.made()) == 2

    assert mirror_live.forget_live_files(lake.super_table, T) == 2
    assert lake.made() == []
    assert mirror_live.forget_live_files(lake.super_table, T) == 0
    assert sorted(os.listdir(os.path.join(lake.table_dir, "data"))) == ["a.parquet", "b.parquet"]


def test_a_name_made_here_is_known_as_one():
    assert mirror_live.is_live_file("0123456789abcdef_r12_s3456_1796_data.parquet")
    assert not mirror_live.is_live_file("1796096168158_ca52b255efecc204_data.parquet")
    assert not mirror_live.is_live_file("0123456789abcdef_r12_data.parquet")
    assert not mirror_live.is_live_file("")


def test_the_iceberg_mirror_keeps_no_copy_its_newest_version_does_not_name(tmp_path):
    """It copied every file it was handed into its own folder and removed
    none: with a file of live rows made anew at each delete, the folder grew
    by a copy of every touched file with every write.  Then it removed the
    copies of files of live rows that a version no longer named, and still
    never the copy of a data file the table no longer had, which is what
    this test held it to.  Now whatever its newest version does not name
    goes (``mirror_iceberg``; the writer itself is tested in
    ``test_a_mirror_copies_what_is_new_to_it.py``)."""
    from supertable.mirroring.mirror_iceberg import _remove_unnamed

    storage = LocalStorage()
    data = tmp_path / "iceberg" / "data"
    data.mkdir(parents=True)
    names = {
        "a data file's copy": "aaaaaaaa_1796096168158_ca52b255efecc204_data.parquet",
        "a live file, named": "bbbbbbbb_0123456789abcdef_r2_s300_1796_data.parquet",
        "a live file, stale": "cccccccc_fedcba9876543210_r3_s400_1796_data.parquet",
        "another stale one": "dddddddd_00000000000000aa_r0_s0_1797_data.parquet",
        "something else": "notes.txt",
        "the copy of a data file the table no longer has": "eeeeeeee_1796096100000_0011223344556677_data.parquet",
    }
    for name in names.values():
        (data / name).write_bytes(b"x")
    named = {names["a live file, named"], names["a data file's copy"]}

    assert _remove_unnamed(storage, str(data), named, "a copy no version names") == 4

    assert sorted(os.listdir(data)) == sorted(names[what] for what in ("a data file's copy", "a live file, named"))
    assert _remove_unnamed(storage, str(data), named, "a copy no version names") == 0
    assert _remove_unnamed(storage, str(tmp_path / "not there"), named, "a copy no version names") == 0


# ---------------------------------------------------------------------------
# The switch, and a table that is not mirrored
# ---------------------------------------------------------------------------

@pytest.fixture
def handed(lake, monkeypatch):
    """What the Parquet mirror's writer is handed."""
    import dataclasses
    import importlib

    from supertable.config import settings as settings_module

    mirror_formats = importlib.import_module("supertable.mirroring.mirror_formats")
    seen = []
    monkeypatch.setattr(mirror_formats, "write_parquet_table",
                        lambda super_table, table_name, snapshot: seen.append(snapshot))

    def mirror(mirrors, live_rows=True, **options):
        monkeypatch.setattr(settings_module, "settings",
                            dataclasses.replace(settings_module.settings, SUPERTABLE_MIRROR_LIVE_ROWS=live_rows))
        mirror_formats.MirrorFormats.mirror_if_enabled(
            lake.super_table, T, lake.snapshot(), mirrors=mirrors, **options)
        return seen
    return mirror


def test_with_live_rows_off_a_mirror_is_handed_the_files_as_they_are(lake, handed):
    """As it always was: fast, and showing the rows the vector names."""
    a = lake.file("a.parquet", _rows(0, 3))
    lake.delete((a, 0))

    assert _mirrored(handed(["PARQUET"])[-1]) == [1, 2]
    assert len(lake.made()) == 1
    assert _mirrored(handed(["PARQUET"], live_rows=False)[-1]) == [0, 1, 2]
    assert len(lake.made()) == 1, "left for when it is switched on again"
    assert handed(["PARQUET"], live_rows=False, tidy=True) and lake.made() == []


def test_a_compaction_of_a_table_that_is_not_mirrored_removes_what_was_made(lake, handed):
    a = lake.file("a.parquet", _rows(0, 3))
    lake.delete((a, 0))
    handed(["PARQUET"])
    assert len(lake.made()) == 1

    assert len(handed([])) == 1 and len(lake.made()) == 1, "a write looks for nothing"
    assert len(handed([], tidy=True)) == 1 and lake.made() == []
