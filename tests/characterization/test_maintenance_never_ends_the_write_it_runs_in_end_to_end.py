"""
The maintenance a write does on its way never ends the write, and what is
given up leaves nothing behind.

A write drains the deletion vector and merges small files before its commit.
Any failure of that ended the write, and the files it had half made stayed:
on a local disk with a third of its room free, the hundredth three-row upsert
of a table copied every large file with one dead row, was refused for want of
room, and left the disk full.  Every write to every table was then refused.
"""
from __future__ import annotations

import os
import shutil
import uuid
from types import SimpleNamespace

import polars as pl
import pytest

import supertable.processing as processing
from supertable.data_writer import DataWriter
from supertable.errors import CommitOutcome, CommitOutcomeUnknownError
from supertable.simple_table import SimpleTable
from supertable.storage.local_storage import LocalStorage
from supertable.super_table import SuperTable

ORG = "kladna-soft"
ROLE = "superadmin"
T = "facts"
GATE = 12
MAINTENANCE_WAIT_KEY = "maintenance_wait"
LARGE = 60_000


class Lake:
    def __init__(self):
        self.sup = f"upkeep_{uuid.uuid4().hex[:10]}"
        self.super_table = SuperTable(self.sup, ORG)
        self.storage = self.super_table.storage
        self.writer = DataWriter(super_name=self.sup, organization=ORG)
        self.model = {}

    def limits(self, **limits):
        self.writer.configure_table(role_name=ROLE, simple_name=T, **{
            "max_memory_chunk_size": 60_000, "max_overlapping_files": GATE, **limits})

    def write(self, ids, value=0, keys=("id",)):
        out = self.writer.write(role_name=ROLE, simple_name=T, data=pl.DataFrame(
            {"id": list(ids), "v": [value] * len(ids)}), overwrite_columns=list(keys))
        self.model.update({i: value for i in ids})
        return tuple(out)[2:]

    def delete(self, ids):
        out = self.writer.write(role_name=ROLE, simple_name=T, data=pl.DataFrame({"id": list(ids)}),
                                overwrite_columns=["id"], delete_only=True)
        for i in ids:
            self.model.pop(i)
        return tuple(out)[2:]

    def compact(self):
        return self.writer.compact(role_name=ROLE, simple_name=T)

    def snapshot(self) -> dict:
        return SimpleTable(self.super_table, T).get_simple_table_snapshot()[0]

    def files(self) -> list:
        return [r["file"] for r in self.snapshot()["resources"]]

    def rows(self) -> dict:
        snapshot = self.snapshot()
        dead = set()
        if snapshot.get("tombstone"):
            dead = set(processing.load_tombstone(
                snapshot["tombstone"], allow_cache=False, required=True)[processing.ROWID_COL].to_list())
        out = {}
        for resource in snapshot["resources"]:
            frame = processing._read_parquet_safe(resource["file"], required=True)
            for rowid, id_, value in frame.select(processing.ROWID_COL, "id", "v").iter_rows():
                if rowid not in dead:
                    assert id_ not in out
                    out[id_] = value
        return out

    def stored(self) -> set:
        root = self.storage.absolute_path(f"{ORG}/{self.sup}/tables/{T}")
        return {os.path.join(at, name) for at, _dirs, names in os.walk(root) for name in names}


@pytest.fixture
def lake(hermetic_fakeredis):
    processing._STATS_CACHE.clear()
    processing._TOMBSTONE_CACHE.clear()
    lake = Lake()
    lake.write(range(LARGE), keys=())             # not a small file, at these limits
    lake.limits()
    yield lake
    processing._STATS_CACHE.clear()
    processing._TOMBSTONE_CACHE.clear()


@pytest.fixture
def full(monkeypatch):
    """A disk that takes no data file of more than a few rows: the bytes that
    still fit are stored, and the error is raised."""
    state = SimpleNamespace(on=False, refused=set())
    real = LocalStorage.write_bytes

    def write_bytes(self, path, data):
        if state.on and "/data/" in path and pl.read_parquet(data).height > 3:
            state.refused.add(path)
            real(self, path, data[: len(data) // 2])
            raise OSError(28, "No space left on device")
        return real(self, path, data)

    monkeypatch.setattr(LocalStorage, "write_bytes", write_bytes)
    return state


def _upserts(lake, count, first=0):
    """Each replaces one row of the large file and adds one."""
    for number in range(first, first + count):
        assert lake.write([number, LARGE + number], value=1) == (2, 1)


def _new_files_are_all_named(lake, before):
    snapshot, path = SimpleTable(lake.super_table, T).get_simple_table_snapshot()
    named = [r["file"] for r in snapshot["resources"]] + [snapshot["stats_file"], path]
    tombstone = snapshot.get("tombstone") or []
    named += [tombstone] if isinstance(tombstone, str) else list(tombstone)
    assert lake.stored() - before <= {lake.storage.absolute_path(file) for file in named}


# ---------------------------------------------------------------------------
# Small files are merged without the large ones being copied
# ---------------------------------------------------------------------------

def test_the_small_file_gate_copies_no_large_file(lake):
    large = lake.files()[0]
    _upserts(lake, GATE)
    assert lake.files()[0] == large and len(lake.files()) == 2
    # The dead rows of the large file stay in the vector, and no others.
    vector = processing.load_tombstone(lake.snapshot()["tombstone"], allow_cache=False)
    assert vector.height == lake.snapshot()["tombstone_rows"] == GATE
    assert vector[processing.TOMBSTONE_FILE_COL].unique().to_list() == [large]
    assert lake.rows() == lake.model


def test_the_dead_rows_of_the_small_files_are_taken_out_with_it(lake):
    for number in range(GATE):
        lake.write([0, LARGE + number], value=number)
    assert len(lake.files()) == 3                 # the newest is a size of its own
    merged = processing._read_parquet_safe(lake.files()[1])
    assert merged["id"].to_list() == [LARGE + number for number in range(GATE - 1)]
    assert lake.snapshot()["tombstone_rows"] == 1
    assert lake.rows() == lake.model


def test_a_full_vector_is_drained_from_every_file(lake):
    large = lake.files()[0]
    lake.limits(max_tombstone_rows=5)
    _upserts(lake, 5)
    assert large not in lake.files() and not lake.snapshot()["tombstone_rows"]
    assert lake.rows() == lake.model


# ---------------------------------------------------------------------------
# A disk without room
# ---------------------------------------------------------------------------

@pytest.mark.parametrize("what", ["merge", "drain"])
def test_a_full_disk_costs_the_maintenance_and_not_the_write(lake, full, what):
    if what == "drain":
        lake.limits(max_tombstone_rows=5, max_overlapping_files=100)
    needed = {"merge": GATE, "drain": 5}[what]
    _upserts(lake, needed - 1)
    before, listed = lake.stored(), lake.files()
    full.on = True
    _upserts(lake, 1, first=needed - 1)
    assert len(full.refused) == 1
    assert lake.files()[:-1] == listed and lake.rows() == lake.model
    _new_files_are_all_named(lake, before)
    # It is not tried by every write from then on, in any process.
    assert lake.snapshot()[MAINTENANCE_WAIT_KEY]
    _upserts(lake, 9, first=needed)
    assert len(full.refused) == 1
    _upserts(lake, 1, first=needed + 9)
    assert len(full.refused) == 2
    # With room again the next try does it, and nothing waits any more.
    full.on = False
    _upserts(lake, 11, first=needed + 10)
    assert MAINTENANCE_WAIT_KEY not in lake.snapshot()
    assert len(lake.files()) < GATE if what == "merge" else lake.snapshot()["tombstone_rows"] < 5
    assert lake.rows() == lake.model


def test_a_local_disk_is_asked_first(lake, full, monkeypatch):
    """The disk does not run full while the copies are made: writes to other
    tables would be refused meanwhile."""
    lake.limits(max_tombstone_rows=5)
    full.on = True
    monkeypatch.setattr(shutil, "disk_usage", lambda path: SimpleNamespace(free=1 << 20))
    _upserts(lake, 6)
    assert not full.refused
    assert lake.snapshot()[MAINTENANCE_WAIT_KEY]["tombstone_rows"] == 5
    assert lake.rows() == lake.model


def test_compact_reports_the_error_and_leaves_nothing(lake, full):
    _upserts(lake, 3)
    before, listed = lake.stored(), lake.files()
    full.on = True
    with pytest.raises(OSError):
        lake.compact()
    assert lake.stored() == before and lake.files() == listed
    full.on = False
    lake.compact()
    assert len(lake.files()) == 2 and lake.rows() == lake.model


def test_compact_ends_the_wait(lake, full):
    full.on = True
    _upserts(lake, GATE)
    assert MAINTENANCE_WAIT_KEY in lake.snapshot()
    full.on = False
    lake.compact()
    assert MAINTENANCE_WAIT_KEY not in lake.snapshot()


# ---------------------------------------------------------------------------
# A file that is not there
# ---------------------------------------------------------------------------

def _lose(lake, file):
    os.remove(lake.storage.absolute_path(file))


def test_a_lost_file_does_not_end_the_appends(lake):
    """Its deleted rows stay in the vector and it stays in the table: a read
    says that it is missing, and a restored copy is right again."""
    _upserts(lake, 3)
    lost = lake.files()[1]
    lake.delete([LARGE])                          # a row of the file that is lost
    copy = lake.storage.read_bytes(lost)
    _lose(lake, lost)
    for number in range(GATE):
        lake.write([2 * LARGE + number], keys=())
    assert lost in lake.files() and len(lake.files()) < GATE
    with pytest.raises(Exception, match="not found in the storage"):
        lake.compact()
    lake.storage.write_bytes(lost, copy)
    assert lake.rows() == lake.model
    lake.compact()
    assert lake.rows() == lake.model


def test_a_lost_file_with_a_full_vector_does_not_have_the_others_copied_each_time(lake):
    lake.limits(max_tombstone_rows=10)
    lake.write(range(LARGE, LARGE + 20), keys=())
    lost = lake.files()[1]
    lake.delete(range(LARGE, LARGE + 9))
    _lose(lake, lost)
    lake.delete([0])
    assert lake.snapshot()["tombstone_rows"] == 9     # the other file's row is taken out
    lake.delete([1])
    large = lake.files()[0]
    lake.delete([2])
    assert lake.files()[0] == large and lake.snapshot()["tombstone_rows"] == 11


def test_a_vector_that_cannot_be_read_does_not_end_an_append(lake, monkeypatch):
    lake.delete([1])
    for number in range(GATE - 1):
        lake.write([2 * LARGE + number], keys=())
    pointer = lake.snapshot()["tombstone"]
    processing._TOMBSTONE_CACHE.clear()
    real = LocalStorage.read_parquet

    def read_parquet(self, path, *a, **k):
        if "/tombstone/" in path:
            raise OSError("not now")
        return real(self, path, *a, **k)

    with monkeypatch.context() as broken:
        broken.setattr(LocalStorage, "read_parquet", read_parquet)
        lake.write([3 * LARGE], keys=())
    assert lake.snapshot()["tombstone"] == pointer
    assert lake.rows() == lake.model


def test_fully_deleted_files_stay_when_they_cannot_be_taken_out(lake, monkeypatch):
    lake.write([2 * LARGE], keys=())
    monkeypatch.setattr("supertable.data_writer.reclaim_fully_dead_files",
                        lambda **k: (_ for _ in ()).throw(OSError("no")))
    assert lake.delete([2 * LARGE]) == (0, 1)
    assert len(lake.files()) == 2 and lake.snapshot()["tombstone_rows"] == 1
    assert lake.rows() == lake.model


# ---------------------------------------------------------------------------
# A write that fails before its commit
# ---------------------------------------------------------------------------

@pytest.mark.parametrize("at", ["snapshot", "stats", "tombstone", "data"])
@pytest.mark.parametrize("error", [OSError, KeyboardInterrupt])
def test_a_write_that_fails_leaves_no_file(lake, monkeypatch, at, error):
    _upserts(lake, 1)
    before = lake.stored()

    def broken(real):
        def store(self, path, data):
            if f"/{at}" in path:
                real(self, path, data)
                raise error("stopped")
            return real(self, path, data)
        return store

    with monkeypatch.context() as patched:
        patched.setattr(LocalStorage, "write_bytes", broken(LocalStorage.write_bytes))
        patched.setattr(LocalStorage, "write_json", broken(LocalStorage.write_json))
        with pytest.raises(error):
            lake.write([1, 2], value=7)
    assert lake.stored() == before
    lake.model.update({1: 0, 2: 0})
    assert lake.rows() == lake.model


def test_the_files_stay_when_the_commit_may_have_been_made(lake, monkeypatch):
    before = lake.stored()

    def unknown(self, name, token, snapshot, path, lp, **k):
        k["progress"].outcome = CommitOutcome.UNKNOWN
        raise CommitOutcomeUnknownError(ORG, lake.sup, name, path)

    monkeypatch.setattr(DataWriter, "_publish_snapshot", unknown)
    with pytest.raises(CommitOutcomeUnknownError):
        lake.write([1], value=7)
    assert len(lake.stored() - before) == 4      # rows, vector, statistics, snapshot


def test_a_storage_that_refuses_to_delete_changes_no_error(lake, monkeypatch):
    asked = []

    def delete(self, path):
        asked.append(path)
        raise PermissionError("no")

    monkeypatch.setattr(LocalStorage, "delete", delete)
    monkeypatch.setattr(LocalStorage, "write_json", lambda *a: (_ for _ in ()).throw(OSError("full")))
    with pytest.raises(OSError, match="full"):
        lake.write([1], value=7)
    assert len(asked) == 2
