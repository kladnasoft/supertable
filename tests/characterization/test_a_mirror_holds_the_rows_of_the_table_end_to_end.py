"""
A mirror of a table holds the rows a read of the table returns, through the
public writer.

A mirror (Parquet, Delta, Iceberg) is a copy of the table's files for readers
that know nothing of the table's deletion vector.  Deletes and upserts name
the rows they take out in that vector and leave the files as they are, and
the mirrors copied the files as they are: after

    write k = 1, 2, 3        upsert k = 2        delete k = 3        write k = 4

a read of the table returned ``(1, 'a'), (2, 'b2'), (4, 'd')`` and every
mirror ``(1, 'a'), (2, 'b'), (2, 'b2'), (3, 'c'), (4, 'd')``, with its row
counts to match, until a compaction happened to drain the vector (by default
once it holds a million rows).

The mirror writers are now handed files of live rows
(``supertable/mirroring/mirror_live.py``; its own tests are in
``supertable/tests/test_a_mirror_is_handed_the_rows_that_are_live.py``).
"""
from __future__ import annotations

import importlib
import io
import json
import uuid

import polars as pl
import pytest

import supertable.processing as processing
from supertable.data_reader import DataReader, engine
from supertable.data_writer import DataWriter
from supertable.mirroring import mirror_live
from supertable.mirroring.mirror_formats import MirrorFormats
from supertable.simple_table import SimpleTable
from supertable.super_table import SuperTable

mirror_formats = importlib.import_module("supertable.mirroring.mirror_formats")

ORG = "kladna-soft"
ROLE = "superadmin"
T = "facts"
FORMATS = ["PARQUET", "DELTA", "ICEBERG"]


class Lake:
    def __init__(self, monkeypatch, formats=FORMATS):
        self.sup = f"mirror_{uuid.uuid4().hex[:10]}"
        self.super_table = SuperTable(self.sup, ORG)
        self.storage = self.super_table.storage
        self.writer = DataWriter(super_name=self.sup, organization=ORG)
        MirrorFormats.set_with_lock(self.super_table, formats)
        self.handed = {}                                 # format -> the snapshot its writer was last handed
        for name in ("write_parquet_table", "write_delta_table", "write_iceberg_table"):
            real = getattr(mirror_formats, name)

            def recorded(super_table, table_name, snapshot, _real=real, _name=name):
                self.handed[_name] = snapshot
                return _real(super_table, table_name, snapshot)
            monkeypatch.setattr(mirror_formats, name, recorded)

    def write(self, rows: dict, keys=(), **options):
        return self.writer.write(role_name=ROLE, simple_name=T, data=pl.DataFrame(rows),
                                 overwrite_columns=list(keys), **options)

    def snapshot(self) -> dict:
        return SimpleTable(self.super_table, T).get_simple_table_snapshot()[0]

    def table(self) -> list:
        frame, status, message = DataReader(
            super_name=self.sup, organization=ORG, query=f"SELECT k, v FROM {T}").execute(
            role_name=ROLE, engine=engine.DUCKDB, fullscan=True)
        assert str(status).endswith("OK"), message
        return sorted(frame.rows())

    def _frame(self, path: str) -> pl.DataFrame:
        return pl.read_parquet(io.BytesIO(self.storage.read_bytes(path)))

    def _rows(self, paths) -> list:
        return sorted(row for path in paths for row in self._frame(path).select("k", "v").rows())

    # --- what a reader of each mirror finds ---------------------------------

    def parquet_mirror(self) -> list:
        """Every file in the folder: the folder is the table."""
        folder = f"{ORG}/{self.sup}/parquet/{T}/files"
        return self._rows(self.storage.list_files(folder, "*.parquet"))

    def delta_mirror(self) -> tuple:
        """The files the log names, and what it says of them: the files a
        commit adds and no later commit removes, which is how a reader of a
        Delta table takes them.

        This read the ``add`` lines of the newest commit alone, when every
        commit added every file of the table again.  A commit now holds what
        changed since the one before it (``mirror_delta``)."""
        base = f"{ORG}/{self.sup}/delta/{T}"
        named = {}
        for commit in sorted(self.storage.list_files(f"{base}/_delta_log", "*.json")):
            for line in self.storage.read_text(commit).splitlines():
                action = json.loads(line)
                if "add" in action:
                    named[action["add"]["path"]] = action["add"]
                elif "remove" in action:
                    named.pop(action["remove"]["path"], None)
        adds = list(named.values())
        said = []
        for add in adds:
            frame = self._frame(f"{base}/{add['path']}")
            said.append((int(add["size"]), int(json.loads(add["stats"])["numRecords"]),
                         self.storage.size(f"{base}/{add['path']}"), frame.height))
        return self._rows(f"{base}/{add['path']}" for add in adds), said

    def iceberg_handed(self) -> tuple:
        """The files the Iceberg writer was handed, and what the snapshot says of them."""
        resources = self.handed["write_iceberg_table"]["resources"]
        said = [(int(r["file_size"]), int(r["rows"]), self.storage.size(r["file"]), self._frame(r["file"]).height)
                for r in resources]
        return self._rows(r["file"] for r in resources), said

    def every_mirror_is_the_table(self) -> list:
        table = self.table()
        assert self.parquet_mirror() == table, "the Parquet mirror"
        rows, said = self.delta_mirror()
        assert rows == table, "the Delta mirror"
        assert all(size == real_size and records == real_rows for size, records, real_size, real_rows in said), said
        rows, said = self.iceberg_handed()
        assert rows == table, "the Iceberg mirror"
        assert all(size == real_size and records == real_rows for size, records, real_size, real_rows in said), said
        return table


@pytest.fixture
def lake(hermetic_fakeredis, monkeypatch):
    processing._TOMBSTONE_CACHE.clear()
    yield Lake(monkeypatch)
    processing._TOMBSTONE_CACHE.clear()


# ---------------------------------------------------------------------------

def test_the_audits_table(lake):
    lake.write({"k": [1, 2, 3], "v": ["a", "b", "c"]})
    assert lake.every_mirror_is_the_table() == [(1, "a"), (2, "b"), (3, "c")]

    lake.write({"k": [2], "v": ["b2"]}, keys=["k"])                 # the row (2, 'b') goes into the vector
    assert lake.every_mirror_is_the_table() == [(1, "a"), (2, "b2"), (3, "c")]

    lake.write({"k": [3]}, keys=["k"], delete_only=True)
    assert lake.every_mirror_is_the_table() == [(1, "a"), (2, "b2")]

    lake.write({"k": [4], "v": ["d"]})
    assert lake.every_mirror_is_the_table() == [(1, "a"), (2, "b2"), (4, "d")]
    assert lake.snapshot()["tombstone_rows"] == 2, "the vector is still there: the mirrors do not wait for a drain"


def test_an_unvouched_vector_hides_rows_by_id_across_live_files(lake):
    lake.write({"k": [1], "v": ["a"]})
    lake.write({"k": [2], "v": ["b"]})
    snapshot = lake.snapshot()
    first, second = [resource["file"] for resource in snapshot["resources"]]
    for name, file, rowid, expected in (
            ("one", first, 2, [(1, "a")]),
            ("two", second, 1, [(2, "b")])):
        # A legacy pair can name a different live file from the one holding the row.
        part = f"{ORG}/{lake.sup}/manual/{name}.parquet"
        lake.storage.write_parquet(pl.DataFrame({"__file__": [file], "__rowid__": [rowid]}).to_arrow(), part)
        MirrorFormats.mirror_if_enabled(lake.super_table, T, {**snapshot, "tombstone": [part]})
        assert lake.parquet_mirror() == expected
        assert lake.delta_mirror()[0] == expected
        assert lake.iceberg_handed()[0] == expected


@pytest.mark.parametrize("repair_existing", [False, True])
def test_a_failed_copy_rolls_back_only_new_mirror_destinations(lake, monkeypatch, repair_existing):
    from supertable.mirroring import mirror_parquet

    lake.write({"k": [1], "v": ["a"]})
    prior = lake.parquet_mirror()
    if repair_existing:
        source = lake.snapshot()["resources"][0]["file"]
        existing = f"{ORG}/{lake.sup}/parquet/{T}/{mirror_parquet._mirror_path(source)}"
        lake.storage.write_bytes(existing, b"incomplete old copy")
    MirrorFormats.set_with_lock(lake.super_table, [])
    lake.write({"k": [2], "v": ["b"]})
    lake.write({"k": [3], "v": ["c"]})
    copy = mirror_parquet._binary_copy_if_possible
    written = []

    def fail_last(storage, source, destination):
        written.append(destination)
        if len(written) == 2 + repair_existing:
            storage.write_bytes(destination, b"partial")
            return False
        return copy(storage, source, destination)

    with monkeypatch.context() as fault:
        fault.setattr(mirror_parquet, "_binary_copy_if_possible", fail_last)
        with pytest.raises(RuntimeError, match="Failed to copy"):
            mirror_parquet.write_parquet_table(lake.super_table, T, lake.snapshot())
    assert len(written) == 2 + repair_existing
    assert lake.parquet_mirror() == prior
    mirror_parquet.write_parquet_table(lake.super_table, T, lake.snapshot())
    assert lake.parquet_mirror() == [(1, "a"), (2, "b"), (3, "c")]


def test_local_mirror_byte_copy_fallback_publishes_whole_file(tmp_path, monkeypatch):
    from supertable.mirroring import mirror_parquet
    from supertable.storage.local_storage import LocalStorage

    storage = LocalStorage(tmp_path)
    source = "source.parquet"
    destination = "mirror/files/destination.parquet"
    storage.write_bytes(source, b"whole file")

    def unavailable(*_):
        raise OSError("storage copy is unavailable")

    monkeypatch.setattr(storage, "copy", unavailable)
    monkeypatch.setattr(storage, "write_bytes", unavailable)
    assert mirror_parquet._binary_copy_if_possible(storage, source, destination)
    assert storage.read_bytes(destination) == b"whole file"


def test_a_table_without_deletes_is_mirrored_from_its_own_files(lake):
    """Nothing is made for it: the writers are handed the table's snapshot."""
    lake.write({"k": [1, 2], "v": ["a", "b"]})
    lake.write({"k": [3], "v": ["c"]})

    files = [r["file"] for r in lake.snapshot()["resources"]]
    for name, handed in lake.handed.items():
        assert [r["file"] for r in handed["resources"]] == files, name
    assert lake.storage.list_files(mirror_live.live_dir(lake.super_table, T), "*") == []
    lake.every_mirror_is_the_table()


def test_only_the_file_rows_were_taken_out_of_is_made_again(lake, monkeypatch):
    lake.write({"k": [1, 2, 3], "v": ["a", "b", "c"]})
    lake.write({"k": [10, 11], "v": ["x", "y"]})
    first, second = [r["file"] for r in lake.snapshot()["resources"]]
    lake.write({"k": [2]}, keys=["k"], delete_only=True)

    handed = [r["file"] for r in lake.handed["write_parquet_table"]["resources"]]
    assert handed[1] == second and handed[0] != first
    made = lake.storage.list_files(mirror_live.live_dir(lake.super_table, T), "*")
    assert len(made) == 1 and "_r2_s" in made[0]

    made_again = []
    real = mirror_live._make
    monkeypatch.setattr(mirror_live, "_make", lambda *a, **k: made_again.append(a[4]) or real(*a, **k))
    lake.write({"k": [20], "v": ["z"]})                              # nothing more deleted
    assert made_again == [], "found by its name"
    lake.write({"k": [10]}, keys=["k"], delete_only=True)            # now from the second file
    assert made_again == [second]
    lake.every_mirror_is_the_table()


def test_a_file_with_no_row_left_and_a_delete_of_everything(lake):
    lake.write({"k": [1], "v": ["a"]})
    lake.write({"k": [2, 3], "v": ["b", "c"]})
    lake.write({"k": [1]}, keys=["k"], delete_only=True)
    assert lake.every_mirror_is_the_table() == [(2, "b"), (3, "c")]

    lake.write({"k": [0]}, delete_only=True)                         # every row
    lake.write({"k": [9], "v": ["z"]})
    assert lake.every_mirror_is_the_table() == [(9, "z")]


def test_after_a_compaction_the_mirror_is_the_tables_own_files_again(lake):
    lake.write({"k": [1, 2, 3], "v": ["a", "b", "c"]})
    lake.write({"k": [2], "v": ["b2"]}, keys=["k"])
    assert len(lake.storage.list_files(mirror_live.live_dir(lake.super_table, T), "*")) == 1

    lake.writer.compact(role_name=ROLE, simple_name=T, force_tombstones=True, small_only=True)

    assert lake.snapshot()["tombstone_rows"] == 0
    assert lake.every_mirror_is_the_table() == [(1, "a"), (2, "b2"), (3, "c")]
    assert lake.storage.list_files(mirror_live.live_dir(lake.super_table, T), "*") == []
    files = [r["file"] for r in lake.snapshot()["resources"]]
    assert [r["file"] for r in lake.handed["write_parquet_table"]["resources"]] == files


def test_many_writes_against_a_model(lake):
    import random
    rng = random.Random(7)
    model = {}
    for step in range(30):
        action = rng.random()
        keys = rng.sample(range(12), rng.randint(1, 3))
        if action < 0.35:
            fresh = [k for k in keys if k not in model] or [max(model, default=0) + 1 + step]
            lake.write({"k": fresh, "v": [f"new {step}"] * len(fresh)})
            model.update({k: f"new {step}" for k in fresh})
        elif action < 0.7:
            lake.write({"k": keys, "v": [f"up {step}"] * len(keys)}, keys=["k"])
            model.update({k: f"up {step}" for k in keys})
        elif action < 0.95:
            lake.write({"k": keys}, keys=["k"], delete_only=True)
            for k in keys:
                model.pop(k, None)
        else:
            lake.writer.compact(role_name=ROLE, simple_name=T, force_tombstones=True, small_only=True)
        if not lake.snapshot()["resources"]:
            continue                                     # an emptied table has nothing to read
        assert lake.every_mirror_is_the_table() == sorted(model.items()), step


def test_a_mirror_that_cannot_be_made_stays_as_it_was_and_the_write_is_in(lake, monkeypatch):
    lake.write({"k": [1, 2], "v": ["a", "b"]})
    before = lake.parquet_mirror()

    def unreadable(*args, **kwargs):
        raise OSError("the vector cannot be read")
    monkeypatch.setattr(mirror_formats, "live_snapshot", unreadable)
    from supertable.errors import CommitOutcome, SecondaryOutputError
    with pytest.raises(SecondaryOutputError) as raised:
        lake.write({"k": [1]}, keys=["k"], delete_only=True)

    assert raised.value.supertable_commit is CommitOutcome.PUBLISHED
    assert lake.table() == [(2, "b")], "the primary write is in"
    assert lake.parquet_mirror() == before, "and the mirror is the one before it, not one with the deleted row"
    monkeypatch.undo()


def test_the_iceberg_folder_keeps_one_copy_of_a_files_live_rows(lake):
    """Every delete from a file makes the file of its live rows anew, and the
    Iceberg mirror copied each of them into its folder and removed none: six
    megabytes of table became 185 of mirror over thirty small upserts."""
    from supertable.mirroring.mirror_live import is_live_file

    lake.write({"k": [1, 2, 3, 4, 5, 6], "v": list("abcdef")})
    folder = f"{ORG}/{lake.sup}/iceberg/{T}/data"

    def copies_of_live_files() -> list:
        names = [str(path).rstrip("/").split("/")[-1] for path in lake.storage.list_files(folder, "*")]
        return [name for name in names if is_live_file(name[9:])]

    assert copies_of_live_files() == []
    for key in (1, 2, 3, 4):
        lake.write({"k": [key], "v": ["x"]}, keys=["k"], delete_only=True)
        assert len(copies_of_live_files()) == 1, "the one the mirror names, and not the ones before it"
        assert lake.every_mirror_is_the_table() == lake.table()
    assert [row[0] for row in lake.table()] == [5, 6]


def test_a_table_with_a_file_arrow_cannot_read_whole_is_still_mirrored(lake):
    """A list of a fixed size holding a NULL: after the first delete no
    mirror was made any more, of that write or of any after it."""
    pairs = pl.Series([[1, 2], None, [5, 6]], dtype=pl.Array(pl.Int64, 2))
    lake.writer.write(role_name=ROLE, simple_name=T, overwrite_columns=[],
                      data=pl.DataFrame({"k": [1, 2, 3], "v": list("abc"), "pair": pairs}))

    lake.write({"k": [2], "v": ["x"]}, keys=["k"], delete_only=True)
    assert lake.every_mirror_is_the_table() == [(1, "a"), (3, "c")]

    lake.writer.write(role_name=ROLE, simple_name=T, overwrite_columns=[],
                      data=pl.DataFrame({"k": [7], "v": ["g"], "pair": pairs.slice(0, 1)}))
    assert lake.every_mirror_is_the_table() == [(1, "a"), (3, "c"), (7, "g")]
