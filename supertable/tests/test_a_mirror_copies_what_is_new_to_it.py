"""
A Delta or an Iceberg mirror copies the files that are new to it, removes the
copies of the files the table no longer has, and counts its own versions.

Both writers copied every file of the table into their folder at every write
(a table of 300 files: 308 copies and 25 MB for each appended row group).
The Delta writer named its commits by the table's snapshot version, so a
write that was not mirrored left a hole in the log, a table that was dropped
and written again began at 1 again beside the commits of the table before it,
and no log began at 0; and it added every file again in every commit.  The
Iceberg writer never removed the copy of a data file the table no longer had,
kept every metadata file it ever wrote, and wrote Avro files no reader could
open.

Each mirror now keeps a record of what its newest version holds
(``mirror_common``).  Tested here with real files on a local disk and
snapshots made by hand; through the public writer, and read by delta-rs and
pyiceberg, in
``tests/characterization/test_the_mirrors_are_read_by_delta_and_iceberg_readers_end_to_end.py``.
"""
from __future__ import annotations

import datetime as dt
import json
import os
import struct
import uuid
from types import SimpleNamespace

import polars as pl
import pyarrow.parquet as pq
import pytest

from supertable.mirroring import mirror_common, mirror_delta, mirror_iceberg
from supertable.mirroring.mirror_common import HANDED, STATE_FILE, copy_name
from supertable.mirroring.mirror_delta import write_delta_table
from supertable.mirroring.mirror_iceberg import _write_iceberg_standard, write_iceberg_table
from supertable.storage.local_storage import LocalStorage

T = "facts"

#: The logger the mirrors write to.  Named, so that a test before this one that set the level of that
#: logger does not decide what is caught here.
LOGGER = mirror_common.logger.name


class _Lake:
    """Data files of one table on a local disk, and snapshots that name them."""

    def __init__(self, folder, monkeypatch):
        self.storage = LocalStorage()
        self.super_table = SimpleNamespace(
            organization=str(folder / "org"), super_name="lake", storage=self.storage)
        self.root = os.path.join(self.super_table.organization, "lake")
        self.data_dir = os.path.join(self.root, "tables", T, "data")
        os.makedirs(self.data_dir)
        self.resources = {}
        self.version = 0
        self.copied = []
        real_copy = self.storage.copy
        monkeypatch.setattr(self.storage, "copy",
                            lambda src, dst: self.copied.append(os.path.basename(src)) or real_copy(src, dst))

    # --- the table ----------------------------------------------------------

    def file(self, name: str, frame=None, first: int = 0) -> str:
        if frame is None:
            frame = pl.DataFrame({"k": [first, first + 1], "v": [f"row {first}", f"row {first + 1}"]})
        path = os.path.join(self.data_dir, f"{name}.parquet")
        frame.write_parquet(path)
        self.resources[name] = {"file": path, "file_size": os.path.getsize(path), "rows": frame.height,
                                "columns": frame.width}
        return path

    def snapshot(self, *names, version=None, **handed) -> dict:
        self.version = self.version + 1 if version is None else version
        snapshot = {"snapshot_version": self.version, "resources": [self.resources[name] for name in names],
                    "schema": {"k": "Int64"}}
        if handed:
            snapshot[HANDED] = handed
        return snapshot

    def name(self, name: str) -> str:
        """The name the copy of a file has in a mirror."""
        return copy_name(self.resources[name]["file"])

    def state(self, fmt: str) -> dict:
        with open(os.path.join(self.root, fmt, T, STATE_FILE)) as record:
            return json.load(record)

    # --- the Delta mirror ---------------------------------------------------

    @property
    def delta_dir(self) -> str:
        return os.path.join(self.root, "delta", T)

    def delta(self, *names, **options) -> None:
        write_delta_table(self.super_table, T, self.snapshot(*names, **options))

    def commits(self) -> list:
        return self._in_the_log(".json")

    def checkpoints(self) -> list:
        return self._in_the_log(".checkpoint.parquet")

    def _in_the_log(self, kind: str) -> list:
        log = os.path.join(self.delta_dir, "_delta_log")
        return sorted(int(name[:20]) for name in os.listdir(log)
                      if name[20:] == kind) if os.path.isdir(log) else []

    def commit(self, version: int) -> str:
        return os.path.join(self.delta_dir, "_delta_log", f"{version:020d}.json")

    def actions(self, version: int) -> list:
        with open(self.commit(version)) as commit:
            return [json.loads(line) for line in commit.read().splitlines()]

    def kinds(self, version: int) -> list:
        return [next(iter(action)) for action in self.actions(version)]

    def named(self) -> dict:
        """``name -> add`` of the files the log names: added, and not removed since."""
        named = {}
        for version in self.commits():
            for action in self.actions(version):
                if "add" in action:
                    named[action["add"]["path"]] = action["add"]
                elif "remove" in action:
                    named.pop(action["remove"]["path"], None)
        return {path[len("files/"):]: add for path, add in named.items()}

    def delta_files(self) -> list:
        return sorted(os.listdir(os.path.join(self.delta_dir, "files")))

    def meta(self) -> dict:
        """The newest ``metaData`` of the log."""
        return [action["metaData"] for version in self.commits() for action in self.actions(version)
                if "metaData" in action][-1]

    # --- the Iceberg mirror -------------------------------------------------

    @property
    def iceberg_dir(self) -> str:
        return os.path.join(self.root, "iceberg", T)

    def iceberg(self, *names, **options) -> None:
        _write_iceberg_standard(self.super_table, T, self.snapshot(*names, **options))

    def hint(self) -> int:
        with open(os.path.join(self.iceberg_dir, "metadata", "version-hint.text")) as hint:
            return int(hint.read())

    def metadata(self, version=None) -> dict:
        version = self.hint() if version is None else version
        with open(os.path.join(self.iceberg_dir, "metadata", f"v{version}.metadata.json")) as metadata:
            return json.load(metadata)

    def metadata_files(self) -> list:
        return sorted(os.listdir(os.path.join(self.iceberg_dir, "metadata")))

    def iceberg_files(self) -> list:
        return sorted(os.listdir(os.path.join(self.iceberg_dir, "data")))

    def manifests(self) -> list:
        """The entries of the current snapshot's manifest list."""
        (snapshot,) = self.metadata()["snapshots"]
        return _read_avro(_local(snapshot["manifest-list"]))[2]

    def entries(self) -> list:
        """The entries of every manifest of the current snapshot."""
        return [entry for manifest in self.manifests() for entry in _read_avro(_local(manifest["manifest_path"]))[2]]

    def iceberg_named(self) -> list:
        return sorted(os.path.basename(entry["data_file"]["file_path"]) for entry in self.entries())


@pytest.fixture
def lake(tmp_path, monkeypatch):
    return _Lake(tmp_path, monkeypatch)


def _local(uri: str) -> str:
    assert uri.startswith("file:///"), f"{uri!r}: a path only the writing process understands"
    return uri[len("file://"):]


# ---------------------------------------------------------------------------
# A reader of Avro files, enough for a manifest and a manifest list
# ---------------------------------------------------------------------------

class _Bytes:
    def __init__(self, data: bytes):
        self.data, self.at = data, 0

    def take(self, count: int) -> bytes:
        out = self.data[self.at:self.at + count]
        assert len(out) == count, "the file ends in the middle of a value"
        self.at += count
        return out

    def long(self) -> int:
        shift = value = 0
        while True:
            byte = self.take(1)[0]
            value |= (byte & 0x7F) << shift
            if not byte & 0x80:
                return (value >> 1) ^ -(value & 1)
            shift += 7

    def text(self) -> str:
        return self.take(self.long()).decode("utf-8")


def _datum(data: _Bytes, schema):
    if isinstance(schema, list):
        return _datum(data, schema[data.long()])
    if isinstance(schema, dict) and schema["type"] == "record":
        return {field["name"]: _datum(data, field["type"]) for field in schema["fields"]}
    kind = schema["type"] if isinstance(schema, dict) else schema
    if kind == "null":
        return None
    if kind == "boolean":
        return data.take(1) != b"\x00"
    if kind in ("int", "long"):
        return data.long()
    if kind == "string":
        return data.text()
    if kind == "bytes":
        return data.take(data.long())
    if kind == "double":
        return struct.unpack("<d", data.take(8))[0]
    raise AssertionError(f"a type this reader does not know: {schema!r}")


def _read_avro(path: str):
    """``(header metadata, schema, records)`` of an Avro object container file."""
    with open(path, "rb") as avro:
        data = _Bytes(avro.read())
    assert data.take(4) == b"Obj\x01", "not an Avro file"
    meta = {}
    while True:
        count = data.long()
        if count == 0:
            break
        assert count > 0
        for _ in range(count):
            key = data.text()
            meta[key] = data.take(data.long())
    sync = data.take(16)
    schema = json.loads(meta["avro.schema"])
    records = []
    while data.at < len(data.data):
        count, size = data.long(), data.long()
        block = _Bytes(data.take(size))
        records.extend(_datum(block, schema) for _ in range(count))
        assert block.at == size and data.take(16) == sync
    return meta, schema, records


def _field_ids(schema: dict) -> dict:
    """``field number -> (name, type)`` of an Avro record's fields."""
    return {field["field-id"]: (field["name"], field["type"]) for field in schema["fields"]}


# ---------------------------------------------------------------------------
# Delta: a commit holds what changed
# ---------------------------------------------------------------------------

def test_the_first_commit_is_commit_0_and_says_what_the_table_is(lake):
    a, b = lake.file("a"), lake.file("b", first=10)

    lake.delta("a", "b")

    assert lake.commits() == [0], "a log without a checkpoint has to begin at 0"
    assert lake.kinds(0) == ["commitInfo", "protocol", "metaData", "add", "add"]
    assert lake.actions(0)[1]["protocol"] == {"minReaderVersion": 1, "minWriterVersion": 4}
    meta = lake.meta()
    assert json.loads(meta["schemaString"]) == {"type": "struct", "fields": [
        {"name": "k", "type": "long", "nullable": True, "metadata": {}},
        {"name": "v", "type": "string", "nullable": True, "metadata": {}}]}
    assert meta["id"] == mirror_delta._stable_table_id(lake.super_table.organization, "lake", T)
    assert meta["partitionColumns"] == [] and meta["format"] == {"provider": "parquet", "options": {}}
    named = lake.named()
    assert sorted(named) == sorted([lake.name("a"), lake.name("b")]) == lake.delta_files()
    for source in (a, b):
        add = named[copy_name(source)]
        assert add["size"] == os.path.getsize(source) == os.path.getsize(
            os.path.join(lake.delta_dir, "files", copy_name(source)))
        assert json.loads(add["stats"]) == {"numRecords": 2} and add["dataChange"] is True
        assert add["partitionValues"] == {}
    assert sorted(lake.copied) == ["a.parquet", "b.parquet"]


def test_a_write_copies_and_adds_the_file_that_is_new_and_no_other(lake):
    """Every file was copied again and added again by every commit: the
    table's 300 files for one new one, and to a reader that follows the log
    all its rows were new at every write."""
    lake.file("a"), lake.file("b", first=10)
    lake.delta("a", "b")
    lake.file("c", first=20)
    del lake.copied[:]

    lake.delta("a", "b", "c")

    assert lake.commits() == [0, 1]
    assert lake.kinds(1) == ["commitInfo", "add"], "the columns and the protocol are said when they change"
    assert lake.actions(1)[1]["add"]["path"] == f"files/{lake.name('c')}"
    info = lake.actions(1)[0]["commitInfo"]
    assert (info["operation"], info["isBlindAppend"], info["operationMetrics"]["numFiles"]) == ("WRITE", True, "1")
    assert lake.copied == ["c.parquet"]
    assert sorted(lake.named()) == lake.delta_files() == sorted(lake.name(n) for n in "abc")


def test_a_file_the_table_no_longer_has_is_removed_by_the_commit_and_then_from_the_folder(lake):
    lake.file("a"), lake.file("b", first=10), lake.file("merged", first=0)
    lake.delta("a", "b")
    del lake.copied[:]

    lake.delta("merged")

    assert lake.kinds(1) == ["commitInfo", "remove", "remove", "add"]
    removes = [action["remove"] for action in lake.actions(1) if "remove" in action]
    assert sorted(remove["path"] for remove in removes) == sorted(f"files/{lake.name(n)}" for n in "ab")
    assert all(remove["dataChange"] is True and remove["deletionTimestamp"] > 0 for remove in removes)
    assert lake.actions(1)[0]["commitInfo"]["isBlindAppend"] is False
    assert lake.delta_files() == [lake.name("merged")] == sorted(lake.named())
    assert lake.copied == ["merged.parquet"]


def test_the_copies_are_removed_after_the_commit_that_no_longer_names_them(lake, monkeypatch):
    """Before it is in, the commit before it names them."""
    lake.file("a"), lake.file("b", first=10)
    lake.delta("a", "b")
    order = []
    real_put, real_delete = mirror_common.put_whole, lake.storage.delete
    monkeypatch.setattr(mirror_common, "put_whole",
                        lambda storage, path, data: order.append("commit") or real_put(storage, path, data))
    monkeypatch.setattr(lake.storage, "delete", lambda path: order.append("delete") or real_delete(path))

    lake.delta("a")

    assert order == ["commit", "delete"]


def test_nothing_changed_is_no_commit(lake):
    lake.file("a")
    lake.delta("a")
    record = lake.state("delta")
    del lake.copied[:]

    lake.delta("a")
    lake.delta("a", version=40)

    assert lake.commits() == [0] and lake.copied == []
    assert lake.state("delta") == {**record, "snapshot_version": 40}


def test_the_commits_count_on_whatever_the_tables_versions_are(lake):
    """A commit was named by the table's snapshot version: a write whose
    mirror was skipped left a hole, and a reader refuses a log with one."""
    for at, name in enumerate("abcd"):
        lake.file(name, first=10 * at)

    lake.delta("a", version=3)
    lake.delta("a", "b", version=4)
    lake.delta("a", "b", "c", version=9)           # 5 to 8 were not mirrored
    lake.delta("d", version=1)                     # the table was dropped and written again

    assert lake.commits() == [0, 1, 2, 3]
    assert sorted(lake.named()) == [lake.name("d")] == lake.delta_files()
    assert lake.state("delta")["version"] == 3


@pytest.mark.parametrize("older_step", ["extra_commit", "version_gap", "missing_copy"])
def test_delta_reconciles_an_older_writer_beside_the_mirror_record(lake, older_step):
    deltalake = pytest.importorskip("deltalake")
    lake.file("a", first=1)
    b = lake.file("b", first=3)
    lake.delta("a", version=1)
    record = lake.state("delta")
    if older_step == "missing_copy":
        lake.storage.delete(os.path.join(lake.delta_dir, "files", lake.name("a")))
        desired = ["a", "b"]
        expected = [1, 2, 3, 4]
    else:
        name = f"files/{lake.name('b')}"
        lake.storage.copy(b, os.path.join(lake.delta_dir, name))
        add = dict(next(action["add"] for action in lake.actions(0) if "add" in action),
                   path=name, size=os.path.getsize(b))
        add.pop("stats", None)
        # Older clients add a commit by snapshot version and leave the
        # sidecar from the newer client in place.
        older_version = 1 if older_step == "extra_commit" else 2
        with open(lake.commit(older_version), "w") as commit:
            commit.write(json.dumps({"add": add}) + "\n")
        desired = ["b"]
        expected = [3, 4]
    assert lake.state("delta") == record

    lake.delta(*desired, version=4)
    # A hole is closed by a version that is whole by itself, above it.
    versions = lake.commits()
    assert versions == ([3] if older_step == "version_gap" else list(range(len(versions))))
    assert lake.checkpoints() == ([3] if older_step == "version_gap" else [])
    assert set(lake.named()) == {lake.name(name) for name in desired}
    result = deltalake.DeltaTable(lake.delta_dir).to_pyarrow_table()["k"].to_pylist()
    assert sorted(result) == expected


def test_a_table_with_no_file_yet_has_no_delta_table(lake):
    lake.delta()

    assert lake.commits() == [] and not os.path.exists(os.path.join(lake.delta_dir, STATE_FILE))


def test_a_table_emptied_is_an_empty_table_with_its_columns(lake):
    lake.file("a"), lake.file("b", first=10)
    lake.delta("a")
    columns = lake.meta()["schemaString"]

    lake.delta()

    assert lake.kinds(1) == ["commitInfo", "remove"] and lake.named() == {} and lake.delta_files() == []
    assert lake.state("delta")["schema"] == columns

    lake.delta("b")
    assert lake.kinds(2) == ["commitInfo", "add"] and sorted(lake.named()) == [lake.name("b")]


def test_the_columns_are_said_again_when_they_change_and_only_then(lake):
    lake.file("a")
    lake.file("wider", pl.DataFrame({"k": [5], "v": ["x"], "w": [1.5]}))
    lake.file("c", first=20)
    lake.delta("a")

    lake.delta("a", "wider")
    lake.delta("a", "wider", "c")

    assert lake.kinds(1) == ["commitInfo", "metaData", "add"] and lake.kinds(2) == ["commitInfo", "add"]
    assert [field["name"] for field in json.loads(lake.meta()["schemaString"])["fields"]] == ["k", "v", "w"]
    assert lake.actions(1)[1]["metaData"]["id"] == lake.actions(0)[2]["metaData"]["id"]
    assert lake.actions(1)[1]["metaData"]["createdTime"] == lake.actions(0)[2]["metaData"]["createdTime"]


def test_a_timestamp_without_a_zone_takes_the_protocol_that_can_name_it(lake):
    """And the protocol stays: one only goes up."""
    lake.file("a")
    lake.file("naive", pl.DataFrame({"k": [5], "v": ["x"], "at": [dt.datetime(2024, 1, 2, 3, 4, 5)]}))
    lake.delta("a")

    lake.delta("a", "naive")

    assert lake.kinds(1) == ["commitInfo", "protocol", "metaData", "add"]
    protocol = lake.actions(1)[1]["protocol"]
    assert (protocol["minReaderVersion"], protocol["minWriterVersion"]) == (3, 7)
    assert protocol["readerFeatures"] == ["timestampNtz"] and "timestampNtz" in protocol["writerFeatures"]
    assert {"appendOnly", "invariants", "checkConstraints", "changeDataFeed", "generatedColumns"} <= set(
        protocol["writerFeatures"]), "what writer version 4 stood for"
    fields = {f["name"]: f["type"] for f in json.loads(lake.meta()["schemaString"])["fields"]}
    assert fields["at"] == "timestamp_ntz"

    lake.delta("a")
    assert "protocol" not in lake.kinds(2) and lake.state("delta")["protocol"] == protocol


def test_a_column_with_no_delta_type_is_left_out_and_logged_once(lake, caplog):
    lake.file("odd", pl.DataFrame({"k": [1], "took": [dt.timedelta(seconds=5)],
                                   "at": pl.Series([dt.datetime(2024, 1, 2)], dtype=pl.Datetime("ns"))}))
    lake.file("more", pl.DataFrame({"k": [2], "took": [dt.timedelta(seconds=6)],
                                    "at": pl.Series([dt.datetime(2024, 1, 3)], dtype=pl.Datetime("ns"))}))

    with caplog.at_level("WARNING", logger=LOGGER):
        lake.delta("odd")
        lake.delta("odd", "more")

    assert [f["name"] for f in json.loads(lake.meta()["schemaString"])["fields"]] == ["k"]
    assert sorted(lake.state("delta")["left_out"]) == ["at", "took"]
    said = [record.getMessage() for record in caplog.records if "not in the mirror's schema" in record.getMessage()]
    assert len(said) == 1 and "took" in said[0] and "nanoseconds" in said[0]


def test_a_table_with_no_column_delta_has_a_type_for_is_refused(lake):
    lake.file("odd", pl.DataFrame({"took": [dt.timedelta(seconds=5)]}))

    with pytest.raises(RuntimeError, match="has a Delta type"):
        lake.delta("odd")
    assert lake.commits() == []


def test_the_columns_of_a_new_file_are_taken_from_the_footer_the_write_has(lake, monkeypatch):
    """The write wrote the file and has its footer; the file is not read back."""
    a, b = lake.file("a"), lake.file("b", first=10)
    read = []
    real = lake.storage.read_parquet_metadata
    monkeypatch.setattr(lake.storage, "read_parquet_metadata", lambda path: read.append(path) or real(path))
    monkeypatch.setattr(lake.storage, "read_bytes", lambda path: read.append(path))

    lake.delta("a", footers={a: pq.read_metadata(a)})
    assert read == []

    lake.delta("a", "b")
    assert read == [b], "a file that comes without one is read, and a file the mirror has is not"

    lake.delta("a", "b", footers={})
    assert read == [b]


def test_a_file_whose_columns_cannot_be_read_makes_no_commit(lake):
    lake.file("a")
    lake.delta("a")
    lake.resources["broken"] = {"file": os.path.join(lake.data_dir, "broken.parquet"), "file_size": 3, "rows": 1}
    with open(lake.resources["broken"]["file"], "wb") as broken:
        broken.write(b"not")

    with pytest.raises(Exception):
        lake.delta("a", "broken")

    assert lake.commits() == [0] and lake.state("delta")["version"] == 0


def test_a_file_that_cannot_be_copied_makes_no_commit_and_the_next_write_tries_again(lake, monkeypatch):
    lake.file("a"), lake.file("b", first=10)
    lake.delta("a")
    record = lake.state("delta")
    monkeypatch.setattr(mirror_delta, "_binary_copy_if_possible", lambda storage, src, dst: False)

    with pytest.raises(RuntimeError, match="Failed to copy"):
        lake.delta("a", "b")

    assert lake.commits() == [0] and lake.state("delta") == record
    monkeypatch.undo()
    lake.delta("a", "b")
    assert lake.commits() == [0, 1] and sorted(lake.named()) == lake.delta_files()


def test_a_commit_another_writer_wrote_while_this_one_copied_is_not_written_over(lake, monkeypatch):
    """The mirror is written under the table lock, and a lock can be lost
    while large files are copied.  The commit that is there stands."""
    lake.file("a"), lake.file("b", first=10)
    lake.delta("a")
    real_copy = mirror_delta._binary_copy_if_possible

    def copy_while_another_writer_commits(storage, src, dst):
        with open(lake.commit(1), "w") as theirs:
            theirs.write("theirs\n")
        return real_copy(storage, src, dst)
    monkeypatch.setattr(mirror_delta, "_binary_copy_if_possible", copy_while_another_writer_commits)

    with pytest.raises(RuntimeError, match="another writer"):
        lake.delta("a", "b")

    assert open(lake.commit(1)).read() == "theirs\n" and lake.state("delta")["version"] == 0


def test_a_file_handed_over_again_with_another_size_is_copied_and_added_again(lake):
    """A file of the table is never written twice; were one, the mirror
    would not go on holding the old bytes under its name."""
    path = lake.file("a")
    lake.delta("a")
    pl.DataFrame({"k": [1, 2, 3], "v": ["x", "y", "z"]}).write_parquet(path)
    lake.resources["a"].update(file_size=os.path.getsize(path), rows=3)
    del lake.copied[:]

    lake.delta("a")

    assert lake.copied == ["a.parquet"] and lake.kinds(1) == ["commitInfo", "add"]
    (add,) = lake.named().values()
    assert add["size"] == os.path.getsize(path) and json.loads(add["stats"]) == {"numRecords": 3}


def test_a_file_without_a_row_count_is_added_without_one(lake):
    """A count that is said is one readers answer ``count(*)`` from."""
    lake.file("a")
    del lake.resources["a"]["rows"]

    lake.delta("a")
    lake.delta("a")

    assert "stats" not in lake.actions(0)[3]["add"] and lake.commits() == [0]


def test_the_commit_is_written_whole(lake, monkeypatch):
    """A reader that opens a commit while it is written must not find the
    beginning of one: it is written beside its place and moved there."""
    lake.file("a")
    whole, in_place = [], []
    real_atomic, real_bytes = lake.storage.write_bytes_atomic, lake.storage.write_bytes
    monkeypatch.setattr(lake.storage, "write_bytes_atomic",
                        lambda path, data: whole.append(os.path.basename(path)) or real_atomic(path, data))
    monkeypatch.setattr(lake.storage, "write_bytes",
                        lambda path, data: in_place.append(os.path.basename(path)) or real_bytes(path, data))

    lake.delta("a")

    assert whole == ["00000000000000000000.json"] and in_place == []
    assert os.listdir(os.path.join(lake.delta_dir, "_delta_log")) == ["00000000000000000000.json"]


# ---------------------------------------------------------------------------
# Delta: the record and the log do not agree
# ---------------------------------------------------------------------------

def _old_log(lake, *versions) -> None:
    """Commits as the writer before this one left them: named by the table's
    snapshot version, each with the protocol, the columns and every file."""
    log = os.path.join(lake.delta_dir, "_delta_log")
    os.makedirs(log)
    os.makedirs(os.path.join(lake.delta_dir, "files"))
    for version in versions:
        with open(os.path.join(lake.delta_dir, "files", f"old{version}.parquet"), "wb") as copy:
            copy.write(b"x")
        actions = [
            {"commitInfo": {"timestamp": 1, "operation": "WRITE"}},
            {"protocol": {"minReaderVersion": 1, "minWriterVersion": 4}},
            {"metaData": {"id": mirror_delta._stable_table_id(lake.super_table.organization, "lake", T),
                          "format": {"provider": "parquet", "options": {}},
                          "schemaString": '{"type":"struct","fields":[{"name":"v","type":"float64"}]}',
                          "partitionColumns": [], "configuration": {}, "createdTime": 1}},
            {"add": {"path": f"files/old{version}.parquet", "partitionValues": {}, "size": 1,
                     "modificationTime": 1, "dataChange": True}},
        ]
        with open(os.path.join(log, f"{version:020d}.json"), "w") as commit:
            commit.write("".join(json.dumps(action) + "\n" for action in actions))


def test_the_log_of_the_writer_before_this_one_is_replaced_by_one_above_it(lake, caplog):
    """Its commits were named 1, 3, 4: no commit can be added that makes it a
    log again.  A commit and a checkpoint above it hold the whole table, and
    what is below them goes.  It used to be emptied first and begun again at
    0, and a reader found no table meanwhile
    (``test_a_delta_log_is_replaced_from_above.py``).  To a reader that knew
    the old log the new one is another table."""
    _old_log(lake, 1, 3, 4)
    lake.file("a")

    with caplog.at_level("WARNING", logger=LOGGER):
        lake.delta("a", version=5)

    assert lake.commits() == lake.checkpoints() == [5]
    assert lake.kinds(5) == ["commitInfo", "protocol", "metaData", "remove", "remove", "remove", "add"]
    assert lake.delta_files() == [lake.name("a")] == sorted(lake.named()), "and the copies it left are gone"
    assert lake.meta()["id"] != mirror_delta._stable_table_id(lake.super_table.organization, "lake", T)
    uuid.UUID(lake.meta()["id"])
    assert any("begins again at commit 5" in record.getMessage() for record in caplog.records)

    lake.file("b", first=10)
    lake.delta("a", "b")
    assert lake.commits() == [5, 6] and lake.actions(6)[0]["commitInfo"]["operation"] == "WRITE"


def test_a_log_without_its_record_is_counted_on_from(lake, monkeypatch):
    """The record is worked out from the commits; none of them is written again."""
    lake.file("a"), lake.file("b", first=10), lake.file("c", first=20)
    lake.delta("a")
    lake.delta("a", "b")
    before = [open(lake.commit(version), "rb").read() for version in (0, 1)]
    os.remove(os.path.join(lake.delta_dir, STATE_FILE))
    del lake.copied[:]

    lake.delta("b", "c")

    assert lake.commits() == [0, 1, 2]
    assert [open(lake.commit(version), "rb").read() for version in (0, 1)] == before
    assert lake.kinds(2) == ["commitInfo", "remove", "add"]
    assert lake.copied == ["c.parquet"], "the copies the log names are not made again"
    assert sorted(lake.named()) == sorted([lake.name("b"), lake.name("c")]) == lake.delta_files()
    assert lake.meta()["id"] == mirror_delta._stable_table_id(lake.super_table.organization, "lake", T)
    assert lake.state("delta")["version"] == 2 and len(lake.state("delta")["shapes"]) == 1


def test_a_write_that_stopped_between_its_commit_and_its_record(lake, caplog):
    """The commit is in, and may have been read: it is not written again."""
    lake.file("a"), lake.file("b", first=10), lake.file("c", first=20)
    lake.delta("a")
    record = open(os.path.join(lake.delta_dir, STATE_FILE)).read()
    lake.delta("a", "b")
    commit_1 = open(lake.commit(1), "rb").read()
    with open(os.path.join(lake.delta_dir, STATE_FILE), "w") as state:
        state.write(record)                         # as if the record of commit 1 had not been written

    with caplog.at_level("WARNING", logger=LOGGER):
        lake.delta("a", "b", "c")

    assert lake.commits() == [0, 1, 2] and open(lake.commit(1), "rb").read() == commit_1
    assert lake.kinds(2) == ["commitInfo", "add"] and lake.actions(2)[1]["add"]["path"] == f"files/{lake.name('c')}"
    assert sorted(lake.named()) == lake.delta_files() == sorted(lake.name(n) for n in "abc")
    assert any("worked out from the log" in record.getMessage() for record in caplog.records)


def test_a_log_with_a_commit_missing_in_the_middle_begins_again_when_it_is_tidied(lake, caplog):
    """A reader refuses a log with a hole.  The record still fits the log's
    newest commit, so a write, which looks at that commit alone, does not
    see it; a tidying lists the log, and a compaction asks for one."""
    for at, name in enumerate("abc"):
        lake.file(name, first=10 * at)
    lake.delta("a")
    lake.delta("a", "b")
    lake.delta("a", "b", "c")
    first_id = lake.meta()["id"]
    os.remove(lake.commit(1))

    lake.delta("a", "b", "c")
    assert lake.commits() == [0, 2], "not looked for by a write"

    with caplog.at_level("WARNING", logger=LOGGER):
        lake.delta("a", "b", "c", tidy=True)

    assert lake.commits() == lake.checkpoints() == [3] and lake.meta()["id"] != first_id
    assert sorted(lake.named()) == lake.delta_files() == sorted(lake.name(n) for n in "abc")
    assert any("commits are missing from the log" in record.getMessage() for record in caplog.records)


def test_a_log_that_lost_its_newest_commit_is_counted_on_from_what_is_left(lake):
    lake.file("a"), lake.file("b", first=10)
    lake.delta("a")
    lake.delta("a", "b")
    os.remove(lake.commit(1))

    lake.delta("a", "b")

    assert lake.commits() == [0, 1] and sorted(lake.named()) == lake.delta_files() == sorted(
        [lake.name("a"), lake.name("b")])


def test_a_record_that_cannot_be_understood_is_worked_out_again(lake):
    lake.file("a"), lake.file("b", first=10)
    lake.delta("a")
    for damaged in ("{not json", json.dumps({"layout": 99}), json.dumps({"layout": 1, "format": "iceberg"})):
        with open(os.path.join(lake.delta_dir, STATE_FILE), "w") as state:
            state.write(damaged)
        lake.delta("a")
        assert lake.commits() == [0] and lake.state("delta")["version"] == 0
    lake.delta("a", "b")
    assert lake.commits() == [0, 1]


def test_a_record_that_is_there_and_cannot_be_fetched_makes_no_commit(lake, monkeypatch):
    """Taking it for lost would begin the mirror anew for a fault that passes."""
    lake.file("a"), lake.file("b", first=10)
    lake.delta("a")

    def unreachable(path):
        raise OSError("the storage does not answer")
    monkeypatch.setattr(lake.storage, "read_json", unreachable)

    with pytest.raises(OSError):
        lake.delta("a", "b")
    monkeypatch.undo()
    assert lake.commits() == [0]


def test_what_no_commit_names_is_removed_when_the_folder_is_tidied(lake):
    """Left by a write that stopped after its copies; a listing finds it,
    which a compaction pays for and a write does not."""
    lake.file("a"), lake.file("b", first=10)
    lake.delta("a")
    stray = os.path.join(lake.delta_dir, "files", "12345678_left_behind.parquet")
    with open(stray, "wb") as left:
        left.write(b"x")

    lake.delta("a", "b")
    assert os.path.exists(stray)

    lake.delta("a", "b", tidy=True)
    assert not os.path.exists(stray) and lake.delta_files() == sorted([lake.name("a"), lake.name("b")])
    assert lake.commits() == [0, 1], "tidying is no commit"


def test_a_copy_the_log_names_that_is_gone_is_put_back_when_the_folder_is_tidied(lake, caplog):
    """Removed by whatever removes files that is not this library."""
    lake.file("a"), lake.file("b", first=10)
    lake.delta("a", "b")
    lost = os.path.join(lake.delta_dir, "files", lake.name("b"))
    os.remove(lost)

    lake.delta("a", "b")
    assert not os.path.exists(lost), "a write does not list the folder"

    with caplog.at_level("WARNING", logger=LOGGER):
        lake.delta("a", "b", tidy=True)

    assert os.path.getsize(lost) == lake.resources["b"]["file_size"] and lake.commits() == [0]
    assert any("copied again" in record.getMessage() for record in caplog.records)


def test_delta_rs_reads_the_log(lake):
    deltalake = pytest.importorskip("deltalake")
    lake.file("a"), lake.file("b", first=10), lake.file("c", first=20)
    lake.delta("a", version=4)
    lake.delta("a", "b", version=9)
    lake.delta("b", "c", version=2)

    table = deltalake.DeltaTable(lake.delta_dir)

    assert table.version() == 2
    assert sorted(pl.from_arrow(table.to_pyarrow_table()).rows()) == [
        (10, "row 10"), (11, "row 11"), (20, "row 20"), (21, "row 21")]


# ---------------------------------------------------------------------------
# Iceberg: the metadata, field by field
# ---------------------------------------------------------------------------

def test_the_table_metadata_has_what_format_version_2_requires(lake):
    lake.file("a"), lake.file("b", first=10)

    lake.iceberg("a", "b")

    metadata = lake.metadata()
    assert metadata["format-version"] == 2
    uuid.UUID(metadata["table-uuid"])
    assert metadata["location"] == "file://" + os.path.abspath(lake.iceberg_dir)
    assert metadata["last-sequence-number"] == 1 and metadata["last-updated-ms"] > 0
    assert metadata["current-schema-id"] == 0 and metadata["last-column-id"] == 2
    (schema,) = metadata["schemas"]
    assert schema == {"type": "struct", "schema-id": 0, "fields": [
        {"id": 1, "name": "k", "required": False, "type": "long"},
        {"id": 2, "name": "v", "required": False, "type": "string"}]}
    assert metadata["partition-specs"] == [{"spec-id": 0, "fields": []}] and metadata["default-spec-id"] == 0
    assert metadata["last-partition-id"] == 999
    assert metadata["sort-orders"] == [{"order-id": 0, "fields": []}] and metadata["default-sort-order-id"] == 0
    (snapshot,) = metadata["snapshots"]
    assert metadata["current-snapshot-id"] == snapshot["snapshot-id"] > 0
    assert metadata["refs"] == {"main": {"snapshot-id": snapshot["snapshot-id"], "type": "branch"}}
    assert snapshot["sequence-number"] == 1 and snapshot["schema-id"] == 0 and snapshot["timestamp-ms"] > 0
    assert "parent-snapshot-id" not in snapshot
    assert snapshot["summary"]["operation"] == "append"
    assert (snapshot["summary"]["total-data-files"], snapshot["summary"]["total-records"]) == ("2", "4")
    assert os.path.isfile(_local(snapshot["manifest-list"]))
    # The files carry no field numbers: the property that says which name is which field.
    assert json.loads(metadata["properties"]["schema.name-mapping.default"]) == [
        {"field-id": 1, "names": ["k"]}, {"field-id": 2, "names": ["v"]}]


def test_the_manifest_list_has_the_fields_the_specification_numbers(lake):
    lake.file("a"), lake.file("b", first=10)
    lake.iceberg("a", "b")
    (snapshot,) = lake.metadata()["snapshots"]

    meta, schema, records = _read_avro(_local(snapshot["manifest-list"]))

    assert meta["avro.codec"] == b"null", "a file that does not name its codec is refused by pyiceberg"
    assert _field_ids(schema) == {
        500: ("manifest_path", "string"), 501: ("manifest_length", "long"), 502: ("partition_spec_id", "int"),
        517: ("content", "int"), 515: ("sequence_number", "long"), 516: ("min_sequence_number", "long"),
        503: ("added_snapshot_id", "long"), 504: ("added_files_count", "int"),
        505: ("existing_files_count", "int"), 506: ("deleted_files_count", "int"),
        512: ("added_rows_count", "long"), 513: ("existing_rows_count", "long"),
        514: ("deleted_rows_count", "long"),
    }
    (manifest,) = records
    assert manifest["manifest_length"] == os.path.getsize(_local(manifest["manifest_path"]))
    assert (manifest["partition_spec_id"], manifest["content"]) == (0, 0)
    assert manifest["sequence_number"] == manifest["min_sequence_number"] == snapshot["sequence-number"]
    assert manifest["added_snapshot_id"] == snapshot["snapshot-id"]
    assert (manifest["added_files_count"], manifest["existing_files_count"], manifest["deleted_files_count"]) == (2, 0, 0)
    assert (manifest["added_rows_count"], manifest["existing_rows_count"], manifest["deleted_rows_count"]) == (4, 0, 0)


def test_the_manifest_has_the_fields_the_specification_numbers(lake):
    a, b = lake.file("a"), lake.file("b", first=10)
    lake.iceberg("a", "b")
    metadata = lake.metadata()
    (manifest,) = lake.manifests()

    meta, schema, entries = _read_avro(_local(manifest["manifest_path"]))

    assert json.loads(meta["schema"]) == metadata["schemas"][0] and meta["schema-id"] == b"0"
    assert (meta["partition-spec"], meta["partition-spec-id"]) == (b"[]", b"0")
    assert (meta["format-version"], meta["content"], meta["avro.codec"]) == (b"2", b"data", b"null")
    fields = _field_ids(schema)
    assert {number: name for number, (name, _kind) in fields.items()} == {
        0: "status", 1: "snapshot_id", 3: "sequence_number", 4: "file_sequence_number", 2: "data_file"}
    assert fields[0][1] == "int" and fields[1][1] == ["null", "long"]
    data_file = _field_ids(fields[2][1])
    assert {number: name for number, (name, _kind) in data_file.items()} == {
        134: "content", 100: "file_path", 101: "file_format", 102: "partition",
        103: "record_count", 104: "file_size_in_bytes"}
    assert data_file[102][1]["type"] == "record" and data_file[102][1]["fields"] == [], "an unpartitioned table"
    assert [(data_file[n][1]) for n in (134, 100, 101, 103, 104)] == ["int", "string", "string", "long", "long"]

    assert len(entries) == 2
    for entry, source in zip(entries, (a, b)):
        assert entry["status"] == 1 and entry["snapshot_id"] == metadata["current-snapshot-id"]
        assert entry["sequence_number"] is None and entry["file_sequence_number"] is None, "the snapshot's"
        said = entry["data_file"]
        assert (said["content"], said["file_format"], said["partition"]) == (0, "PARQUET", {})
        copy = _local(said["file_path"])
        assert copy == os.path.join(os.path.abspath(lake.iceberg_dir), "data", copy_name(source))
        assert said["file_size_in_bytes"] == os.path.getsize(source) == os.path.getsize(copy)
        assert said["record_count"] == 2


def test_the_entries_of_a_manifest_are_the_bytes_the_schema_gives():
    """Every version names every file, so the entries are written directly
    and not through the schema, value by value (50 microseconds a file, most
    of what the mirror cost a write to a table of 3,000 files).  The two have
    to agree: a field added to the schema has to be added there."""
    schema = mirror_iceberg._manifest_file_avro_schema()
    snapshot_id = 9023986522774498095
    files = [("file:///lake/iceberg/t/data/a.parquet", 3, 1234), ("s3://bucket/\u00fc/b.parquet", 0, 0),
             ("x" * 300, 2 ** 40, 2 ** 33), ("", 1, 127), ("p", 64, 128)]

    by_the_schema = b"".join(mirror_iceberg._encode_datum(schema, {
        "status": 1, "snapshot_id": snapshot_id, "sequence_number": None, "file_sequence_number": None,
        "data_file": {"content": 0, "file_path": where, "file_format": "PARQUET", "partition": {},
                      "record_count": rows, "file_size_in_bytes": size},
    }) for where, rows, size in files)

    assert mirror_iceberg._manifest_entries(snapshot_id, files) == by_the_schema
    assert mirror_iceberg._manifest_entries(snapshot_id, []) == b""


def test_the_schema_has_the_tables_columns_each_with_its_number(lake):
    """It had no fields: it was made from a list, and a snapshot's schema is a dict."""
    lake.file("typed", pl.DataFrame({
        "k": pl.Series([1], dtype=pl.Int64), "n": pl.Series([1], dtype=pl.Int16),
        "x": pl.Series([1.5], dtype=pl.Float64), "tags": pl.Series([[1]], dtype=pl.List(pl.Int64)),
        "st": pl.Series([{"a": 1, "t": "q"}], dtype=pl.Struct({"a": pl.Int64, "t": pl.Utf8})),
    }))

    lake.iceberg("typed")

    fields = lake.metadata()["schemas"][0]["fields"]
    assert [(f["id"], f["name"], f["required"]) for f in fields] == [
        (1, "k", False), (2, "n", False), (3, "x", False), (4, "tags", False), (6, "st", False)]
    assert [f["type"] for f in fields[:3]] == ["long", "int", "double"]
    assert fields[3]["type"] == {"type": "list", "element-id": 5, "element": "long", "element-required": False}
    assert fields[4]["type"] == {"type": "struct", "fields": [
        {"id": 7, "name": "a", "required": False, "type": "long"},
        {"id": 8, "name": "t", "required": False, "type": "string"}]}
    assert lake.metadata()["last-column-id"] == 8


def test_a_column_keeps_its_number_and_a_new_one_gets_the_next(lake):
    lake.file("a")
    lake.file("wider", pl.DataFrame({"w": [1.5], "v": ["x"], "k": [5]}))
    lake.iceberg("a")
    assert lake.metadata()["current-schema-id"] == 0

    lake.iceberg("a", "wider")

    metadata = lake.metadata()
    assert [(f["id"], f["name"]) for f in metadata["schemas"][0]["fields"]] == [(1, "k"), (2, "v"), (3, "w")]
    assert metadata["current-schema-id"] == 1 == metadata["schemas"][0]["schema-id"] == metadata["snapshots"][0]["schema-id"]
    assert metadata["last-column-id"] == 3

    lake.iceberg("wider")                             # the file that had only k and v is gone
    again = lake.metadata()
    assert [(f["id"], f["name"]) for f in again["schemas"][0]["fields"]] == [(1, "k"), (2, "v"), (3, "w")]
    assert again["current-schema-id"] == 1, "the same schema is the same schema"


# ---------------------------------------------------------------------------
# Iceberg: what is copied, what is kept
# ---------------------------------------------------------------------------

def test_iceberg_copies_the_file_that_is_new_and_no_other(lake):
    lake.file("a"), lake.file("b", first=10), lake.file("c", first=20)
    lake.iceberg("a", "b")
    del lake.copied[:]

    lake.iceberg("a", "b", "c")

    assert lake.copied == ["c.parquet"]
    assert lake.iceberg_named() == lake.iceberg_files() == sorted(lake.name(n) for n in "abc")
    assert lake.metadata()["snapshots"][0]["summary"]["total-data-files"] == "3"


def test_the_iceberg_folder_holds_no_copy_the_version_does_not_name(lake):
    """The copy of a data file the table no longer had was never removed."""
    lake.file("a"), lake.file("b", first=10), lake.file("merged")
    lake.iceberg("a", "b")
    del lake.copied[:]

    lake.iceberg("merged")

    assert lake.iceberg_files() == [lake.name("merged")] == lake.iceberg_named()
    assert lake.copied == ["merged.parquet"]


def test_the_copies_go_after_the_version_that_does_not_name_them(lake, monkeypatch):
    lake.file("a"), lake.file("b", first=10)
    lake.iceberg("a", "b")
    seen = []
    real_delete = lake.storage.delete

    def delete(path):
        if os.sep + "data" + os.sep in path:
            seen.append(lake.hint())
        return real_delete(path)
    monkeypatch.setattr(lake.storage, "delete", delete)

    lake.iceberg("a")

    assert seen == [2], "the version a reader is pointed to is the one that does not name it"


def test_iceberg_versions_count_on_whatever_the_tables_are(lake):
    """They were the table's snapshot version plus one: a table that was
    dropped and written again began at 2 again, below the versions of the
    table before it, and a reader that looks for the newest found one of
    those."""
    for at, name in enumerate("abc"):
        lake.file(name, first=10 * at)

    lake.iceberg("a", version=7)
    lake.iceberg("a", "b", version=8)
    first_uuid = lake.metadata()["table-uuid"]
    lake.iceberg("c", version=1)                       # dropped and written again

    assert lake.hint() == 3 and lake.iceberg_named() == [lake.name("c")] == lake.iceberg_files()
    metadata = lake.metadata()
    assert metadata["last-sequence-number"] == 3 == metadata["snapshots"][0]["sequence-number"]
    assert metadata["table-uuid"] == first_uuid
    assert not os.path.exists(os.path.join(lake.iceberg_dir, "metadata", "v4.metadata.json"))


def test_a_version_that_is_there_is_never_written_over(lake, monkeypatch):
    """A write that stopped after its metadata and before its record: a
    reader may have read that version.  The next one counts on from it, in
    its name, its sequence number and the numbers of its columns."""
    lake.file("a"), lake.file("b", pl.DataFrame({"k": [10], "v": ["x"], "w": [1.5]}))
    lake.file("c", pl.DataFrame({"k": [20], "v": ["y"], "z": [True]}))
    lake.iceberg("a")
    record = open(os.path.join(lake.iceberg_dir, STATE_FILE)).read()
    lake.iceberg("a", "b")                               # version 2: a column w, field 3
    with open(os.path.join(lake.iceberg_dir, STATE_FILE), "w") as state:
        state.write(record)                              # as if the record of version 2 had not been written
    written = []
    real_put = mirror_common.put_whole
    monkeypatch.setattr(mirror_common, "put_whole", lambda storage, path, data: written.append(
        os.path.basename(path)) or real_put(storage, path, data))

    lake.iceberg("a", "c")                               # the table went on: no w, a column z

    assert written == ["v3.metadata.json", "version-hint.text"] and lake.hint() == 3
    metadata = lake.metadata()
    assert metadata["last-sequence-number"] == 3, "after version 2's, not beside it"
    assert [(f["id"], f["name"]) for f in metadata["schemas"][0]["fields"]] == [(1, "k"), (2, "v"), (4, "z")], (
        "field 3 was w to a reader of version 2")
    assert metadata["current-schema-id"] == 2
    assert lake.iceberg_named() == lake.iceberg_files() == sorted([lake.name("a"), lake.name("c")])


def test_iceberg_nothing_changed_writes_nothing(lake):
    lake.file("a")
    lake.iceberg("a")
    files, record = lake.metadata_files(), lake.state("iceberg")
    del lake.copied[:]

    lake.iceberg("a")
    lake.iceberg("a", version=30)

    assert lake.metadata_files() == files and lake.copied == []
    assert lake.state("iceberg") == {**record, "snapshot_version": 30}


def test_the_metadata_folder_keeps_the_newest_version_and_the_one_before_it(lake):
    """Every write left three files there for good: 946 after 315 writes."""
    names = []
    for at in range(6):
        names.append(f"f{at}")
        lake.file(names[-1], first=10 * at)
        lake.iceberg(*names)

    kept = lake.metadata_files()

    assert len(kept) == 7 and "version-hint.text" in kept
    assert sorted(name for name in kept if name.endswith(".metadata.json")) == ["v5.metadata.json", "v6.metadata.json"]
    for version in (5, 6):                               # both can still be read through
        (snapshot,) = lake.metadata(version)["snapshots"]
        for manifest in _read_avro(_local(snapshot["manifest-list"]))[2]:
            assert os.path.isfile(_local(manifest["manifest_path"]))


def test_an_emptied_table_is_a_snapshot_of_no_files(lake):
    lake.file("a"), lake.file("b", first=10)
    lake.iceberg("a")
    fields = lake.metadata()["schemas"][0]["fields"]

    lake.iceberg()

    metadata = lake.metadata()
    assert lake.manifests() == [] and lake.iceberg_files() == []
    assert metadata["schemas"][0]["fields"] == fields and metadata["current-schema-id"] == 0
    assert metadata["snapshots"][0]["summary"]["total-data-files"] == "0"

    lake.iceberg("b")
    assert lake.iceberg_named() == [lake.name("b")] and lake.metadata()["schemas"][0]["fields"] == fields


def test_a_table_with_no_file_yet_has_no_iceberg_table(lake):
    lake.iceberg()

    assert lake.metadata_files() == [] and not os.path.exists(os.path.join(lake.iceberg_dir, STATE_FILE))


def test_an_iceberg_file_that_cannot_be_copied_makes_no_version(lake, monkeypatch):
    """It was named where it lies in the table's own folder instead, which
    the table deletes it from when it is done with it."""
    lake.file("a"), lake.file("b", first=10)
    lake.iceberg("a")
    monkeypatch.setattr(mirror_iceberg, "_binary_copy_if_possible", lambda storage, src, dst: False)

    with pytest.raises(RuntimeError, match="Failed to copy"):
        lake.iceberg("a", "b")

    assert lake.hint() == 1 and lake.iceberg_named() == [lake.name("a")]
    monkeypatch.undo()
    lake.iceberg("a", "b")
    assert lake.hint() == 2 and lake.iceberg_named() == lake.iceberg_files()


def test_a_version_another_writer_wrote_while_this_one_copied_is_not_written_over(lake, monkeypatch):
    lake.file("a"), lake.file("b", first=10)
    lake.iceberg("a")
    theirs = os.path.join(lake.iceberg_dir, "metadata", "v2.metadata.json")
    real_copy = mirror_iceberg._binary_copy_if_possible

    def copy_while_another_writer_commits(storage, src, dst):
        with open(theirs, "w") as metadata:
            metadata.write("{}")
        return real_copy(storage, src, dst)
    monkeypatch.setattr(mirror_iceberg, "_binary_copy_if_possible", copy_while_another_writer_commits)

    with pytest.raises(RuntimeError, match="another writer"):
        lake.iceberg("a", "b")

    assert open(theirs).read() == "{}" and lake.hint() == 1 and lake.state("iceberg")["version"] == 1


def test_iceberg_takes_a_new_files_columns_from_the_footer_the_write_has(lake, monkeypatch):
    a, b = lake.file("a"), lake.file("b", first=10)
    read = []
    real = lake.storage.read_parquet_metadata
    monkeypatch.setattr(lake.storage, "read_parquet_metadata", lambda path: read.append(path) or real(path))

    lake.iceberg("a", footers={a: pq.read_metadata(a)})
    lake.iceberg("a", "b")

    assert read == [b]


@pytest.mark.parametrize("fmt", ["delta", "iceberg"])
def test_a_copy_that_was_cut_off_is_not_left_under_the_name_of_a_whole_one(lake, monkeypatch, fmt):
    """A tidying goes by the names in the folder: the beginning of a file that
    a full disk left there was a file that is there, for good."""
    copy = os.path.join(lake.root, fmt, T, "files" if fmt == "delta" else "data")
    lake.file("a"), lake.file("b", first=2)
    getattr(lake, fmt)("a", "b")
    os.remove(os.path.join(copy, lake.name("a")))

    def full(*args):
        raise OSError(28, "No space left on device")

    def cut_off(path, data):
        with open(path, "wb") as beginning:
            beginning.write(data[:50])
        full()
    with monkeypatch.context() as broken:
        broken.setattr(lake.storage, "copy", full)
        broken.setattr(lake.storage, "write_bytes", cut_off)
        broken.setattr(lake.storage, "write_bytes_atomic", full)
        getattr(lake, fmt)("a", "b", tidy=True)
    getattr(lake, fmt)("a", "b", tidy=True)

    assert os.path.getsize(os.path.join(copy, lake.name("a"))) == lake.resources["a"]["file_size"]


def test_iceberg_tidying_removes_what_no_version_names(lake):
    lake.file("a"), lake.file("b", first=10)
    lake.iceberg("a")
    strays = [os.path.join(lake.iceberg_dir, "data", "12345678_left_behind.parquet"),
              os.path.join(lake.iceberg_dir, "metadata", "0000-left-behind.avro")]
    for stray in strays:
        with open(stray, "wb") as left:
            left.write(b"x")

    lake.iceberg("a", "b")
    assert all(os.path.exists(stray) for stray in strays)

    lake.iceberg("a", "b", tidy=True)
    assert not any(os.path.exists(stray) for stray in strays)
    assert lake.hint() == 2 and lake.iceberg_named() == lake.iceberg_files()
    assert "version-hint.text" in lake.metadata_files()


def test_an_iceberg_copy_that_is_gone_is_put_back_when_the_folder_is_tidied(lake):
    lake.file("a"), lake.file("b", first=10)
    lake.iceberg("a", "b")
    lost = os.path.join(lake.iceberg_dir, "data", lake.name("b"))
    os.remove(lost)

    lake.iceberg("a", "b", tidy=True)

    assert os.path.getsize(lost) == lake.resources["b"]["file_size"] and lake.hint() == 1


def _old_iceberg(lake, version: int = 5) -> str:
    """A mirror as the writer before this one left it: a schema without
    fields, paths only its process understood, and every copy it ever made."""
    metadata_dir = os.path.join(lake.iceberg_dir, "metadata")
    os.makedirs(metadata_dir)
    os.makedirs(os.path.join(lake.iceberg_dir, "data"))
    table_uuid = str(uuid.uuid4())
    for at in range(3, version + 1):
        with open(os.path.join(metadata_dir, f"v{at}.metadata.json"), "w") as metadata:
            json.dump({
                "format-version": 2, "table-uuid": table_uuid, "location": "org/lake/iceberg/facts",
                "last-sequence-number": at, "last-column-id": 0, "current-schema-id": 0,
                "schemas": [{"type": "struct", "schema-id": 0, "fields": []}],
                "snapshots": [{"snapshot-id": at, "manifest-list": f"org/lake/iceberg/facts/metadata/snap-{at}.avro"}],
            }, metadata)
        for name in (f"snap-{at}.avro", f"{at:032d}.avro"):
            with open(os.path.join(metadata_dir, name), "wb") as avro:
                avro.write(b"x")
        with open(os.path.join(lake.iceberg_dir, "data", f"0000000{at}_old_data.parquet"), "wb") as copy:
            copy.write(b"x")
    with open(os.path.join(metadata_dir, "version-hint.text"), "w") as hint:
        hint.write(str(version))
    return table_uuid


def test_the_mirror_of_the_writer_before_this_one_is_made_anew_as_the_same_table(lake):
    table_uuid = _old_iceberg(lake, version=5)
    lake.file("a")

    lake.iceberg("a", version=2)

    assert lake.hint() == 6, "above every version that was there"
    metadata = lake.metadata()
    assert metadata["table-uuid"] == table_uuid, "to a reader it is the table it was"
    assert metadata["last-sequence-number"] == 6
    assert metadata["location"] == "file://" + os.path.abspath(lake.iceberg_dir)
    assert [f["name"] for f in metadata["schemas"][0]["fields"]] == ["k", "v"]
    assert metadata["current-schema-id"] == 1, "not the schema the table had under 0"
    assert lake.iceberg_files() == [lake.name("a")] == lake.iceberg_named(), "the copies it never removed are gone"
    assert len(lake.metadata_files()) == 4, "and so are its metadata files"


def test_a_record_whose_version_is_gone_makes_the_iceberg_mirror_anew(lake):
    lake.file("a"), lake.file("b", first=10)
    lake.iceberg("a")
    lake.iceberg("a", "b")
    table_uuid = lake.metadata()["table-uuid"]
    os.remove(os.path.join(lake.iceberg_dir, "metadata", "v2.metadata.json"))
    del lake.copied[:]

    lake.iceberg("a", "b")

    assert lake.hint() == 3 and lake.metadata()["table-uuid"] == table_uuid
    assert sorted(lake.copied) == ["a.parquet", "b.parquet"], "what the folder holds is not counted on"
    assert lake.iceberg_named() == lake.iceberg_files()


def test_a_file_without_a_row_count_is_counted_for_the_manifest(lake):
    """A manifest has to say how many rows a file has: readers answer
    ``count(*)`` from it."""
    lake.file("a", pl.DataFrame({"k": [1, 2, 3], "v": ["x", "y", "z"]}))
    del lake.resources["a"]["rows"]

    lake.iceberg("a")

    (entry,) = lake.entries()
    assert entry["data_file"]["record_count"] == 3


def test_when_the_standard_writer_fails_the_last_standard_version_stays(lake, monkeypatch, caplog):
    """The public writer then writes its own JSON form, as it did; the
    version a reader of Iceberg is pointed to is not touched.  No reader of
    Iceberg reads the other form, so the failure is raised for the write to
    report it: it was logged alone, and the mirror stayed behind the table
    under a status of ``ok``."""
    lake.file("a"), lake.file("b", first=10)
    write_iceberg_table(lake.super_table, T, lake.snapshot("a"))
    monkeypatch.setattr(mirror_iceberg, "_binary_copy_if_possible", lambda storage, src, dst: False)

    with caplog.at_level("WARNING", logger=LOGGER), pytest.raises(RuntimeError, match="Failed to copy data file"):
        write_iceberg_table(lake.super_table, T, lake.snapshot("a", "b"))

    assert lake.hint() == 1 and lake.iceberg_named() == [lake.name("a")]
    assert any("falling back to iceberg-lite" in record.getMessage() for record in caplog.records)


def test_pyiceberg_reads_the_table(lake):
    pytest.importorskip("pyiceberg")
    from pyiceberg.table import StaticTable

    lake.file("a"), lake.file("b", first=10), lake.file("c", first=20)
    lake.iceberg("a", version=4)
    lake.iceberg("a", "b", version=9)
    lake.iceberg("b", "c", version=2)

    table = StaticTable.from_metadata(
        "file://" + os.path.join(os.path.abspath(lake.iceberg_dir), "metadata", f"v{lake.hint()}.metadata.json"))

    assert [(f.field_id, f.name) for f in table.schema().fields] == [(1, "k"), (2, "v")]
    assert sorted(pl.from_arrow(table.scan().to_arrow()).rows()) == [
        (10, "row 10"), (11, "row 11"), (20, "row 20"), (21, "row 21")]


# ---------------------------------------------------------------------------
# Where a file is, to a reader outside this process
# ---------------------------------------------------------------------------

class _Stored:
    """A storage that is not the local one: what the writer looks at."""

    def __init__(self, base_prefix="", **attributes):
        self.base_prefix = base_prefix
        self.__dict__.update(attributes)

    def _with_base(self, path):
        path = path.strip("/")
        return f"{self.base_prefix}/{path}" if self.base_prefix else path


def test_a_local_file_is_named_by_its_whole_path(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    storage = LocalStorage(root=tmp_path / "lake files")
    uri = mirror_iceberg._storage_path_to_uri(storage, "org/lake/iceberg/t/data/f.parquet")
    assert uri == f"file://{tmp_path}/lake files/org/lake/iceberg/t/data/f.parquet"


def test_an_object_is_named_by_its_bucket_and_its_whole_key():
    """The key under the storage's base prefix, which was left out."""
    to_uri = mirror_iceberg._storage_path_to_uri

    assert to_uri(_Stored(bucket_name="lakes"), "org/t/f.parquet") == "s3://lakes/org/t/f.parquet"
    assert to_uri(_Stored("prod/one", bucket_name="lakes"), "/org/t/f.parquet") == "s3://lakes/prod/one/org/t/f.parquet"
    assert to_uri(_Stored(bucket_name="lakes"), "s3://elsewhere/f.parquet") == "s3://elsewhere/f.parquet"

    class GCSStorage(_Stored):
        pass

    gcs = GCSStorage("p", bucket_name="lakes", bucket=object())
    assert to_uri(gcs, "org/t/f.parquet") == "gs://lakes/p/org/t/f.parquet"

    azure = _Stored("p", container_name="lakes", svc=SimpleNamespace(account_name="acct"))
    assert to_uri(azure, "org/t/f.parquet") == "abfss://lakes@acct.dfs.core.windows.net/p/org/t/f.parquet"
    assert to_uri(_Stored(container_name="lakes"), "org/t/f.parquet") == "org/t/f.parquet", "an account not known"
    assert to_uri(SimpleNamespace(), "org/t/f.parquet") == "org/t/f.parquet"


# ---------------------------------------------------------------------------
# One mirror does not stop another
# ---------------------------------------------------------------------------

def test_a_mirror_that_cannot_be_written_does_not_stop_the_others(lake, monkeypatch):
    """The formats were written in turn and the first that raised ended it:
    a table whose Delta mirror was refused lost its Parquet mirror too."""
    import importlib

    mirror_formats = importlib.import_module("supertable.mirroring.mirror_formats")
    lake.file("a")

    def refused(super_table, table_name, snapshot):
        raise RuntimeError("the Delta mirror is refused")
    monkeypatch.setattr(mirror_formats, "write_delta_table", refused)

    with pytest.raises(RuntimeError, match="the Delta mirror is refused"):
        mirror_formats.MirrorFormats.mirror_if_enabled(
            lake.super_table, T, lake.snapshot("a"), mirrors=["DELTA", "ICEBERG", "PARQUET"])

    assert lake.hint() == 1 and lake.iceberg_named() == [lake.name("a")]
    assert os.listdir(os.path.join(lake.root, "parquet", T, "files")) == [lake.name("a")]


def test_the_writers_are_handed_a_copy_of_the_snapshot_with_what_the_write_knows(lake, monkeypatch):
    import importlib

    mirror_formats = importlib.import_module("supertable.mirroring.mirror_formats")
    a = lake.file("a")
    handed = {}
    for name in ("write_delta_table", "write_iceberg_table", "write_parquet_table"):
        monkeypatch.setattr(mirror_formats, name,
                            lambda super_table, table_name, snapshot, _name=name: handed.update({_name: snapshot}))
    snapshot, footer = lake.snapshot("a"), pq.read_metadata(a)

    mirror_formats.MirrorFormats.mirror_if_enabled(
        lake.super_table, T, snapshot, mirrors=["DELTA", "ICEBERG", "PARQUET"], tidy=True, footers={a: footer})

    assert HANDED not in snapshot, "the table's own snapshot is not written into"
    for name, got in handed.items():
        assert got is not snapshot and got["resources"] == snapshot["resources"], name
        assert got[HANDED] == {"footers": {a: footer}, "tidy": True}
