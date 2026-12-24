"""
A Delta mirror an older library wrote into is made right by the next write.

A library from before the mirror's record (3.5.9, ``0f1e362``) knows nothing
of ``_mirror_state.json``.  At every write it

* copies the files of its snapshot into the mirror as they are, the rows a
  delete took out included (it knows no file of live rows);
* removes every copy its snapshot does not name: the files of live rows this
  tree had put there;
* and last writes one commit, named by the table's snapshot version, that
  adds every file of its snapshot again.

A table mirrored from its first write has one commit fewer than it has
versions, so that commit lies two past the one the record names, or further.
This tree's next write found its record's commit in the log and none right
after it, believed the record, and wrote the commit between (B30 of the
7191449 audit).  The write returned, nothing was logged, and a reader of the
mirror got

* a deleted row back and a row twice: the commit between made the log read
  through to the older commits, which add the file as it is beside the file
  of its live rows;
* or no table at all: a commit number stayed missing ("Expected ordered
  contiguous commit files"), or a commit named a copy the older library had
  removed.

The record now says which snapshot it was written for.  A write that does not
follow it lists the log: commits the record does not know begin the mirror
anew above them, and the copies are set against what the newest commit names.

Held here on ``write_delta_table`` with real files on a local disk.  The older
library's step is ``older_write`` below, written out from that library's
``mirror_delta.write_delta_table`` and not made with this tree's writer: a
step made with it is one this tree wrote a record for.  The rows expected are
lists written in the tests.  ``test_a_mirror_copies_what_is_new_to_it.py``
holds the commit one past the record, which was replayed before the record
said its snapshot and still is.
"""
from __future__ import annotations

import hashlib
import json
import os
import shutil
import time
import uuid
from types import SimpleNamespace

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from supertable.mirroring.mirror_delta import write_delta_table
from supertable.storage.local_storage import LocalStorage

T = "facts"
RECORD = "_mirror_state.json"


def older_write(super_table, table_name: str, simple_snapshot: dict, stop_before_commit: bool = False) -> None:
    """What ``write_delta_table`` of 3.5.9 does with a snapshot whose files
    have the columns ``k`` (a whole number) and ``v`` (text), in its order:
    the copies in, the copies its snapshot does not name out, the commit.

    Nothing of the library under test is used.  *stop_before_commit*: the
    step ends where a storage fault or a killed process ends it, after the
    copies and before the commit.
    """
    base = os.path.join(super_table.organization, super_table.super_name, "delta", table_name)
    log_dir, files_dir = os.path.join(base, "_delta_log"), os.path.join(base, "files")
    os.makedirs(log_dir, exist_ok=True)
    os.makedirs(files_dir, exist_ok=True)
    version = int(simple_snapshot.get("snapshot_version", 0))

    there = {f"files/{name}" for name in os.listdir(files_dir)}
    adds = []
    for resource in simple_snapshot["resources"]:
        source = resource["file"]
        path = "files/" + hashlib.md5(source.encode("utf-8")).hexdigest()[:8] + "_" + source.rstrip("/").split("/")[-1]
        shutil.copyfile(source, os.path.join(base, path))
        adds.append((path, int(resource.get("file_size", 0)), int(resource["rows"])))
    gone = sorted(there - {path for path, _size, _rows in adds})
    for path in gone:
        os.remove(os.path.join(base, path))

    commit = os.path.join(log_dir, f"{version:020d}.json")
    if stop_before_commit or os.path.exists(commit):
        return                                     # a commit of that number is never written over
    now = int(time.time() * 1000)
    actions = [
        {"commitInfo": {
            "timestamp": now, "operation": "WRITE",
            "operationParameters": {"mode": "Overwrite", "partitionBy": "[]"},
            "isolationLevel": "Serializable", "isBlindAppend": False,
            "operationMetrics": {"numFiles": str(len(adds)),
                                 "numOutputRows": str(sum(rows for _path, _size, rows in adds)),
                                 "numOutputBytes": str(sum(size for _path, size, _rows in adds))},
            "engineInfo": "Apache-Spark/3.4.3.5.3.20250511.1 Delta-Lake/2.4.0.24",
            "txnId": uuid.uuid4().hex}},
        {"protocol": {"minReaderVersion": 1, "minWriterVersion": 4}},
        {"metaData": {
            "id": str(uuid.uuid5(uuid.NAMESPACE_URL,
                                 f"{super_table.organization}/{super_table.super_name}/{table_name}")),
            "format": {"provider": "parquet", "options": {}},
            "schemaString": json.dumps({"type": "struct", "fields": [
                {"name": "k", "type": "long", "nullable": True, "metadata": {}},
                {"name": "v", "type": "string", "nullable": True, "metadata": {}}]}, separators=(",", ":")),
            "partitionColumns": [],
            "configuration": {"delta.enableChangeDataFeed": "true",
                              "delta.autoOptimize.optimizeWrite": "true",
                              "delta.autoOptimize.autoCompact": "true"},
            "createdTime": now}},
    ]
    actions += [{"remove": {"path": path, "deletionTimestamp": now, "dataChange": True}} for path in gone]
    actions += [{"add": {"path": path, "partitionValues": {}, "size": size, "modificationTime": now,
                         "dataChange": True, "tags": {},
                         "stats": json.dumps({"numRecords": rows}, separators=(",", ":"))}}
                for path, size, rows in adds]
    with open(commit, "w", encoding="utf-8") as out:
        out.write("".join(json.dumps(action, separators=(",", ":")) + "\n" for action in actions))


class _Table:
    """The files of one table on a local disk, the snapshots that name them,
    and its Delta mirror as a reader of the log finds it."""

    def __init__(self, folder):
        self.super_table = SimpleNamespace(
            organization=str(folder / "org"), super_name="lake", storage=LocalStorage())
        root = os.path.join(self.super_table.organization, "lake")
        self.data_dir = os.path.join(root, "tables", T, "data")
        self.live_dir = os.path.join(root, "tables", T, "mirror_live")
        self.delta_dir = os.path.join(root, "delta", T)
        os.makedirs(self.data_dir)
        os.makedirs(self.live_dir)
        self.resources = {}

    def file(self, name: str, keys: list, live_rows_of: str = "") -> None:
        """A data file of the table; or, with *live_rows_of*, the file of the
        live rows of that data file, where and as ``mirror_live`` names it."""
        if live_rows_of:
            source = os.path.basename(self.resources[live_rows_of]["file"])
            path = os.path.join(self.live_dir, f"0123456789abcdef_r{len(keys)}_s0_{source}")
        else:
            path = os.path.join(self.data_dir, f"{len(self.resources) + 1}000_{name * 16}_data.parquet")
        pq.write_table(pa.table({"k": pa.array(keys, pa.int64()),
                                 "v": pa.array([f"row {key}" for key in keys])}), path)
        self.resources[name] = {"file": path, "file_size": os.path.getsize(path), "rows": len(keys)}

    def snapshot(self, version: int, names) -> dict:
        return {"snapshot_version": version, "resources": [dict(self.resources[name]) for name in names]}

    def this_tree(self, version: int, *names) -> None:
        write_delta_table(self.super_table, T, self.snapshot(version, names))

    def older_library(self, version: int, *names, stop_before_commit: bool = False) -> None:
        older_write(self.super_table, T, self.snapshot(version, names), stop_before_commit)

    def record(self) -> dict:
        with open(os.path.join(self.delta_dir, RECORD)) as record:
            return json.load(record)

    # --- the mirror, as a reader of the log finds it -------------------------

    def commits(self) -> list:
        return sorted(int(name.split(".")[0]) for name in os.listdir(os.path.join(self.delta_dir, "_delta_log"))
                      if name.endswith(".json"))

    def named(self) -> list:
        """The paths the log names, commit after commit: added, and not removed since."""
        named = {}
        for version in self.commits():
            with open(os.path.join(self.delta_dir, "_delta_log", f"{version:020d}.json")) as commit:
                for action in map(json.loads, commit.read().splitlines()):
                    if "add" in action:
                        named[action["add"]["path"]] = True
                    elif "remove" in action:
                        named.pop(action["remove"]["path"], None)
        return sorted(named)

    def keys(self) -> list:
        """``k`` of every row of every file the log names, read with pyarrow."""
        return sorted(key for path in self.named()
                      for key in pq.read_table(os.path.join(self.delta_dir, path)).column("k").to_pylist())


@pytest.fixture
def table(tmp_path):
    return _Table(tmp_path)


def _two_past(table) -> tuple:
    """The older library appends file b.  This tree then deletes row 4."""
    table.this_tree(1, "a")
    table.older_library(2, "a", "b")
    table.file("b live", [5], live_rows_of="b")
    table.this_tree(3, "a", "b live")
    return ("a", "b live"), [1, 2, 3, 5]


def _two_and_three_past(table) -> tuple:
    """The order the finding was found in: the older library appends file b
    and deletes row 4, which is in its vector alone; this tree appends file c."""
    table.this_tree(1, "a")
    table.older_library(2, "a", "b")
    table.older_library(3, "a", "b")
    table.file("b live", [5], live_rows_of="b")
    table.this_tree(4, "a", "b live", "c")
    return ("a", "b live", "c"), [1, 2, 3, 5, 6]


def _three_past(table) -> tuple:
    """As before, and the mirror of the older library's append stopped before
    its commit: a mirror that fails is logged and the write stands.  Whatever
    this tree commits, a number stays missing."""
    table.this_tree(1, "a")
    table.older_library(2, "a", "b", stop_before_commit=True)
    table.older_library(3, "a", "b")
    table.file("b live", [5], live_rows_of="b")
    table.this_tree(4, "a", "b live", "c")
    return ("a", "b live", "c"), [1, 2, 3, 5, 6]


def _no_commit(table) -> tuple:
    """This tree deletes row 4, and its mirror holds the file of b's live
    rows.  The older library appends file c and its mirror stops before the
    commit: the copy of the file of live rows is gone, and no commit says so.
    This tree appends file d."""
    table.this_tree(1, "a", "b")
    table.file("b live", [5], live_rows_of="b")
    table.this_tree(2, "a", "b live")
    table.older_library(3, "a", "b", "c", stop_before_commit=True)
    table.this_tree(4, "a", "b live", "c", "d")
    return ("a", "b live", "c", "d"), [1, 2, 3, 5, 6, 7]


#: What the older library did between two writes of this tree, by where it
#: left its commit; and, beside each, what a reader got after this tree's write.
OLDER_STEPS = {
    "a commit two past the record": _two_past,                      # row 4 back, row 5 twice
    "commits two and three past the record": _two_and_three_past,   # row 4 back, row 5 twice
    "a commit three past the record": _three_past,                  # commits 0, 1 and 3
    "copies changed and no commit": _no_commit,                     # a copy the log names is not there
}
AFTER_EACH = pytest.mark.parametrize("played", list(OLDER_STEPS), indirect=True)


@pytest.fixture
def played(table, request):
    """The table after one of ``OLDER_STEPS`` and this tree's write, the files
    of its newest snapshot and the keys of its live rows."""
    table.file("a", [1, 2, 3])
    table.file("b", [4, 5])
    table.file("c", [6])
    table.file("d", [7])
    names, live = OLDER_STEPS[request.param](table)
    return table, names, live


@AFTER_EACH
def test_the_write_after_an_older_librarys_leaves_the_mirror_with_the_tables_rows(played):
    table, _names, live = played

    commits = table.commits()
    # A log begins at commit 0, or at a checkpoint.
    assert commits == list(range(commits[0], commits[0] + len(commits))), "a reader refuses a log with a commit missing"
    assert commits[0] == 0 or os.path.exists(os.path.join(
        table.delta_dir, "_delta_log", f"{commits[0]:020d}.checkpoint.parquet"))
    copies = sorted(os.listdir(os.path.join(table.delta_dir, "files")))
    assert [path for path in table.named() if path[len("files/"):] not in copies] == [], (
        "the log names a copy that is not in the mirror")
    assert table.keys() == live, "a deleted row is back, or a row is there twice"
    assert copies == [path[len("files/"):] for path in table.named()], "and no copy is left that no commit names"


@AFTER_EACH
def test_delta_rs_reads_the_tables_rows_from_it(played):
    deltalake = pytest.importorskip("deltalake")
    table, _names, live = played

    assert sorted(deltalake.DeltaTable(table.delta_dir).to_pyarrow_table()["k"].to_pylist()) == live


@AFTER_EACH
def test_the_write_after_that_one_follows_the_record_and_lists_nothing(played, monkeypatch):
    """The log is listed by the write that finds the record behind, and by
    that one: it leaves a record of the snapshot it mirrored, and the next
    write adds its commit as every write does, with no listing."""
    table, names, live = played
    table.file("e", [8])
    commits, snapshot = table.commits(), table.record()["snapshot_version"]
    listed = []
    storage = table.super_table.storage
    real_listing = storage.list_files
    monkeypatch.setattr(storage, "list_files",
                        lambda path, *more, **named: listed.append(path) or real_listing(path, *more, **named))

    table.this_tree(snapshot + 1, *names, "e")

    assert listed == []
    assert table.commits() == commits + [commits[-1] + 1] and table.keys() == live + [8]


def test_the_older_librarys_step_leaves_the_record_as_it_was(table):
    """What the steps above rest on: the record is this tree's alone, and a
    table mirrored from its first write is one commit behind its versions."""
    table.file("a", [1, 2, 3])
    table.file("b", [4, 5])
    table.this_tree(1, "a")
    record = table.record()

    table.older_library(2, "a", "b")

    assert table.record() == record and record["version"] == 0
    assert table.commits() == [0, 2]
