"""
An Iceberg mirror counts on from the versions an older library wrote.

A library from before the mirror's record (3.5.9, ``0f1e362``) names its
Iceberg metadata by the table's snapshot version plus one.  This tree counts
the mirror's own versions, so an older write lands two versions past the one
this tree's record names, or further.  The next write of this tree looked for
the version right after its record's, found none, and wrote it: version 2,
with the hint on it, under the older library's version 3 (the Iceberg side of
B30 of the 7191449 audit).  A reader that goes by the hint was right.  One
that looks past it for a newer version, as a Hadoop table of Iceberg does,
read the older library's: files as they are, the rows a delete took out
included.

An older write can also stop after its copies and before its metadata: a
storage fault, a killed process.  Its copies are then in ``data/`` and no
version names them.  The next write found no version above its record,
counted on as before and left them there: a copy of a file as it is, the
rows a delete took out included, beside the copy of its live rows.  A reader
of the folder got a deleted row back and a row twice.

The record now says which snapshot it was written for.  A write that does not
follow it looks at every version there is and counts on from the newest, and
removes the copies that no version it keeps names.

Held here on ``_write_iceberg_standard`` with real files on a local disk, as in
``test_a_mirror_copies_what_is_new_to_it.py``, whose lake this uses.  The older
library's step is written out below from that library's writer and not made
with this tree's.
"""
from __future__ import annotations

import hashlib
import json
import os
import shutil
import time
import uuid

import polars as pl
import pyarrow.parquet as pq
import pytest

from supertable.tests.test_a_mirror_copies_what_is_new_to_it import _Lake


def older_iceberg_write(iceberg_dir: str, simple_snapshot: dict, stop_before_metadata: bool = False) -> None:
    """What ``_write_iceberg_standard`` of 3.5.9 leaves of a snapshot without
    a schema, in its order: the snapshot's files copied in as they are (no
    copy is ever removed), a manifest and a manifest list, the metadata of
    version ``snapshot version + 1`` with the uuid, the place and the column
    numbers of the version the hint names, the hint, and ``latest.json``.

    The two Avro files are empty here: this tree reads neither, and what that
    writer wrote no reader could open.  Nothing of the library under test is
    used.  *stop_before_metadata*: the step ends where a storage fault ends
    it, with the copies in and no version.
    """
    metadata_dir, data_dir = os.path.join(iceberg_dir, "metadata"), os.path.join(iceberg_dir, "data")
    snapshot_version = int(simple_snapshot.get("snapshot_version", 0))
    with open(os.path.join(metadata_dir, "version-hint.text")) as hint:
        hinted = int(hint.read().strip())
    with open(os.path.join(metadata_dir, f"v{hinted}.metadata.json")) as metadata:
        prior = json.load(metadata)
    for resource in simple_snapshot["resources"]:
        source = resource["file"]
        name = hashlib.md5(source.encode("utf-8")).hexdigest()[:8] + "_" + source.split("/")[-1]
        shutil.copyfile(source, os.path.join(data_dir, name))
    if stop_before_metadata:
        return
    version = snapshot_version + 1
    now = int(time.time() * 1000)
    snapshot_id = uuid.uuid4().int & ((1 << 63) - 1) or 1
    manifest = os.path.join(metadata_dir, f"{uuid.uuid4().hex}.avro")
    manifest_list = os.path.join(metadata_dir, f"snap-{snapshot_id}-{version}-{uuid.uuid4().hex}.avro")
    for path in (manifest, manifest_list):
        open(path, "wb").close()
    sequence = max(int(prior.get("last-sequence-number", 0) or 0), snapshot_version) + 1
    metadata_path = os.path.join(metadata_dir, f"v{version}.metadata.json")
    numbers = [int(field["id"]) for field in (prior.get("schemas") or [{}])[0].get("fields", [])]
    with open(metadata_path, "w") as out:
        json.dump({
            "format-version": 2, "table-uuid": prior.get("table-uuid"), "location": prior.get("location"),
            "last-sequence-number": sequence, "last-updated-ms": now, "last-column-id": max(numbers, default=0),
            "schemas": [{"type": "struct", "schema-id": 0, "fields": []}], "current-schema-id": 0,
            "partition-specs": [{"spec-id": 0, "fields": []}], "default-spec-id": 0, "last-partition-id": 1000,
            "sort-orders": [{"order-id": 0, "fields": []}], "default-sort-order-id": 0,
            "properties": {"created-by": "supertable", "write.format.default": "parquet"},
            "current-snapshot-id": snapshot_id,
            "snapshots": [{"snapshot-id": snapshot_id, "parent-snapshot-id": None, "sequence-number": sequence,
                           "timestamp-ms": now, "summary": {"operation": "replace"},
                           "manifest-list": manifest_list, "schema-id": 0}],
            "snapshot-log": [{"timestamp-ms": now, "snapshot-id": snapshot_id}], "metadata-log": [],
            "refs": {"main": {"snapshot-id": snapshot_id, "type": "branch"}}}, out)
    with open(os.path.join(metadata_dir, "version-hint.text"), "w") as hint:
        hint.write(str(version))
    with open(os.path.join(iceberg_dir, "latest.json"), "w") as latest:
        json.dump({"version": version, "metadata": metadata_path, "manifest_list": manifest_list,
                   "iceberg": {"version_hint": os.path.join(metadata_dir, "version-hint.text")}}, latest)


@pytest.fixture
def lake(tmp_path, monkeypatch):
    """Files a (1, 2, 3), b (4, 5), b's live rows once row 4 is deleted (5),
    and c (6); this tree's mirror of the table's first snapshot, file a."""
    lake = _Lake(tmp_path, monkeypatch)
    for name, keys in (("a", [1, 2, 3]), ("b", [4, 5]), ("b live", [5]), ("c", [6])):
        lake.file(name, pl.DataFrame({"k": keys, "v": [f"row {key}" for key in keys]}))
    lake.iceberg("a", version=1)
    assert lake.hint() == 1
    return lake


def _older(lake, version, *names, **options):
    older_iceberg_write(lake.iceberg_dir, {"snapshot_version": version,
                                           "resources": [lake.resources[name] for name in names]}, **options)


def _two_past(lake):
    """The older library appends file b; this tree deletes row 4."""
    _older(lake, 2, "a", "b")
    return 3, ("a", "b live"), [1, 2, 3, 5]


def _two_and_three_past(lake):
    """The older library appends file b and deletes row 4, which is in its
    vector alone; this tree appends file c."""
    _older(lake, 2, "a", "b")
    _older(lake, 3, "a", "b")
    return 4, ("a", "b live", "c"), [1, 2, 3, 5, 6]


def _three_past(lake):
    """As before, and the mirror of the older library's append stopped before
    its metadata: a version number is missing between the two libraries'."""
    _older(lake, 2, "a", "b", stop_before_metadata=True)
    _older(lake, 3, "a", "b")
    return 4, ("a", "b live", "c"), [1, 2, 3, 5, 6]


def _no_version(lake):
    """The older library's append of file b stopped before its metadata: its
    copies are in the folder and no version names them; this tree deletes
    row 4."""
    _older(lake, 2, "a", "b", stop_before_metadata=True)
    return 3, ("a", "b live"), [1, 2, 3, 5]


OLDER_STEPS = {
    "a version two past the record": _two_past,
    "versions two and three past the record": _two_and_three_past,
    "a version three past the record": _three_past,
    "copies changed and no version": _no_version,
}


def _versions(lake) -> list:
    """The versions whose metadata is in the folder: what a reader that looks past the hint finds."""
    return sorted(int(name[1:].split(".")[0]) for name in lake.metadata_files() if name.endswith(".metadata.json"))


def _keys(lake) -> list:
    """``k`` of every row of every file the hinted version names."""
    return sorted(key for name in lake.iceberg_named()
                  for key in pq.read_table(os.path.join(lake.iceberg_dir, "data", name)).column("k").to_pylist())


@pytest.mark.parametrize("older_step", list(OLDER_STEPS))
def test_the_next_write_is_a_version_above_the_older_librarys(lake, older_step):
    version, names, live = OLDER_STEPS[older_step](lake)
    older = lake.hint()                                          # 3 or 4, where the record says 1; or 1
    uuid_, sequence = lake.metadata(1)["table-uuid"], lake.metadata(older)["last-sequence-number"]

    lake.iceberg(*names, version=version)

    assert _versions(lake)[-1] == lake.hint() == older + 1, "a reader that looks past the hint finds nothing newer"
    assert _keys(lake) == live
    assert lake.iceberg_files() == lake.iceberg_named(), (
        "a copy no version names is left in the folder: a reader of the folder gets a deleted row back")
    assert lake.iceberg_named() == sorted(lake.name(name) for name in names)
    metadata = lake.metadata()
    assert metadata["table-uuid"] == uuid_, "the table stays the table it was"
    assert metadata["last-sequence-number"] == sequence + 1 == metadata["snapshots"][0]["sequence-number"]


def test_the_write_after_that_one_counts_on_and_removes_the_older_librarys_version(lake):
    """The versions kept are this tree's newest and the one before it, as ever."""
    version, names, live = _two_and_three_past(lake)
    lake.iceberg(*names, version=version)                        # version 5, over the older library's 3 and 4
    lake.file("d", pl.DataFrame({"k": [7], "v": ["row 7"]}))

    lake.iceberg(*names, "d", version=version + 1)

    assert lake.hint() == 6 and _versions(lake) == [5, 6] and _keys(lake) == live + [7]


@pytest.mark.parametrize("older_step", list(OLDER_STEPS))
def test_pyiceberg_reads_the_tables_rows_from_the_newest_version(lake, older_step):
    pytest.importorskip("pyiceberg")
    from pyiceberg.table import StaticTable

    version, names, live = OLDER_STEPS[older_step](lake)
    lake.iceberg(*names, version=version)

    newest = _versions(lake)[-1]
    assert newest == lake.hint(), "the newest version is not the one the hint is on"
    table = StaticTable.from_metadata(
        "file://" + os.path.join(os.path.abspath(lake.iceberg_dir), "metadata", f"v{newest}.metadata.json"))
    assert sorted(table.scan().to_arrow().column("k").to_pylist()) == live
