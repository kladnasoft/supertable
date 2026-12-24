"""``LocalStorage.list_files`` says ``[]`` for a folder that is not there, and
for nothing else.

``os.path.isdir`` and ``glob`` take a folder they may not read for an empty
one: an audit day in such a folder was "no data", an export was short, and the
uploads of a stage counted as gone, all without an error.
"""

from __future__ import annotations

import errno
import glob
import os

import pytest

from supertable.audit import reader
from supertable.audit.writer_parquet import ParquetAuditWriter
from supertable.staging_area import Staging
from supertable.storage.local_storage import LocalStorage

DAY = "acme/__audit__/year=2026/month=05/day=20"
NOON = 1_779_278_400_000


@pytest.fixture
def store(tmp_path):
    return LocalStorage(root=str(tmp_path))


@pytest.fixture
def closed(tmp_path):
    """``closed(path)`` takes away the right to read the folder."""
    if not hasattr(os, "geteuid") or os.geteuid() == 0:
        pytest.skip("root may read every folder")
    folders = []

    def close(path):
        folders.append(tmp_path / path)
        os.chmod(folders[-1], 0)

    yield close
    for folder in folders:
        os.chmod(folder, 0o755)


@pytest.mark.parametrize("folder", ["a/b", "a"])  # the folder itself, one above it
def test_a_folder_that_may_not_be_read_raises(store, closed, folder):
    store.write_text("a/b/one.json", "{}")
    closed(folder)

    with pytest.raises(PermissionError):
        store.list_files("a/b", "*.json")


def test_a_disk_that_fails_raises(store, monkeypatch):
    store.write_text("a/one.json", "{}")

    def failing(*_args, **_kwargs):
        raise OSError(errno.EIO, "Input/output error")

    monkeypatch.setattr(os, "listdir", failing)
    monkeypatch.setattr(os, "scandir", failing)
    with pytest.raises(OSError, match="Input/output error"):
        store.list_files("a")


@pytest.mark.parametrize("path", ["nowhere", "a/nowhere/below", "a/one.json", "a/one.json/below"])
def test_a_folder_that_is_not_there_is_empty(store, path):
    store.write_text("a/one.json", "{}")

    assert store.list_files(path) == []


@pytest.mark.parametrize("path", ["", "a", "a/", "a//b", "./a", "absolute"])
@pytest.mark.parametrize("pattern", [
    "*", "*.json", "*.JSON", "one.json", "o?e.json", "[a-n]*", "[!o]*", "nothing*", "**", ".*",
    ".hidden", "b/*", "*/two.json", "x[1].json", "x[[]1].json", "day=*",
])
def test_a_listing_is_what_glob_finds(store, tmp_path, path, pattern):
    for name in (
        "one.json", "a/one.json", "a/two.JSON", "a/x1.json", "a/x[1].json", "a/.hidden", "a/.x.json",
        "a/day=01/two.json", "a/b/two.json", "a/b/.y",
    ):
        store.write_text(name, "{}")
    os.symlink(tmp_path / "gone", tmp_path / "a" / "one.link")
    path = str(tmp_path / "a") if path == "absolute" else path

    assert store.list_files(path, pattern) == sorted(
        glob.glob(os.path.join(path, pattern), root_dir=str(tmp_path)))


def test_an_audit_day_in_a_closed_folder_is_an_error_not_a_quiet_day(store, closed, monkeypatch):
    monkeypatch.setattr("supertable.storage.storage_factory.get_storage", lambda *_args: store)
    ParquetAuditWriter().write_batch("acme", [{"event_id": "1", "timestamp_ms": NOON}], partition_ms=NOON)
    assert reader.verify_chain_integrity("acme", "2026-05-20")["status"] == "incomplete"
    closed(DAY)

    assert reader.verify_chain_integrity("acme", "2026-05-20")["status"] == "error"
    with pytest.raises(PermissionError):
        reader.query_audit_log("acme", start_ms=NOON - 1, end_ms=NOON + 1, source="parquet")


def test_a_proof_in_a_closed_folder_is_an_error_not_a_missing_one(store, closed, monkeypatch):
    """Without it a day whose batches were taken away was "no data"."""
    monkeypatch.setattr("supertable.storage.storage_factory.get_storage", lambda *_args: store)
    path = ParquetAuditWriter().write_batch(
        "acme", [{"event_id": "1", "timestamp_ms": NOON}], partition_ms=NOON)["path"]
    assert ParquetAuditWriter().load_chain_proof("acme", "2026-05-20") is None
    store.write_json("acme/__audit__/_chain/chain_20260520.json", {"date": "2026-05-20", "total_events": 1})
    closed("acme/__audit__/_chain")

    assert reader.verify_chain_integrity("acme", "2026-05-20")["status"] == "error"
    store.delete(path)
    assert reader.verify_chain_integrity("acme", "2026-05-20")["status"] == "error"


def test_uploads_in_a_closed_stage_do_not_count_as_gone(store, closed):
    stage = Staging.__new__(Staging)
    stage.storage = store
    store.write_text("stage/load_17.parquet", "")
    store.write_json("stage/_uploads/17.json", {"file": "load_17.parquet", "written_at_ns": 17})
    assert stage._with_every_upload("stage", [])[1] == []
    os.chmod(store.absolute_path("stage"), 0o300)  # what is in it can be opened, not listed
    try:
        with pytest.raises(PermissionError):
            stage._with_every_upload("stage", [])
    finally:
        os.chmod(store.absolute_path("stage"), 0o755)
