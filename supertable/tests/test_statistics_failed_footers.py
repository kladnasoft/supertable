"""KIMI-10: failed selected footers remain in the rebuild queue."""

import pyarrow as pa
import pytest

from supertable import processing
from supertable.storage.local_storage import LocalStorage


@pytest.fixture
def lake(tmp_path, monkeypatch):
    storage = LocalStorage(root=str(tmp_path))
    monkeypatch.setattr(processing, "_get_storage", lambda: storage)
    files = []
    for index in range(6):
        path = f"data/file_{index}.parquet"
        storage.write_parquet(pa.table({"id": [index], "value": [f"v{index}"]}), path)
        files.append(path)
    processing._STATS_CACHE.clear()
    yield storage, files
    processing._STATS_CACHE.clear()


def _surviving(files, size=100):
    return [(path, size) for path in files]


def _described(frame):
    return set() if frame is None else set(frame["file_path"].unique().to_list())


def _fail(storage, path):
    original = storage.read_bytes

    def read(candidate):
        if candidate == path:
            raise RuntimeError("injected transient footer failure")
        return original(candidate)

    return original, read


def test_one_failed_selected_file_is_left(monkeypatch, lake):
    storage, files = lake
    original, failing = _fail(storage, files[0])
    monkeypatch.setattr(storage, "read_bytes", failing)
    rows, left = processing._rows_for_files_not_described(None, _surviving(files))
    assert len(_described(rows)) == 5
    assert left == 1
    monkeypatch.setattr(storage, "read_bytes", original)


def test_mixed_failures_and_file_limit_are_both_left(monkeypatch, lake):
    storage, files = lake
    monkeypatch.setattr(processing, "_STATS_REBUILD_MAX_FILES", 3)
    _original, failing = _fail(storage, files[1])
    monkeypatch.setattr(storage, "read_bytes", failing)
    rows, left = processing._rows_for_files_not_described(None, _surviving(files))
    assert _described(rows) == {files[0], files[2]}
    assert left == 4  # one attempted failure + three not attempted


def test_byte_limit_and_failed_extraction_are_both_left(monkeypatch, lake):
    storage, files = lake
    monkeypatch.setattr(processing, "_STATS_REBUILD_MAX_BYTES", 250)
    _original, failing = _fail(storage, files[0])
    monkeypatch.setattr(storage, "read_bytes", failing)
    rows, left = processing._rows_for_files_not_described(None, _surviving(files))
    assert _described(rows) == {files[1]}  # two 100-byte files selected
    assert left == 5  # one attempted failure + four not attempted


def test_per_file_outcomes_distinguish_success_failure_and_empty_files(monkeypatch, lake):
    storage, files = lake
    empty = "data/empty.parquet"
    storage.write_parquet(pa.table({"id": pa.array([], type=pa.int64())}), empty)
    _original, failing = _fail(storage, files[1])
    monkeypatch.setattr(storage, "read_bytes", failing)
    outcomes = {}
    rows = processing.extract_stats_rows([files[0], files[1], empty], outcomes=outcomes)
    assert outcomes == {files[0]: "described", files[1]: "failed", empty: "described"}
    assert _described(rows) == {files[0], empty}


def test_corrupt_missing_and_transient_footers_recover_conservatively(lake):
    storage, files = lake
    storage.write_bytes(files[0], b"not parquet")
    storage.delete(files[1])
    rows, left = processing._rows_for_files_not_described(None, _surviving(files))
    assert left == 2
    assert _described(rows) == set(files[2:])

    # The missing file no longer survives in the table; the corrupt file is
    # readable on a later pass. Neither is ever represented by fabricated rows.
    storage.write_parquet(pa.table({"id": [0], "value": ["recovered"]}), files[0])
    surviving = [files[0], *files[2:]]
    recovered, left = processing._rows_for_files_not_described(rows, _surviving(surviving))
    assert left == 0
    assert _described(recovered) == {files[0]}


def test_repeated_builds_clear_the_snapshot_marker_only_after_recovery(monkeypatch, lake):
    storage, files = lake
    monkeypatch.setattr(processing, "_STATS_REBUILD_MAX_FILES", 2)
    original, failing = _fail(storage, files[0])
    monkeypatch.setattr(storage, "read_bytes", failing)
    snapshot = {}
    path = None
    left = []
    path, frame = processing.build_stats_file(
        "stats", path, None, None, 1, surviving=lambda: _surviving(files),
        fill=True, left_out=left,
    )
    processing.record_files_not_described(snapshot, left[-1])
    assert left == [5] and snapshot[processing.STATS_NOT_DESCRIBED_KEY] == 5
    assert len(_described(frame)) == 1

    monkeypatch.setattr(storage, "read_bytes", original)
    expected_left = [3, 1, 0]
    for expected in expected_left:
        left = []
        path, frame = processing.build_stats_file(
            "stats", path, None, None, 1, surviving=lambda: _surviving(files),
            fill=True, left_out=left,
        )
        processing.record_files_not_described(snapshot, left[-1])
        assert left == [expected]
    assert processing.STATS_NOT_DESCRIBED_KEY not in snapshot
    assert _described(frame) == set(files)
    assert processing.statistics_are_to_be_filled(snapshot) is False
