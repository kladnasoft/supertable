"""PERF-P9: read Parquet once and classify the read's own exception."""

import pyarrow as pa
import pytest

from supertable import processing


class _Storage:
    def __init__(self, result=None, error=None):
        self.result = pa.table({"id": [1, 2]}) if result is None else result
        self.error = error
        self.exists_calls = 0
        self.read_calls = []

    def exists(self, path):
        self.exists_calls += 1
        return self.error is None

    def read_parquet(self, path, columns=None):
        self.read_calls.append((path, columns))
        if self.error is not None:
            raise self.error
        return self.result


def _read(monkeypatch, storage, **kwargs):
    monkeypatch.setattr(processing, "_get_storage", lambda: storage)
    return processing._read_parquet_safe("lake/file.parquet", **kwargs)


def test_successful_read_has_no_separate_existence_probe(monkeypatch):
    storage = _Storage()
    frame = _read(monkeypatch, storage, columns=["id"], must_exist=True)
    assert frame.rows() == [(1,), (2,)]
    assert storage.read_calls == [("lake/file.parquet", ["id"])]
    assert storage.exists_calls == 0


@pytest.mark.parametrize("required", [False, True])
def test_optional_or_required_absence_returns_none_without_a_probe(monkeypatch, required):
    storage = _Storage(error=FileNotFoundError("gone"))
    assert _read(monkeypatch, storage, required=required) is None
    assert storage.exists_calls == 0
    assert len(storage.read_calls) == 1


def test_current_snapshot_absence_raises_snapshot_file_missing_without_a_probe(monkeypatch):
    storage = _Storage(error=FileNotFoundError("gone"))
    with pytest.raises(processing.SnapshotFileMissing, match="named by the table's snapshot"):
        _read(monkeypatch, storage, must_exist=True)
    assert storage.exists_calls == 0
    assert len(storage.read_calls) == 1


@pytest.mark.parametrize("error", [
    PermissionError("denied"),
    TimeoutError("timed out"),
    RuntimeError("corrupt or transient read failure"),
])
def test_required_backend_and_corruption_errors_propagate_without_a_probe(monkeypatch, error):
    storage = _Storage(error=error)
    with pytest.raises(type(error)) as raised:
        _read(monkeypatch, storage, required=True)
    assert raised.value is error
    assert storage.exists_calls == 0
    assert len(storage.read_calls) == 1


def test_legacy_lenient_optional_error_behavior_is_unchanged(monkeypatch):
    storage = _Storage(error=RuntimeError("transient"))
    assert _read(monkeypatch, storage) is None
    assert storage.exists_calls == 0


def test_missing_stats_are_not_cached_and_successful_stats_are(monkeypatch):
    storage = _Storage(error=FileNotFoundError("not yet written"))
    monkeypatch.setattr(processing, "_get_storage", lambda: storage)
    processing._STATS_CACHE.clear()
    assert processing.load_stats("lake/stats.parquet", allow_cache=True) is None
    storage.error = None
    assert processing.load_stats("lake/stats.parquet", allow_cache=True).height == 2
    assert processing.load_stats("lake/stats.parquet", allow_cache=True).height == 2
    assert len(storage.read_calls) == 2  # failed read + first success; third is cached
    assert storage.exists_calls == 0
    processing._STATS_CACHE.clear()
