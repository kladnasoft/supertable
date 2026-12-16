"""Filesystem races after the last Redis check."""
import os

import pytest

from supertable.storage.local_storage import LocalStorage
from supertable.storage.storage_interface import before_change


@pytest.mark.skipif(os.unlink not in os.supports_dir_fd, reason="POSIX descriptor-relative unlink")
def test_replacement_directory_is_outside_a_delayed_unlink(tmp_path):
    storage = LocalStorage(str(tmp_path))
    path = "delta/t/_delta_log/00000000000000000000.json"
    storage.write_bytes(path, b"old")

    def replace_parent():
        full = tmp_path / path
        full.unlink()
        full.parent.rmdir()
        storage.write_bytes(path, b"replacement")

    token = before_change.set(replace_parent)
    try:
        with pytest.raises(FileNotFoundError):
            storage.delete(path)
    finally:
        before_change.reset(token)
    assert storage.read_bytes(path) == b"replacement"


@pytest.mark.parametrize("path", ["delta/t/_delta_log/00000000000000000000.json",
                                  "iceberg/t/metadata/v2.metadata.json"])
def test_another_commit_wins_after_the_final_check(tmp_path, path):
    storage = LocalStorage(str(tmp_path))
    token = before_change.set(lambda: storage.write_bytes(path, b"new"))
    try:
        with pytest.raises(FileExistsError):
            storage.write_bytes_atomic(path, b"old")
    finally:
        before_change.reset(token)
    assert storage.read_bytes(path) == b"new"


@pytest.mark.parametrize("path", ["iceberg/t/latest.json", "iceberg/t/metadata/version-hint.text",
                                  "delta/t/_mirror_state.json"])
def test_a_successor_invalidates_a_paused_pointer_update(tmp_path, monkeypatch, path):
    storage = LocalStorage(str(tmp_path))
    def write(version):
        if path.endswith(".json"):
            storage.write_json(path, {"version": version})
        else:
            storage.write_bytes_atomic(path, str(version).encode())

    replace = os.replace
    def pause(source, target):
        monkeypatch.setattr(os, "replace", replace)
        write(3)
        return replace(source, target)

    monkeypatch.setattr(os, "replace", pause)
    token = before_change.set(lambda: None)
    try:
        with pytest.raises(FileNotFoundError):
            write(2)
    finally:
        before_change.reset(token)
    if path.endswith(".json"):
        assert storage.read_json(path) == {"version": 3}
    else:
        assert storage.read_bytes(path) == b"3"
