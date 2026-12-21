"""Local containment remains live while configured-root resolution is cached."""

import os
from types import SimpleNamespace

import pytest

from supertable.storage.local_storage import LocalStorage


@pytest.fixture(autouse=True)
def _no_global_allowed_roots(monkeypatch):
    monkeypatch.setattr(
        "supertable.storage.local_storage.settings",
        SimpleNamespace(SUPERTABLE_DUCKDB_FILE_ACCESS_DIRECTORIES=""),
    )


def test_local_root_resolution_is_cached_but_data_paths_are_not(monkeypatch, tmp_path):
    root = tmp_path / "lake"
    storage = LocalStorage(root)
    realpath = os.path.realpath
    calls = []

    def counted_realpath(path):
        calls.append(os.fspath(path))
        return realpath(path)

    monkeypatch.setattr("supertable.storage.local_storage.os.path.realpath", counted_realpath)
    storage.write_bytes("inside.bin", b"inside")
    assert storage.read_bytes("inside.bin") == b"inside"

    assert calls.count(os.path.abspath(root)) == 1
    assert calls.count(os.path.abspath(root / "inside.bin")) == 2


def test_local_root_cache_tracks_allowed_directory_configuration(monkeypatch, tmp_path):
    root = tmp_path / "lake"
    outside = tmp_path / "outside"
    outside.mkdir()
    external = outside / "data.bin"
    external.write_bytes(b"external")
    storage = LocalStorage(root)

    with pytest.raises(ValueError, match="outside"):
        storage.read_bytes(str(external))

    monkeypatch.setattr(
        "supertable.storage.local_storage.settings.SUPERTABLE_DUCKDB_FILE_ACCESS_DIRECTORIES",
        str(outside),
    )
    assert storage.read_bytes(str(external)) == b"external"


def test_local_symlink_escape_is_still_refused(tmp_path):
    root = tmp_path / "lake"
    outside = tmp_path / "outside"
    root.mkdir()
    outside.mkdir()
    (outside / "secret.bin").write_bytes(b"not-readable")
    try:
        (root / "link").symlink_to(outside, target_is_directory=True)
    except OSError as error:
        pytest.skip(f"Creating a directory symlink is unavailable: {error}")

    storage = LocalStorage(root)
    storage.write_bytes("ordinary.bin", b"ordinary")  # Populate the root cache.
    with pytest.raises(ValueError, match="outside"):
        storage.read_bytes("link/secret.bin")
