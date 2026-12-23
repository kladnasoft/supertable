from __future__ import annotations

import pytest

from supertable.storage.local_storage import LocalStorage


def test_an_explicit_root_rejects_traversal_and_absolute_escape(tmp_path):
    root = tmp_path / "root"
    outside = tmp_path / "outside.bin"
    storage = LocalStorage(root=str(root))

    with pytest.raises(ValueError, match="escapes its root"):
        storage.write_bytes("../outside.bin", b"outside")
    with pytest.raises(ValueError, match="escapes its root"):
        storage.read_bytes(str(outside))
    with pytest.raises(ValueError, match="escapes its root"):
        storage.list_files("..")
    assert not outside.exists()


def test_an_absolute_path_inside_an_explicit_root_still_works(tmp_path):
    root = tmp_path / "root"
    target = root / "nested" / "value.bin"
    storage = LocalStorage(root=str(root))

    storage.write_bytes(str(target), b"inside")

    assert storage.read_bytes(str(target)) == b"inside"
    assert storage.read_bytes("nested/value.bin") == b"inside"


def test_a_link_cannot_redirect_an_explicit_root_write(tmp_path):
    root = tmp_path / "root"
    outside = tmp_path / "outside"
    root.mkdir()
    outside.mkdir()
    (root / "link").symlink_to(outside, target_is_directory=True)
    storage = LocalStorage(root=str(root))

    with pytest.raises(ValueError, match="escapes its root"):
        storage.write_bytes("link/escaped.bin", b"outside")
    assert not (outside / "escaped.bin").exists()


def test_default_application_home_mode_keeps_absolute_path_compatibility(tmp_path):
    target = tmp_path / "existing-absolute.parquet"
    storage = LocalStorage()

    storage.write_bytes(str(target), b"legacy")

    assert storage.read_bytes(str(target)) == b"legacy"
