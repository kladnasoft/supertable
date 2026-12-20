"""
The local storage writes a file whole when other processes read it while it
is written, and reads a Parquet file's footer without the file.

``write_bytes`` creates a file and then fills it.  A commit of a Delta mirror
is read by another process the moment it has a name: one that opened it in
between read an empty commit, or the beginning of one.  ``write_json`` moves
the finished file into place, but from a file only its owner may read, which
is right for the catalog's own files and not for one written for the readers
of a mirror.  ``write_bytes_atomic`` does the move with the permissions any
new file has.

``read_parquet_metadata`` is for callers that need a file's columns or its
row count: an object store without a ranged read fetches the file whole for
them, a disk does not have to.
"""
from __future__ import annotations

import os
import stat

import polars as pl
import pytest

from supertable.storage.local_storage import LocalStorage


@pytest.fixture
def storage(tmp_path):
    return LocalStorage(root=tmp_path)


def test_the_bytes_are_written_and_the_folders_made(storage, tmp_path):
    path = str(tmp_path / "a" / "b" / "commit.json")

    storage.write_bytes_atomic(path, b'{"add":1}\n')

    assert open(path, "rb").read() == b'{"add":1}\n'
    assert os.listdir(tmp_path / "a" / "b") == ["commit.json"], "nothing is left beside it"


def test_a_file_that_is_there_is_replaced(storage, tmp_path):
    path = str(tmp_path / "hint.text")
    storage.write_bytes_atomic(path, b"41")

    storage.write_bytes_atomic(path, b"42")

    assert open(path, "rb").read() == b"42" and os.listdir(tmp_path) == ["hint.text"]


def test_a_reader_finds_the_file_whole_or_not_at_all(storage, tmp_path, monkeypatch):
    """At the one moment the file gets its name, all of it is written."""
    path = str(tmp_path / "commit.json")
    seen = []
    real_replace = os.replace

    def replace(src, dst):
        seen.append((os.path.exists(dst), open(src, "rb").read()))
        return real_replace(src, dst)
    monkeypatch.setattr(os, "replace", replace)

    storage.write_bytes_atomic(path, b"x" * 100_000)

    assert seen == [(False, b"x" * 100_000)]


def test_a_reader_of_the_file_before_it_goes_on_reading_that_one(storage, tmp_path, monkeypatch):
    path = str(tmp_path / "hint.text")
    storage.write_bytes_atomic(path, b"old")
    seen = []
    real_replace = os.replace
    monkeypatch.setattr(os, "replace", lambda src, dst: seen.append(open(dst, "rb").read()) or real_replace(src, dst))

    storage.write_bytes_atomic(path, b"new")

    assert seen == [b"old"] and open(path, "rb").read() == b"new"


def test_a_write_that_fails_leaves_what_was_there_and_nothing_beside_it(storage, tmp_path, monkeypatch):
    path = str(tmp_path / "hint.text")
    storage.write_bytes_atomic(path, b"old")

    def refused(src, dst):
        raise OSError("no space left on device")
    monkeypatch.setattr(os, "replace", refused)

    with pytest.raises(OSError):
        storage.write_bytes_atomic(path, b"new")

    assert open(path, "rb").read() == b"old" and os.listdir(tmp_path) == ["hint.text"]


def test_the_file_has_the_permissions_any_new_file_has(storage, tmp_path):
    """Not those of a file only its owner may read: it is written for the
    readers of a mirror, which need not be this process's user."""
    ordinary, whole = str(tmp_path / "ordinary"), str(tmp_path / "whole")
    storage.write_bytes(ordinary, b"x")

    storage.write_bytes_atomic(whole, b"x")

    assert stat.S_IMODE(os.stat(whole).st_mode) == stat.S_IMODE(os.stat(ordinary).st_mode)


def test_a_name_without_a_directory_uses_the_storage_root(tmp_path, monkeypatch):
    root = tmp_path / "store"
    monkeypatch.chdir(tmp_path)

    LocalStorage(root=root).write_bytes_atomic("plain", b"x")

    assert (root / "plain").read_bytes() == b"x"
    assert not (tmp_path / "plain").exists()


def test_a_fallback_app_home_cannot_receive_a_relative_mutation(tmp_path, monkeypatch):
    from supertable.config import homedir

    monkeypatch.setattr(homedir, "_resolved_home", str(tmp_path))
    monkeypatch.setattr(homedir, "_unwritable_home", str(tmp_path / "unavailable"))
    storage = LocalStorage()
    (tmp_path / "present").write_bytes(b"old")
    assert storage.read_bytes("present") == b"old"
    with pytest.raises(RuntimeError, match="writable SUPERTABLE_HOME"):
        storage.write_bytes("new", b"new")
    with pytest.raises(RuntimeError, match="writable SUPERTABLE_HOME"):
        storage.delete("present")
    assert storage.read_bytes("present") == b"old"
    LocalStorage(root=tmp_path).write_bytes("new", b"new")
    assert storage.read_bytes("new") == b"new"


# ---------------------------------------------------------------------------

def test_the_footer_of_a_parquet_file(storage, tmp_path):
    path = str(tmp_path / "a.parquet")
    pl.DataFrame({"k": [1, 2, 3], "v": ["x", "y", "z"]}).write_parquet(path)

    footer = storage.read_parquet_metadata(path)

    assert footer.num_rows == 3 and footer.schema.to_arrow_schema().names == ["k", "v"]


def test_the_footer_is_read_without_the_file(storage, tmp_path, monkeypatch):
    """A file of 2 MB: what is read of it is its end."""
    path = str(tmp_path / "a.parquet")
    pl.DataFrame({"k": list(range(300_000))}).write_parquet(path, compression="uncompressed")
    assert os.path.getsize(path) > 2_000_000
    monkeypatch.setattr(storage, "read_bytes", lambda p: pytest.fail("the whole file was read"))

    assert storage.read_parquet_metadata(path).num_rows == 300_000


def test_the_footer_of_a_file_that_is_not_there(storage, tmp_path):
    with pytest.raises(FileNotFoundError):
        storage.read_parquet_metadata(str(tmp_path / "gone.parquet"))


def test_the_footer_of_what_is_not_a_parquet_file(storage, tmp_path):
    path = tmp_path / "a.parquet"
    path.write_bytes(b"not a parquet file")

    with pytest.raises(Exception):
        storage.read_parquet_metadata(str(path))
