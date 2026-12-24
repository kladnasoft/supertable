"""
A Delta mirror whose log cannot be counted on from is a table at every moment
of its replacement.

The log a library before the mirror's record left (3.5.8: a commit for every
version of the table, each with every file) and a log with a commit missing
were emptied file by file, and the mirror was begun again at commit 0 after
the copies were made:

* between the two a reader found no table ("No files in log segment"), and
  for good when a copy or the commit failed (R-35);
* the files of the log were removed one by one, and what could not be removed
  was logged alone: an old commit 7 above the new commits 0, 1, ... was read
  as the newest of the log, or made a hole that every reader refuses (R-87).

The new version is written above the old log now: a commit that takes the
next number, a checkpoint that makes it whole by itself, and only then the
removal of what is below, where a file that stays is never read.

The reader here is delta-rs.  The old log is written by ``older_write``, which
is the older library's step and uses nothing of the library under test.
"""
from __future__ import annotations

import os

import pytest

from supertable.mirroring import mirror_delta
from supertable.mirroring.mirror_common import HANDED
from supertable.mirroring.mirror_delta import write_delta_table
from supertable.storage.local_storage import LocalStorage
from supertable.tests.test_a_delta_mirror_an_older_library_wrote_into_is_made_right_by_the_next_write import T, _Table

deltalake = pytest.importorskip("deltalake")

#: What changes a file of the storage under a mirror step.
CHANGES = ("write_bytes", "write_bytes_atomic", "write_json", "copy", "delete")
BEFORE, AFTER = [1, 2, 3], [1, 2, 3, 4]


class _Mirror(_Table):
    def read(self):
        """The keys delta-rs reads, or the first words of its refusal."""
        try:
            return sorted(deltalake.DeltaTable(self.delta_dir).to_pyarrow_table()["k"].to_pylist())
        except Exception as error:
            return f"{type(error).__name__}: {str(error)[:80]}"

    def log(self) -> list:
        return sorted(os.listdir(os.path.join(self.delta_dir, "_delta_log")))

    def tidied(self, version: int, *names) -> None:
        write_delta_table(self.super_table, T, {**self.snapshot(version, names), HANDED: {"tidy": True}})


def _old_mirror(folder) -> _Mirror:
    """Three writes of the older library, one key each."""
    table = _Mirror(folder)
    for at, name in enumerate("abcd"):
        table.file(name, [at + 1])
    table.older_library(1, "a")
    table.older_library(2, "a", "b")
    table.older_library(3, "a", "b", "c")
    assert table.read() == BEFORE and table.commits() == [1, 2, 3]
    return table


@pytest.fixture
def old(tmp_path):
    return _old_mirror(tmp_path)


def _watched(table, monkeypatch, around) -> None:
    """Every change the mirror step makes, handed to *around* as
    ``(number, name, path, the change)``."""
    storage, made = table.super_table.storage, []
    for name in CHANGES:
        real = getattr(storage, name)

        def change(*args, _real=real, _name=name, **options):
            made.append(_name)
            return around(len(made), _name, str(args[-1] if _name == "copy" else args[0]),
                          lambda: _real(*args, **options))
        monkeypatch.setattr(storage, name, change)


def test_a_reader_finds_the_table_before_and_after_every_change_of_the_step(old, monkeypatch):
    found = []

    def around(number, name, path, change):
        change()
        found.append((name, os.path.basename(path), old.read()))
    _watched(old, monkeypatch, around)

    old.this_tree(4, "a", "b", "c", "d")

    assert len(found) > 6
    assert [step for step in found if step[2] not in (BEFORE, AFTER)] == []
    seen = [rows for _name, _path, rows in found]
    assert seen == sorted(seen, key=len), "the new version stays, once it is there"
    assert old.read() == AFTER and old.commits() == [4]
    assert [name for name, path, _rows in found if name == "copy"] == ["copy"], (
        "the copies the old log has of the same files are not made again")


@pytest.mark.parametrize("failing", range(1, 8))
def test_a_change_that_fails_leaves_a_table_and_the_next_write_makes_it_right(old, monkeypatch, failing):
    reached = []

    def around(number, name, path, change):
        if number == failing:
            reached.append(name)
            raise OSError("the storage does not answer")
        return change()
    with monkeypatch.context() as broken:
        _watched(old, broken, around)
        # A copy that fails is tried as bytes; everything else that is not a removal raises.
        try:
            old.this_tree(4, "a", "b", "c", "d")
        except (OSError, RuntimeError):
            pass

    assert reached, "the step makes fewer changes than this test fails: lower the range"
    assert old.read() in (BEFORE, AFTER)
    old.file("e", [5])
    old.this_tree(5, "a", "b", "c", "d", "e")
    assert old.read() == AFTER + [5]
    old.file("f", [6])
    old.this_tree(6, "a", "b", "c", "d", "e", "f")
    assert old.read() == AFTER + [5, 6]


@pytest.mark.parametrize("kept", [(1,), (2,), (3,), (1, 3), (1, 2, 3)])
def test_a_commit_of_the_old_log_that_cannot_be_removed_is_not_read(old, monkeypatch, kept):
    """Whichever it is, for the writes after it and past the next checkpoint."""
    storage, real = old.super_table.storage, LocalStorage.delete
    stay = {f"{version:020d}.json" for version in kept}

    def refused(path):
        if os.path.basename(path) in stay:
            raise PermissionError("this file is kept")
        return real(storage, path)
    monkeypatch.setattr(storage, "delete", refused)

    names, keys = ["a", "b", "c", "d"], list(AFTER)
    old.this_tree(4, *names)
    assert old.read() == keys and set(old.log()) >= stay
    for version in range(5, 13):
        old.file(f"n{version}", [version])
        names.append(f"n{version}")
        keys.append(version)
        old.this_tree(version, *names)
        assert old.read() == keys, version
    old.tidied(13, *names)
    assert old.read() == keys
    assert old.record()["version"] == 12, "the log is counted on from, with what is left below its checkpoint"


def test_a_commit_missing_below_the_checkpoint_is_no_hole(tmp_path):
    """Readers begin at the newest checkpoint, and the format lets the commits
    below it go.  The log was taken for one with a hole, and emptied, by the
    next compaction."""
    table = _Mirror(tmp_path)
    names = []
    for version in range(1, 14):
        table.file(f"n{version}", [version])
        names.append(f"n{version}")
        table.this_tree(version, *names)
    os.remove(os.path.join(table.delta_dir, "_delta_log", f"{3:020d}.json"))
    log, identity = table.log(), table.record()["id"]
    assert table.read() == list(range(1, 14))

    table.tidied(14, *names)
    assert (table.log(), table.record()["id"]) == (log, identity)

    os.remove(os.path.join(table.delta_dir, "_mirror_state.json"))
    table.file("n14", [14])
    table.this_tree(15, *names, "n14")
    assert table.record()["id"] == identity and table.commits()[-1] == 13, "worked out from the checkpoint on"
    assert table.read() == list(range(1, 15))


def test_a_table_with_no_file_replaces_the_old_log_with_an_empty_version(old):
    old.this_tree(4)

    assert old.read() == [] and old.commits() == [4]
    assert [field.name for field in deltalake.DeltaTable(old.delta_dir).schema().fields] == ["k", "v"]
    assert os.listdir(os.path.join(old.delta_dir, "files")) == []


def test_another_librarys_word_for_where_to_begin_goes_before_its_checkpoint(old, monkeypatch):
    log = os.path.join(old.delta_dir, "_delta_log")
    mirror_delta._write_checkpoint(old.super_table.storage, old.delta_dir, {
        "id": "x", "schema": '{"type":"struct","fields":[]}', "files": {}}, 2)
    with open(os.path.join(log, "_last_checkpoint"), "w") as hint:
        hint.write('{"version":2,"size":2}')
    os.remove(old.delta_dir + f"/_delta_log/{3:020d}.json")
    removed, real = [], LocalStorage.delete
    monkeypatch.setattr(old.super_table.storage, "delete",
                        lambda path: removed.append(os.path.basename(path)) or real(old.super_table.storage, path))
    # The checkpoint names no file this writer put there, and has no column.
    monkeypatch.setattr(mirror_delta, "_replayed", lambda *args: None)

    old.this_tree(4, "a", "b", "c", "d")

    assert removed[0] == "_last_checkpoint" and old.commits() == [3]
    assert old.read() == AFTER
