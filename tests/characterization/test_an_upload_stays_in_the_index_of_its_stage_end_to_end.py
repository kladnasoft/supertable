"""
An upload to a stage that was acknowledged stays in the index of the stage.

The index is one JSON object. An upload reads it, adds its line and writes it
again under a lease of the stage. One that was held up between the two for
longer than its lease wrote it as it had read it: the uploads made meanwhile,
which had been acknowledged, were not in it any more, and an ingest job, which
reads the index, never saw them. No storage backend here refuses such a write.

The real ``Staging`` runs here with the catalog's Lua on fakeredis and LOCAL
storage. The late write goes into the file as an object store takes it, without
a look at the lease.
"""
from __future__ import annotations

import json
import os
import random

import pyarrow as pa
import pytest

from supertable import redis_keys as RK
from supertable.errors import LockLostError
from supertable.staging_area import Staging
from supertable.storage.local_storage import LocalStorage
from supertable.super_table import SuperTable

ORG = "kladna-soft"
SUPER = "landing"
ROLE = "superadmin"
INDEX = f"{ORG}/{SUPER}/staging/in_files.json"
RECORDS = f"{ORG}/{SUPER}/staging/in/_uploads"


class Killed(BaseException):
    """The process ends here."""


@pytest.fixture
def redis_(hermetic_fakeredis):
    LocalStorage().delete_tree(f"{ORG}/{SUPER}/staging")
    SuperTable(SUPER, ORG)
    return hermetic_fakeredis


def _stage(name="in"):
    return Staging(organization=ORG, super_name=SUPER, staging_name=name)


def _upload(name):
    return _stage().save_as_parquet(role_name=ROLE, arrow_table=pa.table({"x": [1]}), base_file_name=name)


def _listed():
    return _stage().list_files(ROLE)


def _index():
    """What dataisland-core reads: the object itself."""
    with open(LocalStorage().absolute_path(INDEX)) as f:
        return [line["file"] for line in json.load(f)]


def _records():
    return LocalStorage().list_files(RECORDS)


def _held_up(monkeypatch, redis_, name, meanwhile, then=None):
    """Upload *name*; its write of the index arrives after its lease has ended
    and *meanwhile* has run. ``then`` is raised right after it."""
    write, waiting = LocalStorage.write_json, [True]

    def late(self, path, data):
        if not (path == INDEX and waiting):
            return write(self, path, data)
        waiting.clear()
        redis_.delete(RK.lock_stage(ORG, SUPER, "in"))
        meanwhile()
        with open(self.absolute_path(path), "w") as f:
            json.dump(data, f)
        if then is not None:
            raise then

    stage = _stage()
    with monkeypatch.context() as patch:
        patch.setattr(LocalStorage, "write_json", late)
        return stage.save_as_parquet(role_name=ROLE, arrow_table=pa.table({"x": [1]}), base_file_name=name)


def test_an_upload_made_while_another_was_held_up_is_not_lost(redis_, monkeypatch):
    first, during = _upload("first"), []

    with pytest.raises(LockLostError):
        _held_up(monkeypatch, redis_, "late", lambda: during.append(_upload("during")))

    assert _listed() == [first, *during]
    assert _index() == [first, *during], "the upload that lost its lease puts the index right"
    structure = Staging(organization=ORG, super_name=SUPER).get_directory_structure(ROLE)
    assert structure["stages"][0]["files"] == [first, *during]


def test_nor_when_the_process_of_the_other_ends_there(redis_, monkeypatch):
    first, during = _upload("first"), []

    with pytest.raises(Killed):
        _held_up(monkeypatch, redis_, "late", lambda: during.append(_upload("during")), then=Killed())
    redis_.delete(RK.lock_stage(ORG, SUPER, "in"))
    assert not set(during) & set(_index())

    assert set(_listed()) >= {first, *during}
    structure = Staging(organization=ORG, super_name=SUPER).get_directory_structure(ROLE)
    assert set(structure["stages"][0]["files"]) >= {first, *during}

    after = _upload("after")
    assert set(_index()) >= {first, *during, after}, "the next upload puts the index right"
    assert _index() == _listed()


def test_a_stage_that_was_being_opened_does_not_empty_the_index(redis_, monkeypatch):
    _stage()
    os.remove(LocalStorage().absolute_path(INDEX))
    write, during = LocalStorage.write_json, []

    def late(self, path, data):
        if path == INDEX and data == [] and not during:
            redis_.delete(RK.lock_stage(ORG, SUPER, "in"))
            during.append(None)
            during[0] = _upload("during")
            with open(self.absolute_path(path), "w") as f:
                return json.dump(data, f)
        return write(self, path, data)

    with monkeypatch.context() as patch:
        patch.setattr(LocalStorage, "write_json", late)
        with pytest.raises(LockLostError):
            _stage()
    assert _index() == []
    assert _listed() == during


@pytest.mark.parametrize("seed", range(4))
def test_whatever_happens_the_acknowledged_uploads_are_listed_in_their_order(redis_, monkeypatch, seed):
    """Uploads, uploads held up over others, and files removed as
    dataisland-core does it (the file, then its line in the index)."""
    chance, kept, storage = random.Random(seed), [], LocalStorage()

    def upload():
        kept.append(_upload(chance.choice(["a", "b.parquet", "c_1", "folder/d"])))

    for _ in range(14):
        step = chance.random()
        if step < 0.45:
            upload()
        elif step < 0.8:
            with pytest.raises(LockLostError):
                _held_up(monkeypatch, redis_, "late", lambda: [upload() for _ in range(chance.randint(0, 3))])
        elif kept:
            gone = set(chance.sample(kept, chance.randint(1, len(kept))))
            for name in gone:
                storage.delete(f"{ORG}/{SUPER}/staging/in/{name}")
            lines = storage.read_json(INDEX)
            storage.write_json(INDEX, [line for line in lines if line["file"] not in gone])
            kept[:] = [name for name in kept if name not in gone]
        assert _listed() == kept
    upload()
    assert _index() == _listed() == kept
    assert len(_records()) == len(kept), "a record goes once its file is gone"


@pytest.mark.parametrize("fails", ["the index", "the record"])
def test_an_upload_that_fails_is_not_listed(redis_, monkeypatch, fails):
    first, write, waiting = _upload("first"), LocalStorage.write_json, [True]

    def failing(self, path, data):
        if waiting and (path == INDEX if fails == "the index" else path.startswith(RECORDS)):
            waiting.clear()
            raise OSError("no space left")
        return write(self, path, data)

    stage = _stage()
    with monkeypatch.context() as patch:
        patch.setattr(LocalStorage, "write_json", failing)
        with pytest.raises(OSError, match="no space left"):
            stage.save_as_parquet(role_name=ROLE, arrow_table=pa.table({"x": [1]}), base_file_name="second")
    assert _index() == _listed() == [first]
    assert len(_records()) == 1


def test_the_uploads_of_an_older_release_stay_listed(redis_):
    older = [_upload("older"), _upload("older")]
    for record in _records():
        LocalStorage().delete(record)
    assert _listed() == older
    assert [*older, _upload("newer")] == _listed() == _index()


def test_a_deleted_stage_leaves_no_record(redis_):
    _upload("a")
    _stage().delete(ROLE)
    assert _records() == []
    assert _listed() == []


def test_what_an_upload_asks_of_the_storage(redis_, monkeypatch):
    for _ in range(5):
        _upload("a")
    stage, asked = _stage(), []
    for call in ("list_files", "read_json", "write_json", "exists", "delete"):
        # On the object: one that an earlier test patched keeps its own methods.
        # In its ``__dict__``, which is then as it was: ``setattr`` leaves the
        # object a method of its own, that no later patch of the class reaches.
        monkeypatch.setitem(vars(stage.storage), call, lambda *args, _call=call, _real=getattr(stage.storage, call): (
            asked.append(_call), _real(*args))[1])
    stage.save_as_parquet(role_name=ROLE, arrow_table=pa.table({"x": [1]}), base_file_name="a")
    assert sorted(asked) == ["list_files", "read_json", "write_json", "write_json"]
    asked.clear()
    assert len(stage.list_files(ROLE)) == 6
    assert sorted(asked) == ["exists", "list_files", "read_json"]
