"""A table drop whose lock ran out while it was removing the table, and whose claim on the table's storage
still stood, finishes the drop.

It used to stop at its catalog clean-up with ``LockLostError`` ("Lock lost during write, refusing to publish
snapshot"), the table's files gone and its catalog entry and pending intent still there: reads of the table
answered "IO Error: No files found" until someone called ``SimpleTable.resume_delete``.

While the claim stands the drop is the only worker the name can have: a writer is refused by the drop's
intent, and another drop (a retry, ``resume_delete``, the lake's drop) by the claim.  So what fences the rest
of the drop is the intent and the claim, not the lock.  The drop is held in its own thread inside the removal
of the table's folder; nothing is timed.
"""

from __future__ import annotations

import os
import threading
from concurrent.futures import ThreadPoolExecutor

import pytest

from supertable import DeletionInProgressError, SimpleTable, SuperTable
from supertable import redis_keys as RK
from supertable.data_reader import DataReader, Status, engine
from supertable.mirroring.mirror_formats import MirrorFormats

from test_suite.test_manifest_and_receipt_publication import ORG, ROLE, TABLE, Lake


@pytest.fixture
def lake():
    lake = Lake()
    lake.write([1, 2])
    lake.write([3])
    return lake


def _hold_the_drop_inside(lake, monkeypatch, folder):
    """Hold the drop's thread after it removed the first object under *folder*.

    The removal of one object, the storage object's ``delete``, is wrapped on the object itself: it is the
    one every ``SuperTable`` of the lake shares, and a test before this one in the process may have left a
    ``delete`` of its own on it (pytest's undo of ``monkeypatch.setattr(lake.storage, ...)`` puts the bound
    original there), which a wrapper on the class would not be reached through."""
    remove = lake.storage.delete
    inside, go_on = threading.Event(), threading.Event()
    drop_thread = {}

    def delete(path, *args, **kwargs):
        removed = remove(path, *args, **kwargs)
        if (threading.current_thread() is drop_thread.get("t") and not inside.is_set()
                and os.path.normpath(path).startswith(os.path.normpath(folder) + os.sep)):
            inside.set()
            assert go_on.wait(120)
        return removed

    monkeypatch.setattr(lake.storage, "delete", delete)

    def drop():
        drop_thread["t"] = threading.current_thread()
        return SimpleTable(SuperTable(lake.name, ORG), TABLE).delete(ROLE)

    return drop, inside, go_on


@pytest.mark.parametrize("mirrored,held_in", [(False, "table"), (True, "table"), (True, "mirror")])
def test_a_drop_whose_lock_ran_out_finishes_while_its_claim_stands(lake, monkeypatch, mirrored, held_in):
    """*held_in*: the removal of the table's own folder, or of its Delta mirror's, which comes first."""
    if mirrored:
        MirrorFormats.enable_with_lock(lake.table, "DELTA")
        lake.write([4])
    client = lake.catalog.r
    lock = RK.lock_leaf(ORG, lake.name, TABLE)
    intent = RK.meta_table_deletion_intent(ORG, lake.name, TABLE)
    claims = RK.meta_storage_workers(ORG, lake.name)
    folder = (SimpleTable(lake.table, TABLE).simple_dir if held_in == "table"
              else os.path.join(ORG, lake.name, "delta", TABLE))
    drop, inside, go_on = _hold_the_drop_inside(lake, monkeypatch, folder)

    with ThreadPoolExecutor(max_workers=1) as pool:
        first = pool.submit(drop)
        try:
            if not inside.wait(120):
                pytest.fail(f"the drop was not held: {first.exception(timeout=60)!r}")
            assert client.pexpire(lock, 1) or not client.exists(lock)
            # Everything that would act on the name is kept out meanwhile.
            with pytest.raises(DeletionInProgressError) as again:
                SimpleTable(SuperTable(lake.name, ORG), TABLE).delete(ROLE)
            assert again.value.storage_active
            with pytest.raises(DeletionInProgressError):
                SimpleTable.resume_delete(SuperTable(lake.name, ORG), TABLE, ROLE)
            with pytest.raises(DeletionInProgressError):
                lake.new_writer().write(ROLE, TABLE, lake_frame([70]), [])
        finally:
            go_on.set()
        assert first.result(timeout=60) is None

    assert not client.exists(lock, intent, claims), "nothing of the drop is left pending"
    assert lake.leaf() is None
    rows, status, message = DataReader(super_name=lake.name, organization=ORG,
                                       query=f"SELECT k FROM {TABLE}").execute(role_name=ROLE, engine=engine.DUCKDB)
    assert status is not Status.OK and "No files found" not in str(message)
    lake.writer = lake.new_writer()
    assert lake.write([70, 71])[2] == 2
    assert lake.read() == [70, 71]


def lake_frame(values):
    import polars as pl
    return pl.DataFrame({"k": values}, schema={"k": pl.Int64})
