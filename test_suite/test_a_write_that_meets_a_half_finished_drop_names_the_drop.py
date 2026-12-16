"""A write or a compaction that reads a file a half-finished drop has removed names the drop.

The table lock refuses a writer once a drop is pending, so a writer meets removed files only when the drop
begins after the writer has its lock: a lake drop takes no table lock, and a table drop gets the lock of a
writer whose lease ran out.  The drop's first steps run here from inside the writer, as it reads its first
data file, and the drop then fails in its catalog clean-up.  No timing is involved.

Without the check the writer raised ``SnapshotFileMissing``, which names a file and not the drop, and no test
reached it: ``DataWriter._explain_missing_file_during_drop`` returning at once passed every test there was.
"""

from __future__ import annotations

import polars as pl
import pytest
import redis

from supertable import DeletionInProgressError, SimpleTable, SuperTable
from supertable import processing
from supertable import redis_keys as RK
from supertable.redis_catalog import RedisCatalog

from test_suite.test_manifest_and_receipt_publication import ORG, ROLE, TABLE, Lake

OPERATIONS = {
    "upsert": lambda lake: lake.writer.write(ROLE, TABLE, _frame([2], 20), ["k"]),
    "delete": lambda lake: lake.writer.write(ROLE, TABLE, _frame([2], 2), ["k"], delete_only=True),
    "newer_than": lambda lake: lake.writer.write(ROLE, TABLE, _frame([2], 5), ["k"], newer_than="v"),
    "compact": lambda lake: lake.writer.compact(ROLE, TABLE, small_only=False),
}


def _frame(keys, value) -> pl.DataFrame:
    return pl.DataFrame({"k": keys, "v": [value] * len(keys)})


@pytest.fixture
def lake():
    lake = Lake()
    for k in (1, 2, 3):
        lake.writer.write(ROLE, TABLE, _frame([k, 10 * k], k), [])
    # A row taken out of a file is what a compaction reads the file for.
    lake.writer.write(ROLE, TABLE, _frame([1], 1), ["k"], delete_only=True)
    return lake


def _half_a_drop(lake, scope) -> None:
    """The drop up to its catalog clean-up, which fails."""
    name = "delete_super_table" if scope == "lake" else "delete_simple_table"

    def out_of_reach(*_args, **_kwargs):
        raise redis.ConnectionError("the catalog could not be reached")

    with pytest.MonkeyPatch.context() as patched:
        patched.setattr(RedisCatalog, name, out_of_reach)
        with pytest.raises(redis.ConnectionError):
            if scope == "lake":
                SuperTable(lake.name, ORG).delete(ROLE)
            else:
                # the writer's lease ran out
                lake.catalog.r.delete(RK.lock_leaf(ORG, lake.name, TABLE))
                SimpleTable(SuperTable(lake.name, ORG), TABLE).delete(ROLE)


@pytest.mark.parametrize("scope", ["lake", "table"])
@pytest.mark.parametrize("operation", list(OPERATIONS))
def test_a_write_that_reads_a_removed_file_names_the_pending_drop(lake, monkeypatch, operation, scope):
    entry = lake.leaf()
    reads = {"n": 0}
    read = processing._read_parquet_safe

    def read_after_the_drop(*args, **kwargs):
        reads["n"] += 1
        if reads["n"] == 1:
            _half_a_drop(lake, scope)
        return read(*args, **kwargs)

    with monkeypatch.context() as patched:
        patched.setattr(processing, "_read_parquet_safe", read_after_the_drop)
        advice = "SuperTable.delete" if scope == "lake" else "SimpleTable.resume_delete"
        with pytest.raises(DeletionInProgressError, match=advice):
            OPERATIONS[operation](lake)
    assert reads["n"], "the operation read no data file"
    assert lake.leaf() == entry, "nothing was published"

    # The advice finishes the drop.
    if scope == "lake":
        SuperTable(lake.name, ORG).delete(ROLE)
    else:
        SimpleTable.resume_delete(SuperTable(lake.name, ORG), TABLE, ROLE)
    assert not lake.catalog.r.exists(RK.meta_table_deletion_intent(ORG, lake.name, TABLE),
                                     RK.meta_namespace_deletion_intent(ORG, lake.name))


def test_a_removed_file_is_still_named_when_no_drop_is_pending(lake, monkeypatch):
    """The refusal of a file missing for another reason is as it was."""
    from supertable.processing import SnapshotFileMissing

    for resource in lake.leaf()["payload"]["resources"]:
        lake.storage.delete(resource["file"])
    with pytest.raises(SnapshotFileMissing):
        OPERATIONS["upsert"](lake)
