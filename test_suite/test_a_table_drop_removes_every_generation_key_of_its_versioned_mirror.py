"""A table drop removes the acknowledgement of every generation its versioned mirror published.

An earlier release stored them without an expiry and without the index that lists them, so a drop that went
by the index left them in Redis for good.  The table's manifests folder names every generation that was
published, by whichever release, and the drop asks it before it removes the folder.
"""

from __future__ import annotations

import polars as pl
import pytest

from supertable import SimpleTable
from supertable import redis_keys as RK

from test_suite.test_manifest_and_receipt_publication import ORG, ROLE, TABLE, Lake


@pytest.fixture
def lake():
    lake = Lake()
    lake.enable()
    return lake


def _keys(lake, table=TABLE) -> list:
    return sorted(lake.catalog.r.keys(RK.meta_parquet_manifest(ORG, lake.name, table) + ":generation:*"))


def _as_the_earlier_release_stored_them(lake) -> None:
    index = RK.meta_parquet_generation_index(ORG, lake.name, TABLE)
    for key in _keys(lake):
        assert lake.catalog.r.persist(key)
        lake.catalog.r.zrem(index, key)


def test_keys_without_an_expiry_or_an_index_go_with_the_table(lake):
    for k in (1, 2, 3):
        lake.write([k])
    _as_the_earlier_release_stored_them(lake)
    lake.write([4])                                    # one more, of this release, in the index
    lake.writer.write(ROLE, "other", pl.DataFrame({"k": [1]}), [])
    others = _keys(lake, "other")
    assert len(_keys(lake)) == 4 and others

    SimpleTable(lake.table, TABLE).delete(ROLE)

    assert _keys(lake) == []
    assert not lake.catalog.r.exists(RK.meta_parquet_generation_index(ORG, lake.name, TABLE))
    assert _keys(lake, "other") == others, "another table's are its own"
    lake.write([70])
    assert lake.manifest()["rows"] == 1 and len(_keys(lake)) == 1


def test_a_drop_interrupted_after_its_mirrors_keeps_nothing_to_find(lake, monkeypatch):
    """The keys go before the folder that names them, so a drop finished by a retry leaves none either."""
    lake.write([1])
    _as_the_earlier_release_stored_them(lake)
    table = SimpleTable(lake.table, TABLE)
    remove = lake.storage.delete_tree

    def native_fails(path):
        if path == table.simple_dir:
            raise OSError("the storage failed")
        return remove(path)

    with monkeypatch.context() as patched:
        patched.setattr(lake.storage, "delete_tree", native_fails)
        with pytest.raises(OSError):
            table.delete(ROLE)
    assert _keys(lake) == []
    SimpleTable.resume_delete(lake.table, TABLE, ROLE)
    assert _keys(lake) == [] and lake.leaf() is None
