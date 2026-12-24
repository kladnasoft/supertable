"""
A linked share is read by its consumer, and not written, merged, mirrored or exported.

A share narrows a read by a row filter and a column list.  What works on whole
files knew of neither: a compaction by the consumer wrote every row and column
of the provider's files into the consumer's own lake, its mirror held them for
any engine to read, and an append left a table that no longer followed the
provider's.
"""
from __future__ import annotations

import copy
import json
import os
import uuid
from dataclasses import replace

import polars as pl
import pytest

from supertable import redis_keys as RK
from supertable.config import settings as settings_module
from supertable.data_reader import DataReader, Status
from supertable.data_writer import DataWriter
from supertable.engine import duckdb as engine_duckdb
from supertable.engine.engine_enum import Engine
from supertable.mirroring.mirror_formats import MirrorFormats
from supertable.redis_catalog import RedisCatalog
from supertable.simple_table import SimpleTable
from supertable.super_table import SuperTable

ORG = "kladna-soft"
ADMIN = "superadmin"
SHARE = "sales_share"
MARKS = {"_linked_share": True, "_provider_org": ORG, "_row_filter": "region = 'eu'", "_allowed_columns": ["id", "region"]}


class Consumer:
    """A lake with one linked share: the provider's files, narrowed."""

    def __init__(self):
        tag = uuid.uuid4().hex[:10]
        self.provider, self.name = f"prov_{tag}", f"cons_{tag}"
        SuperTable(self.provider, ORG)
        self.lake = SuperTable(self.name, ORG)
        self.provider_writer = DataWriter(super_name=self.provider, organization=ORG)
        self.catalog = RedisCatalog()
        for first in (1, 3):
            self.provider_writer.write(role_name=ADMIN, simple_name="sales", overwrite_columns=[], data=pl.DataFrame(
                {"id": [first, first + 1], "region": ["eu", "us"], "salary": [111 * first, 111 * (first + 1)]}))
        self.link("payload")
        MirrorFormats.enable_with_lock(self.lake, "PARQUET")
        self.writer = DataWriter(super_name=self.name, organization=ORG)

    def link(self, where: str, marks: dict = MARKS) -> None:
        """Link the share, its marks where a host or an older entry has them."""
        entry = self.catalog.get_leaf(ORG, self.provider, "sales")
        snapshot, path = copy.deepcopy(entry["payload"]), entry["path"]
        if where == "payload":
            self.catalog.set_leaf_payload_cas(ORG, self.name, SHARE, {**snapshot, **marks}, path)
            return
        if where == "snapshot file":
            path = path.replace(".json", f"_{uuid.uuid4().hex[:6]}.json")
            self.lake.storage.write_json(path, {**snapshot, **marks})
            entry = {"version": 0, "ts": 1, "path": path}
        else:
            entry = {"version": 0, "ts": 1, "path": path, "payload": snapshot, **marks}
        self.catalog.r.set(RK.meta_leaf(ORG, self.name, SHARE), json.dumps(entry))

    def files(self) -> list:
        """The files of rows in the consumer's lake, its mirrors included."""
        found = []
        for folder, _, names in os.walk(os.path.join(ORG, self.name)):
            found += [os.path.join(folder, name) for name in names if name.endswith(".parquet")]
        return found

    def rows(self) -> list:
        frame, status, message = DataReader(
            super_name=self.name, organization=ORG, query=f"SELECT * FROM {SHARE} ORDER BY id",
        ).execute(role_name=ADMIN, engine=Engine.DUCKDB)
        assert status is Status.OK, message
        return frame.rows()


@pytest.fixture
def consumer(hermetic_fakeredis):
    engine_duckdb.reset_shared_duckdb_state()
    yield Consumer()
    engine_duckdb.reset_shared_duckdb_state()


def _append(consumer):
    consumer.writer.write(role_name=ADMIN, simple_name=SHARE, overwrite_columns=[],
                          data=pl.DataFrame({"id": [9], "region": ["eu"]}))


def _upsert(consumer):
    consumer.writer.write(role_name=ADMIN, simple_name=SHARE, overwrite_columns=["id"],
                          data=pl.DataFrame({"id": [1], "region": ["eu"]}))


def _delete(consumer):
    consumer.writer.write(role_name=ADMIN, simple_name=SHARE, overwrite_columns=["id"], delete_only=True,
                          data=pl.DataFrame({"id": [1]}))


def _compact(consumer):
    consumer.writer.compact(ADMIN, SHARE)


def _export(consumer):
    SimpleTable(consumer.lake, SHARE).export_to(os.path.join(ORG, consumer.name, "export"))


def _mirror(consumer):
    MirrorFormats.refresh_parquet_manifest(consumer.lake, SHARE, ADMIN)


@pytest.mark.parametrize("act, what", [
    (_append, "write to it"), (_upsert, "write to it"), (_delete, "write to it"),
    (_compact, "compact it"), (_export, "export it"), (_mirror, "mirror it"),
])
def test_what_would_copy_the_hidden_rows_is_refused_and_leaves_nothing(consumer, act, what):
    before = consumer.catalog.get_leaf(ORG, consumer.name, SHARE)

    with pytest.raises(PermissionError, match=f"'{SHARE}' is a linked share of another SuperTable. Cannot {what}"):
        act(consumer)

    assert consumer.files() == []                            # was: every row, with its salary
    assert consumer.catalog.get_leaf(ORG, consumer.name, SHARE) == before
    assert consumer.rows() == [(1, "eu"), (3, "eu")]


@pytest.mark.parametrize("where", ["payload", "snapshot file", "entry"])
@pytest.mark.parametrize("mark", sorted(MARKS))
def test_each_mark_is_seen_wherever_it_stands(consumer, where, mark):
    consumer.link(where, {mark: MARKS[mark]})
    for act in (_append, _compact, _mirror):
        with pytest.raises(PermissionError, match="linked share"):
            act(consumer)
    assert consumer.files() == []


def test_the_providers_table_and_the_consumers_own_are_written_as_before(consumer):
    consumer.provider_writer.compact(ADMIN, "sales")
    consumer.writer.write(role_name=ADMIN, simple_name="own", overwrite_columns=["id"], data=pl.DataFrame({"id": [1]}))
    consumer.writer.write(role_name=ADMIN, simple_name="own", overwrite_columns=["id"], data=pl.DataFrame({"id": [2]}))
    consumer.writer.compact(ADMIN, "own")
    assert any(f"{os.sep}parquet{os.sep}own{os.sep}" in path for path in consumer.files())


def test_a_share_is_dropped_and_its_name_is_free_again(consumer):
    SimpleTable(consumer.lake, SHARE).delete(ADMIN)
    consumer.writer = DataWriter(super_name=consumer.name, organization=ORG)
    _append(consumer)
    assert consumer.rows() == [(9, "eu")]
    # The provider's files are the provider's.
    assert consumer.provider_writer.compact(ADMIN, "sales")["files_after"] == 1


def test_the_setting_allows_it_as_before(consumer, monkeypatch):
    assert settings_module.settings.SUPERTABLE_LINKED_SHARE_WRITES is False
    monkeypatch.setattr(settings_module, "settings",
                        replace(settings_module.settings, SUPERTABLE_LINKED_SHARE_WRITES=True))
    _append(consumer)
    assert consumer.rows() == [(1, "eu"), (3, "eu"), (9, "eu")]
