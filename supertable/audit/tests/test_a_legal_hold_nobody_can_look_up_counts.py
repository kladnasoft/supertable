"""Retention deletes nothing while it is unknown whether a legal hold is set.

The hold lives in Redis. When Redis did not answer, the setting (off by
default) was taken instead, and the archive under the hold was deleted.
"""

from __future__ import annotations

import sys
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace

import pytest
from fakeredis import FakeRedis

import supertable.audit.writer_parquet as writer_parquet
from supertable.audit import retention
from supertable.config.settings import settings

OLD = datetime.now(timezone.utc) - timedelta(days=3_000)


class Partitions:
    """One partition, far older than any retention period."""

    def __init__(self):
        self.deleted = []

    def list_partitions(self, org):
        return [f"{org}/__audit__/year={OLD:%Y}/month={OLD:%m}/day={OLD:%d}"]

    def list_chain_proofs(self, org):
        return []

    def delete(self, path):
        self.deleted.append(path)


@pytest.fixture
def partitions(monkeypatch):
    made = Partitions()
    monkeypatch.setattr(writer_parquet, "ParquetAuditWriter", lambda: made)
    monkeypatch.setattr("supertable.storage.storage_factory.get_storage", lambda *_args: made)
    return made


def _redis_is(monkeypatch, client):
    monkeypatch.setattr("supertable.audit.writer_redis.audit_redis", lambda: client, raising=False)
    monkeypatch.setitem(sys.modules, "supertable.redis_infra", SimpleNamespace(redis_client=client))


class Silent:
    def get(self, _key):
        raise ConnectionError("no answer")


def test_nothing_is_deleted_while_redis_does_not_answer(monkeypatch, partitions, caplog):
    _redis_is(monkeypatch, Silent())

    with caplog.at_level("ERROR", logger=retention.logger.name):
        result = retention.enforce_retention("acme")

    assert partitions.deleted == [] and result["deleted_partitions"] == 0
    assert result["skipped_legal_hold"] is True
    assert result["skipped_reason"] == "legal hold unknown"
    assert "cannot be looked up" in caplog.text


@pytest.mark.parametrize("prepare", [
    lambda client, key: client.hset(key, "a", "b"),       # another type of key
    lambda client, key: client.set(key, "enabled"),       # a word nobody defined
    lambda client, key: client.set(key, ""),
])
def test_a_stored_value_that_is_not_a_clear_no_is_a_hold(monkeypatch, partitions, prepare):
    client = FakeRedis(decode_responses=True)
    prepare(client, retention._legal_hold_key("acme"))
    _redis_is(monkeypatch, client)

    assert retention.is_legal_hold_active("acme") is True
    assert retention.enforce_retention("acme")["skipped_legal_hold"] is True
    assert partitions.deleted == []


def test_without_the_superuser_token_the_hold_is_seen(monkeypatch, partitions):
    client = FakeRedis(decode_responses=True)
    client.set(retention._legal_hold_key("acme"), "1")
    monkeypatch.setattr("supertable.redis_connector.create_redis_client", lambda options=None: client)
    monkeypatch.setitem(sys.modules, "supertable.redis_infra", None)  # as importing it then ends

    result = retention.enforce_retention("acme")

    assert partitions.deleted == [] and result["skipped_reason"] == "legal hold"


@pytest.mark.parametrize("stored", [None, "0", "false", "no", "off"])
def test_retention_runs_when_redis_says_that_there_is_no_hold(monkeypatch, partitions, stored):
    client = FakeRedis(decode_responses=True)
    if stored is not None:
        client.set(retention._legal_hold_key("acme"), stored)
    _redis_is(monkeypatch, client)
    if settings.SUPERTABLE_AUDIT_LEGAL_HOLD:
        pytest.skip("the environment sets a hold")

    result = retention.enforce_retention("acme")

    assert result["skipped_legal_hold"] is False and not result.get("skipped_reason")
    assert len(partitions.deleted) == 1
