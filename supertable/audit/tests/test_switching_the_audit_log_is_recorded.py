"""Whoever switches an organization's audit log off or on is in that log.

The event of the change went to the logger of the new configuration, or of one
that the process had kept for up to 30 seconds: switched off by a process that
had recorded nothing just before, the log held no trace of it.
"""

from __future__ import annotations

import sys

import pytest
from fakeredis import FakeRedis

import supertable.audit as audit
from supertable import redis_keys as RK
from supertable.audit import admin
from supertable.audit.logger import AuditConfig, NullAuditLogger

logger_module = sys.modules["supertable.audit.logger"]


@pytest.fixture
def client(monkeypatch):
    client = FakeRedis(decode_responses=True)
    monkeypatch.setattr("supertable.audit.writer_redis.audit_redis", lambda: client)
    monkeypatch.setattr(admin, "_redis", lambda: client)
    monkeypatch.setattr(
        "supertable.audit.writer_parquet.ParquetAuditWriter.write_batch",
        lambda self, org, events, **_kwargs: {"path": f"{org}/batch.parquet"},
    )
    _forget()
    yield client
    logger_module.shutdown_all()
    _forget()


def _forget():
    """As in a process that has just begun."""
    logger_module._LOGGERS.clear()
    logger_module.invalidate_audit_config_cache()


def _set_elsewhere(client, enabled):
    client.hset(RK.audit_config("acme"), mapping={"enabled": "true" if enabled else "false"})


def _recorded(client):
    """The changes in the log, once every event is delivered."""
    logger_module.shutdown_all()
    return [
        (fields["action"], fields["detail"], fields["actor_username"], fields["severity"])
        for _id, fields in client.xrange(RK.audit_stream("acme"))
    ]


@pytest.mark.parametrize("warm", [False, True])
@pytest.mark.parametrize("on", [False, True])
def test_a_change_is_recorded_in_a_cold_and_in_a_warm_process(client, on, warm):
    _set_elsewhere(client, not on)
    if warm:
        audit.get_audit_logger("acme")

    admin.set_audit_config("acme", enabled=on, updated_by="ann")

    # It counts in this process from now on.
    assert isinstance(audit.get_audit_logger("acme"), NullAuditLogger) is not on
    detail = '{"enabled":"true"}' if on else '{"enabled":"false"}'
    assert _recorded(client) == [("config.update", detail, "ann", "warning")]


def test_a_log_that_another_process_switched_on_records_that_it_is_switched_off(client):
    _set_elsewhere(client, False)
    audit.get_audit_logger("acme")  # keeps "off" for 30 seconds
    _set_elsewhere(client, True)

    admin.set_audit_config("acme", enabled=False)

    assert [action for action, *_ in _recorded(client)] == ["config.update"]


def test_a_change_is_recorded_by_the_next_logger_when_its_own_was_just_stopped(client, monkeypatch):
    _set_elsewhere(client, True)
    stopped = audit.get_audit_logger("acme")
    stopped.stop()
    logger_module._LOGGERS.clear()
    current, handed_out = logger_module.get_audit_logger, iter([stopped])
    monkeypatch.setattr(logger_module, "get_audit_logger", lambda org: next(handed_out, None) or current(org))

    admin.set_audit_config("acme", log_reads=True)

    assert [action for action, *_ in _recorded(client)] == ["config.update"]


def test_a_change_that_another_thread_acted_on_first_is_not_lost_in_silence(client, monkeypatch, caplog):
    """An event of another thread, between the change and its own event, finds
    the log switched off and stops the logger that was to record it."""
    _set_elsewhere(client, True)
    read = admin.get_audit_config

    def read_after_the_change(org):
        config = read(org)
        if not config["enabled"]:
            monkeypatch.setattr(admin, "get_audit_config", read)
            logger_module.invalidate_audit_config_cache(org)
            logger_module.get_audit_logger(org)
        return config

    monkeypatch.setattr(admin, "get_audit_config", read_after_the_change)

    with caplog.at_level("ERROR"):
        admin.set_audit_config("acme", enabled=False)

    assert _recorded(client) == []
    assert "not in the audit log: The audit logger of acme is stopped" in caplog.text


@pytest.mark.parametrize("fails", ["the logger", "its queue"])
def test_a_change_goes_through_without_the_audit_log_and_the_log_file_says_so(client, monkeypatch, caplog, fails):
    class Full:
        def emit(self, event):
            raise audit.AuditDeliveryError("the queue is full")

    def get_audit_logger(_org):
        if fails == "the logger":
            raise OSError("no logger")
        return Full()

    monkeypatch.setattr(logger_module, "get_audit_logger", get_audit_logger)

    with caplog.at_level("ERROR"):
        assert admin.set_audit_config("acme", enabled=True)["enabled"] is True

    assert client.hget(RK.audit_config("acme"), "enabled") == "true"
    assert "not in the audit log" in caplog.text
    # The next event is judged by the new configuration.
    monkeypatch.undo()
    assert logger_module._ORG_CFG_CACHE.get("acme") is None


def test_a_change_that_leaves_the_log_off_leaves_no_event(client):
    _set_elsewhere(client, False)

    admin.set_audit_config("acme", log_reads=True)

    assert _recorded(client) == []
    assert AuditConfig().enabled is False
