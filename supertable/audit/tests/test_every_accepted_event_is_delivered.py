"""An audit event that ``emit`` accepted reaches the archive: when the logger
is stopped, when the process ends, and when Redis is not there.

``flush`` compared a deadline of one clock with the time of another, so nothing
was ever drained and ``stop`` left the queue behind. And without the superuser
token, or with Redis away, no logger was made at all.
"""

from __future__ import annotations

import os
import subprocess
import sys
import textwrap
import threading
import time
from types import SimpleNamespace

import pytest
from fakeredis import FakeRedis

import supertable.audit as audit
from supertable import redis_keys as RK
from supertable.audit.chain import (
    GENESIS_HASH,
    compute_batch_hash,
    compute_chain_hash,
    compute_content_hash,
)
from supertable.audit.events import INSTANCE_ID, AuditEvent
from supertable.audit.logger import AuditConfig, AuditDeliveryError, AuditLogger

logger_module = sys.modules["supertable.audit.logger"]


class Archive:
    """Stands in for the Parquet writer; ``gate`` holds the writes up."""

    def __init__(self):
        self.events = []
        self.batches = []
        self.writing = threading.Event()
        self.gate = threading.Event()
        self.gate.set()

    def write_batch(self, org, events, **_kwargs):
        self.writing.set()
        self.gate.wait(10)
        time.sleep(0.01)
        self.batches.append([dict(event) for event in events])
        self.events.extend(self.batches[-1])
        return {"path": f"{org}/batch.parquet"}

    def ids(self):
        return sorted(event["event_id"] for event in self.events)


@pytest.fixture
def archive(monkeypatch):
    made = Archive()
    monkeypatch.setattr("supertable.audit.writer_parquet.ParquetAuditWriter", lambda: made)
    yield made
    made.gate.set()


@pytest.fixture
def redis_client(monkeypatch):
    client = FakeRedis(decode_responses=True)
    monkeypatch.setattr("supertable.audit.writer_redis.audit_redis", lambda: client, raising=False)
    monkeypatch.setitem(sys.modules, "supertable.redis_infra", SimpleNamespace(redis_client=client))
    return client


@pytest.fixture
def switched_on(monkeypatch):
    """Auditing on for every organization, with no logger left over."""
    monkeypatch.setattr(
        logger_module, "_resolve_config_for", lambda org: AuditConfig(enabled=True, hash_chain=True),
    )
    logger_module._LOGGERS.clear()
    yield
    logger_module.shutdown_all()


def _event(index, org="acme"):
    return AuditEvent(
        event_id=f"{org}-{index:05d}", category="system", action="service_start", organization=org,
    )


def _in_stream(client, org="acme"):
    return sorted(fields["event_id"] for _id, fields in client.xrange(RK.audit_stream(org)))


def test_stop_delivers_every_queued_event(archive, redis_client):
    logger = AuditLogger("acme", AuditConfig(enabled=True, hash_chain=True))
    accepted = [_event(index) for index in range(600)]
    archive.gate.clear()
    logger.emit(accepted[0])
    assert archive.writing.wait(5)  # The worker is busy, so the others are queued.
    for event in accepted[1:]:
        logger.emit(event)
    threading.Timer(0.2, archive.gate.set).start()

    logger.stop()

    assert archive.ids() == [event.event_id for event in accepted]
    assert _in_stream(redis_client) == archive.ids()
    assert not logger._thread.is_alive()


def test_shutdown_delivers_the_events_of_every_organization(archive, redis_client, switched_on):
    orgs = ["acme", "globex", "initech"]
    for org in orgs:
        for index in range(300):
            audit.get_audit_logger(org).emit(_event(index, org))

    assert audit.shutdown_all() == {}

    assert archive.ids() == sorted(f"{org}-{index:05d}" for org in orgs for index in range(300))


def test_shutdown_names_the_organization_whose_events_are_left(archive, redis_client, switched_on):
    archive.gate.clear()
    for index in range(20):
        audit.get_audit_logger("acme").emit(_event(index))

    started = time.monotonic()
    left = audit.shutdown_all(timeout_s=0.2)

    assert time.monotonic() - started < 3  # a sink that hangs does not hold the caller
    assert list(left) == ["acme"] and "20 event(s) of acme not delivered" in left["acme"]


def test_a_flush_that_ran_out_of_time_is_no_lost_event(archive, redis_client):
    logger = AuditLogger("acme", AuditConfig(enabled=True, hash_chain=True))
    archive.gate.clear()
    logger.emit(_event(1))
    with pytest.raises(AuditDeliveryError, match="timed out"):
        logger.flush(timeout_s=0.05)

    archive.gate.set()

    logger.flush(timeout_s=5)
    logger.stop()
    assert archive.ids() == ["acme-00001"]


def test_a_stopped_logger_refuses_an_event_instead_of_keeping_it(archive, redis_client):
    logger = AuditLogger("acme", AuditConfig(enabled=True, hash_chain=True))
    logger.stop()

    with pytest.raises(AuditDeliveryError, match="stopped"):
        logger.emit(_event(1))


def test_an_event_goes_to_the_next_logger_when_its_own_was_just_stopped(
    archive, redis_client, switched_on, monkeypatch,
):
    """Another thread evicts the logger between the look-up and the call."""
    stopped = audit.get_audit_logger("acme")
    stopped.stop()
    logger_module._LOGGERS.clear()
    current = logger_module.get_audit_logger
    handed_out = iter([stopped])
    monkeypatch.setattr(audit, "get_audit_logger", lambda org: next(handed_out, None) or current(org))

    audit.emit(category="system", action="service_start", organization="acme", resource_id="r1")

    assert audit.shutdown_all() == {}
    assert [event["resource_id"] for event in archive.events] == ["r1"]


def _breaks_of_the_chains(batches):
    """The batches that do not follow another one of their chain, or follow
    the same one as another batch does."""
    followed, breaks = set(), []
    for batch in batches:
        name, own = batch[0]["instance_id"], batch[0]["chain_hash"]
        digest = compute_batch_hash(
            [event["event_id"] for event in batch],
            compute_content_hash([AuditEvent.from_dict(event).event_hash() for event in batch]),
        )
        heads = {GENESIS_HASH} | {b[0]["chain_hash"] for b in batches if b[0]["instance_id"] == name}
        before = [(name, head) for head in heads if compute_chain_hash(head, digest) == own]
        if len(before) != 1 or before[0] in followed:
            breaks.append(batch)
        followed.update(before)
    return breaks


def test_a_logger_that_starts_while_the_stopped_one_delivers_leaves_its_chain_alone(
    archive, redis_client,
):
    """Both would add to the same chain: two batches after the same one, which
    the verification reports as an archive somebody changed."""
    config = AuditConfig(enabled=True, hash_chain=True)
    first = AuditLogger("acme", config)
    archive.gate.clear()
    first.emit(_event(1))
    assert archive.writing.wait(5)
    first.emit(_event(2))
    with pytest.raises(AuditDeliveryError, match="not delivered"):
        first.stop(timeout_s=0.05)

    second = AuditLogger("acme", config)
    second.emit(_event(3))
    archive.gate.set()
    first._thread.join(5)
    second.stop()

    assert archive.ids() == ["acme-00001", "acme-00002", "acme-00003"]
    assert _breaks_of_the_chains(archive.batches) == []

    # Once it has delivered them, its chain goes on.
    third = AuditLogger("acme", config)
    third.emit(_event(4))
    third.stop()
    assert archive.events[-1]["instance_id"] == INSTANCE_ID
    assert _breaks_of_the_chains(archive.batches) == []


def test_a_new_chain_has_a_head_of_its_own_on_a_host_with_a_long_name(archive, redis_client, monkeypatch):
    """The Redis key holds 64 characters of the name."""
    name = "supertable-api-production-europe-west-3-blue-7d9f8b6c5d-x2x4q-4711"
    monkeypatch.setattr(AuditLogger, "_instance_id", name)
    head = RK.audit_chain_head("acme", name[:64])
    redis_client.hset(head, mapping={"head": "a" * 64, "batch_count": "not a number"})

    logger = AuditLogger("acme", AuditConfig(enabled=True, hash_chain=True))
    logger.emit(_event(1))
    logger.stop()

    assert archive.events[0]["instance_id"] != name
    assert redis_client.hget(head, "head") == "a" * 64


def test_an_event_that_is_refused_is_logged(monkeypatch, caplog):
    """The table writer drops the exception, so this line is all that is left."""
    class Full:
        def emit(self, event):
            raise AuditDeliveryError("the queue is full")

    monkeypatch.setattr(audit, "get_audit_logger", lambda org: Full())

    with caplog.at_level("ERROR"), pytest.raises(AuditDeliveryError):
        audit.emit(category="system", action="service_start", organization="acme")

    assert "not recorded: the queue is full" in caplog.text


# --------------------------------------------------------------------------- #
# Without the superuser token, and without Redis
# --------------------------------------------------------------------------- #

def test_the_audit_log_needs_no_superuser_token(archive, monkeypatch):
    client = FakeRedis(decode_responses=True)
    monkeypatch.setattr("supertable.redis_connector.create_redis_client", lambda options=None: client)
    # What importing it does without the token.
    monkeypatch.setitem(sys.modules, "supertable.redis_infra", None)

    logger = AuditLogger("acme", AuditConfig(enabled=True, hash_chain=True))
    logger.emit(_event(1))
    logger.stop()

    assert archive.ids() == _in_stream(client) == ["acme-00001"]


def test_events_are_archived_while_redis_is_away_and_reach_it_again(archive, monkeypatch):
    client = FakeRedis(decode_responses=True)
    away = [True]

    def audit_redis():
        if away[0]:
            raise ConnectionError("no answer")
        return client

    monkeypatch.setattr("supertable.audit.writer_redis.audit_redis", audit_redis, raising=False)
    monkeypatch.setitem(sys.modules, "supertable.redis_infra", None)
    monkeypatch.setattr(logger_module, "_REDIS_RETRY_S", 0.0, raising=False)
    monkeypatch.setattr(AuditLogger, "_RETRY_PAUSES_S", (0.0, 0.0))
    earlier_head = RK.audit_chain_head("acme", INSTANCE_ID.lower().replace(".", "-"))
    client.hset(earlier_head, mapping={"head": "a" * 64, "batch_count": "7"})

    logger = AuditLogger("acme", AuditConfig(enabled=True, hash_chain=True))
    logger.emit(_event(1))
    with pytest.raises(AuditDeliveryError, match="Redis"):
        logger.flush(timeout_s=5)
    assert archive.ids() == ["acme-00001"]

    away[0] = False
    logger.emit(_event(2))
    with pytest.raises(AuditDeliveryError):  # for the first event, which Redis never got
        logger.stop()
    assert archive.ids() == ["acme-00001", "acme-00002"]
    assert _in_stream(client) == ["acme-00002"]

    # Its chain is one of its own: the head that could not be read is not
    # written over, and the new one counts from its own start.
    names = {event["instance_id"] for event in archive.events}
    assert len(names) == 1 and names != {INSTANCE_ID}
    assert client.hget(earlier_head, "batch_count") == "7"
    own_head = RK.audit_chain_head("acme", names.pop().lower().replace(".", "-"))
    assert client.hget(own_head, "batch_count") == "2"
    assert client.hget(own_head, "head") == archive.events[-1]["chain_hash"]


def test_a_name_that_is_no_organization_gets_no_archive(archive, monkeypatch):
    monkeypatch.setattr(
        "supertable.audit.writer_redis.audit_redis",
        lambda: (_ for _ in ()).throw(ConnectionError("no answer")), raising=False,
    )
    with pytest.raises(ValueError, match="org"):
        AuditLogger("../other", AuditConfig(enabled=True, hash_chain=False))


# --------------------------------------------------------------------------- #
# The end of the process
# --------------------------------------------------------------------------- #

def _run(tmp_path, script):
    """Run *script* with nothing but the documented switch set, and Redis on a
    port where nobody listens; returns the archived events."""
    import pyarrow.parquet as pq

    env = {
        key: value for key, value in os.environ.items()
        if not key.startswith(("SUPERTABLE_", "STORAGE_"))
    }
    env.update(
        SUPERTABLE_AUDIT_ENABLED="true", STORAGE_TYPE="LOCAL", SUPERTABLE_HOME=str(tmp_path),
        SUPERTABLE_REDIS_HOST="127.0.0.1", SUPERTABLE_REDIS_PORT="1",
        SUPERTABLE_REDIS_SENTINEL="false", SUPERTABLE_REDIS_SSL="false", SUPERTABLE_REDIS_URL="",
        SUPERTABLE_ORGANIZATION="", SUPERTABLE_SUPERUSER_TOKEN="",
        PYTHONPATH=os.pathsep.join(path for path in sys.path if path), PYTHONDONTWRITEBYTECODE="1",
    )
    done = subprocess.run(
        [sys.executable, "-c", textwrap.dedent(script)],
        env=env, cwd=tmp_path, capture_output=True, text=True, timeout=60,
    )
    assert done.returncode == 0, done.stderr
    return [
        row for path in sorted(tmp_path.glob("acme/__audit__/**/*.parquet"))
        for row in pq.read_table(path).to_pylist()
    ]


def test_a_script_that_ends_leaves_its_events_in_the_archive(tmp_path):
    events = _run(tmp_path, """
        from supertable.audit import emit
        for index in range(5):
            emit(category="system", action="service_start", organization="acme",
                 resource_id=str(index))
    """)

    assert sorted(event["resource_id"] for event in events) == list("01234")


@pytest.mark.skipif(not hasattr(os, "fork"), reason="needs os.fork")
def test_a_forked_child_delivers_its_own_events_and_not_its_parents(tmp_path):
    events = _run(tmp_path, """
        import os
        from supertable.audit import emit, shutdown_all
        def send(name):
            emit(category="system", action="service_start", organization="acme", resource_id=name)
        send("parent-before")
        child = os.fork()
        send("child" if child == 0 else "parent-after")
        if child == 0:
            shutdown_all()
            os._exit(0)  # DuckDB, once imported, crashes a forked child that ends normally
        assert os.waitpid(child, 0)[1] == 0
    """)

    assert sorted(event["resource_id"] for event in events) == ["child", "parent-after", "parent-before"]
    writer = {event["resource_id"]: event["instance_id"] for event in events}
    assert writer["child"] != writer["parent-after"] == writer["parent-before"]
