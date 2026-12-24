"""An audit event that ``emit`` accepted reaches the archive: when the logger
is stopped, when the process ends, and when Redis is not there.

``flush`` compared a deadline of one clock with the time of another, so nothing
was ever drained and ``stop`` left the queue behind. And without the superuser
token, or with Redis away, no logger was made at all.
"""

from __future__ import annotations

import json
import os
import subprocess
import sys
import textwrap
import threading
import time
from datetime import datetime, timezone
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
from supertable.audit.writer_parquet import ParquetAuditWriter
from supertable.storage.local_storage import LocalStorage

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


# --------------------------------------------------------------------------- #
# One event that cannot be stored, among others of its batch
# --------------------------------------------------------------------------- #

@pytest.mark.parametrize("time_of_it", [
    "2026-12-24T10:00:00Z", float("nan"), float("inf"), 2**63, datetime(2026, 12, 24),
])
def test_an_event_whose_time_is_no_number_is_refused_alone(archive, redis_client, time_of_it):
    """The batch is hashed and stored as one, so the others were lost with it."""
    logger = AuditLogger("acme", AuditConfig(enabled=True, hash_chain=True))
    archive.gate.clear()
    logger.emit(_event(0))
    assert archive.writing.wait(5)  # The worker is busy: the next ones are one batch.
    logger.emit(_event(1))

    with pytest.raises(AuditDeliveryError, match="cannot be stored.*odd of acme was not accepted"):
        logger.emit(AuditEvent(event_id="odd", timestamp_ms=time_of_it, organization="acme"))

    logger.emit(_event(2))
    archive.gate.set()
    with pytest.raises(AuditDeliveryError, match="cannot be stored"):
        logger.stop()
    assert _in_stream(redis_client) == archive.ids() == ["acme-00000", "acme-00001", "acme-00002"]
    assert logger.stats["total_dropped"] == 1


@pytest.mark.parametrize("reason", ["\ud800 caf\u00e9", ValueError("\ud800 caf\u00e9")])
def test_half_a_character_is_stored_as_its_escape(redis_client, switched_on, monkeypatch, tmp_path, reason):
    """JSON may hold one, and the text of an error may repeat it. No sink takes
    it, and the whole batch was lost, in both."""
    store = LocalStorage(root=str(tmp_path))
    monkeypatch.setattr("supertable.storage.storage_factory.get_storage", lambda *_args: store)

    for index in range(3):
        audit.emit(category="system", action="service_start", organization="acme", resource_id=str(index))
    audit.emit(
        category="system", action="service_start", organization="acme", resource_id="odd",
        reason=reason, detail={"sent": "\ud800"},
    )
    assert audit.shutdown_all() == {}

    today = datetime.now(timezone.utc)
    batches = ParquetAuditWriter(store).read_batch_events("acme", today.year, today.month, today.day)
    archived = {event["resource_id"]: event for batch in batches for event in batch["events"]}
    streamed = {fields["resource_id"]: fields for _id, fields in redis_client.xrange(RK.audit_stream("acme"))}
    assert sorted(archived) == sorted(streamed) == ["0", "1", "2", "odd"]
    for event in (archived["odd"], streamed["odd"]):
        assert event["reason"] == "\\ud800 caf\u00e9" and json.loads(event["detail"]) == {"sent": "\ud800"}
    assert _breaks_of_the_chains([batch["events"] for batch in batches]) == []


class _TwoParts(Exception):
    """Cannot be copied: its arguments are not the ones it was made with."""

    def __init__(self, code, text):
        super().__init__(f"{code}: {text}")


LOCK = threading.Lock()  # cannot be copied either


@pytest.mark.parametrize("odd, stored", [
    ({"reason": _TwoParts(5, "broken")}, {"reason": "5: broken"}),
    ({"detail": ["a", LOCK]}, {"detail": f"['a', {LOCK}]"}),
    ({"event_id": ""}, {}), ({"event_id": None}, {}),
    ({"timestamp_ms": 1_700_000_000_000.7}, {"timestamp_ms": 1_700_000_000_000}),
])
def test_an_event_with_an_odd_value_is_stored_and_takes_no_other_with_it(archive, redis_client, odd, stored):
    """The batch is copied, and Redis takes no event without an ID."""
    logger = AuditLogger("acme", AuditConfig(enabled=True, hash_chain=True))
    archive.gate.clear()
    logger.emit(_event(0))
    assert archive.writing.wait(5)  # The worker is busy: the next ones are one batch.
    logger.emit(_event(1))
    logger.emit(AuditEvent(**{"event_id": "odd", "organization": "acme", "server": "odd", **odd}))
    logger.emit(_event(2))
    archive.gate.set()
    logger.stop()

    streamed = [fields for _id, fields in redis_client.xrange(RK.audit_stream("acme"))]
    archived = [event for batch in archive.batches for event in batch]
    assert len(streamed) == len(archived) == 4
    for event in streamed + archived:
        if event["server"] == "odd":
            assert event["event_id"] and {name: str(event[name]) for name in stored} == {
                name: str(value) for name, value in stored.items()}


def test_an_ordinary_event_is_handed_on_as_it_is():
    event = AuditEvent(resource_id="caf\u00e9", reason=None)
    assert logger_module._storable(event) is event


# --------------------------------------------------------------------------- #
# What flush() and stop() report
# --------------------------------------------------------------------------- #

def _logger_without(sink, monkeypatch):
    """A logger whose Redis or archive refuses while ``failing[0]`` is true."""
    monkeypatch.setattr(AuditLogger, "_RETRY_PAUSES_S", (0.0, 0.0))
    logger = AuditLogger("acme", AuditConfig(enabled=True, hash_chain=False))
    failing = [False]
    write = sink.write_batch

    def write_batch(*args, **kwargs):
        if failing[0]:
            raise OSError(failing[0])
        return write(*args, **kwargs)

    monkeypatch.setattr(sink, "write_batch", write_batch)
    return logger, failing


def test_flush_reports_a_failure_once_and_stop_reports_all(archive, redis_client, monkeypatch):
    """Every flush after the first failure raised, also when all was delivered."""
    logger, failing = _logger_without(archive, monkeypatch)
    failing[0] = "first outage"
    logger.emit(_event(1))
    with pytest.raises(AuditDeliveryError, match="first outage"):
        logger.flush(timeout_s=5)

    failing[0] = False
    logger.emit(_event(2))
    logger.flush(timeout_s=5)

    failing[0] = "second outage"
    logger.emit(_event(3))
    with pytest.raises(AuditDeliveryError, match="second outage") as failure:
        logger.flush(timeout_s=5)
    assert "first outage" not in str(failure.value)

    for _ in range(2):
        with pytest.raises(AuditDeliveryError, match="first outage.*second outage"):
            logger.stop()
    assert archive.ids() == ["acme-00002"]


def test_flush_reports_new_failures_after_more_than_it_keeps(archive, redis_client, monkeypatch):
    """The list of failures is cut at 16 entries."""
    logger, failing = _logger_without(archive, monkeypatch)
    for index in range(20):
        failing[0] = f"outage {index}."
        with pytest.raises(AuditDeliveryError):
            logger._write_batch([_event(index)])  # without the pauses of the worker
        with pytest.raises(AuditDeliveryError, match=f"failed: Parquet: OSError: outage {index}[.]$"):
            logger.flush(timeout_s=5)
    logger.flush(timeout_s=5)

    with pytest.raises(AuditDeliveryError) as failure:
        logger.stop()
    assert str(failure.value).count("outage") == 16


def test_two_threads_that_wait_for_a_batch_both_hear_that_it_failed(archive, redis_client, monkeypatch):
    logger, failing = _logger_without(archive, monkeypatch)
    failing[0] = "outage"
    heard, hold = [], threading.Event()
    real = logger._deliver_batch
    monkeypatch.setattr(logger, "_deliver_batch", lambda events: (hold.wait(10), real(events)))
    logger.emit(_event(1))

    def flush():
        try:
            logger.flush(timeout_s=5)
        except AuditDeliveryError as error:
            heard.append(str(error))

    threads = [threading.Thread(target=flush) for _ in range(2)]
    for thread in threads:
        thread.start()
    until = time.monotonic() + 10
    while len(logger._completion._waiters) < 2 and time.monotonic() < until:
        time.sleep(0.005)
    hold.set()
    for thread in threads:
        thread.join(10)

    assert len(heard) == 2 and all("outage" in text for text in heard)
    with pytest.raises(AuditDeliveryError):
        logger.stop()


def test_shutdown_names_a_failure_that_a_flush_has_reported(archive, redis_client, switched_on, monkeypatch):
    logger, failing = _logger_without(archive, monkeypatch)
    logger_module._LOGGERS["acme"] = logger
    failing[0] = "outage"
    logger.emit(_event(1))
    with pytest.raises(AuditDeliveryError):
        logger.flush(timeout_s=5)

    assert "outage" in audit.shutdown_all()["acme"]


# --------------------------------------------------------------------------- #
# The alert webhook
# --------------------------------------------------------------------------- #

@pytest.mark.parametrize("answer", [503, OSError("no route to https://hooks.example.com/T0/token-of-it")])
def test_a_failed_alert_does_not_write_the_webhooks_path_into_the_log(
    archive, redis_client, monkeypatch, caplog, answer,
):
    httpx = pytest.importorskip("httpx")

    class Client:
        def __init__(self, **_options):
            pass

        def __enter__(self):
            return self

        def __exit__(self, *_error):
            return False

        def post(self, _url, **_request):
            if isinstance(answer, Exception):
                raise answer
            return SimpleNamespace(status_code=answer)

    monkeypatch.setattr(httpx, "Client", Client)
    monkeypatch.setattr(logger_module, "_WEBHOOK_EXECUTOR", SimpleNamespace(submit=lambda send: send()))
    url = "https://hooks.example.com/T0/token-of-it"
    logger = AuditLogger("acme", AuditConfig(enabled=True, alert_webhook=url))
    with caplog.at_level("WARNING"):
        logger.emit(AuditEvent(event_id="1", severity="critical", organization="acme"))
        logger.stop()

    assert "[audit-webhook] POST https://hooks.example.com " in caplog.text
    assert "token-of-it" not in caplog.text + repr(logger._config)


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
