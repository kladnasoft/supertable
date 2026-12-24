"""An event that is in both tiers is what the archive says it is.

Of such an event the copy in Redis was returned and exported. No proof covers
that one, and whoever reaches Redis can change it.
"""

from __future__ import annotations

import csv
import io
import json
import time
from types import SimpleNamespace

import pytest
from fakeredis import FakeRedis

from supertable import redis_keys as RK
from supertable.audit import export, reader
from supertable.audit.events import AuditEvent, Severity
from supertable.audit.writer_parquet import ParquetAuditWriter
from supertable.audit.writer_redis import RedisAuditWriter
from supertable.storage.local_storage import LocalStorage

HOUR = 3_600_000
DAY = 24 * HOUR
FIELDS = list(AuditEvent.__dataclass_fields__)


class Store(LocalStorage):
    opened = 0

    def read_bytes(self, path):
        self.opened += 1
        return super().read_bytes(path)


@pytest.fixture
def lake(monkeypatch, tmp_path):
    store = Store(root=str(tmp_path))
    client = FakeRedis(decode_responses=True)
    monkeypatch.setattr("supertable.storage.storage_factory.get_storage", lambda *_args: store)
    monkeypatch.setattr("supertable.audit.writer_redis.audit_redis", lambda: client)
    now = int(time.time() * 1000)

    def record(at_ms, detail, archive=True, redis=True, stream_id="*", **fields):
        """An event as delivery leaves it in both tiers."""
        event = AuditEvent(**{
            "event_id": f"{at_ms:012x}-0001-{detail.encode().hex()[:8]:0<8}", "timestamp_ms": at_ms,
            "organization": "acme", "category": "data_access", "action": "query_execute",
            "actor_username": "alice", "detail": detail, **fields,
        }).to_dict()
        if archive:
            ParquetAuditWriter().write_batch("acme", [event], partition_ms=at_ms)
        if redis:
            forge(event, stream_id)
        return event

    def forge(event, stream_id="*", **changes):
        """Anybody with access to Redis can do this."""
        client.xadd(
            RK.audit_stream("acme"), {key: str(value) for key, value in {**event, **changes}.items()},
            id=stream_id,
        )

    return SimpleNamespace(store=store, client=client, now=now, record=record, forge=forge)


def _seen(events):
    return [(event["actor_username"], event["detail"]) for event in events]


@pytest.mark.parametrize("source", ["all", "auto"])
def test_the_archived_copy_is_returned(lake, source):
    event = lake.record(lake.now - 3 * DAY, "SELECT 1")
    lake.forge(event, actor_username="mallory", detail="FORGED")

    events = reader.query_audit_log("acme", start_ms=lake.now - 4 * DAY, source=source)

    assert _seen(events) == [("alice", "SELECT 1")]


@pytest.mark.parametrize("make", [
    lambda start, end: export.export_dora_incident_report("acme", "INC-1", start, end),
    lambda start, end: export.export_soc2_evidence("acme", "CC7.3", start, end),
])
def test_an_export_holds_the_archived_copy_and_what_one_tier_alone_has(lake, make):
    event = lake.record(lake.now - 3 * HOUR, "SELECT 1")
    lake.forge(event, actor_username="mallory", detail="FORGED")
    lake.record(lake.now - 2 * HOUR, "redis only", archive=False)
    lake.record(lake.now - 1 * HOUR, "archive only", redis=False)

    rows = [json.loads(line) for line in make(lake.now - 4 * HOUR, lake.now).splitlines()]

    assert _seen(rows) == [("alice", "archive only"), ("alice", "redis only"), ("alice", "SELECT 1")]


@pytest.mark.parametrize("name,true,forged", [
    ("category", "data_access", "system"), ("action", "query_execute", "service_start"),
    ("actor_id", "alice", "bob"), ("resource_type", "table", "service"),
    ("resource_id", "salaries", "holidays"), ("outcome", "denied", "success"),
    ("severity", "critical", "info"), ("correlation_id", "c-1", "c-2"),
])
def test_a_filter_judges_the_archived_copy(lake, name, true, forged):
    event = lake.record(lake.now - HOUR, "SELECT 1", redis=False, **{name: true})
    lake.forge(event, **{name: forged})

    def ask(value):
        return _seen(reader.query_audit_log("acme", start_ms=lake.now - DAY, source="all", **{name: value}))

    assert ask(forged) == []
    assert ask(true) == [("alice", "SELECT 1")]


@pytest.mark.parametrize("limit", [500, 2])
def test_an_event_whose_time_was_changed_is_judged_by_the_archived_one(lake, limit):
    old = lake.record(lake.now - 40 * DAY, "long ago", redis=False)
    today = lake.record(lake.now - 20 * HOUR, "today", redis=False)
    for minutes in (30, 20, 10):
        lake.record(lake.now - minutes * 60_000, f"{minutes}")
    lake.forge(old, timestamp_ms=lake.now - 60_000)
    lake.forge(today, timestamp_ms=lake.now - 60_000)

    events = reader.query_audit_log("acme", start_ms=lake.now - DAY, source="all", limit=limit)

    assert [event["detail"] for event in events] == ["10", "20", "30", "today"][:limit]
    # Moved out of the range or into it, the event is where the archive has it.
    lake.forge(today, timestamp_ms=lake.now - 40 * DAY)
    events = reader.query_audit_log(
        "acme", start_ms=lake.now - 41 * DAY, end_ms=lake.now - 39 * DAY, source="all")
    assert [event["detail"] for event in events] == ["long ago"]


def test_no_file_is_read_for_events_that_nobody_changed(lake):
    lake.record(lake.now - 2 * DAY, "before the range")
    for minutes in (30, 20, 10):
        lake.record(lake.now - minutes * 60_000, f"{minutes}", archive=minutes != 20)

    events = reader.query_audit_log("acme", start_ms=lake.now - HOUR, source="all")

    assert [event["detail"] for event in events] == ["10", "20", "30"]
    assert lake.store.opened == 2


@pytest.mark.parametrize("event_id", ["", "e000001", "ffffffffffff-0001-0badcafe", "000000000000-0001-0badcafe"])
def test_an_invented_event_is_returned_as_one_that_only_redis_has(lake, event_id):
    lake.record(lake.now - HOUR, "invented", archive=False, event_id=event_id)

    event, = reader.query_audit_log("acme", start_ms=lake.now - DAY, source="all")

    assert event["detail"] == "invented" and event["_stream_id"]


@pytest.mark.parametrize("source", ["all", "auto"])
def test_events_of_both_tiers_have_the_types_of_the_archive(lake, source):
    lake.record(lake.now - 3 * DAY, "archive only", redis=False)
    lake.record(lake.now - HOUR, "redis only", archive=False)
    lake.client.xadd(RK.audit_stream("acme"), {"detail": "no time", "timestamp_ms": "yesterday"})

    events = reader.query_audit_log("acme", start_ms=lake.now - 4 * DAY, source=source)

    assert [event["detail"] for event in events] == ["redis only", "archive only", "no time"]
    for event in events:
        assert list(event)[:len(FIELDS)] == FIELDS
        assert [name for name in FIELDS if not isinstance(event[name], str)] == ["timestamp_ms"]
        assert type(event["timestamp_ms"]) is int


def test_auto_answers_with_the_same_types_from_redis_alone(lake):
    lake.record(lake.now - 5 * HOUR, "older", stream_id=f"{lake.now - 5 * HOUR}-0")
    lake.record(lake.now - 60_000, "newest")

    for query in ({"start_ms": lake.now - HOUR}, {}, {"start_ms": lake.now - HOUR, "limit": 1}):
        assert type(reader.query_audit_log("acme", **query)[0]["timestamp_ms"]) is int
    assert lake.store.opened == 0


def test_redis_alone_answers_as_the_stream_has_it(lake):
    lake.record(lake.now - HOUR, "text")

    event, = reader.query_audit_log("acme", start_ms=lake.now - 2 * HOUR, source="redis")

    assert event["timestamp_ms"] == str(lake.now - HOUR) and event["_stream_id"]


@pytest.mark.parametrize("source", ["redis", "parquet", "all"])
def test_the_limit_cuts_events_of_one_millisecond_at_the_same_place_in_every_tier(lake, source):
    """A caller that goes on from the time and ID of the last event it has seen
    finds the rest."""
    at_ms = lake.now - HOUR
    events = [
        AuditEvent(event_id=f"{at_ms:012x}-{number:04x}-0badcafe", timestamp_ms=at_ms).to_dict()
        for number in range(5)
    ]
    ParquetAuditWriter().write_batch("acme", events, partition_ms=at_ms)
    for event in events:
        lake.forge(event)

    found = reader.query_audit_log("acme", start_ms=at_ms - 1, limit=2, source=source)

    assert [event["event_id"] for event in found] == [events[4]["event_id"], events[3]["event_id"]]


def test_an_enum_is_archived_by_its_value_as_redis_has_it(lake):
    """Else a filter would find such an event in Redis and not in the archive."""
    event = AuditEvent(organization="acme", severity=Severity.CRITICAL, detail="direct")
    ParquetAuditWriter().write_batch("acme", [event.to_dict()])
    RedisAuditWriter(lake.client, "acme", "host-1").write_batch([event.to_dict()])

    found = reader.query_audit_log("acme", start_ms=lake.now - HOUR, severity="critical", source="all")

    assert [(row["detail"], row["outcome"]) for row in found] == [("direct", "success")]


def test_a_csv_export_of_mixed_events_has_every_column(lake):
    lake.record(lake.now - 2 * HOUR, "archive only", redis=False)
    lake.record(lake.now - HOUR, "redis only", archive=False)

    made = export.export_dora_incident_report("acme", "INC-1", lake.now - DAY, lake.now, "csv")

    rows = list(csv.DictReader(io.StringIO(made.decode())))
    assert list(rows[0]) == [*FIELDS, "_stream_id"]
    assert [row["detail"] for row in rows] == ["redis only", "archive only"]
    assert rows[0]["_stream_id"] and not rows[1]["_stream_id"]
