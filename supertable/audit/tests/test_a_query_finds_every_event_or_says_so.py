"""The audit log is read from two places; a query returns what either holds.

Redis keeps the newest events, as many as fit; Parquet keeps all of them. For
the last 24 hours only Redis was asked, so a trimmed stream looked like a quiet
day, and an export for an auditor was cut at its limit without a word.
"""

from __future__ import annotations

import json
import os
import subprocess
import sys
import textwrap
from datetime import datetime, timezone
from types import SimpleNamespace

import pytest
from fakeredis import FakeRedis

from supertable import redis_keys as RK
from supertable.audit import export, reader
from supertable.audit.events import AuditEvent
from supertable.audit.writer_parquet import ParquetAuditWriter
from supertable.storage.local_storage import LocalStorage

NOW = int(datetime(2026, 5, 20, 12, 0, tzinfo=timezone.utc).timestamp() * 1000)
HOUR = 3_600_000
DAY = 24 * HOUR


class Store(LocalStorage):
    """Counts the files that are opened."""

    opened = 0

    def read_bytes(self, path):
        self.opened += 1
        return super().read_bytes(path)


@pytest.fixture
def lake(monkeypatch, tmp_path):
    """``record(at_ms, ...)`` puts an event into both tiers, as delivery does."""
    store = Store(root=str(tmp_path))
    client = FakeRedis(decode_responses=True)
    monkeypatch.setattr("supertable.storage.storage_factory.get_storage", lambda *_args: store)
    monkeypatch.setattr("supertable.audit.writer_redis.audit_redis", lambda: client, raising=False)
    monkeypatch.setitem(sys.modules, "supertable.redis_infra", SimpleNamespace(redis_client=client))
    monkeypatch.setattr(reader.time, "time", lambda: NOW / 1000)

    def record(at_ms, name, written_ms=None, redis=True, **fields):
        written_ms = at_ms if written_ms is None else written_ms
        event = AuditEvent(
            category=fields.pop("category", "system"), action=fields.pop("action", "service_start"),
            organization="acme", resource_id=name, timestamp_ms=at_ms, **fields,
        ).to_dict()

        ParquetAuditWriter().write_batch("acme", [event], partition_ms=written_ms)
        if redis:
            client.xadd(
                RK.audit_stream("acme"), {key: str(value) for key, value in event.items()},
                id=f"{written_ms}-*",
            )

    def trim(keep):
        client.xtrim(RK.audit_stream("acme"), maxlen=keep, approximate=False)

    return SimpleNamespace(record=record, trim=trim, store=store, client=client)


def _names(events):
    return [event["resource_id"] for event in events]


def test_events_the_stream_has_lost_are_found_in_the_archive(lake):
    for index in range(30):
        lake.record(NOW - (30 - index) * 60_000, f"e{index:02d}")
    lake.trim(5)

    events = reader.query_audit_log("acme", start_ms=NOW - HOUR, end_ms=NOW)

    assert _names(events) == [f"e{index:02d}" for index in reversed(range(30))]
    assert events.truncated is False


def test_the_archive_is_not_opened_when_the_stream_reaches_back_far_enough(lake):
    lake.record(NOW - 5 * HOUR, "older")
    for index in range(10):
        lake.record(NOW - (10 - index) * 60_000, f"e{index}")

    events = reader.query_audit_log("acme", start_ms=NOW - HOUR, end_ms=NOW)

    assert len(events) == 10 and not getattr(events, "truncated", False)
    assert lake.store.opened == 0


def test_an_empty_stream_is_not_an_empty_answer(lake):
    lake.record(NOW - HOUR, "only in the archive", redis=False)

    assert _names(reader.query_audit_log("acme", start_ms=NOW - 2 * HOUR)) == ["only in the archive"]


def test_a_query_without_a_start_says_that_it_read_only_the_stream(lake):
    for index in range(5):
        lake.record(NOW - (5 - index) * 60_000, f"e{index}")
    lake.trim(2)

    events = reader.query_audit_log("acme")

    assert _names(events) == ["e4", "e3"]
    assert events.truncated and "older events are in Parquet" in events.reasons[0]


def test_an_end_long_ago_is_answered_from_the_archive(lake):
    lake.record(NOW - 100 * DAY, "long ago")
    lake.record(NOW - HOUR, "today")
    lake.trim(1)

    assert _names(reader.query_audit_log("acme", end_ms=NOW - 90 * DAY)) == ["long ago"]


def test_a_range_of_two_years_is_read_to_its_end(lake):
    lake.record(NOW - 700 * DAY, "first", redis=False)
    lake.record(NOW - 100 * DAY, "last", redis=False)

    events = reader.query_audit_log("acme", start_ms=NOW - 730 * DAY, end_ms=NOW - 99 * DAY)

    assert _names(events) == ["last", "first"]


@pytest.mark.parametrize("source", ["auto", "all", "parquet"])
def test_an_event_that_was_written_after_midnight_belongs_to_its_day(lake, source):
    midnight = NOW - 12 * HOUR - 3 * DAY
    lake.record(midnight - 10, "at the last moment", written_ms=midnight + 15)
    lake.record(midnight + 20, "next day", written_ms=midnight + 30)

    events = reader.query_audit_log(
        "acme", start_ms=midnight - DAY, end_ms=midnight - 1, source=source,
    )

    assert _names(events) == ["at the last moment"]


@pytest.mark.parametrize("source", ["auto", "all", "parquet"])
def test_an_event_that_a_clock_set_back_put_into_the_day_before_belongs_to_its_day(lake, source):
    midnight = NOW - 12 * HOUR - 3 * DAY
    lake.record(midnight - 4 * 60_000, "of the day before", written_ms=midnight - 3 * 60_000, redis=False)
    lake.record(midnight + 2 * 60_000, "just after midnight", written_ms=midnight - 2 * 60_000, redis=False)

    events = reader.query_audit_log("acme", start_ms=midnight, end_ms=midnight + DAY - 1, source=source)

    assert _names(events) == ["just after midnight"]


@pytest.mark.parametrize("source", ["auto", "all", "parquet"])
def test_the_newest_events_are_returned_even_if_they_were_recorded_first(lake, source):
    lake.record(NOW - 60_000, "newest", written_ms=NOW - 59_900)
    lake.record(NOW - 62_000, "late", written_ms=NOW - 58_000)

    events = reader.query_audit_log("acme", start_ms=NOW - HOUR, limit=1, source=source)

    assert _names(events) == ["newest"]
    assert events.truncated and "limit=1" in events.reasons[0]


def _pages(limit, **query):
    end, names = NOW, []
    while True:
        events = reader.query_audit_log("acme", end_ms=end, limit=limit, source="parquet", **query)
        names += _names(events)
        if not events.truncated:
            return names
        end = events[-1]["timestamp_ms"] - 1


@pytest.mark.parametrize("named", ["four minutes back", "audit.parquet", "zzz.parquet"])
@pytest.mark.parametrize("limit", [1, 3])
def test_no_page_leaves_out_an_event_because_of_the_name_of_its_file(lake, named, limit):
    """A page ends where no unread file can hold a newer event, by their names.
    The clock of a host can be set back between an event and its batch, and a
    file can be renamed: the page left the event out, and so did the next one."""
    for minute in range(10):
        at_ms = NOW - HOUR + minute * 60_000
        back = 4 * 60_000 if (minute, named) == (7, "four minutes back") else 0
        lake.record(at_ms, f"e{minute}", written_ms=at_ms - back, redis=False)
    if named.endswith(".parquet"):
        [old] = ParquetAuditWriter().list_partition_files("acme", 2026, 5, 20)[7:8]
        lake.store.write_bytes(f"{old.rpartition('/')[0]}/{named}", lake.store.read_bytes(old))
        lake.store.delete(old)

    assert _pages(limit, start_ms=NOW - HOUR) == [f"e{minute}" for minute in reversed(range(10))]


def test_an_event_that_redis_never_got_is_found_by_the_source_all(lake):
    lake.record(NOW - 3 * HOUR, "before")
    lake.record(NOW - 30 * 60_000, "while redis was away", redis=False)
    lake.record(NOW - 10 * 60_000, "after")

    events = reader.query_audit_log("acme", start_ms=NOW - HOUR, end_ms=NOW, source="all")

    assert _names(events) == ["after", "while redis was away"]
    assert events.truncated is False


# --------------------------------------------------------------------------- #
# Exports
# --------------------------------------------------------------------------- #

def _lines(exported):
    return {json.loads(line)["resource_id"] for line in exported.decode().splitlines()}


def test_an_export_holds_what_the_stream_has_lost(lake):
    for index in range(12):
        lake.record(NOW - (12 - index) * 60_000, f"e{index}", category="config_change", action="x")
    lake.trim(3)

    dora = export.export_dora_incident_report("acme", "INC-1", NOW - HOUR, NOW)
    soc2 = export.export_soc2_evidence("acme", "CC8.1", NOW - HOUR, NOW)

    assert _lines(dora) == _lines(soc2) == {f"e{index}" for index in range(12)}


def _twelve(lake):
    for index in range(12):
        lake.record(NOW - (12 - index) * 60_000, f"e{index}", category="config_change", action="x")


@pytest.mark.parametrize("make", [
    lambda **limit: export.export_dora_incident_report("acme", "INC-1", NOW - HOUR, NOW, **limit),
    lambda **limit: export.export_soc2_evidence("acme", "CC8.1", NOW - HOUR, NOW, **limit),
])
def test_an_export_that_would_be_cut_is_refused(lake, make, caplog, monkeypatch):
    import supertable.config.settings as config

    _twelve(lake)
    assert len(_lines(make(limit=12))) == 12
    with pytest.raises(export.AuditExportIncomplete, match="more than 11 events"):
        make(limit=11)

    # The way it was before, for whoever asks for it; the log says it.
    monkeypatch.setattr(
        config, "settings",
        SimpleNamespace(**{**vars(config.settings), "SUPERTABLE_AUDIT_EXPORT_ALLOW_INCOMPLETE": True}),
    )
    with caplog.at_level("ERROR"):
        assert len(_lines(make(limit=11))) == 11
    assert "incomplete" in caplog.text


@pytest.mark.skipif(not os.path.isdir("/proc/self/task"), reason="counts the threads in /proc")
def test_reading_the_archive_leaves_no_thread_behind(tmp_path):
    """The threads of ``pyarrow.parquet.read_table`` aborted one in five
    scripts at their end, after the export was written: exit code 134."""
    ParquetAuditWriter(LocalStorage(root=str(tmp_path))).write_batch(
        "acme", [{"event_id": "1", "timestamp_ms": NOW}], partition_ms=NOW,
    )
    script = """
        import os, sys
        from supertable.audit.writer_parquet import ParquetAuditWriter
        from supertable.storage.local_storage import LocalStorage
        writer = ParquetAuditWriter(LocalStorage(root=sys.argv[1]))
        before = len(os.listdir("/proc/self/task"))
        assert len(writer.read_batch_events("acme", 2026, 5, 20)) == 1
        print("started:", len(os.listdir("/proc/self/task")) - before)
    """
    done = subprocess.run(
        [sys.executable, "-c", textwrap.dedent(script), str(tmp_path)],
        env={**os.environ, "PYTHONPATH": os.pathsep.join(path for path in sys.path if path)},
        cwd=tmp_path, capture_output=True, text=True, timeout=60,
    )
    assert "started: 0" in done.stdout, done.stdout + done.stderr
