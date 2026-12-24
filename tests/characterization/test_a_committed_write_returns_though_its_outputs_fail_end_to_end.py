"""
A write whose rows are committed returns, whatever becomes of its outputs.

The schema record and the mirrors follow the commit.  A failure of theirs,
and a failure to clear the record of an earlier one, was raised out of
``write`` and ``compact`` (R-36): the audit event, the metric and the quality
trigger of a write that was in were skipped, and a caller that catches an
error and appends again stored its rows twice.  One failed look for a file
that is nearly never there was enough, in a lake with no mirror.

The write goes on to its end and returns now, and the failure is in
``last_output_status``, the metric and the log.
``SUPERTABLE_RAISE_ON_OUTPUT_FAILURE`` raises it, last of all.
"""
from __future__ import annotations

import dataclasses
import json
import uuid

import polars as pl
import pytest

import supertable.data_writer as data_writer
from supertable import redis_keys as RK
from supertable.data_reader import DataReader, engine
from supertable.data_writer import DataWriter
from supertable.errors import CommitOutcome, SecondaryOutputError
from supertable.mirroring.mirror_formats import MirrorFormats
from supertable.super_table import SuperTable

ORG = "kladna-soft"
ROLE = "superadmin"
T = "facts"


class Lake:
    def __init__(self, monkeypatch):
        import supertable.quality.scheduler as scheduler

        self.sup = f"outputs_{uuid.uuid4().hex[:10]}"
        self.super_table = SuperTable(self.sup, ORG)
        self.writer = DataWriter(super_name=self.sup, organization=ORG)
        self.storage = self.writer.super_table.storage
        self.told = []                       # who was told of the write, in order
        self.metrics = []
        lake = self

        class Monitor:
            def __init__(self, **options):
                pass

            def __enter__(self):
                return self

            def __exit__(self, *raised):
                return False

            def log_metric(self, metric):
                lake.told.append("metric")
                lake.metrics.append(json.loads(json.dumps(metric, default=str)))
        monkeypatch.setattr(data_writer, "MonitoringWriter", Monitor)
        monkeypatch.setattr(data_writer, "_audit_emit", lambda **event: self.told.append("audit"))
        monkeypatch.setattr(scheduler, "notify_ingest", lambda *args, **options: self.told.append("quality"))

    def append(self, *keys):
        del self.told[:], self.metrics[:]
        return self.writer.write(role_name=ROLE, simple_name=T, data=pl.DataFrame({"k": list(keys)}),
                                 overwrite_columns=[])

    def compact(self):
        del self.told[:], self.metrics[:]
        return self.writer.compact(role_name=ROLE, simple_name=T)

    def keys(self) -> list:
        frame, status, message = DataReader(self.sup, ORG, f"SELECT k FROM {T}").execute(
            role_name=ROLE, engine=engine.DUCKDB)
        assert str(status).endswith("OK"), message
        return sorted(frame["k"].to_list())

    def status(self) -> tuple:
        status = self.writer.last_output_status
        return status["native"], status["secondary"]

    def on_record(self) -> tuple:
        """Whether a failure is on record in the storage, and in Redis."""
        return (self.storage.exists(self.writer._output_repair_path(T)),
                bool(self.writer.catalog.r.exists(RK.meta_output_repair_current(ORG, self.sup, T))))


@pytest.fixture
def lake(monkeypatch):
    lake = Lake(monkeypatch)
    lake.append(1)
    lake.append(2)
    assert lake.status() == ("published", "ok") and lake.on_record() == (False, False)
    return lake


def _mirrors_fail(lake, broken) -> None:
    def fail(**options):
        raise OSError("the mirror's storage does not answer")
    broken.setattr(MirrorFormats, "mirror_if_enabled", staticmethod(fail))


def _nothing_about_a_failure_can_be_read_or_removed(lake, broken) -> None:
    path, real = lake.writer._output_repair_path(T), lake.storage.exists

    def exists(asked):
        if asked == path:
            raise ConnectionError("HEAD timed out")
        return real(asked)
    broken.setattr(lake.storage, "exists", exists)

    def delete(*keys):
        raise ConnectionError("Redis closed the connection")
    broken.setattr(lake.writer.catalog.r, "delete", delete, raising=False)


def _the_lock_is_lost_and_not_had_again(lake, broken) -> None:
    publish = DataWriter._publish_snapshot

    def published(self, *args, **options):
        publish(self, *args, **options)
        return self.PUBLISHED_WITHOUT_THE_LOCK
    broken.setattr(DataWriter, "_publish_snapshot", published)

    def recover(self, *args, **options):
        raise TimeoutError("no lock in ten seconds")
    broken.setattr(DataWriter, "_recover_snapshot_outputs", recover)


FAILURES = {"a mirror": (_mirrors_fail, "failed"),
            "the clearing of a record": (_nothing_about_a_failure_can_be_read_or_removed, "ok"),
            "the recovery": (_the_lock_is_lost_and_not_had_again, "failed")}


@pytest.mark.parametrize("operation", ["write", "compact"])
@pytest.mark.parametrize("what", list(FAILURES))
def test_the_operation_returns_and_everybody_is_told(lake, monkeypatch, what, operation):
    fail, secondary = FAILURES[what]
    told_before = None
    if operation == "compact":
        lake.append(3)
        lake.compact()
        told_before = list(lake.told)
        lake.append(4), lake.append(5)
    with monkeypatch.context() as broken:
        fail(lake, broken)
        result = lake.append(9) if operation == "write" else lake.compact()

    assert lake.status() == ("published", secondary)
    if operation == "write":
        assert result[2] == 1 and lake.keys() == [1, 2, 9]
        assert sorted(lake.told) == ["audit", "metric", "quality"]
    else:
        assert result["files_after"] < result["files_before"] and lake.keys() == [1, 2, 3, 4, 5]
        assert lake.told == told_before and "metric" in lake.told, "as after a compaction whose outputs are in"
        assert result["output_status"]["secondary"] == secondary
    assert lake.metrics[-1]["output_status"]["secondary"] == secondary
    assert lake.on_record() == ((True, True) if secondary == "failed" else (False, False))
    if secondary == "failed":
        assert lake.writer.last_output_status["errors"][0]["error_type"] in ("OSError", "TimeoutError")

    # The next write is told of it with the schema's round trip.
    lake.append(20)
    assert lake.status() == ("published", "ok") and lake.on_record() == (False, False)


def test_a_failure_that_cannot_be_cleared_stays_on_record_for_the_write_after(lake, monkeypatch):
    with monkeypatch.context() as broken:
        _mirrors_fail(lake, broken)
        lake.append(3)
    with monkeypatch.context() as broken:
        _nothing_about_a_failure_can_be_read_or_removed(lake, broken)
        lake.append(4)
    assert lake.status() == ("published", "ok") and lake.writer.last_output_status["repair_recorded"] is True
    assert lake.on_record() == (True, True)

    lake.append(5)
    assert lake.on_record() == (False, False) and lake.keys() == [1, 2, 3, 4, 5]


def test_a_failure_redis_was_not_told_of_is_cleared_from_the_storage(lake, monkeypatch):
    with monkeypatch.context() as broken:
        _mirrors_fail(lake, broken)
        real = lake.writer.catalog.r.set

        def refused(key, *args, **options):
            if key == RK.meta_output_repair_current(ORG, lake.sup, T):
                raise ConnectionError("Redis closed the connection")
            return real(key, *args, **options)
        broken.setattr(lake.writer.catalog.r, "set", refused, raising=False)
        lake.append(3)
    assert lake.on_record() == (True, False)

    lake.append(4)
    assert lake.on_record() == (False, False)


def test_an_ordinary_write_asks_nothing_about_a_failure(lake, monkeypatch):
    """It took a request to the storage and a trip to Redis, under the table lock."""
    path, asked, real = lake.writer._output_repair_path(T), [], lake.storage.exists
    monkeypatch.setattr(lake.storage, "exists", lambda name: asked.append(name) or real(name))
    deleted, delete = [], lake.writer.catalog.r.delete
    monkeypatch.setattr(lake.writer.catalog.r, "delete", lambda *keys: deleted.extend(keys) or delete(*keys),
                        raising=False)

    lake.append(3)

    assert path not in asked and RK.meta_output_repair_current(ORG, lake.sup, T) not in deleted


def test_the_failure_is_raised_last_where_the_operator_asks_for_it(lake, monkeypatch):
    monkeypatch.setattr(data_writer, "settings", dataclasses.replace(
        data_writer.settings, SUPERTABLE_RAISE_ON_OUTPUT_FAILURE=True))
    with monkeypatch.context() as broken:
        _mirrors_fail(lake, broken)
        with pytest.raises(SecondaryOutputError, match="do not append again") as raised:
            lake.append(3)
        assert raised.value.supertable_commit is CommitOutcome.PUBLISHED
        assert sorted(lake.told) == ["audit", "metric", "quality"]
        with pytest.raises(SecondaryOutputError):
            lake.compact()
        assert "metric" in lake.told

    assert lake.keys() == [1, 2, 3] and lake.append(4)[2] == 1


def test_an_interruption_is_still_an_interruption(lake, monkeypatch):
    def interrupted(**options):
        raise KeyboardInterrupt()
    monkeypatch.setattr(MirrorFormats, "mirror_if_enabled", staticmethod(interrupted))
    with pytest.raises(KeyboardInterrupt):
        lake.append(3)


@pytest.mark.parametrize("operation", ["write", "compact"])
def test_a_panic_of_the_frame_library_in_a_mirror_is_a_failure_as_any_other(lake, monkeypatch, operation):
    """polars reports a failure inside its native code with an exception that
    is no ``Exception``.  The mirror after the one that met it is written."""
    import supertable.mirroring.mirror_formats as mirror_formats

    MirrorFormats.set_with_lock(lake.super_table, ["DELTA", "PARQUET"])
    written, real = [], mirror_formats.write_parquet_table

    def panics(*args):
        raise pl.exceptions.PanicException("not implemented for this type")
    monkeypatch.setattr(mirror_formats, "write_delta_table", panics)
    monkeypatch.setattr(mirror_formats, "write_parquet_table", lambda *args: written.append(1) or real(*args))

    lake.append(3) if operation == "write" else lake.compact()

    assert lake.status() == ("published", "failed") and "metric" in lake.told and written == [1]
    assert lake.keys() == ([1, 2, 3] if operation == "write" else [1, 2])
