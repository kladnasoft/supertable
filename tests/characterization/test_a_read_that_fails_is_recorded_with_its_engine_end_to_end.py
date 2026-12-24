"""
A read that fails is recorded with the engine it failed on.

The engine was noted when it had answered, so every failed read stood in
monitoring as ``unknown``: which engine fails could not be seen.
"""
from __future__ import annotations

import gc
import threading
import time

import pyarrow as pa
import pytest

from supertable import plan_extender
from supertable.data_reader import DataReader, Status, engine
from supertable.data_writer import DataWriter
from supertable.engine import duckdb as engine_duckdb
from supertable.engine import executor as executor_module
from supertable.super_table import SuperTable

ORG = "kladna-soft"
SUPER = "failures"
ROLE = "superadmin"
FAILS = "SELECT CAST(name AS INTEGER) FROM t"


@pytest.fixture
def recorded(hermetic_fakeredis, monkeypatch):
    rows = []

    class Monitor:
        def __init__(self, **_kwargs):
            pass

        def __enter__(self):
            return self

        def __exit__(self, *_args):
            return False

        def log_metric(self, row):
            rows.append(row)

    SuperTable(SUPER, ORG)
    DataWriter(super_name=SUPER, organization=ORG).write(
        role_name=ROLE, simple_name="t", overwrite_columns=[], data=pa.table({"id": [1, 2], "name": ["a", "b"]}))
    monkeypatch.setattr(plan_extender, "MonitoringWriter", Monitor)
    return rows


class Spark:
    def thrift_available(self, _size):
        return True

    def execute(self, **_kwargs):
        raise RuntimeError("Spark is down")


def _fails(sql, asked, how):
    reader = DataReader(super_name=SUPER, organization=ORG, query=sql)
    if how == "execute":
        assert reader.execute(role_name=ROLE, engine=asked)[1] is Status.ERROR
    else:
        with pytest.raises(RuntimeError):
            reader.stream(role_name=ROLE, engine=asked)
    return [entry["ENGINE"] for entry in reader.plan_stats.stats if "ENGINE" in entry]


@pytest.mark.parametrize("how", ["execute", "stream"])
@pytest.mark.parametrize("sql, asked, auto_picks, failed_on", [
    (FAILS, engine.DUCKDB, None, "duckdb"),
    (FAILS, engine.AUTO, None, "duckdb"),
    ("SELECT id FROM t", engine.SPARK_SQL, None, "spark_sql"),
    (FAILS, engine.AUTO, engine.SPARK_SQL, "duckdb"),
])
def test_a_failed_read_names_the_engine_it_failed_on(recorded, monkeypatch, how, sql, asked, auto_picks, failed_on):
    monkeypatch.setattr(executor_module.Executor, "_get_spark", lambda self: Spark())
    if auto_picks:
        monkeypatch.setattr(executor_module.Executor, "_auto_pick", lambda self, *_args: auto_picks)
    assert _fails(sql, asked, how) == [failed_on]
    assert [(row["status"], row["engine"]) for row in recorded] == [("error", failed_on)]


def test_a_stream_that_breaks_off_is_recorded_as_failed(recorded, monkeypatch):
    """It was recorded as ``ok`` with the rows it had handed on until then."""
    # With several threads DuckDB says now and then that it was interrupted,
    # and not what stopped it (three times in 300 reads).
    monkeypatch.setenv("SUPERTABLE_DUCKDB_THREADS", "1")
    rows = 600_000  # so many that the first are handed on before the last is reached
    names = ["1"] * (rows - 1) + ["no number"]
    DataWriter(super_name=SUPER, organization=ORG).write(
        role_name=ROLE, simple_name="long", overwrite_columns=[], data=pa.table({"name": names}))
    recorded.clear()

    def read(sql):
        with DataReader(super_name=SUPER, organization=ORG, query=sql).stream(
                role_name=ROLE, engine=engine.DUCKDB, batch_rows=10_000) as handle:
            return sum(batch.num_rows for batch in handle.batches())

    with pytest.raises(Exception, match="no number"):
        read("SELECT CAST(name AS INTEGER) AS n FROM long")
    assert read("SELECT name FROM long") == rows
    broken, whole = recorded
    assert (broken["status"], broken["engine"]) == ("error", "duckdb") and "Conversion" in broken["message"]
    assert 0 < broken["result_rows"] < rows
    assert (whole["status"], whole["message"], whole["result_rows"]) == ("ok", "streamed", rows)


class _Breaks:
    """A result whose first batch cannot be made."""

    def __init__(self, reader, error):
        self.schema, self.close, self._error = reader.schema, reader.close, error

    def __iter__(self):
        return self

    def __next__(self):
        raise self._error


@pytest.mark.parametrize("schema_first", [False, True])
@pytest.mark.parametrize("sql, error, message", [
    # A whole-number DECIMAL has the first batch fetched to settle the schema.
    ("SELECT CAST(id AS DECIMAL(38, 0)) AS n FROM t", OSError("Conversion Error: no number"), "no number"),
    # The batch is there, and one of its values has no form outside the engine.
    ("SELECT 340282366920938463463374607431768211455::UHUGEINT AS n FROM t", None, "more than 38 digits"),
])
def test_a_stream_that_fails_on_its_first_batch_is_recorded_as_failed(recorded, sql, error, message, schema_first):
    """The first batch can be fetched before one is asked for: the read was
    recorded as ``ok`` with no rows, although the caller had an exception."""
    reader = DataReader(super_name=SUPER, organization=ORG, query=sql)
    with reader.stream(role_name=ROLE, engine=engine.DUCKDB) as handle:
        if error is not None:
            handle.reader = _Breaks(handle.reader, error)
        with pytest.raises(Exception, match=message):
            handle.schema if schema_first else list(handle.batches())

    [row] = recorded
    assert (row["status"], row["result_rows"]) == ("error", 0) and message in row["message"]


@pytest.mark.parametrize("failed, row", [
    ("", ("ok", "cancelled")), ("deadline exceeded", ("error", "deadline exceeded")),
])
def test_a_stream_that_is_cancelled_has_not_failed(recorded, failed, row):
    """It was recorded as an error, "INTERRUPT Error: Interrupted!", and a
    monitoring page counts those as failed reads."""
    DataWriter(super_name=SUPER, organization=ORG).write(
        role_name=ROLE, simple_name="long", overwrite_columns=[], data=pa.table({"id": range(100_000)}))
    reader = DataReader(super_name=SUPER, organization=ORG, query="SELECT a.id, b.id AS other FROM long a, long b")
    ended = threading.Event()
    with reader.stream(role_name=ROLE, engine=engine.DUCKDB, batch_rows=10_000) as handle:

        def cancel():
            while not ended.wait(0.05):    # one that comes between two fetches is lost
                handle.cancel(failed)

        thread, begun = threading.Thread(target=cancel, daemon=True), time.monotonic()
        thread.start()
        with pytest.raises(Exception, match="INTERRUPT"):
            for _ in handle.batches():
                assert time.monotonic() - begun < 20, "the read was not stopped"
        ended.set()
        thread.join()
    assert [(row["status"], row["message"]) for row in recorded] == [row]


@pytest.mark.parametrize("schema_first", [False, True])
@pytest.mark.parametrize("sql, told", [
    ("SELECT CAST(name AS DECIMAL(18, 0)) AS n FROM long", "Conversion Error"),
    ("SELECT id, 340282366920938463463374607431768211455::UHUGEINT AS n FROM t", "more than 38 digits"),
])
def test_the_real_engines_failure_on_the_first_batch_is_recorded(recorded, monkeypatch, sql, told, schema_first):
    """The type of a whole-number decimal is settled on the first batch, which is fetched for that before it is
    handed on, or when the schema is asked for: what failed there was recorded as ``ok``."""
    monkeypatch.setenv("SUPERTABLE_DUCKDB_THREADS", "1")  # as above
    DataWriter(super_name=SUPER, organization=ORG).write(
        role_name=ROLE, simple_name="long", overwrite_columns=[],
        data=pa.table({"name": ["1"] * 599_999 + ["no number"]}))  # the stream is open before the last is reached
    recorded.clear()
    reader = DataReader(super_name=SUPER, organization=ORG, query=sql)
    with reader.stream(role_name=ROLE, engine=engine.DUCKDB, batch_rows=1_000_000) as handle:
        with pytest.raises(Exception, match=told):
            handle.schema if schema_first else next(handle.batches())
    row, = recorded
    assert (row["status"], row["engine"], row["result_rows"]) == ("error", "duckdb", 0) and told in row["message"]


def test_a_stream_the_reader_leaves_early_has_not_failed(recorded):
    reader = DataReader(super_name=SUPER, organization=ORG, query="SELECT id FROM t")
    with reader.stream(role_name=ROLE, engine=engine.DUCKDB, batch_rows=1) as handle:
        next(iter(handle.batches()))
    assert [(row["status"], row["message"]) for row in recorded] == [("ok", "streamed")]


def test_a_dropped_stream_gives_its_database_back_at_once(recorded):
    """What records a stream when it is closed held the stream, and the stream
    held it: dropped without a close, the stream kept its database, its views
    and a role's copied rows until the garbage collector came by."""
    def reads():
        return sum(entry["reads"] for entry in engine_duckdb.pool_snapshot())

    gc.collect()
    before = reads()
    gc.disable()
    try:
        handle = DataReader(super_name=SUPER, organization=ORG, query="SELECT id FROM t").stream(
            role_name=ROLE, engine=engine.DUCKDB)
        assert handle.schema.names == ["id"] and reads() == before + 1
        del handle
        assert reads() == before
    finally:
        gc.enable()
