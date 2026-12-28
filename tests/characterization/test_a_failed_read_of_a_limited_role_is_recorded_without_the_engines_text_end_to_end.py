"""
The record of a failed read does not hold a value of the table.

The engine's error quotes the cell it failed on (``Could not convert string
'S-1' to INT32``), and the monitoring of a lake is read by others than the
reader of the table.  For a role that does not read every table whole the
record says what kind of failure it was.  The reader is told what it was told.
"""
from __future__ import annotations

import threading
import time
import uuid

import pyarrow as pa
import pytest

from supertable import data_reader, plan_extender
from supertable.data_reader import DataReader, Status, engine
from supertable.data_writer import DataWriter
from supertable.engine import duckdb as engine_duckdb
from supertable.engine import executor as executor_module
from supertable.rbac import access_control
from supertable.rbac.role_manager import RoleManager
from supertable.super_table import SuperTable
from supertable.utils.diagnostic_redaction import failure_sentence

ORG = "kladna-soft"
ALL = {"columns": ["*"], "filters": ["*"]}
CONVERTS = "SELECT CAST(ssn AS INTEGER) AS n FROM customers"
STATEMENT = ("The query cannot be run as it is written: check the names of its columns and functions, "
             "and the types and values it compares or converts")
STORAGE = "The data files of the query's tables could not be read; try again in a moment"
MEMORY = ("The query needs more memory than it may use; read fewer rows or columns, "
          "or join, group and sort less of them at a time")
UNKNOWN = "Query execution failed"
LIMITED = {
    "this table, whole": {"customers": ALL},
    "every table, another one in part": {"*": ALL, "payroll": {"columns": ["id"]}},
    "every table, another one denied": {"*": ALL, "payroll": {"access": "deny"}},
    "every table with a filter": {"*": {"filters": [{"id": {"operation": ">", "type": "value", "value": 0}}]}},
    "every table with a hidden column": {"*": {"exclude_columns": ["iban"]}},
}


class Lake:
    def __init__(self, name=""):
        self.name = name or f"failed_{uuid.uuid4().hex[:12]}"
        SuperTable(self.name, ORG)
        for table in ("customers", "payroll"):
            DataWriter(super_name=self.name, organization=ORG).write(
                "superadmin", table, pa.table({"id": [1, 2], "ssn": ["S-1", "S-2"]}), [])

    def role(self, tables, kind="reader", name=""):
        name = name or f"r{uuid.uuid4().hex[:10]}"
        RoleManager(super_name=self.name, organization=ORG, actor_role_name="superadmin").create_role(
            {"role": kind, "role_name": name, "tables": tables})
        return name


@pytest.fixture
def lake(hermetic_fakeredis):
    engine_duckdb.reset_shared_duckdb_state()
    yield Lake()
    engine_duckdb.reset_shared_duckdb_state()


@pytest.fixture
def recorded(lake, monkeypatch):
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

    monkeypatch.setattr(plan_extender, "MonitoringWriter", Monitor)
    return rows


def _told(lake, role, sql, how):
    """What the reader is told of the failure."""
    reader = DataReader(super_name=lake.name, organization=ORG, query=sql)
    if how == "execute":
        _frame, status, message = reader.execute(role_name=role, engine=engine.DUCKDB)
        assert status is Status.ERROR
        return message
    with pytest.raises(Exception) as failure:
        with reader.stream(role_name=role, engine=engine.DUCKDB) as handle:
            list(handle.batches())
    return str(failure.value)


@pytest.mark.parametrize("how", ["execute", "stream"])
@pytest.mark.parametrize("tables", LIMITED)
def test_the_record_of_a_limited_role_quotes_no_value(lake, recorded, tables, how):
    told = _told(lake, lake.role(LIMITED[tables]), CONVERTS, how)
    assert "S-1" in told or "S-2" in told
    [row] = recorded
    assert (row["status"], row["message"]) == ("error", STATEMENT)
    assert "S-1" not in str(row) and "S-2" not in str(row)


@pytest.mark.parametrize("how", ["execute", "stream"])
@pytest.mark.parametrize("kind, tables", [("superadmin", None), ("admin", {}), ("admin", {"*": ALL}),
                                          ("reader", {"*": ALL}), ("writer", {"*": ALL, "payroll": ALL})])
def test_the_record_of_a_role_that_reads_everything_keeps_the_text(lake, recorded, kind, tables, how):
    role = kind if tables is None else lake.role(tables, kind)
    _told(lake, role, CONVERTS, how)
    [row] = recorded
    assert row["status"] == "error"
    assert row["message"].startswith("Conversion Error: Could not convert string 'S-")


def test_a_query_over_two_lakes_takes_a_role_that_reads_both(lake, recorded):
    other = Lake()
    limited, whole = (f"both_{end}" for end in ("part", "whole"))
    lake.role({"*": ALL}, name=limited), lake.role({"*": ALL}, name=whole)
    other.role({"customers": ALL}, name=limited), other.role({"*": ALL}, name=whole)
    sql = f"SELECT CAST(a.ssn AS INTEGER) AS n FROM customers a JOIN {other.name}.customers b ON a.id = b.id"

    _told(lake, limited, sql, "execute")
    _told(lake, whole, sql, "execute")
    _told(lake, limited, CONVERTS, "execute")
    # Through the lake where the role is limited, a query of the other one only.
    _told(other, limited, f"SELECT CAST(ssn AS INTEGER) AS n FROM {lake.name}.customers", "execute")

    of_two, of_two_whole, of_one, through_the_other = (row["message"] for row in recorded)
    assert of_two == through_the_other == STATEMENT
    assert "S-" in of_two_whole and "S-" in of_one


def test_what_the_role_reads_not_being_known_is_no_leave_to_keep_the_text(lake, recorded, monkeypatch):
    check = data_reader.restrict_read_access
    monkeypatch.setattr(data_reader, "restrict_read_access", lambda scopes, **asked: check(**asked))
    assert "S-" in _told(lake, "superadmin", CONVERTS, "execute")
    assert [row["message"] for row in recorded] == [STATEMENT]


def test_a_failed_read_asks_for_its_role_once(lake, recorded, monkeypatch):
    """The record goes by the role as the read was let in under, whatever became of it since."""
    asked, read = [], access_control._read_scope
    monkeypatch.setattr(access_control, "_read_scope", lambda *a, **k: (asked.append(a), read(*a, **k))[1])
    _told(lake, lake.role({"*": ALL}), CONVERTS, "execute")
    assert len(asked) == 1 and "S-" in recorded[0]["message"]


def test_a_read_that_answers_is_recorded_as_it_was(lake, recorded, monkeypatch):
    monkeypatch.setattr(data_reader, "show_every_table_whole", None)
    role = lake.role(LIMITED["this table, whole"])
    reader = DataReader(super_name=lake.name, organization=ORG, query="SELECT id FROM customers")
    assert reader.execute(role_name=role, engine=engine.DUCKDB)[1] is Status.OK
    with reader.stream(role_name=role, engine=engine.DUCKDB) as handle:
        list(handle.batches())
    assert [(row["status"], row["message"]) for row in recorded] == [("ok", ""), ("ok", "streamed")]


def test_a_stream_that_breaks_off_under_way_is_recorded_so_too(lake, recorded, monkeypatch):
    """The error of a stream that is open comes to the record another way."""
    monkeypatch.setenv("SUPERTABLE_DUCKDB_THREADS", "1")       # (with several DuckDB can say it was interrupted)
    rows = 600_000                                             # the first are handed on before the last is reached
    DataWriter(super_name=lake.name, organization=ORG).write(
        "superadmin", "long", pa.table({"ssn": ["1"] * (rows - 1) + ["S-1"]}), [])
    limited = lake.role({"long": ALL})
    for role in (limited, "superadmin"):
        with DataReader(super_name=lake.name, organization=ORG, query="SELECT CAST(ssn AS INTEGER) AS n FROM long").stream(
                role_name=role, engine=engine.DUCKDB, batch_rows=10_000) as handle:
            with pytest.raises(Exception, match="S-1"):
                list(handle.batches())
    of_limited, of_whole = recorded
    assert (of_limited["status"], of_limited["message"]) == ("error", STATEMENT)
    assert "S-1" in of_whole["message"]
    assert of_limited["result_rows"] == of_whole["result_rows"] > 0


@pytest.mark.parametrize("tables", [None, {"*": ALL}, {"long": ALL}])
@pytest.mark.parametrize("how", ["execute", "stream"])
def test_a_read_that_fails_since_the_lake_was_dropped_leaves_nothing_of_the_lake(
        lake, recorded, hermetic_fakeredis, monkeypatch, how, tables):
    """A read does not create, a failed one neither.  The role was asked for again
    after the failure, and a lake that is gone was given a role store anew."""
    monkeypatch.setenv("SUPERTABLE_DUCKDB_THREADS", "1")
    DataWriter(super_name=lake.name, organization=ORG).write(
        "superadmin", "long", pa.table({"ssn": ["1"] * 599_999 + ["S-1"]}), [])
    role = lake.role(tables) if tables else "superadmin"
    reader = DataReader(super_name=lake.name, organization=ORG, query="SELECT CAST(ssn AS INTEGER) AS n FROM long")
    assert any(hermetic_fakeredis.scan_iter(f"*{lake.name}*"))

    def drop():
        SuperTable(lake.name, ORG).delete("superadmin")
        assert not list(hermetic_fakeredis.scan_iter(f"*{lake.name}*"))

    if how == "stream":
        with reader.stream(role_name=role, engine=engine.DUCKDB, batch_rows=10_000) as handle:
            batches = iter(handle.batches())
            next(batches)
            drop()
            with pytest.raises(Exception) as failure:
                list(batches)
        told = str(failure.value)
    else:
        run = data_reader.Executor.execute
        monkeypatch.setattr(data_reader.Executor, "execute", lambda self, **kwargs: (drop(), run(self, **kwargs))[1])
        _frame, status, told = reader.execute(role_name=role, engine=engine.DUCKDB)
        assert status is Status.ERROR

    assert not list(hermetic_fakeredis.scan_iter(f"*{lake.name}*"))
    [row] = recorded
    assert row["status"] == "error"
    assert row["message"] == (failure_sentence(told) if tables and "*" not in tables else told)
    assert failure_sentence(told) != told


@pytest.mark.parametrize("failed, row", [
    ("", ("ok", "cancelled")), ("the time limit was reached", ("error", "the time limit was reached")),
])
def test_a_stream_its_caller_gave_up_is_recorded_with_the_callers_words(lake, recorded, failed, row):
    DataWriter(super_name=lake.name, organization=ORG).write(
        "superadmin", "long", pa.table({"id": range(100_000)}), [])
    reader = DataReader(super_name=lake.name, organization=ORG, query="SELECT a.id, b.id AS other FROM long a, long b")
    ended = threading.Event()
    with reader.stream(role_name=lake.role({"long": ALL}), engine=engine.DUCKDB, batch_rows=10_000) as handle:

        def cancel():
            while not ended.wait(0.05):                        # one that comes between two fetches is lost
                handle.cancel(failed)

        thread, begun = threading.Thread(target=cancel, daemon=True), time.monotonic()
        thread.start()
        with pytest.raises(Exception, match="INTERRUPT"):
            for _ in handle.batches():
                assert time.monotonic() - begun < 60, "the read was not stopped"
        ended.set()
        thread.join()
    assert [(row["status"], row["message"]) for row in recorded] == [row]


def test_a_failure_of_spark_is_told_as_one(lake, recorded, monkeypatch):
    class Spark:
        def thrift_available(self, _size):
            return True

        def execute(self, **_kwargs):
            raise RuntimeError("[CAST_INVALID_INPUT] The value 'S-1' cannot be cast to INT")

    monkeypatch.setattr(executor_module.Executor, "_get_spark", lambda self: Spark())
    for role in (lake.role(LIMITED["this table, whole"]), "superadmin"):
        reader = DataReader(super_name=lake.name, organization=ORG, query="SELECT id FROM customers")
        assert "S-1" in reader.execute(role_name=role, engine=engine.SPARK_SQL)[2]
    limited, whole = (row["message"] for row in recorded)
    assert limited == UNKNOWN and "S-1" in whole


@pytest.mark.parametrize("text, sentence", [
    ("Conversion Error: Could not convert string 'IO Error: x' to INT32", STATEMENT),
    ('Binder Error: Referenced column "ssn" not found in FROM clause!\nCandidate bindings: "id"', STATEMENT),
    ("Divide by Zero Error: Division by zero!", STATEMENT),
    ("Out of Memory Error: could not allocate block of size 256.0 KiB", MEMORY),
    ("IO Error: Cannot open file \"/lake/kladna-soft/x.parquet\"", STORAGE),
    ("HTTP Error: HTTP GET error on 'https://host/x?sig=1' (HTTP 403)", STORAGE),
    ("Could not read the data files of table 'customers'", STORAGE),
    ("cannot establish the deletion vector for lake.customers: timed out", STORAGE),
    ("the value 'S-1' made a Conversion Error: of it", UNKNOWN),
    ("", UNKNOWN),
])
def test_the_sentence_is_chosen_by_how_the_text_begins(text, sentence):
    assert failure_sentence(text) == sentence
