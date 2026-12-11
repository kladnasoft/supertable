"""
A read that cannot establish its controls returns no rows, and a read that has
them needs nothing more.

The reader attaches two controls before the engine runs a query: each table's
deletion vector, and a share's row filter.  They come with the snapshot the
table's files were listed from.  The catalog is asked only for an alias the
estimator kept no snapshot for.

The catalog object for that was built ahead of both lookups and outside the
handlers that refuse a read.  When it could not be built, a handler left over
from a lookup that was optional logged a warning and the read went on with
neither control: with one row deleted from a table of four, the read returned
four rows under ``Status.OK``, and a share returned the rows outside its
filter.

Here, with the real writer and reader over the hermetic fake Redis:

  * a catalog that cannot be built takes nothing from a read whose snapshot is
    kept: the deleted row stays deleted and the share stays filtered;
  * a read that has to ask the catalog, and cannot, returns no rows;
  * so does a read in which anything else fails while the controls are
    established.

``supertable/tests/test_a_read_whose_controls_cannot_be_established_is_refused.py``
pins the same with the engine mocked.
"""
from __future__ import annotations

import sys
import uuid

import polars as pl
import pytest
import redis

import supertable.data_reader as data_reader
from supertable.data_reader import DataReader, engine
from supertable.data_writer import DataWriter
from supertable.engine.data_estimator import DataEstimator
from supertable.super_table import SuperTable
from tests.characterization.raw_files_oracle import ORG

ROLE = "superadmin"
QUERY = "SELECT k FROM t ORDER BY k"


@pytest.fixture
def lake():
    """A table of four rows, one of them deleted: k = 1, 3, 4 are live."""
    sup = f"ctl_{uuid.uuid4().hex[:10]}"
    SuperTable(sup, ORG)
    writer = DataWriter(super_name=sup, organization=ORG)
    writer.write(role_name=ROLE, simple_name="t", overwrite_columns=["k"],
                 data=pl.DataFrame({"k": [1, 2, 3, 4], "region": ["eu", "eu", "us", "eu"]}))
    _columns, _rows, _inserted, deleted = writer.write(
        role_name=ROLE, simple_name="t", overwrite_columns=["k"], delete_only=True,
        data=pl.DataFrame({"k": [2]}))
    assert deleted == 1
    return sup


def read(sup, sql=QUERY):
    """``(the values of k, status, message)``; no values for a refused read."""
    frame, status, message = DataReader(super_name=sup, organization=ORG, query=sql).execute(
        role_name=ROLE, engine=engine.DUCKDB)
    values = frame.get_column("k").to_list() if "k" in frame.columns else []
    return values, str(status).rsplit(".", 1)[-1], message


# --- what is broken in each test -------------------------------------------

def no_catalog_can_be_built_inside_execute(monkeypatch):
    """The catalog of the existence check is built as always; one asked for by
    the shared reader execution path cannot be. Returns the list of callers."""
    real = data_reader.RedisCatalog
    asked = []

    def build(*args, **kwargs):
        caller = sys._getframe(1).f_code.co_name
        asked.append(caller)
        if caller == "_run":
            raise redis.ConnectionError("no catalog can be built")
        return real(*args, **kwargs)

    monkeypatch.setattr(data_reader, "RedisCatalog", build)
    return asked


def the_estimator_keeps_no_snapshot(monkeypatch):
    """Leave the reader its own lookup to take the controls from, as for an
    alias the estimator listed from no single snapshot."""
    real_estimate = DataEstimator.estimate

    def estimate(self):
        reflection = real_estimate(self)
        self.resolved_snapshots = {}
        return reflection

    monkeypatch.setattr(DataEstimator, "estimate", estimate)


def the_kept_snapshots_cannot_be_had(monkeypatch):
    """A failure in the block ahead of its loop over the tables."""
    real_estimate = DataEstimator.estimate

    def refuse(_self):
        raise RuntimeError("the kept snapshots cannot be had")

    def estimate(self):
        reflection = real_estimate(self)
        self.__class__ = type("_AnEstimator", (DataEstimator,), {"resolved_snapshots": property(refuse)})
        return reflection

    monkeypatch.setattr(DataEstimator, "estimate", estimate)


def the_table_is_shared_with_the_filter(monkeypatch, predicate):
    """The snapshot of a linked share carries the provider's row filter."""
    real_estimate = DataEstimator.estimate

    def estimate(self):
        reflection = real_estimate(self)
        for snapshot in self.resolved_snapshots.values():
            snapshot["_row_filter"] = predicate
        return reflection

    monkeypatch.setattr(DataEstimator, "estimate", estimate)


# --- the read as it is ------------------------------------------------------

def test_a_plain_read_hides_the_deleted_row(lake):
    assert read(lake) == ([1, 3, 4], "OK", None)


def test_a_share_is_read_through_its_row_filter(lake, monkeypatch):
    the_table_is_shared_with_the_filter(monkeypatch, "region = 'eu'")
    assert read(lake) == ([1, 4], "OK", None)


# --- a catalog that cannot be built ----------------------------------------

def test_a_catalog_that_cannot_be_built_does_not_bring_the_deleted_row_back(lake, monkeypatch):
    asked = no_catalog_can_be_built_inside_execute(monkeypatch)

    values, status, message = read(lake)

    assert (values, status) == ([1, 3, 4], "OK"), message
    assert "_run" not in asked, "the read needed no catalog of its own and built none"


def test_a_share_keeps_its_row_filter_when_the_catalog_cannot_be_built(lake, monkeypatch):
    the_table_is_shared_with_the_filter(monkeypatch, "region = 'eu'")
    no_catalog_can_be_built_inside_execute(monkeypatch)

    values, status, message = read(lake)

    assert (values, status) == ([1, 4], "OK"), message


def test_a_join_of_the_table_with_itself_keeps_its_vector_for_both(lake, monkeypatch):
    no_catalog_can_be_built_inside_execute(monkeypatch)

    values, status, message = read(
        lake, "SELECT a.k FROM t a JOIN t b ON a.k = b.k ORDER BY a.k")

    assert (values, status) == ([1, 3, 4], "OK"), message


def test_a_read_that_has_to_ask_a_catalog_it_cannot_build_returns_no_rows(lake, monkeypatch):
    the_estimator_keeps_no_snapshot(monkeypatch)
    asked = no_catalog_can_be_built_inside_execute(monkeypatch)

    values, status, message = read(lake)

    assert status == "ERROR", f"a read without its deletion vector returned {values}"
    assert values == []
    assert f"cannot establish the deletion vector for {lake}.t" in message
    assert "_run" in asked


def test_the_reader_that_has_to_ask_the_catalog_reads_right_when_it_can(lake, monkeypatch):
    """The control of the test above: the lookup it breaks works when whole."""
    the_estimator_keeps_no_snapshot(monkeypatch)
    assert read(lake) == ([1, 3, 4], "OK", None)


# --- whatever else fails ----------------------------------------------------

def test_a_failure_ahead_of_the_tables_returns_no_rows(lake, monkeypatch):
    the_kept_snapshots_cannot_be_had(monkeypatch)

    values, status, message = read(lake)

    assert status == "ERROR", f"a read without its controls returned {values}"
    assert values == []
    assert "cannot establish the deletion vector and the share row filter" in message
    assert "the kept snapshots cannot be had" in message


def test_a_count_is_refused_as_well(lake, monkeypatch):
    """No rows, and no number of rows either: an aggregate over the table as
    its files hold it is as wrong an answer as the rows."""
    the_kept_snapshots_cannot_be_had(monkeypatch)

    frame, status, _message = DataReader(
        super_name=lake, organization=ORG, query="SELECT count(*) AS n FROM t",
    ).execute(role_name=ROLE, engine=engine.DUCKDB)

    assert str(status).endswith("ERROR")
    assert frame.height == 0 and frame.width == 0


# --- the stream, and afterwards ---------------------------------------------

def test_a_stream_is_refused_as_the_read_is(lake, monkeypatch):
    the_estimator_keeps_no_snapshot(monkeypatch)
    no_catalog_can_be_built_inside_execute(monkeypatch)

    with pytest.raises(RuntimeError, match="cannot establish the deletion vector"):
        DataReader(super_name=lake, organization=ORG, query=QUERY).stream(role_name=ROLE)


def test_a_stream_reads_the_live_rows_when_the_catalog_cannot_be_built(lake, monkeypatch):
    no_catalog_can_be_built_inside_execute(monkeypatch)

    with DataReader(super_name=lake, organization=ORG, query=QUERY).stream(role_name=ROLE) as handle:
        values = [value for batch in handle.batches() for value in batch.column("k").to_pylist()]

    assert values == [1, 3, 4]


def test_a_refused_read_leaves_the_next_one_as_it_was(lake):
    """Nothing of a refusal stays behind: the read after it is the plain read."""
    with pytest.MonkeyPatch.context() as broken:
        the_kept_snapshots_cannot_be_had(broken)
        assert read(lake)[1] == "ERROR"
    with pytest.MonkeyPatch.context() as broken:
        the_estimator_keeps_no_snapshot(broken)
        no_catalog_can_be_built_inside_execute(broken)
        assert read(lake)[1] == "ERROR"

    assert read(lake) == ([1, 3, 4], "OK", None)
