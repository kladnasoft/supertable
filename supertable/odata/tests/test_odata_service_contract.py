# route: supertable.odata.tests.test_odata_service_contract
"""The contract Core's OData service actually depends on.

Written against the service's real call sites in
``dataisland-core/services/odata/odata_server.py``, not against an invented
API. The service imports two names from the package root and calls them with
specific keywords; if either drifts, the service fails at request time with an
ImportError or a TypeError, which no test in this repo would otherwise catch.
"""

from __future__ import annotations

import datetime
import inspect
import threading
import time
import uuid
from decimal import Decimal

import numpy as np
import polars as pl
import pyarrow as pa
import pytest

import supertable
from supertable.engine.engine_enum import Engine
from supertable.odata import stream as S
from supertable.odata.row_identity import ROWID_COLUMN

ROLE = "superadmin"


# --------------------------------------------------------------------------
# The import surface — how the service reaches these
# --------------------------------------------------------------------------

def test_service_imports_resolve_from_the_package_root():
    """`from supertable import query_odata_sql_stream` — odata_server.py:527."""
    assert callable(supertable.query_odata_sql_stream)
    assert callable(supertable.query_sql_policy_fingerprint)


def test_unknown_attribute_still_raises_attribute_error():
    """The lazy __getattr__ must not swallow genuine typos."""
    with pytest.raises(AttributeError, match="no attribute"):
        supertable.query_odata_sql_streem       # noqa: B018 - deliberate typo


def test_stream_accepts_every_keyword_the_service_passes():
    """odata_server.py builds query_kwargs then calls with **kwargs.

    A missing keyword is a TypeError at request time, so the signature is
    asserted directly rather than inferred from a happy-path call.
    """
    params = inspect.signature(supertable.query_odata_sql_stream).parameters
    for name in ("organization", "super_name", "sql", "role_name",
                 "max_total_rows", "timeout_sec", "source", "out",
                 "cancel_event", "expected_effective_policy_fingerprint",
                 "continuation_boundary", "engine"):
        assert name in params, f"service passes {name!r}, signature lacks it"


def test_keyed_schema_reader_takes_what_the_service_passes():
    """odata_handler.py calls ``reader.get_odata_table_schema(table,
    role_name=role_name)`` for $metadata and for every entity-set page."""
    params = inspect.signature(supertable.MetaReader.get_odata_table_schema).parameters
    assert list(params) == ["self", "table_name", "role_name"]


def test_policy_change_raises_permission_error():
    """The service catches PermissionError to turn this into a continuation
    conflict rather than a 500 — so the subclass must remain one."""
    assert issubclass(S.ODataPolicyChanged, PermissionError)


# --------------------------------------------------------------------------
# The engine — the one the service names is the one the read runs on
# --------------------------------------------------------------------------

class _Handle:
    """The stream handle ODataStream iterates and closes, holding no rows."""

    schema = None

    def batches(self):
        return iter(())

    def cancel(self):
        pass

    def close(self):
        pass


@pytest.mark.parametrize("named, read_on", [
    ({"engine": Engine.DUCKDB}, Engine.DUCKDB),
    ({}, Engine.AUTO),
])
def test_the_read_runs_on_the_engine_the_service_names(monkeypatch, named,
                                                      read_on):
    """odata_server.py names ``Engine.DUCKDB`` for every page: only DuckDB's
    read carries ``__rowid__``, and under AUTO an active Spark cluster takes
    the read. So the engine must reach the read, not only the policy
    fingerprint. Without one the read is AUTO, as ``DataReader.stream``'s is.

    The reader is real down to ``_run``, which records the engine it was
    asked for and hands back an empty handle.
    """
    from supertable.data_reader import DataReader, Status
    from supertable.odata import policy

    seen = {}

    def _fingerprint(organization, super_name, sql, role_name, *, engine=None):
        seen["policy"] = engine
        return {"role_policy_fingerprint": "role",
                "effective_policy_fingerprint": "effective"}

    def _run(self, role_name, engine, fullscan, row_cap=None, *, stream_request=None):
        seen["read"] = engine
        stream_request["handle"] = _Handle()
        return None, Status.OK, None

    monkeypatch.setattr(policy, "query_sql_policy_fingerprint", _fingerprint)
    monkeypatch.setattr(DataReader, "_run", _run)
    supertable.query_odata_sql_stream(
        organization="org", super_name="sup", sql="SELECT 1", role_name=ROLE,
        **named,
    ).close()
    assert seen == {"policy": named.get("engine"), "read": read_on}


# --------------------------------------------------------------------------
# Keyset resumption — the service's boundary shape
# --------------------------------------------------------------------------

def _boundary(order, identity=41234):
    """The shape odata_handler.py emits: order terms plus a row identity."""
    return {"version": 1, "order": order, "row_identity": identity}


def test_first_page_has_no_predicate():
    assert S.keyset_predicate(None) is None
    assert S.keyset_predicate({}) is None


def test_identity_only_boundary():
    got = S.keyset_predicate(_boundary([], 100))
    assert got == f'("{ROWID_COLUMN}" > 100)'


def test_single_ascending_column_uses_identity_as_tiebreaker():
    got = S.keyset_predicate(_boundary(
        [{"column": "name", "direction": "asc", "value": "bob"}], 7))
    assert got == ('("name" > \'bob\') OR '
                   f'("name" = \'bob\' AND "{ROWID_COLUMN}" > 7)')


def test_descending_column_compares_the_other_way():
    """A DESC term compared with > would page backwards and repeat rows."""
    got = S.keyset_predicate(_boundary(
        [{"column": "ts", "direction": "desc", "value": "2026-01-01"}], 7))
    assert '"ts" < \'2026-01-01\'' in got


def test_multi_column_order_is_lexicographic():
    got = S.keyset_predicate(_boundary([
        {"column": "a", "direction": "asc", "value": 1},
        {"column": "b", "direction": "desc", "value": 2},
    ], 9))
    # strictly greater on a; equal a and strictly less on b; then identity.
    assert '("a" > 1)' in got
    assert '("a" = 1 AND "b" < 2)' in got
    assert f'("a" = 1 AND "b" = 2 AND "{ROWID_COLUMN}" > 9)' in got


def test_boundary_without_identity_is_refused():
    """ORDER BY columns are rarely unique; without the tiebreaker a page edge
    inside a run of equal values repeats or drops rows."""
    with pytest.raises(ValueError, match="row_identity"):
        S.keyset_predicate({"order": [], "row_identity": None})


def test_null_boundary_value_is_refused_not_guessed():
    """NULL cannot be compared with > or <; the predicate would be neither
    true nor false and would end the feed early and silently."""
    with pytest.raises(ValueError, match="NULL"):
        S.keyset_predicate(_boundary(
            [{"column": "a", "direction": "asc", "value": None}]))


def test_string_values_are_escaped():
    got = S.keyset_predicate(_boundary(
        [{"column": "n", "direction": "asc", "value": "O'Brien"}], 1))
    assert "'O''Brien'" in got


def test_unknown_direction_is_refused():
    with pytest.raises(ValueError, match="direction"):
        S.keyset_predicate(_boundary(
            [{"column": "a", "direction": "sideways", "value": 1}]))


def test_a_float_is_compared_as_the_double_it_is():
    """DuckDB reads a bare 0.48756218905472637 as a DECIMAL, and its cast to
    DOUBLE is another number: the row the value came from was not equal to it."""
    duckdb = pytest.importorskip("duckdb")
    values = [0.48756218905472637, 0.1, -0.0, 5e-324, 1e300, float("inf"), float("nan")]
    literals = ", ".join(S._sql_literal(value) for value in values)
    assert duckdb.sql(f"SELECT {literals}").fetchone()[:-1] == tuple(values[:-1])
    assert S._sql_literal(np.float32(0.1)) == "CAST('0.10000000149011612' AS DOUBLE)"
    assert S._sql_literal(np.int64(7)) == S._sql_literal(pa.scalar(7)) == "7"


@pytest.mark.parametrize("value", [[datetime.date(2024, 1, 1)], {"a": Decimal(1)}, datetime.timedelta(1), Decimal("NaN"), object()])
def test_a_value_without_a_literal_is_refused_not_written_as_its_text(value):
    with pytest.raises(ValueError, match="no SQL literal"):
        S.keyset_predicate(_boundary([{"column": "a", "value": value}]))


@pytest.mark.parametrize("direction, value, nulls, want", [
    ("asc", 1, "last", '(("c" > 1 OR "c" IS NULL)) OR ("c" = 1 AND "__rowid__" > 9)'),
    ("desc", 1, "last", '(("c" < 1 OR "c" IS NULL)) OR ("c" = 1 AND "__rowid__" > 9)'),
    ("asc", 1, "first", '("c" > 1) OR ("c" = 1 AND "__rowid__" > 9)'),
    ("asc", None, "last", '("c" IS NULL AND "__rowid__" > 9)'),
    ("desc", None, "first", '("c" IS NOT NULL) OR ("c" IS NULL AND "__rowid__" > 9)'),
])
def test_a_term_that_says_where_nulls_are_sorted(direction, value, nulls, want):
    term = {"column": "c", "direction": direction, "value": value, "nulls": nulls}
    assert S.keyset_predicate(_boundary([term], 9)) == want


def test_an_unknown_position_of_nulls_is_refused():
    with pytest.raises(ValueError, match="position of NULLs"):
        S.keyset_predicate(_boundary([{"column": "a", "value": 1, "nulls": "middle"}]))


@pytest.mark.parametrize("sql, nulls", [
    ("SELECT * FROM t ORDER BY c, __rowid__", "last"),
    ("SELECT * FROM t ORDER BY t.C DESC, __rowid__", "last"),
    ('SELECT a AS c, __rowid__ FROM t ORDER BY a NULLS FIRST, __rowid__', "first"),
    ("SELECT a, c FROM t ORDER BY 1 NULLS FIRST, 2 DESC NULLS FIRST", "first"),
    ("WITH q AS (SELECT * FROM t ORDER BY c NULLS LAST) SELECT * FROM q ORDER BY c NULLS FIRST", "first"),
    ("(SELECT c FROM t UNION ALL SELECT c FROM u ORDER BY c NULLS FIRST)", "first"),
])
def test_the_position_of_nulls_is_read_from_the_query(sql, nulls):
    term = {"column": "c", "direction": "asc", "value": 1}
    placed = S._with_null_positions(sql, _boundary([term]))["order"]
    assert placed == [{**term, "nulls": nulls}]


def test_a_boundary_the_query_is_not_ordered_by_is_refused():
    """Its NULLs could be anywhere, and its rows as well. A term that says
    where they are is taken at its word."""
    sql, order = "SELECT * FROM t ORDER BY lower(name), __rowid__", [{"column": "name", "value": "a"}]
    with pytest.raises(ValueError, match="'name', which the query's ORDER BY does not name"):
        S._bounded_sql(sql, _boundary(order), 5)
    order[0]["nulls"] = "last"
    assert '"name" IS NULL' in S._bounded_sql(sql, _boundary(order), 5)


def test_a_null_flag_in_the_boundary_places_the_nulls_itself():
    """The service's own way: ``c IS NULL`` as a column before ``c``. The
    condition stays the plain comparison it was."""
    sql = ('SELECT "c", "__rowid__", "c" IS NULL AS "__odata_null_0__" FROM "t" '
           'ORDER BY "c" DESC NULLS LAST, "__rowid__" ASC')
    after = _boundary([{"column": "__odata_null_0__", "direction": "asc", "value": False},
                       {"column": "c", "direction": "desc", "value": "x"}], 9)
    assert S._bounded_sql(sql, after, 5) == (
        f'SELECT * FROM ({sql}) AS _odata_src WHERE ("__odata_null_0__" > FALSE) '
        'OR ("__odata_null_0__" = FALSE AND "c" < \'x\') '
        'OR ("__odata_null_0__" = FALSE AND "c" = \'x\' AND "__rowid__" > 9) LIMIT 5')


# --------------------------------------------------------------------------
# A page the deadline cuts is an error, not a short page
# --------------------------------------------------------------------------

class _SlowHandle:
    """Batches of one row; the fetch after *quick* of them takes until it is
    cancelled, as a query that still sorts does."""

    def __init__(self, quick, last=False):
        self._quick, self._last, self.cancelled = quick, last, threading.Event()
        self.stopped_for = []

    def batches(self):
        for n in range(self._quick):
            yield pa.record_batch({"n": [n]})
        if not self._last:
            assert self.cancelled.wait(10), "nobody stopped the fetch"
            raise OSError("INTERRUPT Error: Interrupted!")

    def cancel(self, failed=""):
        self.stopped_for.append(failed)
        self.cancelled.set()

    def close(self):
        pass


def test_a_fetch_the_deadline_overtakes_is_stopped_and_the_page_is_an_error():
    handle = _SlowHandle(2)
    stream = S.ODataStream(handle, deadline=time.monotonic() + 0.2, max_total_rows=5)
    rows = []
    with pytest.raises(TimeoutError, match="not complete, 2 rows"):
        for batch in stream:
            rows += batch.to_pylist()
    assert len(rows) == 2 and stream.stopped_by == "deadline"
    assert "timeout_sec" in handle.stopped_for[0], "monitoring would have the read as cancelled"


def test_a_page_read_slowly_past_its_deadline_is_an_error():
    stream = S.ODataStream(_SlowHandle(5, last=True), deadline=time.monotonic() + 0.1, max_total_rows=5)
    with pytest.raises(TimeoutError):
        for _ in stream:
            time.sleep(0.06)
    assert stream.stopped_by == "deadline"


def test_a_whole_page_is_no_error_however_late_its_end_is_asked_for():
    stream = S.ODataStream(_SlowHandle(2, last=True), deadline=time.monotonic() + 0.1, max_total_rows=5)
    batches = iter(stream)
    next(batches), next(batches)
    time.sleep(0.15)
    assert list(batches) == [] and stream.stopped_by is None


def test_an_error_before_the_deadline_is_told_as_it_is():
    handle = _SlowHandle(1)
    handle.cancelled.set()
    with pytest.raises(OSError, match="INTERRUPT"):
        list(S.ODataStream(handle, deadline=time.monotonic() + 60))


# --------------------------------------------------------------------------
# Against a live table
# --------------------------------------------------------------------------

@pytest.fixture(scope="module")
def live():
    from supertable.data_writer import DataWriter
    from supertable.redis_catalog import RedisCatalog
    from supertable.super_table import SuperTable

    suffix = uuid.uuid4().hex[:8]
    org = sup = f"odsvc{suffix}"
    table = "orders"
    try:
        SuperTable(super_name=sup, organization=org)
        DataWriter(super_name=sup, organization=org).write(
            role_name=ROLE, simple_name=table,
            data=pl.DataFrame({
                "id": list(range(1, 13)),
                "grp": ["a"] * 6 + ["b"] * 6,
            }).to_arrow(),
            overwrite_columns=[])
        yield org, sup, table
    except Exception as e:
        pytest.skip(f"live stack unavailable ({type(e).__name__}: {str(e)[:90]})")
    finally:
        try:
            RedisCatalog().delete_super_table(org, sup)
        except Exception:
            pass


def _collect(stream):
    rows = []
    for batch in stream:
        rows += batch.to_pylist()
    return rows


def test_stream_yields_arrow_with_schema_and_closes(live):
    org, sup, table = live
    out = {}
    stream = supertable.query_odata_sql_stream(
        organization=org, super_name=sup, sql=f"SELECT * FROM {table}",
        role_name=ROLE, max_total_rows=5, timeout_sec=30, source="odata",
        out=out, cancel_event=threading.Event(),
        expected_effective_policy_fingerprint=None,
    )
    try:
        assert stream.schema is not None
        assert ROWID_COLUMN in stream.schema.names, (
            "the service needs the identity column to build entity keys")
        rows = _collect(stream)
    finally:
        stream.close()
    assert len(rows) == 5, "max_total_rows must bound the read"


def test_out_carries_what_the_service_re_verifies(live):
    """odata_server.py reads exactly these three keys back out."""
    org, sup, table = live
    out = {}
    supertable.query_odata_sql_stream(
        organization=org, super_name=sup, sql=f"SELECT * FROM {table}",
        role_name=ROLE, max_total_rows=1, out=out,
    ).close()
    for key in ("role_policy_fingerprint", "effective_policy_fingerprint",
                "selected_engine"):
        assert out.get(key), f"service reads query_out[{key!r}]"


def test_mismatched_policy_fingerprint_refuses_before_reading(live):
    """Checked BEFORE the read, so a revoked grant cannot leak one row."""
    org, sup, table = live
    with pytest.raises(PermissionError, match="policy changed"):
        supertable.query_odata_sql_stream(
            organization=org, super_name=sup, sql=f"SELECT * FROM {table}",
            role_name=ROLE, max_total_rows=5,
            expected_effective_policy_fingerprint="not-the-current-one",
        )


def test_matching_fingerprint_is_accepted(live):
    org, sup, table = live
    fp = supertable.query_sql_policy_fingerprint(
        org, sup, f"SELECT * FROM {table}", ROLE)
    stream = supertable.query_odata_sql_stream(
        organization=org, super_name=sup, sql=f"SELECT * FROM {table}",
        role_name=ROLE, max_total_rows=2,
        expected_effective_policy_fingerprint=fp["effective_policy_fingerprint"],
    )
    try:
        assert len(_collect(stream)) == 2
    finally:
        stream.close()


def test_keyset_resumption_walks_the_table_once(live):
    """A full feed driven the way the service drives it: order by a
    non-unique column, resume from the boundary, never repeat a row."""
    org, sup, table = live
    sql = f"SELECT * FROM {table} ORDER BY grp ASC"
    seen, boundary, pages = [], None, 0

    while pages < 10:
        stream = supertable.query_odata_sql_stream(
            organization=org, super_name=sup, sql=sql, role_name=ROLE,
            max_total_rows=4, continuation_boundary=boundary,
        )
        try:
            rows = _collect(stream)
        finally:
            stream.close()
        if not rows:
            break
        pages += 1
        seen += [r["id"] for r in rows]
        last = rows[-1]
        boundary = {"version": 1,
                    "order": [{"column": "grp", "direction": "asc",
                               "value": last["grp"]}],
                    "row_identity": last[ROWID_COLUMN]}

    assert sorted(seen) == list(range(1, 13)), seen
    assert len(set(seen)) == len(seen), "a row was served twice"


def test_cancel_event_stops_the_stream(live):
    org, sup, table = live
    cancel = threading.Event()
    cancel.set()                       # already cancelled before the first pull
    stream = supertable.query_odata_sql_stream(
        organization=org, super_name=sup, sql=f"SELECT * FROM {table}",
        role_name=ROLE, cancel_event=cancel,
    )
    try:
        assert _collect(stream) == []
        assert stream.stopped_by == "cancelled"
    finally:
        stream.close()
