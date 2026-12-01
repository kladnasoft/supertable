"""The engine of a test, in a zone the test names.

DuckDB takes its session zone from the process, once, and the library asks
each database it opens which zone that is (``_publish_session_timezone``).  A
test that needs another zone than the process has puts it on every database
the reader opens while the test runs, just before the library asks: so the
reader, its pruner and its estimator all see the zone the engine is in.

    def test_x(monkeypatch):
        engine_in(monkeypatch, "America/Santiago")
        ...                      # reads of this test run in that zone

Undone with the test: ``monkeypatch`` puts the function back, and the
``the_engine_is_given_back`` fixture (ask for it, or use ``in_zone``) lets the
databases of the test go, so the next test's reader opens its own.
"""
from __future__ import annotations

import pytest

from supertable import processing
from supertable.engine import duckdb as engine_duckdb
from supertable.engine import engine_common


def engine_in(monkeypatch, zone: str) -> None:
    """From here to the end of the test, every database the reader opens is
    in *zone*."""
    asks = engine_common._publish_session_timezone

    def in_the_zone_and_then_asked(con) -> None:
        con.execute(f"SET GLOBAL TimeZone='{zone}'")
        asks(con)

    monkeypatch.setattr(engine_common, "_publish_session_timezone", in_the_zone_and_then_asked)
    engine_duckdb.reset_shared_duckdb_state()
    processing.reset_session_timezone()


@pytest.fixture
def the_engine_is_given_back():
    """Before and after a test: no database of another test's zone, and no
    zone the pruner was told of."""
    engine_duckdb.reset_shared_duckdb_state()
    processing.reset_session_timezone()
    yield
    engine_duckdb.reset_shared_duckdb_state()
    processing.reset_session_timezone()
