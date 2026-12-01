"""
Two tables never share a view, and two reads never share one either.

The engine reads a table through views it names from a hash of the table's
SuperTable, name, version and columns (``st_<hash>``).

  * The four were joined with ``_``, which the names hold themselves:
    ``sales`` + ``eu_orders`` and ``sales_eu`` + ``orders`` were one text and
    one name.  A query of both tables then read one of them under both names
    wherever the first view was not kept on the connection: with files named
    by URL (every object store), with ``SUPERTABLE_DUCKDB_MATERIALIZE=table``,
    and with the kept views off.
  * Where the deletion vector has to be read from an object store, the
    reflection is a view of its own, and it went by the bare hashed name.  A
    second read of the same table, version and columns has that name too: on
    one database it replaced the view (``CREATE OR REPLACE``) with one of its
    own files, and the first read answered from those.

The names are hashed whole now, and no view of a query is made under a name
that query has given already, whatever the hash.  The second half is pinned
here with the hash forced to one value for every table, which no fix of the
hash can pass.

The real writer and reader run over the hermetic fake Redis.  An object
store is stood in for by ``file://`` URLs: what the engine looks at is
whether a path is a URL.
"""
from __future__ import annotations

import dataclasses
import os
import threading
import uuid

import polars as pl
import pytest

from supertable.config.settings import settings as real_settings
from supertable.data_reader import DataReader, engine
from supertable.data_writer import DataWriter
from supertable.engine import duckdb as engine_duckdb
from supertable.engine import engine_common
from supertable.storage.local_storage import LocalStorage
from supertable.super_table import SuperTable
from tests.characterization.raw_files_oracle import ORG, rows_of

ROLE = "superadmin"
EXPECTED = [(1, 10, 777), (2, 20, 888)]


@pytest.fixture(autouse=True)
def _a_database_of_its_own():
    engine_duckdb.reset_shared_duckdb_state()
    yield
    engine_duckdb.reset_shared_duckdb_state()


def _settings(monkeypatch, **changed):
    replaced = dataclasses.replace(real_settings, **changed)
    monkeypatch.setattr(engine_common, "settings", replaced)
    monkeypatch.setattr(engine_duckdb, "settings", replaced)


def _files_by_url(monkeypatch):
    home = os.environ["SUPERTABLE_HOME"]
    monkeypatch.setattr(
        LocalStorage, "to_duckdb_path",
        lambda self, key: key if "://" in key else "file://" + (
            key if os.path.isabs(key) else os.path.join(home, key)),
        raising=False)


VARIANTS = {
    "local files, views kept": lambda mp: None,
    "files by URL": lambda mp: (_settings(mp, SUPERTABLE_DUCKDB_FILE_ACCESS_LOCK=False),
                                _files_by_url(mp)),
    "materialised": lambda mp: _settings(mp, SUPERTABLE_DUCKDB_MATERIALIZE="table"),
    "no view kept": lambda mp: _settings(mp, SUPERTABLE_DUCKDB_VIEW_CACHE_MAX=0),
    "vector not kept": lambda mp: _settings(mp, SUPERTABLE_DUCKDB_TOMBSTONE_CACHE_MAX_PER_TABLE=0),
}


def write(sup, table, data, **options):
    SuperTable(sup, ORG)
    DataWriter(super_name=sup, organization=ORG).write(
        role_name=ROLE, simple_name=table, data=pl.DataFrame(data),
        overwrite_columns=["k"], **options)


def read(sup, sql):
    frame, status, message = DataReader(super_name=sup, organization=ORG, query=sql).execute(
        role_name=ROLE, engine=engine.DUCKDB)
    assert str(status).endswith("OK"), f"{message} :: {sql}"
    return frame


def two_lakes():
    """``<a>.eu_orders`` and ``<a>_eu.orders``: one text when joined with ``_``."""
    a = f"sales{uuid.uuid4().hex[:8]}"
    b = f"{a}_eu"
    write(a, "eu_orders", {"k": [1, 2], "v": [10, 20]})
    write(b, "orders", {"k": [1, 2], "v": [777, 888]})
    sql = (f"SELECT p.k, p.v AS from_a, q.v AS from_b FROM {a}.eu_orders p "
           f"JOIN {b}.orders q ON p.k = q.k ORDER BY p.k")
    return a, b, sql


def test_the_two_names_are_not_one_any_more():
    assert engine_common.hashed_table_name("sales", "eu_orders", 1, None) != \
        engine_common.hashed_table_name("sales_eu", "orders", 1, None)
    assert engine_common.hashed_table_name("s", "t_1", 2, ["a"]) != \
        engine_common.hashed_table_name("s_t", "1", 2, ["a"])
    # and it is still one name for one table, however its columns are listed
    assert engine_common.hashed_table_name("s", "t", 1, ["b", "a"]) == \
        engine_common.hashed_table_name("s", "t", 1, ["a", "b"])


@pytest.mark.parametrize("variant", sorted(VARIANTS))
def test_two_lakes_whose_names_run_together(variant, monkeypatch):
    VARIANTS[variant](monkeypatch)
    a, _b, sql = two_lakes()
    assert rows_of(read(a, sql), ordered=True) == EXPECTED
    assert rows_of(read(a, sql), ordered=True) == EXPECTED      # and read again


@pytest.mark.parametrize("variant", sorted(VARIANTS))
def test_two_tables_under_one_hashed_name(variant, monkeypatch):
    """Whatever the hash gives: here it gives every table the same name."""
    VARIANTS[variant](monkeypatch)
    monkeypatch.setattr(engine_duckdb, "hashed_table_name",
                        lambda *args, **kwargs: "st_0123456789abcdef")
    a, _b, sql = two_lakes()
    write(a, "third", {"k": [1, 2], "v": [5, 6]})
    write(a, "eu_orders", {"k": [7]}, delete_only=True)     # a vector on one of them
    assert rows_of(read(a, sql), ordered=True) == EXPECTED
    three = (f"SELECT p.k, p.v, q.v, r.v FROM {a}.eu_orders p JOIN {a}_eu.orders q ON p.k = q.k "
             f"JOIN third r ON r.k = p.k ORDER BY p.k")
    assert rows_of(read(a, three), ordered=True) == [(1, 10, 777, 5), (2, 20, 888, 6)]
    # the same table twice is one view, and that is still right
    twice = f"SELECT x.k, x.v, y.v FROM {a}.eu_orders x JOIN {a}.eu_orders y ON x.k = y.k ORDER BY 1"
    assert rows_of(read(a, twice), ordered=True) == [(1, 10, 10), (2, 20, 20)]


@pytest.mark.parametrize("vector_tables_kept", [0, 4])
def test_two_reads_of_one_table_on_one_database(vector_tables_kept, monkeypatch):
    """Both reads have made their views before either runs its query, on one
    database, of the same table, version and columns, and of other files
    (another WHERE).  Each has to answer from its own."""
    _settings(monkeypatch, SUPERTABLE_DUCKDB_FILE_ACCESS_LOCK=False,
              SUPERTABLE_DUCKDB_POOL_MAX=1,
              SUPERTABLE_DUCKDB_TOMBSTONE_CACHE_MAX_PER_TABLE=vector_tables_kept)
    _files_by_url(monkeypatch)
    sup = f"two_{uuid.uuid4().hex[:10]}"
    write(sup, "t", {"k": list(range(0, 10)), "v": ["low"] * 10})
    write(sup, "t", {"k": list(range(100, 110)), "v": ["high"] * 10})
    write(sup, "t", {"k": [5]}, delete_only=True)
    queries = {"A": "SELECT k FROM t WHERE k < 50", "B": "SELECT k FROM t WHERE k > 50"}
    expected = {"A": [0, 1, 2, 3, 4, 6, 7, 8, 9], "B": list(range(100, 110))}
    for name, sql in queries.items():
        assert sorted(read(sup, sql)["k"].to_list()) == expected[name]
    engine_duckdb.reset_shared_duckdb_state()

    held = {name: threading.Event() for name in queries}
    reached = {name: threading.Event() for name in queries}
    real_debug = engine_duckdb.logger.debug

    def debug(message, *args, **kwargs):
        name = threading.current_thread().name
        if "[duckdb.stream]" in str(message) and name in held:
            reached[name].set()              # the views are made, the query not yet run
            held[name].wait(30)
        return real_debug(message, *args, **kwargs)

    monkeypatch.setattr(engine_duckdb.logger, "debug", debug)
    answered = {}

    def run(name):
        frame, status, message = DataReader(
            super_name=sup, organization=ORG, query=queries[name]).execute(
            role_name=ROLE, engine=engine.DUCKDB)
        answered[name] = (sorted(frame["k"].to_list()) if str(status).endswith("OK")
                          else f"ERROR {message}")

    threads = {name: threading.Thread(target=run, args=(name,), name=name) for name in queries}
    threads["A"].start()
    assert reached["A"].wait(30)
    threads["B"].start()
    assert reached["B"].wait(30)
    held["A"].set()
    threads["A"].join(30)
    held["B"].set()
    threads["B"].join(30)
    assert answered == expected
