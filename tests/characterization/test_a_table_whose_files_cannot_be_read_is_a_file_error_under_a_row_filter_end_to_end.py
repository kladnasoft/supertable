"""A table whose files cannot be read is a file error under a row filter, wherever the read meets it.

A read held to some rows of a table by a row filter, a role's or a share's,
is told in the library's words when the table's files cannot be read:
``Could not read the data files for table alias '<table>'.``  The copy of
the permitted rows said so already (``_materialize_row_policy``).  The
set-up before the copy, which opens the files to make the table's view, did
not: a data file that is gone, a data file that has lost its footer, and,
with ``SUPERTABLE_DUCKDB_MATERIALIZE=table``, a damaged column chunk (that
set-up reads the files whole) gave the caller DuckDB's own text, with the
absolute path of the lake.

The same protection applies to callers with no row filter.
"""

import dataclasses
from hashlib import sha256
from io import BytesIO
from uuid import uuid4

import polars as pl
import pyarrow.parquet as pq
import pytest

from supertable.config.settings import settings
from supertable.data_reader import DataReader, Status, engine, query_sql
from supertable.data_writer import DataWriter
from supertable.engine import duckdb as engine_duckdb
from supertable.engine import engine_common
from supertable.rbac.role_manager import RoleManager
from supertable.redis_catalog import RedisCatalog
from supertable.super_table import SuperTable

ORG = "kladna-soft"
ADMIN = "superadmin"
EU = [{"region": {"operation": "=", "type": "value", "value": "eu"}}]
#: principal -> (who reads, the table it reads)
PRINCIPALS = {"a role's filter": ("eu", "by_role"), "a share's filter": (ADMIN, "by_share")}
STATEMENTS = ("SELECT count(*) AS n FROM {t}", "SELECT sum(v) AS s FROM {t}", "SELECT k FROM {t} LIMIT 2")
PREFIXES = ("", "stream failed: ", "Query execution failed: ")


@pytest.fixture(autouse=True)
def _fresh_engine():
    engine_duckdb.reset_shared_duckdb_state()
    yield
    engine_duckdb.reset_shared_duckdb_state()


def _lake(tables, frames):
    """A lake with *tables*, each written from *frames* one write a file, a
    role ``eu`` with a row filter on ``by_role`` and a share's row filter on
    ``by_share``."""
    name = f"unread_{uuid4().hex[:8]}"
    SuperTable(name, ORG)
    writer = DataWriter(name, ORG)
    for table in tables:
        for frame in frames:
            writer.write(ADMIN, table, frame, [])
    RoleManager(name, ORG, actor_role_name=ADMIN).create_role({
        "role": "reader", "role_name": "eu", "tables": {"by_role": {"filters": EU}},
    })
    catalog = RedisCatalog()
    leaf = catalog.get_leaf(ORG, name, "by_share")
    catalog.set_leaf_payload_cas(ORG, name, "by_share", {**leaf["payload"], "_row_filter": "region = 'eu'"}, leaf["path"])
    return name, writer


def _files(writer, lake, table):
    return sorted(resource["file"] for resource in writer.catalog.get_leaf(ORG, lake, table)["payload"]["resources"])


def failure_of(lake, sql, role, route):
    """The text a read that fails is given."""
    if route == "execute":
        frame, status, message = DataReader(lake, ORG, sql).execute(role, engine=engine.DUCKDB)
        assert status is Status.ERROR and frame.is_empty(), (route, sql)
        return message
    with pytest.raises(Exception) as raised:
        if route == "stream":
            with DataReader(lake, ORG, sql).stream(role, engine=engine.DUCKDB) as handle:
                list(handle.batches())
        else:
            query_sql(ORG, lake, sql, 1000, engine.DUCKDB, role)
    return str(raised.value)


def _told_in_the_librarys_words(message, table):
    assert all(word not in message for word in ("SUPERTABLE_HOME", "IO Error", "/", "://", ".parquet"))
    told = f"Could not read the data files for table alias '{table}'."
    return message.endswith(told) and message.removesuffix(told) in PREFIXES


@pytest.fixture(params=["a data file is gone", "a data file has lost its footer"])
def broken(request):
    frames = [pl.DataFrame({"k": [part * 10 + i for i in range(10)], "region": ["eu", "us"] * 5, "v": list(range(10))})
              for part in range(3)]
    lake, writer = _lake(("by_role", "by_share", "unfiltered"), frames)
    storage = writer.super_table.storage
    for table in ("by_role", "by_share", "unfiltered"):
        victim = _files(writer, lake, table)[1]
        if request.param == "a data file is gone":
            storage.delete(victim)
        else:
            data = storage.read_bytes(victim)
            storage.write_bytes(victim, data[:-200])
    return lake


@pytest.mark.parametrize("principal", PRINCIPALS)
def test_a_caller_held_to_some_rows_is_told_the_files_could_not_be_read(broken, principal):
    role, table = PRINCIPALS[principal]
    for sql in STATEMENTS:
        for route in ("execute", "stream", "query_sql"):
            message = failure_of(broken, sql.format(t=table), role, route)
            assert _told_in_the_librarys_words(message, table), (route, sql, message)
            assert broken not in message and ".parquet" not in message, (route, sql, message)


def test_a_caller_no_row_filter_holds_is_told_what_duckdb_says(broken):
    """Keep the cause visible to the admin without disclosing storage details."""
    for sql in STATEMENTS:
        for route in ("execute", "stream", "query_sql"):
            message = failure_of(broken, sql.format(t="unfiltered"), ADMIN, route)
            assert _told_in_the_librarys_words(message, "unfiltered"), (route, sql, message)
            assert broken not in message and ".parquet" not in message, (route, sql, message)


def test_a_damaged_chunk_read_whole_in_the_set_up_is_a_file_error(monkeypatch):
    """``SUPERTABLE_DUCKDB_MATERIALIZE=table`` copies the table's files into a
    table before the row filter is applied, so a damaged chunk fails there."""
    monkeypatch.setattr(engine_common, "settings",
                        dataclasses.replace(settings, SUPERTABLE_DUCKDB_MATERIALIZE="table"))
    size = 5_000
    frame = pl.DataFrame({
        "k": range(size),
        "txt": [sha256(str(key).encode()).hexdigest() for key in range(size)],
        "region": ["eu", "us"] * (size // 2),
        "v": range(size),
    })
    lake, writer = _lake(("by_role", "by_share", "unfiltered"), [frame])
    sql = "SELECT max(length(txt)) AS m FROM {t}"
    assert DataReader(lake, ORG, sql.format(t="by_role")).execute("eu", engine=engine.DUCKDB)[0].rows() == [(64,)]
    storage = writer.super_table.storage
    for table in ("by_role", "by_share", "unfiltered"):
        path, = _files(writer, lake, table)
        data = bytearray(storage.read_bytes(path))
        group = pq.read_metadata(BytesIO(data)).row_group(0)
        column = next(group.column(at) for at in range(group.num_columns) if group.column(at).path_in_schema == "txt")
        start = column.dictionary_page_offset or column.data_page_offset
        first, last = start + column.total_compressed_size // 4, start + column.total_compressed_size * 3 // 4
        data[first:last] = bytes(last - first)
        assert pq.read_metadata(BytesIO(data)).num_rows == size
        storage.write_bytes(path, bytes(data))
    for principal, (role, table) in PRINCIPALS.items():
        for route in ("execute", "stream", "query_sql"):
            message = failure_of(lake, sql.format(t=table), role, route)
            assert _told_in_the_librarys_words(message, table), (principal, route, message)
            assert lake not in message, (principal, route, message)
    message = failure_of(lake, sql.format(t="unfiltered"), ADMIN, "execute")
    assert _told_in_the_librarys_words(message, "unfiltered") and lake not in message, message
