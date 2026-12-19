"""A damaged chunk past a file's first rows, read under a row filter, is a file error.

A role held to some rows of a table reads a column whose chunk is damaged in
the file's last row group.  The read cannot be answered; what it is told has
to be the library's own words.  DuckDB's own text for it names the data file
by its absolute path, and it reached the role whenever the damage lay past
the rows DuckDB reads before it hands the first of them on: the error is
then raised under the Arrow reader, as a builtin ``OSError`` and not as a
``duckdb.Error`` (``test_a_source_that_fails_while_it_is_drained_is_a_file_error``).

The data file here has three row groups and the engine one thread, so that
the row groups are read in their order, and each group is larger than what
DuckDB reads ahead of the first rows it hands on (its streaming buffer): the
damage in the last group is then always met while the rows are handed on.
"""

import dataclasses
import os
from hashlib import sha256
from io import BytesIO
from uuid import uuid4

import polars as pl
import pyarrow.parquet as pq
import pytest

from supertable import processing
from supertable.config.settings import settings as real_settings
from supertable.data_reader import DataReader, Status, engine, query_sql
from supertable.data_writer import DataWriter
from supertable.engine import duckdb as engine_duckdb
from supertable.engine import engine_common
from supertable.rbac.role_manager import RoleManager
from supertable.super_table import SuperTable

ORG = "kladna-soft"
ADMIN = "superadmin"
GROUP = 50_000
ROWS = 3 * GROUP
FILE_ERROR = "Could not read the data files for table alias 'text_data'."


@pytest.fixture
def damaged(monkeypatch):
    """(lake, the damaged file's path as the snapshot names it)."""
    # The per-query engine configuration reads the environment again.
    monkeypatch.setenv("SUPERTABLE_DUCKDB_THREADS", "1")
    one_thread = dataclasses.replace(real_settings, SUPERTABLE_DUCKDB_THREADS="1")
    monkeypatch.setattr(engine_common, "settings", one_thread)
    monkeypatch.setattr(engine_duckdb, "settings", one_thread)
    monkeypatch.setattr(processing, "_PARQUET_ROW_GROUP_SIZE", GROUP)
    engine_duckdb.reset_shared_duckdb_state()
    lake = f"damaged_{uuid4().hex[:8]}"
    SuperTable(lake, ORG)
    writer = DataWriter(lake, ORG)
    writer.write(ADMIN, "text_data", pl.DataFrame({
        "id": range(ROWS),
        "txt": [sha256(str(key).encode()).hexdigest()[:40] for key in range(ROWS)],
        "region": ["north", "south"] * (ROWS // 2),
    }), [])
    RoleManager(lake, ORG, actor_role_name=ADMIN).create_role({"role": "reader", "role_name": "north", "tables": {
        "text_data": {"filters": [{"region": {"operation": "=", "type": "value", "value": "north"}}]},
    }})
    frame, status, message = DataReader(lake, ORG, "SELECT max(length(txt)) FROM text_data").execute(
        "north", engine=engine.DUCKDB)
    assert status is Status.OK and frame.rows() == [(40,)], message

    resource, = writer.catalog.get_leaf(ORG, lake, "text_data")["payload"]["resources"]
    path = resource["file"]
    storage = writer.super_table.storage
    data = bytearray(storage.read_bytes(path))
    footer = pq.read_metadata(BytesIO(data))
    assert footer.num_row_groups == 3
    last = footer.row_group(2)
    chunk = next(last.column(at) for at in range(last.num_columns) if last.column(at).path_in_schema == "txt")
    start = chunk.dictionary_page_offset or chunk.data_page_offset
    first, end = start + chunk.total_compressed_size // 4, start + chunk.total_compressed_size * 3 // 4
    data[first:end] = bytes(end - first)
    assert pq.read_metadata(BytesIO(data)).num_rows == ROWS
    storage.write_bytes(path, bytes(data))
    yield lake, path
    engine_duckdb.reset_shared_duckdb_state()


def failure_of(lake, sql, route):
    """The text the caller is given for a read that fails."""
    if route == "execute":
        frame, status, message = DataReader(lake, ORG, sql).execute("north", engine=engine.DUCKDB)
        assert status is Status.ERROR and frame.is_empty()
        return message
    with pytest.raises(Exception) as raised:
        if route == "stream":
            with DataReader(lake, ORG, sql).stream("north", engine=engine.DUCKDB) as handle:
                list(handle.batches())
        else:
            query_sql(ORG, lake, sql, 1000, engine.DUCKDB, "north")
    return str(raised.value)


@pytest.mark.parametrize("sql", [
    "SELECT max(length(txt)) FROM text_data",
    "SELECT count(*) FROM text_data WHERE txt LIKE '%ab%'",
])
def test_the_role_is_told_the_files_could_not_be_read_and_nothing_of_the_engines(damaged, sql):
    lake, path = damaged
    home = os.environ["SUPERTABLE_HOME"]
    for route in ("execute", "stream", "query_sql"):
        message = failure_of(lake, sql, route)
        assert message.endswith(FILE_ERROR), (route, message)
        assert message.removesuffix(FILE_ERROR) in ("", "stream failed: ", "Query execution failed: "), (route, message)
        for told in (home, path, os.path.basename(path), ".parquet", "Interrupt", "SUPERTABLE_HOME", "IO Error", "/"):
            assert told not in message, (route, message)


def test_a_read_that_needs_no_damaged_value_is_answered(damaged):
    lake, _path = damaged
    frame, status, message = DataReader(lake, ORG, "SELECT sum(id) FROM text_data").execute(
        "north", engine=engine.DUCKDB)
    assert status is Status.OK, message
    assert frame.rows() == [(sum(range(0, ROWS, 2)),)]


@pytest.mark.parametrize("route", ["execute", "stream", "schema", "query_sql"])
def test_damage_on_an_unfiltered_read_is_reported_without_the_path(damaged, route):
    lake, path = damaged
    sql = "SELECT txt, CAST(id AS DECIMAL(20,0)) AS wide FROM text_data"
    reader = DataReader(lake, ORG, sql)
    if route == "execute":
        frame, status, message = reader.execute(ADMIN, engine=engine.DUCKDB)
        assert status is Status.ERROR and frame.is_empty()
    else:
        with pytest.raises(Exception) as failed:
            if route == "query_sql":
                query_sql(ORG, lake, sql, ROWS + 1, engine.DUCKDB, ADMIN)
            else:
                size = ROWS + 1 if route == "schema" else 8192
                with reader.stream(ADMIN, engine=engine.DUCKDB, batch_rows=size) as handle:
                    if route == "schema":
                        _ = handle.schema
                    list(handle.batches())
        message = str(failed.value)
    for text in (path, lake, "SUPERTABLE_HOME", "/", ".parquet", "IO Error"):
        assert text not in message
    assert "data files" in message
    frame, status, message = DataReader(lake, ORG, "SELECT sum(id) FROM text_data").execute(
        ADMIN, engine=engine.DUCKDB)
    assert status is Status.OK and frame.rows() == [(sum(range(ROWS)),)], message
