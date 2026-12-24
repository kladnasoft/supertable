"""
A table that holds no float is not held by the float guard.

A file without the current float statistics marker can carry float bounds
that leave rows out, so explicit Spark SQL refuses a read that compares such a
float.  Which columns can be such floats is asked of the statistics
(``processing.uncertified_float_columns``).

DuckDB is not refused: it reads the column through an expression that carries
no bounds.  It used to copy the table into a database of its own for each such
read (M-02); the reads here see to it that nothing is copied any more.

Statistics written by 3.5.9 do not say where a leaf lies: ``payload.key`` is
the field of a struct or a column of that name.  A table with a struct, or a
dotted name, and no float at all was guarded whole for it (N13), and Spark
refused every read with a predicate.  A leaf that
is no float is no float wherever it lies, so such a table is not guarded; a
float leaf that cannot be placed still guards every column.

The real writer and reader run over the hermetic fake Redis on LOCAL storage.
The table is written by this writer and then described as 3.5.9 described it:
statistics without the exact type, resources without the float marker.
"""

from __future__ import annotations

import io
import uuid

import polars as pl
import pytest

from supertable import processing
from supertable.data_reader import DataReader, engine
from supertable.data_writer import DataWriter
from supertable.engine import duckdb as duckdb_engine
from supertable.engine import engine_common
from supertable.engine import float_scan
from supertable.simple_table import SimpleTable
from supertable.super_table import SuperTable

ORG = "kladna-soft"
ROLE = "superadmin"
TABLE = "facts"
FILES = 3
REFUSAL = "Use DuckDB for this read or re-encode files with legacy float statistics."


def _struct(key_type):
    return lambda key: {"k": [key], "payload": pl.Series([{"key": key * 10, "label": f"r{key}"}],
                                                         dtype=pl.Struct({"key": key_type, "label": pl.String}))}


def _dotted(key_type):
    return lambda key: {"k": [key], "a.b": pl.Series([key * 10], dtype=key_type)}


def _struct_beside_a_float(key):
    return {**_struct(pl.Int64)(key), "value": [key + 0.5]}


#: layout -> (the columns of a row, what the guard must take for floats,
#: whether the statistics say where a leaf lies)
LAYOUTS = {
    "struct": (_struct(pl.Int64), (), False),
    "dotted": (_dotted(pl.Int64), (), False),
    "struct_beside_a_float": (_struct_beside_a_float, ("value",), False),
    # The twins that hold a float where the statistics cannot place it: every
    # column stays guarded (``None``).
    "struct_with_a_float": (_struct(pl.Float64), None, False),
    "dotted_float": (_dotted(pl.Float64), None, False),
    # Files of ``e02b658``: an older marker, and statistics that place every
    # leaf.  A field that is no float does not make its struct one.
    "placed_struct": (_struct(pl.Int64), (), True),
    "placed_struct_with_a_float": (_struct(pl.Float64), ("payload",), True),
}


@pytest.fixture
def lake():
    name = f"guard_{uuid.uuid4().hex[:8]}"
    return SuperTable(name, ORG), DataWriter(super_name=name, organization=ORG)


def _older_table(lake, columns, placed=False):
    """Three files of one row each, described as 3.5.9 described its files;
    with *placed*, as ``e02b658`` did: only the float marker is an older one."""
    lake[1].configure_table(ROLE, TABLE, max_memory_chunk_size=1)
    for key in range(FILES):
        lake[1].write(role_name=ROLE, simple_name=TABLE, data=pl.DataFrame(columns(key)), overwrite_columns=[])
    snapshot, path = SimpleTable(lake[0], TABLE).get_simple_table_snapshot()
    for field in ("column_names_checked_at", "files_with_unchecked_column_names"):
        snapshot.pop(field, None)
    for resource in snapshot["resources"]:
        if placed:
            resource["float_statistics"] = "nan_safe_v1"
        else:
            resource.pop("float_statistics", None)
    if not placed:
        stats = processing.load_stats(snapshot["stats_file"], allow_cache=False)
        described = io.BytesIO()
        stats.drop("exact_type").write_parquet(described)
        lake[0].storage.write_bytes(snapshot["stats_file"], described.getvalue())
        processing._STATS_CACHE.clear()
        processing.forget_stats_derived()
    lake[1].catalog.set_leaf_payload_cas(ORG, lake[0].super_name, TABLE, snapshot, path)


@pytest.fixture
def guard(monkeypatch):
    """What the guard was told of each table of a read, and which tables it
    held.  A read by DuckDB does not ask it: it is asked here for one."""
    asked: list = []
    real = float_scan.tables_needing_float_materialization

    def recorded(reflection, parser):
        held = real(reflection, parser)
        asked.append(([snapshot.unsafe_float_columns for snapshot in reflection.supers],
                      sorted(table for _super, table in held)))
        return held

    monkeypatch.setattr(float_scan, "tables_needing_float_materialization", recorded)
    real_stream = duckdb_engine.DuckDBEngine.stream

    def streamed(self, reflection, parser, *args, **kwargs):
        recorded(reflection, parser)
        return real_stream(self, reflection, parser, *args, **kwargs)

    def copied(*_args, **_kwargs):
        pytest.fail("the table was copied")

    monkeypatch.setattr(duckdb_engine.DuckDBEngine, "stream", streamed)
    monkeypatch.setattr(engine_common, "create_reflection_table", copied)
    return asked


def _execute(lake, query, engine_):
    return DataReader(super_name=lake[0].super_name, organization=ORG, query=query).execute(
        role_name=ROLE, engine=engine_)


QUERIES = (
    (f"SELECT k FROM {TABLE} WHERE k = 1", [(1,)]),
    (f"SELECT count(*) FROM {TABLE} WHERE k >= 1", [(2,)]),
)


@pytest.mark.parametrize("layout", list(LAYOUTS))
def test_only_a_float_the_statistics_cannot_place_guards_every_column(lake, guard, layout):
    columns, floats, placed = LAYOUTS[layout]
    _older_table(lake, columns, placed)
    # Neither query names a float: only a table guarded whole is held for them.
    held = [TABLE] if floats is None else []
    for query, rows in QUERIES:
        guard.clear()
        frame, status, message = _execute(lake, query, engine.DUCKDB)
        assert str(status).split(".")[-1] == "OK", message
        assert frame.rows() == rows
        assert guard == [([floats], held)]


@pytest.mark.parametrize("layout", list(LAYOUTS))
def test_spark_is_refused_only_what_the_guard_holds(lake, guard, layout):
    columns, floats, placed = LAYOUTS[layout]
    _older_table(lake, columns, placed)
    for query, _rows in QUERIES:
        guard.clear()
        frame, status, message = _execute(lake, query, engine.SPARK_SQL)
        if "struct" in layout:
            # KIMI-02 deliberately routes declared nested results to DuckDB
            # before the legacy float guard. This is not a Spark escape: Spark
            # cannot preserve these result values at all.
            assert str(status).split(".")[-1] == "OK", message
            assert frame.rows() == _rows
            assert guard == [([floats], [TABLE] if floats is None else [])]
            continue
        # No Spark cluster is registered here: a read that is let through
        # fails at looking for one, which is as far as it can get.
        assert str(status).split(".")[-1] == "ERROR"
        assert guard and guard[0][0] == [floats]
        if floats is None:
            assert message == REFUSAL
        else:
            assert "No active Spark cluster" in message


def test_a_float_that_is_placed_is_guarded_by_name(lake, guard):
    _older_table(lake, _struct_beside_a_float)
    frame, status, message = _execute(lake, f"SELECT k FROM {TABLE} WHERE value > 1", engine.DUCKDB)
    assert str(status).split(".")[-1] == "OK", message
    assert sorted(frame.rows()) == [(1,), (2,)]
    assert guard == [([("value",)], [TABLE])]
    frame, status, message = _execute(lake, f"SELECT k FROM {TABLE} WHERE value > 1", engine.SPARK_SQL)
    assert str(status).split(".")[-1] == "OK", message
    assert sorted(frame.rows()) == [(1,), (2,)]
    # Both the DuckDB read and the nested-forced-Spark read compute the same
    # named-float guard; the latter then deliberately falls back to DuckDB.
    assert guard == [([("value",)], [TABLE])] * 2
