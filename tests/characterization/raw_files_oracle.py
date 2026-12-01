"""An oracle that is none of the library's reading of a query.

A plain DuckDB connection with one TABLE for each table of a lake: the rows of
the files its snapshot names, less the rows its deletion vector names.  The
tables are made here, from the files themselves; a query put to this
connection is the query as its author wrote it, read by DuckDB and by nothing
else.  What the library answers for the same text is held against it.

Nothing of the read path is used: not the parser, not the views, not the
statement the engine is sent.  From the library come the snapshot (which
files, which vector parts) and nothing more.
"""
from __future__ import annotations

import decimal
import os
import uuid
from typing import Any, Iterable, List, Optional, Sequence, Tuple

import duckdb

import supertable.processing as processing
from supertable.simple_table import SimpleTable
from supertable.super_table import SuperTable

ORG = "kladna-soft"


def _absolute(key: str) -> str:
    return key if os.path.isabs(key) else os.path.join(os.environ["SUPERTABLE_HOME"], key)


def _literal(text: str) -> str:
    return "'" + text.replace("'", "''") + "'"


def _name(text: str) -> str:
    return '"' + text.replace('"', '""') + '"'


def snapshot_of(super_name: str, table: str, organization: str = ORG) -> dict:
    return SimpleTable(SuperTable(super_name, organization), table).get_simple_table_snapshot()[0]


def add_table(con, super_name: str, table: str, as_name: Optional[str] = None,
              schema: Optional[str] = None, organization: str = ORG) -> None:
    """Make *table* of the lake *super_name* a TABLE of *con*, named
    *as_name* (the table's own name by default) in *schema*."""
    snapshot = snapshot_of(super_name, table, organization)
    files = [resource["file"] for resource in snapshot.get("resources") or []]
    parts = processing.tombstone_parts(snapshot.get("tombstone"))
    if not files:
        raise AssertionError(f"oracle: {super_name}.{table} has no files")
    target = _name(as_name or table)
    if schema:
        con.execute(f"CREATE SCHEMA IF NOT EXISTS {_name(schema)}")
        target = f"{_name(schema)}.{target}"

    listed = ", ".join(_literal(_absolute(f)) for f in files)
    raw = f"__raw_{uuid.uuid4().hex[:10]}"
    con.execute(
        f"CREATE TEMP TABLE {raw} AS SELECT *, filename AS __from__ FROM read_parquet("
        f"[{listed}], union_by_name=true, hive_partitioning=false, filename=true)")
    columns = [row[0] for row in con.execute(f"DESCRIBE {raw}").fetchall()]
    kept = ", ".join(_name(c) for c in columns
                     if c not in ("__rowid__", "__timestamp__", "__from__", "filename"))
    if parts and "__rowid__" in columns:
        named = ", ".join(_literal(_absolute(p)) for p in parts)
        home = os.environ["SUPERTABLE_HOME"].rstrip("/") + "/"
        # A row is deleted when the vector names its file and its row id; a
        # pair of a vector written before files were named has no file.
        con.execute(
            f"CREATE TABLE {target} AS SELECT {kept} FROM {raw} r WHERE NOT EXISTS ("
            f"SELECT 1 FROM (SELECT DISTINCT __file__ AS f, __rowid__ AS i "
            f"FROM read_parquet([{named}])) d WHERE d.i = r.__rowid__ AND ("
            f"d.f = r.__from__ OR {_literal(home)} || d.f = r.__from__ "
            f"OR d.f IS NULL OR d.f = ''))")
    else:
        con.execute(f"CREATE TABLE {target} AS SELECT {kept} FROM {raw}")


def oracle(super_name: str, tables: Iterable[str],
           others: Sequence[Tuple[str, str]] = (), organization: str = ORG):
    """A connection holding *tables* of the lake *super_name* under their own
    names, and each ``(lake, table)`` of *others* as ``lake.table``.

    Set up as the library sets up its own: text is compared without regard
    to case.  The time zone is the process's, as the library's is.
    """
    con = duckdb.connect()
    con.execute("PRAGMA default_collation='nocase'")
    for table in tables:
        add_table(con, super_name, table, organization=organization)
    for lake, table in others:
        add_table(con, lake, table, schema=lake, organization=organization)
    return con


def _plain(value: Any) -> Any:
    """A value as both sides give it.  DuckDB hands a whole-number DECIMAL
    (a SUM of integers) over as ``Decimal`` and the reader as ``int``; a list
    is a list to one and may be a tuple to the other."""
    if isinstance(value, decimal.Decimal) and value == value.to_integral_value():
        return int(value)
    if isinstance(value, float):
        return "nan" if value != value else round(value, 9)
    if isinstance(value, (list, tuple)):
        return [_plain(item) for item in value]
    if isinstance(value, dict):
        return {key: _plain(item) for key, item in value.items()}
    return value


def rows_of(relation, ordered: bool = False) -> List[tuple]:
    """The rows of a DuckDB result or of a polars frame, in one shape: plain
    tuples, sorted unless the query pins their order."""
    if hasattr(relation, "fetchall"):
        rows = [tuple(_plain(v) for v in row) for row in relation.fetchall()]
    else:
        rows = [tuple(_plain(v) for v in row) for row in relation.rows()]
    return rows if ordered else sorted(rows, key=repr)


def pins_its_order(sql: str) -> bool:
    """Whether *sql* ends in an ORDER BY of its own (not one in a subquery)."""
    upper = sql.upper()
    return "ORDER BY" in upper and upper.rfind("ORDER BY") > upper.rfind(")")


def names_of(relation) -> List[str]:
    if hasattr(relation, "description"):
        return [column[0] for column in relation.description]
    return list(relation.columns)
