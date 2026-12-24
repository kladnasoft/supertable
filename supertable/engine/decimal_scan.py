"""Read files that hold a column as different types one type at a time.

DuckDB gives a column of several files one type that each file is cast to.
That type does not always hold what the files hold: a FLOAT beside whole
numbers or decimals makes them FLOATs of 24 bits, a timestamp without a zone
beside one with a zone is taken for local time of the reader, nanoseconds do
not reach the year 9999, and decimals can lose their scale.  The files of one
type are therefore scanned together and cast where they are read, before the
rows are put together (``engine_common.files_scanned``):

  * decimals to the greatest scale of them;
  * a FLOAT beside whole numbers of more than 16 bits or decimals to DOUBLE;
  * a date, or a timestamp without a zone, beside one with a zone to the
    moment it is in UTC;
  * nanoseconds beside a moment they do not reach to microseconds, which is
    an error where that would cut a value;
  * a column without a single value in the files of one type to no type.

One type is cast wherever it is, in a table of a single file too: a time of
day that its file marks as one in UTC.  DuckDB reads it as TIME WITH TIME
ZONE, and a time of day is stored without an offset (``_Leaf.marked``).

``row_filter_scan`` puts the row filter of a role or a share into the same
scans where a comparison with the common type would let other rows through.
"""

from __future__ import annotations

import json
import re
from collections import OrderedDict, defaultdict
from dataclasses import dataclass, replace
from functools import lru_cache
from threading import Lock

import duckdb

from supertable.engine.engine_common import quote_identifier, read_vector_parts_with_presign_retry
from supertable.processing import KIND_EMPTY, KIND_FAR, KIND_NOTE, KIND_WIDE, is_time_marked_utc
from supertable.utils.helper import fold_column_name


_DECIMAL = re.compile(r"(?:^| )DECIMAL\((\d+),\s*(\d+)\)$")
_INTEGER = re.compile(r"INT(?:32|64)(?: INT\(\d+,(?:un)?signed\))?")
_SMALL_INTEGER = re.compile(r"INT32 INT\((?:8|16),(?:un)?signed\)|u?(?:tiny|small)int", re.IGNORECASE)
#: DuckDB's names of the types the statistics name by what a file says.
_NAMED_KINDS = {
    "float": "float", "double": "double", "date": "local", "timestamp": "local", "timestamp_s": "local",
    "timestamp_ms": "local", "timestamp_ns": "nanoseconds", "timestamp with time zone": "zoned",
    "varchar": "text", "blob": "bytes",
}
_INTEGER_TYPES = {
    "tinyint", "smallint", "integer", "bigint", "hugeint",
    "utinyint", "usmallint", "uinteger", "ubigint", "uhugeint",
}


@dataclass(frozen=True)
class _Leaf:
    path: tuple
    type_name: str
    decimal: tuple[int, int] | None = None
    integer: bool = False
    #: What the statistics say of its values (``processing.KIND_NOTE``).
    note: str = ""

    @property
    def kind(self) -> str:
        """How it stands beside other types; ``""`` where that is not ours."""
        if self.note == KIND_EMPTY:
            return "empty"
        if self.decimal is not None:
            return "decimal"
        if self.integer:
            return "small" if _SMALL_INTEGER.fullmatch(self.type_name) else "integer"
        text = self.type_name
        if text == "FLOAT" or text.endswith(" FLOAT16"):
            return "float"
        if text == "DOUBLE":
            return "double"
        if " TIMESTAMP(" in text:
            return "zoned" if ",utc)" in text else "nanoseconds" if "(nanoseconds," in text else "local"
        if text.endswith(" DATE"):
            return "local"
        if text.endswith((" UNKNOWN", " NULL")):
            return "empty"
        if text.startswith("BYTE_ARRAY"):
            return "bytes" if text == "BYTE_ARRAY" else "text"
        return _NAMED_KINDS.get(text.casefold(), text)

    @property
    def marked(self) -> bool:
        """Whether it is a time of day that is read with an offset for the mark
        ``isAdjustedToUTC`` alone (``processing.is_time_marked_utc``)."""
        return self.type_name.upper() == "TIME WITH TIME ZONE" or is_time_marked_utc(self.type_name)


class _Layout(tuple):
    """The leaves of a file, hashed once for all the files that share them:
    a table can have thousands of files, and a read asks this of each."""

    def __hash__(self):
        try:
            return self._hash
        except AttributeError:
            self._hash = tuple.__hash__(self)
            return self._hash


_SCHEMAS: OrderedDict[tuple, tuple[_Leaf, ...]] = OrderedDict()
_SCHEMA_LOCK = Lock()


@lru_cache(maxsize=1024)
def _recorded_leaves(records) -> tuple[_Leaf, ...] | None:
    leaves = []
    for name, _, _, exact in records:
        if not exact:
            return None
        physical, _, nested = exact.partition(" in ")
        physical, _, note = physical.partition(KIND_NOTE)
        if not physical:
            return None
        try:
            path = tuple(json.loads(nested)) if nested else (name,)
        except (ValueError, TypeError):
            return None
        if not path or not isinstance(path[0], str) or any(
                not isinstance(part, (str, int)) for part in path):
            return None
        decimal = _DECIMAL.search(physical)
        leaves.append(_Leaf(path, physical,
                            (int(decimal[1]), int(decimal[2])) if decimal else None,
                            bool(_INTEGER.fullmatch(physical)), note))
    return _Layout(leaves)


@lru_cache(maxsize=1024)
def _with_notes(leaves, records) -> tuple[_Leaf, ...]:
    """*leaves*, taken from a footer, with what the statistics' *records*
    say of their values.  Nothing says it of a file without records: its
    whole numbers may be ones a DOUBLE rounds."""
    notes = {}
    for name, _, _, exact in records or ():
        text, _, nested = exact.partition(" in ")
        if not nested:
            notes[fold_column_name(name)] = text.partition(KIND_NOTE)[2]
    return _Layout(
        replace(leaf, note=notes[fold_column_name(leaf.path[0])])
        if len(leaf.path) == 1 and fold_column_name(leaf.path[0]) in notes
        else replace(leaf, note=KIND_WIDE) if leaf.kind == "integer" else leaf
        for leaf in leaves)


@lru_cache(maxsize=1024)
def _one_of(layout: _Layout) -> _Layout:
    """*layout*, as the one object that files of equal layouts share."""
    return layout


def _schema_leaves(kind, path) -> tuple[_Leaf, ...]:
    name = kind.id
    if name in {"list", "array"}:
        return _schema_leaves(kind.children[0][1], (*path, 0))
    if name == "struct":
        return tuple(leaf for field, child in kind.children
                     for leaf in _schema_leaves(child, (*path, field)))
    if name == "map":
        return tuple(leaf for position, (_field, child) in enumerate(kind.children, 1)
                     for leaf in _schema_leaves(child, (*path, position)))
    if name == "decimal":
        details = dict(kind.children)
        return (_Leaf(path, str(kind), (details["precision"], details["scale"])),)
    return (_Leaf(path, str(kind), integer=name in _INTEGER_TYPES),)


def _describe(con, storage, missing, *, presigned: bool, log_prefix: str):
    found = {}
    with _SCHEMA_LOCK:
        unseen = {}
        for path, key in missing.items():
            cache_key = (getattr(storage, "endpoint", None), path, key)
            if cache_key in _SCHEMAS:
                _SCHEMAS.move_to_end(cache_key)
                found[path] = _SCHEMAS[cache_key]
            else:
                unseen[path] = cache_key
    if not unseen:
        return found

    #: What a file's schema says -> its leaves: a nested one is bound to
    #: learn them, which is done once for the files that are alike.
    bound = {}

    def describe(paths):
        pairs = list(zip(unseen, paths))
        for start in range(0, len(pairs), 128):
            batch = pairs[start:start + 128]
            layouts = defaultdict(list)
            try:
                rows = con.execute(
                    "SELECT file_name, name, num_children, duckdb_type, type, type_length, repetition_type, "
                    "converted_type, scale, precision, logical_type FROM parquet_schema(?)",
                    [[actual for _, actual in batch]],
                ).fetchall()
                for actual, *told in rows:
                    layouts[actual].append(tuple(told))
            except duckdb.BinderException:
                # Some older DuckDB builds do not expose the flat type.
                pass
            for path, actual in batch:
                rows = tuple(layouts[actual])
                if rows and rows in bound:
                    found[path] = bound[rows]
                    continue
                leaves = rows[1:]
                if (rows and rows[0][1] == len(leaves)
                        and all(not row[1] and row[2] for row in leaves)
                        and len({fold_column_name(row[0]) for row in leaves}) == len(leaves)):
                    flat = []
                    for name, _, kind, *_ in leaves:
                        matched = _DECIMAL.search(kind)
                        decimal = (int(matched[1]), int(matched[2])) if matched else None
                        flat.append(_Leaf((name,), kind, decimal, kind.casefold() in _INTEGER_TYPES))
                    layout = _Layout(flat)
                else:
                    relation = con.from_parquet(actual, hive_partitioning=False)
                    layout = _Layout(leaf for name, kind in zip(relation.columns, relation.types)
                                     for leaf in _schema_leaves(kind, (name,)))
                found[path] = bound[rows] = _one_of(layout)

    read_vector_parts_with_presign_retry(
        con, storage, list(unseen), describe, presigned=presigned,
        what="decimal file schemas", log_prefix=log_prefix,
    )
    with _SCHEMA_LOCK:
        for path, cache_key in unseen.items():
            _SCHEMAS[cache_key] = found[path]
            _SCHEMAS.move_to_end(cache_key)
        while len(_SCHEMAS) > 65536:
            _SCHEMAS.popitem(last=False)
    return found


def _canonical(path):
    return tuple(fold_column_name(step) if isinstance(step, str) else step for step in path)


def _target_scales(layouts, columns):
    holders = defaultdict(set)
    for fields in set(layouts):
        for leaf in fields:
            path = _canonical(leaf.path)
            if (columns is None or path[0] in columns) and leaf.kind != "empty":
                holders[path].add((leaf.decimal, leaf.integer))
    result = {}
    for path, types in holders.items():
        if any(decimal is None and not integer for decimal, integer in types):
            continue
        decimals = [decimal for decimal, _ in types if decimal is not None]
        scales = {scale for _, scale in decimals}
        if len(scales) < 2:
            continue
        scale = max(scales)
        # Integer promotions before the decimal may consume the precision
        # limit too. Casting the original values keeps all their digits.
        if max(precision - stored_scale for precision, stored_scale in decimals) + scale > 38 or any(
                integer for _, integer in types):
            result[path] = scale
    return result


#: A type beside which a column is read as text or bytes, or not at all.
_NOT_OURS = frozenset({"text", "bytes"})


def _target_kinds(layouts, columns) -> dict:
    """What the leaves are cast to where no scale of a decimal is at stake:
    the steps to a leaf -> ``DOUBLE``, ``UTC``, ``MICROSECONDS``, ``NO TYPE``
    (for its files without a value alone) or ``TIME`` (for its files that
    mark a time of day alone, which are cast beside every other type too)."""
    holders = defaultdict(set)
    far = set()
    marked = set()
    for fields in set(layouts):
        for leaf in fields:
            path = _canonical(leaf.path)
            if columns is None or path[0] in columns:
                holders[path].add(leaf.kind)
                if leaf.note == KIND_FAR:
                    far.add(path)
                if leaf.marked:
                    marked.add(path)
    result = dict.fromkeys(marked, "TIME")
    for path, found in holders.items():
        kinds = found - {"empty"}
        if len(found) > 1 and "empty" in found:
            result[path] = "NO TYPE"
        if len(kinds) < 2 or kinds & _NOT_OURS:
            continue
        if "zoned" in kinds and kinds <= {"zoned", "local", "nanoseconds"}:
            result[path] = "UTC"
        elif kinds == {"local", "nanoseconds"} and path in far:
            result[path] = "MICROSECONDS"
        elif "float" in kinds and kinds & {"integer", "decimal"}:
            result[path] = "DOUBLE"
    return result


def _cast(value: str, leaf: _Leaf, target) -> str | None:
    """*value*, of a file that holds it as *leaf*, as *target*; ``None``
    where it is read as it is."""
    kind = leaf.kind
    if leaf.marked and (kind != "empty" or target == "TIME"):
        return f"CAST({value} AS TIME)"
    if target == "TIME":
        return None
    if kind == "empty":
        # Of the type the files with a value make it.  (Whatever the column
        # is in this file: it has no value there.)
        return 'CAST(NULL AS "NULL")' if len(leaf.path) == 1 and leaf.note == KIND_EMPTY else None
    if isinstance(target, int):
        return f"CAST({value} AS DECIMAL(38,{target}))"
    if target == "DOUBLE":
        return f"CAST({value} AS DOUBLE)" if kind == "float" else None
    if target == "NO TYPE" or kind == "zoned":
        return None
    if kind == "nanoseconds":
        whole = (f"CASE WHEN epoch_ns({value}) % 1000 = 0 THEN CAST({value} AS TIMESTAMP) WHEN {value} IS NULL THEN "
                 "NULL ELSE error('a timestamp finer than a microsecond is held beside timestamps that are read in "
                 "microseconds; rewrite the column in one unit') END")
        return f"({whole}) AT TIME ZONE 'UTC'" if target == "UTC" else whole
    return f"CAST({value} AS TIMESTAMP) AT TIME ZONE 'UTC'" if target == "UTC" else None


def _nested_cast(value: str, paths: dict, depth: int = 0) -> str:
    if () in paths:
        leaf, target = paths[()]
        return _cast(value, leaf, target)
    fields = defaultdict(dict)
    for (field, *rest), target in paths.items():
        fields[field][tuple(rest)] = target
    item = f"element_{depth}"
    if 0 in fields:
        cast = _nested_cast(item, fields[0], depth + 1)
        return f"list_transform({value}, lambda {item}: {cast})"
    if 1 in fields or 2 in fields:
        key, payload = f"{item}.key", f"{item}.value"
        if 1 in fields:
            key = _nested_cast(key, fields[1], depth + 1)
        if 2 in fields:
            payload = _nested_cast(payload, fields[2], depth + 1)
        return (f"map_from_entries(list_transform(map_entries({value}), lambda {item}: "
                f"struct_pack(key := {key}, value := {payload})))")

    updates = []
    for field, children in fields.items():
        if not field:
            raise ValueError("the value belongs to a struct with an unnamed field")
        key = "'" + field.replace("'", "''") + "'"
        cast = _nested_cast(f"{value}[{key}]", children, depth + 1)
        updates.append(f"{quote_identifier(field)} := {cast}")
    return (f"CASE WHEN {value} IS NULL THEN NULL "
            f"ELSE struct_update({value}, {', '.join(updates)}) END")


def _project(fields, scales) -> str:
    changes = defaultdict(dict)
    seen = set()
    for leaf in fields:
        folded = _canonical(leaf.path)
        if folded in scales and _cast("value", leaf, scales[folded]) is not None:
            if folded in seen:
                raise ValueError(f"column {leaf.path[0]!r} has several physical fields of one name")
            seen.add(folded)
            changes[leaf.path[0]][leaf.path[1:]] = (leaf, scales[folded])
    casts = []
    for column, paths in changes.items():
        name = quote_identifier(column)
        try:
            cast = _nested_cast(name, paths)
        except (TypeError, ValueError) as error:
            raise ValueError(
                f"column {column!r} cannot be read exactly in its files' types: {error}; "
                "rewrite its files with one common type"
            ) from error
        casts.append(f"{cast} AS {name}")
    return f"* REPLACE ({', '.join(casts)})" if casts else "*"


def decimal_projections(con, storage, files, metadata, *, columns=None,
                        presigned: bool = False, log_prefix: str = "") -> dict:
    """Projections and physical schema identities, keyed by file position."""
    wanted = None if columns is None else set(map(fold_column_name, columns))
    if (wanted is not None and not wanted) or not _held_as_several({metadata[path][1] for path in files}, wanted):
        return {}
    ordered = layouts_of(con, storage, files, metadata, presigned=presigned, log_prefix=log_prefix)
    targets = {**_target_kinds(ordered, wanted), **_target_scales(ordered, wanted)}
    if not targets:
        return {}
    projections = {layout: _project(layout, targets) for layout in set(ordered)}
    return {position: (projections[layout], layout) for position, layout in enumerate(ordered)}


def _held_as_several(layouts, wanted) -> bool:
    """Whether one of the columns *wanted* (all without it) may need a cast,
    by the statistics' records of the files' *layouts* (``None`` for a file they
    do not describe)."""
    seen: dict = {}
    for records in layouts:
        if records is None:
            return True
        for name, physical, logical, exact in records:
            folded = fold_column_name(name)
            if wanted is not None and not any(
                    folded == column or folded.startswith(column + ".") for column in wanted):
                continue
            if is_time_marked_utc(exact) or not exact.partition(KIND_NOTE)[0] and (
                    logical in ("DECIMAL", "TIME") or physical == "FIXED_LEN_BYTE_ARRAY"
                    or logical == "TIMESTAMP" and name != "__timestamp__"):
                return True                 # which decimal, time or timestamp: its footer says
            if seen.setdefault(folded, (physical, logical, exact)) != (physical, logical, exact):
                return True
    return False


def layouts_of(con, storage, files, metadata, *, presigned: bool = False, log_prefix: str = "") -> list:
    """The leaves each of *files* holds, from the statistics' records in
    *metadata*, and from the footer of a file they do not describe."""
    layouts = {}
    missing = {}
    for path in files:
        key, records = metadata[path]
        layout = _recorded_leaves(records) if records is not None else None
        if layout is None:
            missing[path] = key
        else:
            layouts[path] = layout
    if missing:
        described = _describe(con, storage, missing, presigned=presigned, log_prefix=log_prefix)
        layouts.update({path: _with_notes(leaves, metadata[path][1]) for path, leaves in described.items()})
    return [layouts[path] for path in files]
