"""Preserve decimal scale when DuckDB must combine incompatible file types."""

from __future__ import annotations

import json
import re
from collections import OrderedDict, defaultdict
from dataclasses import dataclass
from functools import lru_cache
from threading import Lock

import duckdb

from supertable.engine.engine_common import quote_identifier, read_vector_parts_with_presign_retry
from supertable.utils.helper import fold_column_name


_DECIMAL = re.compile(r"(?:^| )DECIMAL\((\d+),\s*(\d+)\)$")
_INTEGER = re.compile(r"INT(?:32|64)(?: INT\(\d+,(?:un)?signed\))?")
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


_SCHEMAS: OrderedDict[tuple, tuple[_Leaf, ...]] = OrderedDict()
_SCHEMA_LOCK = Lock()


@lru_cache(maxsize=1024)
def _recorded_leaves(records) -> tuple[_Leaf, ...] | None:
    leaves = []
    for name, _, _, exact in records:
        if not exact:
            return None
        physical, _, nested = exact.partition(" in ")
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
                            bool(_INTEGER.fullmatch(physical))))
    return tuple(leaves)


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

    def describe(paths):
        pairs = list(zip(unseen, paths))
        for start in range(0, len(pairs), 128):
            batch = pairs[start:start + 128]
            layouts = defaultdict(list)
            try:
                rows = con.execute(
                    "SELECT file_name, name, num_children, duckdb_type FROM parquet_schema(?)",
                    [[actual for _, actual in batch]],
                ).fetchall()
                for actual, name, children, kind in rows:
                    layouts[actual].append((name, children, kind))
            except duckdb.BinderException:
                # Some older DuckDB builds do not expose the flat type.
                pass
            for path, actual in batch:
                rows = layouts[actual]
                leaves = rows[1:]
                if (rows and rows[0][1] == len(leaves)
                        and all(not row[1] and row[2] for row in leaves)
                        and len({fold_column_name(row[0]) for row in leaves}) == len(leaves)):
                    flat = []
                    for name, _, kind in leaves:
                        matched = _DECIMAL.search(kind)
                        decimal = (int(matched[1]), int(matched[2])) if matched else None
                        flat.append(_Leaf((name,), kind, decimal, kind.casefold() in _INTEGER_TYPES))
                    found[path] = tuple(flat)
                else:
                    relation = con.from_parquet(actual, hive_partitioning=False)
                    found[path] = tuple(leaf for name, kind in zip(relation.columns, relation.types)
                                        for leaf in _schema_leaves(kind, (name,)))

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
            if columns is None or path[0] in columns:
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


def _nested_cast(value: str, paths: dict, depth: int = 0) -> str:
    if () in paths:
        return f"CAST({value} AS DECIMAL(38,{paths[()]}))"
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
            raise ValueError("the decimal belongs to a struct with an unnamed field")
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
        if folded in scales:
            if folded in seen:
                raise ValueError(f"column {leaf.path[0]!r} has several physical decimal fields")
            seen.add(folded)
            changes[leaf.path[0]][leaf.path[1:]] = scales[folded]
    casts = []
    for column, paths in changes.items():
        name = quote_identifier(column)
        try:
            cast = _nested_cast(name, paths)
        except (TypeError, ValueError) as error:
            raise ValueError(
                f"column {column!r} cannot be read with its exact decimal scale: {error}; "
                "rewrite its files with one common decimal schema"
            ) from error
        casts.append(f"{cast} AS {name}")
    return f"* REPLACE ({', '.join(casts)})" if casts else "*"


def decimal_projections(con, storage, files, metadata, *, columns=None,
                        presigned: bool = False, log_prefix: str = "") -> dict:
    """Projections and physical schema identities, keyed by file position."""
    wanted = None if columns is None else set(map(fold_column_name, columns))
    if wanted is not None:
        def needs_decimals(records):
            if records is None:
                return True
            for name, physical, logical, exact in records:
                if logical != "DECIMAL" and " DECIMAL(" not in exact and (
                    exact or physical != "FIXED_LEN_BYTE_ARRAY"
                ):
                    continue
                folded = fold_column_name(name)
                if any(folded == column or folded.startswith(column + ".") for column in wanted):
                    return True
            return False

        if not wanted or not any(needs_decimals(metadata[path][1]) for path in files):
            return {}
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
        layouts.update(_describe(con, storage, missing, presigned=presigned, log_prefix=log_prefix))
    ordered = [layouts[path] for path in files]
    scales = _target_scales(ordered, wanted)
    if not scales:
        return {}
    projections = {layout: _project(layout, scales) for layout in set(ordered)}
    return {position: (projections[layout], layout) for position, layout in enumerate(ordered)}
