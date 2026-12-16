"""Read legacy files by position before combining their columns by name."""

from __future__ import annotations

from collections import OrderedDict, defaultdict
from dataclasses import dataclass
from threading import Lock

from supertable.engine.engine_common import (
    escape_parquet_path, quote_identifier, read_vector_parts_with_presign_retry,
)
from supertable.legacy_columns import (
    ColumnNamedTwice, SYSTEM_COLUMNS, names_need_attention, unused_spelling,
)
from supertable.utils.helper import fold_column_name


@dataclass(frozen=True)
class _Layout:
    names: tuple[str, ...]
    ambiguous: frozenset[str]
    needs_projection: bool = True


_LAYOUTS: OrderedDict[tuple, _Layout] = OrderedDict()
_LAYOUT_LOCK = Lock()
_LAYOUT_LIMIT = 65536


def _top_level_names(rows) -> tuple[str, ...]:
    # parquet_schema reports the root and then its descendants in preorder.
    names = []
    offset = 1
    while offset < len(rows):
        name, children = rows[offset]
        names.append(name)
        offset += 1
        remaining = children or 0
        while remaining:
            remaining += (rows[offset][1] or 0) - 1
            offset += 1
    return tuple(names)


def _positions(names):
    groups = defaultdict(list)
    for position, name in enumerate(names, 1):
        groups[fold_column_name(name)].append(position)
    return groups


def _user_positions(names, folded, positions):
    if folded in SYSTEM_COLUMNS:
        return [position for position in positions if names[position - 1] != folded]
    return positions


def _check_file(con, path, names) -> _Layout:
    if not names_need_attention(names):
        return _Layout(names, frozenset(), needs_projection=False)
    duplicates = {name: user for name, positions in _positions(names).items()
                  if len(user := _user_positions(names, name, positions)) > 1}
    if not duplicates:
        return _Layout(names, frozenset())
    source = f"parquet_scan(['{escape_parquet_path(path)}'], HIVE_PARTITIONING=FALSE)"
    types = [row[1] for row in con.execute(f"DESCRIBE SELECT * FROM {source}").fetchall()]
    ambiguous = set()
    for name, positions in duplicates.items():
        if len({types[position - 1] for position in positions}) > 1:
            ambiguous.add(name)
            continue
        projected = ", ".join(f"#{position} AS c{position}" for position in positions)
        count = " + ".join(f"(c{position} IS NOT NULL)::INTEGER" for position in positions)
        if con.execute(f"SELECT 1 FROM (SELECT {projected} FROM {source}) "
                       f"WHERE ({count}) > 1 LIMIT 1").fetchone():
            ambiguous.add(name)
    return _Layout(names, frozenset(ambiguous))


def _load_layouts(con, storage, paths, to_check, *, presigned, log_prefix):
    found = {}
    missing = {}
    with _LAYOUT_LOCK:
        for path in paths:
            if path not in to_check:
                continue
            key = (getattr(storage, "endpoint", None), path, to_check[path])
            if key in _LAYOUTS:
                found[path] = _LAYOUTS[key]
                _LAYOUTS.move_to_end(key)
            else:
                missing[path] = key
    if not missing:
        return found

    def read(resolved):
        listed = ", ".join(f"'{escape_parquet_path(path)}'" for path in resolved)
        rows_by_file = defaultdict(list)
        for path, name, count in con.execute(
                f"SELECT file_name, name, num_children FROM parquet_schema([{listed}])").fetchall():
            rows_by_file[path].append((name, count))
        loaded = {}
        for path, resolved_path in zip(missing, resolved):
            rows = rows_by_file.get(resolved_path)
            if not rows:
                raise ValueError(f"Could not determine the physical columns of {to_check[path]!r}")
            loaded[path] = _check_file(con, resolved_path, _top_level_names(rows))
        found.update(loaded)

    read_vector_parts_with_presign_retry(con, storage, list(missing), read, presigned=presigned,
                                         what="legacy column names", log_prefix=log_prefix)
    with _LAYOUT_LOCK:
        for path, key in missing.items():
            _LAYOUTS[key] = found[path]
            _LAYOUTS.move_to_end(key)
        while len(_LAYOUTS) > _LAYOUT_LIMIT:
            _LAYOUTS.popitem(last=False)
    return found


def file_projections(con, storage, files, to_check, *, schema_names=(), referenced_names=(),
                     presigned=False, log_prefix="", excluded_names=(), hidden_aliases=None) -> dict[int, str]:
    """SQL select lists by file position, independent of how each path is signed."""
    if not to_check:
        return {}
    layouts = _load_layouts(con, storage, files, to_check, presigned=presigned, log_prefix=log_prefix)
    taken = {fold_column_name(name) for name in schema_names}
    ambiguous_reserved = set()
    for layout in layouts.values():
        taken.update(map(fold_column_name, layout.names))
        ambiguous_reserved.update(layout.ambiguous & SYSTEM_COLUMNS)
    referenced = None if referenced_names is None else set(map(fold_column_name, referenced_names))
    excluded = set(map(fold_column_name, excluded_names))
    assigned = {}
    output = {}
    for index, path in enumerate(files):
        layout = layouts.get(path)
        if layout is None or not layout.needs_projection:
            continue
        refused = (layout.ambiguous if referenced is None
                   else (layout.ambiguous - SYSTEM_COLUMNS) & referenced)
        if refused:
            names = ", ".join(repr(name) for name in sorted(refused))
            raise ColumnNamedTwice(f"Legacy file {to_check[path]!r} has multiple physical columns "
                                   f"for {names}. Read the distinct columns with SELECT * and rewrite "
                                   "them under different names before requesting one by name.")
        items = []
        groups = _positions(layout.names)
        occurrences = defaultdict(int)
        for position, name in enumerate(layout.names, 1):
            folded = fold_column_name(name)
            positions = groups[folded]
            expression = f"#{position}"
            shown = name
            reserved = folded in SYSTEM_COLUMNS and name != folded
            occurrence = occurrences[name]
            occurrences[name] += 1
            if reserved or (folded not in SYSTEM_COLUMNS and folded in layout.ambiguous
                            and position != positions[0]):
                key = (folded,) if reserved and folded not in ambiguous_reserved else (
                    folded, name, occurrence
                )
                if key == (folded,):
                    user = _user_positions(layout.names, folded, positions)
                    if position != user[0]:
                        continue
                    if len(user) > 1:
                        expression = "COALESCE(" + ", ".join(f"#{part}" for part in user) + ")"
                if key not in assigned:
                    assigned[key] = unused_spelling(name, taken)
                shown = assigned[key]
                if hidden_aliases is not None and folded in excluded:
                    hidden_aliases.add(shown)
                if reserved and folded in ambiguous_reserved and (
                    referenced is None or fold_column_name(shown) in referenced
                ):
                    raise ColumnNamedTwice(
                        f"Legacy column {shown!r} has several physical spellings for {folded!r}. "
                        "Read the distinct columns with SELECT * and rewrite them under different names."
                    )
            elif folded not in SYSTEM_COLUMNS and folded not in layout.ambiguous and len(positions) > 1:
                if position != positions[0]:
                    continue
                expression = "COALESCE(" + ", ".join(f"#{part}" for part in positions) + ")"
            items.append(f"{expression} AS {quote_identifier(shown)}")
        output[index] = ", ".join(items)
    return output
