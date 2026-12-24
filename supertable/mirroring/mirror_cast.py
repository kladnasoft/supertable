# route: supertable.mirroring.mirror_cast
"""
One type for a column its files hold in several.

A read of the table gives a column that is a double in one file and a whole
number in another one type.  A Delta or an Iceberg table states one type for
all its files, and neither format lets a file hold the column as another one
(``mirror_schema``): such a column was left out of the mirror, for every row
of the table, from the write on that brought one frame of whole numbers.

The mirror's folder holds copies.  The copy of a file whose column is of the
narrower type is written with the wider one here, so that the mirror has the
column.  That is done only

  * where one of the types holds every value of the others as it is
    (``common_type``): whole numbers beside doubles, decimals of different
    scales or beside whole numbers, dates beside timestamps without a zone,
    whole numbers beside text (a read shows them as their digits, too);
  * when every value of the file really is held exactly: it is cast there and
    back.  2^53 + 1 is no double, and a column with it stays left out;
  * for ``SUPERTABLE_MIRROR_CAST_MAX_BYTES`` of files in one mirror step, for
    it is done under the table's lock.  A small file counts as
    ``_LEAST_COUNTED``: a thousand of them take as long as large ones do.

Everything else stays left out, with its reason, and the write says so
(``DataWriter.last_output_status``).

A copy written so has a name of its own, made from the file and from what was
cast, and the mirror's record says under ``cast`` which file it is of and
what columns that file has: a file is read once, not at every write.  When
the files agree again (the odd one was compacted away) the plain copies come
back.
"""
from __future__ import annotations

import hashlib
import io
import os
import re
from typing import Any, Dict, Iterable, List, NamedTuple, Optional, Tuple

import polars
import pyarrow.parquet as pq

from supertable.mirroring import mirror_schema
from supertable.mirroring.mirror_common import Shapes, Stock, Wanted, put_whole, remove, stock

_WHOLE = re.compile(r"^(u?)int(8|16|32|64)$")
_DECIMAL = re.compile(r"^decimal\((\d+),(\d+)\)$")
_TIMESTAMP = re.compile(r"^timestamp\((s|ms|us)\)$")
#: The digits of the greatest whole number of so many bits.
_DIGITS = {"8": 3, "16": 5, "32": 10, "64": 20}
#: What a file counts as at least against SUPERTABLE_MIRROR_CAST_MAX_BYTES.
#: Reading and writing a file of a few rows takes some 40 ms (50 columns).
_LEAST_COUNTED = 1024 * 1024


def common_type(whats: Iterable[Any]) -> Optional[str]:
    """The type, as ``mirror_schema`` names a file's, that holds every value
    of the types *whats* as it is; ``None`` when none of them does."""
    whats = list(whats)
    if not all(isinstance(what, str) for what in whats):
        return None                                    # a nested column in one of them
    whole = {what for what in whats if _WHOLE.match(what)}
    others = set(whats) - whole - {"null"}
    if not others:
        return None
    if others <= {"float32", "float64"}:
        return "float64"
    if others == {"string"} and whole:
        return "string"
    decimals = [tuple(map(int, found.groups())) for found in map(_DECIMAL.match, others) if found]
    if len(decimals) == len(others):
        decimals += [(_DIGITS[_WHOLE.match(what).group(2)], 0) for what in whole]
        scale = max(scale for _precision, scale in decimals)
        return f"decimal({min(38, scale + max(precision - scale_ for precision, scale_ in decimals))},{scale})"
    if not whole and "date" in others and all(what == "date" or _TIMESTAMP.match(what) for what in others):
        return "timestamp(us)"
    return None


def _to_be_cast(what: Any, target: str) -> bool:
    """Whether a file that holds *what* has to be written again for the
    column to be *target*: not when the formats widen it themselves."""
    if what in (target, "null") or (what == "float32" and target == "float64"):
        return False
    had, now = _DECIMAL.match(what), _DECIMAL.match(target)
    if had and now:
        return had.group(2) != now.group(2)
    return not (_TIMESTAMP.match(what) and target == "timestamp(us)")


def _dtype(target: str):
    decimal = _DECIMAL.match(target)
    if decimal:
        return polars.Decimal(int(decimal.group(1)), int(decimal.group(2)))
    return {"float64": polars.Float64, "string": polars.String, "timestamp(us)": polars.Datetime("us")}[target]


class _NotExact(Exception):
    """A column of a file has a value the type does not hold: ``(column, why)``."""


def _written_as(storage, file: Wanted, casts: Dict[str, str]) -> bytes:
    """The file at *file* with the columns *casts* of the types it names."""
    from supertable import processing
    from supertable.mirroring.mirror_live import _COMPRESSION_LEVEL, read_whole

    frame = read_whole(processing, storage, file.source, file.size)
    done = []
    for name, target in casts.items():
        column = frame.get_column(name)
        try:
            cast = column.cast(_dtype(target), strict=True)
            exact = cast.cast(column.dtype, strict=True).eq_missing(column).all()
        except (polars.exceptions.PolarsError, polars.exceptions.PanicException):
            exact = False
        if not exact:
            raise _NotExact(name, f"{os.path.basename(file.source)} has a value of it that {target} does not hold exactly")
        done.append(cast)
    frame = frame.with_columns(done)
    buffer = io.BytesIO()
    processing.write_parquet_with_safe_statistics(
        frame, buffer, _COMPRESSION_LEVEL, statistics_safe=processing.parquet_statistics_are_safe(frame))
    return buffer.getvalue()


def copy_again(storage, file: Wanted, destination: str) -> bool:
    """Write the copy of a file that was cast once more, for a tidying that
    found it gone; whether it is there again, and is the one the mirror's
    newest version names."""
    data = _written_as(storage, file, file.cast)
    if len(data) != file.size:
        return False
    put_whole(storage, destination, data)
    return True


class Settled(NamedTuple):
    """A mirror's stock (``mirror_common.stock``), with the files that were
    cast in the place of the files they are made from."""
    taken: Stock
    #: ``name -> file`` for every copy the mirror is to hold.
    files: Dict[str, Wanted]
    #: What the mirror's record keeps of it: ``cast``, the copies that were
    #: written with another type, and ``cast_refused``, the files that could
    #: not be, each by the name of the plain copy.  The columns of the first
    #: are named by their places in ``cast_shapes``, as those of all files are
    #: in ``shapes``: the record is written at every write.
    record: Dict[str, Any]
    #: ``column -> why`` it could not be given one type.
    why: Dict[str, str]


class _Places:
    """``Shapes.place`` for lists that many files share: each list is written
    out and compared once, not once for a file."""

    def __init__(self, shapes: Shapes):
        self._shapes = shapes
        self._seen: Dict[int, Tuple[int, Any]] = {}      # with the list, so that its id stays its own

    def of(self, shape: Any) -> int:
        if id(shape) not in self._seen:
            self._seen[id(shape)] = (self._shapes.place(shape), shape)
        return self._seen[id(shape)][0]


def settled(fmt, storage, directory: str, files: Dict[str, Wanted], state: Dict[str, Any],
            footers: Optional[Dict[str, Any]]) -> Settled:
    """*files* set against the record *state* of a mirror in *fmt*, and, where
    they hold a column in types the format cannot read as one, the copies of
    some of them written into *directory* with the type that holds them all."""
    from supertable.config.settings import settings

    there = state.get("files") or {}
    known = state.get("cast_shapes") or []
    # A release that does not know of casts puts the plain copies back, takes
    # the cast ones away, and leaves what the record says of them: only a copy
    # that is among the record's files is there.
    recorded: Dict[str, Any] = {
        name: {**entry, "of": known[entry["of"]], "columns": known[entry["columns"]]}
        for name, entry in (state.get("cast") or {}).items() if entry["name"] in there}
    # A file that was cast is looked up as what it is: under the name of its
    # plain copy, with its own size and its own columns.
    shapes = Shapes(state.get("shapes"))
    places = _Places(shapes)
    of_casts = {entry["name"] for entry in recorded.values()}
    had = {name: entry for name, entry in there.items() if name not in of_casts}
    for name, entry in recorded.items():
        had[name] = [entry["size"], entry["rows"], places.of(entry["of"])]
    taken = stock(storage, files, {"files": had, "shapes": shapes.shapes}, footers)

    held = list(dict.fromkeys(entry[2] for entry in taken.holds.values()))
    left = mirror_schema.left_out(mirror_schema.described(fmt, [taken.shapes[place] for place in held]))
    targets: Dict[str, str] = {}
    if left:
        kinds: Dict[str, List[Any]] = {}
        for place in held:
            for name, what in taken.shapes[place]:
                kinds.setdefault(name, []).append(what)
        folded = [mirror_schema.fold_column_name(name) for name in kinds]
        for name, whats in kinds.items():
            # A column that is spelled in two ways is left out for that.
            if name in left and folded.count(mirror_schema.fold_column_name(name)) == 1:
                target = common_type(whats)
                if target:
                    targets[name] = target
    if not targets and not recorded:
        return Settled(taken, files, {"cast": {}, "cast_shapes": [], "cast_refused": {}}, {})

    refused = {name: entry for name, entry in (state.get("cast_refused") or {}).items()
               if name in files and entry["size"] == files[name].size}
    limit = settings.SUPERTABLE_MIRROR_CAST_MAX_BYTES
    why: Dict[str, str] = {}
    made: Dict[str, Any] = {}
    written: List[str] = []
    while True:
        casts = {place: {name: targets[name] for name, what in taken.shapes[place]
                         if name in targets and _to_be_cast(what, targets[name])} for place in held}
        drop: Dict[str, str] = {}
        to_write: List[Tuple[str, Dict[str, str]]] = []
        for plain, (size, rows, place) in taken.holds.items():
            wanted = casts[place]
            for name, target in wanted.items():
                said = refused.get(plain, {}).get("why", {}).get(f"{name} as {target}")
                if said:
                    drop[name] = said
            if wanted and not any(entry and entry["as"] == wanted and [entry["size"], entry["rows"]] == [size, rows]
                                  for entry in (made.get(plain), recorded.get(plain))):
                to_write.append((plain, wanted))
        if to_write and not drop and (limit <= 0 or sum(
                max(files[plain].size, _LEAST_COUNTED) for plain, _wanted in to_write) > limit):
            said = "the files to be written again for it are more than SUPERTABLE_MIRROR_CAST_MAX_BYTES"
            # A column a file was cast for before is not what it is written again for.
            drop = {name: said for plain, wanted in to_write for name, target in wanted.items()
                    if recorded.get(plain, {}).get("as", {}).get(name) != target
                    } or {name: said for _plain, wanted in to_write for name in wanted}
        for plain, wanted in [] if drop else to_write:
            file = files[plain]
            try:
                data = _written_as(storage, file, wanted)
            except _NotExact as error:
                name, said = error.args
                refused.setdefault(plain, {"size": file.size, "why": {}})["why"][f"{name} as {wanted[name]}"] = said
                drop[name] = said
                break
            digest = hashlib.md5(f"{file.source}\x1f{sorted(wanted.items())}".encode("utf-8")).hexdigest()[:8]
            copy = f"{digest}_{file.source.rstrip('/').split('/')[-1]}"
            put_whole(storage, os.path.join(directory, copy), data)
            written.append(copy)
            made[plain] = {
                "name": copy, "size": file.size, "rows": file.rows, "as": wanted, "bytes": len(data),
                "columns": mirror_schema.columns_of(pq.read_metadata(io.BytesIO(data))),
                "of": taken.shapes[taken.holds[plain][2]],
            }
        if not drop:
            break
        for name, said in drop.items():
            targets.pop(name)
            why[name] = said

    now, of_kept = Shapes(), Shapes()
    in_now, in_kept = _Places(now), _Places(of_kept)
    holds: Dict[str, List[Any]] = {}
    out: Dict[str, Wanted] = {}
    kept: Dict[str, Any] = {}
    for plain, (size, rows, place) in taken.holds.items():
        file = files[plain]
        if not casts[place]:
            holds[plain], out[plain] = [size, rows, in_now.of(taken.shapes[place])], file
            continue
        entry = made[plain] if made.get(plain, {}).get("as") == casts[place] else recorded[plain]
        kept[plain] = {**entry, "of": in_kept.of(entry["of"]), "columns": in_kept.of(entry["columns"])}
        holds[entry["name"]] = [entry["bytes"], rows, in_now.of(entry["columns"])]
        # The snapshot's statistics of the file are of its columns as they were.
        out[entry["name"]] = file._replace(size=entry["bytes"], resource={"rows": rows}, cast=entry["as"])
    for copy in written:
        if copy not in holds and copy not in there:
            remove(storage, os.path.join(directory, copy), "a copy that was not needed")
    return Settled(
        Stock(holds, now.shapes,
              [(name, out[name]) for name, entry in holds.items()
               if not (isinstance(there.get(name), list) and there[name][:2] == entry[:2])],
              [name for name in there if name not in holds], taken.learned),
        out, {"cast": kept, "cast_shapes": of_kept.shapes, "cast_refused": refused}, why)


def with_reasons(left: Dict[str, str], why: Dict[str, str]) -> Dict[str, str]:
    """*left*, the columns left out of a schema, with why they were not cast."""
    return {name: f"{said}; {why[name]}" if name in why else said for name, said in left.items()}
