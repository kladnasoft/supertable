"""The types a frame brings its columns in, compared with what the table stores.

A read gives a column one type that all of the table's files can be read as.
Files are immutable, so a file whose column is of another kind changes what
every row of the table is read as, or makes the column unreadable: whole
numbers past 2^53 beside a DOUBLE are rounded, one text turns a number column
into text, a timestamp without a zone beside one with a zone is a moment that
depends on the reader's host, and a list beside a number is an error.

``fit_to_the_table`` is the one place where a write asks this.  Its rule:

  * a column that can be read exactly together with the stored ones is taken;
  * where that is not certain, the values are stored in the type the table
    has, when every one of them fits it exactly;
  * what is left would change or lose a value, stored or incoming, or make
    the column unreadable: the write is refused with ``ValueError``, naming
    the column and both types.

It asks the table's statistics, which a write loads anyway, and the values of
the frame.  No data file is opened, with two exceptions: how large the stored
DECIMAL values are is in no statistics, and is read from a few files' footers
where a write would be refused without it; and the statistics of releases
before 3.5.9 do not say of every type what it is, which the footer of one file
says where the table's schema does not either.  The schema of those releases
is the last frame's: before it decides against a write, and for a nested
column of another shape, the footers of a few files say what they hold
(``_Held.look_into_footers``).

``SUPERTABLE_WRITE_TYPE_CHECK_ENABLED=false`` takes every frame as it is.
"""

from __future__ import annotations

import json
import re
from datetime import datetime
from decimal import Decimal
from functools import lru_cache
from typing import Any, Callable, Dict, List, NamedTuple, Optional, Tuple

import polars
import pyarrow as pa

from supertable.config.defaults import logger
from supertable.legacy_columns import SYSTEM_COLUMNS
from supertable.utils.helper import fold_column_name


class ColumnTypeConflict(NamedTuple):
    """A column of a frame that cannot stand beside *files* of the table."""
    column: str
    message: str
    files: frozenset


#: A kind is a tuple whose first entry is one of these words; the others are
#: what of the type decides how it is read beside another.
_NUMBERS = frozenset({"int", "float", "decimal"})
#: Read beside text as the text of their value, which holds all of it.
_READ_AS_THEIR_TEXT = _NUMBERS | {"bool", "date", "time", "timestamp"}

#: A DOUBLE holds every whole number up to here, and every decimal of this
#: many digits comes back from it.
_DOUBLE_WHOLE = 2 ** 53
_DOUBLE_DIGITS = 15

#: What a timestamp of nanoseconds can hold.
_NS_EDGE = 2 ** 63 - 2
_NS_LOW, _NS_HIGH = datetime(1677, 9, 21, 0, 12, 44), datetime(2262, 4, 11, 23, 47, 16)
_NS_PER = {"ns": 1, "us": 1_000, "ms": 1_000_000, "day": 86_400_000_000_000}

#: How many footers one write reads to learn how large stored decimals are.
_FOOTERS_MAX_FILES = 16

_INT_KINDS = {
    polars.Int8: ("int", 8, True), polars.Int16: ("int", 16, True),
    polars.Int32: ("int", 32, True), polars.Int64: ("int", 64, True),
    polars.UInt8: ("int", 8, False), polars.UInt16: ("int", 16, False),
    polars.UInt32: ("int", 32, False), polars.UInt64: ("int", 64, False),
}
_INT_TYPES = {kind: dtype for dtype, kind in _INT_KINDS.items()}


# ---------------------------------------------------------------------------
# Kinds
# ---------------------------------------------------------------------------

def _kind_of(dtype) -> tuple:
    """The kind of a polars type that holds no other type."""
    base = dtype.base_type() if hasattr(dtype, "base_type") else dtype
    if base in _INT_KINDS:
        return _INT_KINDS[base]
    if base == polars.Null:
        return ("null",)
    if base == polars.Boolean:
        return ("bool",)
    if base == polars.Float64:
        return ("float", 64)
    if base == polars.Float32:
        return ("float", 32)
    if base == getattr(polars, "Float16", None):
        return ("float", 16)
    if base == polars.Decimal:
        return ("decimal", dtype.precision or 38, dtype.scale or 0)
    if base in (polars.String, polars.Categorical, polars.Enum):
        return ("text",)
    if base == polars.Binary:
        return ("bytes",)
    if base == polars.Date:
        return ("date",)
    if base == polars.Time:
        return ("time",)
    if base == polars.Datetime:
        return ("timestamp", dtype.time_unit, dtype.time_zone is not None)
    if base == polars.Duration:
        return ("int", 64, True)                # stored as its count
    return ("other", str(dtype))


def _type_of(kind: tuple):
    """The polars type a column of *kind* is stored as, or ``None``."""
    what = kind[0]
    if what == "int":
        return _INT_TYPES.get(kind)
    if what == "float":
        return polars.Float64 if kind[1] == 64 else polars.Float32
    if what == "decimal":
        return polars.Decimal(kind[1], kind[2])
    if what == "timestamp":
        return polars.Datetime(kind[1], "UTC" if kind[2] else None)
    return {"null": polars.Null, "bool": polars.Boolean, "text": polars.String, "bytes": polars.Binary,
            "date": polars.Date, "time": polars.Time}.get(what)


def _named(kind: tuple) -> str:
    """*kind* in the words of an error."""
    what = kind[0]
    if what == "timestamp":
        return (f"timestamp with a time zone ({kind[1]})" if kind[2]
                else f"timestamp without a time zone ({kind[1]})")
    if what == "raw128":
        return "raw 128-bit whole number"
    if what == "nested":
        return "list or struct"
    if what == "text":
        return "text (String)"
    dtype = _type_of(kind)
    return str(dtype) if dtype is not None else str(kind[-1])


@lru_cache(maxsize=1024)
def _kind_of_leaf(exact: str) -> tuple:
    """The kind of a leaf the statistics record as *exact*."""
    from supertable.processing import _type_of_exact_type

    dtype = _type_of_exact_type(exact)
    if dtype is not None:
        return _kind_of(dtype)
    if exact.endswith(" FLOAT16"):
        return ("float", 16)
    if " TIME(" in exact:
        return ("time",)
    if exact.startswith("FIXED_LEN_BYTE_ARRAY(") and exact.endswith(")") and " " not in exact:
        return ("bytes",)
    return ("other", exact)


_DATETIME = re.compile(r"^Datetime\(time_unit='(ms|us|ns)', time_zone=(None|'.*')\)$")
_DURATION = re.compile(r"^Duration\(time_unit='(ms|us|ns)'\)$")
_DECIMAL = re.compile(r"^Decimal\((?:precision=)?(\d+|None), ?(?:scale=)?(\d+)\)$")


@lru_cache(maxsize=1024)
def _kind_of_text(text: str) -> Optional[tuple]:
    """The kind of a type as a snapshot's schema writes it; ``None`` when it
    is not known here."""
    text = text.strip()
    if "Int128" in text:
        return ("raw128",)
    if text.startswith(("List(", "Array(", "Struct(")):
        return ("nested",)
    found = _DATETIME.match(text)
    if found:
        return ("timestamp", found[1], found[2] != "None")
    found = _DECIMAL.match(text)
    if found:
        return ("decimal", 38 if found[1] == "None" else int(found[1]), int(found[2]))
    name = text.partition("(")[0]
    if name in ("Datetime", "Decimal"):
        return None
    dtype = getattr(polars, {"Utf8": "String"}.get(name, name), None)
    if not (isinstance(dtype, type) and issubclass(dtype, polars.DataType)):
        return None
    kind = _kind_of(dtype)
    return None if kind[0] == "other" else kind


def _kind_without_exact(physical: str, logical: str, recorded: Optional[tuple], whole: bool) -> Optional[tuple]:
    """The kind of a column of a file described before the exact type was
    recorded, from its two type names, whether its bounds are *whole*
    numbers, and the kind *recorded* in the snapshot's schema; ``None`` when
    they do not settle it.  (The schema was the last frame's then: it can
    lack the column, or have it as a type no older file does.)"""
    if whole and not logical and physical in ("INT64", "INT32"):
        return ("int", int(physical[3:]), True)
    plain = {("BOOLEAN", ""): ("bool",), ("FLOAT", ""): ("float", 32), ("DOUBLE", ""): ("float", 64),
             ("BYTE_ARRAY", "STRING"): ("text",), ("INT32", "DATE"): ("date",)}.get((physical, logical))
    if plain is not None:
        return plain
    holds = {
        # physical type, logical type -> the words a kind recorded for it may have
        ("INT64", ""): ("int", "timestamp", "time", "decimal"), ("INT32", ""): ("int", "date", "time", "decimal"),
        ("INT64", "INT"): ("int",), ("INT32", "INT"): ("int",),
        ("INT64", "TIMESTAMP"): ("timestamp",), ("INT64", "TIME"): ("time",), ("INT32", "TIME"): ("time",),
        ("INT64", "DECIMAL"): ("decimal",), ("INT32", "DECIMAL"): ("decimal",),
        ("FIXED_LEN_BYTE_ARRAY", "DECIMAL"): ("decimal",), ("BYTE_ARRAY", ""): ("bytes", "text"),
        ("FIXED_LEN_BYTE_ARRAY", ""): ("decimal", "bytes"),
    }.get((physical, logical), ())
    if recorded is not None and recorded[0] in holds:
        return recorded
    return None


def _leaves_of(dtype, path: tuple = ()) -> List[Tuple[tuple, Any]]:
    """The types inside *dtype* that hold no other, each with the steps to
    it: ``0`` into a list, a field's name into a struct."""
    if isinstance(dtype, (polars.List, polars.Array)):
        return _leaves_of(dtype.inner, path + (0,))
    if isinstance(dtype, polars.Struct):
        return [leaf for field in dtype.fields for leaf in _leaves_of(field.dtype, path + (field.name,))]
    return [(path, dtype)]


def _folded(path: tuple) -> tuple:
    return tuple(fold_column_name(step) if isinstance(step, str) else step for step in path)


def _with_leaves(dtype, wanted: Dict[tuple, Any], path: tuple = ()):
    """*dtype* with the leaf at each path of *wanted* of the type it says."""
    if path in wanted:
        return wanted[path]
    if isinstance(dtype, polars.List):
        return polars.List(_with_leaves(dtype.inner, wanted, path + (0,)))
    if isinstance(dtype, polars.Array):
        return polars.Array(_with_leaves(dtype.inner, wanted, path + (0,)), dtype.size)
    if isinstance(dtype, polars.Struct):
        return polars.Struct([polars.Field(field.name, _with_leaves(field.dtype, wanted, path + (field.name,)))
                              for field in dtype.fields])
    return dtype


def _type_from_leaves(leaves: Dict[tuple, tuple]):
    """The polars type whose leaves are *leaves* (steps -> kind), or ``None``."""
    if () in leaves:
        return _type_of(leaves[()]) if len(leaves) == 1 else None
    inside: Dict[Any, dict] = {}
    for (step, *rest), kind in leaves.items():
        inside.setdefault(step, {})[tuple(rest)] = kind
    made = {step: _type_from_leaves(below) for step, below in inside.items()}
    if not made or None in made.values():
        return None
    if set(made) == {0}:
        return polars.List(made[0])
    if all(isinstance(step, str) for step in made):
        return polars.Struct([polars.Field(step, kind) for step, kind in made.items()])
    return None


def _values_at(series: polars.Series, path: tuple) -> polars.Series:
    for step in path:
        if step == 0:
            series = series.arr.explode() if isinstance(series.dtype, polars.Array) else series.explode()
        else:
            series = series.struct.field(step)
    return series


# ---------------------------------------------------------------------------
# What the table's files hold
# ---------------------------------------------------------------------------

#: file -> {leaf: (its exact type, the greatest absolute value of a DECIMAL)},
#: as its footer told this process.  A data file never changes.
_READ_FROM_FOOTERS: Dict[str, Dict[str, Tuple[Optional[str], Optional[Decimal]]]] = {}


def _greatest_of_a_footer(footer, at: int) -> Optional[Decimal]:
    greatest = Decimal(0)
    for group in range(footer.num_row_groups):
        chunk = footer.row_group(group).column(at)
        told = chunk.statistics
        if told is not None and told.has_null_count and told.null_count == chunk.num_values:
            continue
        if told is None or not told.has_min_max:
            return None
        try:
            ends = told.min, told.max
        except pa.ArrowNotImplementedError:
            return None                       # an older pyarrow cannot read the bounds of a DECIMAL
        if not isinstance(ends[1], Decimal):
            return None
        greatest = max(greatest, abs(ends[0]), abs(ends[1]))
    return greatest


#: Rows of statistics up to which the kinds of leaves are counted in Python:
#: 3,000 rows take 2.5 ms there and 7 ms in polars, 10,000 about 7 ms in both.
_KINDS_COUNTED_HERE = 4_000


class _Held:
    """The kinds of the leaves of one table's files, and what the statistics
    say of their values."""

    def __init__(self, snapshot: dict, stats: Optional[polars.DataFrame], footer: Callable[[str], Any]):
        from supertable.processing import stats_derived

        self.stats = stats if stats is not None and stats.height else None
        self.footer = footer
        self.footers_read = 0
        self.resources = {
            resource["file"]: resource for resource in (snapshot.get("resources") or ())
            if isinstance(resource, dict) and resource.get("file")}
        try:
            recorded = dict(snapshot.get("schema") or {})
        except (TypeError, ValueError):
            recorded = {}
        #: column -> its type as the snapshot's schema writes it
        self.recorded = {fold_column_name(str(name)): str(kind) for name, kind in recorded.items()}
        #: column -> {(steps to a leaf, kind): names the statistics have it under}
        self.columns: Dict[str, Dict[Tuple[tuple, tuple], set]] = {}
        #: column -> the leaves of it that neither the statistics nor the
        #: schema say the kind of
        self.unsettled: Dict[str, set] = {}
        described = 0
        if self.stats is not None:
            described, kinds = stats_derived(
                self.stats, ("column types held",), lambda: self._kinds_recorded(self.stats))
            for name, physical, logical, exact, whole in kinds:
                self._take(str(name), str(physical or ""), str(logical or ""), str(exact or ""), bool(whole))
        #: Whether some file is described by no statistics.  The schema is
        #: then all that is known of it.
        self.undescribed = described < len(self.resources)
        if self.undescribed:
            for name, text in self.recorded.items():
                kind = _kind_of_text(text)
                if kind is not None:
                    self.columns.setdefault(name, {}).setdefault(((), kind), set())

    @staticmethod
    def _kinds_recorded(stats):
        """How many files *stats* describes, and its kinds of leaves:
        ``(column_name, physical_type, logical_type, exact_type, whether a row
        has bounds as whole numbers)``, in no order.

        Every write asks this of a frame nobody has asked yet, the statistics
        the write before it left.  A ``group_by`` costs polars some
        milliseconds however few the rows are, so a small frame is counted
        here."""
        if stats.height <= _KINDS_COUNTED_HERE:
            nothing = [None] * stats.height
            text = (stats.get_column(name).to_list() if name in stats.columns else nothing
                    for name in ("physical_type", "logical_type", "exact_type"))
            whole = stats.get_column("min_bigint").to_list() if "min_bigint" in stats.columns else nothing
            kinds: Dict[tuple, bool] = {}
            for leaf, bound in zip(zip(stats.get_column("column_name").to_list(), *text), whole):
                kinds[leaf] = bound is not None or kinds.get(leaf, False)
            return stats.get_column("file_path").n_unique(), [(*leaf, has) for leaf, has in kinds.items()]
        text = [polars.col(name) if name in stats.columns else polars.lit(None, dtype=polars.String).alias(name)
                for name in ("physical_type", "logical_type", "exact_type")]
        whole = polars.col("min_bigint").is_not_null().any() if "min_bigint" in stats.columns else polars.lit(False)
        kinds = stats.lazy().group_by("column_name", *text).agg(whole.alias("whole")).collect()
        return stats.get_column("file_path").n_unique(), kinds.rows()

    def _take(self, name: str, physical: str, logical: str, exact: str, whole: bool, read: str = "") -> None:
        """Note a leaf the statistics have as these; *read* is its exact type
        by a footer, where they have none."""
        leaf, _, where = (exact or read).partition(" in ")
        path: tuple = ()
        column = name
        if exact or read:
            if where:
                try:
                    column, *rest = json.loads(where)
                    path = tuple(rest)
                except (ValueError, TypeError):
                    return
            kind = _kind_of_leaf(leaf)
        else:
            if "." in name:
                # A field of a struct, or a column of that name.  The schema
                # says which, and no more is known of it.
                column = fold_column_name(name.partition(".")[0])
                if _kind_of_text(self.recorded.get(column, "")) == ("nested",):
                    self.columns.setdefault(column, {}).setdefault(((), ("nested",)), set())
                else:
                    for either in (column, fold_column_name(name)):
                        self.unsettled.setdefault(either, set()).add((name, physical, logical))
                return
            kind = _kind_without_exact(
                physical, logical, _kind_of_text(self.recorded.get(fold_column_name(name), "")), whole)
            if kind is None:
                self.unsettled.setdefault(fold_column_name(name), set()).add((name, physical, logical))
        if kind is None or not isinstance(column, str):
            return
        self.columns.setdefault(fold_column_name(column), {}).setdefault((_folded(path), kind), set()).add(
            (name, physical, logical, exact, path))

    def kinds_of(self, column: str) -> Dict[Tuple[tuple, tuple], set]:
        """What the table's files hold *column* as."""
        for name, physical, logical in sorted(self.unsettled.pop(column, ())):
            told = {(name, physical, logical, "", ())}
            files = self.files_with(told) - self.files_without_a_value(told)
            read, _ = (self.leaves_of(min(files)) or {}).get(name, (None, None)) if files else (None, None)
            if read:
                self._take(name, physical, logical, "", False, read)
        return self.columns.get(column) or {}

    def shape_is_not_known(self, column: str, dtype) -> bool:
        """Whether *column* is nested in files that neither say what is in it
        nor, by the schema or by other files, hold it as *dtype*."""
        held = self.columns.get(column) or {}
        return ((), ("nested",)) in held and str(dtype) != self.recorded.get(column) and not all(
            (_folded(path), _kind_of(leaf)) in held for path, leaf in _leaves_of(dtype))

    def look_into_footers(self, column: str) -> bool:
        """Learn what *column* is in files that are described without the
        exact type, from the footers of the newest of them; whether it is
        anything the statistics and the schema had not said.

        They have one name for a timestamp with a zone and one without, and
        do not say what a nested column holds.  A table that has both types
        was then taken for one of the last frame's type, and refused the
        other one it had taken every day."""
        if self.stats is None:
            return False
        rows = self.stats
        if "exact_type" in rows.columns:
            rows = rows.filter(polars.col("exact_type").fill_null("") == "")
        names = [name for name in rows.get_column("column_name").unique().to_list()
                 if column in (fold_column_name(name), fold_column_name(name.partition(".")[0]))]
        leaves = rows.filter(polars.col("column_name").is_in(names)).select(
            "column_name", *(polars.col(name).fill_null("") for name in ("physical_type", "logical_type"))
        ).unique().rows()
        before = len(self.columns.get(column) or {})
        files: Dict[str, list] = {}
        for leaf in leaves:
            told = {(*leaf, "", ())}
            for file in self.files_with(told) - self.files_without_a_value(told):
                files.setdefault(file, []).append(leaf)
        for file in sorted(files, reverse=True)[:_FOOTERS_MAX_FILES]:
            read = self.leaves_of(file) or {}
            for leaf in files[file]:
                exact, _ = read.get(leaf[0], (None, None))
                if exact:
                    self._take(*leaf, "", False, exact)
        return len(self.columns.get(column) or {}) > before

    def rows_of(self, told: set) -> Optional[polars.DataFrame]:
        """The statistics of the leaves *told*; ``None`` for a kind only the
        schema tells of."""
        if self.stats is None or not told:
            return None
        rows = self.stats.filter(polars.col("column_name").is_in(list({name for name, *_ in told})))
        same = polars.lit(False)
        for _name, physical, logical, exact, _path in told:
            test = polars.lit(True)
            for field, value in (("physical_type", physical), ("logical_type", logical), ("exact_type", exact)):
                if field in rows.columns:
                    test = test & (polars.col(field).fill_null("") == value)
            same = same | test
        return rows.filter(same)

    def files_with(self, told: set) -> frozenset:
        rows = self.rows_of(told)
        if rows is not None:
            return frozenset(rows.get_column("file_path").unique().to_list())
        described = set() if self.stats is None else set(self.stats.get_column("file_path").unique().to_list())
        return frozenset(file for file in self.resources if file not in described) or frozenset(self.resources)

    def files_without_a_value(self, told: set) -> frozenset:
        """The files whose column (not a nested one) is NULL in every row."""
        rows = self.rows_of(told)
        if rows is None or "row_group_rows" not in rows.columns:
            return frozenset()
        empty = rows.group_by("file_path").agg(
            (polars.col("null_count") == polars.col("row_group_rows")).fill_null(False).all().alias("empty"))
        return frozenset(empty.filter("empty").get_column("file_path").to_list())

    def bounds(self, told: set, lane: str) -> Optional[tuple]:
        """The least and the greatest value of the leaves *told*, or ``None``
        when some file does not say (or there is none to say)."""
        rows = self.rows_of(told)
        if rows is None or self.undescribed:
            return None
        no_value = (polars.col("null_count") == polars.col("row_group_rows")).fill_null(False)
        if any(0 in path for *_names, path in told):
            # A list has as many values as it likes: the count of the NULLs
            # says that there is no other value only beside missing bounds.
            no_value = no_value & polars.col(f"min_{lane}").is_null() & polars.col(f"max_{lane}").is_null()
        rows = rows.filter(~no_value)
        if not rows.height:
            return (None, None)
        low, high = rows.get_column(f"min_{lane}"), rows.get_column(f"max_{lane}")
        if low.null_count() or high.null_count():
            return None
        return low.min(), high.max()

    def whole_numbers_fit_a_double(self, kind: tuple, told: set) -> bool:
        if kind[1] <= 32:
            return True
        bounds = self.bounds(told, "bigint")
        return bounds is not None and all(edge is None or abs(int(edge)) <= _DOUBLE_WHOLE for edge in bounds)

    def within_nanoseconds(self, told: set) -> bool:
        bounds = self.bounds(told, "timestamp")
        return bounds is not None and all(edge is None or _NS_LOW <= edge <= _NS_HIGH for edge in bounds)

    def leaves_of(self, file: str) -> Optional[Dict[str, tuple]]:
        """What the footer of *file* says of its leaves; ``None`` when it
        cannot be read."""
        leaves = _READ_FROM_FOOTERS.get(file)
        if leaves is None:
            from supertable.processing import _exact_types

            self.footers_read += 1
            footer = self.footer(file)
            if footer is None:
                return None
            leaves = {
                str(footer.schema.column(at).path): (
                    exact, _greatest_of_a_footer(footer, at) if "DECIMAL(" in (exact or "") else None)
                for at, exact in enumerate(_exact_types(footer))}
            if len(_READ_FROM_FOOTERS) >= 4096:
                _READ_FROM_FOOTERS.clear()
            _READ_FROM_FOOTERS[file] = leaves
        return leaves

    def greatest_decimal(self, told: set) -> Optional[Decimal]:
        """The greatest absolute value of the DECIMAL leaves *told*, from the
        footers of their files; ``None`` when that is not known.

        One write reads a few footers this process has not read before and
        judges by those it knows: a table does not stop taking a type because
        it has many files."""
        if self.undescribed:
            return None
        names = {name for name, *_ in told}
        greatest = Decimal(0)
        for file in sorted(self.files_with(told)):
            if file not in _READ_FROM_FOOTERS and self.footers_read >= _FOOTERS_MAX_FILES:
                continue
            leaves = self.leaves_of(file)
            if leaves is None:
                return None
            for name in names & leaves.keys():
                if leaves[name][1] is None:
                    return None
                greatest = max(greatest, leaves[name][1])
        return greatest


# ---------------------------------------------------------------------------
# Two kinds beside one another
# ---------------------------------------------------------------------------

def _digits(kind: tuple) -> int:
    """The digits before the point a whole number or a decimal can have."""
    if kind[0] == "decimal":
        return kind[1] - kind[2]
    return {8: 3, 16: 5, 32: 10, 64: 19 if kind[2] else 20}[kind[1]]


def _scale(*kinds: tuple) -> int:
    return max([kind[2] for kind in kinds if kind[0] == "decimal"], default=0)


def _always_exact(one: tuple, other: tuple) -> bool:
    """Whether columns of the two kinds are read together exactly whatever
    their values are."""
    if one == other or "null" in (one[0], other[0]) or "other" in (one[0], other[0]):
        return True
    a, b = sorted((one, other), key=lambda kind: kind[0])
    what = {a[0], b[0]}
    if what == {"bool"} or "bool" in what and what <= _NUMBERS | {"bool"}:
        return True
    if what == {"int"} or what == {"float"} or what == {"time"}:
        return True
    if what <= {"int", "decimal"}:
        return max(_digits(a), _digits(b)) + _scale(a, b) <= 38
    if what == {"float", "int"}:
        # (a is the float.)  A FLOAT holds a whole number of 16 bits.
        return b[1] <= 16
    if what == {"date"} or what == {"timestamp"} and a[2] == b[2]:
        return a[0] == "date" or a[2] or "ns" not in (a[1], b[1])
    if what == {"date", "timestamp"}:
        return not b[2] and b[1] != "ns"
    return False


def _whole_as(values: polars.Series, dtype) -> Optional[polars.Series]:
    """*values* as whole numbers of *dtype*, when each is one."""
    try:
        cast = values.cast(dtype, strict=False)
        if cast.null_count() != values.null_count():
            return None
        back = cast.cast(values.dtype, strict=False)
        return cast if back.null_count() == values.null_count() and (back == values).all() else None
    except polars.exceptions.PolarsError:
        return None


def _greatest(values: polars.Series):
    low, high = values.min(), values.max()
    return None if low is None else max(abs(low), abs(high))


def _as_kind(values: polars.Series, own: tuple, wanted: tuple) -> Optional[polars.Series]:
    """*values* (of kind *own*) stored as *wanted*, when none of them is
    changed by it; ``None`` otherwise."""
    dtype = _type_of(wanted)
    if dtype is None:
        return None
    pair = (own[0], wanted[0])
    if pair in (("float", "int"), ("int", "float"), ("float", "float")):
        return _whole_as(values, dtype)
    if pair in (("int", "decimal"), ("decimal", "decimal"), ("decimal", "int")):
        return _whole_as(values, dtype)
    if pair == ("decimal", "float"):
        # Fifteen digits come back from a DOUBLE as they were; more may not.
        greatest = _greatest(values)
        if greatest is not None and (wanted[1] != 64 or greatest >= Decimal(10) ** (_DOUBLE_DIGITS - own[2])):
            return None
        return values.cast(dtype)
    if pair == ("float", "decimal"):
        # By the shortest decimal that names the number: 19.99, and not the
        # digits its binary form has after them.
        try:
            cast = values.cast(polars.Float64).cast(polars.String).cast(dtype, strict=False)
            if cast.null_count() != values.null_count():
                return None
            if own[1] != 64:
                values = values.cast(polars.Float64)
            return cast if (cast.cast(polars.Float64) == values).all() else None
        except polars.exceptions.PolarsError:
            return None
    if wanted[0] == "timestamp" and not wanted[2] and own[0] in ("date", "timestamp"):
        return _instants_as(values, own, wanted[1])
    return None


def _instants_as(values: polars.Series, own: tuple, unit: str) -> Optional[polars.Series]:
    count = values.to_physical().cast(polars.Int64)
    have, want = _NS_PER["day" if own[0] == "date" else own[1]], _NS_PER[unit]
    if have < want:
        if (count % (want // have) != 0).any():
            return None
    else:
        greatest = _greatest(count)
        if greatest is not None and int(greatest) * (have // want) > _NS_EDGE:
            return None
    return values.cast(polars.Datetime(unit))


class _Loss(NamedTuple):
    """Why two columns cannot be read together exactly."""
    reason: str
    #: Whether the frame's own values are the reason, not the table's.
    by_the_frame: bool = False


def _zoned(kind: tuple) -> bool:
    return kind[0] == "timestamp" and kind[2]


def _loss(values: polars.Series, own: tuple, held: tuple, told: set, table: _Held) -> Optional[_Loss]:
    """Why *values*, of kind *own*, and the table's leaves *told*, of kind
    *held*, are not read together exactly; ``None`` when they are."""
    if _always_exact(own, held):
        return None
    what = {own[0], held[0]}
    if held[0] == "text" and own[0] in _READ_AS_THEIR_TEXT and not _zoned(own):
        return None
    if what == {"float", "int"}:
        rounds = "the engine would read the column as DOUBLE, which rounds whole numbers above 2^53, and "
        if own[0] == "int":
            greatest = _greatest(values)
            return _Loss(rounds + "the frame holds one", True) if (
                greatest is not None and greatest > _DOUBLE_WHOLE) else None
        return None if table.whole_numbers_fit_a_double(held, told) else _Loss(
            rounds + "the table holds one, or its statistics do not exclude it")
    if what == {"float", "decimal"}:
        rounds = f"the engine would read the column as DOUBLE, which holds {_DOUBLE_DIGITS} digits of a DECIMAL, and "
        by_the_frame = own[0] == "decimal"
        kind = own if by_the_frame else held
        if kind[1] <= _DOUBLE_DIGITS:
            return None
        greatest = _greatest(values) if by_the_frame else table.greatest_decimal(told)
        if greatest is not None and greatest < Decimal(10) ** (_DOUBLE_DIGITS - kind[2]):
            return None
        return _Loss(rounds + ("the frame holds a value of more" if by_the_frame else
                               "the table holds a value of more, or that could not be excluded"), by_the_frame)
    if what <= {"int", "decimal"}:
        room = Decimal(10) ** (38 - _scale(own, held))
        greatest = _greatest(values)
        if greatest is not None and greatest >= room:
            return _Loss("no DECIMAL of 38 digits holds the frame's values beside the table's", True)
        if held[0] == "int":
            bounds = table.bounds(told, "bigint")
            stored = None if bounds is None else max((abs(int(edge)) for edge in bounds if edge is not None), default=0)
        else:
            stored = table.greatest_decimal(told)
        if stored is not None and stored < room:
            return None
        return _Loss("no DECIMAL of 38 digits is certain to hold the table's values beside the frame's")
    if what <= {"date", "timestamp"}:
        if _zoned(own) or _zoned(held):
            return _Loss("which moment a value without a time zone is would depend on the reader's host")
        reach = ("the engine would read the column in nanoseconds, which reach from 1677-09-21 to 2262-04-11, and "
                 "{} holds a value outside them")
        if own[:2] != ("timestamp", "ns"):
            return _Loss(reach.format("the frame"), True)    # or it would have been stored in nanoseconds
        return None if table.within_nanoseconds(told) else _Loss(
            reach.format("the table") + ", or its statistics do not exclude it")
    if own[0] == "text" and held[0] in _READ_AS_THEIR_TEXT:
        return _Loss("one text turns the column into text for every row of the table")
    if held[0] == "text" and _zoned(own):
        return _Loss("the text of a value with a time zone would depend on the reader's host")
    if what == {"text", "bytes"}:
        return _Loss("the engine would read the text of every row as bytes")
    return _Loss("the engine cannot read the two as one column")


def _wanted_kinds(own: tuple, held: List[tuple]) -> List[tuple]:
    """The kinds to try to store a column of kind *own* as, best first."""
    if own[0] in _NUMBERS:
        kinds = [kind for kind in held if kind[0] in _NUMBERS]
        if own[0] == "float" and any(kind[0] == "int" for kind in kinds):
            kinds += [("int", 64, True), ("int", 64, False)]
        if kinds and any(kind[0] == "float" for kind in (*kinds, own)):
            kinds.append(("float", 64))
    elif own[0] in ("date", "timestamp") and not _zoned(own):
        kinds = [kind for kind in held if kind[0] == "timestamp" and not kind[2]]
        if own[:2] == ("timestamp", "ns"):
            kinds.append(("timestamp", "us", False))
    else:
        kinds = []
    return [kind for at, kind in enumerate(kinds) if kind != own and kind not in kinds[:at]]


def _fit_leaf(values: polars.Series, own: tuple, held: Dict[tuple, set], table: _Held, *, nested: bool):
    """How the leaf *values* of kind *own* stands beside the kinds *held*:
    ``(the kind to store it as or None, None)``, or ``(None, (the loss, the
    kind it is beside, the kinds the write is refused for))``."""
    if all(_always_exact(own, kind) for kind in held):
        return None, None
    if values.null_count() == len(values):
        # No value: its type says nothing, and it takes the table's.
        return next((kind for kind in held if _type_of(kind) is not None), None), None
    present = values.drop_nulls()

    def losses(kind, of):
        found = ((_loss(of, kind, other, told, table), other) for other, told in held.items())
        return [(loss, other) for loss, other in found if loss is not None]

    # Asked only where it decides: it can read footers (``greatest_decimal``).
    found = losses(own, present) if own in held else None
    if found or found is None:
        for wanted in _wanted_kinds(own, list(held)):
            if nested and own[0] == "float" and wanted[0] == "decimal":
                continue                    # polars rounds these its own way inside a list or a struct
            stored = _as_kind(present, own, wanted)
            if stored is not None and not losses(wanted, stored):
                return wanted, None
    if found is None:
        found = losses(own, present)
    refused = [(loss, other) for loss, other in found if not _lost_already(own, loss, other, held, table)]
    if refused:
        return None, (*refused[0], [kind for _why, kind in refused])
    return None, ((*found[0], []) if found else None)


def _group(kind: tuple) -> tuple:
    """What two kinds share that stand in the same way beside a third."""
    return ("timestamp", kind[1] == "ns", kind[2]) if kind[0] == "timestamp" else (kind[0],)


def _lost_already(own: tuple, loss: _Loss, other: tuple, held: Dict[tuple, set], table: _Held) -> bool:
    """Whether the table's files already stand beside those of kind *other*
    as the frame would.  One more is then no new loss, and refusing it would
    stop every write to a table that an older release left so."""
    alike = {kind: told for kind, told in held.items()
             if _group(kind) == _group(own) and not _always_exact(kind, other)}
    if not loss.by_the_frame:
        return bool(alike)
    # It is the frame's values that are too large: are the table's as well?
    if own[0] == "int" and other[0] == "float":
        return any(not table.whole_numbers_fit_a_double(kind, told) for kind, told in alike.items())
    return own[0] in ("date", "timestamp") and any(not table.within_nanoseconds(told) for told in alike.values())


# ---------------------------------------------------------------------------
# The check
# ---------------------------------------------------------------------------

def fit_to_the_table(
        frame: polars.DataFrame,
        snapshot: dict,
        load_statistics: Callable[[], Optional[polars.DataFrame]],
        *,
        table_name: str,
        only: Optional[Any] = None,
        footer: Callable[[str], Any] = lambda _file: None,
) -> Tuple[polars.DataFrame, List[ColumnTypeConflict]]:
    """*frame* with its columns in types that are read exactly together with
    the table's files, and the columns for which there is none.

    *snapshot* is the table as it was read under its lock, *load_statistics*
    loads its statistics (asked only when the table has files).  *only* are
    the columns to look at (the keys of a delete); all of them without it.
    *footer* reads one file's footer.

    A conflict names the files it is with: the write is right all the same
    when it takes every one of them out of the table.
    """
    if not snapshot.get("resources"):
        return frame, []                   # no file: the frame says what the table is
    table = _Held(snapshot, load_statistics(), footer)
    conflicts: List[ColumnTypeConflict] = []
    changed: List[polars.Series] = []
    for name in frame.columns:
        column = fold_column_name(name)
        if column in SYSTEM_COLUMNS or only is not None and name not in only:
            continue
        held = table.kinds_of(column)
        if not held:
            continue
        series = frame.get_column(name)
        stored, conflict = _fit_column(series, column, held, table)
        if only is None and (conflict is not None and conflict.refused
                             or table.shape_is_not_known(column, series.dtype)) and table.look_into_footers(column):
            stored, conflict = _fit_column(series, column, table.kinds_of(column), table)
        if stored is not None:
            logger.debug(f"[write] column {name!r} is stored as {stored.dtype}, the table's type, not {series.dtype}")
            changed.append(stored)
        elif conflict is not None and not conflict.refused:
            logger.warning(
                f"[write] column {name!r} of table {table_name!r} is {conflict.held} in some files and {conflict.own} "
                f"in others: {conflict.reason}. The frame was taken because the table already holds both.")
        elif conflict is not None:
            conflicts.append(ColumnTypeConflict(name, (
                f"Column {name!r} of table {table_name!r} cannot take this frame. The frame holds it as "
                f"{conflict.own}, the table's files as {conflict.held}: {conflict.reason}. Nothing was written. "
                "Convert the column to the table's type, write it under another name, or replace all rows that hold "
                "the other type. SUPERTABLE_WRITE_TYPE_CHECK_ENABLED=false takes every frame as it is."
            ), conflict.files))
    return (frame.with_columns(changed) if changed else frame), conflicts


class _Conflict(NamedTuple):
    own: str
    held: str
    reason: str
    #: Every file the column cannot stand beside, of whichever type.
    files: frozenset = frozenset()
    refused: bool = True


def _fit_column(series: polars.Series, column: str, held: Dict[Tuple[tuple, tuple], set], table: _Held):
    """``(the column as it is to be stored or None, a _Conflict or None)``."""
    if isinstance(series.dtype, polars.Duration):
        recorded = _DURATION.match(table.recorded.get(column, ""))
        if recorded and recorded[1] != series.dtype.time_unit:
            return _in_the_unit(series, recorded[1], table)
    kinds = {_folded(path): (path, _kind_of(dtype)) for path, dtype in _leaves_of(series.dtype)}
    if all(_always_exact(kinds[where][1], kind) if where in kinds else not _crosses(where, kind, kinds)
           for where, kind in held):
        return None, None                   # nearly every column

    if isinstance(series.dtype, polars.Duration):
        series = series.to_physical()       # the count, which is what a file holds
    # A file in which the column has no value says nothing about its type.
    held = {(where, kind): told for (where, kind), told in held.items()
            if kind[0] not in ("null", "other") and not (
                where == () and told and table.files_with(told) <= table.files_without_a_value(told))}
    if series.null_count() == len(series) and not any(kind[0] == "raw128" for _where, kind in held):
        dtype = None
        if len({where for where, _kind in held}) == len(held):
            dtype = _type_from_leaves({_as_spelled(where, told): kind for (where, kind), told in held.items()})
        elif all(where == () for where, _kind in held):
            dtype = next((_type_of(kind) for _where, kind in held), None)
        if held and dtype != series.dtype:
            return polars.Series(series.name, [None] * len(series), dtype=dtype or polars.Null), None
        return None, None

    refusals = [_Conflict(_shape(series.dtype), _shape_of(where, kind),
                          "the engine cannot read the two as one column", table.files_with(told))
                for (where, kind), told in held.items() if where not in kinds and _crosses(where, kind, kinds)]
    wanted: Dict[tuple, tuple] = {}
    noted = None
    for where, (path, own) in kinds.items():
        beside = {kind: told for (at, kind), told in held.items() if at == where}
        if not beside:
            continue
        values = _values_at(series, path)
        if own[0] == "int":
            values = values.to_physical()           # a duration is its count
        kind, found = _fit_leaf(values, own, beside, table, nested=bool(path))
        if found is not None:
            loss, other, against = found
            inside = "" if not path else f" at {'.'.join('[]' if step == 0 else str(step) for step in path)}"
            noted = _Conflict(_named(own) + inside, _named(other) + inside, loss.reason, refused=False)
            if against:
                refusals.append(noted._replace(
                    files=frozenset().union(*(table.files_with(beside[kind]) for kind in against)), refused=True))
        elif kind is not None and kind != own:
            wanted[path] = kind
    if refusals:
        return None, refusals[0]._replace(files=frozenset().union(*(refusal.files for refusal in refusals)))
    if not wanted:
        return None, noted
    if () in wanted:
        stored = _as_kind(series, kinds[()][1], wanted[()])
        return (series.cast(_type_of(wanted[()])) if stored is None else stored.alias(series.name)), None
    return series.cast(_with_leaves(series.dtype, {path: _type_of(kind) for path, kind in wanted.items()})), None


def _as_spelled(where: tuple, told: set) -> tuple:
    """The steps to a leaf as a file spells them."""
    return next((path for *_names, path in told if _folded(path) == where), where)


def _crosses(where: tuple, kind: tuple, kinds: Dict[tuple, tuple]) -> bool:
    """Whether the table's leaf of *kind* at *where* stands where the frame
    has something of another build: a value beside a list or a struct, or a
    list beside a struct."""
    if kind[0] in ("null", "other"):
        return False
    if kind[0] == "nested":                 # a list or a struct, not known of what
        return () in kinds and kinds[()][1][0] != "null"
    for at, (_path, own) in kinds.items():
        if own[0] in ("null", "other"):
            continue
        for mine, theirs in zip(at, where):
            if mine == theirs:
                continue
            if isinstance(mine, str) == isinstance(theirs, str) or theirs in (1, 2):
                break                       # another field of a struct; a file's own MAP, not judged here
            return True
        else:
            if len(at) != len(where):
                return True
    return False


def _shape(dtype) -> str:
    text = str(dtype)
    return text if len(text) <= 120 else text[:117] + "..."


def _shape_of(where: tuple, kind: tuple) -> str:
    if where == ():
        return _named(kind)
    return ("a list" if where[0] == 0 else "a struct") + f" that holds {_named(kind)}"


def _in_the_unit(series: polars.Series, unit: str, table: _Held):
    """A duration is stored as its count, and only the table's schema says
    of what: a frame's is counted in the same unit."""
    have, want = _NS_PER[series.dtype.time_unit], _NS_PER[unit]
    count = series.to_physical()
    greatest = _greatest(count)
    if greatest is None or (not (count % (want // have) != 0).any() if have < want
                            else int(greatest) * (have // want) <= _NS_EDGE):
        return series.cast(polars.Duration(unit)), None
    return None, _Conflict(f"duration in {series.dtype.time_unit}", f"duration in {unit}",
                           "a count of one unit would be read as a count of the other", frozenset(table.resources))
