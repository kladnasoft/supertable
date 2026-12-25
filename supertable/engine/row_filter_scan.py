"""Decide a row filter on the values the files hold.

A column that is a whole number or a DECIMAL in one file and a DOUBLE in
another is read as DOUBLE, which rounds whole numbers above 2^53.  The row
filter of a role or a share compared after that lets through the rows of every
tenant whose id rounds to the same number.  A column that is a number in one
file and text in another is read as text, where '100' comes before '99'.

For such a column the filter is applied where the files of one type are
scanned, to the value as it is stored, before the rows are put together
(``engine_common.files_scanned``).  Its text is not changed.  What it is
compared on is the column in a type that holds both the stored value and the
filter's own: a whole number beside ``'-15.5'`` is a DECIMAL with one place,
and not -15.5 a whole number.
"""

from __future__ import annotations

import re
from decimal import Decimal, InvalidOperation
from functools import lru_cache
from itertools import product
from typing import Dict, List, Optional, Tuple

import sqlglot
from sqlglot import exp

from supertable.config.defaults import logger
from supertable.engine.decimal_scan import KIND_FAR, KIND_WIDE
from supertable.engine.engine_common import _as_read_together, duckdb_type_for_polars, quote_identifier
from supertable.utils.helper import fold_column_name
from supertable.utils.sql_read import limited

_NUMBERS = frozenset({"small", "integer", "decimal", "float", "double"})
_COMPARISONS = (exp.EQ, exp.NEQ, exp.GT, exp.GTE, exp.LT, exp.LTE, exp.Between, exp.In,
                exp.NullSafeEQ, exp.NullSafeNEQ)
#: Every DOUBLE of this size is a whole number, and whole numbers of this
#: size have no DOUBLE each.
_WHOLE_FROM = 2 ** 53
_INTEGER_NAMES = {
    (8, True): "TINYINT", (16, True): "SMALLINT", (32, True): "INTEGER", (64, True): "BIGINT",
    (8, False): "UTINYINT", (16, False): "USMALLINT", (32, False): "UINTEGER", (64, False): "UBIGINT",
}

#: What a column without a value is given to a filter as, by what other files
#: hold it as: a type every constant it is compared with there converts to.
_ABSENT = {"small": "DOUBLE", "integer": "DOUBLE", "decimal": "DOUBLE", "float": "DOUBLE", "double": "DOUBLE",
           "local": "TIMESTAMP", "nanoseconds": "TIMESTAMP", "zoned": "TIMESTAMP WITH TIME ZONE",
           "BOOLEAN": "BOOLEAN", "bytes": "BLOB"}

#: One scan of the files of one type: what is selected from them, which of
#: their rows it is for (``""``: all), the filter, and what is selected of the
#: rows that meet it.
Branch = Tuple[str, str, str, str]


def row_filters_of_files(
        where_clause: str, layouts: List[tuple], alias: str, *,
        columns: Optional[Dict[str, Optional[str]]] = None, renamed=(),
) -> Optional[Dict[int, Tuple[Tuple[Branch, ...], tuple]]]:
    """*where_clause* for the files at each position of *layouts* (their
    leaves, ``decimal_scan.layouts_of``), with that layout, or ``None`` where
    it is right on the columns as they are read, which is nearly always.

    *columns* are the table's columns with the types its schema declares: a
    file without one of them has NULL for it.  *renamed* are the positions of
    files that are read under other column names than they hold.  Raises
    ``PermissionError`` where the condition can neither be applied to the
    stored values nor to the columns as read."""
    held: Dict[str, set] = {}
    for layout in set(layouts):
        for leaf in layout:
            held.setdefault(fold_column_name(leaf.path[0]), set()).add(leaf)
    suspects = {name for name, leaves in held.items() if _read_as_another(leaves)}
    if not suspects:
        return None
    named = _columns_compared(where_clause)
    if named is None:
        raise _refusal(alias, sorted(suspects)[0], "the filter could not be read")
    several = suspects & named.keys()
    if not several:
        return None
    for name in several:
        compared = named[name]
        if compared.field or any(len(leaf.path) > 1 for leaf in held[name]):
            raise _refusal(alias, name, "the filter compares a field of it")
        if compared.places and compared.elsewhere:
            raise _refusal(alias, name, "the filter does more with it than compare it with a constant")
    # In the scan of one type every column the filter names is of that type:
    # another one that is read as a common type is given to it as that.
    several |= {
        name for name, compared in named.items()
        if not compared.field and all(len(leaf.path) == 1 for leaf in held.get(name, ()))
        and len({leaf.type_name for leaf in held.get(name, ()) if leaf.kind != "empty"}) > 1}
    if any(set(named) - {fold_column_name(leaf.path[0]) for leaf in layouts[position]} for position in renamed):
        raise _refusal(alias, sorted(several)[0], "some of them hold the filter's columns under older names")

    known = {fold_column_name(name): declared for name, declared in (columns or {}).items()}
    absent = {name: _type_of_absent(held.get(name, ()), known.get(name), compared)
              for name, compared in named.items() if name in known or name in held}
    written = {layout: _branches(where_clause, layout, named, held, several, absent, alias)
               for layout in set(layouts)}
    return {position: (written[layout], layout) for position, layout in enumerate(layouts)}


def _read_as_another(leaves) -> bool:
    """Whether a comparison of the column as it is read, over files that hold
    it as *leaves*, can differ from one with what they store."""
    of_place: dict = {}
    for leaf in leaves:
        of_place.setdefault(tuple(map(str, leaf.path[1:])), set()).add(leaf)
    for alike in of_place.values():
        kinds = {leaf.kind for leaf in alike} - {"empty"}
        if "text" in kinds and kinds & _NUMBERS:
            return True
        if kinds & {"float", "double"} and "bytes" not in kinds and any(
                leaf.decimal[0] > 15 if leaf.decimal is not None
                else leaf.kind == "integer" and leaf.note == KIND_WIDE for leaf in alike if leaf.kind != "empty"):
            return True
    return False


def _refusal(alias: str, column: str, reason: str) -> PermissionError:
    # The role need not know which column it is filtered by: that is for the log.
    logger.warning(f"[row filter] table alias {alias!r}: the files hold column {column!r} as several types, "
                   f"and {reason}")
    return PermissionError(
        f"Could not apply the row filter for table alias {alias!r}: the table's files hold a column it names as "
        f"several types, and {reason}. The log names the column. Write the table's rows again with one type for it, "
        f"or change the filter to comparisons of the column with constants.")


class _Compared:
    """What the filter compares one column with."""

    def __init__(self):
        self.places = 0          # decimals of the constants written as text
        self.beyond = False      # one of them is no BIGINT
        self.numbers = True      # each of them is a number
        self.elsewhere = False   # it stands in something else than a comparison
        self.field = False       # the filter names a field of it


@lru_cache(maxsize=512)
def _columns_compared(where_clause: str) -> Optional[Dict[str, _Compared]]:
    try:
        condition = sqlglot.parse_one(where_clause, read=limited("duckdb"))
    except Exception:
        return None
    if condition is None or condition.find(exp.Query, exp.Star) is not None:
        return None
    found: Dict[str, _Compared] = {}
    for column in condition.find_all(exp.Column):
        parts = [fold_column_name(part.name) for part in column.parts]
        for part in parts:
            told = found.setdefault(part, _Compared())
            told.field |= len(parts) > 1
        node, parent = column, column.parent
        while isinstance(parent, exp.Paren):
            node, parent = parent, parent.parent
        if isinstance(parent, _COMPARISONS):
            for other in parent.iter_expressions():
                if other is not node:
                    _note_constant(found[parts[-1]], other)
        elif isinstance(parent, (exp.Dot, exp.Bracket)):
            told.field = True
        elif not isinstance(parent, (exp.Is, exp.Not, exp.And, exp.Or, exp.Case, exp.If)) and \
                column.find_ancestor(exp.Case) is None:
            # The choices FilterBuilder writes by the column's type stand in
            # a CASE, and are right for whichever type it is shown in.
            told.elsewhere = True
    return found


def _note_constant(told: _Compared, other) -> None:
    while isinstance(other, exp.Paren):
        other = other.this
    if not (isinstance(other, exp.Literal) and other.is_string):
        return
    try:
        number = Decimal(re.sub(r"(?<=\d)_(?=\d)", "", other.this.strip()))
    except InvalidOperation:
        number = None
    if number is None or not number.is_finite():
        told.numbers = False
        return
    if number:
        number = number.normalize()
    told.places = max(told.places, -number.as_tuple().exponent)
    told.beyond |= not -2 ** 63 <= number < 2 ** 63


def _integer_name(leaf) -> str:
    text = leaf.type_name
    if not text.upper().startswith("INT32") and not text.upper().startswith("INT64"):
        return text.upper()                                          # DuckDB's own name, from a footer
    said = re.search(r"INT\((\d+),(un)?signed\)", text)
    return _INTEGER_NAMES[(int(said[1]), said[2] is None)] if said else _INTEGER_NAMES[(int(text[3:5]), True)]


def _type_of_absent(leaves, declared: Optional[str], compared: _Compared) -> str:
    """The type *compared* is given as where it has no value."""
    kinds = {leaf.kind for leaf in leaves} - {"empty"}
    types = {_ABSENT.get(kind, "VARCHAR") for kind in kinds}
    if len(types) == 1:
        return types.pop()
    if kinds and compared.numbers and kinds <= _NUMBERS | {"text"}:
        return "DOUBLE"
    return "VARCHAR" if kinds or not declared else duckdb_type_for_polars(declared)


def _branches(where_clause, layout, named, held, several, absent, alias) -> Tuple[Branch, ...]:
    here = {fold_column_name(leaf.path[0]): leaf for leaf in layout}
    shown, back, added = [], [], []
    choices = []
    for name in sorted(named):
        leaf = here.get(name)
        if leaf is None:
            if name in absent:
                added.append((quote_identifier(name), f"CAST(NULL AS {absent[name]})"))
            continue
        if leaf.kind == "empty" and len(leaf.path) == 1:
            column = quote_identifier(leaf.path[0])
            shown.append((column, f"CAST(NULL AS {absent[name]})"))
            back.append((column, 'CAST(NULL AS "NULL")'))
            continue
        if name not in several:
            continue
        column, told = quote_identifier(leaf.path[0]), named[name]
        kinds = {other.kind for other in held[name]}
        if "text" in kinds and not (told.numbers and leaf.kind in _NUMBERS):
            shown.append((column, f"CAST({column} AS VARCHAR)"))    # as it is read
            continue
        exact = f"DECIMAL(38,{told.places})" if told.places or told.beyond else "HUGEINT"
        if leaf.kind == "local" and "zoned" not in kinds:
            # A date beside a timestamp; nanoseconds do not reach a far one.
            far = any(other.note == KIND_FAR for other in held[name])
            unit = "TIMESTAMP_NS" if "nanoseconds" in kinds and not far else "TIMESTAMP"
            shown.append((column, f"CAST({column} AS {unit})"))
        elif leaf.kind in ("small", "integer") or leaf.kind == "BOOLEAN" and kinds & _NUMBERS:
            own = _integer_name(leaf)
            bits = 20 if own in ("UBIGINT", "BIGINT") else 39 if "HUGEINT" in own else 10
            if own != "BIGINT" or exact != "HUGEINT":
                if bits + told.places > 38 and exact != "HUGEINT":
                    raise _refusal(alias, name, "the filter compares it with a constant of too many decimals")
                shown.append((column, f"CAST({column} AS {exact})"))
                back.append((column, f"CAST({column} AS {own})"))
        elif leaf.kind == "decimal":
            precision, scale = leaf.decimal
            places = max(scale, told.places)
            if precision - scale + places > 38:
                raise _refusal(alias, name, "the filter compares it with a constant of too many decimals")
            shown.append((column, f"CAST({column} AS DECIMAL(38,{places}))"))
            back.append((column, f"CAST({column} AS DECIMAL({precision},{scale}))"))
        elif leaf.kind in ("float", "double"):
            whole = f"TRY_CAST({column} AS HUGEINT)"
            if exact != "HUGEINT":
                whole = f"TRY_CAST({whole} AS {exact})"
            size = (f"(abs(CAST({column} AS DOUBLE)) >= {_WHOLE_FROM} AND "
                    f"abs(CAST({column} AS DOUBLE)) < 1e{38 - told.places})")
            choices.append((column, whole, size))
    if len(choices) > 4:
        raise _refusal(alias, sorted(several)[0], "the filter names too many such columns")

    def select(replaced, more=(), without=()):
        text = "*"
        if without:
            text += f" EXCLUDE ({', '.join(without)})"
        if replaced:
            text += " REPLACE (" + ", ".join(f"{value} AS {column}" for column, value in replaced) + ")"
        return ", ".join([text, *(f"{value} AS {column}" for column, value in more)])

    result = []
    for large in product((False, True), repeat=len(choices)):
        # A DOUBLE too large to have a fraction is compared as the whole
        # number it is, and any other one as the DOUBLE nearest to the
        # constant, which is what writing the constant into it stores.
        replaced, returned, sizes = list(shown), list(back), []
        for (column, whole, size), is_large in zip(choices, large):
            sizes.append(f"{size} IS {'' if is_large else 'NOT '}TRUE")
            if is_large:
                replaced.append((column, whole))
                returned.append((column, f"CAST({column} AS DOUBLE)"))
            else:
                # Not decided from the file's bounds, which can leave a NaN out.
                replaced.append((column, _as_read_together(column)))
        result.append((select(replaced, added), " AND ".join(sizes), where_clause,
                       select(returned, (), [column for column, _ in added])))
    return tuple(result)
