# route: supertable.utils.engine_hazards
"""The calls that end the reader's process, refused before they are run.

DuckDB runs inside the reader's own process.  A call it crashes on is not an
error of one query: it ends the process, and every query of everybody else in
it.  Which calls those are was found by giving every function and every cast
the read gate admits the ends of its arguments' ranges, and texts that nest
200,000 levels deep (DuckDB 1.5.5):

  * ``lead``/``lag`` with an offset of -9223372036854775808 that is known
    before the query runs, however it is spelled;
  * ``ntile(n ORDER BY x)`` over a window frame that can hold no row.
    ``percent_rank``, ``lead`` and ``lag`` with an ORDER BY of their own are
    internal errors there, after which DuckDB refuses everything until the
    database is opened again;
  * ``reservoir_quantile`` with a quantile that is NaN; an empty list of them
    and a sample of 2147483647 rows are internal errors, also where
    ``list_aggregate`` calls it by its name;
  * a JSON document that nests some ten thousand levels or more, handed to a
    function that calls itself for every level: ``json_structure``,
    ``json_group_structure``, ``json_contains``, ``json_merge_patch``, the
    second argument of ``from_json`` and ``json_transform``,
    ``json_deserialize_sql``, and a cast to VARIANT (``cast_to_type`` too).
    ``json_tree`` writes such a document out once for every level: 400 KB of
    brackets took more than 17 GB, and the kernel ended the process;
  * a name of some 20,000 parts (``id.a.a.a...``).

A query can make such a document itself (``repeat('[', 200000)``), and what a
text will hold is not known before it runs.  So those functions are given what
cannot nest deeper than somebody stored it: constants, columns of a stored
table, and what is taken out of them.  A column that a subquery or a WITH
computed is refused, and the call can be written in the SELECT that reads the
table.

DuckDB casts to VARIANT by itself whatever stands beside a VARIANT: in a
``coalesce``, a list, the other branch of a UNION, the default of a ``lead``.
So a query makes no VARIANT at all.

``SUPERTABLE_DUCKDB_ALLOW_CRASHING_CALLS`` admits them all again.

What is judged is DuckDB's own parse tree (``json_serialize_sql``).
"""

from __future__ import annotations

import json
import re
from typing import Any, Callable, Dict, Iterator, Optional, Tuple

from supertable.config.settings import settings

#: How deep a JSON constant may nest.  A structure of 2,000 levels already
#: takes DuckDB a minute to bind.
_DEEPEST_CONSTANT = 100

#: The largest offset of lead and lag taken from numbers in the query, and the
#: largest sample of reservoir_quantile.
_LARGEST_OFFSET = 2 ** 62
_LARGEST_SAMPLE = 1_000_000

#: The most parts of one name.  With more, DuckDB says that the expression is
#: too deep, as long as it does not crash.
_MOST_PARTS_OF_A_NAME = 1_000

#: The functions that call themselves for every level of a document, and the
#: first of their arguments that is one.
_CALLED_FOR_EVERY_LEVEL = {
    "json_structure": 0, "json_group_structure": 0,
    "json_contains": 0, "json_merge_patch": 0,
    "json_transform": 1, "json_transform_strict": 1,
    "from_json": 1, "from_json_strict": 1,
    "cast_to_type": 0,                                # to VARIANT, for one
    "json_tree": 0,
}

#: Those whose second argument names the types of what they return.
_GIVEN_A_STRUCTURE = ("json_transform", "json_transform_strict", "from_json", "from_json_strict")

#: What such an argument is written with, if not as one constant.
_WRITES_A_STRUCTURE = frozenset({
    "json", "to_json", "json_quote", "json_object", "json_array",
    "list_value", "struct_pack", "row"})

#: The functions that call an aggregate by the name in their second argument.
_CALLS_BY_NAME = ("list_aggregate", "list_aggr", "array_aggregate", "array_aggr", "aggregate")

#: What gives a part of what it is given, or puts one level around it.
_NOT_DEEPER = frozenset({
    "json", "json_extract", "json_extract_string", "json_extract_path",
    "json_extract_path_text", "->", "->>", "json_value", "json_query",
    "struct_extract", "array_extract", "list_extract", "map_extract",
    "to_json", "json_quote", "json_object", "json_array", "json_group_array",
    "json_group_object", "list_value", "struct_pack", "row", "map",
    "min", "max", "any_value", "first", "last", "arg_min", "arg_max",
    "count", "count_star", "sum", "avg", "lower", "upper", "trim", "nullif",
    "+", "-", "*", "/", "//", "%",
})

#: The window functions that need a row in the frame when they are given an
#: ORDER BY of their own.
_FRAME_MUST_HOLD_A_ROW = ("ntile", "percent_rank", "lead", "lag")

_JSON_TEXT = re.compile(r'"(?:[^"\\]|\\.)*(?:"|\\?\Z)', re.DOTALL)      # or never closed
_JSON_ESCAPE = re.compile(r"\\u([0-9a-fA-F]{4})")

#: Says what a column can be: whether it is one of a stored table if it is one
#: of any relation, and the expression of the SELECT list that is called so.
ColumnIs = Callable[[Dict[str, Any]], Tuple[bool, Optional[Dict[str, Any]]]]


def is_a_hazard(node: Dict[str, Any]) -> bool:
    """Whether *node*, an expression of the tree, is one to be looked at."""
    if node.get("class") == "CAST":
        return _names_variant(node.get("cast_type"))
    if node.get("class") == "COLUMN_REF":
        return len(node.get("column_names") or []) > _MOST_PARTS_OF_A_NAME
    name = str(node.get("function_name") or "").casefold()
    if node.get("class") == "WINDOW" and (
            name in ("lead", "lag") and node.get("offset_expr")
            or name in _FRAME_MUST_HOLD_A_ROW and node.get("arg_orders")):
        return True
    return (name in _CALLED_FOR_EVERY_LEVEL or name in _CALLS_BY_NAME
            or name in ("reservoir_quantile", "json_deserialize_sql")
            or name.startswith("variant_"))


def refuse_a_hazard(node: Dict[str, Any], column_is: ColumnIs) -> None:
    """Refuse *node* (see ``is_a_hazard``) unless DuckDB surely survives it."""
    if settings.SUPERTABLE_DUCKDB_ALLOW_CRASHING_CALLS:
        return
    columns = _Columns(column_is)
    name = str(node.get("function_name") or "").casefold()
    arguments = node.get("children") or []
    if name in _CALLS_BY_NAME and len(arguments) > 1:
        called = _constant(arguments[1])
        if not isinstance(called, str):
            _refuse(f"{name}() of an aggregate that is not named by a constant",
                    "write the name of the aggregate as text")
        name = called.casefold()
        arguments = [arguments[0], *arguments[2:]]
    if name in _FRAME_MUST_HOLD_A_ROW and node.get("arg_orders") and not _frame_holds_its_row(node):
        _refuse(f"{name}(... ORDER BY ...) over a frame that can be empty",
                "leave the frame out, or let it hold the current row")
    if name in ("lead", "lag") and node.get("offset_expr"):
        largest = _largest(node["offset_expr"], columns)
        if largest is None or largest > _LARGEST_OFFSET:
            _refuse(f"{name}() with this offset",
                    "write the offset as a whole number, or as a column")
    elif name == "reservoir_quantile":
        size = _number(arguments[2]) if len(arguments) > 2 else 1
        if (len(arguments) < 2 or not _quantiles(arguments[1])
                or not isinstance(size, int) or size > _LARGEST_SAMPLE):
            _refuse("reservoir_quantile() with these arguments",
                    "write the quantiles as numbers from 0 to 1 and the sample "
                    f"as a number of rows up to {_LARGEST_SAMPLE}")
    elif name in _CALLED_FOR_EVERY_LEVEL:
        if not all(_not_deeper(argument, columns)
                   for argument in arguments[_CALLED_FOR_EVERY_LEVEL[name]:]):
            _refuse(f"{name}() on a document the query puts together",
                    f"call it on {_WHAT_IS_STORED}")
        if name in _GIVEN_A_STRUCTURE and not all(
                _makes_no_variant(argument, columns) for argument in arguments[1:]):
            _refuse(f"{name}() with a structure that names VARIANT, or that is not written out",
                    "write the structure as a constant, with JSON for such a part")
    elif name == "json_deserialize_sql":
        _refuse("json_deserialize_sql()", "write the statement itself")
    elif node.get("class") == "CAST" or name.startswith("variant_"):
        _refuse("a value of type VARIANT", "keep the value as JSON")
    elif node.get("class") == "COLUMN_REF":
        _refuse(f"a name of more than {_MOST_PARTS_OF_A_NAME} parts",
                "take the value out in fewer steps")


_WHAT_IS_STORED = (
    "a constant or a column, in the SELECT that reads the table, written "
    "with a name for that table that nothing else in the query has")


def _refuse(what: str, instead: str) -> None:
    raise ValueError(
        f"{what} is not permitted on the read path: DuckDB can crash on it, "
        f"which ends the server process; {instead} "
        f"(SUPERTABLE_DUCKDB_ALLOW_CRASHING_CALLS=true admits it)")


class _Columns:
    """What the columns of one call are judged to be.

    An expression of the SELECT list can name another, twice, and that one a
    third: followed every time, a chain of thirty is a billion steps.  So each
    is judged once.
    """

    def __init__(self, column_is: ColumnIs) -> None:
        self._column_is = column_is
        self._known: Dict[Tuple[int, Any], Any] = {}

    def judged(self, node: Dict[str, Any], judge: Callable[..., Any],
               by_itself: Any) -> Tuple[bool, Any]:
        """Whether the column is a stored one, and what *judge* says of the
        expression called so; *by_itself* where there is none."""
        stored, called_so = self._column_is(node)
        if called_so is None:
            return stored, by_itself
        key = (id(called_so), judge)
        if key not in self._known:
            self._known[key] = by_itself       # one that names itself
            self._known[key] = judge(called_so, self)
        return stored, self._known[key]


def _names_variant(type_node: Any) -> bool:
    if isinstance(type_node, list):
        return any(_names_variant(item) for item in type_node)
    if not isinstance(type_node, dict):
        return False
    if (type_node.get("id") == "VARIANT"
            or str(type_node.get("name") or "").casefold() == "variant"):
        return True
    return any(_names_variant(value) for value in type_node.values())


def _constant(node: Any) -> Optional[Any]:
    """The value of a constant (0 for NULL); ``None`` when *node* is none."""
    if not isinstance(node, dict) or node.get("class") != "CONSTANT":
        return None
    held = node.get("value") or {}
    return 0 if held.get("is_null") else held.get("value")


def _parts(node: Dict[str, Any]) -> Optional[Iterator[Any]]:
    """The expressions the value of *node* is one of, or is made of; ``None``
    for an expression that is not of that kind."""
    kind = node.get("class")
    if kind == "CAST":
        return iter([node.get("child")])
    if kind == "CASE":
        given = [check.get("then_expr") for check in node.get("case_checks") or []]
        return iter(given + [node.get("else_expr")])
    if kind == "OPERATOR" and node.get("type") in (
            "OPERATOR_COALESCE", "OPERATOR_TRY", "ARRAY_EXTRACT", "STRUCT_EXTRACT"):
        return iter(node.get("children") or [])
    return None


# -- lead and lag -----------------------------------------------------------

def _holds_a_column(node: Any) -> bool:
    if isinstance(node, list):
        return any(_holds_a_column(item) for item in node)
    if not isinstance(node, dict):
        return False
    return (node.get("class") in ("COLUMN_REF", "SUBQUERY")
            or any(_holds_a_column(value) for value in node.values()))


def _largest(node: Any, columns: _Columns) -> Optional[float]:
    """The largest number DuckDB can make of *node* before the query runs,
    without its sign; ``None`` when that is not known.

    Only a value known by then is the one it crashes on.  A column has none,
    and counts for 0: what matters is what stands beside it, which is all that
    is left of ``if(true, <number>, id)`` or ``nullif(<number>, id)``.
    """
    if not isinstance(node, dict):
        return 0 if node is None else None
    kind = node.get("class")
    if kind == "CONSTANT":
        value = _constant(node)
        if isinstance(value, str):
            try:
                value = float(value)
            except ValueError:
                return 0
        return abs(value) if isinstance(value, (int, float)) and value == value else None
    if kind == "SUBQUERY":
        return 0
    if kind == "COLUMN_REF":
        return columns.judged(node, _largest, 0)[1]
    parts = _parts(node)
    if parts is None:
        parts = iter(node.get("children") or [])
    each = [_largest(part, columns) for part in parts]
    if None in each or kind not in ("FUNCTION", "OPERATOR", "CASE", "CAST"):
        return None
    name = node.get("function_name")
    if name in ("+", "-"):
        return sum(each)
    if name == "*":
        return each[0] * each[1] if len(each) == 2 else None
    if kind == "FUNCTION" and name not in ("/", "//", "%", "abs") and not _holds_a_column(node):
        return None
    return max(each, default=0)


# -- frames -------------------------------------------------

def _frame_holds_its_row(window: Dict[str, Any]) -> bool:
    def at_or_past(side: str, away: str) -> bool:
        kind = str(window.get(side) or "")
        if kind == f"UNBOUNDED_{away}" or kind.startswith("CURRENT_ROW"):
            return True
        distance = _number(window.get(f"{side}_expr"))
        return kind.startswith(f"EXPR_{away}") and distance is not None and distance >= 0

    return at_or_past("start", "PRECEDING") and at_or_past("end", "FOLLOWING")


# -- reservoir_quantile -----------------------------------------------------

def _number(node: Any) -> Optional[Any]:
    """The number *node* writes, a cast of one included.  A DECIMAL counts
    without its point, which keeps its sign."""
    while isinstance(node, dict) and node.get("class") == "CAST":
        node = node.get("child")
    value = _constant(node)
    return value if type(value) in (int, float) and value == value else None


def _quantiles(node: Any) -> bool:
    while isinstance(node, dict) and node.get("class") == "CAST":
        node = node.get("child")
    if isinstance(node, dict) and node.get("function_name") == "list_value":
        each = node.get("children") or []
        return bool(each) and all(_number(item) is not None for item in each)
    return _number(node) is not None


# -- documents --------------------------------------------------------------

def _depth(text: str) -> int:
    level = deepest = 0
    for character in _JSON_TEXT.sub("", text):
        if character in "[{":
            level += 1
            deepest = max(deepest, level)
        elif character in "]}":
            level -= 1
    return deepest


def _not_deeper(node: Any, columns: _Columns) -> bool:
    """Whether *node* nests no deeper than what is stored, or than the query
    writes it."""
    if not isinstance(node, dict):
        return node is None
    kind = node.get("class")
    if kind == "CONSTANT":
        value = _constant(node)
        return not isinstance(value, str) or _depth(value) <= _DEEPEST_CONSTANT
    if kind == "COLUMN_REF":
        return all(columns.judged(node, _not_deeper, True))
    if kind == "LAMBDA":                       # payload -> '$.a'
        return _constant(node.get("expr")) is not None and _not_deeper(node.get("lhs"), columns)
    parts = _parts(node)
    if parts is None:
        if kind != "FUNCTION" or str(node.get("function_name")).casefold() not in _NOT_DEEPER:
            return False
        parts = iter(node.get("children") or [])
    return all(_not_deeper(part, columns) for part in parts)


def _makes_no_variant(node: Any, columns: _Columns) -> bool:
    """Whether *node*, the structure given to ``from_json``, is written out
    and names no type VARIANT.  A field may be called so:
    ``{"variant": "VARCHAR"}``."""
    if not isinstance(node, dict):
        return node is None
    kind = node.get("class")
    if kind == "COLUMN_REF":
        return columns.judged(node, _makes_no_variant, True)[1]
    if kind == "CAST":                       # by way of a BLOB, any text can be made
        return _is_text(node.get("cast_type")) and _makes_no_variant(node.get("child"), columns)
    if kind == "FUNCTION" and str(node.get("function_name")).casefold() in _WRITES_A_STRUCTURE:
        return all(_makes_no_variant(item, columns) for item in node.get("children") or [])
    if kind != "CONSTANT":
        return False
    text = _constant(node)
    if not isinstance(text, str):
        return True
    try:
        # Every pair is kept, a name given twice too.
        given = _types_in(json.loads(text, object_pairs_hook=lambda pairs: [v for _, v in pairs]))
    except ValueError:                       # DuckDB allows a comma too many
        given = [_JSON_ESCAPE.sub(lambda found: chr(int(found.group(1), 16)), text)]
    return not any("variant" in name.casefold() for name in given)


def _is_text(type_node: Any) -> bool:
    if not isinstance(type_node, dict):
        return False
    name = (type_node.get("type_info") or {}).get("name") or type_node.get("id")
    return str(name).casefold() in ("json", "varchar", "text", "string")


def _types_in(structure: Any) -> list:
    if isinstance(structure, list):
        return [name for item in structure for name in _types_in(item)]
    return [structure] if isinstance(structure, str) else []
