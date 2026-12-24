"""A row filter compares text exactly, whatever the connection's collation.

The reader's DuckDB connections compare text without regard to case
(``default_collation='nocase'``).  That is a choice for queries.  The row
filter of a role or of a share is no query: it says who may see which row,
and a role held to ``tenant = 'acme'`` read the rows of ``ACME`` and ``Acme``
as well.

The collation is a setting of the whole database, read when a statement is
bound, so a filter cannot be given another one while other reads are bound on
the same database.  It can be written into the filter, but only on text:
``COLLATE`` on a number or a date is an error, and which column holds text is
known to DuckDB alone.  So a comparison is written as a choice that DuckDB
makes when it binds it::

    CASE WHEN typeof("tenant") IN ('VARCHAR', 'JSON')
         THEN CAST("tenant" AS VARCHAR) COLLATE C = 'acme'
         ELSE "tenant" = 'acme' END

``typeof`` is a constant to DuckDB: the plan holds one of the two, and the
scan is handed ``tenant='acme'`` where it was handed ``lower(tenant)='acme'``.

The filter is changed in DuckDB's own reading of it, DuckDB writes it back,
and what it wrote has to be read as the same filter again.  One that is not is
refused.
"""

from __future__ import annotations

import copy
import json
from functools import lru_cache
from typing import Any, Callable, Dict, List

from supertable.utils.engine_reading import (
    _READ,
    _WRITE,
    EngineReadingError,
    _ask,
    _first_difference,
    _statement_of,
    _values_as_they_are,
    _without_locations,
    _written_as_it_is_read,
)

_COMPARISONS = frozenset({
    "COMPARE_EQUAL", "COMPARE_NOTEQUAL", "COMPARE_LESSTHAN", "COMPARE_GREATERTHAN",
    "COMPARE_LESSTHANOREQUALTO", "COMPARE_GREATERTHANOREQUALTO",
    "COMPARE_DISTINCT_FROM", "COMPARE_NOT_DISTINCT_FROM",
})
_LISTED = ("COMPARE_IN", "COMPARE_NOT_IN")


def _statement(text: str) -> Dict[str, Any]:
    statement = _without_locations(_statement_of(_ask(_READ, f"SELECT {text}")[0], "a row filter"))
    if len((statement.get("node") or {}).get("select_list") or ()) != 1:
        raise EngineReadingError("a row filter has to be one SQL expression")
    return statement


@lru_cache(maxsize=32)
def _pattern(text: str) -> Any:
    return _statement(text)["node"]["select_list"][0]


def _made_of(text: str, **parts: Any) -> Any:
    """The tree of *text* with each name of *parts* replaced by its tree."""
    def fill(node):
        if isinstance(node, list):
            return [fill(item) for item in node]
        if not isinstance(node, dict):
            return node
        if node.get("class") == "COLUMN_REF":
            return copy.deepcopy(parts[node["column_names"][0]])
        return {key: fill(value) for key, value in node.items()}

    return fill(_pattern(text))


def _is_no_text(node: Dict[str, Any]) -> bool:
    """Whether *node* is no text to compare exactly: a constant or a cast of
    another type, a calculation, the name of a type, or a row, whose fields
    DuckDB compares exactly as it is."""
    if node.get("class") == "CONSTANT":
        return node["value"]["type"].get("id") != "VARCHAR"
    if node.get("class") == "FUNCTION":
        return node["function_name"] in ("+", "-", "*", "/", "//", "%", "**", "row", "typeof")
    return node.get("class") == "CAST" and node["cast_type"].get("id") not in (
        "VARCHAR", "UNBOUND", "USER", "ANY")


def _names_a_collation(node: Any) -> bool:
    """Whether the filter gives the text *node* stands for a collation.  One
    inside a condition (``CASE WHEN a COLLATE C = 'x' THEN b END``) is that
    comparison's own, whether the filter wrote it or this module did."""
    if isinstance(node, list):
        return any(_names_a_collation(item) for item in node)
    if not isinstance(node, dict) or node.get("class") in (
            "COMPARISON", "BETWEEN", "CONJUNCTION", "SUBQUERY") or node.get("type") in _LISTED:
        return False
    return node.get("class") == "COLLATE" or any(
        _names_a_collation(value) for key, value in node.items() if key != "when_expr")


def _as_text(node: Dict[str, Any]) -> Dict[str, Any]:
    """*node* so that it can be written beside a text whatever its type is."""
    return node if node.get("class") == "CONSTANT" else _made_of("CAST(x AS VARCHAR)", x=node)


def _with_lists(node: Dict[str, Any]) -> Dict[str, Any]:
    """*node*, an OR, with ``c = 'a' OR c = 'b'`` as ``c IN ('a', 'b')``: a
    role can list thousands of values, and each comparison is a choice."""
    values: Dict[tuple, List[Any]] = {}
    children: List[Any] = []
    for child in node["children"]:
        left, right = child.get("left") or {}, child.get("right") or {}
        if (child.get("type") == "COMPARE_EQUAL" and left.get("class") == "COLUMN_REF"
                and right.get("class") == "CONSTANT" and not _is_no_text(right)):
            column = tuple(left["column_names"])
            if column in values:
                values[column].append(right)
                continue
            values[column] = [left, right]
        children.append(child)
    for position, child in enumerate(children):
        left = child.get("left") or {}
        listed = values.get(tuple(left.get("column_names") or ()), ())
        if child.get("type") == "COMPARE_EQUAL" and len(listed) > 2 and child["right"] is listed[1]:
            children[position] = _made_of("x IN ('')", x=left) | {"children": listed}
    return {**node, "children": children} if len(children) > 1 else children[0]


class _Exact:
    """The walk; ``choices`` counts the comparisons it has rewritten."""

    def __init__(self) -> None:
        self.choices = 0

    def choice(self, node: Dict[str, Any], operands: List[Any], exact: Callable[[List[Any]], Any]) -> Dict[str, Any]:
        """*node*, or where all of *operands* are text, *exact* of them."""
        if any(map(_is_no_text, operands)) or _names_a_collation(operands):
            return node                   # no text; or the filter says how to compare it
        asked = [operand for operand in operands if operand.get("class") != "CONSTANT"] or operands[:1]
        condition, *more = (_made_of("typeof(x) IN ('VARCHAR', 'JSON')", x=operand) for operand in asked)
        if more:                          # one AND of them all, as DuckDB reads one
            condition = {**_made_of("a AND b", a=condition, b=condition), "children": [condition, *more]}
        self.choices += 1
        # The collation of one side is the comparison's.
        first, *others = operands
        return _made_of("CASE WHEN c THEN t ELSE o END", c=condition, o=node, t=exact(
            [_made_of("CAST(x AS VARCHAR) COLLATE C", x=first), *map(_as_text, others)]))

    def __call__(self, node: Any) -> Any:
        if isinstance(node, list):
            return [self(item) for item in node]
        if not isinstance(node, dict):
            return node
        kind = node.get("class")
        if kind == "CONSTANT":
            return _without_locations(_written_as_it_is_read(node)) or node
        if node.get("type") == "CONJUNCTION_OR":
            node = _with_lists(node)
        node = {key: self(value) for key, value in node.items()}
        if kind == "COMPARISON" and node["type"] in _COMPARISONS:
            return self.choice(node, [node["left"], node["right"]],
                               lambda text: {**node, "left": text[0], "right": text[1]})
        if kind == "BETWEEN":
            return self.choice(node, [node["input"], node["lower"], node["upper"]],
                               lambda text: {**node, "input": text[0], "lower": text[1], "upper": text[2]})
        if node.get("type") in _LISTED:
            first, *listed = node["children"]
            texts = [item for item in listed if not _is_no_text(item)]
            if not texts:
                return node
            return self.choice(node, [first, *texts], lambda text: {
                **node, "children": [text[0], *map(_as_text, listed)]})
        if kind == "FUNCTION" and node["function_name"].lower() == "nullif" and len(node["children"]) == 2:
            first, second = node["children"]
            return _made_of("CASE WHEN same THEN NULL ELSE a END", a=first,
                            same=self(_made_of("a = b", a=first, b=second)))
        if kind == "SUBQUERY":
            return self.among_values(node)
        return node

    def among_values(self, node: Dict[str, Any]) -> Dict[str, Any]:
        """``x = ANY([...])``, ``x > ALL([...])`` and ``x IN (VALUES ...)``:
        a subquery to DuckDB, and the only one a filter may hold."""
        query = node["subquery"]["node"]
        rows = query["from_table"].get("values")
        selected = query["select_list"][0]
        as_text = copy.deepcopy(query)
        if rows is not None:
            listed = [item for row in rows for item in row]
            held = None
            as_text["from_table"]["values"] = [list(map(_as_text, row)) for row in rows]
        elif selected.get("class") == "FUNCTION" and selected["function_name"].lower() == "unnest":
            held = selected["children"][0]
            listed = held["children"] if held.get("function_name") == "list_value" else [held]
            as_text["select_list"] = [_made_of("CAST(x AS VARCHAR)", x=selected)]
        else:
            raise EngineReadingError("a row filter cannot read a subquery")
        if all(map(_is_no_text, listed)):
            return node
        operands = [node["child"]] if held is None else [node["child"], _made_of("x[1]", x=held)]
        return self.choice(node, operands, lambda text: {
            **node, "child": text[0], "subquery": {**node["subquery"], "node": as_text}})


@lru_cache(maxsize=512)
def compared_exactly(condition: str) -> str:
    """*condition*, a row filter, with every comparison of text in it exact.

    A comparison that names a collation keeps it, and ILIKE compares as it
    always does.  A filter that compares no text comes back as it is.  Raises
    ``EngineReadingError`` for one DuckDB does not read as a single expression
    or does not write back as itself.
    """
    statement = _statement(f"({condition})")
    exact = _Exact()
    statement["node"]["select_list"] = [exact(statement["node"]["select_list"][0])]
    if not exact.choices:
        return condition
    written, read_back = _ask(_WRITE, json.dumps({"error": False, "statements": [statement]}))
    again = _without_locations(_statement_of(read_back, "its own writing of a row filter"))
    if not written.startswith("SELECT ") or _first_difference(
            _values_as_they_are(statement), _values_as_they_are(again)):
        raise EngineReadingError("DuckDB does not write this row filter back as it reads it")
    return written[len("SELECT "):]
