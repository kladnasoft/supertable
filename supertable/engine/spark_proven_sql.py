# route: supertable.engine.spark_proven_sql
"""The SQL that was proven to answer on Spark as it does on DuckDB.

A query is written for DuckDB, and SQLGlot writes it out for Spark.  That
carries the syntax over, not the meaning: ``CAST(3.7 AS INT)`` is 4 on DuckDB
and 3 on Spark, ``dayofweek`` counts from 0 or from 1, ``date_diff`` counts
boundaries or whole periods, ``LIKE`` takes a backslash for an escape or for
itself, and every one of them ran on Spark and answered.  A list of such
differences is never complete, so this is the list of the opposite: what is
named here was run on both engines, over the values where they could differ,
and gave the same rows or an error (``tests/test_spark_live_proven_sql.py``).
Everything else is answered by DuckDB, or refused where the caller asked for
Spark by name.

What a construct does depends on the types it is given, so the types are
worked out with it: a column's from the files that hold it.

Two things are left to the engines themselves.  Spark runs with
``spark.sql.ansi.enabled``: a sum past 64 bits, a product past its type and a
division by zero are errors there, not a wrapped number or a NULL.  And
DuckDB binds the query over empty tables of the same columns
(:func:`duckdb_result_schema`): that gives the names and types of the result,
and Spark's columns have to fit them.

Text is shown, counted, matched with ``LIKE`` and tested for NULL, but not
compared, joined, grouped or sorted: DuckDB does that without regard to case
(``default_collation``) and Spark has no such comparison.
"""

from __future__ import annotations

import datetime
import re
from typing import Dict, List, NamedTuple, Optional, Tuple

import duckdb
import pyarrow as pa
import sqlglot
from sqlglot import exp

from supertable.config.settings import settings
from supertable.engine.engine_common import (
    duckdb_type_for_polars, planned_readings_of, quote_identifier,
    rewrite_query_with_hashed_tables, row_cap_of,
)
from supertable.utils.engine_reading import name_as_compared
from supertable.utils.sql_compat import table_reading_keys
from supertable.utils.sql_read import limited

HIDDEN_COLUMNS = ("__rowid__", "__timestamp__")


class SparkQueryNotProven(ValueError):
    """The query uses something that was not proven to answer on Spark as it
    does on DuckDB."""

    def __init__(self, what: str):
        self.what = what
        super().__init__(
            f"This query was not sent to Spark: {what} was not proven to answer there as it does on DuckDB. "
            "Use DuckDB for it (engine AUTO does), or set SUPERTABLE_SPARK_PROVEN_SQL_ONLY=false "
            "to accept Spark's own answer."
        )


class Kind(NamedTuple):
    """A type both engines hold alike. ``size`` is an integer's bits, a
    decimal's precision, or 9 for a timestamp of nanoseconds."""
    name: str
    size: int = 0
    scale: int = 0


INT32, INT64 = Kind("int", 32), Kind("int", 64)
DOUBLE, FLOAT, BOOL = Kind("double"), Kind("float"), Kind("bool")
TEXT, BINARY, NULL = Kind("text"), Kind("binary"), Kind("null")
DATE, TIMESTAMP, TIMESTAMP_NS = Kind("date"), Kind("timestamp"), Kind("timestamp", 9)

#: What is known of a column: its Kind, a text saying why it has none, or
#: ``None`` where the type is not known yet, which no check below objects to.
#: Such a query is judged again with the types of the files.
Column = object
#: The columns of a relation in their order, under the names it shows.
Relation = Dict[str, Column]

_DIGITS = {8: 3, 16: 5, 32: 10, 64: 19}
_DUCKDB_INTEGERS = {8: "TINYINT", 16: "SMALLINT", 32: "INTEGER", 64: "BIGINT"}


# ---------------------------------------------------------------- types ---

def kind_of_arrow(arrow_type) -> Column:
    """The Kind of a column as a Parquet footer describes it."""
    t = pa.types
    if t.is_dictionary(arrow_type):
        arrow_type = arrow_type.value_type
    if t.is_signed_integer(arrow_type):
        return Kind("int", arrow_type.bit_width)
    if t.is_decimal128(arrow_type):
        return Kind("decimal", arrow_type.precision, arrow_type.scale)
    if t.is_timestamp(arrow_type):
        if arrow_type.tz is not None:
            return "holds timestamps with a time zone"
        return TIMESTAMP_NS if arrow_type.unit == "ns" else TIMESTAMP
    for matches, kind in (
        (t.is_float64, DOUBLE), (t.is_float32, FLOAT), (t.is_boolean, BOOL), (t.is_date32, DATE),
        (t.is_null, NULL), (t.is_string, TEXT), (t.is_large_string, TEXT), (t.is_string_view, TEXT),
        (t.is_binary, BINARY), (t.is_large_binary, BINARY),
    ):
        if matches(arrow_type):
            return kind
    return f"is stored as {arrow_type}"


def _kind_of_declared(declared: str) -> Column:
    """The Kind of a column as the snapshot's schema declares it."""
    try:
        text = duckdb_type_for_polars(str(declared), strict=True)
    except ValueError:
        return None
    for bits, name in _DUCKDB_INTEGERS.items():
        if text == name:
            return Kind("int", bits)
    decimal = re.fullmatch(r"DECIMAL\((\d+),(\d+)\)", text)
    if decimal:
        return Kind("decimal", int(decimal.group(1)), int(decimal.group(2)))
    return {
        "DOUBLE": DOUBLE, "FLOAT": FLOAT, "BOOLEAN": BOOL, "VARCHAR": TEXT, "BLOB": BINARY, "DATE": DATE,
        '"NULL"': NULL, "TIMESTAMP": TIMESTAMP, "TIMESTAMP_NS": TIMESTAMP_NS,
        "TIMESTAMPTZ": "holds timestamps with a time zone",
    }.get(text, f"is declared as {declared}")


def _duckdb_type(kind: Kind) -> str:
    if kind.name == "int":
        return _DUCKDB_INTEGERS[kind.size]
    if kind.name == "decimal":
        return f"DECIMAL({kind.size},{kind.scale})"
    return {DOUBLE: "DOUBLE", FLOAT: "FLOAT", BOOL: "BOOLEAN", TEXT: "VARCHAR", BINARY: "BLOB", DATE: "DATE",
            TIMESTAMP: "TIMESTAMP", TIMESTAMP_NS: "TIMESTAMP_NS",
            NULL: "INTEGER"}[kind]       # what it reads a column of no values as


def _as_stored_together(kinds: List[Column]) -> Column:
    """The Kind of a column over all files, each of which has one of *kinds*."""
    found = None
    for kind in kinds:
        if not isinstance(kind, Kind):
            return kind
        if found is None or found == NULL or found == kind:
            found = kind
        elif kind != NULL:
            if found.name == kind.name == "int":
                found = Kind("int", max(found.size, kind.size))
            else:
                return "is not stored with one type in every file"
    return found


def relation_of_files(schemas) -> Relation:
    """The columns a reader sees of files with these Arrow *schemas*: every
    name where it first appears, as Spark's view and DuckDB both list them."""
    names: Dict[str, str] = {}
    kinds: Dict[str, List[Column]] = {}
    for schema in {id(schema): schema for schema in schemas}.values():
        for field in schema:
            folded = name_as_compared(field.name)
            names.setdefault(folded, field.name)
            kinds.setdefault(folded, []).append(kind_of_arrow(field.type))
    return {name: _as_stored_together(kinds[folded]) for folded, name in names.items()
            if folded not in HIDDEN_COLUMNS}


def relation_of_declaration(column_types) -> Relation:
    return {str(name): _kind_of_declared(declared) for name, declared in (column_types or {}).items()
            if name_as_compared(str(name)) not in HIDDEN_COLUMNS}


def shown_to_role(relation: Relation, policy) -> Relation:
    """*relation* as a role's view shows it: the columns it may see, in the
    order the role names them."""
    allowed = getattr(policy, "allowed_columns", None)
    if policy is None or list(allowed or ["*"]) == ["*"]:
        return relation
    known = {name_as_compared(name): name for name in relation}
    return {known[folded]: relation[known[folded]]
            for folded in dict.fromkeys(map(name_as_compared, allowed)) if folded in known}


# ------------------------------------------------------------- the judge ---

class _Output(NamedTuple):
    name: Optional[str]     # None: the engine makes one up
    kind: Column


_COMPARISONS = (exp.EQ, exp.NEQ, exp.LT, exp.LTE, exp.GT, exp.GTE, exp.NullSafeEQ, exp.NullSafeNEQ)
_PREDICATES = _COMPARISONS + (exp.And, exp.Or, exp.Not, exp.Is, exp.In, exp.Between, exp.Like)
_ARITHMETIC = (exp.Add, exp.Sub, exp.Mul, exp.Div)
_DATE_PARTS = {"YEAR", "QUARTER", "MONTH", "DAY"}
_TIME_PARTS = {"HOUR", "MINUTE"}
_TRUNC_UNITS = {"YEAR", "QUARTER", "MONTH", "WEEK", "DAY", "HOUR", "MINUTE", "SECOND"}


def _refuse(what: str):
    raise SparkQueryNotProven(what)


def _only(node: exp.Expression, *known: str) -> None:
    """Refuse *node* when it carries anything but the *known* parts."""
    for name, value in node.args.items():
        # Newer SQLGlot writes ``from_`` and ``with_``.
        if name.rstrip("_") not in known and value not in (None, False, [], ""):
            _refuse(f"{node.key.upper()} with {name.strip('_').replace('_', ' ')}")


def _part(node: exp.Expression, name: str):
    return node.args.get(name) or node.args.get(name + "_")


def _text_is_exact() -> bool:
    """Whether DuckDB compares text by its bytes, as Spark does."""
    return getattr(settings, "SUPERTABLE_DUCKDB_TEXT_COLLATION", "nocase") == "binary"


def _is_text(node) -> bool:
    return isinstance(node, exp.Literal) and bool(node.args.get("is_string"))


def _is_moment(text: str, day_only: bool = False) -> bool:
    """Whether both engines read *text* as the same day or moment."""
    pattern = r"\d{4}-\d\d-\d\d" + ("" if day_only else r"( \d\d:\d\d:\d\d(\.\d{1,6})?)?")
    if not re.fullmatch(pattern, text, re.ASCII):
        return False
    day, _, time = text.partition(" ")
    try:
        datetime.date.fromisoformat(day)
        if time:
            datetime.time.fromisoformat(time.partition(".")[0])
    except ValueError:
        return False
    return True


def _is_number(node) -> bool:
    if isinstance(node, exp.Neg):
        node = node.this
    return isinstance(node, exp.Literal) and not node.args.get("is_string")


def _merged(kinds, what: str) -> Column:
    """The one Kind the values of *what* have together."""
    found = None
    for kind in kinds:
        if kind is None:
            return None
        if found is None or found == NULL or found == kind:
            found = kind
        elif kind != NULL:
            if found.name == kind.name == "int":
                found = max(found, kind)
            else:
                _refuse(f"{what} of values of several types")
    return found


def _can_be_told_apart(kind: Column, what: str) -> None:
    """Grouping, DISTINCT and sorting."""
    if kind is None or kind.name in ("int", "decimal", "double", "bool", "date", "timestamp", "null"):
        return
    if kind == TEXT and _text_is_exact():
        return
    _refuse(f"{what} on text (DuckDB does not tell upper from lower case)" if kind == TEXT
            else f"{what} on {kind.name}")


class _Judge:
    def __init__(self, parsed: exp.Expression, relations: Dict[str, Relation], default_schema=None):
        self.relations = relations
        self.keys = {id(table): key for table, key in table_reading_keys(parsed, default_schema)}

    # ---- queries

    def query(self, node, ctes: Dict[str, List[_Output]]) -> List[_Output]:
        if isinstance(node, exp.Subquery):
            _only(node, "this", "alias")
            return self.query(node.this, ctes)
        clause = _part(node, "with")
        if clause is not None:
            _only(clause, "expressions")
            ctes = dict(ctes)
            for cte in clause.expressions:
                _only(cte, "this", "alias")
                _only(cte.args["alias"], "this")
                ctes[name_as_compared(cte.alias)] = self.query(cte.this, ctes)
        if type(node) is exp.Select:
            return self.select(node, ctes)
        if type(node) is exp.Union:
            return self.union(node, ctes)
        _refuse(node.key.upper())

    def union(self, node, ctes) -> List[_Output]:
        _only(node, "this", "expression", "distinct", "with", "order", "limit", "offset")
        left, right = self.query(node.this, ctes), self.query(node.expression, ctes)
        if len(left) != len(right):
            _refuse("UNION of queries of unlike width")
        outputs = [_Output(a.name, _merged((a.kind, b.kind), "UNION")) for a, b in zip(left, right)]
        if node.args.get("distinct"):
            for output in outputs:
                _can_be_told_apart(output.kind, "UNION")
        self.ends(node, _Scope([("", outputs)]), outputs)
        return outputs

    def select(self, node, ctes) -> List[_Output]:
        _only(node, "expressions", "from", "joins", "where", "group", "having", "order", "limit", "offset",
              "distinct", "with")
        scope = _Scope([])
        source = _part(node, "from")
        if source is not None:
            _only(source, "this")
            self.source(source.this, ctes, scope)
        comma = False
        for join in node.args.get("joins") or ():
            self.join(join, ctes, scope)
            side = (join.args.get("side") or "").upper()
            if comma and side in ("RIGHT", "FULL"):
                # Spark joins it to all that stands before it, DuckDB to
                # what stands after the comma.
                _refuse(f"{side} JOIN after a comma in FROM")
            comma = comma or not any(join.args.get(name) for name in ("side", "kind", "on", "using"))
        where = node.args.get("where")
        if where is not None:
            self.condition(where.this, scope)

        outputs: List[_Output] = []
        aliases: Dict[str, Tuple[exp.Expression, Column]] = {}
        for item in node.expressions:
            star = item if isinstance(item, exp.Star) else (
                item.this if isinstance(item, exp.Column) and isinstance(item.this, exp.Star) else None)
            if star is not None:
                _only(star)
                outputs.extend(scope.all_of(item.args.get("table") if star is not item else None))
                continue
            value = item
            if isinstance(item, exp.Alias):
                _only(item, "this", "alias")
                value = item.this
            kind = self.value(value, scope)
            name = item.alias if value is not item else (
                scope.shown_name(item) if isinstance(item, exp.Column) else None)
            outputs.append(_Output(name, kind))
            if value is not item:
                aliases[name_as_compared(name)] = (value, kind)

        scope = scope.with_aliases(aliases)
        group = node.args.get("group")
        if group is not None:
            _only(group, "expressions", "all")
            for item in group.expressions:
                _can_be_told_apart(self.by(item, scope, outputs), "GROUP BY")
            if group.args.get("all"):
                for item, output in zip(node.expressions, outputs):
                    if item.find(exp.AggFunc) is None:
                        _can_be_told_apart(output.kind, "GROUP BY")
                    elif any(column.find_ancestor(exp.AggFunc) is None for column in item.find_all(exp.Column)):
                        _refuse("GROUP BY ALL beside a column within an aggregated value")
                if len(outputs) != len(node.expressions):
                    _refuse("GROUP BY ALL with *")
        having = node.args.get("having")
        if having is not None:
            self.condition(having.this, scope)
        distinct = node.args.get("distinct")
        if distinct is not None:
            _only(distinct)
            for output in outputs:
                _can_be_told_apart(output.kind, "DISTINCT")
        self.ends(node, scope, outputs)
        return outputs

    def ends(self, node, scope, outputs) -> None:
        """ORDER BY, LIMIT and OFFSET."""
        order = node.args.get("order")
        if order is not None:
            _only(order, "expressions")
            for item in order.expressions:
                if type(item) is not exp.Ordered:
                    _refuse("ORDER BY " + item.key.upper())
                _only(item, "this", "desc", "nulls_first")
                _can_be_told_apart(self.by(item.this, scope, outputs), "ORDER BY")
        for name in ("limit", "offset"):
            bound = node.args.get(name)
            if bound is None:
                continue
            if type(bound) not in (exp.Limit, exp.Offset):
                _refuse(bound.key.upper())
            _only(bound, "expression")
            if not (_is_number(bound.expression) and bound.expression.name.isdigit()):
                _refuse(f"{name.upper()} that is not a plain number")

    def by(self, node, scope, outputs) -> Column:
        """What GROUP BY and ORDER BY name: a value, or a position."""
        if isinstance(node, exp.Literal):
            if _is_number(node) and node.name.isdigit() and 1 <= int(node.name) <= len(outputs):
                return outputs[int(node.name) - 1].kind
            _refuse(f"{node.sql()} in GROUP BY or ORDER BY")
        return self.value(node, scope)

    # ---- sources

    def source(self, node, ctes, scope) -> None:
        alias = node.args.get("alias")
        if alias is not None:
            _only(alias, "this")
        if type(node) is exp.Subquery:
            scope.add(node.alias, self.query(node, ctes))
            return
        if type(node) is not exp.Table or not isinstance(node.this, exp.Identifier):
            _refuse(f"{node.key.upper()} in FROM")
        _only(node, "this", "db", "alias")
        key = self.keys.get(id(node))
        if key is None:
            outputs = ctes.get(name_as_compared(node.name))
            if outputs is None:
                _refuse(f"the reference to {node.name}")
        else:
            relation = self.relations.get(key)
            outputs = None if relation is None else [_Output(name, kind) for name, kind in relation.items()]
        scope.add(node.alias or node.name, outputs, stored=key is not None)

    def join(self, node, ctes, scope) -> None:
        _only(node, "this", "side", "kind", "on", "using")
        side, kind = (node.args.get("side") or "").upper(), (node.args.get("kind") or "").upper()
        if side not in ("", "LEFT", "RIGHT", "FULL") or kind not in ("", "INNER", "OUTER", "CROSS"):
            _refuse(f"{side} {kind} JOIN".strip())
        self.source(node.this, ctes, scope)
        if node.args.get("on") is not None:
            self.condition(node.args["on"], scope)
        using = node.args.get("using")
        if using:
            if side not in ("", "LEFT") or len(scope.sources) != 2:
                _refuse("USING in a join of this kind")
            for left, right in scope.merge([column.name for column in using]):
                self.compared(left, right, node, node)

    # ---- values

    def condition(self, node, scope) -> None:
        kind = self.value(node, scope)
        if kind not in (None, BOOL, NULL):
            _refuse(f"{kind.name} as a condition")

    def operand(self, node, scope, arithmetic: bool = True) -> Column:
        """A value beside an operator. The engines do not all bind the
        operators alike, so what could be read two ways has to be in
        parentheses."""
        if isinstance(node, _PREDICATES) or not arithmetic and isinstance(node, _ARITHMETIC + (exp.DPipe,)):
            _refuse(f"{node.key.upper()} without parentheses beside another operator")
        return self.value(node, scope)

    def value(self, node, scope) -> Column:
        kind = self._value(node, scope)
        if isinstance(kind, str):
            _refuse(kind)
        return kind

    def _value(self, node, scope) -> Column:
        of = type(node)
        if of is exp.Column:
            return scope.kind_of(node)
        if of is exp.Paren:
            _only(node, "this")
            return self.value(node.this, scope)
        if of is exp.Literal:
            return self.literal(node)
        if of is exp.Boolean:
            return BOOL
        if of is exp.Null:
            return NULL
        if of in (exp.And, exp.Or):
            for part in node.flatten(unnest=False):
                self.condition(part, scope)
            return BOOL
        if of is exp.Not:
            self.condition(node.this, scope)
            return BOOL
        if of in _COMPARISONS:
            _only(node, "this", "expression")
            self.compared(self.operand(node.this, scope), self.operand(node.expression, scope),
                          node.this, node.expression, equality=of not in (exp.LT, exp.LTE, exp.GT, exp.GTE))
            return BOOL
        if of is exp.Between:
            _only(node, "this", "low", "high")
            kind = self.operand(node.this, scope)
            bounds = [self.operand(node.args[name], scope) for name in ("low", "high")]
            for name, bound in zip(("low", "high"), bounds):
                self.compared(kind, bound, node.this, node.args[name], equality=False)
            names = {bound.name for bound in bounds if bound is not None}
            if kind not in (None, DOUBLE) and "double" in names and names & {"int", "decimal"}:
                # DuckDB reads all three as DOUBLE then, Spark each pair by itself.
                _refuse(f"BETWEEN on {kind.name} with one bound that is a double")
            return BOOL
        if of is exp.In:
            _only(node, "this", "expressions")
            kind = self.operand(node.this, scope)
            if not node.expressions:
                _refuse("IN without a list")
            for item in node.expressions:
                if not (isinstance(item, (exp.Literal, exp.Null, exp.Cast)) or _is_number(item)):
                    _refuse("IN with something other than constants")
                self.compared(kind, self.value(item, scope), node.this, item)
            return BOOL
        if of is exp.Is:
            _only(node, "this", "expression")
            if not isinstance(node.expression, exp.Null):
                _refuse(f"IS {node.expression.sql()}")
            self.operand(node.this, scope, arithmetic=False)
            return BOOL
        if of is exp.Like:
            _only(node, "this", "expression")
            if self.operand(node.this, scope, arithmetic=False) not in (None, TEXT):
                _refuse("LIKE on something other than text")
            if not _is_text(node.expression) or "\\" in node.expression.name:
                _refuse("LIKE with a pattern that is not a plain text without a backslash")
            return BOOL
        if of in _ARITHMETIC:
            return self.arithmetic(node, scope)
        if of is exp.Neg:
            kind = self.operand(node.this, scope)
            if kind is None or kind.name == "double" or kind in (INT32, INT64) or _is_number(node):
                return kind
            _refuse(f"minus on {kind.name}")
        if of is exp.DPipe:
            _only(node, "this", "expression", "safe")
            for part in (node.this, node.expression):
                if self.operand(part, scope, arithmetic=isinstance(part, exp.DPipe)) not in (None, TEXT):
                    _refuse("|| on something other than text")
            return TEXT
        if of is exp.Case:
            return self.case(node, scope)
        if of is exp.Coalesce:
            _only(node, "this", "expressions")
            return _merged([self.value(part, scope) for part in (node.this, *node.expressions)], "COALESCE")
        if of is exp.Nullif:
            _only(node, "this", "expression")
            kind = self.value(node.this, scope)
            self.compared(kind, self.value(node.expression, scope), node.this, node.expression)
            return kind
        if of is exp.Cast:
            return self.cast(node, scope)
        if of is exp.TimestampTrunc:
            _only(node, "this", "unit")
            if node.args["unit"].name.upper() not in _TRUNC_UNITS:
                _refuse(f"date_trunc to {node.args['unit'].name}")
            kind = self.value(node.this, scope)
            if kind is not None and kind.name != "timestamp":
                _refuse(f"date_trunc of {kind.name}")
            return kind
        part = self.date_part(node)
        if part is not None:
            kind = self.value(part[1], scope)
            if kind not in (None, DATE, TIMESTAMP, TIMESTAMP_NS) or kind == DATE and part[0] in _TIME_PARTS:
                _refuse(f"{part[0].lower()} of {kind.name}")
            return INT64
        if of in (exp.Count, exp.Sum, exp.Min, exp.Max, exp.Filter):
            return self.aggregate(node, scope)
        name = node.name if of is exp.Anonymous else node.key
        _refuse(f"{name.upper()}{'()' if isinstance(node, exp.Func) else ''}")

    @staticmethod
    def literal(node) -> Column:
        text = node.name
        if _is_text(node):
            if not text.isprintable() or "\\" in text:
                _refuse("a text constant with a backslash or a control character")
            return TEXT
        if re.fullmatch(r"\d{1,19}", text, re.ASCII):
            if int(text) < 2 ** 63:
                return INT32 if int(text) < 2 ** 31 else INT64
        elif re.fullmatch(r"[1-9]?\d*\.\d+", text, re.ASCII) and len(text) <= 38:
            whole, _, places = text.partition(".")
            return Kind("decimal", len(whole) + len(places), len(places))
        _refuse(f"the number {text[:40]}")

    def compared(self, a: Column, b: Column, a_node, b_node, equality: bool = True) -> None:
        """Whether both engines compare a value of kind *a* with one of *b* alike."""
        if a is None or b is None or NULL in (a, b):
            return
        kinds = {a.name, b.name}
        if kinds == {"text"}:
            # A constant without letters is the same text in either case.
            if _text_is_exact() or equality and any(
                    _is_text(node) and node.name.isascii() and not re.search("[A-Za-z]", node.name)
                    for node in (a_node, b_node)):
                return
            _refuse("a comparison of text (DuckDB does not tell upper from lower case)")
        if kinds <= {"int", "decimal"}:
            whole = [_DIGITS[kind.size] if kind.name == "int" else kind.size - kind.scale for kind in (a, b)]
            if max(whole) + max(a.scale, b.scale) <= 38:
                return
            _refuse("a comparison of numbers that need more than 38 digits together")
        if kinds in ({"bool"}, {"double"}, {"double", "int"}):
            return
        if kinds <= {"date", "timestamp"}:
            # DuckDB fails on a day that TIMESTAMP_NS cannot hold.
            if a == b or TIMESTAMP_NS not in (a, b) or any(isinstance(node, exp.Cast) for node in (a_node, b_node)):
                return
            _refuse("a comparison of nanoseconds with a coarser time")
        if kinds == {"double", "decimal"}:
            # A constant of so few digits is the same DOUBLE on both.
            if any(_is_number(node) and kind.size <= 15 for node, kind in ((a_node, a), (b_node, b))):
                return
        for node, other in ((a_node, b), (b_node, a)):
            if _is_text(node) and (other == DATE and _is_moment(node.name, day_only=True)
                                   or other.name == "timestamp" and _is_moment(node.name)):
                return
        _refuse(f"a comparison of {a.name} with {b.name}")

    def arithmetic(self, node, scope) -> Column:
        _only(node, "this", "expression", "safe", "typed")
        sides = [(part, self.operand(part, scope)) for part in (node.this, node.expression)]
        if any(kind is None for _, kind in sides):
            return None
        names = {kind.name for _, kind in sides}
        if type(node) is exp.Div and (node.args.get("typed") or not names <= {"int", "double"}):
            if "double" not in names:
                _refuse(f"division of {' and '.join(sorted(names))}")
        if "double" in names:
            for part, kind in sides:
                if kind.name not in ("double", "int") and not (
                        kind.name == "decimal" and _is_number(part) and kind.size <= 15):
                    _refuse(f"arithmetic on double and {kind.name}")
            return DOUBLE
        # Narrower whole numbers overflow at another point on each engine.
        if any(kind not in (INT32, INT64) for _, kind in sides):
            _refuse(f"arithmetic on {' and '.join(sorted(names))} of this size")
        return DOUBLE if type(node) is exp.Div else max(kind for _, kind in sides)

    def case(self, node, scope) -> Column:
        _only(node, "this", "ifs", "default")
        operand = node.args.get("this")
        kind = self.value(operand, scope) if operand is not None else None
        values = []
        for branch in node.args["ifs"]:
            _only(branch, "this", "true")
            if operand is None:
                self.condition(branch.this, scope)
            else:
                self.compared(kind, self.value(branch.this, scope), operand, branch.this)
            values.append(self.value(branch.args["true"], scope))
        if node.args.get("default") is not None:
            values.append(self.value(node.args["default"], scope))
        return _merged(values, "CASE")

    def cast(self, node, scope) -> Column:
        _only(node, "this", "to")
        _only(node.args["to"], "this", "nested")
        types = exp.DataType.Type
        to = {types.INT: INT32, types.BIGINT: INT64, types.DOUBLE: DOUBLE, types.VARCHAR: TEXT, types.TEXT: TEXT,
              types.DATE: DATE, types.TIMESTAMP: TIMESTAMP, types.TIMESTAMPNTZ: TIMESTAMP}.get(node.args["to"].this)
        kind = self.value(node.this, scope)
        what = f"CAST AS {node.args['to'].sql(dialect='duckdb')}"
        if to is None:
            _refuse(what)
        if kind in (None, NULL):
            return to
        if _is_text(node.this) and to in (DATE, TIMESTAMP):
            if _is_moment(node.this.name, day_only=to == DATE):
                return to
            _refuse(f"{what} of {node.this.sql()}")
        if (kind == to or kind.name == "int" and (to in (DOUBLE, TEXT) or to.name == "int" and kind.size <= to.size)
                or kind == FLOAT and to == DOUBLE or kind.name in ("date", "timestamp") and to in (DATE, TIMESTAMP)):
            return kind if kind == TIMESTAMP_NS and to == TIMESTAMP else to
        _refuse(f"{what} of {kind.name}")

    @staticmethod
    def date_part(node) -> Optional[Tuple[str, exp.Expression]]:
        if type(node) in (exp.Year, exp.Quarter, exp.Month, exp.Day):
            _only(node, "this")
            return node.key.upper(), node.this
        if type(node) is exp.Extract and node.this.name.upper() in _DATE_PARTS | _TIME_PARTS:
            _only(node, "this", "expression")
            return node.this.name.upper(), node.expression
        name = (node.name if isinstance(node, exp.Anonymous) else node.key).upper()
        if name in _TIME_PARTS and isinstance(node, exp.Func):
            inside = node.expressions if isinstance(node, exp.Anonymous) else [node.this]
            if len(inside) == 1:
                return name, inside[0]
        return None

    def aggregate(self, node, scope) -> Column:
        if type(node) is exp.Filter:
            _only(node, "this", "expression")
            self.condition(node.expression.this, scope)
            if type(node.this) not in (exp.Count, exp.Sum, exp.Min, exp.Max):
                _refuse("FILTER")
            return self.aggregate(node.this, scope)
        _only(node, "this", "big_int")
        inner = node.this
        if type(node) is exp.Count:
            if isinstance(inner, exp.Star):
                _only(inner)
                return INT64
            if isinstance(inner, exp.Distinct):
                _only(inner, "expressions")
                if len(inner.expressions) != 1:
                    _refuse("COUNT(DISTINCT) of several values")
                _can_be_told_apart(self.value(inner.expressions[0], scope), "COUNT(DISTINCT)")
                return INT64
            self.value(inner, scope)
            return INT64
        kind = self.value(inner, scope)
        if type(node) is exp.Sum:
            if kind is None:
                return None
            if kind.name == "int":
                return INT64
            if kind.name == "decimal":
                return Kind("decimal", 38, kind.scale)
            _refuse(f"SUM of {kind.name} (it depends on the order of the rows)" if kind.name in ("double", "float")
                    else f"SUM of {kind.name}")
        _can_be_told_apart(kind, node.key.upper())
        return kind


class _Scope:
    """The names a SELECT sees: its sources, then its own aliases."""

    def __init__(self, sources, merged=(), aliases=None):
        self.sources: List[Tuple[str, Optional[List[_Output]]]] = sources
        self.merged = tuple(merged)
        self.aliases = aliases or {}

    def with_aliases(self, aliases) -> "_Scope":
        return _Scope(self.sources, self.merged, aliases)

    def add(self, name: str, outputs, stored: bool = False) -> None:
        folded = name_as_compared(name)
        if any(folded == known for known, _ in self.sources):
            _refuse(f"two sources called {name!r}")
        if not stored and outputs is not None:
            named = [name_as_compared(output.name) for output in outputs if output.name is not None]
            if len(named) != len(set(named)):
                _refuse(f"a subquery with two columns of one name ({name!r})")
        self.sources.append((folded, outputs))

    def merge(self, names):
        """The columns of a USING: ``(kind, kind)`` for each."""
        (_, left), (_, right) = self.sources
        self.merged = tuple(name_as_compared(name) for name in names)
        if left is None or right is None:
            return
        # Spark's * shows these columns first.
        first = [name_as_compared(output.name or "") for output in left[:len(names)]]
        if first != list(self.merged):
            self.star_moves = True
        for name in self.merged:
            sides = [[o for o in side if o.name is not None and name_as_compared(o.name) == name]
                     for side in (left, right)]
            if any(len(side) != 1 for side in sides):
                _refuse(f"USING ({name})")
            kinds = [side[0].kind for side in sides]
            for kind in kinds:
                if isinstance(kind, str):
                    _refuse(f"column {name!r} (it {kind})")
            yield kinds[0], kinds[1]

    star_moves = False

    def all_of(self, table) -> List[_Output]:
        found: List[_Output] = []
        for position, (name, outputs) in enumerate(self.sources):
            if table is not None and name != name_as_compared(table.name):
                continue
            if outputs is None:
                return [_Output(None, None)]
            for output in outputs:
                if table is None and position and output.name is not None \
                        and name_as_compared(output.name) in self.merged:
                    continue
                if isinstance(output.kind, str):
                    _refuse(f"column {output.name!r} (it {output.kind})")
                found.append(output)
        if table is None and self.star_moves:
            _refuse("* over a USING whose columns are not the first ones")
        if not found:
            _refuse("* without a source")
        return found

    def _find(self, column) -> List[Optional[_Output]]:
        _only(column, "this", "table")
        if not isinstance(column.this, exp.Identifier):
            _refuse(column.sql())
        wanted, table = name_as_compared(column.name), column.args.get("table")
        found: List[Optional[_Output]] = []
        for position, (name, outputs) in enumerate(self.sources):
            if table is not None and name != name_as_compared(table.name):
                continue
            if table is None and position and wanted in self.merged:
                continue
            if outputs is None:
                return [None]
            found += [o for o in outputs if o.name is not None and name_as_compared(o.name) == wanted]
        return found

    def shown_name(self, column) -> Optional[str]:
        found = self._find(column)
        return found[0].name if len(found) == 1 and found[0] is not None else None

    def kind_of(self, column) -> Column:
        found = self._find(column)
        if found == [None]:
            return None
        if len(found) > 1:
            _refuse(f"the name {column.name!r} (several tables have it)")
        alias = self.aliases.get(name_as_compared(column.name)) if column.args.get("table") is None else None
        if alias is not None:
            # An alias and a column of one name: which one is meant depends on
            # the clause and the engine, unless they are the same.
            value, kind = alias
            if not found:
                return kind
            if not (isinstance(value, exp.Column) and self._find(value) == found):
                _refuse(f"the name {column.name!r} (it is a column and an alias)")
        if not found:
            _refuse(f"the name {column.name!r} (it is no column of the tables)")
        kind = found[0].kind
        if isinstance(kind, str):
            _refuse(f"column {column.name!r} (it {kind})")
        return kind


def proven_columns(parser, relations: Dict[str, Relation]) -> List[Tuple[Optional[str], Column]]:
    """The result's columns, ``(name, kind)``; raises ``SparkQueryNotProven``.

    *relations* holds the columns of each table the query reads, under the
    key of that reading (``TableDefinition.alias``)."""
    parsed = parser._parsed
    try:
        return [tuple(output) for output in
                _Judge(parsed, relations, getattr(parser, "default_super_name", None)).query(parsed, {})]
    except RecursionError:
        raise SparkQueryNotProven("a query nested this deep") from None


def name_casts(sql: str) -> str:
    """*sql*, DuckDB's, with a name of its own for every cast column that a
    SELECT list shows without one.

    Spark calls ``CAST(id AS VARCHAR)`` ``id``, and ``ORDER BY id`` then
    sorts by the text. The result takes its names from DuckDB
    (:func:`result_schema`)."""
    parsed = sqlglot.parse_one(sql, read=limited("duckdb"))
    named = 0
    for select in list(parsed.find_all(exp.Select)):
        for item in select.expressions:
            value = item.unnest()
            if isinstance(value, exp.Cast) and isinstance(value.this.unnest(), exp.Column):
                name = f"__cast_{named}__"
                named += 1
                order = select.args.get("order")
                for sorted_by in list(order.find_all(exp.Cast)) if order is not None else ():
                    if sorted_by == value:
                        sorted_by.replace(exp.column(name, quoted=True))
                item.replace(exp.alias_(item.copy(), name, quoted=True))
    return parsed.sql(dialect=limited("duckdb"), comments=False) if named else sql


def not_proven(reflection, parser) -> Optional[SparkQueryNotProven]:
    """Why Spark may not be sent this query, by the declared types; ``None``
    where nothing speaks against it so far."""
    if not isinstance(getattr(parser, "_parsed", None), exp.Expression):
        return None
    snapshots = {(s.super_name, s.simple_name): s for s in getattr(reflection, "supers", None) or ()}
    # Only what the role sees: the reason names a column and its type.
    views = getattr(reflection, "rbac_views", None) or {}
    relations = {}
    for table in parser.get_table_tuples():
        snapshot = snapshots.get((table.super_name, table.simple_name))
        declared = getattr(snapshot, "column_types", None)
        if declared:
            relations[table.alias] = _with_unknown(shown_to_role(
                relation_of_declaration(declared), views.get(table.alias)), table)
    try:
        proven_columns(parser, relations)
    except SparkQueryNotProven as reason:
        return reason
    return None


def _with_unknown(relation: Relation, table) -> Relation:
    """An older snapshot's schema need not list every column its files hold."""
    known = {name_as_compared(name) for name in relation}
    for name in getattr(table, "columns", None) or ():
        if name_as_compared(name) not in known and name_as_compared(name) not in HIDDEN_COLUMNS:
            relation[name] = None
    return relation


# ------------------------------------------------ DuckDB's names and types ---

def duckdb_result_schema(parser, relations: Dict[str, Relation]) -> pa.Schema:
    """The Arrow schema DuckDB gives this query's result.

    DuckDB runs its own reading of the query over empty tables of the same
    columns. No file is opened."""
    names = {key: f"spark_schema_{position}" for position, key in enumerate(relations)}
    con = duckdb.connect(":memory:", config={"threads": 1})
    try:
        for key, relation in relations.items():
            columns = ", ".join(f"{quote_identifier(name)} {_duckdb_type(kind)}"
                                for name, kind in relation.items() if isinstance(kind, Kind))
            con.execute(f"CREATE TABLE {names[key]} ({columns})")
        written = rewrite_query_with_hashed_tables(
            parser.original_query, names, readings=planned_readings_of(parser), row_cap=row_cap_of(parser))
        return con.execute(written).to_arrow_table().schema
    except (duckdb.Error, ValueError) as error:
        raise SparkQueryNotProven(f"DuckDB does not accept it: {error}") from error
    finally:
        con.close()


def _holds(target: pa.DataType, source: pa.DataType) -> bool:
    """Whether every value of *source* is the same value as *target*."""
    t = pa.types
    if target == source or t.is_null(source):
        return True
    if t.is_signed_integer(source):
        return (t.is_signed_integer(target) and target.bit_width >= source.bit_width
                or t.is_decimal(target) and target.precision == 38 and target.scale == 0)
    if t.is_decimal(source):
        return t.is_decimal(target) and target.scale == source.scale and target.precision >= source.precision
    return t.is_timestamp(source) and t.is_timestamp(target) and source.tz is None and target.tz is None


def result_schema(spark: Optional[pa.Schema], expected: pa.Schema, columns) -> pa.Schema:
    """The schema of the result: DuckDB's names and types (*expected*), once
    Spark's columns are found to be the same ones."""
    if spark is None:
        _refuse("a result Spark does not describe")
    if not len(spark) == len(expected) == len(columns):
        _refuse("a result with another number of columns")
    fields = []
    for theirs, ours, (name, _kind) in zip(spark, expected, columns):
        if name is not None and name_as_compared(theirs.name) != name_as_compared(ours.name):
            _refuse(f"a result with column {theirs.name!r} in the place of {ours.name!r}")
        if not _holds(ours.type, theirs.type):
            _refuse(f"result column {ours.name!r} ({theirs.type} there and {ours.type} on DuckDB)")
        # DuckDB's sum of whole numbers has 128 bits, and is returned as 64
        # where they do. Spark stops at 64.
        fits = pa.types.is_decimal(ours.type) and pa.types.is_integer(theirs.type)
        fields.append(pa.field(ours.name, pa.int64() if fits else ours.type))
    return pa.schema(fields)
