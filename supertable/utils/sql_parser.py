# route: supertable.utils.sql_parser
import decimal
import math
import threading
from datetime import date, datetime
from typing import Dict, List, Optional, Set, Tuple

import sqlglot
from sqlglot import exp
from sqlglot.errors import ParseError
from sqlglot.optimizer.scope import traverse_scope
from supertable.config.settings import settings
from supertable.data_classes import PredInterval, TableDefinition
from supertable.utils import engine_reading as _engine_reading
from supertable.utils.hidden_names import hidden_name_asked
from supertable.utils.sql_compat import normalize_and_parse, table_reading_keys, written_table
from supertable.utils.sql_read import limited


# ---------------------------------------------------------------------------
# Predicate → interval extraction helpers (read-path file pruning)
# ---------------------------------------------------------------------------

#: Raised when a query reads no stored table — a literal ``SELECT 42``, a
#: literal UNION, or a CTE built only from literals.
#:
#: This is a deliberate capability boundary, not a missing feature. The read
#: path exists to read *this library's* tables: every protection a row or
#: column has lives in a view the reader builds over a snapshot, so a query
#: with no snapshot is outside all of it. Admission control
#: (``system_query.assert_read_only``) enforces that positively by requiring
#: every FROM/JOIN source to be a named table — but a table-free SELECT has no
#: FROM at all, so that rule passes vacuously, and DuckDB's *scalar* file
#: readers (``read_text``, ``read_blob``, …) are reachable from a bare
#: projection. This error is what currently stops them.
#:
#: So supporting table-free SELECTs is not a matter of deleting this check: it
#: needs a positive guard over projection functions first. Until then the
#: capability is refused explicitly, with a message that says so rather than
#: sounding like the query was malformed.
TABLE_FREE_QUERY_ERROR = (
    "this query reads no table; SuperTable executes reads against its own "
    "tables only, so table-free SELECTs (literal projections, literal UNIONs, "
    "and CTEs built only from literals) are not supported"
)


#: What ``SQLParser.get_predicate_constraints`` gave for a query's text, its
#: default SuperTable and dialect: the newest ``_CONSTRAINTS_KEPT`` of them,
#: for texts no longer than ``_CONSTRAINTS_CHARS``.
_CONSTRAINTS: Dict[Tuple[str, str, str], Dict] = {}
_CONSTRAINTS_LOCK = threading.Lock()
_CONSTRAINTS_KEPT = 512
_CONSTRAINTS_CHARS = 20_000


_COMPARISON_OPS: Dict[type, str] = {
    exp.EQ: "eq",
    exp.GT: "gt",
    exp.GTE: "gte",
    exp.LT: "lt",
    exp.LTE: "lte",
}

# When the column sits on the RHS (``5 < t.x``) the operator flips.
_FLIP_OP: Dict[str, str] = {
    "eq": "eq", "gt": "lt", "gte": "lte", "lt": "gt", "lte": "gte",
}


def _unwrap_paren(node: exp.Expression) -> exp.Expression:
    while isinstance(node, exp.Paren):
        node = node.this
    return node


def _is_row_bound_syntax(node: exp.Expression) -> bool:
    """True when *node* sits inside a LIMIT/OFFSET clause rather than the query body.

    ``LIMIT ALL`` is DuckDB/Postgres for "no limit", but SQLGlot has no node for
    it and parses the bare word as ``Limit(expression=Column(ALL))``. The
    unrestricted ``find_all(exp.Column)`` sweep below then collected ``ALL`` as a
    required data column and the estimator refused the query with
    ``Missing required column(s): warehouse.orders: ALL``.

    Anything under a row bound is control syntax — a count, an offset, or this
    keyword — never a reference to stored data, so none of it belongs in the
    column set. Note ``GROUP BY ALL`` / ``ORDER BY ALL`` are unaffected: SQLGlot
    models those properly and never emits a Column for them.
    """
    parent = node.parent
    while parent is not None:
        if isinstance(parent, (exp.Limit, exp.Offset)):
            return True
        if isinstance(parent, exp.Select):
            # Reached the enclosing SELECT without crossing a row bound.
            return False
        parent = parent.parent
    return False


def _rows_depend_on_other_rows(select: exp.Expression) -> bool:
    """Whether a table of *select* gives rows that depend on its other rows:
    an ASOF or a positional join, or a sample (see where it is asked)."""
    try:
        if select.args.get("sample") is not None:
            return True
        for join in select.args.get("joins") or []:
            if str(join.args.get("method") or "").upper() in ("ASOF", "POSITIONAL"):
                return True
        return any(True for _ in select.find_all(exp.TableSample))
    except Exception:
        return True          # not told: no condition is taken from this SELECT


def _renames_columns(table: exp.Table) -> bool:
    """Whether *table* is given other column names by its alias, as in
    ``FROM t AS u(j, k)``: a condition on ``k`` is then not one on the
    table's own ``k``."""
    alias = table.args.get("alias")
    return bool(alias is not None and alias.args.get("columns"))


def _split_and(node: exp.Expression) -> List[exp.Expression]:
    """Flatten a top-level conjunction into its AND-connected leaves.

    Only ``AND`` is split; an ``OR`` (or anything else) is returned whole so the
    caller treats it as a single, un-extractable predicate (→ no constraint).
    """
    node = _unwrap_paren(node)
    if isinstance(node, exp.And):
        return _split_and(node.left) + _split_and(node.right)
    return [node]


def _parse_datetime_literal(s: str) -> Optional[datetime]:
    """Parse an ISO-ish date/datetime string into a tz-naive microsecond
    ``datetime``; ``None`` when it doesn't look like a date."""
    txt = s.strip().replace("T", " ")
    for fmt in ("%Y-%m-%d %H:%M:%S.%f", "%Y-%m-%d %H:%M:%S", "%Y-%m-%d"):
        try:
            return datetime.strptime(txt, fmt)
        except ValueError:
            continue
    return None


# What a numeric literal is to the engine decides how a column is compared
# with it, and a file may be ruled out only by the comparison the engine makes:
#
#   1, 3000000000        a whole number    compared exactly
#   1.5, 0.1             a DECIMAL         compared exactly with a column of
#                                          whole numbers; turned into the
#                                          column's own type for a FLOAT or
#                                          DOUBLE column
#   1e3, 9007199254740992e0   a DOUBLE     the column is turned into a DOUBLE
#
# The last is where two whole numbers that differ can compare equal: past 2^53
# a DOUBLE holds every second whole number, then every fourth, and so on.  A
# BIGINT column holding 9007199254740993 answers ``k = 9007199254740992e0``
# with true.  So the kind of the literal is kept with its value, as the type
# of the Python value: ``int``, ``decimal.Decimal`` or ``float``.  The
# comparison with a file's bounds is in ``processing._pred_overlaps_stored``.

#: Digits past which a literal written with a point is not taken for a
#: DECIMAL.  The engine reads one of more than 38 digits as a DOUBLE; this
#: stays short of that, where the kind is not in doubt.
_MAX_DECIMAL_LITERAL_DIGITS = 34

#: Cast targets that leave a whole number as it is (or fail, or give NULL:
#: then no row matches, and nothing is lost by keeping files).  Not the
#: 128-bit types: the engine compares a column with two HUGEINT ends of a
#: BETWEEN as DOUBLE, and does not turn a HUGEINT into the nearest DOUBLE.
_WHOLE_NUMBER_TYPES = frozenset({
    "TINYINT", "SMALLINT", "MEDIUMINT", "INT", "BIGINT",
    "UTINYINT", "USMALLINT", "UMEDIUMINT", "UINT", "UBIGINT",
})

#: A whole number written with more digits than this is not taken for one:
#: from 2^127 the engine reads it as an unsigned 128-bit number or, negated or
#: larger still, as a DOUBLE, which changes how a whole list is compared.
_WHOLE_NUMBER_LIMIT = 2 ** 127

#: The digits and decimals up to which a DECIMAL becomes the nearest DOUBLE
#: however it is converted: the digits fit a DOUBLE exactly, and so does the
#: power of ten they are divided by.  Past them the engine's conversion lands
#: on a neighbouring DOUBLE often enough.
_EXACT_DECIMAL_DIGITS = 15
#: Cast targets that leave a text as it is.
_TEXT_TYPES = frozenset({"TEXT", "VARCHAR", "CHAR", "NCHAR", "NVARCHAR"})
#: Cast targets a date-shaped text becomes a point in time by, and the part of
#: a second each of them keeps (in microseconds).  A text with a finer part
#: is rounded by the cast, which is not reproduced here: no bound then.
_TIMESTAMP_TYPES = {
    "TIMESTAMP": 1, "TIMESTAMPNTZ": 1, "TIMESTAMPTZ": 1, "TIMESTAMPLTZ": 1, "DATETIME": 1,
    "TIMESTAMP_NS": 1, "TIMESTAMP_MS": 1_000, "TIMESTAMP_S": 1_000_000,
}


def _numeric_literal(text: str) -> Optional[Tuple[str, object]]:
    """A number as it is written, as the value the engine reads it as."""
    text = text.strip()
    try:
        if "e" in text or "E" in text:
            value = float(text)
            return ("numeric", value) if math.isfinite(value) else None
        if "." in text:
            if sum(c.isdigit() for c in text) > _MAX_DECIMAL_LITERAL_DIGITS:
                return None
            return "numeric", decimal.Decimal(text)
        value = int(text)
        return ("numeric", value) if value < _WHOLE_NUMBER_LIMIT else None
    except (TypeError, ValueError, ArithmeticError):
        return None


def _exact_double(value: object) -> Optional[float]:
    """*value* as the DOUBLE the engine makes of it, when that is beyond doubt.

    A DOUBLE is itself.  A whole number of a BIGINT's size becomes the nearest
    DOUBLE, here as there.  A DECIMAL is taken only when a DOUBLE holds it
    exactly and it is short enough to be converted without rounding on the
    way (``_EXACT_DECIMAL_DIGITS``).
    """
    if isinstance(value, bool):
        return float(value)
    if isinstance(value, float):
        return value
    try:
        if isinstance(value, int):
            return float(value) if -2 ** 63 <= value < 2 ** 63 else None
        if isinstance(value, decimal.Decimal):
            _sign, digits, exponent = value.as_tuple()
            if (not isinstance(exponent, int) or len(digits) > _EXACT_DECIMAL_DIGITS
                    or not -_EXACT_DECIMAL_DIGITS <= exponent <= 0):
                return None
            as_double = float(value)
            return as_double if decimal.Decimal(as_double) == value else None
    except (OverflowError, ValueError, ArithmeticError):
        return None
    return None


def _as_one_comparison(values: List[object]) -> Optional[List[object]]:
    """The values of one comparison as the engine compares them.

    The list of an ``IN`` and the two ends of a ``BETWEEN`` are brought to one
    type first, and that type is DOUBLE as soon as one of them is a DOUBLE:
    ``k BETWEEN 1 AND 9007199254740992e0`` compares both ends as DOUBLE.
    ``None`` when one of them cannot be given as the DOUBLE it becomes.
    """
    if not any(isinstance(v, float) for v in values):
        return values
    as_doubles = [_exact_double(v) for v in values]
    return None if any(v is None for v in as_doubles) else as_doubles


def _cast_literal(node: exp.Expression) -> Optional[Tuple[str, object]]:
    """The value of a literal under a cast, when the cast leaves no doubt.

    A cast can change the value it is given: ``CAST(1.1 AS INTEGER)`` is 1,
    ``CAST('2024-01-01 23:59:59' AS DATE)`` is that day's midnight,
    ``CAST('5' AS INTEGER)`` compares a text column as numbers.  The value
    under the cast was taken for the value of the cast, and a file holding
    only ``1`` was ruled out for ``k >= CAST(1.1 AS INTEGER)``.  Only casts
    whose result is certain give a bound; every other gives none, and the
    file is read.
    """
    to = node.args.get("to")
    kind = getattr(getattr(to, "this", None), "name", None)
    kind = str(kind).upper() if kind else ""
    inner = node.this

    if kind == "DATE" or kind in _TIMESTAMP_TYPES:
        if not (isinstance(inner, exp.Literal) and inner.is_string):
            return None
        if getattr(to, "expressions", None):
            # TIMESTAMP(3), DATETIME(0): the engine cuts or rounds the text to
            # that many digits, which is not reproduced here.
            return None
        moment = _parse_datetime_literal(inner.this)
        if moment is None:
            return None
        if kind == "DATE":
            # the time of day is dropped by the cast
            return "timestamp", datetime(moment.year, moment.month, moment.day)
        if moment.microsecond % _TIMESTAMP_TYPES[kind]:
            return None
        return "timestamp", moment

    value = _literal_to_lane_value(inner)
    if value is None:
        return None
    lane, held = value
    if kind in _WHOLE_NUMBER_TYPES:
        # a whole number stays what it is; anything else is rounded by the cast
        if lane == "numeric" and isinstance(held, int):
            return "numeric", int(held)
        return None
    if kind == "DOUBLE":
        if lane != "numeric":
            return None
        as_double = _exact_double(held)
        return None if as_double is None else ("numeric", as_double)
    if kind in _TEXT_TYPES:
        return ("string", held) if lane == "string" else None
    return None


def _literal_to_lane_value(node: exp.Expression) -> Optional[Tuple[str, object]]:
    """Reduce a literal-ish expression to ``(lane, value)`` or ``None``.

    Lanes: ``numeric`` (whole numbers, DECIMALs, DOUBLEs and booleans, each as
    the Python type that says which it is: see ``_numeric_literal``),
    ``string`` (quoted strings) and ``timestamp`` (DATE/TIMESTAMP casts of
    date-shaped strings).  Any expression that isn't a pure literal (a column,
    a function, an arithmetic node, a subquery, a cast that changes the value)
    yields ``None`` → that predicate contributes no constraint.
    """
    node = _unwrap_paren(node)

    if isinstance(node, exp.Neg):
        # The number itself only.  A minus in front of a cast is taken in the
        # type cast to, and an unsigned one wraps: -CAST(5 AS UTINYINT) is 251.
        negated = _unwrap_paren(node.this)
        if not isinstance(negated, (exp.Literal, exp.Neg)):
            return None
        inner = _literal_to_lane_value(negated)
        if inner is not None and inner[0] == "numeric":
            return "numeric", -inner[1]
        return None

    if isinstance(node, exp.Boolean):
        return "numeric", 1 if node.this else 0

    if isinstance(node, (exp.Cast, exp.TryCast)):
        return _cast_literal(node)

    if isinstance(node, exp.Literal):
        if node.is_string:
            return "string", node.this
        return _numeric_literal(node.this)

    return None


def _interval_for_op(op: str, lane: str, value: object) -> PredInterval:
    if op == "eq":
        return PredInterval(lane, value, True, value, True)
    if op == "gt":
        return PredInterval(lane, value, False, None, True)
    if op == "gte":
        return PredInterval(lane, value, True, None, True)
    if op == "lt":
        return PredInterval(lane, None, True, value, False)
    # lte
    return PredInterval(lane, None, True, value, True)


def _compared_alike(a: object, b: object) -> bool:
    """Whether two bounds are compared with a column in the same way: both as
    DOUBLE, or neither (see ``_numeric_literal``)."""
    return isinstance(a, float) == isinstance(b, float)


def _max_lower(alo, ai, blo, bi):
    """Tighter (greater) of two lower bounds; ``None`` == -inf.

    Each bound is one condition of the query and is kept as it is, with its
    own way of being compared.  Two bounds of the same value are made one
    (exclusive if either is) only when they are compared alike: ``k >= 2^53``
    as a DOUBLE and ``k > 2^53`` as a whole number are both met by 2^53 + 1,
    and "above 2^53 as a DOUBLE" is not.
    """
    if alo is None:
        return blo, bi
    if blo is None:
        return alo, ai
    if alo > blo:
        return alo, ai
    if alo < blo:
        return blo, bi
    if _compared_alike(alo, blo):
        return alo, (ai and bi)
    return (blo, bi) if (ai and not bi) else (alo, ai)


def _min_upper(ahi, ai, bhi, bi):
    """Tighter (lesser) of two upper bounds; ``None`` == +inf.  As
    ``_max_lower`` for two bounds of the same value."""
    if ahi is None:
        return bhi, bi
    if bhi is None:
        return ahi, ai
    if ahi < bhi:
        return ahi, ai
    if ahi > bhi:
        return bhi, bi
    if _compared_alike(ahi, bhi):
        return ahi, (ai and bi)
    return (bhi, bi) if (ai and not bi) else (ahi, ai)


def _intersect_intervals(a: PredInterval, b: PredInterval) -> Optional[PredInterval]:
    """Intersect two predicates on the same column; ``None`` if their lanes
    conflict (the column then becomes un-prunable)."""
    if a.lane != b.lane:
        return None
    lo, lo_incl = _max_lower(a.lo, a.lo_incl, b.lo, b.lo_incl)
    hi, hi_incl = _min_upper(a.hi, a.hi_incl, b.hi, b.hi_incl)
    # A list alone still bounds the moments its texts are, whatever the other
    # condition is; where both have one, either does.
    return PredInterval(a.lane, lo, lo_incl, hi, hi_incl, a.texts or b.texts)


class SQLParser:
    """
    Minimal SQL parser for extracting table/column mappings.

    Input:
        SQLParser(super_name: str, query: str, dialect: str)

    Supported dialects: "duckdb", "spark"

    Output:
        get_table_tuples() -> List[TableDefinition]

    Each TableDefinition corresponds to:
        (super_name, simple_name, alias, columns)

    Where:
        - super_name: schema/namespace.
          If missing in SQL, the provided `super_name` argument is used.
        - simple_name: the table name (without schema).
        - alias: the table alias used in the query.
          If no alias is defined, alias = table name.
        - columns: List[str]
            - Each item is the referenced physical column name.
            - Aliases in SELECT (e.g. "o.id AS order_id") do NOT appear;
              only "id" is recorded.
            - Per-table column list is:
                - de-duplicated by column name
                - sorted deterministically (lexicographically).
            - Special semantics:
                - If SELECT * is present:
                    - We store [] for every table alias,
                      meaning "all columns for this table".
                - If SELECT t.* is present:
                    - We store [] for alias t,
                      meaning "all columns for that table".

    Rules / behavior:
        - Qualified columns (t_alias.col):
            - Resolved via the table alias from FROM/JOIN.
        - Unqualified columns:
            - If there is exactly one table in the query, they are attributed
              to that table.
            - If multiple tables exist, unqualified columns are ignored
              as ambiguous.
        - For SELECT projections with aliases, e.g. "o.id AS order_id":
            - We record "id" for alias "o".
        - Star handling:
            - SELECT *       -> all aliases: []
            - SELECT t.*     -> alias t: []
            - Never record "*" as a physical column name.
        - We do not record columns for non-Column expressions.
    """

    SUPPORTED_DIALECTS = ("duckdb", "spark")

    def __init__(self, super_name: str, query: str, dialect: str,
                 parsed: Optional[exp.Expression] = None):
        if not super_name or not isinstance(super_name, str):
            raise ValueError("Parameter 'super_name' must be a non-empty string.")

        if not query or not isinstance(query, str):
            raise ValueError("Parameter 'query' must be a non-empty SQL string.")

        if dialect not in self.SUPPORTED_DIALECTS:
            raise ValueError(
                f"Parameter 'dialect' must be one of {self.SUPPORTED_DIALECTS}, got '{dialect}'."
            )

        self.default_super_name: str = super_name
        self.original_query: str = query
        self._dialect: str = dialect
        #: A bound on the rows the query may return, put on it by the caller
        #: (``data_reader.query_sql``).  The engine holds the statement it
        #: runs to it; the query's own text is not rewritten for it.
        self.row_cap: Optional[int] = None

        # Internal parsed expression.
        #
        # `parsed` lets a caller hand over a statement it has ALREADY parsed,
        # so the same text is not parsed twice. Read-path admission
        # (system_query.assert_read_only) parses every query before it is
        # allowed to run; re-parsing here cost 103ms on a query with a
        # 1,000-value IN list, because sqlglot rebuilds every literal node.
        #
        # The caller is responsible for only passing an AST parsed with THIS
        # dialect — duckdb and spark disagree about enough syntax that reusing
        # across them would silently change what the query means. data_reader
        # checks that before passing.
        self._parsed: exp.Expression = (
            parsed if parsed is not None else self._parse_query(query, dialect)
        )

        # alias -> (supertable, table)
        self._alias_to_table: Dict[str, Tuple[str, str]] = {}

        # alias -> ordered unique list of column names
        # (or [] if meaning "all columns" due to * or t.*)
        self._alias_to_columns: Dict[str, List[str]] = {}

        # alias -> names that are only columns IF the schema has them
        # (GROUP BY identifiers shadowed by a projected alias)
        self._alias_to_optional_columns: Dict[str, List[str]] = {}

        # alias -> names the engine reads in the place of a column that are
        # not among the two lists above (see _apply_engine_reading)
        self._alias_to_possible_columns: Dict[str, List[str]] = {}

        # (schema, name, alias) as written -> (the key that reading goes by,
        # how many times the query names it so).  See table_readings().
        self._readings: Dict[Tuple[str, str, str], Tuple[str, int]] = {}

        self._extract_tables()

        # A CTE name parses as a Table, so a query whose only "tables" are
        # literal CTEs gets past _extract_tables and used to fail much later in
        # the estimator with "No snapshots selected." — a message about
        # internal state, for the same unsupported capability that a literal
        # SELECT reports directly. Both shapes are the same refusal and now say
        # the same thing, at the same point, before any snapshot resolution.
        if all(alias in self._cte_aliases for alias in self._alias_to_table):
            raise ValueError(TABLE_FREE_QUERY_ERROR)

        self._extract_columns()
        self._apply_engine_reading()

    # ---------------- Parsing helpers ----------------

    @staticmethod
    def _build_parse_error_message(error: ParseError) -> str:
        """
        Build a concise, user-facing message from sqlglot.ParseError.
        """
        errors = getattr(error, "errors", None) or []
        if errors:
            err = errors[0]

            description = (err.get("description") or "").strip()
            if not description:
                raw_lines = str(error).strip().splitlines()
                first_line = raw_lines[0] if raw_lines else "Unknown parse error"
                description = first_line.rstrip(".")

            line = err.get("line")
            col = err.get("col")

            header = description
            if line is not None and col is not None:
                header = f"{header} Line {line}, Col: {col}."

            start = (err.get("start_context") or "")
            highlight = (err.get("highlight") or "")
            end = (err.get("end_context") or "")
            context = f"{start}{highlight}{end}".rstrip("\n").rstrip()

            if context:
                return f"{header}\n  {context}"

            return header or "Invalid SQL syntax."

        raw = str(error).strip()
        if not raw:
            return "Invalid SQL syntax."
        return raw.splitlines()[0]

    @staticmethod
    def _parse_query(query: str, dialect: str) -> exp.Expression:
        try:
            if dialect == "duckdb":
                _, statements = normalize_and_parse(query, dialect)
                if len(statements) != 1:
                    raise ValueError("the query must contain one executable statement")
                return statements[0]
            return sqlglot.parse_one(query, read=limited(dialect))
        except ParseError as e:
            message = SQLParser._build_parse_error_message(e)
            raise ValueError(f"Failed to parse SQL query: {message}") from None
        except Exception as e:
            raise ValueError(
                f"An unexpected error occurred while parsing SQL query: {e}"
            ) from None

    @staticmethod
    def _get_alias(table_expr: exp.Table) -> str:
        """
        Return the alias of a table if present; otherwise the table name.
        """
        alias_expr = table_expr.args.get("alias")
        if isinstance(alias_expr, exp.TableAlias):
            ident = alias_expr.this
            if isinstance(ident, exp.Identifier):
                return ident.name
        return table_expr.name

    @staticmethod
    def _get_db_name(table_expr: exp.Table) -> Optional[str]:
        """
        Return the DB/schema (supertable) name if present.
        """
        db_expr = table_expr.args.get("db")
        if isinstance(db_expr, exp.Identifier):
            return db_expr.name
        if isinstance(db_expr, exp.Expression) and hasattr(db_expr, "name"):
            return db_expr.name
        return None

    # ---------------- Table extraction ----------------

    def _extract_tables(self) -> None:
        """
        Build alias -> (supertable, table) mapping.

        Rules:
            - If table has explicit schema (e.g. stock.orders), use that.
            - Otherwise, prefix with default supertable.
            - If no alias is present, alias = table name.
        """
        alias_to_table: Dict[str, Tuple[str, str]] = {}
        # Whether a name is a CTE is decided per reference, where it stands
        # (see is_cte_reference) — not by whether a CTE of that name exists
        # somewhere in the query. A reference that is not one is a table of
        # the catalog: looked up, authorized, and replaced with a view.
        cte_aliases: Set[str] = set()
        table_aliases: Set[str] = set()
        readings: Dict[Tuple[str, str, str], Tuple[str, int]] = {}

        # Each table is carried under a key of its own.  It is the alias (or
        # the table's name) wherever that stands for one table; where a query
        # uses one alias for two tables, each has its own key (see
        # table_reading_keys), and neither takes the other's place.
        for table, key in table_reading_keys(self._parsed, self.default_super_name):
            table_name = table.name
            db_name = self._get_db_name(table) or self.default_super_name
            alias = self._get_alias(table) or table_name

            if key is None:
                alias_to_table[alias] = (db_name, table_name)
                cte_aliases.add(alias)
                continue
            alias_to_table[key] = (db_name, table_name)
            table_aliases.add(alias)
            written = written_table(table)
            readings[written] = (key, readings.get(written, (key, 0))[1] + 1)

        if not alias_to_table:
            raise ValueError(TABLE_FREE_QUERY_ERROR)

        # Everything downstream is keyed by alias — the columns a query needs,
        # the role's view, the name the executor rewrites — so one alias cannot
        # stand for a CTE in one place and a table in another: the table's
        # view would be written over the CTE's name as well.
        both = sorted(cte_aliases & table_aliases)
        if both:
            raise ValueError(
                f"'{both[0]}' names both a CTE and a table in this query; "
                f"give the table an alias of its own"
            )

        self._alias_to_table = alias_to_table
        self._cte_aliases: Set[str] = cte_aliases
        self._readings = readings

    # ---------------- The engine's own reading ---------------- #

    def table_readings(self) -> Dict[Tuple[str, str, str], Tuple[str, int]]:
        """What this query was planned with, for the statement the engine is
        sent to be held against: for each table as the query writes it,
        ``(schema, name, alias)`` with ``""`` for a part that is not there,
        the key its reading goes by (``TableDefinition.alias``) and the
        number of times the query names it so.

        ``engine_common.rewrite_query_with_hashed_tables`` replaces each table
        DuckDB reads with the view of that key, and refuses the query when
        DuckDB reads a table that is not here, or one of these another number
        of times.
        """
        return dict(self._readings)

    def _apply_engine_reading(self) -> None:
        """Take from DuckDB's reading of the query what the column lists
        cannot be trusted for (``utils.engine_reading`` says why).

        The lists above are what SQLGlot's reading names for each table, and
        a table's view shows those columns only.  A column left out of a view
        is not an error at the engine: the name is looked for in the next
        table and bound to that one's column of the same name.  That is how

            SELECT o.id FROM orders o
             WHERE o.customer_id IN (SELECT c.id FROM customers c
                                      WHERE status = 'active')

        answered with ``orders.status`` in place of ``customers.status``: an
        unqualified name in a query of two tables was attributed to neither.
        And a star the lists did not see (in a CTE, in a branch of a UNION,
        ``COLUMNS(*)``) expanded to the columns named elsewhere in the query.

        From DuckDB's reading:

          * a table the query depends on every column of is read in full
            (``[]``), whatever was collected for it;
          * every name DuckDB reads in the place of a column is carried for
            each narrowed table as a *possible* column: the executor shows it
            in the view where the table's files hold it.  Each name is then
            bound where it would be bound with every column there;
          * a column the query asks of a table by that table's name, in the
            SELECT that names the table (``EngineTable.asks``), is listed
            for it by name like the columns collected above: DuckDB looks
            for it there before anywhere else, so a table without it refuses
            the read.

        Without that reading (DuckDB cannot parse the text, or the two
        readings name other tables) nothing is narrowed: the statement is
        refused when it is written for the engine, with the reason.
        """
        self._alias_to_possible_columns = {alias: [] for alias in self._alias_to_table}
        # DuckDB's reading of the query, when there is one this parser agrees
        # with about the tables: what rules a file out is held against it
        # (_engine_reads).
        self._reading = None
        if self._dialect != "duckdb":
            return

        def read_in_full() -> None:
            self._alias_to_columns = {alias: [] for alias in self._alias_to_table}
            self._alias_to_optional_columns = {alias: [] for alias in self._alias_to_table}

        try:
            reading = _engine_reading.engine_reading(self.original_query)
        except Exception:
            read_in_full()
            return

        # key -> what the query knows that table as (an alias, or its name)
        known_as: Dict[str, Set[str]] = {}
        # key -> the columns the query asks of that very table by its name
        asked: Dict[str, Set[str]] = {}
        for table in reading.tables:
            if table.is_cte:
                continue
            known = self._readings.get(table.written)
            if known is None:
                read_in_full()
                return
            known_as.setdefault(known[0], set()).add(table.alias or table.name)
            asked.setdefault(known[0], set()).update(table.asks)
            if table.all_columns:
                self._alias_to_columns[known[0]] = []
                self._alias_to_optional_columns[known[0]] = []
        self._reading = reading

        same = _engine_reading.name_as_compared
        if reading.names_of_stored_tables is not None:
            # A name a PIVOT makes (a value of the column it turns) looks
            # like a column of the table under it.  Kept are the names asked
            # of stored tables; where that cannot be told, the table is read
            # in full.
            stored, perhaps = reading.names_of_stored_tables
            for alias, columns in self._alias_to_columns.items():
                names = [] if any(same(c) in perhaps for c in columns) else \
                    [c for c in columns if same(c) in stored]
                self._alias_to_columns[alias] = names
                if not names:
                    self._alias_to_optional_columns[alias] = []
        for alias, names in asked.items():
            columns = self._alias_to_columns.get(alias)
            if not columns or alias in self._cte_aliases:
                continue                              # read in full, or no table
            listed = {same(c) for c in columns}
            more = sorted(name for name in names if name not in listed)
            if more:
                self._alias_to_columns[alias] = sorted(list(columns) + more)

        for alias, columns in self._alias_to_columns.items():
            if not columns or alias in self._cte_aliases:
                continue
            carried = {same(c) for c in columns}
            carried.update(same(c) for c in self._alias_to_optional_columns.get(alias, []))
            possible: Set[str] = set()
            for name in known_as.get(alias, {alias}):
                possible |= reading.names_for(name)
            self._alias_to_possible_columns[alias] = sorted(possible - carried)

    def hidden_name_asked(self, columns: Dict[str, tuple]) -> Optional[Tuple[str, str]]:
        """The (column, table) this query asks for that the role may not see
        and another table would answer; ``utils.hidden_names`` says when.
        *columns*: per alias the names shown, and name -> table of those
        hidden."""
        if self._reading is None:
            return None
        # (Not the tables' ``asks``: those are held against the role before.)
        if not any(self._reading.names_for(alias or name).intersection(columns[known][1])
                   for (_, name, alias), (known, _) in self._readings.items() if known in columns):
            return None
        return hidden_name_asked(
            self.original_query,
            lambda *written: columns.get(self._readings[written][0]) if written in self._readings else None)

    def uses_original_relations(self) -> bool:
        return self._reading is not None and self._reading.original_relations

    def row_policy_limit(self) -> Optional[int]:
        return self._reading.row_policy_limit if self._reading is not None else None

    def quantified_operands(self):
        return self._reading.quantified_operands if self._reading is not None else ()

    def quantified_sides(self):
        """For each of ``quantified_operands``, what DuckDB's reading says of
        its two sides without binding the query (``engine_reading``)."""
        return self._reading.quantified_sides if self._reading is not None else ()

    def _engine_reads(self, scopes, found) -> List[bool]:
        """Accept only bounds that collectively cover each executed SELECT."""
        if self._dialect != "duckdb":
            return [True] * len(found)
        if self._reading is None or not found:
            return [False] * len(found)
        written = [condition.sql(dialect=limited("duckdb"), comments=False)
                   for _, _, _, _, condition, _ in found]
        digests = _engine_reading.conditions_as_read(written)
        by_tables = {}
        for select in self._reading.selects:
            by_tables.setdefault(select.tables, []).append(select)

        def bears_out(select, index: int) -> bool:
            return digests[index] in select.conditions and found[index][-1] in select.bounded

        accepted = [False] * len(found)
        glot_scopes = {}
        for tables, alone, start, end in scopes:
            kept = []
            for index in range(start, end):
                if any(bears_out(select, index) for select in by_tables.get(tables, ())):
                    accepted[index] = True
                    kept.append(index)
            glot_scopes.setdefault(tables, []).append((alone, kept))

        for tables, selects in by_tables.items():
            candidates = glot_scopes.get(tables)
            if not candidates:
                # The engine has a read occurrence the pruning plan cannot cover.
                return [False] * len(found)
            for select in selects:
                if any((select.alone or not alone)
                       and all(bears_out(select, index) for index in indices)
                       for alone, indices in candidates):
                    continue
                # An occurrence whose rows are not covered must be unbounded.
                for _, indices in candidates:
                    for index in indices:
                        accepted[index] = False
                break
        return accepted

    # ---------------- CTE detection ────────────────────────────────── #

    # ---------------- Column extraction helpers ----------------

    @staticmethod
    def _is_direct_alias_projection_column(
        col: exp.Column, counted_select: Optional[exp.Select] = None,
    ) -> bool:
        """
        True if this Column is the direct value of an Alias in SELECT
        (e.g. "o.id AS order_id"), so we don't double-count it.

        *counted_select* is the SELECT whose projection list was actually
        scanned. It matters because this predicate means "already counted", and
        only that one SELECT's projections were:

            WITH allowed AS (SELECT oid, amount AS gross FROM orders)
            SELECT oid, gross FROM allowed

        ``amount`` is the direct value of an Alias — but of the *CTE's* SELECT,
        and the projection loop scans the outer one (``oid, gross``). Skipping
        it as "already counted" dropped it from the column set entirely, the
        RBAC view was built without it, and DuckDB failed with
        ``Referenced column "amount" not found in FROM clause``. Passing the
        scanned SELECT makes the claim checkable instead of assumed.
        """
        parent = col.parent
        if not (isinstance(parent, exp.Alias) and parent.this is col):
            return False
        if counted_select is None:
            return True
        # Walk to the SELECT this projection belongs to; only that one's
        # expressions were counted.
        node = parent.parent
        while node is not None:
            if isinstance(node, exp.Select):
                return node is counted_select
            node = node.parent
        return False

    @staticmethod
    def _is_inside_alias_scope(col: exp.Column) -> bool:
        """
        True if this Column lives inside a clause where SELECT alias
        references are legal in standard SQL: ORDER BY, HAVING, or QUALIFY.

        Walking up the AST from the Column node, if we hit one of these
        clause types before reaching the Select node, the column is in
        alias scope and may be a reference to a computed SELECT alias
        rather than a physical table column.

        GROUP BY is deliberately NOT here — see
        :meth:`_is_inside_group_by_scope`. An alias is legal there too, but
        unlike these three clauses a GROUP BY identifier that also names a real
        column resolves to the *column*, so the two cases cannot share one
        answer.
        """
        node = col.parent
        while node is not None:
            if isinstance(node, (exp.Order, exp.Having, exp.Qualify)):
                return True
            if isinstance(node, exp.Select):
                # Reached the SELECT without passing through ORDER/HAVING/QUALIFY
                return False
            node = node.parent
        return False

    @staticmethod
    def _is_inside_group_by_scope(col: exp.Column) -> bool:
        """
        True if this Column sits in a GROUP BY clause, including inside a
        grouping extension such as ``GROUP BY ROLLUP (category)``.

        GROUP BY accepts a SELECT alias — ``SELECT EXTRACT(year FROM d) AS yr
        ... GROUP BY yr`` is valid and DuckDB runs it — so treating every such
        identifier as a physical column rejected the query up front with
        ``Missing required column(s): warehouse.temporal_dates: yr``.

        But it cannot simply be skipped like an ORDER BY alias, because the
        resolution rules differ. Where the name also exists as a real input
        column, DuckDB binds the **column**, not the alias:

            SELECT a AS b, COUNT(*) FROM t GROUP BY b

        groups by the physical ``b`` and then fails with "column a must appear
        in the GROUP BY clause" — proof that the alias lost. Dropping ``b`` from
        the projection would leave it out of the reflection and break the bind.

        So these names are neither required nor ignorable: they go to
        ``TableDefinition.optional_columns``, and whoever holds the schema
        decides. See :class:`supertable.data_classes.TableDefinition`.
        """
        node = col.parent
        while node is not None:
            if isinstance(node, exp.Group):
                return True
            if isinstance(node, exp.Select):
                return False
            node = node.parent
        return False

    # ---------------- Column extraction ----------------

    def _extract_columns(self) -> None:
        """
        Populate self._alias_to_columns:

            alias -> sorted unique list of column names

        Special handling:
            - SELECT *:
                [] for every alias = all columns.
            - SELECT t.*:
                [] for alias t = all columns of that table.
            - Star semantics override any specific collected columns.
            - Never record "*" as a real column name.
        """
        alias_to_columns: Dict[str, List[str]] = {
            alias: [] for alias in self._alias_to_table
        }
        seen_per_alias: Dict[str, Set[str]] = {
            alias: set() for alias in self._alias_to_table
        }
        # Names legal as a GROUP BY alias that may equally be real columns.
        alias_to_optional: Dict[str, List[str]] = {
            alias: [] for alias in self._alias_to_table
        }

        # Determine if we can safely assign unqualified columns.
        #
        # Count PHYSICAL aliases only. A CTE name is carried in _alias_to_table
        # (it parses as a Table) but is not a real table, and counting it made
        # every unqualified column in a CTE query ambiguous — two "tables", so
        # no single owner — and therefore silently dropped:
        #
        #   WITH hidden AS (SELECT oid, note FROM orders) SELECT note FROM hidden
        #
        # collected nothing for orders. An empty column list means "all
        # columns" downstream, so RBAC had no specific column to refuse and a
        # denied column produced a DuckDB binder error from the restricted view
        # instead of the column-permission error every other shape returns.
        # get_physical_tables() already documents the intent: columns for a CTE
        # query are "collected from inside the CTE body".
        physical_aliases = {
            alias: tbl for alias, tbl in self._alias_to_table.items()
            if alias not in self._cte_aliases
        }
        unique_tables = set(physical_aliases.values())
        single_alias_for_unqualified: Optional[str] = None
        if len(unique_tables) == 1:
            # All aliases refer to the same physical table -> unqualified columns OK.
            single_alias_for_unqualified = next(iter(physical_aliases.keys()))

        select_expr = self._parsed.find(exp.Select)

        # ---------------- Derived-table outputs ----------------
        #
        # A name defined in a derived table's SELECT list denotes that derived
        # table's OUTPUT. Referenced from OUTSIDE the subquery it is not a
        # column of any physical table, and attributing it to one produced
        # 'Missing required column(s): facts: rn' for
        #
        #   SELECT count(*) FROM (SELECT fact_id,
        #          row_number() OVER (...) AS rn FROM facts ...) w WHERE rn <= 3
        #
        # `rn` was unqualified and facts was the only table, so it was handed to
        # facts, which has no such column.
        derived_outputs: List[Tuple[exp.Expression, Set[str]]] = []
        derived_star_tables: Set[str] = set()

        # A CTE is the same situation as a derived table: names it *computes*
        # belong to its output, not to any physical table underneath it. Now
        # that unqualified columns resolve through a CTE (see
        # single_alias_for_unqualified below), the guard has to cover CTEs too,
        # or `WITH h AS (SELECT oid AS x FROM orders) SELECT x FROM h` would
        # hand `x` to orders and report it missing. Two things name an output:
        # an aliased projection, and a declared column list — WITH h(a, b).
        for cte in self._parsed.find_all(exp.CTE):
            cte_names: Set[str] = set()
            cte_alias = cte.args.get("alias")
            if cte_alias is not None:
                for declared in cte_alias.columns:
                    if declared.name:
                        cte_names.add(declared.name.lower())
            cte_inner = cte.this if isinstance(cte.this, exp.Select) else None
            if cte_inner is not None:
                for proj in cte_inner.expressions:
                    if isinstance(proj, exp.Alias):
                        ident = proj.args.get("alias")
                        if isinstance(ident, exp.Identifier) and ident.name:
                            cte_names.add(ident.name.lower())
            if cte_names:
                derived_outputs.append((cte, cte_names))

        for sub in self._parsed.find_all(exp.Subquery):
            if not sub.alias:
                continue                      # not a derived table in FROM/JOIN
            inner = sub.this if isinstance(sub.this, exp.Select) else None
            names: Set[str] = set()
            if inner is not None:
                for proj in inner.expressions:
                    if isinstance(proj, exp.Star) or (
                        isinstance(proj, exp.Column) and proj.name == "*"
                    ):
                        for tbl in sub.find_all(exp.Table):
                            derived_star_tables.add(tbl.alias_or_name)
                    elif isinstance(proj, exp.Alias):
                        ident = proj.args.get("alias")
                        if isinstance(ident, exp.Identifier) and ident.name:
                            names.add(ident.name.lower())
            if names:
                derived_outputs.append((sub, names))

        def _is_derived_output(col: exp.Column, col_name: str) -> bool:
            """True when this reference names a derived output, seen from outside."""
            if not derived_outputs:
                return False
            lowered = col_name.lower()
            for sub, names in derived_outputs:
                if lowered not in names:
                    continue
                node = col.parent
                while node is not None:
                    if node is sub:
                        break                 # inside: it is a real reference
                    node = node.parent
                else:
                    return True
            return False

        # ---------------- Detect * and t.* in SELECT ----------------

        global_star = False
        table_star_aliases: Set[str] = set()

        if select_expr is not None:
            for proj in select_expr.expressions:
                # Case 1: explicit Star node
                if isinstance(proj, exp.Star):
                    # SELECT *  -> proj.this is None
                    # SELECT t.* -> proj.this holds the qualifier
                    if proj.this is None:
                        global_star = True
                        break
                    else:
                        # t.* case via Star(this=...)
                        table_ref = proj.this
                        table_alias: Optional[str] = None

                        if isinstance(table_ref, exp.Identifier):
                            table_alias = table_ref.name
                        elif hasattr(table_ref, "name"):
                            table_alias = table_ref.name

                        if table_alias and table_alias in self._alias_to_table:
                            table_star_aliases.add(table_alias)

                # Case 2: some sqlglot versions may represent t.* as Column(name="*", table="t")
                elif isinstance(proj, exp.Column) and proj.name == "*":
                    table_alias = proj.table
                    if table_alias:
                        if table_alias in self._alias_to_table:
                            table_star_aliases.add(table_alias)
                    else:
                        # Bare "*" as Column fallback -> treat as global star
                        global_star = True
                        break

        # Global * overrides everything: all tables => all columns ([])
        if global_star:
            self._alias_to_columns = {alias: [] for alias in self._alias_to_table}
            # [] already means "all columns", so nothing is optional.
            self._alias_to_optional_columns = {alias: [] for alias in self._alias_to_table}
            return

        # ---------------- Normal column extraction (no global *) ----------------

        if select_expr is not None:
            for proj in select_expr.expressions:
                # We already interpreted all star forms above; skip them here
                if isinstance(proj, exp.Star):
                    continue
                if isinstance(proj, exp.Column) and proj.name == "*":
                    # Star-like Column already handled in detection; skip.
                    continue

                if isinstance(proj, exp.Alias):
                    # Aliased projection: e.g. "o.id AS order_id"
                    value_expr = proj.this
                    if isinstance(value_expr, exp.Column):
                        col = value_expr
                        col_name = col.name
                        if not col_name or col_name == "*":
                            # Ignore bogus or star-like columns here.
                            continue

                        if _is_derived_output(col, col_name):
                            continue

                        table_alias = col.table
                        resolved_alias: Optional[str] = None

                        if table_alias and table_alias in alias_to_columns:
                            resolved_alias = table_alias
                        elif not table_alias and single_alias_for_unqualified:
                            resolved_alias = single_alias_for_unqualified

                        if (
                            resolved_alias
                            and col_name not in seen_per_alias[resolved_alias]
                            and resolved_alias not in table_star_aliases
                        ):
                            seen_per_alias[resolved_alias].add(col_name)
                            alias_to_columns[resolved_alias].append(col_name)
                    # Non-Column expressions in aliases are ignored.
                else:
                    # Non-aliased projections: capture Column children
                    for col in proj.find_all(exp.Column):
                        col_name = col.name
                        if not col_name or col_name == "*":
                            # Do not treat "*" as a real column.
                            continue

                        if _is_derived_output(col, col_name):
                            continue

                        table_alias = col.table
                        resolved_alias: Optional[str] = None

                        if table_alias and table_alias in alias_to_columns:
                            resolved_alias = table_alias
                        elif not table_alias and single_alias_for_unqualified:
                            resolved_alias = single_alias_for_unqualified

                        if (
                            resolved_alias
                            and col_name not in seen_per_alias[resolved_alias]
                            and resolved_alias not in table_star_aliases
                        ):
                            seen_per_alias[resolved_alias].add(col_name)
                            alias_to_columns[resolved_alias].append(col_name)

        # 2) Handle remaining Column nodes (WHERE, JOIN, GROUP BY, ORDER BY, etc.)
        #
        # Collect SELECT-list alias names so we can recognise references to
        # computed columns in ORDER BY / HAVING / QUALIFY.  These aliases are
        # NOT physical table columns and must not be added to the column set.
        select_alias_names: Set[str] = set()
        if select_expr is not None:
            for proj in select_expr.expressions:
                if isinstance(proj, exp.Alias):
                    alias_ident = proj.args.get("alias")
                    if isinstance(alias_ident, exp.Identifier) and alias_ident.name:
                        select_alias_names.add(alias_ident.name.lower())

        for col in self._parsed.find_all(exp.Column):
            col_name = col.name
            if not col_name or col_name == "*":
                # Skip stars; they are handled via star logic.
                continue

            if _is_row_bound_syntax(col):
                # Control syntax, not a data reference. See the helper.
                continue

            if self._is_direct_alias_projection_column(col, select_expr):
                # Already counted from SELECT list.
                continue

            # Skip references to SELECT aliases in clauses where alias
            # references are legal (ORDER BY, HAVING, QUALIFY).  These are
            # not physical table columns.
            if (
                col_name.lower() in select_alias_names
                and not col.table
                and self._is_inside_alias_scope(col)
            ):
                continue

            if _is_derived_output(col, col_name):
                continue

            table_alias = col.table
            resolved_alias: Optional[str] = None

            if table_alias and table_alias in alias_to_columns:
                resolved_alias = table_alias
            elif not table_alias and single_alias_for_unqualified:
                resolved_alias = single_alias_for_unqualified
            else:
                # Ambiguous unqualified column with multiple tables -> ignore.
                continue

            # A GROUP BY identifier that matches a projected alias is
            # unresolvable here: DuckDB would bind a real column of this name
            # over the alias, and only the schema says whether one exists.
            # Record it as optional and let the holder of the schema decide,
            # rather than guessing in either direction.
            if (
                col_name.lower() in select_alias_names
                and not col.table
                and self._is_inside_group_by_scope(col)
            ):
                if col_name not in alias_to_optional[resolved_alias]:
                    alias_to_optional[resolved_alias].append(col_name)
                continue

            if (
                resolved_alias
                and col_name not in seen_per_alias[resolved_alias]
                and resolved_alias not in table_star_aliases
            ):
                seen_per_alias[resolved_alias].add(col_name)
                alias_to_columns[resolved_alias].append(col_name)

        # 3) Apply t.* semantics: any alias with t.* means "all columns"
        for alias in table_star_aliases:
            alias_to_columns[alias] = []

        # 3b) Star inside a derived table -> the tables under it need every
        # column. `SELECT * FROM (SELECT * FROM facts WHERE ...) s
        # WHERE s.status = 'paid'` referenced `status` through the derived
        # alias `s`, which is not a physical alias, so `status` was dropped and
        # facts kept only the columns named INSIDE the subquery. The reflection
        # view was built without it and the binder failed with
        # 'Values list "s" does not have a column named "status"'.
        #
        # Only a STAR forces this. A derived table that projects explicitly is
        # already resolved correctly from its own select list, and widening
        # that case would throw away a tighter, correct projection.
        for alias in derived_star_tables:
            if alias in alias_to_columns:
                alias_to_columns[alias] = []

        # 4) Sort columns for aliases that are not "all columns"
        for alias, cols in alias_to_columns.items():
            if cols:  # leave [] as special "all columns"
                alias_to_columns[alias] = sorted(cols)

        self._alias_to_columns = alias_to_columns
        # An alias requesting all columns ([]) already covers anything optional.
        self._alias_to_optional_columns = {
            alias: ([] if not alias_to_columns.get(alias) else sorted(set(names)))
            for alias, names in alias_to_optional.items()
        }

    # ---------------- Public API ----------------

    def get_table_tuples(self) -> List[TableDefinition]:
        """
        Return a list of TableDefinition instances:

            TableDefinition(
                super_name: str,
                simple_name: str,
                alias: str,
                columns: List[str]   # [] means "all columns" when derived from * / t.*
            )

        Aliases of the SAME physical table all receive that table's UNION of
        columns, not their own share of them. Splitting them is unsound:

            SELECT fid, qty FROM facts f
             WHERE qty = (SELECT MAX(qty) FROM facts x WHERE x.grp = f.grp)

        Both aliases read one table, so an unqualified column cannot be
        attributed to one of them — ``qty`` went to ``f`` and ``x`` was left
        with only ``grp``. The executor builds one reflection view per alias, so
        ``x``'s view had no ``qty`` column at all; ``MAX(qty)`` then resolved
        against the OUTER query instead and DuckDB refused the whole read with
        "WHERE clause cannot contain aggregates". A correlated self-reference is
        ordinary SQL and returned no rows.

        The union is the only safe projection here, and it costs nothing
        structural: the per-table column set is a subset of what
        ``get_physical_tables()`` already reports, and what RBAC already
        validates.

        Only NAMED columns are unioned. An alias that asked for everything
        (``[]``, from ``SELECT *``) keeps that for itself and does not impose it
        on its siblings, because "this alias needs every column" says nothing
        about the others — and widening a sibling to ``[]`` would both read
        columns the query never mentions and stop RBAC from enumerating (and so
        validating) that alias's columns at all.
        """
        # Union of the named columns per physical table. An alias whose own list
        # is empty means "all columns" and is preserved as such below.
        union: Dict[Tuple[str, str], Set[str]] = {}
        for alias, (supertable, table_name) in self._alias_to_table.items():
            key = (supertable, table_name)
            union.setdefault(key, set()).update(
                self._alias_to_columns.get(alias, []) or []
            )

        optional_union: Dict[Tuple[str, str], Set[str]] = {}
        for alias, (supertable, table_name) in self._alias_to_table.items():
            optional_union.setdefault((supertable, table_name), set()).update(
                self._alias_to_optional_columns.get(alias, [])
            )

        # And of the names that may be a column of it (see
        # ``_apply_engine_reading``): a name asked of one alias is a column
        # of the table the other alias reads too, and two aliases that are
        # read alike are read through one view.
        possible_union: Dict[Tuple[str, str], Set[str]] = {}
        for alias, (supertable, table_name) in self._alias_to_table.items():
            possible_union.setdefault((supertable, table_name), set()).update(
                self._alias_to_possible_columns.get(alias, [])
            )

        result: List[TableDefinition] = []
        for alias, (supertable, table_name) in self._alias_to_table.items():
            key = (supertable, table_name)
            own = self._alias_to_columns.get(alias, [])
            # An alias that requested everything keeps [] — see the docstring.
            columns = [] if not own else sorted(union[key])
            optional = [] if not columns else sorted(optional_union.get(key, set()))
            definition = TableDefinition(
                super_name=supertable,
                simple_name=table_name,
                alias=alias,
                columns=columns,
                # A star request already covers everything conditional.
                optional_columns=optional,
                possible_columns=self._possible_of(
                    possible_union.get(key, set()), columns, optional),
            )
            result.append(definition)

        return result

    @staticmethod
    def _possible_of(names: Set[str], columns: List[str], optional: List[str]) -> List[str]:
        """Those of *names* (what the engine reads in the place of a column)
        that *columns* and *optional* do not hold already; none for a table
        read in full."""
        if not columns:
            return []
        same = _engine_reading.name_as_compared
        carried = {same(c) for c in columns} | {same(c) for c in optional}
        return sorted(name for name in names if name not in carried)

    def get_physical_tables(self) -> List[TableDefinition]:
        """
        Return deduplicated *physical* tables with merged columns.

        This method is designed for RBAC and engine reflection creation
        where the question is "which real tables does this query touch,
        and which columns from each?"

        Differences from ``get_table_tuples()``:

        1. **CTE aliases are excluded.**  A reference to ``summary`` in
           ``WITH summary AS (SELECT … FROM orders) SELECT … FROM summary``
           is not a physical table.  The real table (``orders``) is
           returned instead — with columns collected from inside the CTE body.

        2. **Same table, multiple aliases → merged.**
           ``FROM orders a JOIN orders b ON …`` produces a single entry
           for ``orders`` whose column list is the union of both aliases.

        3. **Star semantics propagate.**  If *any* alias for a table has
           ``[]`` (meaning ``SELECT *`` or ``t.*``), the merged result
           is ``[]`` (all columns).

        4. **The ``alias`` field is set to ``simple_name``** since the
           per-alias distinction is meaningless after merging.

        Downstream callers:
        - ``restrict_read_access()``  — RBAC column/table validation.
        - ``DataEstimator``           — snapshot resolution (one per table).
        - Engine reflection creation  — one ``parquet_scan`` per table.

        For alias-level operations (query rewriting, view naming) continue
        using ``get_table_tuples()``.
        """
        # Group by (super_name, simple_name), merge columns across aliases.
        merged: Dict[Tuple[str, str], List[str]] = {}
        merged_optional: Dict[Tuple[str, str], Set[str]] = {}
        merged_possible: Dict[Tuple[str, str], Set[str]] = {}

        for alias, (super_name, table_name) in self._alias_to_table.items():
            # Skip CTE aliases — they are not physical tables.
            if alias in self._cte_aliases:
                continue

            key = (super_name, table_name)
            cols = self._alias_to_columns.get(alias, [])

            if key not in merged:
                merged[key] = list(cols)
            else:
                existing = merged[key]
                if not existing or not cols:
                    # [] means star (all columns) — star wins.
                    merged[key] = []
                else:
                    combined = set(existing) | set(cols)
                    merged[key] = sorted(combined)

            merged_optional.setdefault(key, set()).update(
                self._alias_to_optional_columns.get(alias, [])
            )
            merged_possible.setdefault(key, set()).update(
                self._alias_to_possible_columns.get(alias, [])
            )

        result: List[TableDefinition] = []
        for (super_name, table_name), columns in merged.items():
            # A star request ([]) already covers every column, so nothing is
            # left conditional for this table.
            optional = [] if not columns else sorted(merged_optional.get((super_name, table_name), set()))
            possible = self._possible_of(
                merged_possible.get((super_name, table_name), set()), columns, optional)
            result.append(TableDefinition(
                super_name=super_name,
                simple_name=table_name,
                alias=table_name,
                columns=columns,
                optional_columns=optional,
                possible_columns=possible,
            ))

        return result

    def may_hold_a_zone(self) -> bool:
        """Whether the query holds something that is, or may give, a value
        with a zone, as DuckDB reads it (``engine_reading``: "A value with a
        zone").  ``True`` where there is no such reading of the query."""
        reading = getattr(self, "_reading", None)
        return True if reading is None else bool(getattr(reading, "may_hold_a_zone", True))

    def makes_date(self) -> bool:
        """Whether DuckDB's query tree produces a DATE expression."""
        return bool(getattr(getattr(self, "_reading", None), "makes_date", False))

    def distinct_beside_or(self) -> bool:
        """Whether the query holds an IS [NOT] DISTINCT FROM comparison and
        an OR, a NOT or a WITH query, as the engine reads it: what DuckDB can
        decide wrongly from a column's bounds (``engine_reading``).

        A parser that has no reading of the engine's asks for it here: the
        statement that runs is written from that reading, and a text the
        engine does not read is refused, not run."""
        reading = getattr(self, "_reading", None)
        if reading is None:
            try:
                reading = _engine_reading.engine_reading(self.original_query)
            except Exception:
                return False
        return bool(getattr(reading, "distinct_beside_or", True))

    def first_rows_sorted_by(self):
        """The columns the query sorts by to keep the first rows of
        something, or None when DuckDB can answer it wrongly whatever their
        types (``engine_reading``: "The first rows, or the first rows of each
        group").  A parser that has no reading of the engine's asks for it,
        as ``distinct_beside_or``."""
        reading = getattr(self, "_reading", None)
        if reading is None:
            try:
                reading = _engine_reading.engine_reading(self.original_query)
            except Exception:
                return frozenset()
        return getattr(reading, "first_rows_sorted_by", frozenset())

    def counts_rows_only(self) -> bool:
        return bool(getattr(getattr(self, "_reading", None), "counts_rows_only", False))

    # ---------------- Predicate extraction (read-path pruning) ----------------

    def _conjunct_to_constraint(
        self,
        node: exp.Expression,
        alias_to_phys: Dict[str, Tuple[str, str]],
        single_alias: Optional[str],
    ) -> Optional[Tuple[str, str, PredInterval]]:
        """Turn one WHERE conjunct into ``(alias, column, PredInterval)``.

        Only simple ``column OP literal`` comparisons, ``BETWEEN`` and ``IN``
        (literal list) are recognised — and only when the column resolves to a
        direct table source in the current scope.  Everything else (functions on
        the column, ``!=``, ``IS NULL``, sub-selects, OR-branches) returns
        ``None`` so the file is conservatively retained.
        """
        node = _unwrap_paren(node)

        def _resolve(col: exp.Column) -> Optional[str]:
            # A name of three parts or more gives no bound.  SQLGlot reads
            # ``e."user".id`` as the column ``id`` of a table ``user`` in a
            # database ``e``.  DuckDB, in a query that has a table ``e``,
            # reads it as the field ``id`` of the column ``user`` of that
            # table.  Where the query also had a table called ``user``
            # (``JOIN users AS "user"``) the bound was put on that table's
            # ``id``, and every file of it without such an ``id`` was ruled
            # out: a condition on one table took rows of another out of a
            # pruned read.  Which of the two readings holds depends on what
            # the tables have, which is not known here.
            if col.args.get("db") or col.args.get("catalog"):
                return None
            qualifier = col.table
            if qualifier:
                return qualifier if qualifier in alias_to_phys else None
            return single_alias

        # column OP literal  (or literal OP column)
        op = _COMPARISON_OPS.get(type(node))
        if op is not None:
            left, right = node.left, node.right
            if isinstance(left, exp.Column) and not isinstance(right, exp.Column):
                col, lit, flip = left, right, False
            elif isinstance(right, exp.Column) and not isinstance(left, exp.Column):
                col, lit, flip = right, left, True
            else:
                return None
            alias = _resolve(col)
            if alias is None:
                return None
            lane_value = _literal_to_lane_value(lit)
            if lane_value is None:
                return None
            lane, value = lane_value
            if flip:
                op = _FLIP_OP[op]
            return alias, col.name, _interval_for_op(op, lane, value)

        # column BETWEEN low AND high
        if isinstance(node, exp.Between):
            col = node.this
            if not isinstance(col, exp.Column):
                return None
            alias = _resolve(col)
            if alias is None:
                return None
            lo_lv = _literal_to_lane_value(node.args.get("low"))
            hi_lv = _literal_to_lane_value(node.args.get("high"))
            if lo_lv is None or hi_lv is None or lo_lv[0] != hi_lv[0]:
                return None
            ends = _as_one_comparison([lo_lv[1], hi_lv[1]])
            if ends is None:
                return None
            return alias, col.name, PredInterval(lo_lv[0], ends[0], True, ends[1], True)

        # column IN (literal, literal, ...)
        if isinstance(node, exp.In):
            col = node.this
            if not isinstance(col, exp.Column) or node.args.get("query"):
                return None
            alias = _resolve(col)
            if alias is None:
                return None
            exprs = node.args.get("expressions") or []
            if not exprs:
                return None
            lanes_values = [_literal_to_lane_value(e) for e in exprs]
            if any(lv is None for lv in lanes_values):
                return None
            lanes = {lv[0] for lv in lanes_values}
            if len(lanes) != 1:
                return None
            lane = lanes.pop()
            values = _as_one_comparison([lv[1] for lv in lanes_values])
            if values is None:
                return None
            if lane == "string":
                # The engine compares text without regard to case, and the
                # pruner folds the two ends before it compares them: taken by
                # code point, the ends of ('B', 'a') are 'B' and 'a', which
                # fold to an empty range.  Text outside ASCII is not folded
                # here; the pruner keeps the file for it.  An engine told to
                # compare text exactly takes the ends by code point.
                if not all(isinstance(v, str) and v.isascii() for v in values):
                    return None
                order = str if settings.SUPERTABLE_DUCKDB_TEXT_COLLATION == "binary" else str.lower
                # As dates or times they are in another order, which only a
                # text that begins with a digit can be read as.
                moments = len(values) > 1 and any(v.lstrip()[:1].isdigit() for v in values)
                return alias, col.name, PredInterval(
                    lane, min(values, key=order), True, max(values, key=order), True,
                    tuple(values) if moments else None)
            return alias, col.name, PredInterval(lane, min(values), True, max(values), True)

        return None

    def get_predicate_constraints(self) -> Dict[Tuple[str, str], List[Dict[str, PredInterval]]]:
        """Per physical table, the list of per-scan constraint dicts.

        Keyed by ``(super_name.lower(), simple_name.lower())``.  Each list entry
        is one *occurrence* of that table (an alias in some query scope) mapping
        ``column → PredInterval`` for the conjuncts that constrain it; an empty
        dict means that occurrence is unconstrained (so the table must be read in
        full).  Read-path pruning unions across occurrences: a file is dropped
        only when **every** occurrence excludes it.

        Always returns safely — any parse/scope error yields ``{}`` (no
        pruning), so this never breaks a query.

        What a query's text gives here does not change, so it is worked out
        once for a text and kept (``_CONSTRAINTS``): the next read of the
        same query takes a copy.
        """
        key = (self.original_query, self.default_super_name, self._dialect)
        kept = (len(self.original_query) <= _CONSTRAINTS_CHARS
                and (self._dialect != "duckdb" or self._reading is not None))
        if kept:
            with _CONSTRAINTS_LOCK:
                found = _CONSTRAINTS.get(key)
            if found is not None:
                return {table: [dict(scan) for scan in scans]
                        for table, scans in found.items()}
        result = self._predicate_constraints()
        if kept:
            with _CONSTRAINTS_LOCK:
                _CONSTRAINTS[key] = {table: [dict(scan) for scan in scans]
                                     for table, scans in result.items()}
                while len(_CONSTRAINTS) > _CONSTRAINTS_KEPT:
                    _CONSTRAINTS.pop(next(iter(_CONSTRAINTS)))
        return result

    def _predicate_constraints(self) -> Dict[Tuple[str, str], List[Dict[str, PredInterval]]]:
        result: Dict[Tuple[str, str], List[Dict[str, PredInterval]]] = {}
        try:
            scopes = traverse_scope(self._parsed)
        except Exception:
            return result

        # (the scan it constrains, the column, the bound, the condition it
        # was read from), in the order the query gives them: held against
        # DuckDB's reading together, below.
        found = []
        scope_bounds = []

        for scope in scopes:
            select = scope.expression
            if not isinstance(select, exp.Select):
                continue

            base_tables = {name: src for name, src in scope.sources.items()
                           if isinstance(src, exp.Table) and src.name}
            alias_to_phys = {
                name: (self._get_db_name(src) or self.default_super_name, src.name)
                for name, src in base_tables.items()
            }
            if not alias_to_phys:
                continue

            single_alias = (
                next(iter(alias_to_phys))
                if len(alias_to_phys) == 1 and len(scope.sources) == 1
                else None
            )

            per_alias: Dict[str, Dict[str, PredInterval]] = {a: {} for a in alias_to_phys}
            start = len(found)
            where = select.args.get("where")
            # A WHERE condition rules out a file only when it is a condition
            # on that table's rows one by one.  It is not where the rows a
            # table gives depend on its other rows: the looked-up side of an
            # ASOF join gives its latest row before the condition is applied,
            # a positional join pairs rows by their place, and a sample is
            # drawn from all rows.  Without the rows a condition would later
            # reject, each of them gives other rows (the ASOF join returned
            # rows the full read does not return).  Nor is it a condition on
            # the table's columns where the alias renames them.
            renamed = {
                name for name, src in scope.sources.items()
                if isinstance(src, exp.Table) and _renames_columns(src)
            }
            if where is not None and not _rows_depend_on_other_rows(select):
                for conj in _split_and(where.this):
                    parsed = self._conjunct_to_constraint(conj, alias_to_phys, single_alias)
                    if parsed is None:
                        continue
                    alias, col, interval = parsed
                    if alias in renamed:
                        continue
                    found.append((per_alias[alias], col, interval, alias, conj,
                                  written_table(base_tables[alias])))

            scope_bounds.append((tuple(sorted(written_table(src) for src in base_tables.values())),
                                 single_alias is not None, start, len(found)))

            for alias, (db, tbl) in alias_to_phys.items():
                key = (db.lower(), tbl.lower())
                result.setdefault(key, []).append(per_alias[alias])

        try:
            read_alike = self._engine_reads(scope_bounds, found)
        except Exception:
            return result
        for (d, col, interval, _alias, _conj, _table), alike in zip(found, read_alike):
            if not alike:
                continue
            if col in d:
                merged = _intersect_intervals(d[col], interval)
                if merged is None:
                    del d[col]
                else:
                    d[col] = merged
            else:
                d[col] = interval

        return result

    # ---------------- Row order (read-path file order) ----------------

    #: What the statement of ``get_scan_order`` may have: everything else a
    #: SELECT can carry (joins, grouping, DISTINCT, QUALIFY, a sample, ...)
    #: makes it another shape.
    _SCAN_ORDER_SELECT_ARGS = frozenset(
        {"expressions", "from", "from_", "where", "order", "limit", "offset"})

    def get_scan_order(self) -> Dict[Tuple[str, str], Tuple[str, bool]]:
        """The column a query takes its first rows by, per physical table.

        ``{(super_name.lower(), simple_name.lower()): (column, descending)}``
        for a query of exactly this shape, and ``{}`` for every other::

            SELECT <columns, or expressions of one row> FROM <one table>
            [WHERE ...] ORDER BY <column> [ASC | DESC] [, ...] LIMIT <n> [OFFSET <m>]

        DuckDB answers such a query without reading what it can rule out: once
        it holds *n* rows it skips every row group whose bounds cannot beat
        them.  That helps only if the rows that win are met early, and a
        table's files are read in the order they are handed over (the order
        they were written in).  The estimator uses this to hand the files over
        in the order of the column's stored bounds instead
        (``processing.order_files_by_stats``).

        The shape is narrow on purpose.  The order of the files is not seen in
        the result only where the query itself pins the order of its rows and
        every row of the result comes from one row of the table:

        * one table, named once: no join, subquery, CTE or set operation, so
          no second read of the table that the order could show in;
        * no aggregate, window, DISTINCT, GROUP BY, HAVING, QUALIFY or sample,
          whose answers can depend on the order their input arrives in;
        * the first ORDER BY key is a column of the table itself, not a name
          the select list gives to something else (``SELECT -ts AS ts ...
          ORDER BY ts`` sorts by the alias);
        * a LIMIT, without which every row is read anyway.

        Rows that tie on every ORDER BY key come out in no promised order, with
        or without this.  Never raises: anything unexpected is ``{}``.
        """
        try:
            return self._scan_order()
        except Exception:
            return {}

    def _scan_order(self) -> Dict[Tuple[str, str], Tuple[str, bool]]:
        root = self._parsed
        if not isinstance(root, exp.Select):
            return {}
        for name, value in root.args.items():
            if value and name not in self._SCAN_ORDER_SELECT_ARGS:
                return {}
        order, limit = root.args.get("order"), root.args.get("limit")
        if order is None or limit is None or not order.expressions:
            return {}
        first = order.expressions[0]
        if not isinstance(first, exp.Ordered):
            return {}
        key = _unwrap_paren(first.this)
        if not isinstance(key, exp.Column) or not key.name:
            return {}
        if key.args.get("db") or key.args.get("catalog"):
            return {}

        # One table, read once, and nothing that reads it a second time or
        # folds rows together.  One pass over the statement, made only for a
        # query that got this far.
        table = None
        for node in root.walk():
            if node is root:
                continue
            if isinstance(node, exp.Table):
                if table is not None:
                    return {}
                table = node
            elif isinstance(node, (exp.Select, exp.Subquery, exp.With, exp.Join,
                                   exp.Lateral, exp.AggFunc, exp.Window,
                                   exp.TableSample)):
                return {}
        source = root.args.get("from") or root.args.get("from_")
        if table is None or source is None or source.this is not table or not table.name:
            return {}
        table_alias = table.args.get("alias")
        if isinstance(table_alias, exp.TableAlias) and table_alias.args.get("columns"):
            return {}                     # FROM t AS x(a, b) gives the columns other names
        if table.args.get("pivots"):
            return {}                     # the rows are what a PIVOT makes of the table's
        alias = self._get_alias(table) or table.name
        if alias in self._cte_aliases or alias not in self._alias_to_table:
            return {}

        qualifier = key.table
        if qualifier:
            if qualifier.lower() != alias.lower():
                return {}                 # a field of a struct, or not this table
        else:
            # Unqualified, a name the select list gives out wins over the
            # table's column of the same name (an alias, or a column that
            # ``* REPLACE`` / ``* RENAME`` puts under it).
            wanted = key.name.lower()
            for projection in root.expressions:
                for given in projection.find_all(exp.Alias):
                    if (given.alias or "").lower() != wanted:
                        continue
                    inner = _unwrap_paren(given.this)
                    if not (given is projection
                            and isinstance(inner, exp.Column)
                            and inner.name.lower() == wanted
                            and (not inner.table or inner.table.lower() == alias.lower())):
                        return {}

        db = self._get_db_name(table) or self.default_super_name
        return {(db.lower(), table.name.lower()): (key.name, bool(first.args.get("desc")))}
