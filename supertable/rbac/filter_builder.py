import re
from decimal import Decimal, InvalidOperation

from supertable.config.defaults import logger
from supertable.config.settings import settings

_SAFE_VALUE_RE = re.compile(r"^[A-Za-z0-9_.@\-+:/ ,%()]+$")
_SAFE_COLUMN_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
_ALLOWED_OPS = frozenset({
    "=", "!=", "<>", "<", ">", "<=", ">=",
    "LIKE", "NOT LIKE", "ILIKE", "NOT ILIKE",
    "IN", "NOT IN", "IS", "IS NOT",
    "BETWEEN", "NOT BETWEEN",
})
_PATTERN_OPS = frozenset({"LIKE", "NOT LIKE", "ILIKE", "NOT ILIKE"})
_ORDER_OPS = frozenset({"<", ">", "<=", ">="})
#: The operand types an operator can be written with, where not all of them.
_OPERANDS = {
    "IN": ("reference",), "NOT IN": ("reference",), "IS": ("null",), "IS NOT": ("null",),
}
_CONDITION_KEYS = frozenset({"operation", "type", "value", "escape"})
_NUMBER_RE = re.compile(r"[+-]?(\d[\d_]*\.?[\d_]*|\.\d[\d_]*)(e[+-]?\d+)?", re.ASCII | re.IGNORECASE)
#: A date and something after it, which a cast to DATE drops without a word.
_DATE_AND_MORE_RE = re.compile(r"\s*[+-]?\d+([-/\\ ])\d{1,2}\1\d{1,2}(?!\d)(?P<more>.*)", re.ASCII | re.DOTALL)
_FRACTION_RE = re.compile(r"(:\d{1,2}\.\d{6})(\d+)", re.ASCII)


def _sanitize_column(col: str) -> str:
    """Validate and quote a column name used in RBAC filters."""
    if not _SAFE_COLUMN_RE.fullmatch(col.strip()):
        raise ValueError(f"Invalid column name in RBAC filter: {col!r}")
    return f'"{col}"'


def _sanitize_value(val: str) -> str:
    """Escape a string value for safe SQL embedding in RBAC filters."""
    # Replace single quotes with doubled single quotes (SQL standard escaping)
    escaped = str(val).replace("'", "''")
    # Block semicolons, comment markers, and other injection vectors
    if any(c in escaped for c in (";", "--", "/*", "*/")):
        raise ValueError(f"Disallowed characters in RBAC filter value: {val!r}")
    return escaped


def _sanitize_operation(op: str) -> str:
    """Validate a SQL operation used in RBAC filters."""
    normalized = op.strip().upper()
    if normalized not in _ALLOWED_OPS:
        raise ValueError(f"Invalid operation in RBAC filter: {op!r}")
    return normalized


def _check_condition(column, spec: dict) -> None:
    """Refuse a condition that says more than is written into the filter.

    What was not known was left out without a word, and the filter then let
    through what the rest of the condition was there to hide.
    """
    unknown = sorted(str(key) for key in spec.keys() - _CONDITION_KEYS)
    operation, val_type = _sanitize_operation(spec["operation"]), spec.get("type")
    if "escape" in spec and operation not in _PATTERN_OPS:
        unknown.append("escape")
    problem = None
    if unknown:
        problem = (f"has parts that are not understood: {unknown}. A condition is operation, type and value, "
                   f"with escape for LIKE and ILIKE, or a range alone")
    elif val_type == "value" and (spec["value"] is None or isinstance(spec["value"], (list, tuple, set, dict))):
        problem = "needs a text, a number or a boolean as its value. Use an OR group for several values"
    elif val_type == "null" and str(spec.get("value") or "null").lower() != "null":
        problem = "is of type null and has a value beside it"
    elif val_type == "value" and operation not in _PATTERN_OPS:
        # (The text of a whole number is never rounded to a column's type: it
        # is compared as text, or fails to be that type.)
        number = _number(spec["value"])
        whole = number is not None and number == number.to_integral_value()
        if number is not None and not (whole and isinstance(spec["value"], str)) and len(
                number.as_tuple().digits) > (38 if whole else 37):      # rounding up may add one
            problem = f"has a number of more than {38 if whole else 37} digits, which cannot be compared exactly"
    if problem is not None:
        _not_understood(column, problem)


def _not_understood(column, problem: str) -> None:
    problem = f"RBAC row filter on column {column!r} {problem}"
    if settings.SUPERTABLE_RBAC_STRICT_FILTERS:
        raise ValueError(problem)
    logger.warning(f"[rbac] {problem}. It is applied without that part (SUPERTABLE_RBAC_STRICT_FILTERS=false)")


def _render_operand(spec: dict, operation: str, column=_sanitize_column) -> str:
    """Render the right-hand side of a single RBAC filter comparison.

    There are exactly three operand types and each has exactly one rendering:

    * ``null``      → the SQL ``NULL`` keyword
    * ``value``     → a single-quoted, escaped string literal
    * ``reference`` → a **quoted identifier** (another column)

    Any other ``type`` is rejected.  The old ``else`` branch interpolated the
    operand *unquoted* for every non-``value`` type, which was a row-filter
    bypass (S6): ``{"amount": {"operation": ">", "type": "reference",
    "value": "0 OR 1=1"}}`` rendered as ``"amount" > 0 OR 1=1``, a tautology
    that removed the restriction instead of applying it.  ``_sanitize_value``
    did not catch it because the payload contains no quote, semicolon or
    comment marker — it is ordinary SQL, and the defect was that it was
    allowed to *be* SQL at all.

    ``BETWEEN`` has two operands and a condition has one: the SQL took the
    ``AND`` of the condition after it for its own, and that condition was
    lost.  It is refused, and so is every other operator beside an operand it
    cannot be written with.
    """
    val_type = spec.get("type")

    if operation in ("BETWEEN", "NOT BETWEEN"):
        raise ValueError(f"{operation} takes two values and a condition holds one. Use a range with >= and <=")
    if val_type in ("null", "value", "reference") and val_type not in _OPERANDS.get(operation, (val_type,)):
        raise ValueError(f"{operation} cannot be used with an operand of type {val_type!r} in RBAC filter. "
                         f"Use an OR group of = conditions for several values, and type 'null' with IS")

    escape_clause = ""
    if operation in _PATTERN_OPS and "escape" in spec:
        if not isinstance(spec["escape"], str) or len(spec["escape"]) > 1:
            raise ValueError(f"The escape of an RBAC filter has to be one character: {spec['escape']!r}")
        escape_clause = f" ESCAPE '{_sanitize_value(spec['escape'])}'"

    if val_type == "null":
        return "NULL"

    if val_type == "value":
        return f"'{_sanitize_value(spec['value'])}'{escape_clause}"

    if val_type == "reference":
        # A reference names another column, so it is validated and quoted the
        # same way the left-hand side is.
        return column(str(spec["value"])) + escape_clause

    raise ValueError(f"Invalid operand type in RBAC filter: {val_type!r}")


def _number(value):
    """*value* as a ``Decimal`` where it is a number, or the text of one."""
    if isinstance(value, bool):
        return None
    text = str(value).strip()
    if not _NUMBER_RE.fullmatch(text):
        return None
    try:
        return Decimal(text.replace("_", ""))
    except InvalidOperation:
        return None


def _held_exactly(number, decimals: int = 0):
    """A type that holds *number*, with *decimals* places or more, and the
    number written as that type."""
    _, digits, exponent = number.as_tuple()
    whole = max(len(digits) + exponent, 0)
    scale = max(-exponent, min(decimals, 38 - whole), 0)
    if whole + scale <= 38:
        kind, text = f"DECIMAL(38, {scale})", format(number, "f")
    else:
        kind, text = "DOUBLE", str(number)
    return kind, f"CAST('{text}' AS {kind})"


def _beside(left: str, operation: str, right: str, below: bool) -> str:
    """``left operation v`` where *v* is not *right* but next to it, with no
    value of *left* between the two: *right* is just below *v*, or above."""
    if operation in ("<", "<="):
        return f"{left} {'<=' if below else '<'} {right}"
    if operation in (">", ">="):
        return f"{left} {'>' if below else '>='} {right}"
    if operation == "=":
        return f"({left} < {right} AND {left} > {right})"
    return f"({left} <= {right} OR {left} > {right})"


def _comparison(column: str, operation: str, spec: dict, operand: str) -> str:
    """*column* compared with *operand*, as the predicate of one condition.

    A value is written as text and DuckDB turns it into the column's type.
    Where that type cannot hold it, it was rounded and the comparison made
    with another value: ``price <= '99.5'`` on a column of whole numbers read
    ``price <= 100``.  Which type the column has is known when the predicate
    is bound, so the predicate holds a choice that is settled then: a value
    that was rounded up or down is compared as what lies beside it, here
    ``price < 100``.  A FLOAT or DOUBLE column is compared with the nearest
    value it can hold, which is what writing the value into it stores.
    """
    plain = f"{column} {operation} {operand}"
    value = spec.get("value")
    if spec.get("type") != "value" or operation in _PATTERN_OPS:
        return plain
    is_text = f"typeof({column}) IN ('VARCHAR', 'JSON')"
    choices = []

    if isinstance(value, bool):
        choices.append((is_text, f"lower(CAST({column} AS VARCHAR)) {operation} '{str(value).lower()}'"))

    number = _number(value)
    if number is not None:
        if operation in _ORDER_OPS and not isinstance(value, str):
            # As text, '1000' comes before '500'.
            kind, literal = _held_exactly(number, decimals=18)
            choices.append((is_text, f"TRY_CAST({column} AS {kind}) {operation} {literal}"))
        if number != number.to_integral_value():
            kind, literal = _held_exactly(number)
            is_exact = f"typeof({column}) NOT IN ('FLOAT', 'DOUBLE')"
            held = f"TRY_CAST(CAST(TRY(cast_to_type({operand}, {column})) AS VARCHAR) AS {kind})"
            for sign, below in (("<", True), (">", False)):
                choices.append((f"{is_exact} AND {held} {sign} {literal}",
                                _beside(column, operation, operand, below)))

    dated = _DATE_AND_MORE_RE.fullmatch(str(value))
    if dated is not None and dated["more"].strip().upper() not in ("", "(BC)"):
        # DuckDB drops what is beyond a microsecond, and of a DATE the time.
        fraction = _FRACTION_RE.search(operand)
        cut = fraction is not None and fraction[2].strip("0") != ""
        literal = operand if fraction is None else operand.replace(fraction[0], fraction[1])

        def compared(left, right):
            return _beside(left, operation, right, below=True) if cut else f"{left} {operation} {right}"

        choices.append((f"typeof({column}) = 'DATE'",
                        compared(f"CAST({column} AS TIMESTAMP)", f"CAST({literal} AS TIMESTAMP)")))
        if cut:
            choices.append((f"typeof({column}) IN ('TIMESTAMP', 'TIMESTAMP WITH TIME ZONE')",
                            compared(column, literal)))

    if not choices:
        return plain
    return "CASE " + "".join(f"WHEN {when} THEN {then} " for when, then in choices) + f"ELSE {plain} END"


def format_column_list(columns):
    if columns == ["*"]:
        return "*"
    else:
        return ",".join(f'"{column}" as "{column}"' for column in columns)


class FilterBuilder():
    def __init__(self, table_name: str, columns: list, role_info: dict, *, resolve_identifier=None):
        self.resolve_identifier = resolve_identifier
        filters = role_info.get("filters", ["*"])
        self.filter_query = self.build_filter_query(table_name, columns, filters)

    def json_to_sql_clause(self, json_obj):
        return self._clause(json_obj)[0]

    def _column(self, name):
        if self.resolve_identifier is not None:
            name = self.resolve_identifier(name)
        return _sanitize_column(name)

    def _condition(self, name, spec) -> str:
        """The predicate of one condition on the column *name*."""
        safe_col = self._column(name)
        operation = _sanitize_operation(spec["operation"])
        _check_condition(name, spec)
        return _comparison(safe_col, operation, spec, _render_operand(spec, operation, self._column))

    @staticmethod
    def _all_of(parts):
        """*parts* joined with ``AND``; each is ``(text, is an OR at its top
        level)``.  Returns one such pair.

        ``AND`` binds tighter than ``OR``, so an ``OR`` group that stands
        beside another condition is put in parentheses as a whole.  It used
        to be joined as it was: the filters ``[{"OR": [a, b]}, c]``, and one
        dictionary holding ``OR`` and ``c``, were written ``(a) OR (b) AND
        c``, which is ``a OR (b AND c)``: every row of ``a`` was shown to the
        role whatever ``c`` said.  A group that stands alone is written as it
        was (``(a) OR (b)``), and so is every other text.
        """
        if len(parts) == 1:
            return parts[0]
        return " AND ".join(f"({text})" if is_or else text for text, is_or in parts), False

    def _clause(self, json_obj):
        """The predicate *json_obj* stands for, and whether that text is an
        ``OR`` at its top level (see ``_all_of``)."""
        if isinstance(json_obj, list):
            if not json_obj:
                raise ValueError("RBAC row filter has an empty list")
            return self._all_of([self._clause(item) for item in json_obj])
        elif isinstance(json_obj, dict):
            if not json_obj:
                raise ValueError("RBAC row filter has an empty object")
            clauses = []
            for key, val in json_obj.items():
                if key in ("AND", "OR"):
                    if not isinstance(val, list) or not val:
                        raise ValueError(f"RBAC row filter requires a nonempty {key} group")
                    nested = [f"({self.json_to_sql_clause(item)})" for item in val]
                    clauses.append((f" {key} ".join(nested), key == "OR" and len(nested) > 1))
                elif key == "NOT":
                    clauses.append((f"NOT ({self.json_to_sql_clause(val)})", False))
                elif not isinstance(val, dict):
                    raise ValueError("RBAC row filter requires an object for each column")
                elif "range" in val:
                    if not isinstance(val["range"], list) or not val["range"]:
                        raise ValueError("RBAC row filter requires a nonempty range")
                    beside = sorted(str(name) for name in val if name != "range")
                    if beside:
                        _not_understood(key, f"has {beside} beside its range. Write that as a condition of its own")
                    clauses.append((" AND ".join(self._condition(key, cond) for cond in val["range"]), False))
                else:
                    clauses.append((self._condition(key, val), False))
            return self._all_of(clauses)
        else:
            raise ValueError(f"RBAC row filter has a {type(json_obj).__name__} element without a condition")

    def build_filter_query(self, table_name, columns, filters):
        """Render the role's row filter into a ``SELECT … WHERE`` statement.

        ``["*"]`` — and an absent ``filters`` key, which defaults to it — is
        the one and only way to say "no row restriction".  Any *other* filter
        value is a configured policy, and a configured policy that renders to
        an empty predicate is a broken policy, not an unrestricted one: it
        raises rather than silently dropping the ``WHERE`` (S9).

        ``[{}]``, ``[{"AND": []}]``, ``[[]]``, ``[]`` and ``{}`` all rendered
        to ``""`` before, and an empty predicate string meant no view was
        built at all — a role-level row-security policy the operator believed
        was in force applied nothing, with no exception and no log line.
        """
        column_list = format_column_list(columns)

        if filters == ["*"]:
            where_clause = ""
        else:
            if isinstance(filters, list):
                # Legacy role editors may leave the default wildcard next
                # to a condition. Only the conditions restrict the view.
                filters = [item for item in filters if item != "*"]
            predicates = self.json_to_sql_clause(filters)
            if not predicates:
                raise ValueError(
                    f"RBAC row filter rendered to an empty predicate: {filters!r}. "
                    f"A configured filter must produce SQL; use ['*'] to mean "
                    f"unrestricted."
                )
            where_clause = f"\nWHERE {predicates}"

        return f"SELECT {column_list}\nFROM {table_name}{where_clause}"
