# route: supertable.odata.stream
"""``query_odata_sql_stream`` — the one read entry point the OData service needs.

The service owns the OData protocol: EDM types, entity identities, $metadata,
response serialisation, and the continuation position it hands back to clients.
None of that belongs here. What it cannot do for itself is read the lake — and
it must read it in a specific way:

  * as Arrow batches, streamed, never materialised. A page is bounded but the
    query behind it is not, and a server that buffers the whole result before
    trimming to a page has the memory profile of a full export per request.
  * bounded. ``max_total_rows`` stops the read once the page plus its
    look-ahead row exists, so a $top=10 against a billion rows costs a page.
  * cancellable and deadlined, because an HTTP client that disconnects must not
    leave a query running.
  * resumable from a keyset boundary, so page N+1 does not re-read pages 1..N.

KEYSET RESUMPTION, NOT OFFSET

The boundary the service passes is its own ORDER BY plus a row identity as the
final tiebreaker:

    {"order": [{"column": "name", "direction": "asc", "value": "..."}, ...],
     "row_identity": 41234}

which becomes the standard lexicographic keyset predicate

    (a > a0)
    OR (a = a0 AND b < b0)                     -- b is DESC
    OR (a = a0 AND b = b0 AND __rowid__ > r0)

Two things make this the only correct form. The identity tiebreaker is required
because ORDER BY columns are rarely unique, and without it a page boundary that
lands inside a run of equal values either repeats or drops rows. And the
comparison direction must follow each term's own direction, or a DESC column
silently pages backwards.

NULLS have no > or <, so a comparison alone never returns them: a feed sorted
NULLS LAST ended at the first page that began before them. Each order term
therefore says where its NULLs are sorted, with ``"nulls": "first"`` or
``"last"``, and the predicate places them:

    (b > b0 OR b IS NULL)                      -- after a value, NULLS LAST
    (b IS NULL AND __rowid__ > r0)             -- after a NULL, NULLS LAST
    (b IS NOT NULL) OR (b IS NULL AND ...)     -- after a NULL, NULLS FIRST

``query_odata_sql_stream`` reads the position from the ORDER BY of the query
for a term that does not say.
"""

from __future__ import annotations

import threading
import time
from datetime import date, datetime, time as time_of_day, timezone
from decimal import Decimal
from typing import Any, Dict, Iterator, List, Optional, Sequence, Tuple
from uuid import UUID

import numpy as np
import pyarrow as pa
import sqlglot
from sqlglot import exp

from supertable.config.defaults import logger
from supertable.odata.row_identity import ROWID_COLUMN
from supertable.utils.sql_read import limited

#: The service's internal name for the identity column. It renames on its side;
#: this is here so the contract is visible from the library too.
SERVICE_ROWID_ALIAS = "__supertable_odata_rowid__"


class ODataPolicyChanged(PermissionError):
    """Policy moved between the server's check and this read.

    A PermissionError subclass on purpose: the service already catches
    PermissionError to turn a mid-flight policy change into a continuation
    conflict rather than a 500.
    """


def _sql_identifier(value: Any) -> str:
    """Keep a service-supplied column name inside one quoted identifier."""
    return '"' + str(value).replace('"', '""') + '"'


def _sql_literal(value: Any) -> str:
    """Render a boundary value as a SQL literal.

    Only the types a sort key can actually hold. Anything else raises rather
    than being coerced — a boundary rendered wrong does not fail loudly, it
    silently returns the wrong page.
    """
    if isinstance(value, pa.Scalar):
        value = value.as_py()
    if value is None:
        raise ValueError(
            "continuation boundary contains NULL; a NULL sort value cannot be "
            "compared with > or < and would end the feed early. Give its order "
            "term \"nulls\": \"first\" or \"last\", as the query sorts them"
        )
    if isinstance(value, (bool, np.bool_)):
        return "TRUE" if value else "FALSE"
    if isinstance(value, (int, np.integer)):
        return str(int(value))
    if isinstance(value, (float, np.floating)):
        # Not the bare number: DuckDB reads 0.1234 as a DECIMAL, and its cast
        # to DOUBLE is one unit in the last place off for every ninth value,
        # so ``column = value`` missed the row the value came from.
        return f"CAST('{float(value)!r}' AS DOUBLE)"
    if isinstance(value, (bytes, bytearray, memoryview)):
        text = "".join(f"\\x{byte:02X}" for byte in bytes(value))
        return f"CAST('{text}' AS BLOB)"
    if isinstance(value, dict):
        return "{" + ", ".join(f"{_sql_literal(str(name))}: {_literal_inside(part)}" for name, part in value.items()) + "}"
    if isinstance(value, list):
        return "[" + ", ".join(map(_literal_inside, value)) + "]"
    if isinstance(value, Decimal) and value.is_finite():
        text = format(value, "f")
    elif isinstance(value, datetime) and value.tzinfo is not None:
        try:
            # The instant. An offset with seconds (a zone before 1900) has
            # more than one spelling.
            value = value.astimezone(timezone.utc)
        except (OverflowError, ValueError):
            pass
        text = str(value)
    elif isinstance(value, (str, date, time_of_day, UUID, np.datetime64)):
        text = str(value)
    else:
        raise ValueError(
            f"continuation boundary holds a {type(value).__name__} value, which "
            "has no SQL literal to compare with; order by a column of numbers, "
            "text, dates, times, booleans or bytes, or of lists or structs of "
            "numbers, text and booleans"
        )
    # A NUL ends the statement's text for DuckDB.
    return " || chr(0) || ".join(
        "'" + part.replace("'", "''") + "'" for part in text.split("\0"))


def _literal_inside(value: Any) -> str:
    """A part of a list or a struct. The text of a date there would be compared
    as text, and is refused; a NULL there has a place among the values."""
    if value is None:
        return "NULL"
    if isinstance(value, (bool, int, float, str, list, dict)):
        return _sql_literal(value)
    raise ValueError(
        f"continuation boundary holds a {type(value).__name__} value inside a list "
        "or a struct, which has no SQL literal to compare with there")


def _after_and_equal(term: Dict[str, Any]) -> Tuple[Optional[str], str]:
    """What holds for the rows after the boundary on one order term, and for
    the rows level with it. The first is None when no row can come after: the
    boundary is a NULL and NULLs come last."""
    column = str(term.get("column") or "").strip()
    if not column:
        raise ValueError("continuation boundary has an unnamed order term")
    direction = str(term.get("direction") or "asc").strip().lower()
    if direction not in ("asc", "desc"):
        raise ValueError(f"unknown sort direction {direction!r}")
    nulls = str(term.get("nulls") or "").strip().lower()
    if nulls not in ("", "first", "last"):
        raise ValueError(f"unknown position of NULLs {nulls!r}; say \"first\" or \"last\"")

    name, value = _sql_identifier(column), term.get("value")
    if isinstance(value, pa.Scalar):
        value = value.as_py()
    if value is None and nulls:
        return (f"{name} IS NOT NULL" if nulls == "first" else None), f"{name} IS NULL"
    literal = _sql_literal(value)
    after = f'{name} {">" if direction == "asc" else "<"} {literal}'
    if nulls == "last":
        after = f"({after} OR {name} IS NULL)"
    return after, f"{name} = {literal}"


def keyset_predicate(boundary: Optional[Dict[str, Any]]) -> Optional[str]:
    """Translate the service's continuation boundary into SQL.

    An order term without ``"nulls"`` is compared as if its column held no
    NULL, and is refused when the boundary's own value is one.

    Returns None for a first page — an always-true predicate would still be
    parsed and planned against every file's statistics for nothing.
    """
    if not boundary:
        return None

    terms: Sequence[Dict[str, Any]] = boundary.get("order") or []
    identity = boundary.get("row_identity")
    if identity is None:
        raise ValueError(
            "continuation boundary has no row_identity; ORDER BY columns are "
            "not unique, so a boundary without a tiebreaker repeats or drops "
            "rows at the page edge"
        )

    clauses: List[str] = []
    level: List[str] = []
    for term in terms:
        after, equal = _after_and_equal(term)
        if after is not None:
            clauses.append("(" + " AND ".join([*level, after]) + ")")
        level.append(equal)

    # Final tiebreaker: identical on every sort column, resume after the row.
    tail = f'{_sql_identifier(ROWID_COLUMN)} > {int(identity)}'
    clauses.append("(" + " AND ".join([*level, tail]) + ")")

    return " OR ".join(clauses)


def _with_null_positions(sql: str, boundary: Dict[str, Any]) -> Dict[str, Any]:
    """*boundary* with ``nulls`` on every order term, taken from the ORDER BY
    of *sql* for a term that does not say.

    Two kinds of term are left as they are. A null flag (``c IS NULL AS f``)
    is never NULL itself. And where the boundary holds such a flag of a column,
    the flag has placed that column's NULLs before the column is compared.
    """
    terms: Sequence[Dict[str, Any]] = boundary.get("order") or []
    if all(term.get("nulls") for term in terms):
        return boundary
    try:
        query = sqlglot.parse_one(sql, dialect=limited("duckdb"))
    except sqlglot.errors.SqlglotError:
        return boundary      # The reader refuses the statement, and says why.
    while isinstance(query, (exp.Subquery, exp.Select)) and not query.args.get("order"):
        # (...) and SELECT * FROM (...) keep the order of the query inside.
        source = query.args.get("from_") or query.args.get("from")
        inner = query if isinstance(query, exp.Subquery) else source.this if (
            source is not None and query.is_star and len(query.selects) == 1 and not query.args.get("joins")) else None
        if not isinstance(inner, exp.Subquery):
            break
        query = inner.this
    if not isinstance(query, exp.Query):
        return boundary

    def same(column, key) -> bool:
        """Whether two expressions are one: ``a`` is taken for ``t.a``, and
        ``u.a`` is not."""
        if isinstance(column, exp.Column) and isinstance(key, exp.Column) and not (column.table and key.table):
            return column.name.lower() == key.name.lower()
        return (column.sql(dialect=limited("duckdb"), identify=True).lower()
                == key.sql(dialect=limited("duckdb"), identify=True).lower())

    columns = list(query.selects)
    named = {column.alias_or_name.lower(): column.unalias() for column in columns}
    positions: Dict[str, str] = {}
    of_a_star: Dict[str, set] = {}
    order = query.args.get("order")
    for sorted_by in (order.expressions if order is not None else ()):
        key = sorted_by.this
        position = "first" if sorted_by.args.get("nulls_first") else "last"
        if isinstance(key, exp.Literal) and key.is_int and 0 < int(key.name) <= len(columns):
            names = {columns[int(key.name) - 1].alias_or_name.lower()}
        elif isinstance(key, exp.Column) and not key.table and key.name.lower() in named:
            names = {key.name.lower()}
        else:
            names = {name for name, column in named.items() if same(column, key)}
            if isinstance(key, exp.Column) and key.name.lower() not in named:
                of_a_star.setdefault(key.name.lower(), set()).add(position)
        for name in names:
            positions.setdefault(name, position)
    # Two tables of a join can each have a column of the name.
    positions.update((name, *found) for name, found in of_a_star.items() if len(found) == 1)

    def flagged(term) -> Optional[str]:
        column = named.get(str(term.get("column") or "").strip().lower())
        if isinstance(column, exp.Is) and isinstance(column.expression, exp.Null):
            return column.this.name.lower()
        return None

    flags = {flagged(term) for term in terms} - {None}
    placed = []
    for term in terms:
        column = str(term.get("column") or "").strip()
        if not (term.get("nulls") or flagged(term) is not None
                or (column.lower() in flags and term.get("value") is not None)):
            if column.lower() not in positions:
                raise ValueError(
                    f"continuation boundary orders by {column!r}, which the query's "
                    "ORDER BY does not name, or names in two tables, so where its NULLs come is not known. "
                    "Order the query by that column, or give the order term "
                    "\"nulls\": \"first\" or \"last\""
                )
            term = {**term, "nulls": positions[column.lower()]}
        placed.append(term)
    return {**boundary, "order": placed}


def _bounded_sql(sql: str, boundary: Optional[Dict[str, Any]],
                 max_total_rows: Optional[int]) -> str:
    """Wrap the service's SQL with the resume predicate and the row bound.

    Wrapped, never rewritten. The service builds its own query — with its own
    ORDER BY, projection and filters — and editing that text would mean parsing
    arbitrary SQL and would break the moment it contains a set operation or its
    own LIMIT.
    """
    predicate = keyset_predicate(_with_null_positions(sql, boundary) if boundary else None)
    if not predicate and not max_total_rows:
        return sql
    where = f"WHERE {predicate}" if predicate else ""
    limit = f"LIMIT {int(max_total_rows)}" if max_total_rows else ""
    return f"SELECT * FROM ({sql}) AS _odata_src {where} {limit}".strip()


class ODataStream:
    """Arrow batches for one page, plus the handle that must outlive them.

    Exposes ``schema``, iteration, and ``close`` — the three things the service
    uses. ``close`` is not optional: the underlying handle holds per-query views
    open on a shared DuckDB connection.

    An iteration that ends has handed over every row of the page, but for one
    case: the caller set its own ``cancel_event``. ``stopped_by`` says so. A
    page the deadline cut raises ``TimeoutError``: it holds fewer rows than were
    asked for, which is how the service recognises the last page of a feed.
    """

    def __init__(self, handle, *, cancel_event: Optional[threading.Event] = None,
                 deadline: Optional[float] = None,
                 max_total_rows: Optional[int] = None):
        self._handle = handle
        self._cancel = cancel_event
        self._deadline = deadline
        self._max_rows = max_total_rows
        self.rows_emitted = 0
        #: What ended the read before its last row: ``"cancelled"``,
        #: ``"deadline"``, or None.
        self.stopped_by: Optional[str] = None
        self._closed = False
        self._fetching = False
        self._timer: Optional[threading.Timer] = None

    @property
    def schema(self):
        return self._handle.schema

    def __iter__(self) -> Iterator[Any]:
        try:
            self._watch_deadline()
            batches = iter(self._handle.batches())
            while True:
                batch = self._fetch(batches)
                if batch is None:
                    break
                # Checked between batches, which is also the cancellation
                # granularity the caller controls via batch size.
                if self._cancel is not None and self._cancel.is_set():
                    logger.debug("[odata.stream] cancelled by caller")
                    self.stopped_by = "cancelled"
                    break
                if self._overdue():
                    raise self._timed_out()
                self.rows_emitted += batch.num_rows
                yield batch
                if self._max_rows and self.rows_emitted >= self._max_rows:
                    break
        finally:
            self.close()

    def _fetch(self, batches: Iterator[Any]) -> Optional[Any]:
        """The next batch, None after the last one."""
        self._fetching = True
        try:
            if self._overdue():
                # The timer ran out while the consumer held a batch. A result
                # that is read to its end by now still ends as complete.
                self._watch_deadline()
            return next(batches, None)
        except Exception as error:
            if self._overdue():
                raise self._timed_out() from error
            raise
        finally:
            self._fetching = False

    def _overdue(self) -> bool:
        return bool(self._deadline) and time.monotonic() >= self._deadline

    def _timed_out(self) -> TimeoutError:
        self.stopped_by = "deadline"
        return TimeoutError(
            f"the OData page was not read within timeout_sec: it is not complete, "
            f"{self.rows_emitted} rows of it were handed over"
        )

    def _watch_deadline(self) -> None:
        """Have a fetch that is under way at the deadline interrupted. The
        check between batches comes too late for a query that takes long to
        give its next one."""
        if self._deadline:
            self._timer = threading.Timer(
                max(0.0, self._deadline - time.monotonic()), self._interrupt_fetch)
            self._timer.daemon = True
            self._timer.start()

    def _interrupt_fetch(self) -> None:
        # Again until it has ended: an interrupt that arrives just before the
        # engine starts on the batch is lost.
        while self._fetching and not self._closed:
            try:
                self._handle.cancel("the OData page was not read within timeout_sec")
            except Exception:
                return
            time.sleep(0.05)

    def close(self) -> None:
        if self._closed:
            return
        self._closed = True
        if self._timer is not None:
            self._timer.cancel()
        try:
            self._handle.cancel()
        except Exception:
            pass
        try:
            self._handle.close()
        except Exception:
            pass


def query_odata_sql_stream(
    organization: str,
    super_name: str,
    sql: str,
    role_name: str,
    *,
    max_total_rows: Optional[int] = None,
    timeout_sec: Optional[float] = None,
    source: str = "odata",
    out: Optional[Dict[str, Any]] = None,
    cancel_event: Optional[threading.Event] = None,
    expected_effective_policy_fingerprint: Optional[str] = None,
    continuation_boundary: Optional[Dict[str, Any]] = None,
    engine: Any = None,
) -> ODataStream:
    """Stream one bounded OData page as Arrow batches.

    ``out`` is populated with ``role_policy_fingerprint``,
    ``effective_policy_fingerprint`` and ``selected_engine`` so the server can
    re-verify policy after the rows have been consumed.

    ``engine`` is the engine the policy is resolved for and the read runs on;
    None leaves the read to AUTO. A service that keys its entities on
    ``__rowid__`` names ``Engine.DUCKDB``: AUTO hands the read to an active
    Spark cluster whose size threshold admits it, and Spark's read does not
    carry the column.

    Raises :class:`ODataPolicyChanged` (a PermissionError) when
    ``expected_effective_policy_fingerprint`` no longer matches — checked
    BEFORE reading, so a revoked grant cannot leak a single row.

    ``timeout_sec`` counts from the moment the stream is open. Reading past it
    raises ``TimeoutError``. ``cancel_event`` ends the iteration without an
    error, for the caller who set it (``ODataStream.stopped_by``).

    The ORDER BY of ``sql`` has to end with ``__rowid__`` ascending, and each
    term of ``continuation_boundary`` names one of its columns. Where NULLs of
    that column come is read from the ORDER BY, unless the term says so itself
    (``"nulls": "first"`` or ``"last"``).

    Rows without a row id (written before row ids existed) are not there for
    the ``sql`` of a feed (``source`` "odata"): no page holds one, and no count
    or sum includes one. A reader that keys no row on its id names a ``source``
    of its own, as Core's MCP server does ("mcp"), and has every row.
    """
    from supertable.data_reader import DataReader
    from supertable.odata.policy import query_sql_policy_fingerprint

    fingerprints = query_sql_policy_fingerprint(
        organization, super_name, sql, role_name, engine=engine,
    )
    if (expected_effective_policy_fingerprint
            and fingerprints["effective_policy_fingerprint"]
            != expected_effective_policy_fingerprint):
        raise ODataPolicyChanged(
            "effective policy changed since the previous page was served"
        )

    if out is not None:
        out.update(fingerprints)

    paged_sql = _bounded_sql(sql, continuation_boundary, max_total_rows)
    reader = DataReader(super_name=super_name, organization=organization,
                        query=paged_sql, source=source)
    # Rows without a row id have no key and no place after a boundary: a feed
    # leaves them out where the table is read, and so of every page, bound and
    # count. A query or an export of another service must not lose them.
    handle = reader.stream(role_name=role_name, engine=engine,
                           expose_rowid=True, with_id_only=source == "odata")

    if out is not None:
        # The last entry is the actual execution; an earlier entry can be AUTO's
        # initial choice before a compatibility fallback.
        out["selected_engine"] = _engine_from_stats(
            getattr(reader, "plan_stats", None),
        ) or "unknown"

    deadline = (time.monotonic() + float(timeout_sec)) if timeout_sec else None
    return ODataStream(handle, cancel_event=cancel_event, deadline=deadline,
                       max_total_rows=max_total_rows)


def _engine_from_stats(plan_stats: Any) -> Optional[str]:
    for entry in reversed(getattr(plan_stats, "stats", None) or []):
        if isinstance(entry, dict) and "ENGINE" in entry:
            return str(entry["ENGINE"])
    return None
