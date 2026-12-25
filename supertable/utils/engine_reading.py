# route: supertable.utils.engine_reading
"""DuckDB's own reading of a query, and the query written back from it.

WHY THIS EXISTS

A query reaches the engine with its tables replaced by the views the reader
built.  Until 3.5.9 the text the engine was sent was SQLGlot's writing of
SQLGlot's reading of the query, and SQLGlot's DuckDB dialect is written to
carry a query from one dialect to another, not to give the same statement
back.  What came out was a different query often enough:

    d + INTERVAL 1 QUARTER       ->  d + (90 * INTERVAL '1' DAY)
    code ~ 'abc'                 ->  REGEXP_MATCHES(code, 'abc')     (any part)
    list_sort(l, 'DESC')         ->  ARRAY_SORT(l)                   (ascending)
    (n)!                         ->  NOT (n)
    n::INT8                      ->  CAST(n AS TINYINT)
    MAP {n: code}                ->  MAP {'n': code}

Every one of them ran, and answered.  A list of such constructs cannot be
kept: one in five queries of the read matrix is written back as something
DuckDB parses differently, nearly all of them harmlessly (``NULLS LAST``
dropped where it is the default, ``'day'`` written ``'DAY'``), and nothing
tells the harmless ones from the others but knowing what each function does.

So the engine is no longer sent SQLGlot's writing.  DuckDB is asked how it
reads the text (``json_serialize_sql``: its parser, nothing is run), the
tables in that parse tree are replaced, and DuckDB writes the tree back out
(``json_deserialize_sql``).  The statement that runs is the one DuckDB read,
with other table names.

WHAT IS JUDGED IS STILL WHAT RUNS

The read gate (``system_query.assert_read_only``) judges SQLGlot's reading,
and until now that reading, written out, was all the engine saw.  The engine
now runs its own reading, so its own reading is judged as well, here, by the
gate's rules:

  * one statement, a SELECT;
  * every relation it reads is a table the reader replaces with a view, a
    CTE of the query where DuckDB itself would find one, a subquery, VALUES,
    a row generator (``unnest``, ``range``, ...), or a PIVOT or an UNPIVOT of
    these: any other table function, and any kind of relation this module
    does not know, is refused;
  * every function it calls, wherever it stands, is put to the gate's own
    test (``system_query._refuse_function``).

And the two readings have to agree about the tables: the caller of
``EngineReading.write`` says which tables the query was planned and
authorized with, and DuckDB's reading has to name exactly those (see
``engine_common.rewrite_query_with_hashed_tables``).  A table only one of
them sees refuses the read.

WHAT IS WRITTEN IS CHECKED

DuckDB's writing of a tree is not always read back as that tree.  Three
kinds of constant are not: ``1e3`` is a DOUBLE, is written ``1000.0`` and
read back as a DECIMAL; ``1.`` is a DECIMAL(1,0), written ``1`` and read
back as an INTEGER; the TRUE of ``x IS TRUE`` is written ``true`` and read
back as a cast.  Those three are written as casts of a text, which DuckDB
reads back as it wrote them.

A fourth thing is not read back as it was written, and is left as DuckDB
writes it: a VALUES list.  To DuckDB ``VALUES (1), (2)`` is ``SELECT * FROM``
that list, it writes the list as ``(VALUES (1), (2)) AS valueslist``, and it
reads that back as a subquery around the list: the same rows under the same
name, one ``SELECT *`` further in.  The two trees are compared with such a
subquery taken for the list it holds (``_values_as_they_are``), and with
nothing else taken for anything else.

For everything else the writing is parsed again and compared with the tree it
was written from.  Where they differ, SQLGlot's writing of the query is tried
in its place, and taken only if DuckDB reads it as the very tree the query
has, tables replaced: the same comparison, so nothing is sent that DuckDB
does not read as the query.  If that fails too the query is REFUSED, with an
error that says so.  A query that cannot be written faithfully is not
answered.

A COLUMN WITHOUT AN ALIAS

DuckDB names a column that has no alias after its expression, as it writes
the expression of the statement it runs.  That statement is DuckDB's writing
of the query, so such a column is called what DuckDB calls it there: for
nearly every expression the name the query itself would give
(``count_star()``, ``(k + 1)``, ``upper(s)``; SQLGlot's writing gave
``(NOT (k IS NULL))`` for ``k IS NOT NULL``), and for a few another one.  The
casts above show (``1e3`` is ``CAST('1000.0' AS "DOUBLE")``), the cast DuckDB
puts inside ``INTERVAL 1 DAY`` has its type in quotes, and a bare ``NUMERIC``
has its width.  The name DuckDB's parser gives the query's own text is not to
be had without running that text, and nothing here runs it.  A column that
has to be called something is given an alias, as ever.

WHAT ELSE THE READING IS USED FOR

The columns a table's view is narrowed to are chosen from SQLGlot's reading
(``sql_parser.SQLParser``), and a name left out of a view is not an error
there: DuckDB looks for it in the next table, and finds another column of the
same name in the outer query.  This module gives the parser two things that
make the narrowing safe whatever it understood of the query:

  * ``names``: every name DuckDB reads in the place of a column and that
    could be a column of any table: one written without a table
    (``status``), and the parts of one whose first part names no table of the
    query (``st.a``: a field of a struct).  And ``names_of``: for a name that
    does stand for a table or a subquery of the query (``o`` in ``o.id``),
    the columns asked of it.  A view shows each of ``names``, and each of
    the names asked of its own table, that the table's files hold: so a name
    is bound to the table it would be bound to with every column there.

    ``o`` itself could be a column too, a struct with a field ``id``, of a
    table DuckDB looks in before it comes to what the query calls ``o``, so
    it is one of ``names``.  Except where DuckDB looks in ``o`` first: the
    name is written in the SELECT whose own FROM names a table ``o``, and
    nothing else in the query is called that.  Then ``id`` is a column the
    table is asked for by name (``EngineTable.asks``): a table that lacks it
    refuses the read, and no view is asked for a column called ``o``.  The
    names a view is asked for are part of what it is, and a view of one
    table's files is kept and shared by the queries that read it alike; the
    alias a query happens to give a table must not make it another view.
    Nor must the name of a result's column in ORDER BY (``ORDER BY total``
    where the SELECT list gives a ``total``): that is the result's column
    whatever the tables hold, and is none of ``names``.
  * the tables whose every column the query depends on: a star in any SELECT
    (``*``, ``t.*``, ``COLUMNS(...)``, ``* EXCLUDE``), a NATURAL join, a row
    read as a whole (``SELECT t FROM t``), columns renamed by position
    (``FROM t AS x(a, b)``).  Their views are not narrowed.

And one thing for the files a read is spared (``SQLParser.
get_predicate_constraints``): ``conditions``, every condition of a WHERE as
DuckDB reads it.  A file is ruled out by a condition SQLGlot read in the
query, and the statement that runs is DuckDB's reading.  Where the two read a
condition differently (``s = E'a\\tb'`` is a tab to one and a backslash to
the other) the file ruled out is not the one the statement has no row in.  So
a condition rules a file out only when DuckDB reads SQLGlot's writing of it
(``condition_as_read``) as it reads a condition of the query itself.
"""

from __future__ import annotations

import copy
import functools
import hashlib
import json
import re
import math
import os
import secrets
import threading
from dataclasses import dataclass
from datetime import date, timedelta
from typing import Any, Dict, FrozenSet, List, Optional, Sequence, Set, Tuple

from supertable.system_query import (
    _LATERAL_ROW_GENERATORS,
    _refuse_function as _gate_refuses_function,
)
from supertable.utils.engine_hazards import is_a_hazard, refuse_a_hazard
from supertable.utils.helper import fold_column_name


class EngineReadingError(ValueError):
    """The engine's reading of a query could not be had, or could not be
    written back as the same query.  The read is refused."""


#: Query nodes of DuckDB's parse tree.
_QUERY_NODES = frozenset({
    "SELECT_NODE", "SET_OPERATION_NODE", "RECURSIVE_CTE_NODE", "CTE_NODE",
})

#: The kinds of relation a FROM clause can hold, as DuckDB names them.  Only
#: the first group is admitted; the rest are named so that one met where this
#: module does not expect a relation is noticed.
_ADMITTED_RELATIONS = frozenset({
    "BASE_TABLE", "JOIN", "SUBQUERY", "TABLE_FUNCTION", "EXPRESSION_LIST",
    "EMPTY", "EMPTY_FROM", "PIVOT",
})
_RELATIONS = _ADMITTED_RELATIONS | frozenset({
    "SHOW_REF", "COLUMN_DATA", "DELIM_GET", "BOUND_TABLE_REF", "CTE",
})

#: The most columns of values a PIVOT may make for DuckDB to answer it with
#: one filtered aggregate each (``init_connection`` sets it).  A larger one it
#: answers from a list of the values by the bytes of their text, where every
#: other comparison of the reader takes ``N`` and ``n`` for one: the rows of
#: either spelling could be in no column.  So could those of a 0.0 in a FLOAT
#: column that holds a -0.0 too: they are one group there, and it has one text.
PIVOT_BY_FILTERS = 100

#: Expression classes whose meaning does not depend on which columns a table
#: has.  An expression of any other class is one this module does not know:
#: no view of the query is narrowed then (nothing is refused for it: what an
#: expression calls is judged by name, whatever its class).
_KNOWN_EXPRESSIONS = frozenset({
    "BETWEEN", "CASE", "CAST", "COLLATE", "COLUMN_REF", "COMPARISON",
    "CONJUNCTION", "CONSTANT", "DEFAULT", "FUNCTION", "LAMBDA", "LAMBDA_REF",
    "OPERATOR", "PARAMETER", "STAR", "SUBQUERY", "WINDOW", "TYPE",
    "POSITIONAL_REFERENCE",
})

#: Longest query text whose reading is remembered.  A query with a
#: thousand-value IN list is read again each time rather than kept.
_REMEMBERED_CHARS = 20_000

# The whole tree, with every field: ``json_deserialize_sql`` refuses a tree
# that leaves out the fields ``skip_default`` and ``skip_empty`` drop.
_READ = "SELECT json_serialize_sql(?::VARCHAR)"
_WRITE = (
    "SELECT written, json_serialize_sql(written) "
    "FROM (SELECT json_deserialize_sql(?::JSON) AS written)"
)

_REFUSED = "it is refused rather than answered wrongly"

#: A name as DuckDB compares names: the letters A to Z without regard to
#: case, every other character as it is.  ``Straße`` is ``STRAßE`` to it and
#: is not ``STRASSE``; ``É`` is not ``é``.  Two names are one to DuckDB
#: exactly when this gives one text.  It is what the writer folds the names
#: of columns with (``helper.fold_column_name``), under the name it has
#: here because DuckDB compares the names of tables and of aliases the same
#: way, and those are folded with it too.
#:
#: Python's ``lower`` and ``casefold`` make more names one than DuckDB does
#: (``É`` and ``é``, ``ß`` and ``ss``).  A name that was taken for a column
#: a view already shows was left out of the view, and looked for elsewhere.
name_as_compared = fold_column_name


@dataclass(frozen=True)
class EngineTable:
    """One table DuckDB reads in a query, as it is written there."""

    #: The name written before the table's, ``""`` when there is none.
    schema: str
    #: The table's name as written.
    name: str
    #: The alias as written, ``""`` when there is none.
    alias: str
    #: DuckDB finds a CTE of the query under this name where it stands.
    is_cte: bool
    #: The query depends on every column of the table (see the module text).
    all_columns: bool
    #: What stands for the table's name in ``EngineReading.template``: one
    #: for all the tables the query writes alike.
    placeholder: str
    #: The columns the query asks of this very table: ``x`` of every ``q.x``
    #: written in the SELECT whose own FROM names this table ``q``, where
    #: nothing else in the query goes by that name.  DuckDB looks for such a
    #: column in this table before anywhere else, so the table has to have
    #: it: a reader lists these by name, and a table that lacks one refuses
    #: the read (where DuckDB would go on to look for a struct called ``q``).
    #: As DuckDB compares names.
    asks: FrozenSet[str] = frozenset()

    @property
    def written(self) -> Tuple[str, str, str]:
        return (self.schema, self.name, self.alias)


@dataclass(frozen=True)
class EngineSelect:
    """Direct tables and admissible WHERE evidence of one SELECT."""
    tables: Tuple[Tuple[str, str, str], ...]
    alone: bool
    bounded: FrozenSet[Tuple[str, str, str]]
    conditions: FrozenSet[str]


@dataclass(frozen=True)
class EngineReading:
    """What DuckDB reads in a query, and the query written back by DuckDB with
    a placeholder for each table."""

    template: str
    tables: Tuple[EngineTable, ...]
    #: Every name DuckDB reads in the place of a column that could be a
    #: column of any table of the query, as DuckDB compares names
    #: (``name_as_compared``).
    names: FrozenSet[str]
    #: For what stands for a table in the query (an alias, or a table's
    #: name): the columns the query asks of it.  Both as DuckDB compares
    #: names.
    names_of: Tuple[Tuple[str, FrozenSet[str]], ...] = ()
    #: Every condition of a WHERE of the query (what AND joins there), as
    #: DuckDB reads it: see ``condition_as_read``.
    conditions: FrozenSet[str] = frozenset()
    #: Something in the query is, or may give, a value with a zone (see
    #: "A value with a zone").  ``True`` for a reading that does not say.
    may_hold_a_zone: bool = True
    makes_date: bool = False
    #: The query holds an IS [NOT] DISTINCT FROM comparison (IS [NOT] TRUE
    #: and IS [NOT] FALSE are such) and an OR, a NOT or a WITH query: see "A
    #: comparison decided wrongly from a column's bounds".  ``True`` for a
    #: reading that does not say.
    distinct_beside_or: bool = True
    counts_rows_only: bool = False
    row_policy_limit: Optional[int] = None
    selects: Tuple[EngineSelect, ...] = ()
    original_relations: bool = False
    quantified_operands: tuple = ()
    #: For each of ``quantified_operands``, what is known of its two sides
    #: without binding the query.  Of the left side: ``True`` where it has no
    #: zone; ``(tables, name)`` where it is the column *name* of one of
    #: *tables* (as the query writes them) if one of them shows one of that
    #: name; ``None`` where nothing is known.  Of the right: whether it is a
    #: constant or cast with no local time, or (table, names) for plain columns.
    quantified_sides: tuple = ()
    unsafe_optimizers: FrozenSet[str] = frozenset()
    #: The columns the query sorts by to keep the first rows of something, or
    #: None when DuckDB can answer it wrongly whatever their types: see "The
    #: first rows, or the first rows of each group".
    first_rows_sorted_by: Optional[FrozenSet[str]] = frozenset()
    #: In a query with a PIVOT, which names are asked of its stored tables:
    #: see ``_Walk.names_of_stored_tables``.
    names_of_stored_tables: Optional[Tuple[FrozenSet[str], FrozenSet[str]]] = None

    def names_for(self, alias_or_name: str) -> FrozenSet[str]:
        """Every name that could be a column of the table the query knows
        as *alias_or_name*."""
        wanted = name_as_compared(alias_or_name)
        for known, names in self.names_of:
            if known == wanted:
                return self.names | names
        return self.names

    def write(self, names: Sequence[Optional[str]]) -> str:
        """The statement for the engine: *names* gives, for each of
        ``tables`` in order, what it is read as (``None`` for a CTE, which is
        left as it is)."""
        if self.original_relations:
            raise EngineReadingError("An unnamed subquery projection needs the query's original relation names")
        if len(names) != len(self.tables):
            raise EngineReadingError(
                "the engine reads other tables in this query than it was "
                f"planned with; {_REFUSED}")
        placed: Dict[str, str] = {}
        for table, name in zip(self.tables, names):
            if table.is_cte:
                continue
            if not name:
                raise ValueError(
                    f"table '{table.name}' is not one this query was "
                    f"authorized to read")
            # Tables written alike share a placeholder, and a view.
            if placed.setdefault(table.placeholder, name) != name:
                raise EngineReadingError(
                    f"table '{table.name}' is read as two views where the "
                    f"query writes it one way; {_REFUSED}")
        text = self.template
        for placeholder, name in placed.items():
            text = text.replace(placeholder, _identifier(name))
        return text


def _identifier(name: str) -> str:
    """*name* as an identifier DuckDB reads as that name."""
    text = str(name)
    if text and (text[0].isalpha() or text[0] == "_") and text.isascii() and all(
            c.isalnum() or c == "_" for c in text) and text == text.lower():
        return text
    return '"' + text.replace('"', '""') + '"'


# ---------------------------------------------------------------------------
# Asking DuckDB
# ---------------------------------------------------------------------------

#: How many statements are parsed at a time.  A parse takes about a
#: millisecond and a query's is kept (``_read``), so a few are plenty; the
#: bound is what keeps a thousand reader threads from making a thousand
#: connections.
_CONNECTIONS = 4

_FREE = threading.Condition()
_STATE: Dict[str, Any] = {"pid": None, "con": None, "idle": [], "made": 0, "made_of": 0}
#: Told apart from anything a query could hold: made anew in every process.
_NONCE = secrets.token_hex(6)

# The connections of the processes this one was forked from, kept so that
# nothing of them is closed or collected here (``_start_anew_after_a_fork``).
_INHERITED: List[Any] = []


def _start_anew_after_a_fork() -> None:
    """After a fork, in the child: no connection, and locks nobody holds.

    The parent's database is not the child's to use: its engine threads did
    not come along.  Nor is it the child's to close: letting the parent's
    connection go in the child ends the process (a segmentation fault, or a
    wait that never ends).  So it is kept as it is, for good, and the child
    makes a database of its own when it first needs one.  A lock another
    thread held at the moment of the fork stays held for ever, so the locks
    are made anew as well.
    """
    global _FREE, _CONDITIONS_LOCK, _PATTERNS_LOCK
    _INHERITED.append((_STATE.get("con"), list(_STATE.get("idle") or [])))
    _FREE = threading.Condition()
    _CONDITIONS_LOCK = threading.Lock()
    _PATTERNS_LOCK = threading.Lock()
    _STATE.update(pid=None, con=None, idle=[], made=0,
                  made_of=_STATE["made_of"] + 1)


if hasattr(os, "register_at_fork"):  # pragma: no branch - always true on POSIX
    os.register_at_fork(after_in_child=_start_anew_after_a_fork)


def _borrow():
    """A connection that parses and writes statements and runs none of them.

    One in-memory database for the process, made on first use, and up to
    ``_CONNECTIONS`` cursors of it, handed out one to a caller.  It holds no
    table, view or secret, and the text it is handed is only ever a
    parameter.
    """
    with _FREE:
        while True:
            pid = os.getpid()
            if _STATE["con"] is not None and _STATE["pid"] != pid:
                # A fork the hook above was not told of: the same, here.
                _INHERITED.append((_STATE["con"], list(_STATE["idle"])))
                _STATE.update(pid=None, con=None, idle=[], made=0,
                              made_of=_STATE["made_of"] + 1)
            if _STATE["con"] is None:
                import duckdb

                con = duckdb.connect()
                for setting in ("SET autoinstall_known_extensions=false",
                                "SET enable_external_access=false"):
                    try:
                        # A missing extension is an error here, never a download.
                        con.execute(setting)
                    except Exception:
                        pass
                _STATE.update(pid=pid, con=con, idle=[], made=0,
                              made_of=_STATE["made_of"] + 1)
            if _STATE["idle"]:
                return _STATE["idle"].pop(), _STATE["made_of"]
            if _STATE["made"] < _CONNECTIONS:
                _STATE["made"] += 1
                return _STATE["con"].cursor(), _STATE["made_of"]
            _FREE.wait()


def _give_back(cursor, made_of: int, usable: bool) -> None:
    """Hand *cursor* back.  One of a database that has been let go since
    (``made_of`` is no longer the database's) is closed, not kept."""
    with _FREE:
        current = _STATE["con"] is not None and _STATE["made_of"] == made_of
        if usable and current and _STATE["pid"] == os.getpid():
            _STATE["idle"].append(cursor)
        else:
            if current:
                _STATE["made"] = max(0, _STATE["made"] - 1)
            try:
                cursor.close()
            except Exception:
                pass
        _FREE.notify()


def _ask(statement: str, *parameters: str) -> Tuple[Any, ...]:
    cursor, made_of = _borrow()
    usable = True
    try:
        return cursor.execute(statement, list(parameters)).fetchone()
    except Exception:
        # A statement DuckDB refuses leaves the connection as it was.  One
        # that no longer answers is let go, and the next question is put to
        # another.
        try:
            cursor.execute("SELECT 1").fetchone()
        except Exception:
            usable = False
        raise
    finally:
        _give_back(cursor, made_of, usable)


def offsets_of_zone(name: str, year: int) -> Tuple[date, Tuple[timedelta, ...]]:
    """Offsets DuckDB uses at midnight across a zone's calendar year."""
    first = date(year - 1, 12, 31) if year > 1 else date.min
    last = date(year + 1, 1, 1) if year < date.max.year else date.max
    offsets, = _ask(
        "SELECT list(epoch_us(day) - epoch_us(timezone(?::VARCHAR, day)) ORDER BY day) "
        "FROM generate_series(?::TIMESTAMP, ?::TIMESTAMP, INTERVAL 1 DAY) dates(day)",
        name, first.isoformat(), last.isoformat(),
    )
    return first, tuple(timedelta(microseconds=offset) for offset in offsets)


def reset_engine_reading() -> None:
    """Forget every reading and let the parsing connections go (tests).

    Nothing is closed here: a cursor that is out is closed when it is handed
    back (``_give_back``), and the database goes with the last of them.
    """
    _read.cache_clear()
    with _CONDITIONS_LOCK:
        _CONDITIONS.clear()
        _ZONE_OF_CONDITIONS.clear()
        _DISTINCT_OF_CONDITIONS.clear()
    with _FREE:
        _STATE.update(pid=None, con=None, idle=[], made=0,
                      made_of=_STATE["made_of"] + 1)
        _FREE.notify_all()


def _statement_of(document_text: Any, what: str) -> Dict[str, Any]:
    """The one statement of a document ``json_serialize_sql`` gave."""
    try:
        document = json.loads(document_text)
    except Exception as e:
        # A number JSON cannot hold (1e400 is written ``inf``).
        raise EngineReadingError(
            f"DuckDB's reading of {what} could not be taken in "
            f"({type(e).__name__}); {_REFUSED}") from None
    if not isinstance(document, dict):
        raise EngineReadingError(f"DuckDB gave no reading of {what}; {_REFUSED}")
    if document.get("error"):
        message = str(document.get("error_message") or "").strip() or "no reason given"
        if str(document.get("error_type") or "").casefold() == "parser":
            raise EngineReadingError(f"DuckDB cannot read {what}: {message}")
        if message.startswith("Only SELECT"):
            # A PIVOT that looks its values up is several statements to it.
            message += " A PIVOT has to name its values: PIVOT (... FOR column IN ('a', 'b'))."
        raise EngineReadingError(
            f"DuckDB gives no reading of {what}: {message}")
    statements = document.get("statements")
    if not isinstance(statements, list) or len(statements) != 1 or not isinstance(
            statements[0], dict):
        raise EngineReadingError(
            "only a single statement may be submitted; DuckDB reads "
            f"{len(statements) if isinstance(statements, list) else 'none'} in {what}")
    return statements[0]


def _without_locations(node: Any) -> Any:
    if isinstance(node, dict):
        return {key: _without_locations(value)
                for key, value in node.items() if key != "query_location"}
    if isinstance(node, list):
        return [_without_locations(value) for value in node]
    return node


def _first_difference(a: Any, b: Any, path: str = "") -> Optional[str]:
    """Where two trees first differ, for the error that refuses the query."""
    if type(a) is not type(b):
        return path or "the statement"
    if isinstance(a, dict):
        for key in sorted(set(a) | set(b)):
            if key not in a or key not in b:
                return f"{path}.{key}" if path else key
            found = _first_difference(a[key], b[key], f"{path}.{key}" if path else key)
            if found:
                return found
        return None
    if isinstance(a, list):
        if len(a) != len(b):
            return path or "the statement"
        for position, (x, y) in enumerate(zip(a, b)):
            found = _first_difference(x, y, f"{path}[{position}]")
            if found:
                return found
        return None
    return None if a == b else (path or "the statement")


# ---------------------------------------------------------------------------
# Conditions, as DuckDB reads them
# ---------------------------------------------------------------------------

def _without_decimal_widths(node: Any) -> Any:
    """*node* with every DECIMAL constant held by its value and its scale.

    ``.5`` is a DECIMAL(1,1) to DuckDB and ``0.5``, which is how SQLGlot
    writes it, a DECIMAL(2,1): one number, written with and without the
    zero.  A file is ruled out by the number (``SQLParser`` takes it from the
    text, exactly), so the two are one condition.
    """
    if isinstance(node, list):
        return [_without_decimal_widths(item) for item in node]
    if not isinstance(node, dict):
        return node
    out = {key: _without_decimal_widths(value) for key, value in node.items()}
    kind = out.get("type")
    info = kind.get("type_info") if isinstance(kind, dict) else None
    if (isinstance(kind, dict) and kind.get("id") == "DECIMAL" and isinstance(info, dict)
            and "is_null" in out and "width" in info):
        out["type"] = dict(kind, type_info=dict(info, width=None))
    return out


def _digest(node: Any) -> str:
    """One text for a condition's parse tree, whatever its place in the
    query and however its numbers are written."""
    canonical = json.dumps(_without_decimal_widths(_without_locations(node)),
                           sort_keys=True, separators=(",", ":"), default=str)
    return hashlib.sha1(canonical.encode("utf-8")).hexdigest()


def _where_digests(where: Any) -> FrozenSet[str]:
    """Digest this SELECT's WHERE, split only at its top-level ANDs."""
    found = set()
    pending = [where]
    while pending:
        condition = pending.pop()
        if not isinstance(condition, dict):
            continue
        if condition.get("class") == "CONJUNCTION" and condition.get("type") == "CONJUNCTION_AND":
            pending.extend(condition.get("children") or [])
        else:
            found.add(_digest(condition))
    return frozenset(found)


#: text of a condition -> DuckDB's reading of it (``None``: not one
#: expression).  Kept for the process, the oldest let go past the bound.
_CONDITIONS: Dict[str, Optional[str]] = {}
_CONDITIONS_LOCK = threading.Lock()
_CONDITIONS_KEPT = 8192


def conditions_as_read(texts: Sequence[str]) -> List[Optional[str]]:
    """DuckDB's reading of each condition of *texts*, as ``EngineReading.
    conditions`` holds the conditions of a query; ``None`` for a text DuckDB
    does not read as one expression.

    Nothing is run: each text is parsed as the one column of a SELECT that
    has nothing else.  Those not read before are read in one call.
    """
    wanted = [text if isinstance(text, str) else "" for text in texts]
    with _CONDITIONS_LOCK:
        known = {text: _CONDITIONS[text] for text in wanted if text in _CONDITIONS}
    unread = [text for text in dict.fromkeys(wanted) if text.strip() and text not in known]
    if unread:
        try:
            answered = _ask(
                "SELECT " + ", ".join(["json_serialize_sql(?::VARCHAR)"] * len(unread)),
                *[f"SELECT ({text})" for text in unread])
        except Exception:
            answered = [None] * len(unread)
        read = {text: _condition_of(document) for text, document in zip(unread, answered)}
        known.update(read)
        with _CONDITIONS_LOCK:
            for text, digest in read.items():
                if len(text) <= _REMEMBERED_CHARS:
                    _CONDITIONS[text] = digest
            while len(_CONDITIONS) > _CONDITIONS_KEPT:
                _CONDITIONS.pop(next(iter(_CONDITIONS)))
    return [known.get(text) for text in wanted]


def condition_as_read(text: str) -> Optional[str]:
    """``conditions_as_read`` for one condition."""
    return conditions_as_read([text])[0]


def _condition_of(document: Any) -> Optional[str]:
    """The digest of the one expression a ``SELECT (<text>)`` was parsed to."""
    if document is None:
        return None
    try:
        statement = _statement_of(document, "a condition")
    except Exception:
        return None
    node = statement.get("node")
    if not isinstance(node, dict) or node.get("type") != "SELECT_NODE":
        return None
    items = node.get("select_list")
    source = node.get("from_table")
    if (not isinstance(items, list) or len(items) != 1 or not isinstance(items[0], dict)
            or items[0].get("alias")
            or not isinstance(source, dict) or source.get("type") != "EMPTY"
            or node.get("where_clause") is not None or node.get("modifiers")
            or node.get("group_expressions") or node.get("having") is not None
            or node.get("qualify") is not None):
        return None
    return _digest(items[0])


# ---------------------------------------------------------------------------
# A value with a zone
# ---------------------------------------------------------------------------
# DuckDB decides a comparison of a DATE column with a TIMESTAMP WITH TIME
# ZONE from the column's least and greatest value where it can, and takes a
# date's midnight for midnight in UTC there, while row by row it takes it
# for midnight in the session's zone (1.5.5; an in-memory table does it as a
# Parquet file does).  A reader in another zone than UTC keeps the column's
# bounds from such a comparison (``engine_common.files_read``), which costs
# the read what the bounds are otherwise good for.  So it does that only for
# a query that can hold such a value, and this says which can.
#
# A value with a zone comes into a query by one of four ways, and from there
# through anything (a CASE, a subquery, arithmetic):
#
#   * a cast to a type with a zone, which is also how a typed constant is
#     read (TIMESTAMPTZ '...');
#   * a function that gives one without being handed one (now(),
#     to_timestamp(), AT TIME ZONE): by the engine's own list of its
#     functions, and by the names below whatever that list says;
#   * CURRENT_TIMESTAMP, which is read as a column and taken for the
#     function where no table has a column of that name;
#   * a column that has one.  That is not seen here: the reader knows the
#     columns of its tables.
#
# What is not understood is taken to hold one: a cast to a type that has only
# a name here, a value handed in, an expression of a class this module does
# not know.  Erring that way costs a read some speed.

_ZONED_FUNCTIONS_BY_NAME = frozenset({
    "now", "get_current_timestamp", "transaction_timestamp", "current_timestamp",
    "get_current_time", "current_time", "to_timestamp", "make_timestamptz",
    "timezone", "strptime", "try_strptime", "uuid_extract_timestamp",
    "ago", "pg_conf_load_time", "pg_postmaster_start_time",
    "json_transform", "json_transform_strict", "from_json", "from_json_strict",
})
#: Read as a column, and taken for the function when no table has one.
_ZONED_WHEN_NO_COLUMN = frozenset({"current_timestamp", "current_time"})
_ZONED_FUNCTIONS: Optional[FrozenSet[str]] = None

_ASK_FOR_ZONED_FUNCTIONS = (
    "SELECT list(DISTINCT lower(function_name)) FROM duckdb_functions() "
    "WHERE (return_type LIKE '%WITH TIME ZONE%' AND NOT list_contains("
    "list_transform(parameter_types, x -> x LIKE '%WITH TIME ZONE%'), true)) "
    "OR (function_type = 'macro' AND "
    "regexp_matches(lower(macro_definition), 'current_timestamp|now\\(\\)|timestamptz'))"
)


def _zoned_functions() -> FrozenSet[str]:
    """The functions that give a value with a zone without being handed
    one, by name in lower case: those named above, and those the engine
    lists as such."""
    global _ZONED_FUNCTIONS
    known = _ZONED_FUNCTIONS
    if known is None:
        names = set(_ZONED_FUNCTIONS_BY_NAME)
        try:
            listed = _ask(_ASK_FOR_ZONED_FUNCTIONS)[0]
            names.update(str(name).casefold() for name in (listed or []) if name)
        except Exception:                                  # pragma: no cover
            pass                              # the names above are what is known
        known = _ZONED_FUNCTIONS = frozenset(names)
    return known


def _names_a_zone(type_node: Any) -> bool:
    """Whether a type of the tree has a zone, anywhere in it, or is a type
    this module has only the name of."""
    if isinstance(type_node, list):
        return any(_names_a_zone(item) for item in type_node)
    if not isinstance(type_node, dict):
        return False
    kind = type_node.get("id")
    if isinstance(kind, str) and ("WITH TIME ZONE" in kind or kind in ("UNBOUND", "USER", "ANY")):
        return True
    return any(_names_a_zone(value) for value in type_node.values())


def _may_hold_a_zone(node: Any, functions: FrozenSet[str]) -> bool:
    """Whether something under *node* is, or may give, a value with a zone."""
    if isinstance(node, list):
        return any(_may_hold_a_zone(item, functions) for item in node)
    if not isinstance(node, dict):
        return False
    expression = node.get("class")
    name = node.get("function_name")
    if isinstance(name, str) and name.casefold() in functions:
        return True
    if expression == "CAST":
        if _names_a_zone(node.get("cast_type")):
            return True
    elif expression == "CONSTANT":
        value = node.get("value")
        if isinstance(value, dict) and _names_a_zone(value.get("type")):
            return True
    elif expression == "COLUMN_REF":
        parts = node.get("column_names") or []
        if (len(parts) == 1 and isinstance(parts[0], str)
                and parts[0].casefold() in _ZONED_WHEN_NO_COLUMN):
            return True
    elif expression in ("PARAMETER", "TYPE"):
        return True                           # a value handed in; a type as a value
    elif expression is not None and expression not in _KNOWN_EXPRESSIONS:
        return True
    return any(_may_hold_a_zone(value, functions) for value in node.values())


_DATE_FUNCTIONS = frozenset({"today", "current_date", "make_date", "last_day", "date_trunc"})
_JSON_SCHEMA_FUNCTIONS = frozenset({
    "json_transform", "json_transform_strict", "from_json", "from_json_strict",
})


def _names_a_date(node: Any) -> bool:
    if isinstance(node, list):
        return any(_names_a_date(item) for item in node)
    if isinstance(node, dict):
        return node.get("id") == "DATE" or any(_names_a_date(value) for value in node.values())
    return False


def _json_schema_can_produce_date(node: Dict[str, Any]) -> bool:
    children = node.get("children") or []
    schema = children[1] if len(children) > 1 else None
    value = schema.get("value") if isinstance(schema, dict) and schema.get("class") == "CONSTANT" else None
    text = value.get("value") if isinstance(value, dict) else None
    if not isinstance(text, str):
        return True

    def contains_date(layout):
        if isinstance(layout, dict):
            return any(contains_date(item) for item in layout.values())
        if isinstance(layout, list):
            return any(contains_date(item) for item in layout)
        return isinstance(layout, str) and re.search(r"\bDATE\b", layout, re.IGNORECASE) is not None

    try:
        return contains_date(json.loads(text))
    except (ValueError, RecursionError):
        return True


def _makes_a_date(node: Any, *, comparison_operand: bool = False) -> bool:
    """Whether an expression can produce DATE statistics for DuckDB to propagate."""
    if isinstance(node, list):
        return any(_makes_a_date(item, comparison_operand=comparison_operand) for item in node)
    if not isinstance(node, dict):
        return False
    expression = node.get("class")
    if expression == "CAST" and _names_a_date(node.get("cast_type")):
        child = node.get("child")
        # A scalar DATE literal directly compared with a column has no
        # per-row statistics to propagate. A DATE derived from an expression
        # or turned into a column of a subquery does.
        return not (comparison_operand and isinstance(child, dict)
                    and child.get("class") == "CONSTANT")
    if expression == "CONSTANT":
        return not comparison_operand and _names_a_date(node.get("value"))
    name = node.get("function_name")
    if isinstance(name, str):
        name = name.casefold()
        if name in _DATE_FUNCTIONS or (name in _JSON_SCHEMA_FUNCTIONS and _json_schema_can_produce_date(node)):
            return True
    if expression == "COLUMN_REF" and [
            str(part).casefold() for part in node.get("column_names") or ()] == ["current_date"]:
        return True                           # in any spelling: DuckDB keeps the query's
    is_comparison = expression in {"BETWEEN", "COMPARISON"}
    return any(_makes_a_date(value, comparison_operand=is_comparison)
               for value in node.values())


#: text of a condition -> whether it may hold a zoned value or produce a DATE.
_ZONE_OF_CONDITIONS: Dict[str, Tuple[bool, bool]] = {}


def condition_may_hold_a_zone(text: Any) -> bool:
    """Whether the condition *text* (the row filter of a role or of a share)
    holds something that is, or may give, a value with a zone.  ``True`` for
    a text DuckDB does not read as one expression.  Nothing is run."""
    return temporal_types_of_condition(text)[0]


def temporal_types_of_condition(text: Any) -> Tuple[bool, bool]:
    if not isinstance(text, str) or not text.strip():
        return False, False
    with _CONDITIONS_LOCK:
        known = _ZONE_OF_CONDITIONS.get(text)
    if known is not None:
        return known
    try:
        statement = _statement_of(_ask(_READ, f"SELECT ({text})")[0], "a condition")
        answer = _may_hold_a_zone(statement, _zoned_functions()), _makes_a_date(statement)
    except Exception:
        answer = True, True
    if len(text) <= _REMEMBERED_CHARS:
        with _CONDITIONS_LOCK:
            _ZONE_OF_CONDITIONS[text] = answer
            while len(_ZONE_OF_CONDITIONS) > _CONDITIONS_KEPT:
                _ZONE_OF_CONDITIONS.pop(next(iter(_ZONE_OF_CONDITIONS)))
    return answer


# ---------------------------------------------------------------------------
# A comparison decided wrongly from a column's bounds
# ---------------------------------------------------------------------------
# DuckDB (1.5.5) hands an OR of comparisons of one column with constants down
# to the scan as one filter, and the scan leaves out every file, row group
# and table segment whose least and greatest value of the column pass none of
# them.  ``c IS DISTINCT FROM 5`` is one of the comparisons it hands down that
# way, and a NULL passes it: the bounds say nothing of the NULLs.  Over one
# file holding (NULL, 5),
#
#     WHERE c IS DISTINCT FROM 5 OR c > 6
#
# returned nothing where the row of the NULL is right, and a file written
# before the column existed lost all its rows.  A table in memory answers the
# same, so a materialised reflection and a role's filtered rows do too.  With
# the optimizer's ``filter_pushdown`` off the answer is right, and so it is
# where the column is read through an expression of its own value
# (``engine_common.files_read``), which is what the reader does for a read
# that can hold such a filter.
#
# Which read can is said here, from DuckDB's reading of the text and nothing
# else.  The filter needs two things of the statement, wherever in it they
# stand (the comparison may be a column of a subquery that the query around
# it puts beside the other test):
#
#   * a comparison DuckDB reads as IS DISTINCT FROM or IS NOT DISTINCT FROM,
#     which is also how it reads IS [NOT] TRUE and IS [NOT] FALSE; the NOT
#     form counts because a NOT around it makes it the other;
#   * an OR.  A NOT counts for one: NOT (a AND b) is an OR to an optimizer
#     that says so, though 1.5.5 hands none down from it.  A WITH query counts
#     for one too: DuckDB ORs the filters of the uses of a WITH query it keeps
#     (one used twice, or written AS MATERIALIZED) into that query, so that
#
#         WITH m AS (SELECT * FROM t) SELECT k FROM m WHERE c IS DISTINCT FROM 5
#         UNION ALL SELECT k FROM m WHERE c > 6
#
#     reaches the scan as the OR above (its ``cte_filter_pusher``; turning the
#     ``filter_pushdown`` off does not help there).
#
# A statement with only one of the two is read as it always was.  One with
# both may hold no such filter (the two may be about different columns, the
# WITH query may be used once); erring that way costs a read what the bounds
# are good for inside a file.
# ``test_duckdb_decides_a_distinct_beside_an_or_from_bounds`` runs the plain
# DuckDB case and fails the day DuckDB answers it right: this, and what the
# reader does with it, can go then.

_DISTINCT_COMPARISONS = frozenset({"COMPARE_DISTINCT_FROM", "COMPARE_NOT_DISTINCT_FROM"})
_ALTERNATIVES = frozenset({"CONJUNCTION_OR", "OPERATOR_NOT"})


def _unrelated_null_tests(sql: str) -> bool:
    """Prove disjoint operands only for plain comparisons and NULL tests.

    This also works for the text of a policy before a parse is requested.
    Only strip quotes from simple names and decimal digits. Any other
    expression or uncertain spelling leaves the decision to DuckDB.
    """
    sql = re.sub(r'"([a-z_][a-z0-9_]*)"', r'\1', sql)
    sql = re.sub(r"'([0-9]+)'", r'\1', sql)
    # A list of decimal literals cannot supply another column operand.
    sql = re.sub(r"\b(?:not\s+)?in\s*\(\s*[0-9]+(?:\s*,\s*[0-9]+)*\s*\)", "=1", sql)
    if not sql.isascii() or not re.fullmatch(r"[a-z0-9_ \t\r\n()=]+", sql):
        return False
    # Admit only whole terms. No functions, expressions or qualifications.
    name = r"[a-z_][a-z0-9_]*"
    atom = rf"\b({name})(?:\s*=\s*({name}|[0-9]+)\b|\s+(?:isnull|notnull|is\s+(?:not\s+)?(?:null|unknown))\b)"
    comparisons, tested = [], set()

    def term(match):
        left, right = match.groups()
        if right is None:
            tested.add(left)
        elif right == "null":
            return "?"
        else:
            comparisons.append((left, right))
        return " "

    rest = re.sub(atom, term, sql)
    return (bool(comparisons) and re.fullmatch(r"(?:\s|[()]|\b(?:and|or|not)\b)*", rest) is not None
            and all(a not in tested or b not in tested for a, b in comparisons))


def unsafe_optimizers(text, statement=None, *, condition=False) -> FrozenSet[str]:
    """DuckDB 1.5 rewrites which can change the value of an expression.

    Inspect the query's existing parse. A separately executed row filter
    only needs its own parse if it could contain one of these expressions.
    """
    if not isinstance(text, str):
        return frozenset()
    sql = text.lower()
    alias = "alias" in sql and "(" in sql
    # IS UNKNOWN is another spelling of a NULL test. The tests and
    # their comparison can come from different SELECT-list aliases.
    # One IS NULL on COLUMNS can expand into both tests.
    tests_in_sql = sql.count("null") + sql.count("unknown")
    equality = ((tests_in_sql >= 2 or (tests_in_sql and "columns" in sql))
                and ("or" in sql or "not" in sql)
                and re.search(r"(?<![<>])=|<>|\bin\b", sql) is not None)
    if equality and condition and _unrelated_null_tests(sql):
        equality = False
    if not (alias or equality):
        return frozenset()
    if statement is None:
        try:
            query = f"SELECT ({text})" if condition else text
            statement = _statement_of(_ask(_READ, query)[0], "a condition" if condition else "a query")
        except Exception:
            # Leave any refusal to the original binder, with its own reason.
            return frozenset({"expression_rewriter", "filter_pushdown"})
    disabled = set()
    # Compare only within an alternative. An equality elsewhere in the
    # statement does not turn (a IS NULL OR b IS NULL) into this idiom.
    literal = object()

    def operand(node):
        if isinstance(node, dict) and node.get("class") == "CONSTANT":
            return literal
        names = node.get("column_names") if isinstance(node, dict) else None
        return name_as_compared(names[-1]) if names else None

    branches = []
    possible_pair = False
    projected_pairs, references = set(), set()
    pending = [(statement, None, {}, False)]
    while pending:
        item, branch, aliases, projected = pending.pop()
        if isinstance(item, list):
            pending.extend((child, branch, aliases, projected) for child in item)
        elif isinstance(item, dict):
            kind = item.get("type")
            if equality and isinstance(kind, str):
                # A name projected by another SELECT is a column of that
                # relation. Only aliases of this SELECT can expand here.
                if kind in _QUERY_NODES:
                    branch, aliases = None, {}
                    projected = False
                # A comparison referenced only as a sort key cannot be
                # substituted into a separate predicate. Follow inputs of
                # projected expressions as well as direct branch references.
                if kind == "COLUMN_REF" and (branch is not None or projected or item.get("alias")):
                    references.add(operand(item))
                if item.get("class") and item.get("alias"):
                    name = name_as_compared(item["alias"])
                    # COLUMNS can generate aliases from a regular expression.
                    if "\\" in name:
                        aliases.setdefault(None, set()).add(name.partition("\\")[0])
                    aliases.setdefault(name, set()).add(operand(item))
                if kind == "STAR":
                    for rename in item.get("rename_list") or ():
                        key, name = rename.get("key"), rename.get("value")
                        source = key.get("column") if isinstance(key, dict) else key
                        if isinstance(name, str) and isinstance(source, str):
                            aliases.setdefault(name_as_compared(name), set()).add(name_as_compared(source))
                        else:
                            aliases.setdefault(None, set()).add("")
                if branch is None and kind in _ALTERNATIVES:
                    branch = {"comparisons": [], "tests": [], "paired": False,
                              "names": set(), "aliases": aliases}
                    branches.append(branch)
                if kind in ("COMPARE_EQUAL", "COMPARE_NOTEQUAL", "COMPARE_IN", "COMPARE_NOT_IN"):
                    first, *others = item.get("children") or (item.get("left"), item.get("right"))
                    left = operand(first)
                    for other in others:
                        right = operand(other)
                        # A literal cannot stand for a second nullable column.
                        # Check projections too, since an alias can hide the pair.
                        if left is not literal and right is not literal:
                            name = projected or item.get("alias")
                            if branch is None and name and "\\" not in name:
                                projected_pairs.add(name_as_compared(name))
                            else:
                                possible_pair = True
                        if branch is not None:
                            branch["comparisons"].append((left, right))
                elif branch is not None:
                    if kind == "COLUMN_REF":
                        branch["names"].add(operand(item))
                    elif kind in ("OPERATOR_IS_NULL", "OPERATOR_IS_NOT_NULL"):
                        branch["tests"].append(operand((item.get("children") or [None])[0]))
                    elif kind in ("CONJUNCTION_AND", "OPERATOR_NOT"):
                        branch["paired"] = True
            # Moving a predicate through a projection may change the name
            # that alias() observes, hence the value the predicate compares.
            if str(item.get("function_name", "")).lower() == "alias":
                disabled.add("filter_pushdown")
            # A named function argument is not the SELECT item's name.
            inside = projected or (item.get("alias") if item.get("class") else None)
            pending.extend((child, branch, aliases, inside) for child in item.values())

    def expanded(names, aliases):
        # The source column may also exist under the alias. Keep both
        # possibilities, including chains and ambiguous duplicate names.
        seen = set(names)
        todo = list(seen)
        while todo:
            for source in aliases.get(todo.pop(), ()):
                if source not in seen:
                    seen.add(source)
                    todo.append(source)
        return seen

    # A separately projected comparison can be expanded into an OR
    # only via a branch reference or a chain of projected expressions.
    possible_pair |= not projected_pairs.isdisjoint(references)
    for branch in branches:
        aliases = branch["aliases"]
        # Computed aliases can stand for a whole comparison or NULL test.
        if aliases and possible_pair:
            names = expanded(branch["names"], aliases)
            prefixes = tuple(aliases.get(None, ()))
            if None in names or (prefixes and any(n.startswith(prefixes) for n in names if isinstance(n, str))):
                disabled.add("expression_rewriter")
                break
        tests = branch["tests"]
        if not branch["paired"] or len(tests) < 2:
            continue
        tested = expanded(tests, aliases)
        for left, right in branch["comparisons"]:
            # Binding can make casts equivalent to a tested column.
            if None in tested or all(
                side is None or not tested.isdisjoint(expanded((side,), aliases))
                for side in (left, right)
            ):
                disabled.add("expression_rewriter")
                break
    return frozenset(disabled)


# ---------------------------------------------------------------------------
# The first rows, or the first rows of each group
# ---------------------------------------------------------------------------
# DuckDB (1.5.5) makes an aggregate of a ``row_number()`` by one sort key of
# which the query keeps the first (``= 1``, ``<= 3``), and of an ORDER BY with
# a LIMIT in a lateral join, which it plans as such a window: its
# ``top_n_window_elimination``.  Three things go wrong there, in any query
# and for any user:
#
#   * with no PARTITION BY the aggregate has no GROUP BY, and gives one row
#     over no rows: the latest order of a customer who has none came back as
#     a row of NULLs;
#   * the rows found are fetched by their number, and where the query has a
#     condition on a column it does not return, that column is taken for the
#     number: other rows, or an INTERNAL error.
#
#         WITH o AS (SELECT * FROM orders) SELECT id, ts FROM o WHERE qty > 4
#         QUALIFY row_number() OVER (PARTITION BY customer ORDER BY id) = 1
#
#   * the aggregate does not sort as the window does: a NULL text can come
#     before a text (under the reader's collation), and a NULL beside a NaN
#     is put anywhere.
#
# With the step off all are right.  It is worth having otherwise (the first
# rows of each group are found without holding all rows), so a query is read
# without it only where one of them can happen: a window with no PARTITION
# BY in a statement with any condition or join, without which nothing keeps
# its first rows; a window, or a LIMIT that may be a lateral one, in one with
# more conditions than the one that keeps the first rows or ties the lateral
# side to its left; or a sort key that is not a column of the tables, of a
# type both sort alike (the reader knows the types, ``SORTED_ALIKE``).  Two
# sort keys, or none, are never made an aggregate.
# ``test_the_first_rows_by_row_number_are_those_of_the_query`` runs the plain
# DuckDB cases and fails the day DuckDB answers them right: this, and what the
# reader does with it, can go then.

#: How the types begin (as a snapshot names them) by which the aggregate and
#: the window put rows in one order.
SORTED_ALIKE = ("Int", "UInt", "Decimal", "Boolean", "Date", "Time")


def _is_one_comparison(condition: Any) -> bool:
    """Whether *condition* is one comparison of names, windows and constants,
    which gives one filter whatever is made of it."""
    return (isinstance(condition, dict) and condition.get("class") == "COMPARISON"
            and all(isinstance(side, dict) and side.get("class") in ("COLUMN_REF", "CONSTANT", "WINDOW")
                    for side in (condition.get("left"), condition.get("right"))))


def _first_rows_by_window(node: Any) -> Optional[FrozenSet[str]]:
    """Whether DuckDB may answer the statement under *node* wrongly for the
    first rows it keeps (see above): None when it may; otherwise the names of
    the columns they are sorted by, whose types are still to be looked at
    (empty where the statement keeps no first rows)."""
    keys: List[Any] = []
    conditions: List[Any] = []
    over_all = joins = False
    # What the query itself calls something: such a name is no column of a
    # table, or not only.  None once it may make names that are not seen here.
    made: Optional[Set[str]] = set()
    pending = [(node, False)]
    while pending:
        item, beside = pending.pop()
        if isinstance(item, list):
            pending.extend((child, beside) for child in item)
            continue
        if not isinstance(item, dict):
            continue
        kind = item.get("type")
        if kind == "WINDOW_ROW_NUMBER" and len(item.get("orders") or ()) == 1:
            if item.get("partitions"):
                keys.append(item["orders"][0].get("expression"))
            else:
                over_all = True
        joins = joins or kind == "JOIN"
        # A query beside another relation, or inside an expression, can ask
        # for a column of what is around it.
        if beside and isinstance(kind, str) and kind in _QUERY_NODES:
            modifiers = {modifier.get("type"): modifier for modifier in item.get("modifiers") or ()
                         if isinstance(modifier, dict)}
            orders = (modifiers.get("ORDER_MODIFIER") or {}).get("orders") or ()
            if "LIMIT_MODIFIER" in modifiers and len(orders) == 1:
                keys.append(orders[0].get("expression"))
        if ((isinstance(kind, str) and kind in _QUERY_NODES and kind != "SELECT_NODE")
                or kind in ("TABLE_FUNCTION", "PIVOT") or item.get("function_name") == "unnest"
                or (kind == "STAR" and any(item.get(part) for part in ("columns", "replace_list", "rename_list")))):
            made = None
        if made is not None:
            names = [*(item.get("aliases") or ()), *(item.get("column_name_alias") or ())]
            if item.get("class"):
                names.append(item.get("alias"))
            made.update(name_as_compared(name) for name in names if isinstance(name, str) and name)
        for key, value in item.items():
            if key in ("where_clause", "having", "qualify", "condition") and value is not None:
                conditions.append(value)
            pending.append((value, beside or item.get("class") == "SUBQUERY"
                            or (kind == "JOIN" and key == "right")))
    if over_all and (made is None or joins or conditions):
        return None
    if not keys:
        return frozenset()
    if made is None or len(conditions) > 1 or not all(map(_is_one_comparison, conditions)):
        return None
    sorted_by = {name_as_compared(str((key.get("column_names") or [""])[-1])) if isinstance(key, dict)
                 and key.get("class") == "COLUMN_REF" else "" for key in keys}
    return None if "" in sorted_by or sorted_by & made else frozenset(sorted_by)


def _distinct_beside_or(node: Any) -> bool:
    """Whether the tree under *node* holds a DISTINCT comparison and an OR,
    a NOT or a WITH query, anywhere in it."""
    distinct = alternative = False
    pending = [node]
    while pending:
        item = pending.pop()
        if isinstance(item, list):
            pending.extend(item)
        elif isinstance(item, dict):
            # ``type`` is a name for a node and a dictionary for a value.
            kind = item.get("type")
            if isinstance(kind, str):
                distinct = distinct or kind in _DISTINCT_COMPARISONS
                alternative = alternative or kind in _ALTERNATIVES
            # Every query node has a ``cte_map``; a WITH fills it.
            ctes = item.get("cte_map")
            if isinstance(ctes, dict) and ctes.get("map"):
                alternative = True
            if distinct and alternative:
                return True
            pending.extend(item.values())
    return False


#: DuckDB spells a DISTINCT comparison IS [NOT] DISTINCT FROM, IS [NOT] TRUE
#: or IS [NOT] FALSE, and no other way: a condition without one of these
#: words holds none, and is not parsed to be told so.
_DISTINCT_WORDS = re.compile(r"distinct|true|false", re.IGNORECASE)

#: condition -> whether it holds a DISTINCT comparison beside an OR: the text
#: itself, or the SHA-256 of a text longer than ``_REMEMBERED_CHARS``.
_DISTINCT_OF_CONDITIONS: Dict[Any, bool] = {}


def condition_holds_distinct_beside_or(text: Any) -> bool:
    """``_distinct_beside_or`` for the condition *text* (the row filter of a
    role or of a share).  ``True`` for a text DuckDB does not read as one
    expression.  Nothing is run, and a text is parsed once a process."""
    if not isinstance(text, str) or not text.strip():
        return False
    if _DISTINCT_WORDS.search(text) is None:
        return False
    key: Any = text
    if len(text) > _REMEMBERED_CHARS:
        # A role's filter can be a list of thousands of values, and it is
        # asked of on every read under that role.
        key = ("sha256", hashlib.sha256(text.encode("utf-8", "surrogatepass")).digest())
    with _CONDITIONS_LOCK:
        known = _DISTINCT_OF_CONDITIONS.get(key)
    if known is not None:
        return known
    try:
        answer = _distinct_beside_or(
            _statement_of(_ask(_READ, f"SELECT ({text})")[0], "a condition"))
    except Exception:
        answer = True
    with _CONDITIONS_LOCK:
        _DISTINCT_OF_CONDITIONS[key] = answer
        while len(_DISTINCT_OF_CONDITIONS) > _CONDITIONS_KEPT:
            _DISTINCT_OF_CONDITIONS.pop(next(iter(_DISTINCT_OF_CONDITIONS)))
    return answer


# ---------------------------------------------------------------------------
# Constants DuckDB does not read back as it wrote them
# ---------------------------------------------------------------------------

_PATTERNS: Dict[str, Any] = {}
_PATTERNS_LOCK = threading.Lock()


def _pattern(kind: str) -> Dict[str, Any]:
    """A node of DuckDB's own making, to be copied: a cast of a text, a
    LIMIT, a condition that always holds.  Taken from the DuckDB that will
    read it back, so that it has the fields that version gives such a node."""
    with _PATTERNS_LOCK:
        if kind not in _PATTERNS:
            statement = _statement_of(_ask(
                _READ, "SELECT CAST('0' AS DOUBLE), mark, mark_fn(mark_l, mark_r), 1 = 1 LIMIT 7"
            )[0], "a pattern")
            node = statement.get("node") or {}
            cast = (node.get("select_list") or [None])[0]
            limits = [m for m in (node.get("modifiers") or [])
                      if isinstance(m, dict) and m.get("type") == "LIMIT_MODIFIER"]
            if not (isinstance(cast, dict) and cast.get("class") == "CAST"
                    and isinstance(cast.get("child"), dict)
                    and isinstance(cast.get("cast_type"), dict)
                    and len(limits) == 1 and isinstance(limits[0].get("limit"), dict)):
                raise EngineReadingError(
                    "this DuckDB does not give the parse tree the read path "
                    f"writes a query from; {_REFUSED}")
            _PATTERNS["cast"] = cast
            _PATTERNS["limit"] = limits[0]
            _PATTERNS["column_mark"], _PATTERNS["function_mark"], _PATTERNS["always"] = node["select_list"][1:]
            # DuckDB's reading of its own writing of a VALUES list: a
            # subquery named as the list is, that is ``SELECT *`` of it.
            wrapped = _without_locations(_statement_of(_ask(
                _READ, "SELECT * FROM (VALUES (1)) AS valueslist")[0], "a pattern"))
            subquery = (wrapped.get("node") or {}).get("from_table")
            held = subquery.get("subquery") if isinstance(subquery, dict) else None
            inner = held.get("node") if isinstance(held, dict) else None
            listed = inner.get("from_table") if isinstance(inner, dict) else None
            if (isinstance(subquery, dict) and subquery.get("type") == "SUBQUERY"
                    and isinstance(listed, dict) and listed.get("type") == "EXPRESSION_LIST"
                    and subquery.get("alias") == listed.get("alias")):
                _PATTERNS["values"] = (
                    {k: v for k, v in subquery.items() if k not in ("subquery", "alias")},
                    {k: v for k, v in held.items() if k != "node"},
                    {k: v for k, v in inner.items() if k != "from_table"},
                )
            else:
                _PATTERNS["values"] = None      # this DuckDB reads it another way
        return copy.deepcopy(_PATTERNS[kind])


_NOT_ASKED = object()


def _grouping_by_content(select: Dict[str, Any]) -> Dict[str, Any]:
    """*select* with each of its several grouping sets given as the
    expressions in it.

    DuckDB numbers the expressions of a GROUP BY as they are written, and
    writes ``ROLLUP(region, product), year`` as ``GROUPING SETS ((year),
    (region, year), (region, product, year))``, where ``year`` comes first:
    the same sets by other numbers.  The order of the sets, and a set that is
    there twice, are kept.
    """
    sets, held = select.get("group_sets"), select.get("group_expressions")
    if not (isinstance(sets, list) and len(sets) > 1 and isinstance(held, list)):
        return select
    texts = [json.dumps(expression, sort_keys=True, default=str) for expression in held]
    try:
        by_content = [sorted(texts[number] for number in numbers) for numbers in sets]
    except (TypeError, IndexError):
        return select
    return dict(select, group_sets=by_content, group_expressions=sorted(texts))


def _values_as_they_are(node: Any, shape: Any = _NOT_ASKED) -> Any:
    """*node* (without locations) with DuckDB's reading of its own writing of
    a VALUES list taken for the list, and grouping sets held by what is in
    them (``_grouping_by_content``).

    Only that: a subquery that has the list's own name, no column names, no
    sample, and is ``SELECT *`` of the list with nothing else, which is the
    list's rows under the list's name.  What such a subquery looks like is
    taken from DuckDB (``_pattern``), not written down here.
    """
    if shape is _NOT_ASKED:
        shape = _pattern("values")
    if isinstance(node, list):
        return [_values_as_they_are(item, shape) for item in node]
    if not isinstance(node, dict):
        return node
    out = {key: _values_as_they_are(value, shape) for key, value in node.items()}
    if out.get("type") == "SELECT_NODE":
        return _grouping_by_content(out)
    if out.get("type") != "SUBQUERY" or "class" in out or shape is None:
        return out                            # (None: this DuckDB reads it another way)
    around, statement, select = shape
    held = out.get("subquery")
    inner = held.get("node") if isinstance(held, dict) else None
    listed = inner.get("from_table") if isinstance(inner, dict) else None
    if (isinstance(listed, dict) and listed.get("type") == "EXPRESSION_LIST"
            and out.get("alias") == listed.get("alias")
            and {k: v for k, v in out.items() if k not in ("subquery", "alias")} == around
            and {k: v for k, v in held.items() if k != "node"} == statement
            and {k: v for k, v in inner.items() if k != "from_table"} == select):
        return listed
    return out


def _as_cast_of_text(constant: Dict[str, Any], text: str,
                     cast_type: Dict[str, Any]) -> Dict[str, Any]:
    """``CAST('<text>' AS <cast_type>)`` in place of *constant*."""
    cast = _pattern("cast")
    cast["child"]["value"]["value"] = text
    cast["cast_type"] = copy.deepcopy(cast_type)
    alias = constant.get("alias")
    if alias:
        cast["alias"] = alias
    return cast


def _written_as_it_is_read(constant: Dict[str, Any]) -> Optional[Dict[str, Any]]:
    """What to write in place of *constant* so that DuckDB reads back the
    value and the type it has; ``None`` for a constant written as it is."""
    held = constant.get("value")
    if not isinstance(held, dict) or held.get("is_null", False):
        return None
    kind = held.get("type")
    type_id = kind.get("id") if isinstance(kind, dict) else None
    value = held.get("value")
    if type_id == "BOOLEAN" and isinstance(value, bool):
        return _as_cast_of_text(constant, "t" if value else "f", kind)
    if type_id == "DOUBLE" and isinstance(value, (int, float)) and not isinstance(value, bool):
        # The shortest text that is read back as this very DOUBLE.
        return _as_cast_of_text(constant, repr(float(value)), kind)
    if type_id == "DECIMAL" and isinstance(value, int) and not isinstance(value, bool):
        info = kind.get("type_info")
        scale = info.get("scale", 0) if isinstance(info, dict) else 0
        if scale == 0:
            # Written with no point it is read back as a whole number.
            return _as_cast_of_text(constant, str(value), kind)
    return None


# ---------------------------------------------------------------------------
# The walk: what is read, where, and whether the read path admits it
# ---------------------------------------------------------------------------

def _literal_text(constant: Dict[str, Any]) -> Optional[str]:
    held = constant.get("value")
    if not isinstance(held, dict):
        return None
    kind = held.get("type") or {}
    value = held.get("value")
    if kind.get("id") == "DOUBLE" and isinstance(value, (int, float)) and math.isfinite(value):
        text = repr(float(value))
        return text if "e" in text else text + "e0"
    if kind.get("id") != "DECIMAL":
        return None
    info = kind.get("type_info") or {}
    if info.get("scale") != 0:
        return None
    if isinstance(value, dict) and {"upper", "lower"} <= value.keys():
        value = (value["upper"] << 64) + value["lower"]
    if isinstance(value, int):
        return ("-" if value < 0 else "") + str(abs(value)).zfill(info["width"]) + "."
    return None


def _truth_test(node: Any) -> Optional[str]:
    """Recognize the canonical tree DuckDB makes for IS [NOT] TRUE/FALSE."""
    if (not isinstance(node, dict) or node.get("class") != "COMPARISON"
            or node.get("type") not in {"COMPARE_DISTINCT_FROM", "COMPARE_NOT_DISTINCT_FROM"}):
        return None
    left, right = node.get("left"), node.get("right")
    if (not isinstance(left, dict) or left.get("class") != "CAST" or left.get("try_cast")
            or left.get("alias") or (left.get("cast_type") or {}).get("id") != "BOOLEAN"
            or not isinstance(right, dict) or right.get("class") != "CONSTANT" or right.get("alias")):
        return None
    value = (right.get("value") or {}).get("value")
    if not isinstance(value, bool):
        return None
    modifier = " NOT" if node["type"] == "COMPARE_DISTINCT_FROM" else ""
    return f"IS{modifier} {'TRUE' if value else 'FALSE'}"


def _has_positional_names(query: Any, aliases: Any) -> bool:
    if not aliases or not isinstance(query, dict):
        return False
    node = query.get("node", query)
    if node.get("type") == "SELECT_NODE":
        columns = node.get("select_list") or ()
        return (len(aliases) >= len(columns)
                and all(column.get("class") != "STAR" for column in columns))
    return _has_positional_names(node.get("left"), aliases)


class _Frame:
    """One SELECT: the tables its FROM names, and what it asks of them."""

    __slots__ = ("tables", "every_column", "can_prune", "other_sources", "aliases", "items")

    def __init__(self) -> None:
        self.tables: List[int] = []                  # positions in ``_Walk.tables``
        self.every_column = False
        self.can_prune = True
        self.other_sources = False
        self.aliases: FrozenSet[str] = frozenset()   # the aliases its select list gives
        self.items: List[Any] = []                   # its select list


def _relations_seen(ref: Any) -> List[Tuple[Dict[str, Any], str]]:
    """The relations of a FROM clause a query can name, each with its name."""
    if not isinstance(ref, dict):
        return []
    if ref.get("type") == "JOIN":
        right = [] if str(ref.get("join_type") or "").upper() in {"SEMI", "ANTI"} else [ref.get("right")]
        return [seen for side in (ref.get("left"), *right) for seen in _relations_seen(side)]
    name = ref.get("alias") or ref.get("table_name")
    return [(ref, name_as_compared(name))] if isinstance(name, str) and name else []


def _parts_of_conditions(join: Any) -> Set[str]:
    """The first part of every column named in the condition of *join*, and
    in those of the joins its right side is made of."""
    named: Set[str] = set()
    pending = [join.get("condition")]
    sides = [join.get("right")]
    while sides:
        side = sides.pop()
        if isinstance(side, dict) and side.get("type") == "JOIN":
            pending.append(side.get("condition"))
            sides += [side.get("left"), side.get("right")]
    while pending:
        item = pending.pop()
        if isinstance(item, list):
            pending.extend(item)
        elif isinstance(item, dict):
            parts = item.get("column_names") or [item.get("relation_name")]
            if isinstance(parts, list) and parts and isinstance(parts[0], str):
                named.add(name_as_compared(parts[0]))
            pending.extend(item.values())
    return named


def _text_is_not_the_value(value: Dict[str, Any]) -> bool:
    """Whether a value of a PIVOT may be equal to one of another text: it has
    letters, or is the 0.0 of a FLOAT, which is -0.0 as well.  (The 0 of an
    integer and the 0.00 of a decimal have one text.)"""
    held = value.get("value")
    if isinstance(held, str):
        return held.lower() != held.upper() or held in ("0.0", "-0.0")
    kind = value.get("type") or {}
    if kind.get("id") == "DECIMAL":
        return (kind.get("type_info") or {}).get("scale") == 1 and held in (0, {"upper": 0, "lower": 0})
    return isinstance(held, float) and held == 0


class _Walk:
    def __init__(self) -> None:
        self.tables: List[Dict[str, Any]] = []       # the BASE_TABLE nodes met
        self.is_cte: List[bool] = []
        self.all_columns: List[bool] = []
        self.names: set = set()                      # USING columns, x of x.*
        # Names are kept as DuckDB compares them (``name_as_compared``).
        # The parts of every column, and the SELECT it is written in.
        self.columns: List[Tuple[List[str], Optional[_Frame]]] = []
        self.relations: set = set()                  # what stands for a relation
        self.named: Dict[str, int] = {}              # ... and how many things go by it
        self.known_as: List[str] = []                # what each of ``tables`` goes by
        self.single_names: set = set()               # names written with no qualifier
        self.star_relations: set = set()             # x of every x.*
        self.every_column_everywhere = False
        # ORDER BY items that are a name of the result, not of a row: see
        # ``_names_of_the_result``.
        self.result_names: set = set()
        self.selects: List[Tuple[_Frame, FrozenSet[str]]] = []
        self.output_names_matter = False
        self.name_sensitive_rewrites = set()
        self.unnamed_subquery_output = False
        self.quantified_operands = []
        self.quantified_nodes = []
        # What is known of the two sides of each quantified comparison before
        # the query is bound: see ``_left_side`` and ``quantified_side``.
        self.quantified_sides: List[Tuple[Any, bool]] = []
        # The names of the SELECT being walked are the names of the result.
        self.heads_the_result = True
        # Entries point into the unmodified query until names have been read.
        self.quantified_outputs = []
        # (where it stands, its key or position there, the constant, what is
        # written in its place): see ``_written_as_it_is_read``.  Made after
        # the walk, so that the tree can be had with and without them.
        self.replacements: List[Tuple[Any, Any, Dict[str, Any], Optional[Dict[str, Any]]]] = []
        # What a name can be that the SELECT being walked does not have: a
        # column that is no stored one, or one of these names; and the names
        # of the lambda parameters around it.
        self.derived_around = False
        self.names_around: FrozenSet[str] = frozenset()
        # In the arguments of a FROM's function: whether what stands before it
        # there gives stored columns only.
        self.stored_before: Optional[bool] = None
        self.parameters: FrozenSet[str] = frozenset()
        # (a call DuckDB can crash on, what its columns are): judged when the
        # whole query is known.  See ``engine_hazards``.
        self.hazards: List[Tuple[Dict[str, Any], Any]] = []
        # The right sides of SEMI and ANTI joins that go by a name of the
        # left side: see ``_right_side_apart``.
        self.apart: List[Dict[str, Any]] = []
        self.not_apart: Optional[str] = None         # ... that cannot be named otherwise
        self.pivots = False
        self.one_name_as_written: Optional[str] = None

    # -- relations ---------------------------------------------------------

    def _stands_for_a_relation(self, name: str) -> str:
        """Note that something of the query goes by *name*; returns the name
        as DuckDB compares names."""
        name = name_as_compared(name)
        self.relations.add(name)
        self.named[name] = self.named.get(name, 0) + 1
        return name

    def own_table(self, name: str, frame: Optional[_Frame]) -> Optional[int]:
        """The table of *frame*'s own FROM that goes by *name*, when nothing
        else in the query does and it is no CTE; its position in ``tables``.

        ``q.x`` written in that SELECT is then the column ``x`` of that table
        to DuckDB, which looks there first.  Where two things go by one name
        (an alias used in a subquery and again in the query around it) the
        nearer one hides the other only as long as it has the column, and
        nothing is said here.
        """
        if frame is None or self.named.get(name) != 1:
            return None
        for position in frame.tables:
            if self.known_as[position] == name and not self.is_cte[position]:
                return position
        return None

    def _left_side(self, left: Any, frame: Optional[_Frame]) -> Any:
        """What the left side of a quantified comparison is, where the
        syntax says it: ``True`` for a constant or a cast whose type has no
        zone; a column written with the name of a table of the query before
        it, as ``(qualifier, name, frame)``; a column written by its name
        alone in a SELECT whose FROM is stored tables and nothing else, as
        ``(positions in tables, name)``, unless the SELECT gives an alias of
        that name, the name is one of those tables', or it is one DuckDB
        takes for a function (CURRENT_TIMESTAMP).  ``None`` otherwise."""
        if not isinstance(left, dict):
            return None
        kind = left.get("class")
        if kind in ("CONSTANT", "CAST"):
            type_node = left.get("cast_type") if kind == "CAST" else (left.get("value") or {}).get("type")
            return True if isinstance(type_node, dict) and type_node.get("id") \
                and not _names_a_zone(type_node) else None
        parts = left.get("column_names") or []
        if kind != "COLUMN_REF" or frame is None or not all(isinstance(part, str) for part in parts):
            return None
        name = name_as_compared(parts[-1]) if parts else ""
        if len(parts) == 2:
            return name_as_compared(parts[0]), name, frame
        if (len(parts) != 1 or frame.other_sources or not frame.tables
                or any(self.is_cte[at] or self.tables[at].get("column_name_alias")
                       or self.known_as[at] == name for at in frame.tables)
                or name in frame.aliases or name in _ZONED_WHEN_NO_COLUMN):
            return None
        return tuple(frame.tables), name

    def quantified_side(self, side: Any) -> Any:
        """``_left_side`` once the whole query has been walked: ``True``,
        ``(positions in tables, name)`` of the stored tables whose column the
        name is if one of them shows one of it, or ``None``.

        A name is bound to a column of the nearest FROM that shows it; one
        with a qualifier to the table of its own SELECT that goes by that
        name, when nothing else in the query does (``own_table``)."""
        if side is True or side is None or len(side) == 2:
            return side
        qualifier, name, frame = side
        position = self.own_table(qualifier, frame)
        if position is None or self.tables[position].get("column_name_alias"):
            return None
        return (position,), name

    def _only_stored(self, frame: _Frame) -> bool:
        """Whether every column the FROM of *frame* gives is a stored one,
        under its own name."""
        return not frame.other_sources and not any(
            self.is_cte[at] or self.tables[at].get("column_name_alias") for at in frame.tables)

    def column_is(self, frame: Optional[_Frame], derived: bool,
                  names_around: FrozenSet[str], parameters: FrozenSet[str],
                  node: Dict[str, Any]) -> Tuple[bool, Optional[Dict[str, Any]]]:
        """What a column written in *frame* can be (``engine_hazards.ColumnIs``)."""
        parts = [name_as_compared(p) for p in (node.get("column_names") or []) if isinstance(p, str)]
        if frame is None or not parts or parts[0] in parameters:
            return False, None
        own = self.own_table(parts[0], frame) if len(parts) > 1 else None
        if own is not None:
            return not self.tables[own].get("column_name_alias"), None
        called_so = next((item for item in frame.items if isinstance(item, dict)
                          and item.get("alias") and name_as_compared(item["alias"]) == parts[0]), None)
        return not derived and parts[0] not in names_around, called_so

    def relation(self, ref: Any, ctes: FrozenSet[str], frame: Optional[_Frame]) -> None:
        if not isinstance(ref, dict) or "class" in ref:
            raise EngineReadingError(
                f"DuckDB reads a relation this module does not know; {_REFUSED}")
        kind = ref.get("type")
        if kind not in _ADMITTED_RELATIONS:
            raise ValueError(
                f"{str(kind or '?').upper()} is not permitted on the read path; "
                f"only named tables may be queried")
        if frame is not None and ref.get("sample"):
            frame.can_prune = False

        if kind == "BASE_TABLE":
            name = ref.get("table_name")
            if not isinstance(name, str) or not name:
                raise EngineReadingError(
                    f"DuckDB reads a table without a name; {_REFUSED}")
            if ref.get("catalog_name"):
                raise ValueError(
                    f"table '{name}' is not one this query was authorized to "
                    f"read: a table is named by its SuperTable and its name")
            schema = ref.get("schema_name") or ""
            position = len(self.tables)
            self.known_as.append(self._stands_for_a_relation(ref.get("alias") or name))
            self.tables.append(ref)
            self.is_cte.append(not schema and name_as_compared(name) in ctes)
            # Columns renamed by position (FROM t AS x(a, b)) are the table's
            # first columns, in the table's order.
            self.all_columns.append(bool(ref.get("column_name_alias")))
            if frame is not None:
                frame.tables.append(position)
            self.others(ref, ctes, frame, skip=("table_name", "schema_name", "alias"))
            return

        if kind == "JOIN":
            if frame is not None and str(ref.get("ref_type") or "").upper() in {
                "ASOF", "POSITIONAL",
            }:
                frame.can_prune = False
            before = len(self.tables)
            self.relation(ref.get("left"), ctes, frame)
            self.relation(ref.get("right"), ctes, frame)
            if str(ref.get("ref_type") or "").upper() == "NATURAL":
                # The columns it joins on are the ones both sides have.
                for position in range(before, len(self.tables)):
                    self.all_columns[position] = True
            for column in ref.get("using_columns") or []:
                if isinstance(column, str):
                    self.names.add(name_as_compared(column))
            self.others(ref, ctes, frame, skip=("left", "right", "using_columns"))
            if str(ref.get("join_type") or "").upper() in {"SEMI", "ANTI"}:
                self._right_side_apart(ref)
            return

        if kind == "TABLE_FUNCTION":
            call = ref.get("function")
            name = call.get("function_name") if isinstance(call, dict) else None
            plain = (isinstance(call, dict) and call.get("class") == "FUNCTION"
                     and isinstance(name, str)
                     and not call.get("schema") and not call.get("catalog"))
            if not plain or name_as_compared(name) not in _row_generators():
                raise ValueError(
                    "only named tables may be queried; table functions such as "
                    f"{str(name or '?').lower()}() are not permitted on the read path")

        if kind == "PIVOT":
            self._pivot(ref, ctes)

        # A subquery, VALUES, a row generator, or no FROM at all: what it
        # holds is walked like everything else.
        # A subquery here can name the columns of what stands before it.
        only_stored = frame is None or self._only_stored(frame)
        if frame is not None and kind not in {"EMPTY", "EMPTY_FROM"}:
            frame.other_sources = True
        if isinstance(ref.get("alias"), str) and ref.get("alias"):
            self._stands_for_a_relation(ref["alias"])
        if kind == "SUBQUERY":
            query = ref.get("subquery")
            named = _has_positional_names(query, ref.get("column_name_alias"))
            self.named_query(query, ctes, not named, within=(only_stored, frozenset()))
            self.others(ref, ctes, frame, skip=("subquery",))
        elif kind != "PIVOT":
            self.stored_before = only_stored
            self.others(ref, ctes, frame, skip=())
            self.stored_before = None

    def _pivot(self, ref: Dict[str, Any], ctes: FrozenSet[str]) -> None:
        """Walk a PIVOT or an UNPIVOT.

        What stands under it is a FROM of its own: the names in it are those
        of its source, and the query around it sees none of the source's
        tables, only what is made of them.  The rows it makes are of all rows
        of the source and, unless a GROUP BY names them, one for each
        different value of every column that is not used up: a table that
        stands there is read in full, whatever the query names, and no
        condition of the query around it rules out a file of it.
        """
        self.pivots = True
        inner = _Frame()
        inner.can_prune = False
        self.relation(ref.get("source"), ctes, inner)
        for position in inner.tables:
            self.all_columns[position] = True
        aggregates = ref.get("aggregates") or []
        for index, item in enumerate(aggregates):
            if isinstance(item, dict) and item.get("filter") is not None:
                # DuckDB (1.5.5) puts its own condition in the place of it.
                raise ValueError(
                    "a FILTER on the aggregate of a PIVOT is not applied by DuckDB; put the "
                    "condition in the query the PIVOT reads, or in a CASE inside the aggregate")
            first_rewrite = len(self.replacements)
            self.walk_slot(aggregates, index, item, ctes, inner)
            if len(aggregates) > 1 and isinstance(item, dict) and not item.get("alias"):
                # Its text is part of the names of the columns.
                self.name_sensitive_rewrites.update(
                    id(original) for _, _, original, _ in self.replacements[first_rewrite:])
        entries = [pivot.get("entries") or [] for pivot in ref.get("pivots") or []]
        if aggregates and math.prod(map(len, entries)) > PIVOT_BY_FILTERS and any(
                _text_is_not_the_value(value)
                for listed in entries for entry in listed for value in entry.get("values") or []):
            raise ValueError(
                f"a PIVOT by more than {PIVOT_BY_FILTERS} values with letters in them, or with 0.0 "
                "among them, is not answered: DuckDB would tell upper and lower case, and 0.0 and "
                "-0.0, apart there and nowhere else; name fewer values")
        # Columns it names without writing them as such: its GROUP BY, and
        # what an UNPIVOT turns.
        named = list(ref.get("groups") or [])
        if not aggregates:
            named += [value.get("value") for listed in entries for entry in listed
                      for value in entry.get("values") or []]
        self.columns.extend(([name_as_compared(name)], inner) for name in named if isinstance(name, str))
        self.others(ref, ctes, inner, skip=("source", "aggregates", "alias"))
        self.selects.append((inner, frozenset()))

    def names_of_stored_tables(self) -> Optional[Tuple[FrozenSet[str], FrozenSet[str]]]:
        """In a query with a PIVOT: the names that are written where nothing
        but stored tables is read, and those written where a stored table is
        read beside something else, or where that is not known.  A name in
        neither is one of what the query makes, as the columns of a PIVOT
        are, which no parser can tell from a table's.  None for any other
        query."""
        if not self.pivots:
            return None
        stored, perhaps = set(), set()
        for parts, frame in self.columns:
            tables = [at for at in frame.tables if not self.is_cte[at]] if frame is not None else []
            made = frame is not None and (frame.other_sources or len(tables) < len(frame.tables))
            if (tables and not made) or (len(parts) > 1 and self.own_table(parts[0], frame) is not None):
                stored.update(parts)
            elif tables or not made:
                perhaps.update(parts)
        return frozenset(stored), frozenset(perhaps - stored)

    def _right_side_apart(self, join: Dict[str, Any]) -> None:
        """Note what of the right side of a SEMI or ANTI join goes by a name
        the left side has too.

        Nothing but the join's own condition can name the right side, and
        DuckDB takes its names away after the join, by name: with
        ``orders ANTI JOIN archive.orders`` (two lakes' tables, ``orders``
        both of them in the query DuckDB is given) the left side lost its
        name as well.  A column of it was then not found, or was taken from
        the query around it: ``WHERE i.order_id IN (SELECT order_id FROM
        orders ANTI JOIN archive.orders USING (order_id))`` held for every
        row.  Such a right side is given a name of its own (``_read``); where
        a condition uses the name, which side it means cannot be told, and
        the query is refused.  So is one that is run as it is written, when
        DuckDB takes the two for one there: two equal aliases, or one table
        twice.
        """
        def as_duckdb_knows_it(ref):
            return True if ref.get("alias") else name_as_compared(ref.get("schema_name") or "")

        left: Dict[str, set] = {}
        for ref, name in _relations_seen(join.get("left")):
            left.setdefault(name, set()).add(as_duckdb_knows_it(ref))
        both = [(ref, name) for ref, name in _relations_seen(join.get("right")) if name in left]
        if not both:
            return
        for ref, name in both:
            if as_duckdb_knows_it(ref) in left[name]:
                self.one_name_as_written = self.one_name_as_written or name
        shared = {name for _, name in both}
        for part in _parts_of_conditions(join):
            if part in shared:
                self.not_apart = self.not_apart or part
                return
        self.apart.extend(ref for ref, _ in both)

    # -- queries -----------------------------------------------------------

    def named_query(self, value: Any, ctes: FrozenSet[str], names_matter: bool,
                    heads_the_result: bool = False,
                    within: Tuple[bool, FrozenSet[str]] = (True, frozenset())) -> None:
        """Walk a query that is part of another.  *heads_the_result* says
        that its names are the names of the query it is part of (the query
        after a WITH, the left side of a set operation), and so the result's
        where that one's are.  *within* says of the SELECT it stands in
        whether its columns are stored ones, and which names it gives."""
        previous = self.output_names_matter, self.heads_the_result
        around = self.derived_around, self.names_around, self.stored_before
        self.derived_around = self.derived_around or not within[0]
        self.names_around |= within[1]
        self.stored_before = None
        self.output_names_matter = names_matter
        self.heads_the_result = heads_the_result and self.heads_the_result
        try:
            self.walk(value, ctes, None)
        finally:
            self.output_names_matter, self.heads_the_result = previous
            self.derived_around, self.names_around, self.stored_before = around

    def preserve_quantified_names(self, indexes: tuple) -> None:
        """Get implicit names from DuckDB before changing any expression.

        Do not introduce a SELECT alias visible to a reference within that
        SELECT (including its ORDER BY), or guess a name for an expansion.
        A reference in an outer query must see the preserved name.
        """
        import duckdb

        def nodes(value):
            if isinstance(value, dict):
                yield value
                for child in value.values():
                    yield from nodes(child)
            elif isinstance(value, list):
                for child in value:
                    yield from nodes(child)

        def references(value, owner, name):
            if isinstance(value, list):
                return any(references(v, owner, name) for v in value)
            if not isinstance(value, dict):
                return False
            if value is not owner and value.get("type") == "SELECT_NODE":
                # A nested SELECT resolves a name projected by its own
                # derived table locally, even if the outer alias is new.
                source = value.get("from_table") or {}
                query = (source.get("subquery") or {}).get("node") or {}
                if (source.get("type") == "SUBQUERY" and not source.get("column_name_alias")
                        and any(name_as_compared(col.get("alias") or "") == name
                                for col in query.get("select_list", ()))):
                    return references(source, owner, name)
            if value.get("class") == "COLUMN_REF":
                return any(name_as_compared(part) == name for part in value.get("column_names", ()))
            return any(references(v, owner, name) for v in value.values())

        pending = []
        for first, end, item, owner in self.quantified_outputs:
            if not any(first <= at < end for at in indexes):
                continue
            probe = _statement_of(_ask(_READ, "SELECT 0")[0], "a column name")
            probe["node"]["select_list"] = [copy.deepcopy(item)]
            single = _Walk()
            single.query(probe["node"], frozenset())
            text = (_written_with_literals(probe, single, _without_locations(probe), {})
                    or _written_by_duckdb(probe, {}))
            name = duckdb.SQLExpression(text.removeprefix("SELECT ")).get_name()
            if (not name or any(n.get("class") == "STAR" and n.get("columns") for n in nodes(item))
                    or references(owner, owner, name_as_compared(name))):
                raise EngineReadingError(
                    "Cannot preserve the implicit column name without changing name binding. "
                    "Give the comparison an explicit alias or cast the subquery output to TIMESTAMPTZ.")
            pending.append((item, name, owner))
        for item, name, owner in pending:
            if any(str(n.get("function_name")).lower() == "alias" for n in nodes(item)):
                # DuckDB propagates a projection alias into alias(), even
                # through CASE and casts. Keep this expression in a child
                # slot with the same type and NULL behaviour.
                node = _statement_of(_ask(_READ, "SELECT coalesce(0, NULL)")[0], "a column name")
                wrapper = node["node"]["select_list"][0]
                wrapper["children"][0] = item
                items = owner["select_list"]
                position = next(i for i, expr in enumerate(items) if expr is item)
                items[position] = wrapper
                for i, (container, key, original, replacement) in enumerate(self.replacements):
                    if container is items and key == position:
                        self.replacements[i] = (wrapper["children"], 0, original, replacement)
                item = wrapper
            item["alias"] = name

    def right_columns(self, index, tables):
        """Plain columns selected from a single stored table. A missing
        column might bind in an enclosing scope, so check visibility later."""
        query = self.quantified_nodes[index]["subquery"]["node"]
        source = query.get("from_table")
        if (query.get("type") != "SELECT_NODE" or not source or source.get("type") != "BASE_TABLE"
                or source.get("column_name_alias") or query.get("group_expressions")):
            return False
        at = next((i for i, t in enumerate(self.tables) if t is source), None)
        if at is None or self.is_cte[at]:
            return False
        names = []
        for item in query.get("select_list", ()):
            parts = item.get("column_names") or ()
            if item.get("class") != "COLUMN_REF" or len(parts) != 1 or item.get("alias"):
                return False
            names.append(name_as_compared(parts[0]))
        return (tables[at].written, tuple(names)) if names else False

    def _names_of_the_result(self, node: Dict[str, Any]) -> None:
        """Mark the ORDER BY items of *node* that name a column of its result.

        ``SELECT SUM(val) AS t FROM t ORDER BY t`` orders by the sum: a bare
        name in ORDER BY is the result's column of that name before it is
        anything else, and the ORDER BY of a UNION has nothing but the
        result's columns to name.  Such a name is no reading of the table
        ``t`` as a whole row (see ``single_names``).
        """
        if node.get("type") == "SELECT_NODE":
            given = {name_as_compared(str(item.get("alias")))
                     for item in (node.get("select_list") or [])
                     if isinstance(item, dict) and item.get("alias")}
        else:
            given = None                      # every bare name is the result's
        for modifier in node.get("modifiers") or []:
            if not isinstance(modifier, dict):
                continue
            for order in modifier.get("orders") or []:
                item = order.get("expression") if isinstance(order, dict) else None
                if not isinstance(item, dict):
                    continue
                if item.get("class") == "STAR":
                    # ORDER BY ALL: by the columns of the result, whatever
                    # they are.  (ORDER BY COLUMNS('a|b') names the table's.)
                    if not any(item.get(part) for part in (
                            "relation_name", "expr", "exclude_list",
                            "replace_list", "rename_list")):
                        self.result_names.add(id(item))
                    continue
                if item.get("class") != "COLUMN_REF":
                    continue
                parts = item.get("column_names") or []
                if len(parts) == 1 and isinstance(parts[0], str) and (
                        given is None or name_as_compared(parts[0]) in given):
                    self.result_names.add(id(item))

    def query(self, node: Dict[str, Any], ctes: FrozenSet[str]) -> None:
        kind = node.get("type")
        visible = set(ctes)
        self._names_of_the_result(node)

        if kind == "CTE_NODE":
            # WITH name AS MATERIALIZED (query) child: the name is there for
            # the child only.
            name = node.get("ctename") or node.get("cte_name")
            query, child = node.get("query"), node.get("child")
            if not (isinstance(name, str) and name and isinstance(query, dict)
                    and isinstance(child, dict)):
                raise EngineReadingError(
                    f"DuckDB reads a CTE this module does not know; {_REFUSED}")
            self._stands_for_a_relation(name)
            self.named_query(query, frozenset(visible),
                             not _has_positional_names(query, node.get("aliases")))
            self.named_query(child, frozenset(visible | {name_as_compared(name)}),
                             self.output_names_matter, heads_the_result=True)
            self.others(node, frozenset(visible), None,
                        skip=("query", "child", "ctename", "cte_name", "type"))
            return

        # A CTE is there for the query its WITH belongs to, and in the
        # definitions of that WITH for the ones after it.  It is there in its
        # own definition only when that is a recursive one.  A name is left
        # for DuckDB to resolve only where DuckDB finds a CTE under it, so
        # where this differs from DuckDB it must name fewer: such a name is
        # then taken for a table, and a table nobody planned refuses the read.
        cte_map = node.get("cte_map")
        entries = cte_map.get("map") if isinstance(cte_map, dict) else None
        for entry in entries or []:
            name = entry.get("key") if isinstance(entry, dict) else None
            value = entry.get("value") if isinstance(entry, dict) else None
            if not isinstance(name, str) or not name or not isinstance(value, dict):
                raise EngineReadingError(
                    f"DuckDB reads a CTE this module does not know; {_REFUSED}")
            inner = value.get("query")
            inner = inner.get("node") if isinstance(inner, dict) else None
            within = set(visible)
            if isinstance(inner, dict) and inner.get("type") == "RECURSIVE_CTE_NODE":
                within.add(name_as_compared(name))
            self.named_query(value, frozenset(within),
                             not _has_positional_names(value.get("query"), value.get("aliases")))
            visible.add(name_as_compared(name))
            self._stands_for_a_relation(name)
        if cte_map is not None and entries is None and cte_map not in ({}, []):
            raise EngineReadingError(
                f"DuckDB reads a WITH this module does not know; {_REFUSED}")
        ctes = frozenset(visible)

        if kind == "SELECT_NODE":
            frame = _Frame()
            frame.can_prune = not bool(node.get("sample"))
            items = node.get("select_list") or []
            frame.items = items
            frame.aliases = frozenset(
                name_as_compared(str(item.get("alias"))) for item in items
                if isinstance(item, dict) and item.get("alias"))
            source = node.get("from_table")
            if source is not None:
                self.relation(source, ctes, frame)
            for index, item in enumerate(items):
                first_table, first_rewrite = len(self.tables), len(self.replacements)
                first_quantified = len(self.quantified_operands)
                self.walk_slot(items, index, item, ctes, frame)
                if isinstance(item, dict) and not item.get("alias") and item.get("class") != "STAR":
                    if any(not is_cte for is_cte in self.is_cte[first_table:]):
                        self.unnamed_subquery_output = True
                    elif self.output_names_matter:
                        self.name_sensitive_rewrites.update(
                            id(original) for _, _, original, _ in self.replacements[first_rewrite:]
                        )
                    if ((self.heads_the_result or self.output_names_matter)
                            and first_quantified < len(self.quantified_operands)):
                        self.quantified_outputs.append((first_quantified, len(self.quantified_operands), item, node))
            self.others(node, ctes, frame, skip=("cte_map", "from_table", "select_list", "type"))
            if frame.every_column:
                for position in frame.tables:
                    self.all_columns[position] = True
            self.selects.append((frame, _where_digests(node.get("where_clause"))))
            return

        # A set operation or a recursive CTE: each side is a query of its own.
        by_name = str(node.get("setop_type") or "").endswith("BY_NAME")
        self.named_query(node.get("left"), ctes, by_name or self.output_names_matter,
                         heads_the_result=True)
        self.named_query(node.get("right"), ctes, by_name)
        self.others(node, ctes, None, skip=("cte_map", "left", "right", "type"))

    # -- everything else ---------------------------------------------------

    def others(self, node: Dict[str, Any], ctes: FrozenSet[str],
               frame: Optional[_Frame], skip: Tuple[str, ...]) -> None:
        for key, value in node.items():
            if key in skip or key == "query_location":
                continue
            self.walk_slot(node, key, value, ctes, frame)

    def walk_slot(self, container, key, value, ctes: FrozenSet[str],
                  frame: Optional[_Frame]) -> None:
        replaced = self.walk(value, ctes, frame)
        if (replaced is not None or _truth_test(value) is not None
                or isinstance(value, dict) and value.get("class") == "CONSTANT"
                and _literal_text(value) is not None):
            self.replacements.append((container, key, value, replaced))

    def walk(self, node: Any, ctes: FrozenSet[str],
             frame: Optional[_Frame]) -> Optional[Dict[str, Any]]:
        """Walk *node*.  Returns what is to be written in its place, if
        anything; nothing is replaced here."""
        if isinstance(node, list):
            for position, item in enumerate(node):
                self.walk_slot(node, position, item, ctes, frame)
            return None
        if not isinstance(node, dict):
            return None

        kind = node.get("type")
        expression = node.get("class")
        if expression is None:
            # ``type`` is a name for a node and a dictionary for a value.
            if not isinstance(kind, str):
                self.others(node, ctes, frame, skip=())
                return None
            if kind in _QUERY_NODES:
                self.query(node, ctes)
                return None
            if kind in _RELATIONS:
                # A relation where none is expected: one that is read without
                # having been looked at.
                raise EngineReadingError(
                    f"DuckDB reads a relation where this module expects "
                    f"none; {_REFUSED}")
            self.others(node, ctes, frame, skip=())
            return None

        name = node.get("function_name")
        if isinstance(name, str) and name:
            # Folded as far as Python folds: more names are one than to
            # DuckDB, so a name is refused here wherever DuckDB would find
            # the refused function under it, and in a few places more.
            _refuse_function(name.casefold())
            qualifier = [
                name_as_compared(part) for part in (node.get("catalog"), node.get("schema"))
                if isinstance(part, str) and part
            ]
            if qualifier:
                # The binder may resolve x.f() or t.x.f() as a call on x.
                self.columns.append((qualifier, frame))
                if len(qualifier) == 1:
                    self.single_names.add(qualifier[0])
        if is_a_hazard(node):
            stored = self.stored_before
            if stored is None:
                stored = frame is not None and self._only_stored(frame)
            self.hazards.append((node, functools.partial(
                self.column_is, frame, self.derived_around or not stored,
                self.names_around, self.parameters)))

        if expression == "SUBQUERY":
            if node.get("subquery_type") == "ANY":
                subquery = (node.get("subquery") or {}).get("node") or {}
                items = subquery.get("select_list") or []
                left = node.get("child") or {}
                right = _temporal_operand(items[0] if len(items) == 1 else None)
                # Automatic conversion must retain the right operand's
                # precision. TIMESTAMPTZ holds microseconds.
                scalar = right[0] == "local" and right[1] != "TIMESTAMP_NS" and (
                    items[0].get("class") == "CONSTANT" or
                    (items[0].get("child") or {}).get("class") in {"COLUMN_REF", "CONSTANT"}
                )
                source = None
                if frame is not None and not frame.other_sources and len(frame.tables) == 1:
                    position = frame.tables[0]
                    parts = left.get("column_names") or []
                    table = self.tables[position]
                    qualifier = table.get("alias") or table.get("table_name")
                    if (not self.is_cte[position] and not table.get("column_name_alias") and (len(parts) == 1 or
                            (len(parts) == 2 and name_as_compared(parts[0]) == name_as_compared(qualifier)))):
                        source = (table.get("schema_name") or "", table["table_name"])
                self.quantified_operands.append((
                    _temporal_operand(left),
                    right,
                    source,
                    scalar,
                ))
                self.quantified_nodes.append(node)
                self.quantified_sides.append((
                    self._left_side(left, frame),
                    len(items) == 1 and subquery.get("type") == "SELECT_NODE"
                    and _holds_no_local_time(items[0]),
                ))
            self.named_query(node.get("subquery"), ctes, False, within=(
                frame is not None and self._only_stored(frame),
                frame.aliases if frame is not None else frozenset()))
            self.others(node, ctes, frame, skip=("subquery",))
            return None
        if expression == "COLUMN_REF":
            parts = [name_as_compared(p) for p in (node.get("column_names") or [])
                     if isinstance(p, str)]
            if id(node) in self.result_names:
                # ORDER BY total, where the SELECT list gives a ``total``:
                # the result's column, whatever the tables have.  No name of
                # a column of theirs, and no reading of a table as a row.
                pass
            elif parts:
                self.columns.append((parts, frame))
                if len(parts) == 1:
                    self.single_names.add(parts[0])
        elif expression == "STAR":
            relation = node.get("relation_name")
            if id(node) in self.result_names:
                pass                                  # ORDER BY ALL
            elif isinstance(relation, str) and relation:
                # x.* : a table of the query, or a column that is a struct.
                self.star_relations.add(name_as_compared(relation))
                self.names.add(name_as_compared(relation))
            elif frame is not None:
                frame.every_column = True
            else:
                self.every_column_everywhere = True
        elif expression == "POSITIONAL_REFERENCE":
            # #1 is the first column of what the FROM gives, and is named so.
            if frame is not None:
                frame.every_column = True
            else:
                self.every_column_everywhere = True
        elif expression == "CONSTANT":
            return _written_as_it_is_read(node)
        elif expression not in _KNOWN_EXPRESSIONS:
            self.every_column_everywhere = True

        first_rewrite = len(self.replacements)
        parameters = self.parameters
        if expression == "LAMBDA":
            named = node.get("lhs") or {}
            self.parameters = parameters | frozenset(
                name_as_compared(part) for item in [named, *(named.get("children") or [])]
                for part in item.get("column_names") or [] if isinstance(part, str))
        self.others(node, ctes, frame, skip=())
        self.parameters = parameters
        if isinstance(name, str) and name.casefold() == "alias":
            self.name_sensitive_rewrites.update(
                id(original) for _, _, original, _ in self.replacements[first_rewrite:]
            )
        return None


def _refuse_function(name: str) -> None:
    """The read gate's own test of a function, by the name DuckDB reads."""
    _gate_refuses_function(name)


def _row_generators() -> FrozenSet[str]:
    """The table functions the read gate admits: they make rows of the values
    they are handed and open nothing."""
    return _LATERAL_ROW_GENERATORS


# ---------------------------------------------------------------------------
# A row bound
# ---------------------------------------------------------------------------

def _bound_rows(node: Dict[str, Any], row_cap: int) -> None:
    """Hold the statement to *row_cap* rows: its LIMIT is set to the cap when
    it has none or a larger one, and left alone when it asks for fewer.

    The bound is put into DuckDB's reading, where the statement keeps what it
    meant: until 3.5.9 it was put into SQLGlot's writing of the query, and the
    whole query was rewritten for it.
    """
    modifiers = node.get("modifiers")
    if modifiers is None:
        modifiers = node["modifiers"] = []
    if not isinstance(modifiers, list):
        raise EngineReadingError(
            f"DuckDB reads a row bound this module does not know; {_REFUSED}")
    limits = [m for m in modifiers
              if isinstance(m, dict) and str(m.get("type") or "").startswith("LIMIT")]
    wanted = _pattern("limit")
    wanted["limit"]["value"]["value"] = int(row_cap)
    if int(row_cap) >= 2 ** 31:
        wanted["limit"]["value"]["type"] = {"id": "BIGINT"}
    if not limits:
        modifiers.append(wanted)
        return
    if len(limits) > 1 or limits[0].get("type") != "LIMIT_MODIFIER":
        raise ValueError(
            "this query's row bound is not a plain number of rows (LIMIT n), "
            f"so it cannot be held to {int(row_cap)} rows; write its LIMIT "
            f"as a number")
    limit = limits[0].get("limit")
    if limit is None:
        limits[0]["limit"] = wanted["limit"]          # OFFSET alone
        return
    held = limit.get("value") if isinstance(limit, dict) else None
    value = held.get("value") if isinstance(held, dict) else None
    if (not isinstance(limit, dict) or limit.get("class") != "CONSTANT"
            or isinstance(value, bool)):
        raise ValueError(
            "this query's row bound is not a plain number of rows (LIMIT n), "
            f"so it cannot be held to {int(row_cap)} rows; write its LIMIT "
            f"as a number")
    if held.get("is_null", False):
        limits[0]["limit"] = wanted["limit"]          # LIMIT NULL: no bound
        return
    if not isinstance(value, int):
        raise ValueError(
            "this query's row bound is not a plain number of rows (LIMIT n), "
            f"so it cannot be held to {int(row_cap)} rows; write its LIMIT "
            f"as a number")
    if value > int(row_cap):
        limits[0]["limit"] = wanted["limit"]


# ---------------------------------------------------------------------------
# The reading
# ---------------------------------------------------------------------------

def engine_reading(sql: str, row_cap: Optional[int] = None, *, local_quantifiers: tuple = ()) -> EngineReading:
    """DuckDB's reading of *sql*, judged, and written back with a placeholder
    for each table (see the module text).

    *row_cap* holds the statement to that many rows (``_bound_rows``).

    Raises ``ValueError`` for a statement the read path does not admit, and
    ``EngineReadingError`` (a ``ValueError``) when DuckDB cannot read the
    text, or cannot write its reading back as the same statement.
    """
    if not isinstance(sql, str) or not sql.strip():
        raise EngineReadingError("there is no query to read")
    cap = None if row_cap is None else int(row_cap)
    if len(sql) > _REMEMBERED_CHARS:
        return _read.__wrapped__(sql, cap, local_quantifiers)
    return _read(sql, cap, local_quantifiers)


#: A SELECT of one table, or of none, with nothing in it but a select list
#: and modifiers, as DuckDB's parser gives it: the fields of the node, and of
#: the relation it reads, at the values they have when the query does not use
#: them; and beside them the fields that say nothing of the rows, or that the
#: caller judges.  A statement is taken for a plain one only when it has these
#: fields at these values, and no other.  It is not searched for the clauses
#: that group, drop, order or multiply rows: ``GROUP BY ALL`` is one, is a
#: value of ``aggregate_handling`` and leaves ``group_expressions`` empty, and
#: a list of clauses to look for did not have it.
_PLAIN_SELECT = ({
    "type": "SELECT_NODE", "cte_map": {"map": []}, "where_clause": None, "group_expressions": [],
    "group_sets": [], "having": None, "qualify": None, "sample": None,
}, frozenset({"select_list", "modifiers", "from_table", "aggregate_handling", "query_location"}))
_ONE_TABLE = ({
    "type": "BASE_TABLE", "column_name_alias": [], "sample": None, "at_clause": None,
}, frozenset({"catalog_name", "schema_name", "table_name", "alias", "query_location"}))
_NO_TABLE = ({"type": "EMPTY", "alias": "", "sample": None}, frozenset({"query_location"}))


def _is_only(tree: Any, plain: Dict[str, Any], besides: FrozenSet[str]) -> bool:
    return (isinstance(tree, dict) and len(tree.keys() - besides) == len(plain)
            and all(key in tree and tree[key] == value for key, value in plain.items()))


def _plain_select(node: Dict[str, Any], relation: Tuple[Dict[str, Any], FrozenSet[str]],
                  grouped_by_all: bool = False) -> bool:
    """Whether *node* reads *relation* (``_ONE_TABLE`` or ``_NO_TABLE``) and
    does nothing to its rows but what its select list and its modifiers say,
    which the caller judges.

    *grouped_by_all* also takes ``GROUP BY ALL``, for a caller that asks only
    how many rows the table has, or whether it has any: the answer to either
    is the same however the rows are grouped."""
    return (_is_only(node, *_PLAIN_SELECT) and _is_only(node.get("from_table"), *relation)
            and (node.get("aggregate_handling") == "STANDARD_HANDLING"
                 or grouped_by_all and node.get("aggregate_handling") == "FORCE_AGGREGATES"))


def _temporal_operand(expression) -> Tuple[str, str]:
    """The kind of a quantified comparison operand the syntax alone proves."""
    if not isinstance(expression, dict):
        return "unknown", ""
    kind = expression.get("class")
    if kind == "COLUMN_REF":
        names = expression.get("column_names") or []
        name = name_as_compared(names[-1]) if names else ""
        return "column", name
    type_id = (expression.get("cast_type") or {}).get("id")
    if kind == "CONSTANT":
        type_id = ((expression.get("value") or {}).get("type") or {}).get("id")
    if type_id in {"TIMESTAMP_TZ", "TIMESTAMP WITH TIME ZONE"}:
        return "zoned", ""
    if type_id in {"DATE", "TIMESTAMP", "TIMESTAMP_MS", "TIMESTAMP_NS", "TIMESTAMP_SEC"}:
        return "local", type_id
    if kind == "CONSTANT" or (kind == "CAST" and type_id and type_id not in {"USER", "UNBOUND"}):
        return "other", ""
    return "unknown", ""


#: The types DuckDB turns into a TIMESTAMP WITH TIME ZONE taking them for UTC
#: on the subquery's side of a quantified comparison, and the types this
#: module has only the name of.
_LOCAL_TIME_OR_UNKNOWN = frozenset({
    "DATE", "TIMESTAMP", "TIMESTAMP_MS", "TIMESTAMP_NS", "TIMESTAMP_SEC", "TIMESTAMP_S",
    "UNBOUND", "USER", "ANY",
})


def _names_a_local_time(type_node: Any) -> bool:
    """Whether a type of the tree is, or holds anywhere in it, a DATE or a
    timestamp without a zone, or a type this module has only the name of."""
    if isinstance(type_node, list):
        return any(_names_a_local_time(item) for item in type_node)
    if not isinstance(type_node, dict):
        return False
    if type_node.get("id") in _LOCAL_TIME_OR_UNKNOWN:
        return True
    return any(_names_a_local_time(value) for value in type_node.values())


def _holds_no_local_time(expression: Any) -> bool:
    """Whether the one column of a quantified subquery is a constant or a
    cast whose type holds no DATE and no timestamp without a zone: nothing
    of it is then turned into a timestamp with one."""
    if not isinstance(expression, dict):
        return False
    if (expression.get("class") == "FUNCTION" and not expression.get("schema")
            and not expression.get("catalog") and expression.get("function_name") in {"upper", "lower"}):
        return True
    if expression.get("class") == "CONSTANT":
        held = expression.get("value")
        return isinstance(held, dict) and isinstance(held.get("type"), dict) \
            and bool(held["type"].get("id")) and not _names_a_local_time(held["type"])
    if expression.get("class") == "CAST":
        kind = expression.get("cast_type")
        return isinstance(kind, dict) and bool(kind.get("id")) and not _names_a_local_time(kind)
    return False


def _literal_limit(node: Dict[str, Any]) -> Optional[int]:
    modifiers = node.get("modifiers") or []
    if len(modifiers) != 1 or modifiers[0].get("type") != "LIMIT_MODIFIER":
        return None
    limit = modifiers[0].get("limit") or {}
    offset = modifiers[0].get("offset") or {}
    n = (limit.get("value") or {}).get("value")
    skip = (offset.get("value") or {}).get("value") if offset else 0
    if type(n) is int and n >= 0 and type(skip) is int and skip >= 0 and n + skip < 2 ** 63:
        return n + skip
    return None


def _counts_rows_only(node: Dict[str, Any]) -> bool:
    items = node.get("select_list") or []
    return (
        bool(items)
        and all(item.get("function_name") == "count_star" and item.get("class") == "FUNCTION"
                and not item.get("filter") and not item.get("children") and not item.get("distinct")
                and not (item.get("order_bys") or {}).get("orders") for item in items)
        and (not node.get("modifiers") or _literal_limit(node) is not None)
        and _plain_select(node, _ONE_TABLE, grouped_by_all=True)
    )


def _limit_for_row_policy(node: Dict[str, Any]) -> Optional[int]:
    """The number of permitted rows the query can be answered from, whichever
    rows they are; ``None`` when it needs them all.

    A row bound is one for a SELECT that hands on a row for each row of a
    table and does nothing else.  Whatever else stands in the statement
    (``_plain_select``: a grouping, GROUP BY ALL among them, a DISTINCT, an
    ORDER BY, a sample, a join, ...) is done to all the permitted rows before
    the bound is taken, and over a bounded copy it is done to other rows."""
    items = node.get("select_list") or []
    bound = _literal_limit(node)
    if bound is not None and all(
        item.get("class") in {"COLUMN_REF", "CONSTANT", "STAR"}
        and not any(item.get(key) for key in ("expr", "exclude_list", "replace_list", "rename_list"))
        for item in items
    ) and _plain_select(node, _ONE_TABLE):
        return bound
    if (len(items) == 1 and items[0].get("subquery_type") == "EXISTS" and not node.get("modifiers")
            and _plain_select(node, _NO_TABLE, grouped_by_all=True)):
        subquery = (items[0].get("subquery") or {}).get("node") or {}
        if (not subquery.get("modifiers") and _plain_select(subquery, _ONE_TABLE, grouped_by_all=True)
                and all(expr.get("class") in {"COLUMN_REF", "CONSTANT"}
                        for expr in subquery.get("select_list") or ())):
            return 1
    return None


@functools.lru_cache(maxsize=1)
def _quantified_cast_query():
    return _statement_of(_ask(_READ, f"SELECT CAST(v AS TIMESTAMPTZ) FROM (SELECT 0) AS __st_{_NONCE}(v)")[0],
                         "a quantified timestamp comparison")


@functools.lru_cache(maxsize=512)
def _read(sql: str, row_cap: Optional[int], local_quantifiers: tuple = ()) -> EngineReading:
    try:
        answered = _ask(_READ, sql)
    except Exception as e:
        raise EngineReadingError(
            f"DuckDB could not be asked how it reads the query "
            f"({type(e).__name__}); {_REFUSED}") from None
    statement = _statement_of(answered[0], "this query")
    node = statement.get("node")
    if not isinstance(node, dict) or node.get("type") not in _QUERY_NODES:
        raise ValueError("only SELECT queries are permitted on the read path")

    # And whether the query can hold a value with a zone, as it is written.
    try:
        may_hold_a_zone = _may_hold_a_zone(statement, _zoned_functions())
    except Exception:                                      # pragma: no cover
        may_hold_a_zone = True
    makes_date = _makes_a_date(statement)
    distinct_beside_or = _distinct_beside_or(statement)
    unsafe = unsafe_optimizers(sql, statement)
    counts_rows_only = _counts_rows_only(node)
    row_policy_limit = _limit_for_row_policy(node)
    first_rows_sorted_by = _first_rows_by_window(statement)

    walk = _Walk()
    walk.query(node, frozenset())
    for call, column_is in walk.hazards:
        refuse_a_hazard(call, column_is)
    if local_quantifiers:
        walk.preserve_quantified_names(local_quantifiers)

    for position, table in enumerate(walk.tables):
        alias_or_name = name_as_compared(table.get("alias") or table.get("table_name") or "")
        # x.* names it, or it is read as a whole row (SELECT t FROM t: DuckDB
        # looks for a column of that name first, and then for the table).
        if alias_or_name in walk.star_relations or alias_or_name in walk.single_names:
            walk.all_columns[position] = True
    if walk.every_column_everywhere:
        walk.all_columns = [True] * len(walk.tables)

    if row_cap is not None:
        _bound_rows(node, row_cap)

    # Which table a name could be a column of.  ``o.id`` asks ``id`` of what
    # the query knows as ``o``, and of nothing else.  A name written alone
    # could be any table's, and so could every part of ``a.b`` where ``a``
    # stands for no relation of the query: a field of a struct, or a table
    # the query does not have.
    #
    # What a name is written after (``o``) could itself be a column, a
    # struct, of a table DuckDB looks in before it comes to what the query
    # calls ``o``: it is carried for every table.  Not where ``o`` is a
    # table of the very SELECT the name is written in and nothing else is
    # called so: DuckDB looks in that table first, and the column is asked
    # of that table by name (``EngineTable.asks``).  Most names of most
    # queries are of that kind, and a view that is not asked for them is
    # the same view for every query that reads the same columns.
    anywhere = set(walk.names)
    asked_of: Dict[str, set] = {}
    asks: List[set] = [set() for _ in walk.tables]
    for parts, frame in walk.columns:
        if len(parts) > 1 and parts[0] in walk.relations:
            asked_of.setdefault(parts[0], set()).add(parts[1])
            own = walk.own_table(parts[0], frame)
            if own is None:
                anywhere.add(parts[0])
            else:
                asks[own].add(parts[1])
        else:
            anywhere.update(parts)

    # The view stands where the table stood, under the name the query knows
    # the table by.  Tables the query writes alike are one table to every
    # reader of it, and get one placeholder.
    tables: List[EngineTable] = []
    placeholders: Dict[Tuple[str, str, str], str] = {}
    for position, table in enumerate(walk.tables):
        schema = table.get("schema_name") or ""
        name = table["table_name"]
        alias = table.get("alias") or ""
        placeholder = ""
        if not walk.is_cte[position]:
            placeholder = placeholders.setdefault(
                (schema, name, alias or name), f"__st_{_NONCE}_{len(placeholders)}__")
        tables.append(EngineTable(
            schema=schema, name=name, alias=alias,
            is_cte=walk.is_cte[position],
            all_columns=walk.all_columns[position],
            placeholder=placeholder,
            asks=frozenset(asks[position]),
        ))
        if walk.is_cte[position]:
            continue
        table["table_name"] = placeholder
        table["schema_name"] = ""
        if not alias:
            table["alias"] = name
    # A query with an unnamed output of a subquery is run as it is written,
    # over views that have the names of its tables: two lakes' tables are told
    # apart there.
    one_name = walk.one_name_as_written if walk.unnamed_subquery_output else walk.not_apart
    if one_name is not None:
        raise ValueError(
            f"both sides of a SEMI or ANTI JOIN are called '{one_name}'; "
            f"give each table an alias of its own")
    if not walk.unnamed_subquery_output:
        for position, ref in enumerate(walk.apart):
            ref["alias"] = f"__st_{_NONCE}_right_{position}__"
    expected = {placeholder: sum(1 for t in tables if t.placeholder == placeholder)
                for placeholder in placeholders.values()}
    selects = []
    for frame, digests in walk.selects:
        physical = [at for at in frame.tables if not tables[at].is_cte]
        if physical:
            selects.append(EngineSelect(
                tables=tuple(sorted(tables[at].written for at in physical)),
                alone=len(frame.tables) == 1 and not frame.other_sources,
                bounded=frozenset(tables[at].written for at in physical
                                  if frame.can_prune and not walk.tables[at].get("column_name_alias")),
                conditions=digests,
            ))

    sides = []
    for index, (left, right) in enumerate(walk.quantified_sides):
        left = walk.quantified_side(left)
        if isinstance(left, tuple):
            left = (tuple(tables[at].written for at in left[0]), left[1])
        sides.append((left, right or walk.right_columns(index, tables)))

    for index in local_quantifiers:
        quantified = walk.quantified_nodes[index]
        wrapped = copy.deepcopy(_quantified_cast_query())
        wrapped["node"]["from_table"]["subquery"] = quantified["subquery"]
        quantified["subquery"] = wrapped

    # The query with its tables replaced and its local-time comparison made
    # explicit: what any
    # writing of it has to be read back as.
    as_it_is = _without_locations(statement)

    # DuckDB's own writing, of the tree with the constants and the names that
    # make DuckDB read it back as it is (see the module text).
    # A rewritten subquery has a different implicit output name. Supplying an
    # explicit alias changes binding inside the SELECT. The executor binds
    # the planned relations under their original names instead.
    template = sql if walk.unnamed_subquery_output else _written_with_literals(
        statement, walk, as_it_is, expected,
    )
    if template is None:
        template = _written_otherwise(sql, statement, walk, placeholders, as_it_is, expected, row_cap)

    return EngineReading(
        template=template,
        tables=tuple(tables),
        names=frozenset(anywhere),
        names_of=tuple(sorted((known, frozenset(names)) for known, names in asked_of.items())),
        conditions=frozenset().union(*(digests for _, digests in walk.selects)),
        may_hold_a_zone=may_hold_a_zone,
        makes_date=makes_date,
        distinct_beside_or=distinct_beside_or,
        counts_rows_only=counts_rows_only,
        row_policy_limit=row_policy_limit,
        selects=tuple(selects),
        original_relations=walk.unnamed_subquery_output,
        quantified_operands=tuple(walk.quantified_operands),
        quantified_sides=tuple(sides),
        unsafe_optimizers=unsafe,
        first_rows_sorted_by=first_rows_sorted_by,
        names_of_stored_tables=walk.names_of_stored_tables(),
    )


def _written_otherwise(
        sql: str,
        statement: Dict[str, Any],
        walk: _Walk,
        placeholders: Dict[Tuple[str, str, str], str],
        as_it_is: Dict[str, Any],
        expected: Dict[str, int],
        row_cap: Optional[int],
) -> str:
    """A writing of *statement* DuckDB reads as the query, once the one that
    keeps its literals (``_written_with_literals``) is not: DuckDB's own,
    SQLGlot's, and DuckDB's with each cross join named as one."""
    def by_duckdb() -> str:
        for container, key, _constant, replacement in walk.replacements:
            if replacement is not None:
                container[key] = replacement
        try:
            return _written_by_duckdb(statement, expected)
        finally:
            for container, key, constant, _replacement in reversed(walk.replacements):
                container[key] = constant

    # Its writing of the literals changes the name of an unnamed output.
    keeps_names = not walk.name_sensitive_rewrites
    refusal = EngineReadingError(
        "DuckDB cannot rewrite an unnamed expression while keeping its name; "
        "give the column an alias"
    )
    if keeps_names:
        try:
            return by_duckdb()
        except EngineReadingError as unfaithful:
            refusal = unfaithful
        written = _written_by_sqlglot(sql, placeholders, as_it_is, expected, row_cap)
        if written is not None:
            return written
    if _cross_joins_named(statement):
        written = _written_with_literals(statement, walk, _without_locations(statement), expected)
        if written is not None:
            return written
        if keeps_names:
            try:
                return by_duckdb()
            except EngineReadingError:
                pass
    raise refusal


def _cross_joins_named(node: Any) -> bool:
    """Make the CROSS JOINs of the tree under *node* that DuckDB does not
    write as they are INNER JOINs on a condition that always holds; whether
    there was one and it could be done.

    DuckDB writes a cross join as a comma, and ``a CROSS JOIN b JOIN c ON
    ...`` as ``a, b JOIN c ON ...``, where the condition cannot name ``a``:
    another tree, and the query was refused.  The rows, their columns and the
    order of the columns are the same.  The cross joins a FROM clause is a
    list of (``a, b, c``) stay as they are.

    Not where a join stands on the right of a join and may name something
    outside itself: there DuckDB (1.5.5) does not give the two the same rows.
    """
    found: List[Dict[str, Any]] = []
    pending: List[Tuple[Any, bool]] = [(node, True)]         # ..., in a list of relations
    while pending:
        item, listed = pending.pop()
        if isinstance(item, list):
            pending.extend((child, True) for child in item)
        elif isinstance(item, dict):
            cross = item.get("type") == "JOIN" and item.get("ref_type") == "CROSS"
            if cross and not listed:
                found.append(item)
            if item.get("type") == "JOIN" and (item.get("right") or {}).get("type") == "JOIN" \
                    and ((cross and not listed) or _holds_a_cross_join(item["right"])) \
                    and _may_name_what_is_outside(item["right"]):
                return False
            pending.extend((value, (cross and listed) if key == "left" else key not in ("right", "source"))
                           for key, value in item.items())
    for join in found:
        join.update(ref_type="REGULAR", join_type="INNER", condition=_pattern("always"))
    return bool(found)


def _holds_a_cross_join(relation: Any) -> bool:
    if not isinstance(relation, dict) or relation.get("type") != "JOIN":
        return False
    return (relation.get("ref_type") == "CROSS" or _holds_a_cross_join(relation.get("left"))
            or _holds_a_cross_join(relation.get("right")))


def _may_name_what_is_outside(item: Any, known: FrozenSet[str] = frozenset()) -> bool:
    """Whether a column named in *item*, a relation, may be one of something
    that is not in it.  A name with no qualifier may.  *known* are the
    relations of *item* that can be named where this one stands."""
    if isinstance(item, list):
        return any(_may_name_what_is_outside(child, known) for child in item)
    if not isinstance(item, dict):
        return False
    if item.get("class") == "COLUMN_REF":
        parts = item.get("column_names") or [""]
        return len(parts) < 2 or name_as_compared(str(parts[0])) not in known
    if item.get("relation_name"):                             # x.*
        return name_as_compared(str(item["relation_name"])) not in known
    source = item.get("from_table") if item.get("type") == "SELECT_NODE" else item
    sides = [source]
    while sides:
        side = sides.pop()
        # (The type of a constant's value is a dictionary, not a name.)
        kind = side.get("type") if isinstance(side, dict) and "class" not in side else None
        if kind == "JOIN":
            sides += [side.get("left"), side.get("right")]
        elif isinstance(kind, str) and kind in _RELATIONS:
            known = known | {name_as_compared(str(side.get("alias") or side.get("table_name") or ""))}
    return any(_may_name_what_is_outside(child, known) for child in item.values())


def _placed(written: str, expected: Dict[str, int]) -> bool:
    """Whether each placeholder stands in *written* once for every table it
    stands for."""
    return all(written.count(placeholder) == count
               for placeholder, count in expected.items())


def _column_mark(mark: str, alias: str = "") -> Dict[str, Any]:
    node = _pattern("column_mark")
    node["column_names"] = [mark]
    node["alias"] = alias
    return node


def _written_with_literals(statement, walk, wanted, expected) -> Optional[str]:
    """Write literals without changing their bound type or implicit name.

    The formatter writes exponent literals as decimals, and some numeric
    predicates as casts. Replace placeholders in its output and validate the
    whole statement with DuckDB once more before the caller can execute it.
    """
    if not walk.replacements:
        return None
    truth_operands = {id(original["right"]) for _, _, original, _ in walk.replacements
                      if _truth_test(original) is not None}
    changed = []
    substitutions = {}
    try:
        for index, (container, key, original, _) in enumerate(walk.replacements):
            if id(original) in truth_operands:
                continue
            mark = f"__st_{_NONCE}_literal_{index}__"
            alias = original.get("alias") or ""
            truth = _truth_test(original)
            if truth is not None:
                end = mark + "end"
                marked = _pattern("function_mark")
                marked["alias"] = alias
                marked["function_name"] = mark
                marked["children"] = [original["left"]["child"], _column_mark(end)]
                substitutions[f"{mark}("] = "(("
                substitutions[f", {end})"] = f") {truth})"
            else:
                literal = _literal_text(original)
                if literal is None:
                    return None
                marked = _column_mark(mark, alias)
                substitutions[mark] = f"({literal})" if literal.startswith("-") else literal
            changed.append((container, key, original))
            container[key] = marked
        document = json.dumps({"error": False, "statements": [statement]})
        written = _ask("SELECT json_deserialize_sql(?::JSON)", document)[0]
    except Exception:
        return None
    finally:
        for container, key, original in reversed(changed):
            container[key] = original

    if not isinstance(written, str):
        return None
    for mark, literal in substitutions.items():
        if written.count(mark) != 1:
            return None
        written = written.replace(mark, literal)
    if not _placed(written, expected):
        return None
    try:
        read_back = _statement_of(_ask(_READ, written)[0], "the literal-preserving query")
        observed = _without_locations(read_back)
        if _first_difference(_values_as_they_are(wanted), _values_as_they_are(observed)):
            return None
    except Exception:
        return None
    return written


def _written_by_duckdb(statement: Dict[str, Any], expected: Dict[str, int]) -> str:
    """DuckDB's writing of *statement*, if DuckDB reads it back as that."""
    wanted = _without_locations(statement)
    try:
        written, read_back = _ask(
            _WRITE, json.dumps({"error": False, "statements": [statement]}))
    except Exception as e:
        raise EngineReadingError(
            f"DuckDB could not write its reading of the query back "
            f"({type(e).__name__}: {str(e).splitlines()[0][:160]}); {_REFUSED}") from None
    if not isinstance(written, str) or not written.strip():
        raise EngineReadingError(
            f"DuckDB wrote nothing for its reading of the query; {_REFUSED}")
    again = _without_locations(_statement_of(read_back, "its own writing of the query"))
    difference = _first_difference(_values_as_they_are(wanted), _values_as_they_are(again))
    if difference:
        raise EngineReadingError(
            "DuckDB does not read its own writing of this query as the query "
            f"(they differ at {difference}); {_REFUSED}")
    if not _placed(written, expected):
        raise EngineReadingError(
            f"a table of the query could not be placed in DuckDB's "
            f"writing of it; {_REFUSED}")
    return written


def _written_by_sqlglot(
        sql: str,
        placeholders: Dict[Tuple[str, str, str], str],
        as_it_is: Dict[str, Any],
        expected: Dict[str, int],
        row_cap: Optional[int],
) -> Optional[str]:
    """SQLGlot's writing of *sql* with the placeholders for its tables, if
    DuckDB reads it as *as_it_is*: the query's own tree, tables replaced.

    The second way to the same end, for a query DuckDB does not read back
    from its own writing.  What SQLGlot's writing changes of a query is why
    DuckDB is not sent it unseen; here it is sent only when DuckDB has read
    it as the query, node for node.  ``None`` when it has not.
    """
    try:
        import sqlglot

        from supertable.engine.engine_common import write_query_for_transpiling
        from supertable.utils.sql_compat import table_reading_keys, written_table
        from supertable.utils.sql_read import limited

        names: Dict[str, str] = {}
        for table, key in table_reading_keys(sqlglot.parse_one(sql, read=limited("duckdb"))):
            if key is None:
                continue
            schema, name, alias = written_table(table)
            placeholder = placeholders.get((schema, name, alias or name))
            if placeholder is None or names.setdefault(key, placeholder) != placeholder:
                return None
        written = write_query_for_transpiling(sql, names, row_cap=row_cap)
        again = _without_locations(_statement_of(
            _ask(_READ, written)[0], "SQLGlot's writing of the query"))
    except Exception:
        return None
    if _first_difference(_values_as_they_are(as_it_is), _values_as_they_are(again)) \
            or not _placed(written, expected):
        return None
    return written
