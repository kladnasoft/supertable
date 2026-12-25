# supertable/utils/sql_read.py
"""Reading SQL text with SQLGlot's parser, and giving up in time.

The parser tries one reading of a text and, where that was wrong, goes back
and tries the next.  For some texts it does so at every level, and every
level doubles the work: joins without ON (``FROM t JOIN t JOIN t ...``),
``date(date(date(...``, ``varchar(varchar(...``, ``struct(struct(...``.  150
characters then keep a processor busy for minutes, and whoever may send a
query can send them.

An ordinary statement goes back over few of its words, however long it is.
So the words are counted that the parser goes back over, and a text where it
goes back several times as far as the text is long is refused with
:class:`QueryTooTangled`.  The count holds for every such shape, not only for
the known ones.

Some work grows like that without a step back.  It is counted as well, as the
words it would be:

* a PIVOT over several columns gets a column for every combination of their
  values, an INTERVAL's text is searched from each of its characters, and
  every ``|>`` copies the query before it;
* where SQLGlot writes a query out, it writes the arguments of some calls
  (``instr(a, b, c)``) two or three times;
* DuckDB reads the query next, and nothing stops it there.  It makes every
  grouping set of a CUBE or a ROLLUP, copies what a ``CASE x WHEN`` compares
  for each of its WHENs and a ``WINDOW w`` for each ``OVER w``, and takes
  twice as long for every ``->`` inside another.

Give ``limited("duckdb")`` to SQLGlot in place of ``"duckdb"``, to read and to
write, wherever the text comes from somebody else.
"""
from __future__ import annotations

import contextlib
import functools
import threading
from typing import Any, Callable, Iterator, List, Optional

from sqlglot import exp
from sqlglot.dialects.dialect import Dialect
from sqlglot.errors import ParseError
from sqlglot.tokens import TokenType

#: The words a reading may go back over: a fixed number, and some for each word
#: of the text.  Of 5,500 statements in the code and tests of SuperTable and
#: its services none took more than a tenth of it.  Eleven natural joins still
#: fit, and a ``date(timestamp(...))`` in every column does, however many there
#: are.  Going back over 10,000 words takes half a second.
FREE_WORDS = 10_000
WORDS_PER_WORD = 3


class QueryTooTangled(ParseError):
    """The parser went back over the same words too often to go on."""

    def __init__(self) -> None:
        why = ("The query takes too long to read. Give every JOIN an ON or a USING, put fewer calls "
               "such as date(...) or struct(...), CASE or -> inside each other, and have a PIVOT, "
               "a CUBE or a ROLLUP make fewer columns.")
        super().__init__(why, errors=[{"description": why}])


class _TooMuch(Exception):
    """No ParseError: the parser takes one for a wrong reading and tries on."""


class _Work(threading.local):
    """What SQLGlot is at in this thread."""

    words_left: Optional[int] = None  # None: nothing


_work = _Work()


def _count(words: int) -> None:
    _work.words_left -= words
    if _work.words_left < 0:
        raise _TooMuch()


@contextlib.contextmanager
def _counted(words: int, dialect: Dialect) -> Iterator[None]:
    """Around the reading, or the writing, of so many words with *dialect*."""
    if _work.words_left is not None:
        # A part of another one: the name of a type is read as a text of its
        # own, each time the parser comes by it.
        _count(words)
        yield
        return
    _work.words_left = dialect.free_words + WORDS_PER_WORD * words
    try:
        yield
    except Exception:
        # Not only _TooMuch: SQLGlot makes another error of one that passes
        # its _try_parse.
        if _work.words_left < 0:
            raise QueryTooTangled() from None
        raise
    finally:
        dialect.free_words = min(dialect.free_words, _work.words_left)
        _work.words_left = None


def _of_the_groups(group: exp.Group) -> int:
    """The columns of all the grouping sets DuckDB makes of a GROUP BY."""
    sets, columns = 1, len(group.expressions)
    for kind in ("rollup", "cube", "grouping_sets"):
        for part in group.args.get(kind) or ():
            size = len(part.expressions)
            if isinstance(part, exp.GroupingSets):
                more, inside = size, sum(len(one.expressions) or 1 for one in part.expressions)
            else:
                more = size + 1 if isinstance(part, exp.Rollup) else 2 ** size
                inside = more * size // 2
            sets, columns = sets * more, columns * more + sets * inside
    return columns


def _case(parser: Any) -> exp.Expression:
    # In the place of SQLGlot's own entry for CASE, not around it: Python's
    # stack holds as many CASEs in each other as before.
    case = parser._parse_case()
    if case.this:
        _count(_of_the_compared(case))
    return case


def _of_the_compared(case: exp.Case) -> int:
    """The words DuckDB makes of ``x`` in ``CASE x WHEN``, with a CASE in it."""
    words, left = 0, [(case, 1)]
    while left:
        node, times = left.pop()
        words += times
        for child in node.iter_expressions():
            if isinstance(node, exp.Case) and child.arg_key == "this":
                left.append((child, times * len(node.args["ifs"])))
            elif node is not case:
                left.append((child, times))
    return words


def _of_the_windows(select: exp.Select) -> int:
    """The words DuckDB makes of ``WINDOW w AS (...)``: it copies w for every
    ``OVER w``, and with it the window that w itself begins with."""
    words = {"": 0}
    for window in select.args["windows"]:
        words[window.name.lower()] = (sum(1 for _ in window.walk())
                                      + words.get(window.alias.lower(), 0))
    here = select.walk(prune=lambda node: isinstance(node, exp.Query) and node is not select)
    return sum(words.get(used.alias.lower(), 0) for used in here if isinstance(used, exp.Window))


def _of_the_arrows(expression: exp.Expression) -> int:
    """What arrows inside each other cost DuckDB, twice as much for each: that
    of a path (``j -> 'a'``) or of a lambda.  ``[x for x in l]`` is one."""
    most, left = 0, [(expression, 0)]
    while left:
        node, around = left.pop()
        around += isinstance(node, (exp.JSONExtract, exp.Lambda, exp.Comprehension))
        most = max(most, around)
        left.extend((child, around) for child in node.iter_expressions())
    return 2 ** most // 8


def _arrow(read: Callable[..., exp.Expression]) -> Callable[..., exp.Expression]:
    def counted(*given: Any) -> exp.Expression:
        arrow = read(*given)
        _count(_of_the_arrows(arrow))
        return arrow

    return counted


@functools.lru_cache(maxsize=None)
def _counting(parser: type) -> type:
    """*parser*, one of SQLGlot's, with a count of the words it goes back over
    with ``_retreat``, and of what else grows with every level."""

    class Counting(parser):  # type: ignore[misc, valid-type]
        LAMBDAS = {**parser.LAMBDAS, TokenType.ARROW: _arrow(parser.LAMBDAS[TokenType.ARROW])}
        COLUMN_OPERATORS = {**parser.COLUMN_OPERATORS,
                            TokenType.ARROW: _arrow(parser.COLUMN_OPERATORS[TokenType.ARROW])}
        _pivot_columns = 1
        _names_a_window = False

        def _parse(self, parse_method: Any, raw_tokens: List[Any],
                   sql: Optional[str] = None) -> List[Any]:
            # A table of its own: CONNECT BY changes the one there is while it
            # is read, for the parsers of every thread, and leaves it changed
            # when it is refused.
            self.NO_PAREN_FUNCTION_PARSERS = {**self.NO_PAREN_FUNCTION_PARSERS, "CASE": _case}
            with _counted(len(raw_tokens), self.dialect):
                statements = super()._parse(parse_method, raw_tokens, sql)
                for statement in statements if self._names_a_window else ():
                    for select in statement.find_all(exp.Select) if statement else ():
                        if select.args.get("windows"):
                            _count(_of_the_windows(select))
                return statements

        def _retreat(self, index: int) -> None:
            if index == self._index:
                return
            _count(self._index - index)
            super()._retreat(index)

        def _parse_user_defined_type(self, identifier: exp.Identifier) -> exp.Expression:
            # As SQLGlot does it, but the name is read with the count as well.
            name = identifier.name
            while self._match(TokenType.DOT):
                name = f"{name}.{self._advance_any() and self._prev.text}"
            return exp.DataType.build(name, dialect=limited(""), udt=True)

        def _parse_pivot(self) -> Optional[exp.Pivot]:
            around, self._pivot_columns = self._pivot_columns, 1
            try:
                return super()._parse_pivot()
            finally:
                self._pivot_columns = around

        def _parse_pivot_in(self) -> exp.In:
            values = super()._parse_pivot_in()
            self._pivot_columns *= len(values.expressions)
            return values

        def _pivot_column_names(self, aggregations: List[exp.Expression]) -> List[str]:
            # Asked for before the columns are made. Several aggregates are
            # named by what SQLGlot writes for them.
            for aggregation in aggregations if len(aggregations) > 1 else ():
                aggregation.sql(dialect=self.dialect)
            names = super()._pivot_column_names(aggregations)
            _count(self._pivot_columns * max(len(names), 1))
            return names

        def _parse_interval(self, match_interval: bool = True) -> Optional[exp.Expression]:
            text = self._next if match_interval else self._curr
            if (text and text.token_type is TokenType.STRING
                    and (text is self._curr or self._curr.token_type is TokenType.INTERVAL)):
                _count((len(text.text) // 24) ** 2)
            return super()._parse_interval(match_interval)

        def _build_pipe_cte(self, *given: Any, **named: Any) -> exp.Select:
            _count(self._index)
            return super()._build_pipe_cte(*given, **named)

        def _parse_comprehension(self, *given: Any) -> Optional[exp.Comprehension]:
            comprehension = super()._parse_comprehension(*given)
            if comprehension:
                _count(_of_the_arrows(comprehension))
            return comprehension

        def _parse_named_window(self) -> Optional[exp.Expression]:
            self._names_a_window = True
            return super()._parse_named_window()

        def _parse_group(self, *given: Any, **named: Any) -> Optional[exp.Group]:
            group = super()._parse_group(*given, **named)
            if group is not None:
                _count(_of_the_groups(group) // 4)
            return group

    return Counting


class _Kinds(dict):
    """How SQLGlot writes each kind of expression: asked for with ``get``, once
    for every piece that is written."""

    def get(self, *given: Any) -> Any:
        _count(1)
        return super().get(*given)


@functools.lru_cache(maxsize=None)
def _counting_writer(writer: type) -> type:
    """*writer*, one of SQLGlot's, with a count of the pieces it writes."""

    class Counting(writer):  # type: ignore[misc, valid-type]
        TRANSFORMS = _Kinds(writer.TRANSFORMS)

        def generate(self, expression: exp.Expression, copy: bool = True) -> str:
            with _counted(sum(1 for _ in expression.walk()), self.dialect):
                return super().generate(expression, copy=copy)

    return Counting


def limited(dialect: str) -> Dialect:
    """*dialect* for SQLGlot, with a parser and a writer that give up in time.

    Make one for each text, and give the same one to SQLGlot where that text
    is read again: ``FREE_WORDS`` are there once for all that is done with it."""
    chosen = Dialect.get_or_raise(dialect)  # an object of its own for a name
    chosen.free_words = FREE_WORDS
    chosen.parser_class = _counting(type(chosen).parser_class)
    chosen.generator_class = _counting_writer(type(chosen).generator_class)
    return chosen
