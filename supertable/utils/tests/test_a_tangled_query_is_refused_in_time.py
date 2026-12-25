"""A short text that SQLGlot's parser reads over and over is refused in time.

Its parser tries one reading, goes back and tries the next.  Where it does so
at every level the work doubles with every level: a query of 150 characters
kept a process busy for minutes.
"""
import ast
import pathlib
from concurrent.futures import ThreadPoolExecutor

import pytest
import sqlglot

import supertable
from supertable.engine.engine_common import (
    row_filter_columns, row_filter_names, write_query_for_transpiling)
from supertable.system_query import admit_row_predicate, classify_query
from supertable.utils import sql_read
from supertable.utils.sql_compat import normalize_and_parse, parse_read_one, parse_read_statements
from supertable.utils.sql_parser import SQLParser
from supertable.utils.sql_read import QueryTooTangled, limited

DEEP = 60


def _nested(call: str, times: int = 20) -> str:
    return f"{call}(" * times + "x" + ")" * times


TANGLED = {
    "joins without a condition": "SELECT * FROM t" + " JOIN t" * DEEP,
    "left joins without one": "SELECT * FROM t" + " LEFT JOIN t" * DEEP,
    "natural joins": "SELECT * FROM t" + " NATURAL JOIN t" * DEEP,
    "joins of subqueries": "SELECT * FROM t" + " JOIN (SELECT 1)" * DEEP,
    "date in date": f"SELECT {_nested('date')} FROM t",
    "timestamp in timestamp": f"SELECT {_nested('timestamp')} FROM t",
    "varchar in varchar": f"SELECT {_nested('varchar')} FROM t",
    "decimal in decimal": f"SELECT {_nested('decimal')} FROM t",
    "struct in struct": f"SELECT {_nested('struct')} FROM t",
    # Where SQLGlot tries a reading and catches what goes wrong in it.
    "joins behind a comma": "SELECT * FROM t, t" + " JOIN t" * DEEP,
    "date in a row bound": f"SELECT * FROM t LIMIT {_nested('date')}",
    "date in a PIVOT": f"SELECT * FROM t PIVOT (sum(x) FOR a IN ({_nested('date')}))",
}


def _list(times: int, one: str = "c{}", between: str = ", ") -> str:
    return between.join(one.format(i) for i in range(times))


# What grows with every level and takes no step back that the parser of the
# query itself would count. Short enough here to be read where it is not
# counted: a failed test, not one that never ends.
GROWING = {
    "calls in the name of a type": f'SELECT x::"{_nested("date", 11)}" FROM t',
    "calls around such a name": f'SELECT {"date(" * 3}VECTOR("{_nested("date", 8)}", 3){")" * 3} FROM t',
    "a PIVOT over twelve columns": f"SELECT * FROM t PIVOT (sum(x) FOR {_list(12, 'c{} IN (1, 2)', ' ')})",
    "the names a PIVOT gives": (
        f"SELECT * FROM t PIVOT (sum({'strpos(1, s, ' * 6}1{')' * 6}), max(x) FOR a IN (1))"),
    "a CUBE of eleven columns": f"SELECT 1 FROM t GROUP BY CUBE ({_list(11)})",
    "two ROLLUPs of twenty": f"SELECT 1 FROM t GROUP BY ROLLUP ({_list(20)}), ROLLUP ({_list(20, 'd{}')})",
    "a CASE in the value of a CASE": (
        f"SELECT {'CASE ' * 8}x{' WHEN 1 THEN 1 WHEN 2 THEN 2 END' * 8} FROM t"),
    "a long window for many": (
        f"SELECT {_list(50, 'sum(c{}) OVER w')} FROM t WINDOW w AS (PARTITION BY {_list(50)})"),
    "a window made of a long one": (
        f"SELECT {_list(50, 'sum(c{}) OVER w')} FROM t "
        f"WINDOW b AS (PARTITION BY {_list(50)}), w AS (b ORDER BY d)"),
    "a path of arrows": "SELECT 1 FROM t GROUP BY j" + "->'a'" * 14,
    "arrows in brackets": f"SELECT {'(j -> ' * 14}1{')' * 14} FROM t",
    "lambdas in lambdas": f"SELECT {'list_transform(l, x -> ' * 14}x{')' * 14} FROM t",
    "lists from lists": f"SELECT 1 FROM t GROUP BY {'[' * 14}x{' for x in l]' * 14}",
    "the text of an INTERVAL": f"SELECT now() - INTERVAL '{'1' * 1000}' FROM t",
    "a chain of |>": "FROM t" + " |> WHERE x > 1 |> SELECT x" * 30,
}
# Long and deep, and read once.
ORDINARY = {
    "a long list": "SELECT * FROM t WHERE id IN (" + ", ".join(map(str, range(2_000))) + ")",
    "joins with ON": "SELECT * FROM t t0" + "".join(f" JOIN t t{i} ON t{i}.id = t0.id" for i in range(1, 60)),
    "joins with USING": "SELECT * FROM t" + "".join(f" LEFT JOIN t{i} USING (id)" for i in range(60)),
    "cross joins": "SELECT * FROM t" + "".join(f" CROSS JOIN t{i}" for i in range(60)),
    "tables with commas": "SELECT * FROM " + ", ".join(f"t{i}" for i in range(60)),
    "ten natural joins": "SELECT * FROM t" + "".join(f" NATURAL JOIN t{i}" for i in range(10)),
    "four natural joins of long queries": "SELECT * FROM t" + "".join(
        f" NATURAL JOIN (SELECT {', '.join(f'c{j}' for j in range(100))} FROM t{i})" for i in range(4)),
    "a date of a time in every column": "SELECT " + ", ".join(
        f"date(timestamp(c{i})) AS d{i}" for i in range(300)) + " FROM t",
    "a chain of calls": f"SELECT {_nested('lower', 20)} FROM t",
    "conditions in conditions": "SELECT " + "CASE WHEN a THEN " * 20 + "x" + " END" * 20 + " FROM t",
    "queries in queries": "SELECT * FROM " + "(SELECT * FROM " * 20 + "t" + ")" * 20,
    "a union of many": " UNION ALL ".join(f"SELECT {i} AS n, id FROM t" for i in range(200)),
    "many columns": "SELECT " + ", ".join(f"CAST(c{i} AS DECIMAL(10, 2)) AS d{i}" for i in range(500)) + " FROM t",
    "types in types": "SELECT CAST(x AS STRUCT(a STRUCT(b STRUCT(c INTEGER[])[])[])) FROM t",
    "windows": "SELECT " + ", ".join(
        f"sum(c{i}) OVER (PARTITION BY a ORDER BY b ROWS BETWEEN 1 PRECEDING AND CURRENT ROW)"
        for i in range(100)) + " FROM t",
    "a window for many": f"SELECT {_list(60, 'sum(c{}) OVER w')} FROM t WINDOW w AS (PARTITION BY a, b ORDER BY d DESC)",
    "a PIVOT over three columns": (
        "SELECT * FROM t PIVOT (sum(x) AS s, count(*) AS n FOR y IN (2022, 2023, 2024) q IN (1, 2, 3, 4) "
        f"c IN ({_list(30)}))"),
    "a CUBE of ten columns": f"SELECT 1 FROM t GROUP BY CUBE ({_list(10)})",
    "a ROLLUP of forty": f"SELECT 1 FROM t GROUP BY ROLLUP ({_list(40)})",
    "many GROUPING SETS": f"SELECT 1 FROM t GROUP BY g, GROUPING SETS ({_list(200, '(a, b, c{})')})",
    "a CASE with many WHENs": f"SELECT CASE lower(trim(s)) {_list(400, 'WHEN {} THEN 1', ' ')} END FROM t",
    "a CASE in the value of a CASE": "SELECT " + "CASE " * 3 + "x" + f" {_list(9, 'WHEN {} THEN 1', ' ')} END" * 3 + " FROM t",
    "a path of arrows": "SELECT j->'a'->'b'->0->'c'->'d'->'e'->>'f' FROM t WHERE j->'a'->>'b' = 'x'",
    "lambdas": "SELECT list_transform(l, x -> list_filter(x, y -> list_contains(y, 1))) FROM t",
    "a text as an INTERVAL": "SELECT now() - INTERVAL '1 year 2 months 3 days 4 hours 5 minutes 6 seconds' FROM t",
}


@pytest.fixture
def steps(monkeypatch):
    """The number of steps the parser took, of every reading together."""
    taken = [0]
    advance = sqlglot.Parser._advance

    def counted(self, times=1):
        taken[0] += 1
        advance(self, times)

    monkeypatch.setattr(sqlglot.Parser, "_advance", counted)
    return taken


@pytest.fixture
def counted(monkeypatch):
    """The words that were counted, of every reading together."""
    words, count = [0], sql_read._count

    def add(more):
        words[0] += more
        count(more)

    monkeypatch.setattr(sql_read, "_count", add)
    return words


@pytest.fixture
def small(monkeypatch):
    """A tenth of the free words, so that the refusals here come soon."""
    monkeypatch.setattr(sql_read, "FREE_WORDS", sql_read.FREE_WORDS // 10)


def _most_steps(words: int) -> int:
    """The steps a reading of so many words can take: each word once, and the
    words it may go back over.  Going back is a step of its own."""
    return 2 * (sql_read.FREE_WORDS + sql_read.WORDS_PER_WORD * words) + words


@pytest.mark.parametrize("sql", TANGLED.values(), ids=TANGLED)
def test_a_tangled_text_is_refused_by_every_reader(sql, small, steps):
    bound = _most_steps(len(sql))
    with pytest.raises(ValueError, match="takes too long to read"):
        classify_query(sql, "lake")
    assert steps[0] <= bound
    for read in (
            lambda: SQLParser("lake", sql, "duckdb"),
            lambda: SQLParser("lake", sql, "spark"),
            lambda: parse_read_statements(sql)):
        steps[0] = 0
        with pytest.raises((ValueError, QueryTooTangled), match="takes too long to read"):
            read()
        assert steps[0] <= bound
    steps[0] = 0
    assert parse_read_one(sql) is None
    assert steps[0] <= bound


@pytest.mark.parametrize("sql", GROWING.values(), ids=GROWING)
def test_what_grows_without_a_step_back_is_refused_as_well(sql, small):
    for read in (lambda: classify_query(sql, "lake"), lambda: SQLParser("lake", sql, "duckdb")):
        with pytest.raises(ValueError, match="takes too long to read"):
            read()


def test_a_tangled_text_with_a_grouping_extension_is_not_read_seventeen_times(small, steps):
    """The reader wraps such a query and tries again, up to sixteen times."""
    sql = "SELECT a FROM t" + " JOIN t" * DEEP + " GROUP BY ROLLUP (a) LIMIT 5"
    with pytest.raises(QueryTooTangled):
        parse_read_statements(sql)
    steps[0] = 0
    with pytest.raises(ValueError, match="takes too long to read"):
        classify_query(sql, "lake")
    assert steps[0] <= _most_steps(len(sql))


def test_a_tangled_row_filter_is_one_that_is_not_understood(small, steps):
    clause = f"{_nested('date')} = 1"
    assert row_filter_columns(clause) is None
    assert row_filter_names(clause) is None
    assert steps[0] <= 2 * _most_steps(len(clause))


@pytest.mark.parametrize("dialect", ["duckdb", "spark"])
@pytest.mark.parametrize("sql", ORDINARY.values(), ids=ORDINARY)
def test_a_long_or_deep_text_is_read_as_before(sql, dialect, steps, counted):
    plain = sqlglot.parse_one(sql, read=dialect)
    alone, steps[0] = steps[0], 0
    read = sqlglot.parse_one(sql, read=limited(dialect))
    assert read == plain and steps[0] == alone
    # Well below the limit, so that a query like it does not come near it.
    words = len(sqlglot.tokenize(sql, read=dialect))
    assert counted[0] < (sql_read.FREE_WORDS + sql_read.WORDS_PER_WORD * words) * 0.6
    counted[0] = 0
    assert read.sql(dialect=limited(dialect)) == plain.sql(dialect=dialect)
    assert counted[0] < (sql_read.FREE_WORDS + sql_read.WORDS_PER_WORD * words) * 0.6


def test_the_limit_is_reached_after_a_known_number_of_joins():
    def joins(times):
        return "SELECT * FROM t" + "".join(f" NATURAL JOIN t{i}" for i in range(times))

    assert len(parse_read_statements(joins(11))) == 1
    with pytest.raises(QueryTooTangled):
        parse_read_statements(joins(12))


def test_every_reading_has_a_count_of_its_own(monkeypatch):
    monkeypatch.setattr(sql_read, "FREE_WORDS", 0)
    dialect = limited("duckdb")
    for _ in range(50):
        assert sqlglot.parse_one("SELECT a, b, c FROM t WHERE a > 1", read=dialect) is not None


def test_a_text_that_is_read_again_gets_the_free_words_once(small):
    """The reader wraps a GROUP BY ROLLUP (...) LIMIT and reads the text again, for one after the other."""
    deep, again = _nested("date", 7), ", (SELECT 1 FROM t GROUP BY ROLLUP (a) LIMIT 1)" * 16
    for sql in (f"SELECT {deep} FROM t", f"SELECT 1{again} FROM t"):
        assert len(normalize_and_parse(sql)[1]) == 1
    with pytest.raises(QueryTooTangled):
        normalize_and_parse(f"SELECT {deep}{again} FROM t")


def test_the_refusal_says_what_to_write_instead():
    """As the text of the error and in SQLGlot's own list of what went wrong."""
    refused = QueryTooTangled()
    assert "Give every JOIN an ON or a USING" in str(refused)
    assert refused.errors == [{"description": str(refused)}]


# Three words more for each call, and SQLGlot writes what stands in it three times.
WRITTEN_THREE_TIMES = "strpos(1, s, " * 8 + "1" + ")" * 8


def test_a_text_is_written_out_in_time_as_well(small, monkeypatch):
    pieces, write = [0], sqlglot.Generator.sql

    def counted(self, *given, **named):
        pieces[0] += 1
        return write(self, *given, **named)

    monkeypatch.setattr(sqlglot.Generator, "sql", counted)
    # DuckDB does not write such a FROM back, and SQLGlot is asked to.
    sql = f"SELECT {WRITTEN_THREE_TIMES} FROM t a CROSS JOIN t b JOIN t c ON a.x = c.x"
    assert [table.simple_name for table in SQLParser("lake", sql, "duckdb").get_physical_tables()] == ["t"]
    with pytest.raises(QueryTooTangled):
        write_query_for_transpiling(sql, dict.fromkeys("abc", "v"))
    with pytest.raises(ValueError, match="takes too long to read"):
        admit_row_predicate(f"{WRITTEN_THREE_TIMES} = 1")
    assert pieces[0] < 20 * sql_read.FREE_WORDS


def test_a_refused_connect_by_leaves_the_next_query_alone(small):
    """SQLGlot reads PRIOR as a word of its own while it reads a CONNECT BY,
    in a table all its parsers share."""
    with pytest.raises(ValueError, match="takes too long to read"):
        classify_query(f"SELECT x FROM t CONNECT BY PRIOR x = {_nested('date')}", "lake")
    assert SQLParser("lake", "SELECT prior FROM t", "duckdb").get_table_tuples()[0].columns == ["prior"]


TYPE_NAMES = 'SELECT x::mood, CAST(y AS main."My Type"), z::"mood", CAST(w AS "date(x)") FROM t'


def test_the_name_of_a_type_is_read_as_before():
    assert sqlglot.parse_one(TYPE_NAMES, read=limited("duckdb")) == sqlglot.parse_one(TYPE_NAMES, read="duckdb")


def test_every_thread_has_a_count_of_its_own(small):
    texts = [TANGLED["date in date"], ORDINARY["windows"], GROWING["calls around such a name"], TYPE_NAMES]

    def read(at):
        try:
            return len(parse_read_statements(texts[at % 4]))
        except QueryTooTangled:
            return "refused"

    with ThreadPoolExecutor(8) as threads:
        assert list(threads.map(read, range(80))) == ["refused", 1, "refused", 1] * 20


def test_the_limit_leaves_sqlglot_itself_alone():
    def tables(name):
        its = type(sqlglot.Dialect.get_or_raise(name))
        return its.parser_class, its.generator_class, [
            (type(table), dict(table)) for table in (
                its.parser_class.NO_PAREN_FUNCTION_PARSERS, its.parser_class.LAMBDAS,
                its.parser_class.COLUMN_OPERATORS, its.generator_class.TRANSFORMS)]

    for name in ("duckdb", "spark", ""):
        before = tables(name)
        sqlglot.transpile("SELECT x -> 1, CASE x WHEN 1 THEN 2 END FROM t CONNECT BY PRIOR x = y",
                          read=limited(name), write=limited(name))
        assert tables(name) == before


def test_the_library_reads_no_text_without_the_limit():
    """``sqlglot.parse``, ``parse_one`` and ``transpile`` get ``limited(...)``,
    or a name that is given nothing else in its file."""
    def is_limited(value):
        return isinstance(value, ast.Call) and getattr(value.func, "id", "") == "limited"

    package = pathlib.Path(supertable.__file__).parent
    without, seen = [], 0
    for path in package.rglob("*.py"):
        if {"tests", "benchmarks"} & set(path.relative_to(package).parts):
            continue
        nodes, given = list(ast.walk(ast.parse(path.read_text(encoding="utf-8")))), {}
        for node in nodes:
            for target in node.targets if isinstance(node, ast.Assign) else ():
                given.setdefault(getattr(target, "id", None), []).append(node.value)
        for node in nodes:
            if not (isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute)
                    and isinstance(node.func.value, ast.Name) and node.func.value.id == "sqlglot"
                    and node.func.attr in ("parse", "parse_one", "transpile")):
                continue
            seen += 1
            read = [k.value for k in node.keywords if k.arg in ("read", "dialect")]
            values = given.get(read[0].id, [None]) if read and isinstance(read[0], ast.Name) else read or [None]
            if not all(map(is_limited, values)):
                without.append(f"{path.relative_to(package)}:{node.lineno}")
    assert seen >= 11 and without == []
