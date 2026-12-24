"""The statement the engine is sent is the query as DuckDB reads it.

A query reaches DuckDB with its tables replaced by the views the reader
built.  What it was sent was SQLGlot's writing of SQLGlot's reading of the
query, and that writing is not the query: ``d + INTERVAL 1 QUARTER`` came out
as 90 days, ``code ~ 'abc'`` as a match of any part of the text,
``list_sort(l, 'DESC')`` ascending, ``(n)!`` as NOT, ``n::INT8`` as a
TINYINT.  Each of them ran and answered.

``utils.engine_reading`` asks DuckDB how it reads the text, replaces the
tables in DuckDB's own parse tree and has DuckDB write the tree back.  Here:

  * what comes back answers as the query does, on a plain DuckDB table that
    is none of the library's (and SQLGlot's writing, which Spark still gets,
    does not);
  * a query that cannot be written back as itself is refused;
  * the reading that runs is held to the read gate's rules, and to the tables
    the query was planned with;
  * what the reading tells the parser: the names in the place of a column,
    and the tables a query depends on every column of.
"""
from __future__ import annotations

import os

import duckdb
import pytest

from supertable.engine.engine_common import (
    rewrite_query_with_hashed_tables,
    write_query_for_transpiling,
)
from supertable.utils import engine_reading as er
from supertable.utils.engine_reading import EngineReadingError, engine_reading


@pytest.fixture
def con():
    """A table as a query's author sees it, and the view a reader would put
    in its place."""
    connection = duckdb.connect()
    connection.execute("PRAGMA default_collation='nocase'")
    connection.execute("SET TimeZone='UTC'")
    connection.execute("""
        CREATE TABLE ev AS SELECT * FROM (VALUES
            (1, DATE '2024-01-31', TIMESTAMP '2024-01-31 23:59:58', 'abc',   3, [3, 1, 2], TRUE,  1000.0::DOUBLE),
            (2, DATE '2023-11-30', TIMESTAMP '2023-11-30 01:02:03', 'xabcx', 4, [5, 9],    FALSE, 2.5::DOUBLE),
            (3, DATE '2024-02-29', TIMESTAMP '2024-02-29 12:00:00', 'ABC',   5, [1],       NULL,  1000.0::DOUBLE),
            (5, DATE '2025-05-31', TIMESTAMP '2025-05-31 08:00:00', 'zabc',  6, [7, 6],    TRUE,  0.0::DOUBLE)
        ) v(k, d, ts, code, n, lst, flag, f)""")
    connection.execute("CREATE VIEW st_ev AS SELECT * FROM ev")
    yield connection
    connection.close()


def answer(connection, sql):
    result = connection.execute(sql)
    return [column[0] for column in result.description], result.fetchall()


#: What SQLGlot's writing answers otherwise, or cannot run at all.
CHANGED_BY_SQLGLOT = [
    "SELECT k, d + INTERVAL 1 QUARTER AS q FROM ev ORDER BY k",
    "SELECT time_bucket(INTERVAL 1 QUARTER, ts) AS q, COUNT(*) AS c FROM ev GROUP BY 1 ORDER BY 1",
    "SELECT k FROM ev WHERE code ~ 'abc' ORDER BY k",
    "SELECT k, code ~ 'b' AS is_b FROM ev ORDER BY k",
    "SELECT k, list_sort(lst, 'DESC') AS top FROM ev ORDER BY k",
    "SELECT k, array_sort(lst, 'desc')[1] AS largest FROM ev ORDER BY k",
    "SELECT k, (n::INT)! AS factorial FROM ev ORDER BY k",
    "SELECT k, typeof(n::INT8) AS t, n::INT8 * 100 AS cents FROM ev ORDER BY k",
    "SELECT k, MAP {n: code}[n] AS by_key FROM ev ORDER BY k",
    "SELECT k, time_bucket(INTERVAL 3 DAY, ts::TIMESTAMPTZ, 'UTC') AS b FROM ev ORDER BY k",
    "SELECT k, regexp_extract_all(code, 'B', 0, 'i') AS found FROM ev ORDER BY k",
]

#: What it wrote otherwise but to the same effect; these must stay right.
EVERYDAY = [
    "SELECT k, d FROM ev ORDER BY d DESC NULLS LAST, k",
    "SELECT k FROM ev WHERE flag IS NOT NULL AND flag IS TRUE ORDER BY k",
    "SELECT k, d + INTERVAL 1 MONTH AS m, date_trunc('month', d) AS t, date_diff('day', d, DATE '2025-01-01') AS dd FROM ev ORDER BY k",
    "SELECT k, log2(8) AS l2, 2 ^ 3 AS p, +n AS same, n % 2 AS r, n // 2 AS q FROM ev ORDER BY k",
    "SELECT string_agg(code, ',' ORDER BY k) AS codes, var_samp(n) AS v FROM ev",
    "SELECT k, f = 1e3 AS big, typeof(1e3) AS t, typeof(1.) AS u FROM ev ORDER BY k",
    "SELECT k, CASE WHEN n > 4 THEN 'big' ELSE 'small' END AS size FROM ev ORDER BY k",
    "SELECT k, list_transform(lst, x -> x * 2) AS doubled, [x FOR x IN lst IF x > 1] AS kept FROM ev ORDER BY k",
    "WITH big AS (SELECT * FROM ev WHERE n > 3) SELECT a.k, b.code FROM big a JOIN ev b ON a.k = b.k ORDER BY a.k",
    "SELECT k FROM ev WHERE k IN (SELECT k FROM ev WHERE n > 4) UNION ALL SELECT k FROM ev WHERE k = 1 ORDER BY 1",
    "SELECT k, row_number() OVER (PARTITION BY flag ORDER BY n DESC NULLS FIRST) AS rn FROM ev QUALIFY rn = 1 ORDER BY k",
]

#: No alias: DuckDB names the column after the expression.
UNNAMED = [
    "SELECT count(*), max(n) - min(n), upper(code) FROM ev GROUP BY code ORDER BY 3",
    "SELECT k, n IS NOT NULL, k + 1, lst[1], n::VARCHAR, list_sort(lst, 'DESC') FROM ev ORDER BY k",
    "SELECT k, CASE WHEN n > 4 THEN 'big' END, code ~ 'b', n::INT8 FROM ev ORDER BY k",
]


@pytest.mark.parametrize("sql", CHANGED_BY_SQLGLOT + EVERYDAY + UNNAMED)
def test_the_statement_answers_as_the_query_does(con, sql):
    written = rewrite_query_with_hashed_tables(sql, {"ev": "st_ev", "a": "st_ev", "b": "st_ev"})
    assert "st_ev" in written and " ev " not in f" {written} ".replace("AS ev ", "")
    assert answer(con, written) == answer(con, sql)


@pytest.mark.parametrize("sql", CHANGED_BY_SQLGLOT)
def test_sqlglots_writing_of_it_is_another_query(con, sql):
    """Why the engine is no longer sent it.  (Spark still is: nothing else
    writes Spark's dialect.)"""
    written = write_query_for_transpiling(sql, {"ev": "st_ev"})
    try:
        differs = answer(con, written)[1] != answer(con, sql)[1]
    except duckdb.Error:
        differs = True                       # it does not even run
    assert differs, written


@pytest.mark.parametrize("sql", UNNAMED)
def test_a_column_without_an_alias_keeps_the_name_duckdb_gives_it(con, sql):
    written = rewrite_query_with_hashed_tables(sql, {"ev": "st_ev"})
    assert answer(con, written)[0] == answer(con, sql)[0]


def test_implicit_names_of_literals_follow_the_callers_query(con):
    sql = "SELECT 1e3, flag IS TRUE, d + INTERVAL 1 DAY FROM ev ORDER BY k"
    written = rewrite_query_with_hashed_tables(sql, {"ev": "st_ev"})
    assert answer(con, written)[1] == answer(con, sql)[1]
    assert answer(con, sql)[0] == [
        "1000.0",
        "(CAST(flag AS BOOLEAN) IS NOT DISTINCT FROM true)",
        "(d + to_days(CAST(trunc(CAST(1 AS DOUBLE)) AS INTEGER)))"]
    assert answer(con, written)[0] == [
        "1000.0",
        "(CAST(flag AS BOOLEAN) IS NOT DISTINCT FROM true)",
        "(d + to_days(CAST(trunc(CAST(1 AS \"DOUBLE\")) AS INTEGER)))"]


def test_rewritten_literals_keep_their_types():
    con = duckdb.connect()
    for constant, kind in (("1e3", "DOUBLE"), ("1.", "DECIMAL(1,0)"), ("0.5", "DECIMAL(2,1)")):
        written = rewrite_query_with_hashed_tables(f"SELECT typeof({constant}) AS t", {})
        assert con.execute(written).fetchone()[0] == kind
        # ... where DuckDB's own writing of its own reading loses the type
    naive = con.execute("SELECT json_deserialize_sql(json_serialize_sql('SELECT typeof(1e3)'))").fetchone()[0]
    assert con.execute(naive).fetchone()[0] != "DOUBLE"


@pytest.mark.parametrize("expression", ["1e3", "1.", "flag IS TRUE", "flag IS NOT FALSE"])
def test_name_based_union_keeps_implicit_literal_columns(con, expression):
    base = f"SELECT {expression} FROM ev WHERE k = 1"
    column = answer(con, base)[0][0].replace('"', '""')
    sql = f'{base} UNION ALL BY NAME SELECT NULL AS "{column}" FROM ev WHERE k = 2'
    written = rewrite_query_with_hashed_tables(sql, {"ev": "st_ev"})
    assert answer(con, written) == answer(con, sql)


@pytest.mark.parametrize("sql", [
    "SELECT * FROM (SELECT (SELECT MAX(n) FROM ev)) q",
    "SELECT COUNT(*) FROM (SELECT (SELECT MAX(n) FROM ev)) q",
    'SELECT q."(SELECT max(n) FROM ev)" FROM (SELECT (SELECT MAX(n) FROM ev)) q',
    "WITH q AS (SELECT (SELECT MAX(n) FROM ev) FROM ev) SELECT COUNT(*) FROM q",
    "SELECT (SELECT MAX(n) FROM ev) UNION ALL SELECT (SELECT MAX(n) FROM ev)",
    "SELECT * FROM (SELECT coalesce((SELECT MAX(e.n) FROM ev e WHERE e.k = u.k), 0) FROM ev u) q",
])
def test_n04_a_subquery_projection_keeps_its_original_output_name(con, sql):
    bindings = {}
    written = rewrite_query_with_hashed_tables(
        sql, {"ev": "st_ev", "e": "st_ev", "u": "st_ev"}, original_relations=bindings,
    )
    assert written == sql
    assert bindings == {("", "ev"): "st_ev"}


def test_an_uncached_query_keeps_its_quantified_local_time_cast(con):
    con.execute("SET TimeZone='Europe/Budapest'")
    con.execute("SET disabled_optimizers='statistics_propagation'")
    sql = (
        "SELECT k FROM ev WHERE k = 1 AND TIMESTAMPTZ '2024-01-30 23:00:00+00' "
        "IN (SELECT DATE '2024-01-31')"
    )
    sql += " /* " + "x" * er._REMEMBERED_CHARS + " */"
    written = rewrite_query_with_hashed_tables(sql, {"ev": "st_ev"}, local_quantifiers=(0,))
    assert answer(con, written) == (["k"], [(1,)])


# --------------------------------------------------------------------------
# Refused, not answered
# --------------------------------------------------------------------------

@pytest.mark.parametrize("sql,says", [
    ("SELECT k, 'a' 'b' AS r FROM ev", "DuckDB cannot read this query"),
    ("SELECT k, ts + INTERVAL 1.5 DAY AS r FROM ev", "DuckDB cannot read this query"),
    ("SELECT k FROM ev WHERE code LIKE ANY ('a%', 'x%')", "DuckDB cannot read this query"),
])
def test_a_query_duckdb_cannot_read_is_refused(sql, says):
    """SQLGlot reads these and wrote something DuckDB ran; there is no
    reading of DuckDB's to be faithful to."""
    with pytest.raises(EngineReadingError, match=says):
        rewrite_query_with_hashed_tables(sql, {"ev": "st_ev"})


@pytest.fixture
def unread_writing(monkeypatch):
    """A DuckDB whose writing of a statement is read back as another one."""
    er.reset_engine_reading()
    real = er._ask

    def unfaithful(statement, parameter):
        answered = real(statement, parameter)
        if statement == er._WRITE and "__st_" in str(answered[0]):
            return (answered[0], real(er._READ, "SELECT 2 FROM other")[0])
        return answered

    monkeypatch.setattr(er, "_ask", unfaithful)
    yield
    er.reset_engine_reading()


def test_a_writing_that_is_not_read_back_as_the_query_is_refused(unread_writing):
    """The check itself: DuckDB's writing is parsed again and has to be the
    tree it was written from.  Here it is not, and SQLGlot's writing of this
    query is not read as the query either (``~``), so nothing is sent."""
    with pytest.raises(EngineReadingError, match="does not read its own writing"):
        engine_reading("SELECT k FROM ev WHERE code ~ 'abc'")


def test_sqlglots_writing_stands_in_only_when_duckdb_reads_it_as_the_query(con, unread_writing):
    """...and where it is, that writing is the statement: the same check,
    passed by the other writer."""
    sql = "SELECT k, n FROM ev WHERE n > 3 ORDER BY k"
    written = rewrite_query_with_hashed_tables(sql, {"ev": "st_ev"})
    assert answer(con, written) == answer(con, sql)


@pytest.mark.parametrize("sql,expected", [
    ("SELECT k, v.label FROM ev, (VALUES (1, 'one'), (2, 'two')) v(a, label) WHERE k = v.a ORDER BY k",
     (["k", "label"], [(1, "one"), (2, "two")])),
    ("WITH names(k, label) AS (VALUES (1, 'one'), (5, 'five')) "
     "SELECT n.label, count(*) AS c FROM ev e JOIN names n ON e.k = n.k GROUP BY n.label ORDER BY n.label",
     (["label", "c"], [("five", 1), ("one", 1)])),
    ("SELECT k FROM ev WHERE k IN (SELECT * FROM (VALUES (1), (3)) AS x) ORDER BY k", (["k"], [(1,), (3,)])),
    ("SELECT k FROM ev WHERE k IN (VALUES (1), (2)) ORDER BY k", (["k"], [(1,), (2,)])),
])
def test_a_values_list_is_read_back_one_select_further_in(con, sql, expected):
    """DuckDB reads its own writing of a VALUES list as a subquery around
    the list: the same rows under the same name.  That, and nothing else, is
    taken for the list when the writing is checked."""
    written = rewrite_query_with_hashed_tables(sql, {"ev": "st_ev", "e": "st_ev"})
    assert "valueslist" in written
    assert answer(con, written) == answer(con, sql) == expected


def test_only_that_subquery_is_taken_for_the_list():
    def same(a: str, b: str) -> bool:
        trees = [er._values_as_they_are(er._without_locations(er._statement_of(
            er._ask(er._READ, sql)[0], "a test"))) for sql in (a, b)]
        return er._first_difference(*trees) is None

    values = "(VALUES (1, 2)) AS v(a, b)"
    assert same(f"SELECT * FROM {values}",
                "SELECT * FROM (SELECT * FROM (VALUES (1, 2)) AS valueslist) AS v(a, b)")
    for other in (
        "SELECT * FROM (SELECT * FROM (VALUES (1, 2)) AS other) AS v(a, b)",          # another name
        "SELECT * FROM (SELECT col0 FROM (VALUES (1, 2)) AS valueslist) AS v(a, b)",  # not a star
        "SELECT * FROM (SELECT * FROM (VALUES (1, 2)) AS valueslist WHERE col0 > 1) AS v(a, b)",
        "SELECT * FROM (SELECT * FROM (VALUES (1, 2)) AS valueslist LIMIT 1) AS v(a, b)",
        "SELECT * FROM (SELECT DISTINCT * FROM (VALUES (1, 2)) AS valueslist) AS v(a, b)",
        "SELECT * FROM (VALUES (1, 3)) AS v(a, b)",
    ):
        assert not same(f"SELECT * FROM {values}", other), other


@pytest.mark.parametrize("grouping", [
    "ROLLUP (flag, n), code", "CUBE (flag), code, n", "ROLLUP (flag), CUBE (n), code",
    "ROLLUP (flag, date_trunc('month', d)), lower(code)", "GROUPING SETS ((flag, n), (flag), ()), code",
    "code, ROLLUP (flag, n)",
])
def test_grouping_sets_are_held_by_what_is_in_them(con, grouping):
    """DuckDB writes ``ROLLUP (flag, n), code`` as GROUPING SETS with
    ``code`` first, which numbers the same expressions otherwise; the query
    was refused as another one."""
    named = "lower(code), date_trunc('month', d)" if "lower" in grouping else "code, n"
    sql = f"SELECT flag, {named}, count(*), sum(k) FROM ev GROUP BY {grouping}"
    written = rewrite_query_with_hashed_tables(sql, {"ev": "st_ev"})
    (columns, rows), (named_as, expected) = answer(con, written), answer(con, sql)
    assert columns == named_as and sorted(rows, key=repr) == sorted(expected, key=repr)


def test_other_grouping_sets_are_another_query():
    def same(a: str, b: str) -> bool:
        trees = [er._values_as_they_are(er._without_locations(er._statement_of(
            er._ask(er._READ, f"SELECT 1 FROM ev GROUP BY {grouping}")[0], "a test"))) for grouping in (a, b)]
        return er._first_difference(*trees) is None

    assert same("ROLLUP (a, b), c", "GROUPING SETS ((c), (a, c), (a, b, c))")
    for other in ("GROUPING SETS ((c), (b, c), (a, b, c))",            # another column
                  "GROUPING SETS ((c), (a, c), (a, c), (a, b, c))",    # a set twice
                  "GROUPING SETS ((c), (a, c))", "ROLLUP (b, a), c", "a, b, c"):
        assert not same("ROLLUP (a, b), c", other), other


def _over_the_view(sql):
    """The statement *sql* is sent as, every table of it ``st_ev``."""
    reading = engine_reading(sql)
    written = reading.template
    for table in reading.tables:
        if table.placeholder:
            written = written.replace(table.placeholder, "st_ev")
    return written


@pytest.mark.parametrize("relations", [
    "ev a CROSS JOIN ev b JOIN ev c ON c.k = a.k",
    "ev a CROSS JOIN ev b LEFT JOIN ev c ON c.k = a.n AND c.flag IS NOT NULL",
    "ev a CROSS JOIN ev b RIGHT JOIN ev c ON c.k = a.n",
    "ev a CROSS JOIN ev b FULL JOIN ev c ON c.k = a.n",
    "ev a CROSS JOIN ev b SEMI JOIN ev c ON c.k = a.n",
    "ev b CROSS JOIN (SELECT k AS k2 FROM ev) d ANTI JOIN ev c ON c.k = d.k2",
    "ev b, ev a JOIN ev c ON c.k = a.k CROSS JOIN ev e",
    "ev a CROSS JOIN (ev b JOIN ev d ON d.k > b.k) JOIN ev c ON c.k = a.k",
    "ev a CROSS JOIN LATERAL (SELECT a.n + 1 AS up) u JOIN ev c ON c.k = a.k",
    "ev a CROSS JOIN ev b CROSS JOIN ev c",
    "ev a, ev b, ev c",
])
def test_a_cross_join_before_a_join_with_a_condition(con, relations):
    """DuckDB writes a cross join as a comma, and a condition after a comma
    cannot name what is before it."""
    of = "b" if " b" in relations else "a"
    for sql in (f"SELECT * FROM {relations} WHERE {of}.d IS NOT NULL",
                f"SELECT {of}.k, date_trunc('month', {of}.d) AS m, count(*) FROM {relations} "
                f"WHERE {of}.code NOT LIKE 'z%' GROUP BY ALL"):
        written = _over_the_view(sql)
        (columns, rows), (named_as, expected) = answer(con, written), answer(con, sql)
        assert columns == named_as and sorted(rows, key=repr) == sorted(expected, key=repr), sql


def test_a_list_of_tables_is_written_as_it_was():
    for sql in ("SELECT a.k FROM ev a, ev b WHERE a.d IS NOT NULL",
                "SELECT a.k FROM ev a CROSS JOIN ev b WHERE a.d IS NOT NULL"):
        assert "1 = 1" not in _over_the_view(sql)


def test_a_join_on_the_right_that_names_what_is_outside_it_is_refused():
    """DuckDB does not give such a join the same rows under a cross join and
    under an inner join that always holds."""
    with pytest.raises(EngineReadingError, match="its own writing"):
        engine_reading("SELECT a.k FROM ev a, ev b JOIN ev c ON c.k = a.k CROSS JOIN ev d WHERE a.d IS NOT NULL")


@pytest.mark.parametrize("sql", [
    "SELECT * FROM ev PIVOT (sum(n) FOR code IN ('abc', 'zabc') GROUP BY flag)",
    "SELECT * FROM (SELECT flag, code, n FROM ev) PIVOT (sum(n) FOR code IN ('abc' AS a, NULL))",
    "SELECT flag, a_s, b_n FROM (SELECT flag, code, n FROM ev) PIVOT (sum(n) AS s, count(*) AS n FOR code IN ('abc' AS a, 'zabc' AS b))",
    "SELECT p.a + 1 AS up FROM ev x PIVOT (max(d) - DATE '2020-01-01' FOR code IN ('abc' AS a) GROUP BY k) AS p WHERE p.a > 3",
    "SELECT * FROM ev PIVOT (count(*) FOR flag IN (true, false) k IN (1, 2) GROUP BY n)",
    "SELECT * FROM ev PIVOT (sum(CASE WHEN d > '2024-01-01' THEN 1.5e0 END) FOR (code, flag) IN (('abc', true)) GROUP BY k)",
    "SELECT * FROM ev PIVOT (count(*) FOR d IN (DATE '2024-01-31' AS last) GROUP BY n)",
    "WITH q AS (SELECT k, code, n FROM ev WHERE d IS NOT NULL) SELECT a FROM q PIVOT (sum(n) FOR code IN ('abc' AS a))",
    "SELECT * FROM (SELECT k, n, f::INT AS f FROM ev) UNPIVOT (val FOR name IN (n, f AS 'an f'))",
    "SELECT name, val FROM ev UNPIVOT INCLUDE NULLS (val FOR name IN (k, n)) AS u WHERE u.val > 3",
    "SELECT * FROM (SELECT k, n FROM ev) UNPIVOT (val FOR name IN (COLUMNS('n.*')))",
    "SELECT * FROM (PIVOT ev ON code IN ('abc') USING sum(n) GROUP BY flag)",
    "SELECT e.k, p.a FROM ev e JOIN (SELECT k AS k2, code, n FROM ev) PIVOT (sum(n) FOR code IN ('abc' AS a)) p ON p.k2 = e.k",
    "SELECT * FROM (ev a CROSS JOIN (SELECT k AS k2 FROM ev) b) PIVOT (sum(n) FOR code IN ('abc') GROUP BY k2)",
])
def test_a_pivot_is_written_back(con, sql):
    (columns, rows), (named_as, expected) = answer(con, _over_the_view(sql)), answer(con, sql)
    assert columns == named_as and sorted(rows, key=repr) == sorted(expected, key=repr)


def test_the_text_of_an_unnamed_aggregate_names_the_columns_of_a_pivot(con):
    """Its constants cannot be written otherwise there."""
    sql = ("SELECT * FROM ev PIVOT (max(n), sum(CASE WHEN d > DATE '2024-01-01' THEN 1e3 END) "
           "FOR code IN ('abc') GROUP BY flag)")
    try:
        written = _over_the_view(sql)
    except EngineReadingError as refused:
        assert "give the column an alias" in str(refused)
    else:
        assert answer(con, written)[0] == answer(con, sql)[0]
    named = sql.replace("max(n)", "max(n) AS a").replace("END)", "END) AS b")
    assert sorted(answer(con, _over_the_view(named))[1], key=repr) == sorted(answer(con, named)[1], key=repr)


def test_a_table_under_a_pivot_is_read_in_full():
    """What no aggregate and no value uses up is what the rows are grouped by."""
    def in_full(sql):
        return [table.all_columns for table in engine_reading(sql).tables if not table.is_cte]

    pivot = "PIVOT (sum(n) FOR code IN ('abc' AS a))"
    assert in_full(f"SELECT a FROM ev {pivot}") == [True]
    assert in_full(f"SELECT a FROM ev x JOIN ev y USING (k) {pivot}") == [True, True]
    assert in_full(f"SELECT a FROM (SELECT code, n FROM ev) {pivot}") == [False]
    assert in_full("SELECT val FROM ev UNPIVOT (val FOR name IN (k, n))") == [True]


@pytest.mark.parametrize("sql, reason", [
    ("SELECT * FROM ev PIVOT (sum(n) FILTER (WHERE flag) FOR code IN ('abc') GROUP BY k)", "FILTER"),
    ("SELECT * FROM (PIVOT ev ON code USING sum(n))", "has to name its values"),
    ("SELECT * FROM ev PIVOT (sum(n) FOR code IN (" + ", ".join(f"'v{i}'" for i in range(101)) + "))", "letters"),
    ("SELECT * FROM ev PIVOT (max(getenv('HOME')) FOR code IN ('abc'))", "getenv"),
    ("SELECT * FROM read_csv('/etc/passwd') PIVOT (count(*) FOR a IN ('b'))", "table functions"),
])
def test_a_pivot_that_is_refused(sql, reason):
    with pytest.raises(ValueError, match=reason):
        engine_reading(sql)


def test_a_pivot_by_many_numbers_is_no_question_of_letters():
    assert engine_reading("SELECT * FROM ev PIVOT (sum(n) FOR k IN (" + ", ".join(map(str, range(150))) + "))")


@pytest.mark.parametrize("zero, answered", [
    ("0.0", False), ("-0.0", False), ("'-0.0'", False), ("0e0", False), ("'0.0'::DOUBLE", False),
    ("0", True), ("'0'", True), ("0.00", True), ("0.5", True), ("NULL", True)])
def test_a_pivot_by_many_floats_has_no_zero_among_them(zero, answered):
    """0.0 and -0.0 are one value with two texts, and DuckDB answers a large
    PIVOT from one text of each value."""
    def sql(count):
        return f"SELECT * FROM ev PIVOT (sum(n) FOR k IN ({zero}, " + ", ".join(f"{i}.5" for i in range(1, count)) + "))"

    assert engine_reading(sql(100))
    if answered:
        assert engine_reading(sql(101))
    else:
        with pytest.raises(ValueError, match="0.0"):
            engine_reading(sql(101))


def test_duckdb_loses_a_zero_of_a_large_pivot():
    """Why.  The day this fails, those can be answered."""
    con = duckdb.connect()
    sql = ("SELECT * FROM (VALUES (1, '-0.0'::DOUBLE), (1, 0.0)) v(k, f) PIVOT (count(*) FOR f IN (0.0, "
           + ", ".join(f"{i}.5" for i in range(1, 30)) + "))")
    con.execute("SET pivot_filter_threshold=100")
    assert con.execute(sql).fetchone()[1] == 1
    con.execute("SET pivot_filter_threshold=20")
    assert con.execute(sql).fetchone()[1] == 0


def test_duckdb_ignores_the_filter_of_an_aggregate_in_a_pivot(con):
    """Why such a query is refused.  The day this fails it can be answered."""
    assert answer(con, "SELECT * FROM ev PIVOT (sum(n) FILTER (WHERE FALSE) FOR code IN ('zabc' AS z) "
                       "GROUP BY k)")[1].count((5, 6)) == 1


# --------------------------------------------------------------------------
# The reading that runs is judged
# --------------------------------------------------------------------------

@pytest.mark.parametrize("sql,says", [
    ("SELECT * FROM read_parquet('x.parquet')", "table functions"),
    ("SELECT k FROM ev, glob('*') g", "table functions"),
    ("SELECT k, read_text('/etc/hostname') FROM ev", "reads files"),
    ("SELECT k, ('/etc/hostname').read_text() FROM ev", "reads files"),
    ("SELECT k, current_setting('s3_secret_access_key') FROM ev", "engine's own state"),
    ("SELECT k FROM ev WHERE k IN (SELECT 1 FROM duckdb_views())", "table functions"),
    ("SELECT * FROM cat.lake.ev", "not one this query was authorized"),
])
def test_what_the_gate_refuses_is_refused_in_duckdbs_reading_too(sql, says):
    with pytest.raises(ValueError, match=says):
        engine_reading(sql)


@pytest.mark.parametrize("sql", [
    "SELECT k, u.x FROM ev, unnest(lst) AS u(x)",
    "SELECT k, g FROM ev, LATERAL range(n) AS r(g)",
    "SELECT k FROM ev, (VALUES (1), (2)) v(a) WHERE k = a",
])
def test_a_row_generator_is_admitted(con, sql):
    written = engine_reading(sql)
    names = [None if t.is_cte else "st_ev" for t in written.tables]
    assert sorted(con.execute(written.write(names)).fetchall()) == sorted(con.execute(sql).fetchall())


def test_a_table_the_query_was_not_planned_with_is_refused():
    with pytest.raises(ValueError, match="not one this query was authorized"):
        rewrite_query_with_hashed_tables("SELECT * FROM keep_me", {"other": "st_abc"})
    # Planned with one table, and DuckDB reads two.
    with pytest.raises(ValueError, match="not one this query was authorized"):
        rewrite_query_with_hashed_tables(
            "SELECT * FROM ev JOIN secrets USING (k)", {"ev": "st_ev"},
            readings={("", "ev", ""): ("ev", 1)})
    # Planned twice, read once.
    with pytest.raises(EngineReadingError, match="other tables"):
        rewrite_query_with_hashed_tables(
            "SELECT * FROM ev", {"ev": "st_ev"}, readings={("", "ev", ""): ("ev", 2)})


def test_a_cte_is_left_where_duckdb_finds_one_and_nowhere_else():
    reading = engine_reading(
        "WITH w AS (SELECT * FROM ev) SELECT * FROM w JOIN (SELECT * FROM W) x USING (k)")
    assert [(t.name, t.is_cte) for t in reading.tables] == [
        ("ev", False), ("w", True), ("W", True)]            # DuckDB folds the case
    # Outside its WITH the name is a table; inside its own definition too.
    reading = engine_reading(
        "SELECT * FROM (WITH w AS (SELECT * FROM w) SELECT * FROM w) a, w")
    assert [(t.name, t.is_cte) for t in reading.tables] == [
        ("w", False), ("w", True), ("w", False)]
    # A definition sees the ones before it, not the ones after.
    reading = engine_reading(
        "WITH a AS (SELECT * FROM b), b AS (SELECT * FROM a) SELECT * FROM b")
    assert [(t.name, t.is_cte) for t in reading.tables] == [
        ("b", False), ("a", True), ("b", True)]
    # A recursive one sees itself.
    reading = engine_reading(
        "WITH RECURSIVE r AS (SELECT 1 AS k UNION ALL SELECT k + 1 FROM r WHERE k < 3) SELECT * FROM r")
    assert [(t.name, t.is_cte) for t in reading.tables] == [("r", True), ("r", True)]
    # A qualified name is never a CTE.
    reading = engine_reading("WITH w AS (SELECT 1 AS k) SELECT * FROM lake.w")
    assert [(t.schema, t.name, t.is_cte) for t in reading.tables] == [("lake", "w", False)]


def test_a_cte_and_a_table_are_not_taken_for_each_other():
    """SQLGlot's reading says ``W`` is a table (it matches names exactly) and
    DuckDB's that it is the CTE ``w``: the table planned is never read."""
    with pytest.raises(EngineReadingError, match="other tables"):
        rewrite_query_with_hashed_tables(
            "WITH w AS (SELECT 1 AS k) SELECT * FROM W", {"W": "st_w"})


# --------------------------------------------------------------------------
# One alias, two tables
# --------------------------------------------------------------------------

def test_one_alias_for_two_tables_is_two_views(con):
    con.execute("CREATE TABLE t1 AS SELECT 1 AS k, 10 AS v")
    con.execute("CREATE TABLE t2 AS SELECT 1 AS k, 100 AS v")
    con.execute("CREATE VIEW st_1 AS SELECT * FROM t1")
    con.execute("CREATE VIEW st_2 AS SELECT * FROM t2")
    names = {"x@.t1": "st_1", "x@.t2": "st_2"}
    for sql in ("SELECT k, v FROM t1 x UNION ALL SELECT k, v FROM t2 x ORDER BY v",
                "SELECT (SELECT SUM(v) FROM t1 x) AS a, (SELECT SUM(v) FROM t2 x) AS b"):
        for write in (rewrite_query_with_hashed_tables, write_query_for_transpiling):
            written = write(sql, names)
            assert "st_1" in written and "st_2" in written
            assert con.execute(written).fetchall() == con.execute(sql).fetchall()


# --------------------------------------------------------------------------
# A row bound
# --------------------------------------------------------------------------

@pytest.mark.parametrize("sql,cap,rows", [
    ("SELECT k FROM ev ORDER BY k", 2, [1, 2]),
    ("SELECT k FROM ev ORDER BY k LIMIT 3", 2, [1, 2]),
    ("SELECT k FROM ev ORDER BY k LIMIT 1", 2, [1]),
    ("SELECT k FROM ev ORDER BY k FETCH FIRST 3 ROWS ONLY", 2, [1, 2]),
    ("SELECT k FROM ev ORDER BY k OFFSET 1", 2, [2, 3]),
    ("SELECT k FROM ev ORDER BY k LIMIT 3 OFFSET 1", 2, [2, 3]),
    ("SELECT k FROM ev UNION ALL SELECT k + 10 FROM ev ORDER BY 1", 5, [1, 2, 3, 5, 11]),
    ("SELECT k, d + INTERVAL 1 QUARTER AS q FROM ev ORDER BY k", 100, [1, 2, 3, 5]),
])
def test_a_row_bound_is_put_on_the_statement_and_changes_nothing_else(con, sql, cap, rows):
    written = rewrite_query_with_hashed_tables(sql, {"ev": "st_ev"}, row_cap=cap)
    assert [row[0] for row in con.execute(written).fetchall()] == rows
    unbounded = con.execute(sql).fetchall()
    assert con.execute(written).fetchall() == [row for row in unbounded if row[0] in rows]
    # and SQLGlot's writing is held to the same bound, for Spark
    assert len(con.execute(write_query_for_transpiling(
        sql, {"ev": "st_ev"}, row_cap=cap)).fetchall()) == len(rows)


@pytest.mark.parametrize("sql", [
    "SELECT k FROM ev LIMIT 50%",
    "SELECT k FROM ev LIMIT (SELECT 2)",
    "SELECT k FROM ev LIMIT 1 + 1",
])
def test_a_bound_that_is_not_a_number_of_rows_cannot_be_held(sql):
    """It used to be replaced with the cap: ``LIMIT 1 + 1`` returned as many
    rows as the cap allowed."""
    with pytest.raises(ValueError, match="not a plain number of rows"):
        engine_reading(sql, 100)


# --------------------------------------------------------------------------
# What the reading tells the parser
# --------------------------------------------------------------------------

def test_every_name_in_the_place_of_a_column_is_given():
    reading = engine_reading(
        "SELECT o.id, st.a, x.n FROM orders o JOIN c USING (cid) "
        "JOIN (SELECT cid, COUNT(*) AS n FROM c GROUP BY cid) x ON x.cid = o.cid "
        "WHERE Status = 'x' AND o.customer_id IN (SELECT cu.id FROM customers cu WHERE region = 'eu') "
        "ORDER BY total")
    # could be a column of any table: written alone, or after what is no
    # table of the query (a struct), and what a name is written after where
    # that is no table of the SELECT the name stands in (x is a subquery)
    assert reading.names == {"st", "a", "cid", "status", "region", "total", "x"}
    # asked of one table, and of no other
    assert dict(reading.names_of) == {
        "o": {"id", "customer_id", "cid"}, "cu": {"id"}, "x": {"n", "cid"}}
    assert reading.names_for("O") == reading.names | {"id", "customer_id", "cid"}
    assert reading.names_for("c") == reading.names
    # asked of a table by its name, in the SELECT that names it
    assert {(t.alias or t.name): set(t.asks) for t in reading.tables} == {
        "o": {"id", "customer_id", "cid"}, "c": set(), "cu": {"id"}}


def names_and_asks(sql):
    reading = engine_reading(sql)
    asks: dict = {}
    for table in reading.tables:
        asks.setdefault(table.alias or table.name, set()).update(table.asks)
    return set(reading.names), asks


def test_what_a_name_is_written_after_is_carried_only_where_duckdb_could_look_for_it():
    """``o`` of ``o.id`` could be a column itself, a struct, of a table
    DuckDB looks in before it comes to what the query calls ``o``.  Where
    ``o`` is a table of the very SELECT the name stands in, and nothing else
    is called so, DuckDB looks in that table first: the column is asked of it
    by name and no view is asked for a column ``o``.  The names a view is
    asked for make it another view; an alias must not."""
    # every name stands in the SELECT that names its table: nothing is carried
    assert names_and_asks("SELECT a.id, b.id AS other FROM emp a JOIN emp b ON a.id = b.id "
                          "WHERE a.id < 3 ORDER BY a.id") == (set(), {"a": {"id"}, "b": {"id"}})
    assert names_and_asks("SELECT t.k FROM t WHERE t.g = 1") == (set(), {"t": {"k", "g"}})
    # t.k in the subquery: DuckDB looks in u first, for a column t
    assert names_and_asks("SELECT t.k FROM t WHERE EXISTS (SELECT 1 FROM u WHERE u.k = t.k)") == (
        {"t"}, {"t": {"k"}, "u": {"k"}})
    # one name for two things: the nearer hides the other only while it has the column
    assert names_and_asks("SELECT x.k FROM t x WHERE EXISTS (SELECT 1 FROM u x WHERE x.j = 1)") == (
        {"x"}, {"x": set()})
    # a subquery and a CTE are no table to be asked by name
    assert names_and_asks("SELECT s.k FROM (SELECT k FROM t) s") == ({"s", "k"}, {"t": set()})
    assert names_and_asks("WITH c AS (SELECT k FROM t) SELECT c.k FROM c") == (
        {"c", "k"}, {"t": set(), "c": set()})
    # a table named with its SuperTable goes by its name
    assert names_and_asks("SELECT orders.id FROM lake.orders") == (set(), {"orders": {"id"}})
    # a field of a struct of a table asked by name: the struct is asked of the table
    assert names_and_asks("SELECT t.st.a FROM t") == (set(), {"t": {"st"}})


def test_the_name_of_a_results_column_is_no_name_of_a_tables():
    # ORDER BY total, where the SELECT list gives a total: the result's column
    assert names_and_asks("SELECT g, SUM(v) AS total FROM t GROUP BY g ORDER BY total DESC")[0] == {"g", "v"}
    assert names_and_asks("SELECT k AS t2 FROM t UNION ALL SELECT k FROM u ORDER BY t2")[0] == {"k"}
    # a name of the tables' where the SELECT list gives none, and in any other clause
    assert names_and_asks("SELECT g FROM t ORDER BY total")[0] == {"g", "total"}
    assert names_and_asks("SELECT g AS grp, COUNT(*) AS n FROM t GROUP BY grp")[0] == {"g", "grp"}
    assert names_and_asks("SELECT g AS grp FROM t WHERE grp = 1 ORDER BY grp + 1")[0] == {"g", "grp"}


def test_names_are_given_as_duckdb_compares_them():
    """A to Z without regard to case and nothing else: ``Straße`` is not
    ``STRASSE`` to DuckDB and ``É`` is not ``é``.  Folded as Python folds, a
    name was one with a column it is not, and was not asked of the files."""
    assert er.name_as_compared("Straße_ID É") == "straße_id É"
    reading = engine_reading(
        'SELECT o."Straße", "STRASSE", "É", é, Plain FROM orders o JOIN "Ünit" u ON u.k = o.k '
        'WHERE "ünit".k = 1')
    assert reading.names == {"strasse", "É", "é", "plain", "ünit", "k"}
    assert dict(reading.names_of) == {"o": {"straße", "k"}, "u": {"k"}}
    # the alias as it is written, in whatever case of A to Z
    assert reading.names_for("O") == reading.names | {"straße", "k"}
    assert reading.names_for("U") == reading.names | {"k"}
    assert {(t.alias or t.name): set(t.asks) for t in reading.tables} == {
        "o": {"straße", "k"}, "u": {"k"}}


@pytest.mark.parametrize("sql,in_full", [
    ("SELECT * FROM t", ["t"]),
    ("SELECT t.k FROM t WHERE k IN (SELECT k FROM u)", []),
    ("WITH x AS (SELECT * FROM t WHERE g = 1) SELECT x.k FROM x JOIN u ON u.k = x.k", ["t"]),
    ("SELECT x.k FROM (SELECT * FROM t UNION ALL SELECT * FROM u) x", ["t", "u"]),
    ("SELECT COUNT(*) FROM (SELECT DISTINCT * FROM t WHERE g = 1)", ["t"]),
    ("SELECT COLUMNS('k|w') FROM t WHERE k < 4", ["t"]),
    ("SELECT MAX(COLUMNS(*)) FROM t JOIN u ON t.k = u.k", ["t", "u"]),
    ("SELECT a.* EXCLUDE (w), b.k FROM t a JOIN u b ON a.k = b.k", ["t"]),
    ("SELECT * LIKE 'g%' FROM t", ["t"]),
    ("SELECT t.k FROM t NATURAL JOIN u", ["t", "u"]),
    ("SELECT t.k FROM t JOIN u USING (k)", []),
    ("SELECT t FROM t WHERE k < 3", ["t"]),
    ("SELECT to_json(x) FROM t AS x WHERE x.k = 2", ["t"]),
    ("SELECT x.a FROM t AS x(a, b)", ["t"]),
    ("SELECT #1 FROM t", ["t"]),
    ("SELECT k FROM t ORDER BY COLUMNS('g|w')", ["t"]),
    # none of these depends on what else the table has
    ("SELECT COUNT(*) FROM t", []),
    ("SELECT k, g FROM t ORDER BY ALL", []),
    ("SELECT g, COUNT(*) FROM t GROUP BY ALL", []),
    ("SELECT SUM(v) AS t FROM t ORDER BY t DESC", []),
    ("SELECT k AS t FROM t UNION ALL SELECT k FROM u ORDER BY t", []),
])
def test_the_tables_a_query_depends_on_every_column_of(sql, in_full):
    reading = engine_reading(sql)
    assert sorted(t.name for t in reading.tables if t.all_columns and not t.is_cte) == in_full


def test_a_condition_is_known_by_how_duckdb_reads_it():
    reading = engine_reading(
        "SELECT k FROM t WHERE (k >= 5) AND d = DATE '2024-01-01' AND s = E'a\\tb' "
        "AND k IN (SELECT k FROM u WHERE v BETWEEN 1 AND 2)")
    for written in ("k >= 5", "d = CAST('2024-01-01' AS DATE)", "v BETWEEN 1 AND 2"):
        assert er.condition_as_read(written) in reading.conditions
    # one number, written with and without its zero (SQLGlot writes the zero)
    assert er.condition_as_read("k = 0.5") in engine_reading("SELECT k FROM t WHERE k = .5").conditions
    assert er.condition_as_read("k = 0.50") not in engine_reading("SELECT k FROM t WHERE k = .5").conditions
    assert er.condition_as_read("k = 5") not in engine_reading("SELECT k FROM t WHERE k = 5.").conditions
    # the same text read as another value, or as another condition
    assert er.condition_as_read("s = 'a\\tb'") not in reading.conditions
    assert er.condition_as_read("k > 5") not in reading.conditions
    # not one expression and nothing else
    assert er.condition_as_read("k = 5) FROM t WHERE (1 = 1") is None
    assert er.condition_as_read("k = 5); SELECT (1") is None
    assert er.condition_as_read("k = 5) AS x, (1") is None


# --------------------------------------------------------------------------
# The connections DuckDB is asked through
# --------------------------------------------------------------------------

def test_readings_are_had_from_many_threads_at_once():
    """A few connections serve every thread: none is made for each."""
    import threading

    er.reset_engine_reading()
    failed, finished = [], []

    def read(thread: int) -> None:
        try:
            for i in range(15):
                sql = f"SELECT k, n + {thread * 100 + i} AS m FROM ev x WHERE x.k > {i}"
                reading = engine_reading(sql)
                assert [t.name for t in reading.tables] == ["ev"] and " AS m " in reading.template
                assert er.condition_as_read(f"x.k > {i}") in reading.conditions
            finished.append(thread)
        except BaseException as e:               # a failed assertion too
            failed.append(repr(e))

    threads = [threading.Thread(target=read, args=(n,)) for n in range(16)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(60)
    assert not failed and len(finished) == 16
    assert er._STATE["made"] <= er._CONNECTIONS
    assert len(er._STATE["idle"]) == er._STATE["made"]      # every one handed back


@pytest.mark.skipif(not hasattr(os, "fork"), reason="no fork on this platform")
def test_a_forked_process_reads_with_a_database_of_its_own():
    """The parent's connection is neither used nor let go in the child:
    letting it go there ends the child."""
    import signal

    assert engine_reading("SELECT k FROM ev WHERE k = 1").tables     # the parent has one
    pid = os.fork()
    if pid == 0:                                                     # the child
        code = 4
        try:
            signal.alarm(30)
            template = engine_reading("SELECT k FROM ev WHERE k = 424242").template
            code = 0 if template.startswith("SELECT k FROM") else 3
        finally:
            os._exit(code)
    _pid, status = os.waitpid(pid, 0)
    assert os.WIFEXITED(status) and os.WEXITSTATUS(status) == 0
    assert engine_reading("SELECT k FROM ev WHERE k = 2").tables     # and the parent goes on
