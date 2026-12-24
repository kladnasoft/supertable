"""D-10: what ``spark_proven_sql`` lets through answers alike on Spark and DuckDB.

Every statement runs on both engines, over the values where the two could
differ, and has to give the same names, types, rows and, where it sorts, the
same order.  ``SAME_ON_BOTH`` is also what ``test_spark_proven_sql.py`` checks
the list against without a server.

Needs a Thrift server that reads this machine's files, in any time zone
(``SUPERTABLE_SPARK_LIVE_HOST``, ``SUPERTABLE_SPARK_LIVE_PORT``).
"""

import datetime
import math
import os
from decimal import Decimal as D
from types import SimpleNamespace

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from supertable.data_classes import Reflection, SuperSnapshot
from supertable.engine import spark_thrift as spark
from supertable.engine.duckdb import DuckDBEngine
from supertable.engine.engine_config import resolve_engine_configs
from supertable.engine.arrow_result import materialize
from supertable.utils.sql_parser import SQLParser

LIVE_HOST = os.environ.get("SUPERTABLE_SPARK_LIVE_HOST", "").strip()

_DAY, _AT = datetime.date, datetime.datetime
_NONE = None
#: name -> (type, values): the ends of the range, signed zero, NaN, days
#: before 1583 and after 2261, an hour that some zones skip, empty text.
_COLUMNS = {
    "id": (pa.int64(), list(range(1, 15))),
    "i8": (pa.int8(), [0, 1, -1, 127, -128, _NONE, 5, 5, 1, 0, _NONE, 3, 2, 1]),
    "i32": (pa.int32(), [0, 1, -1, 2**31 - 1, -2**31, _NONE, 5, 5, 1, 0, _NONE, 3, 2, 1]),
    "i64": (pa.int64(), [0, 1, -1, 2**63 - 1, -2**63, _NONE, 5, 5, 1, 0, _NONE, 2**53 + 1, 2**53, -7]),
    "dc": (pa.decimal128(18, 2), [D("0.00"), D("1.10"), D("-1.10"), D("9999999999999999.99"),
                                  D("-9999999999999999.99"), _NONE, D("5.00"), D("5.00"), D("1.10"), D("0.00"),
                                  _NONE, D("2.50"), D("2.49"), D("0.01")]),
    "dd": (pa.decimal128(5, 3), [D("0.000"), D("1.100"), D("-1.100"), D("99.999"), D("-99.999"), _NONE, D("5.000"),
                                 D("5.000"), D("1.101"), D("0.000"), _NONE, D("2.500"), D("2.499"), D("0.001")]),
    "x": (pa.float64(), [0.0, -0.0, math.nan, math.inf, -math.inf, _NONE, 1e300, 0.1, 0.30000000000000004, 1.1,
                         _NONE, 2.0**53, -7.5, math.nan]),
    "f": (pa.float32(), [0.0, -0.0, math.nan, math.inf, -math.inf, _NONE, 1e30, 0.1, 0.3, 1.1, _NONE, 2.0**24,
                         -7.5, 3e38]),
    "b": (pa.bool_(), [True, False, _NONE, True, False, _NONE, True, True, False, False, _NONE, True, False, True]),
    "s": (pa.string(), ["a", "A", "", _NONE, " ", "a%b", "a_b", "a\\b", "it's", "\u00c9t\u00e9", "\U0001f600x",
                        "line\nbreak", "123", "a\tb"]),
    "s2": (pa.string(), ["a", "b", "a", _NONE, "", "A", "%", "\\", "null", "NULL", "\u00e9t\u00e9", "x\r\ny",
                         "123 ", "\u212a"]),
    "d": (pa.date32(), [_DAY(2024, 1, 1), _DAY(2024, 2, 29), _DAY(1969, 12, 31), _DAY(1970, 1, 1), _DAY(1, 1, 1),
                        _NONE, _DAY(9999, 12, 31), _DAY(1582, 10, 4), _DAY(1582, 10, 15), _DAY(2023, 12, 31), _NONE,
                        _DAY(2024, 12, 30), _DAY(2024, 1, 1), _DAY(1900, 2, 28)]),
    "ts": (pa.timestamp("us"), [_AT(2024, 1, 1), _AT(2024, 2, 29, 23, 59, 59, 999999),
                                _AT(1969, 12, 31, 23, 59, 59, 1), _AT(1970, 1, 1), _AT(1, 1, 1, 0, 0, 0, 1), _NONE,
                                _AT(9999, 12, 31, 23, 59, 59, 999999), _AT(1582, 10, 4, 12), _AT(1582, 10, 15, 0, 30),
                                _AT(2023, 12, 31, 22, 30), _NONE, _AT(2024, 12, 30, 1, 2, 3, 400000),
                                _AT(2024, 3, 31, 2, 30), _AT(1900, 1, 1, 0, 0, 1)]),
    "tn": (pa.timestamp("ns"), [None if at is None else at * 1000 for at in (
        0, 1, -1, 1704067200000000, -1704067200000001, _NONE, 1711852200000000, 1711852200000000, 999999, 1000000,
        _NONE, 10**15, -5 * 10**14, 2 * 10**15)]),
    "bin": (pa.binary(), [b"", b"\x00", b"a", b"\xff\xfe", _NONE, b"abc", b"'", b"\\", b"A", b"a", _NONE, b"\n",
                          b"\t", b"z"]),
    "k": (pa.int64(), [1, 2, 3, _NONE, 1, 2, 9, 9, _NONE, 1, 4, 5, 6, 7]),
}
_WHOLE = pa.table({name: pa.array(values, type=kind) for name, (kind, values) in _COLUMNS.items()})
#: As three writes with three sets of columns, the last in another order.
STORED = [
    _WHOLE.slice(0, 6),
    _WHOLE.slice(6, 5).drop_columns(["dd", "s2"]),
    _WHOLE.slice(11, 3).select(list(reversed(_WHOLE.column_names))),
]
JOINED = pa.table({
    "k": pa.array([1, 2, 2, 4, None, 9], pa.int64()),
    "v": pa.array([10, 20, 21, 40, 50, None], pa.int32()),
    "w": pa.array([D("1.10"), D("5.00"), None, D("0.00"), D("2.50"), D("0.01")], pa.decimal128(18, 2)),
})
#: The table's columns as a snapshot declares them.
TYPES = {
    "id": "Int64", "i8": "Int8", "i32": "Int32", "i64": "Int64", "dc": "Decimal(precision=18, scale=2)",
    "dd": "Decimal(precision=5, scale=3)", "x": "Float64", "f": "Float32", "b": "Boolean", "s": "String",
    "s2": "String", "d": "Date", "ts": "Datetime(time_unit='us', time_zone=None)",
    "tn": "Datetime(time_unit='ns', time_zone=None)", "bin": "Binary", "k": "Int64",
}

SAME_ON_BOTH = [
    # what is shown
    "SELECT * FROM t",
    "SELECT t.* FROM t WHERE id < 4",
    "SELECT ID, S AS Text FROM t ORDER BY 1",
    'SELECT id AS "My Id", "i8" AS "sel;ect" FROM t ORDER BY "My Id"',
    "SELECT count(*), 1 AS one FROM t",
    "SELECT '', id FROM t ORDER BY id",
    "SELECT NULL AS a, id, true AS b, 1.50 AS c, 'x' AS d, 3000000000 AS e FROM t ORDER BY id",
    "SELECT CAST('2024-01-01' AS DATE) AS a, TIMESTAMP '2024-01-01 10:20:30.5' AS b FROM t",
    # sorting, grouping, limits
    "SELECT x FROM t ORDER BY x, id",
    "SELECT id FROM t ORDER BY x DESC, id",
    "SELECT id FROM t ORDER BY x NULLS FIRST, id",
    "SELECT i64 FROM t ORDER BY i64 DESC NULLS FIRST, id",
    "SELECT dc, id FROM t ORDER BY dc DESC, id DESC LIMIT 5 OFFSET 3",
    "SELECT ts, tn FROM t ORDER BY ts, tn",
    "SELECT id FROM t ORDER BY id LIMIT 0",
    "SELECT x, count(*) FROM t GROUP BY x",
    "SELECT DISTINCT i8, b, d FROM t",
    # Spark calls the first column id, ts: what is sorted by is the table's.
    "SELECT CAST(id AS VARCHAR) FROM t ORDER BY id LIMIT 3",
    "SELECT (CAST(ts AS DATE)), id FROM t ORDER BY ts DESC, id LIMIT 4",
    "SELECT CAST(ts AS DATE), sum(id) FROM t GROUP BY CAST(ts AS DATE) HAVING sum(id) > 3 ORDER BY CAST(ts AS DATE)",
    "SELECT DISTINCT CAST(ts AS DATE) FROM t ORDER BY CAST(ts AS DATE)",
    "SELECT * FROM (SELECT CAST(id AS VARCHAR), k FROM t ORDER BY id LIMIT 4) AS q ORDER BY k",
    "SELECT dd FROM t GROUP BY dd ORDER BY dd",
    "SELECT date_trunc('month', ts) AS m, sum(i32) AS s FROM t GROUP BY 1 ORDER BY 1",
    "SELECT i32 + 1 AS a, count(*) FROM t WHERE id > 5 GROUP BY i32 + 1 ORDER BY a",
    "SELECT i8, sum(id) AS total FROM t GROUP BY ALL ORDER BY total, i8",
    "SELECT i8, sum(id) AS total FROM t GROUP BY i8 HAVING sum(id) > 5 AND count(*) >= 1 ORDER BY i8",
    # aggregates
    "SELECT count(DISTINCT x), count(x), count(*), count(s), count(bin) FROM t",
    "SELECT min(x), max(x), min(i64), max(i64), min(dc), min(d), max(ts), min(tn), min(b), max(b) FROM t",
    "SELECT i8, sum(i32), sum(id), sum(dc), sum(dd), min(ts), max(d) FROM t GROUP BY i8 ORDER BY i8",
    "SELECT b, count(*) FILTER (WHERE i8 > 1) AS n, sum(id) FILTER (WHERE i8 = 1) AS s FROM t GROUP BY b ORDER BY b",
    "SELECT sum(i32), count(*), max(d) FROM t WHERE id > 100",
    "SELECT sum(i64) FROM t WHERE id < 5",
    # comparisons
    "SELECT id FROM t WHERE x = 0 ORDER BY id",
    "SELECT id FROM t WHERE x = x ORDER BY id",
    "SELECT id FROM t WHERE NOT (x > 1) ORDER BY id",
    "SELECT id FROM t WHERE x > i64 ORDER BY id",
    "SELECT id FROM t WHERE x IN (0, 0.1, 1.1) ORDER BY id",
    "SELECT id FROM t WHERE x BETWEEN 0 AND 2 ORDER BY id",
    "SELECT id FROM t WHERE i64 BETWEEN 1 AND 5.5 ORDER BY id",
    "SELECT id FROM t WHERE x BETWEEN 1 AND i64 ORDER BY id",
    "SELECT id FROM t WHERE i64 = dc ORDER BY id",
    "SELECT id FROM t WHERE dc < dd ORDER BY id",
    "SELECT id FROM t WHERE dc IN (1.1, 5, 0.01) ORDER BY id",
    "SELECT id FROM t WHERE i64 IN (0, 1, 9007199254740993) ORDER BY id",
    "SELECT id FROM t WHERE i64 NOT IN (0, 1, NULL) ORDER BY id",
    "SELECT id FROM t WHERE i8 > 1.5 ORDER BY id",
    "SELECT id FROM t WHERE i64 > 9223372036854775806 ORDER BY id",
    "SELECT id FROM t WHERE i8 NOT BETWEEN 1 AND 5 ORDER BY id",
    "SELECT id FROM t WHERE i8 IS DISTINCT FROM 1 ORDER BY id",
    "SELECT id FROM t WHERE x IS NOT DISTINCT FROM x ORDER BY id",
    "SELECT id FROM t WHERE d = '2024-01-01' ORDER BY id",
    "SELECT id FROM t WHERE d < DATE '1582-10-15' ORDER BY id",
    "SELECT id FROM t WHERE d IN ('2024-01-01', '9999-12-31') ORDER BY id",
    "SELECT id FROM t WHERE ts >= '2024-01-01' ORDER BY id",
    "SELECT id FROM t WHERE ts = TIMESTAMP '2024-02-29 23:59:59.999999' ORDER BY id",
    "SELECT id FROM t WHERE ts > d ORDER BY id",
    "SELECT id FROM t WHERE ts BETWEEN DATE '1900-01-01' AND DATE '2024-01-01' ORDER BY id",
    "SELECT id FROM t WHERE tn < TIMESTAMP '1970-01-01 00:00:00' ORDER BY id",
    # logic
    "SELECT id FROM t WHERE b IS NULL AND s IS NOT NULL ORDER BY id",
    "SELECT id FROM t WHERE i8 = 1 AND b OR NOT i8 = 1 AND NOT b ORDER BY id",
    "SELECT id FROM t WHERE (i8 > 1) = b ORDER BY id",
    "SELECT id FROM t WHERE false ORDER BY id",
    "SELECT id, i8 > 1 AS a1, x > 1 AS a2, b AND i8 > 0 AS a3, b OR i8 > 0 AS a4 FROM t ORDER BY id",
    # text
    "SELECT id FROM t WHERE s = '' ORDER BY id",
    "SELECT id FROM t WHERE s2 IN ('123', '%', '') ORDER BY id",
    "SELECT id FROM t WHERE s2 IS DISTINCT FROM '' ORDER BY id",
    "SELECT id FROM t WHERE s LIKE 'a_b' ORDER BY id",
    "SELECT id FROM t WHERE s LIKE '_x' ORDER BY id",
    "SELECT id FROM t WHERE s LIKE 'line%break' ORDER BY id",
    "SELECT id FROM t WHERE s LIKE '%''%' ORDER BY id",
    "SELECT id FROM t WHERE s NOT LIKE '%a%' ORDER BY id",
    "SELECT id FROM t WHERE s2 LIKE '%[a-z]%' OR s2 LIKE '%.%' OR s2 LIKE '(%' ORDER BY id",
    "SELECT id, s || s2 AS a, s || '-' || s2 AS c FROM t ORDER BY id",
    # arithmetic
    "SELECT id, id + 1 AS a, id - 1 AS b1, id * 3 AS c, -id AS d1, id / 4 AS e FROM t ORDER BY id",
    "SELECT id, i32 / 7 AS a, x / 3 AS b1, x * 0.1 AS c, x + 1 AS d1, x - i64 AS e FROM t WHERE id <> 1 ORDER BY id",
    "SELECT id, i64 / 3 AS a FROM t ORDER BY id",
    # CASE and the like
    "SELECT id, CASE WHEN i8 > 1 THEN 'big' WHEN i8 IS NULL THEN 'none' ELSE 'small' END AS a FROM t ORDER BY id",
    "SELECT id, CASE i8 WHEN 1 THEN 10 WHEN 5 THEN 50 END AS a FROM t ORDER BY id",
    "SELECT id, CASE WHEN b THEN i8 ELSE i64 END AS a, CASE WHEN b THEN x END AS c FROM t ORDER BY id",
    "SELECT id, COALESCE(i64, 0) AS a, COALESCE(s, s2, 'none') AS c, COALESCE(NULL, i64) AS e FROM t ORDER BY id",
    "SELECT id, NULLIF(i64, 1) AS a, NULLIF(s, '') AS c, NULLIF(x, 0) AS e FROM t ORDER BY id",
    # casts and parts of a moment
    "SELECT id, CAST(i8 AS BIGINT) AS a, CAST(i64 AS DOUBLE) AS b1, CAST(i64 AS VARCHAR) AS c, "
    "CAST(f AS DOUBLE) AS e, CAST(ts AS DATE) AS g, CAST(d AS TIMESTAMP) AS h, CAST(tn AS DATE) AS i FROM t ORDER BY id",
    "SELECT id, date_trunc('year', ts) AS y, date_trunc('quarter', ts) AS q, date_trunc('month', ts) AS m, "
    "date_trunc('week', ts) AS w, date_trunc('day', ts) AS a, date_trunc('hour', ts) AS h, "
    "date_trunc('minute', ts) AS mi, date_trunc('second', ts) AS c FROM t ORDER BY id",
    "SELECT id, date_trunc('month', tn) AS m, date_trunc('hour', tn) AS h FROM t ORDER BY id",
    "SELECT id, year(ts) AS a, quarter(ts) AS b1, month(ts) AS c, day(ts) AS e, hour(ts) AS g, minute(ts) AS h, "
    "extract(year FROM d) AS i, extract(month FROM d) AS j, extract(hour FROM ts) AS l FROM t ORDER BY id",
    # joins, subqueries, unions
    "SELECT t.id, u.v FROM t JOIN u ON t.k = u.k ORDER BY t.id, u.v",
    "SELECT t.id, u.v FROM t LEFT JOIN u ON t.k = u.k ORDER BY t.id, u.v",
    "SELECT t.id, u.v FROM t RIGHT JOIN u ON t.k = u.k ORDER BY t.id, u.v",
    "SELECT t.id, u.v FROM t FULL OUTER JOIN u ON t.k = u.k AND u.v > 10 ORDER BY t.id, u.v",
    "SELECT t.id, u.v FROM t CROSS JOIN u WHERE t.id < 3 ORDER BY t.id, u.v",
    "SELECT t.id, u.v FROM t, u WHERE t.k = u.k ORDER BY t.id, u.v",
    "SELECT a.v, b.v, t.id FROM u AS a, u AS b LEFT JOIN t ON b.k = t.k ORDER BY a.v, b.v, t.id",
    "SELECT a.v, b.v, t.id FROM u AS a CROSS JOIN u AS b RIGHT JOIN t ON b.k = t.k ORDER BY t.id, a.v, b.v",
    "SELECT t.id, u.w FROM t JOIN u ON t.dc = u.w ORDER BY t.id, u.v",
    "SELECT id, k, v FROM t LEFT JOIN u USING (k) ORDER BY id, v",
    "SELECT a.id, b.id FROM t AS a JOIN t AS b ON a.k = b.id ORDER BY a.id, b.id",
    "SELECT a.*, b.v FROM (SELECT id, k FROM t) AS a LEFT JOIN u AS b ON a.k = b.k ORDER BY a.id, b.v",
    "WITH q AS (SELECT id, k FROM t WHERE id < 8), r AS (SELECT k, count(*) AS n FROM q GROUP BY k) "
    "SELECT q.id, r.n FROM q JOIN r ON q.k = r.k ORDER BY q.id",
    "SELECT id FROM t UNION ALL SELECT v FROM u ORDER BY 1",
    "SELECT i8 FROM t UNION SELECT v FROM u ORDER BY 1",
    "SELECT i8 AS z FROM t UNION ALL SELECT i64 FROM t ORDER BY z LIMIT 5",
    "SELECT id FROM (SELECT id, i8 FROM t ORDER BY i8, id LIMIT 4) ORDER BY id",
]

#: Accepted as well, and an error on Spark instead of another answer.
STOPS_ON_SPARK = [
    "SELECT id, i64 + 1 AS a FROM t ORDER BY id",
    "SELECT id, i32 * i32 AS a FROM t ORDER BY id",
    "SELECT id, 1 / i32 AS a FROM t ORDER BY id",
    "SELECT sum(i64) + 0 AS a FROM t WHERE id IN (4, 7)",
]


def _write(table, path):
    """As a write of the library leaves it: with its own two columns."""
    rows = list(range(table.num_rows))
    pq.write_table(table.append_column("__rowid__", pa.array(rows, pa.int64()))
                   .append_column("__timestamp__", pa.array(rows, pa.timestamp("us", "UTC"))), path)


@pytest.fixture(scope="module")
def files(tmp_path_factory):
    folder = tmp_path_factory.mktemp("proven")
    os.chmod(folder, 0o755)
    written = {"t": [], "u": [], "spill": str(folder)}
    for name, tables in (("t", STORED), ("u", [JOINED])):
        for number, table in enumerate(tables):
            path = str(folder / f"{name}{number}.parquet")
            _write(table, path)
            written[name].append(path)
    return written


def _question(sql, files):
    parser = SQLParser("lake", sql, "duckdb")
    names = sorted({table.simple_name for table in parser.get_table_tuples()} & {"t", "u"})
    schemas = {"t": _WHOLE.schema, "u": JOINED.schema}
    supers = [SuperSnapshot("lake", name, 1, list(files[name]), set(schemas[name].names)) for name in names]
    return Reflection("LOCAL", 0, len(supers), supers), parser


def on_spark(sql, files):
    executor = spark.SparkThriftExecutor.__new__(spark.SparkThriftExecutor)
    executor.storage, executor.organization = None, "proven_sql"
    executor.catalog = SimpleNamespace(select_spark_cluster=lambda *_args, **_kwargs: {
        "cluster_id": "live", "thrift_host": LIVE_HOST,
        "thrift_port": int(os.environ.get("SUPERTABLE_SPARK_LIVE_PORT", "10000")), "auth": "NONE",
    })
    reflection, parser = _question(sql, files)
    return materialize(executor.execute(reflection, parser, None, lambda _event: None, stream_batch_rows=1000))


def on_duckdb(sql, files):
    reflection, parser = _question(sql, files)
    return materialize(DuckDBEngine(storage=None).stream(
        reflection=reflection, parser=parser, query_manager=SimpleNamespace(temp_dir=files["spill"]), timer_capture=lambda _event: None,
        engine_config=resolve_engine_configs("proven_sql", None)["lite"]))


def _cell(value):
    # NaN is NaN, and 0.0 is -0.0: DuckDB itself returns one for the other
    # where it sorts.
    return repr(value + 0.0) if isinstance(value, float) else repr(value)


def _shown(frame, sql):
    rows = [tuple(_cell(value) for value in row) for row in frame.rows()]
    return frame.columns, frame.dtypes, rows if " ORDER BY " in sql else sorted(rows)


live = pytest.mark.skipif(not LIVE_HOST, reason="set SUPERTABLE_SPARK_LIVE_HOST to run live Spark checks")


@live
@pytest.mark.parametrize("sql", SAME_ON_BOTH)
def test_live_both_engines_give_one_answer(sql, files):
    assert _shown(on_spark(sql, files), sql) == _shown(on_duckdb(sql, files), sql)


@live
@pytest.mark.parametrize("sql", STOPS_ON_SPARK)
def test_live_what_spark_cannot_hold_is_an_error(sql, files):
    with pytest.raises(Exception, match="OVERFLOW|DIVIDE_BY_ZERO|OUT_OF_RANGE"):
        on_spark(sql, files)


@live
def test_live_a_moment_with_nanoseconds_to_lose_is_an_error(tmp_path):
    os.chmod(tmp_path, 0o755)
    path = str(tmp_path / "nanos.parquet")
    _write(pa.table({"id": [1], "tn": pa.array([1], pa.timestamp("ns"))}), path)
    with pytest.raises(Exception, match="nanoseconds"):
        on_spark("SELECT id, tn FROM t", {"t": [path]})
    assert on_spark("SELECT id FROM t", {"t": [path]}).rows() == [(1,)]
