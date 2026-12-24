"""
A feed read page by page returns every row once, in order, whatever it is
sorted by.

``query_odata_sql_stream`` resumes after the last row of a page with a condition
on the sort columns. Two kinds of value broke it, and each ended with
``Status.OK``:

* a DOUBLE or a FLOAT was written as a bare number, which DuckDB reads as a
  DECIMAL: one value in nine was then not equal to itself. Ascending, the rows
  level with the last one were skipped; descending, the last row came again,
  for ever where a page held only such rows;
* a NULL is neither above nor below a value: with NULLs sorted last the feed
  ended before the first of them.

Every order is compared with the order Python gives the same rows. The engine
compares text without regard to case, and NaN as the greatest number.
"""
from __future__ import annotations

import datetime as dt
import functools
import random
import struct
from decimal import Decimal

import pyarrow as pa
import pytest

from supertable.data_writer import DataWriter
from supertable.engine.engine_enum import Engine
from supertable.odata.stream import query_odata_sql_stream
from supertable.super_table import SuperTable

ORG = "kladna-soft"
SUPER = "feeds"
ROLE = "superadmin"
UTC = dt.timezone.utc
RND = random.Random(20261224)
PAGE = 9


def _float32(value):
    return struct.unpack("f", struct.pack("f", value))[0]


def _pool(make, size=12):
    """Few values, so that a page often ends among rows of equal value."""
    return [make() for _ in range(size)]


COLUMNS = {
    "whole": (pa.int64(), [-2**63, -1, 0, 1, 2**62, 2**63 - 1]),
    "unsigned": (pa.uint64(), [0, 1, 2**63, 2**64 - 1]),
    "ratio": (pa.float64(), _pool(lambda: RND.randint(1, 99) / RND.randint(100, 999))),
    "double": (pa.float64(), _pool(RND.random) + [0.0, -0.0, 1e300, 5e-324, float("inf"), float("-inf"), float("nan")]),
    "single": (pa.float32(), _pool(lambda: _float32(RND.random())) + [float("nan"), _float32(-0.1)]),
    "money": (pa.decimal128(38, 10), _pool(lambda: Decimal(RND.randint(-10**37, 10**37)).scaleb(-10))),
    "words": (pa.string(), ["a", "B", "b'", "é", "", "z\\", "a\nb", "a\x00b", "a\x00", "NULL", "\U0001f600", '"', "--"]),
    "moment": (pa.timestamp("us"), [dt.datetime(y, 3, 31, 2, 30, 0, u) for y in (1, 1900, 2024, 9999) for u in (0, 1)]),
    "fine": (pa.timestamp("ns"), [1_711_852_200_000_000_000 + n for n in (0, 1, 999, 1000)]),
    "zoned": (pa.timestamp("us", tz="UTC"), [dt.datetime(y, m, 27, 0, 30, 0, 1, tzinfo=UTC) + dt.timedelta(minutes=30 * n)
                                             for y, m in ((1850, 3), (2024, 10)) for n in range(4)]),
    "day": (pa.date32(), [dt.date(1, 1, 1), dt.date(1970, 1, 1), dt.date(2024, 2, 29), dt.date(9999, 12, 31)]),
    "clock": (pa.time64("us"), [dt.time(0, 0), dt.time(1, 2, 3, 5), dt.time(23, 59, 59, 999999)]),
    "flag": (pa.bool_(), [True, False]),
    "raw": (pa.binary(), [b"", b"\x00", b"'\\x", b"\xff\x01", b"zz"]),
    "several": (pa.list_(pa.int64()), [[], [1], [1, 2], [2]]),
    "record": (pa.struct([("ratio", pa.float64()), ("it's", pa.string())]),
               [{"ratio": n / 7, "it's": text} for n in (1, 4) for text in ("", "b'")]),
}


@pytest.fixture
def table(hermetic_fakeredis):
    SuperTable(SUPER, ORG)
    writer = DataWriter(super_name=SUPER, organization=ORG)
    for part in range(3):
        data = {name: pa.array([None if RND.random() < 0.25 else RND.choice(values) for _ in range(20)], kind)
                for name, (kind, values) in COLUMNS.items()}
        data["id"] = pa.array(range(part * 20, part * 20 + 20))
        writer.write(role_name=ROLE, simple_name="t", overwrite_columns=[], data=pa.table(data))
    writer.write(role_name=ROLE, simple_name="t", overwrite_columns=["id"], delete_only=True,
                 data=pa.table({"id": [3, 25, 26, 59]}))


def _rows(sql, **page):
    stream = query_odata_sql_stream(ORG, SUPER, sql, ROLE, engine=Engine.DUCKDB, **page)
    return [row for batch in stream for row in batch.to_pylist()]


def _feed(sql, order, say_nulls=False):
    """The ids of every page, and how many pages it took."""
    ids, boundary = [], None
    for _ in range(20):
        rows = _rows(sql, max_total_rows=PAGE, continuation_boundary=boundary)
        if not rows:
            return ids
        ids += [row["id"] for row in rows]
        boundary = {"version": 1, "row_identity": rows[-1]["__rowid__"], "order": [
            {"column": name, "direction": direction, "value": rows[-1][name],
             **({"nulls": nulls} if say_nulls else {})}
            for name, direction, nulls in order]}
    return ids + ["the feed does not end"]


def _comparable(value):
    if isinstance(value, float):
        return (value != value, 0.0 if value != value else value)
    if isinstance(value, dict):
        return list(value.values())
    return value.lower().encode() if isinstance(value, str) else value


def _in_order(rows, order):
    def compare(left, right):
        for name, direction, nulls in order:
            a, b = left[name], right[name]
            if a is None or b is None:
                if (a is None) != (b is None):
                    return -1 if (a is None) == (nulls == "first") else 1
                continue
            a, b = _comparable(a), _comparable(b)
            if a != b:
                return (1 if a > b else -1) * (1 if direction == "asc" else -1)
        return left["__rowid__"] - right["__rowid__"]
    return [row["id"] for row in sorted(rows, key=functools.cmp_to_key(compare))]


def test_a_feed_sorted_by_any_column_returns_every_row_once(table):
    rows = _rows("SELECT * FROM t")
    assert len(rows) == 56
    wrong = {}
    for turn, name in enumerate(COLUMNS):
        # Both directions of every column, each with NULLs at one end; the two
        # ends change places from column to column.
        for direction, nulls in zip(("asc", "desc"), ("last", "first") if turn % 2 else ("first", "last")):
            order = [(name, direction, nulls)]
            got = _feed(f'SELECT * FROM t ORDER BY "{name}" {direction} NULLS {nulls}, "__rowid__" ASC', order)
            if got != _in_order(rows, order):
                wrong[f"{name} {direction} nulls {nulls}"] = (len(got), len(set(got)))
    assert not wrong, f"rows returned and distinct rows, of 56: {wrong}"


def test_a_feed_sorted_by_several_columns_returns_every_row_once(table):
    rows = _rows("SELECT * FROM t")
    names, turn = list(COLUMNS), random.Random(7)
    for _ in range(12):
        order = [(name, turn.choice(["asc", "desc"]), turn.choice(["first", "last"])) for name in turn.sample(names, 2)]
        sql = ("SELECT * FROM t ORDER BY " + ", ".join(f'"{n}" {d} NULLS {p}' for n, d, p in order) + ', "__rowid__" ASC')
        assert _feed(sql, order, say_nulls=turn.random() < 0.5) == _in_order(rows, order), sql


def test_nulls_come_last_where_the_query_does_not_say(table):
    """DuckDB's own rule, in both directions."""
    rows = _rows("SELECT * FROM t")
    for direction in ("asc", "desc"):
        order = [("ratio", direction, "last")]
        assert _feed(f"SELECT * FROM t ORDER BY ratio {direction}, __rowid__", order) == _in_order(rows, order)


def test_a_feed_with_null_flags_of_its_own_is_read_as_before(table):
    """dataisland-core's OData service selects ``c IS NULL`` as a column of
    its own and puts it into the boundary before ``c``."""
    rows = _rows("SELECT * FROM t")
    ids, boundary = [], None
    sql = ('SELECT "id", "ratio", "__rowid__", "ratio" IS NULL AS "__odata_null_0__" FROM "t" '
           'ORDER BY "ratio" DESC NULLS LAST, "__rowid__" ASC')
    while page := _rows(sql, max_total_rows=PAGE, continuation_boundary=boundary):
        ids += [row["id"] for row in page]
        last = page[-1]
        order = [{"column": "__odata_null_0__", "direction": "asc", "value": last["ratio"] is None}]
        if last["ratio"] is not None:
            order.append({"column": "ratio", "direction": "desc", "value": last["ratio"]})
        boundary = {"version": 1, "order": order, "row_identity": last["__rowid__"]}
        assert len(ids) < 100
    assert ids == _in_order(rows, [("ratio", "desc", "last")])


@pytest.mark.parametrize("ends", [("first", "last"), ("last", "first")])
@pytest.mark.parametrize("select, inside", [
    ('t.id, t.whole, u.whole AS other, t."__rowid__"', "{}"),
    ('t.id, t.whole, u.whole AS other, t."__rowid__"', "SELECT * FROM ({}) q"),
])
def test_each_of_two_tables_places_the_nulls_of_its_own_column(table, ends, select, inside):
    """``u.whole`` was taken for the selected ``t.whole`` as well, whose NULLs
    were then looked for at the wrong end."""
    DataWriter(super_name=SUPER, organization=ORG).write(
        role_name=ROLE, simple_name="u", overwrite_columns=[],
        data=pa.table({"id": pa.array(range(60)), "whole": pa.array([None if n % 3 == 0 else n % 4 for n in range(60)])}))
    order = [("other", "desc", ends[0]), ("whole", "asc", ends[1])]
    sql = inside.format(f"SELECT {select} FROM t JOIN u ON t.id = u.id "
                        f'ORDER BY u.whole DESC NULLS {ends[0]}, t.whole ASC NULLS {ends[1]}, t."__rowid__"')
    assert _feed(sql, order) == _in_order(_rows(sql), order)


def test_a_column_that_two_tables_of_a_star_can_have_is_not_guessed(table):
    boundary = {"version": 1, "row_identity": 1, "order": [{"column": "whole", "direction": "asc", "value": 1}]}
    with pytest.raises(ValueError, match="names in two tables"):
        _rows('SELECT t.*, u.day AS d FROM t JOIN t AS u ON t.id = u.id '
              'ORDER BY u.whole NULLS FIRST, t.whole NULLS LAST, t."__rowid__"', continuation_boundary=boundary)
