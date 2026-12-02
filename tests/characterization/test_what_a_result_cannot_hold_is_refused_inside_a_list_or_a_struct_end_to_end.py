"""
What a result cannot hold is refused wherever in a column it lies, through
the public reader.

``supertable/engine/tests/test_what_a_result_cannot_hold_is_refused_inside_a_list_or_a_struct.py``
says what was wrong.  Read here from a table, both came back under
``Status.OK``:

    SELECT [TIME '24:00:00'] FROM n                                       [NULL]
    SELECT [340282366920938463463374607431768211455::UHUGEINT] FROM n     [-1]

and so did ``list(md5_number(txt))``, with half of its numbers negative.
Such a result is refused, with the error it has at the top of a column: it
names the column and says what to write.
"""
from __future__ import annotations

import datetime as dt
import uuid
from decimal import Decimal

import polars as pl
import pyarrow as pa
import pytest

from supertable.data_reader import DataReader, engine
from supertable.data_writer import DataWriter
from supertable.super_table import SuperTable
from tests.characterization.raw_files_oracle import ORG

ROLE = "superadmin"
MOST = 10 ** 38 - 1
MD5_A = 129134844867590561315626153795017621772              # 39 digits
MD5_B = 190532336368564675417118094528692087698              # from 2**127
MD5_C = 68286720329634547495158815021605620298               # 38 digits: a result holds it
BIG = "'12345678901234567890123456789012345678901234567890'::BIGNUM"


@pytest.fixture
def sup():
    name = f"inside_{uuid.uuid4().hex[:10]}"
    SuperTable(name, ORG)
    DataWriter(super_name=name, organization=ORG).write(
        role_name=ROLE, simple_name="n", overwrite_columns=[],
        data=pl.DataFrame({"id": [1, 2, 3], "txt": ["a", "b", "c"]}))
    return name


def execute(sup, sql, **options):
    return DataReader(super_name=sup, organization=ORG, query=sql).execute(
        role_name=ROLE, engine=engine.DUCKDB, **options)


def read(sup, sql, **options) -> pl.DataFrame:
    frame, status, message = execute(sup, sql, **options)
    assert str(status).endswith("OK"), f"{message} :: {sql}"
    return frame


def refusal(sup, sql, **options) -> str:
    frame, status, message = execute(sup, sql, **options)
    assert not str(status).endswith("OK"), f"answered: {frame.rows()[:3]} :: {sql}"
    assert frame.height == 0
    return str(message)


def stream(sup, sql):
    return DataReader(super_name=sup, organization=ORG, query=sql).stream(role_name=ROLE, engine=engine.DUCKDB)


BOTH = [{}, {"fullscan": True}]


@pytest.mark.parametrize("options", BOTH)
def test_the_two_queries_as_they_were_reported(sup, options):
    late = refusal(sup, "SELECT [TIME '24:00:00'] FROM n", **options)                              # [NULL]
    wide = refusal(sup, "SELECT [340282366920938463463374607431768211455::UHUGEINT] FROM n", **options)   # [-1]

    assert "of the result holds the time of day 24:00:00" in late and "CAST(... AS VARCHAR)" in late
    assert "of the result holds a whole number of more than 38 digits" in wide and "CAST(... AS VARCHAR)" in wide


@pytest.mark.parametrize("options", BOTH)
@pytest.mark.parametrize("sql", [
    "SELECT list(md5_number(txt) ORDER BY id) AS wide FROM n",                    # 'b' came back negative
    "SELECT id, {'h': md5_number(txt)} AS wide FROM n ORDER BY id",
    "SELECT MAP {txt: md5_number(txt)} AS wide FROM n WHERE id = 2",
    "SELECT MAP {md5_number(txt): id} AS wide FROM n WHERE id = 2",
    f"SELECT [{MOST + 2}::HUGEINT] AS wide FROM n WHERE id = 1",                  # the frame gave MOST + 1
    f"SELECT {{'h': [-{2 ** 127 - 1}::HUGEINT - 1]}} AS wide FROM n WHERE id = 1",
    "SELECT array_value(md5_number(txt)) AS wide FROM n WHERE id = 1",            # 'a': 39 digits
])
def test_a_whole_number_of_more_than_38_digits_inside_a_column_is_refused(sup, sql, options):
    message = refusal(sup, sql, **options)

    assert "column 'wide' of the result" in message and "more than 38 digits" in message
    assert "CAST(... AS VARCHAR)" in message


@pytest.mark.parametrize("options", BOTH)
@pytest.mark.parametrize("sql", [
    "SELECT id, {'at': CASE WHEN id = 2 THEN TIME '24:00:00' ELSE TIME '12:00:00' END} AS late FROM n ORDER BY id",
    "SELECT list(CASE WHEN id = 3 THEN TIME '24:00:00' ELSE TIME '12:00:00' END) AS late FROM n",
    "SELECT MAP {txt: TIME '24:00:00'} AS late FROM n WHERE id = 1",
])
def test_a_time_of_24_hours_inside_a_column_is_refused(sup, sql, options):
    assert "column 'late' of the result holds the time of day 24:00:00" in refusal(sup, sql, **options)


@pytest.mark.parametrize("sql", [
    f"SELECT [{BIG}] AS big FROM n WHERE id = 1",
    f"SELECT {{'b': {BIG}, 'k': id}} AS big FROM n",
])
def test_a_bignum_inside_a_column_is_refused(sup, sql):
    message = refusal(sup, sql)                              # was its bytes

    assert "column 'big' of the result holds values of a type that has no form outside the engine (bignum)" in message


@pytest.mark.parametrize("options", BOTH)
def test_what_a_result_holds_inside_a_column_is_returned_exactly(sup, options):
    assert read(sup, "SELECT list(md5_number(txt)::VARCHAR ORDER BY id) AS digits FROM n", **options).rows() == [
        ([str(MD5_A), str(MD5_B), str(MD5_C)],)]
    assert read(sup, "SELECT [md5_number(txt)] AS n38, {'h': -id::HUGEINT, 'u': md5_number(txt)} AS s "
                     "FROM n WHERE id = 3", **options).rows() == [
        ([Decimal(MD5_C)], {"h": Decimal(-3), "u": Decimal(MD5_C)})]
    assert read(sup, f"SELECT [{MOST}::UHUGEINT, 5::UHUGEINT] AS l, [-{MOST}::HUGEINT] AS h FROM n WHERE id = 1",
                **options).rows() == [([Decimal(MOST), Decimal(5)], [Decimal(-MOST)])]
    assert read(sup, "SELECT id, {'at': TIME '23:59:59'} AS s, [TIME '00:00:00'] AS l FROM n WHERE id = 1",
                **options).rows() == [(1, {"at": dt.time(23, 59, 59)}, [dt.time(0, 0)])]
    assert read(sup, "SELECT list(id ORDER BY id) AS ids, {'n': count(*)} AS s FROM n", **options).rows() == [
        ([1, 2, 3], {"n": 3})]


def test_a_stream_refuses_the_numbers_and_the_bignum_and_hands_the_time_on(sup):
    """A stream hands Arrow on, and Arrow holds 24:00:00; it does not hold a
    UHUGEINT from 2**127, which reached the consumer as a negative number."""
    with pytest.raises(ValueError, match="column 'wide' of the result .* more than 38 digits"):
        list(stream(sup, "SELECT list(md5_number(txt) ORDER BY id) AS wide FROM n").batches())
    with pytest.raises(ValueError, match="'wide'"):
        list(stream(sup, "SELECT id, {'h': md5_number(txt)} AS wide FROM n ORDER BY id").batches())
    with pytest.raises(ValueError, match="'big' of the result holds values of a type that has no form"):
        list(stream(sup, f"SELECT [{BIG}] AS big FROM n").batches())

    late = pa.Table.from_batches(list(stream(sup, "SELECT [TIME '24:00:00'] AS late FROM n WHERE id = 1").batches()))
    assert late.column("late").chunk(0).flatten().cast(pa.int64()).to_pylist() == [86_400_000_000]
    fits = pa.Table.from_batches(list(stream(sup, "SELECT [md5_number(txt)] AS n FROM n WHERE id = 3").batches()))
    assert fits.column("n").to_pylist() == [[Decimal(MD5_C)]]
