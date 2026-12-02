"""
A result holds no number it cannot show, through the public reader.

``supertable/engine/tests/test_a_result_holds_no_number_it_cannot_show.py``
says what was wrong.  Read here from a table:

* ``md5_number(txt)`` (a UHUGEINT) came back negative for half of all texts,
  and a HUGEINT of 39 digits rounded to 38.  Such a result is refused, with
  an error that names the column and says what to write.
* ``days * INTERVAL 1 DAY`` for more than 106,751,991 days came back as a
  negative length of time.  It is refused.
* A ``DECIMAL(38, 0)`` column with one value past 2**63 was answered when the
  value lay in the first batch of the result and was an error when it lay in
  a later one: the same rows, in another order.  Both are answered.
"""
from __future__ import annotations

import datetime as dt
import uuid
from decimal import Decimal

import polars as pl
import pytest

from supertable.data_reader import DataReader, engine
from supertable.data_writer import DataWriter
from supertable.super_table import SuperTable
from tests.characterization.raw_files_oracle import ORG

ROLE = "superadmin"
ROWS = 150_000                           # more than two batches of a result
PAST = 2 ** 63                           # one past the greatest BIGINT
MOST = 10 ** 38 - 1


@pytest.fixture
def sup():
    name = f"shown_{uuid.uuid4().hex[:10]}"
    SuperTable(name, ORG)
    writer = DataWriter(super_name=name, organization=ORG)
    writer.write(role_name=ROLE, simple_name="n", overwrite_columns=[],
                 data=pl.DataFrame({"id": [1, 2], "txt": ["a", "b"], "days": [106_751_992, 106_751_991]}))
    writer.write(role_name=ROLE, simple_name="big", overwrite_columns=[], data=pl.DataFrame({
        "k": pl.Series(range(ROWS), dtype=pl.Int64),
        "d": pl.Series([Decimal(i) for i in range(ROWS - 1)] + [Decimal(PAST)], dtype=pl.Decimal(38, 0)),
    }))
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
    return str(message)


BOTH = [{}, {"fullscan": True}]


@pytest.mark.parametrize("options", BOTH)
@pytest.mark.parametrize("sql", [
    "SELECT txt, md5_number(txt) AS wide FROM n ORDER BY txt",           # 'b' came back negative, 'a' rounded
    f"SELECT {2 ** 128 - 1}::UHUGEINT AS wide FROM n WHERE id = 1",     # came back as -1
    f"SELECT {MOST + 2}::HUGEINT AS wide FROM n WHERE id = 1",          # came back as MOST + 1
    f"SELECT SUM({6 * 10 ** 37}::HUGEINT) + 1 AS wide FROM n",
    f"SELECT -{2 ** 127 - 1}::HUGEINT - 1 AS wide FROM n WHERE id = 1",
])
def test_a_whole_number_of_more_than_38_digits_is_refused(sup, sql, options):
    message = refusal(sup, sql, **options)

    assert "column 'wide' of the result" in message and "more than 38 digits" in message
    assert "CAST(... AS VARCHAR)" in message


@pytest.mark.parametrize("options", BOTH)
def test_what_a_result_can_hold_is_returned_exactly(sup, options):
    assert read(sup, "SELECT txt, md5_number(txt)::VARCHAR AS digits FROM n ORDER BY txt", **options).rows() == [
        ("a", "129134844867590561315626153795017621772"), ("b", "190532336368564675417118094528692087698")]
    assert read(sup, f"SELECT {MOST}::HUGEINT AS h, {MOST}::UHUGEINT AS u, 5::UHUGEINT AS five FROM n WHERE id = 1",
                **options).rows() == [(Decimal(MOST), Decimal(MOST), 5)]
    assert read(sup, "SELECT sum(id) AS s, count(*) AS c FROM n", **options).rows() == [(3, 2)]


@pytest.mark.parametrize("options", BOTH)
def test_an_interval_too_long_is_refused_and_the_longest_is_exact(sup, options):
    message = refusal(sup, "SELECT days * INTERVAL 1 DAY AS span, days FROM n WHERE id = 1", **options)
    assert "column 'span' of the result is an INTERVAL longer" in message      # was minus 106,751,991 days

    assert read(sup, "SELECT days * INTERVAL 1 DAY AS span FROM n WHERE id = 2", **options).rows() == [
        (dt.timedelta(days=106_751_991),)]
    assert "'span'" in refusal(sup, "SELECT days * INTERVAL 1 DAY AS span FROM n ORDER BY id", **options)


@pytest.mark.parametrize("order", ["ASC", "DESC"])
def test_a_number_past_bigint_is_answered_wherever_in_the_result_it_lies(sup, order):
    """``DESC`` has it in the first batch and was answered; ``ASC`` in the
    last, and was "a streamed value does not fit the column type this result
    already declared"."""
    frame = read(sup, f"SELECT k, d FROM big ORDER BY k {order}")

    assert frame.height == ROWS and frame.schema["d"] == pl.Decimal(38, 0)
    assert frame.filter(pl.col("k") == ROWS - 1)["d"].to_list() == [Decimal(PAST)]
    assert frame.filter(pl.col("k") == 3)["d"].to_list() == [Decimal(3)]
    assert frame["d"].sum() == Decimal(sum(range(ROWS - 1)) + PAST)


def test_a_result_that_fits_bigint_is_whole_numbers_as_before(sup):
    frame = read(sup, f"SELECT d FROM big WHERE k < {ROWS - 1}")

    assert frame.height == ROWS - 1 and frame.schema["d"] == pl.Int64
    assert frame["d"].sum() == sum(range(ROWS - 1))
