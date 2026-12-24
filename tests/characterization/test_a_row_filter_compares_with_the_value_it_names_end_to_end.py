"""
A role's row filter compares with the value it names.

The value was written into the filter as text and turned into the column's
type.  A type that cannot hold it rounded it: ``price <= 99.5`` on whole
numbers read ``price <= 100`` and showed the role the rows of 100.  A date
lost its time in the same way, and a number held against a column of text was
compared letter by letter.

Every answer is held against the comparison made in Python on the rows that
were written.
"""
from __future__ import annotations

import datetime as dt
import operator
import struct
import uuid
from decimal import Decimal

import pyarrow as pa
import pytest

from supertable.data_reader import DataReader, engine
from supertable.data_writer import DataWriter
from supertable.rbac.role_manager import RoleManager
from supertable.super_table import SuperTable
from tests.characterization.raw_files_oracle import ORG

ADMIN = "superadmin"
OPS = {"=": operator.eq, "!=": operator.ne, "<": operator.lt, "<=": operator.le, ">": operator.gt, ">=": operator.ge}

WHOLE = [0, 1, 2, 99, 100, 9007199254740993]
MONEY = [Decimal(x) for x in ("0.00", "1.00", "1.01", "99.49", "99.50", "100.00")]
REAL = [0.1, 1.005, 99.5, 99.50000000000001, 100.0, -0.5]
SINGLE = [struct.unpack("f", struct.pack("f", x))[0] for x in (0.1, 1.005, 99.5, 99.75, 100.0, -0.5)]
DAYS = [dt.date(2024, 1, day) for day in (1, 2, 3, 4, 5, 6)]
STAMPS = [dt.datetime(2024, 1, 2, 12, 0, 0, us) for us in (0, 1, 123456, 123457, 999999)] + [dt.datetime(2024, 1, 3)]
TEXT = ["5", "50", "500", "1000", "abc", "-7.25"]


@pytest.fixture
def rows_shown():
    """``rows_shown(column, operation, value)``: the ids a role with that one
    condition reads."""
    sup = f"value_{uuid.uuid4().hex[:10]}"
    SuperTable(sup, ORG)
    DataWriter(super_name=sup, organization=ORG).write(
        role_name=ADMIN, simple_name="t", overwrite_columns=["id"], data=pa.table({
            "id": list(range(6)), "whole": WHOLE, "money": pa.array(MONEY, pa.decimal128(9, 2)),
            "real": REAL, "single": pa.array(SINGLE, pa.float32()), "day": DAYS,
            "stamp": pa.array(STAMPS, pa.timestamp("us")), "code": TEXT}))
    roles = RoleManager(super_name=sup, organization=ORG, actor_role_name=ADMIN)

    def read(column, operation, value):
        name = f"r{uuid.uuid4().hex[:10]}"
        roles.create_role({"role": "reader", "role_name": name, "tables": {"t": {"columns": ["*"], "filters": {
            column: {"operation": operation, "type": "value", "value": value}}}}})
        frame, status, message = DataReader(sup, ORG, "SELECT id FROM t ORDER BY id").execute(
            role_name=name, engine=engine.DUCKDB)
        assert str(status).endswith("OK"), message
        return frame["id"].to_list()

    return read


def meant(rows, operation, value):
    return [at for at, row in enumerate(rows) if row is not None and OPS[operation](row, value)]


@pytest.mark.parametrize("value", [99.5, "99.5", "1.005", " 99.4999 ", "-0.5", "9007199254740992.5", 100, "1e2"])
def test_a_number_is_not_rounded_to_the_columns_type(rows_shown, value):
    number = Decimal(str(value).strip())
    for operation in OPS:
        assert rows_shown("whole", operation, value) == meant(WHOLE, operation, number), operation
        if number < 10 ** 7:
            assert rows_shown("money", operation, value) == meant(MONEY, operation, number), operation


@pytest.mark.parametrize("value", [99.5, "0.1", "1.005", "-0.5"])
def test_a_floating_point_column_is_compared_with_the_value_it_would_store(rows_shown, value):
    single = struct.unpack("f", struct.pack("f", float(value)))[0]
    for operation in OPS:
        assert rows_shown("real", operation, value) == meant(REAL, operation, float(value)), operation
        assert rows_shown("single", operation, value) == meant(SINGLE, operation, single), operation


@pytest.mark.parametrize("value", [500, 7.5, -7.25])
def test_a_number_orders_a_column_of_text_as_numbers(rows_shown, value):
    """Text that is no number is on neither side."""
    numbers = [None if text == "abc" else Decimal(text) for text in TEXT]
    for operation in ("<", "<=", ">", ">="):
        assert rows_shown("code", operation, value) == meant(numbers, operation, Decimal(str(value))), operation


@pytest.mark.parametrize("value, moment", [
    ("2024-01-03 12:00:00", (dt.datetime(2024, 1, 3, 12), 0)),
    ("2024-01-03T00:00:00", (dt.datetime(2024, 1, 3), 0)),
    ("2024-01-02 12:00:00.123456", (dt.datetime(2024, 1, 2, 12, 0, 0, 123456), 0)),
    ("2024-01-02 12:00:00.1234565", (dt.datetime(2024, 1, 2, 12, 0, 0, 123456), 1)),
])
def test_a_time_is_not_cut_off(rows_shown, value, moment):
    days = [(dt.datetime.combine(day, dt.time()), 0) for day in DAYS]
    stamps = [(stamp, 0) for stamp in STAMPS]
    for operation in OPS:
        assert rows_shown("day", operation, value) == meant(days, operation, moment), operation
        assert rows_shown("stamp", operation, value) == meant(stamps, operation, moment), operation
