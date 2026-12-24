"""
A keyed write whose key column is of a type that is not compared with the
table's is refused by the writer, in words that name it (writes-4).

A delete of ``id = 1`` (a whole number) from a table that holds ``id`` as text
ended in polars' "datatypes of join keys don't match": it named neither the
table nor what to do, and was no ``ValueError``, as the refusal of the same
column in an upsert the other way round was.  What the two types are is found
where the join refuses them, so a write that goes through asks nothing more.

The pairs that are compared exactly stay so: whole numbers of two widths, a
column of nothing but NULLs, text and categories, two units of a timestamp,
two precisions of a DECIMAL.
"""

from __future__ import annotations

import dataclasses
import datetime as dt
import uuid
from decimal import Decimal

import polars as pl
import pytest

from supertable import processing
from supertable.config import settings as settings_module
from supertable.data_reader import DataReader, Status, engine
from supertable.data_writer import DataWriter
from supertable.errors import commit_outcome
from supertable.redis_catalog import RedisCatalog
from supertable.super_table import SuperTable

ORG = "kladna-soft"
ROLE = "superadmin"
UTC = dt.timezone.utc
DAY = dt.datetime(2024, 1, 5)

KEYS = {
    "text": pl.Series(["001"]),
    "category": pl.Series(["001"], dtype=pl.Categorical),
    "whole": pl.Series([1]),
    "fraction": pl.Series([1.5]),
    "decimal": pl.Series([Decimal("1.25")], dtype=pl.Decimal(10, 2)),
    "finer decimal": pl.Series([Decimal("1.2345")], dtype=pl.Decimal(38, 4)),
    "truth": pl.Series([True]),
    "date": pl.Series([DAY.date()]),
    "moment": pl.Series([DAY.replace(hour=5)]),
    "zoned moment": pl.Series([DAY.replace(tzinfo=UTC)]),
    "time": pl.Series([dt.time(8, 30)]),
    "bytes": pl.Series([b"001"]),
    "list": pl.Series([[1]]),
    "struct": pl.Series([{"a": 1}]),
}
#: The words of the message for a type.
SAID = {"text": "text (String)", "category": "text (String)", "whole": "Int64", "fraction": "Float64",
        "decimal": "Decimal(precision=10, scale=2)", "finer decimal": "Decimal(precision=38, scale=4)",
        "truth": "Boolean", "date": "Date", "moment": "timestamp without a time zone (us)",
        "zoned moment": "timestamp with a time zone (us)", "time": "Time", "bytes": "Binary",
        "list": "List(Int64)", "struct": "Struct({'a': Int64})"}
COMPARED = [{"text", "category"}, {"date", "moment"}]
PAIRS = [(held, own) for held in KEYS for own in KEYS if held != own and {held, own} not in COMPARED]
#: Numbers the type check makes the table's type first, where they fit it.
FITTED = {("fraction", "whole"), ("fraction", "decimal"), ("fraction", "finer decimal"),
          ("decimal", "whole"), ("decimal", "fraction"), ("finer decimal", "whole"),
          ("finer decimal", "fraction"), ("finer decimal", "decimal")}

WRITES = {
    "a delete": dict(delete_only=True),
    "an upsert": {},
    "an upsert with newer_than": dict(newer_than="at"),
    "a delete with newer_than": dict(delete_only=True, newer_than="at"),
}


@pytest.fixture
def lake():
    name = f"keys_{uuid.uuid4().hex[:8]}"
    SuperTable(name, ORG)
    return name, DataWriter(super_name=name, organization=ORG)


@pytest.fixture(params=[(True, False), (False, True)], ids=["types checked", "types not checked, write probe"])
def type_check(request, monkeypatch):
    """Whether the writer compares the types first.  Where it does not, the
    keys are also asked of the scan before the files are read."""
    checked, probe = request.param
    monkeypatch.setattr(processing, "settings", dataclasses.replace(
        processing.settings, SUPERTABLE_DUCKDB_WRITE_PROBE=probe))
    before = settings_module.settings.SUPERTABLE_WRITE_TYPE_CHECK_ENABLED
    object.__setattr__(settings_module.settings, "SUPERTABLE_WRITE_TYPE_CHECK_ENABLED", checked)
    yield checked
    object.__setattr__(settings_module.settings, "SUPERTABLE_WRITE_TYPE_CHECK_ENABLED", before)


def _write(lake, frame, keys=(), table="t", **options):
    return lake[1].write(role_name=ROLE, simple_name=table, data=frame, overwrite_columns=list(keys), **options)


def _rows(lake, query):
    frame, status, message = DataReader(super_name=lake[0], organization=ORG, query=query).execute(
        role_name=ROLE, engine=engine.DUCKDB)
    assert status == Status.OK, message
    return frame.rows()


def _stands(lake, table="t"):
    """The snapshot of the table, and every file its folder holds."""
    folder = f"{ORG}/{lake[0]}/tables/{table}"
    return (RedisCatalog().get_leaf(ORG, lake[0], table)["path"],
            SuperTable(lake[0], ORG).storage.get_directory_structure(folder))


def _refused(lake, frame, keys, table="t", **options):
    before = _stands(lake, table)
    with pytest.raises(ValueError) as refusal:
        _write(lake, frame, keys, table, **options)
    assert type(refusal.value) is ValueError
    assert commit_outcome(refusal.value) is None                            # it came to no commit
    assert _stands(lake, table) == before
    return str(refusal.value)


def _frame(key, delete):
    rows = pl.DataFrame({"id": key, "at": pl.Series([20]), "v": ["new"]})
    return rows.drop("v") if delete else rows


@pytest.mark.parametrize("held", KEYS)
def test_every_pair_is_refused_by_name(lake, type_check, held):
    _write(lake, pl.DataFrame({"id": KEYS[held], "at": pl.Series([10]), "v": ["old"]}))
    for own in [own for one, own in PAIRS if one == held and not (type_check and (one, own) in FITTED)]:
        for write, options in WRITES.items():
            told = _refused(lake, _frame(KEYS[own], "delete" in write), ["id"], **options)
            assert "'id'" in told and "'t'" in told and "Nothing was written" in told, (own, write)
            assert "Convert the column to the table's type" in told, (own, write)
            if "delete" in write or not type_check:
                assert f"The frame holds it as {SAID[own]}, the table's files as {SAID[held]}," in told, (own, write)
    assert _rows(lake, "SELECT v FROM t") == [("old",)]


@pytest.mark.parametrize("held, own", [
    (pl.Series([1, 2], dtype=pl.Int32), pl.Series([1])),
    (pl.Series([1, 2]), pl.Series([1], dtype=pl.UInt64)),
    (pl.Series([1, None]), pl.Series([None])),
    (pl.Series(["1", "2"]), pl.Series(["1"], dtype=pl.Categorical)),
    (pl.Series([1.0, 2.5]), pl.Series([1.0], dtype=pl.Float32)),
    (pl.Series([DAY.date(), None]), pl.Series([DAY])),
    (pl.Series([DAY, None]), pl.Series([DAY], dtype=pl.Datetime("ns"))),
    (pl.Series([Decimal("1.25"), None], dtype=pl.Decimal(10, 2)), pl.Series([Decimal("1.25")], dtype=pl.Decimal(38, 2))),
], ids=["widths", "signs", "no type", "categories", "fractions", "a date", "units", "precisions"])
@pytest.mark.parametrize("write", WRITES)
def test_a_pair_that_is_compared_exactly_is_still_taken(lake, type_check, held, own, write):
    _write(lake, pl.DataFrame({"id": held, "at": pl.Series([10, 10]), "v": ["first", "second"]}))
    _write(lake, _frame(own, "delete" in write), ["id"], **WRITES[write])
    left = "first" if own.null_count() else "second"
    assert sorted(_rows(lake, "SELECT v FROM t")) == sorted(
        [(left,)] if "delete" in write else [(left,), ("new",)])


def test_the_column_that_is_refused_is_the_one_named(lake, type_check):
    """Among several keys, in a struct, and under a name polars takes for a
    pattern, which the matching goes on under another name (the type check
    does not take a column of such a name, whatever it holds)."""
    b = "b" if type_check else "^b$"
    _write(lake, pl.DataFrame({"a": [1], b: ["x"], "s": [{"n": 1}], "at": [1]}))
    assert f"Column {b!r}" in _refused(lake, pl.DataFrame({"a": [1], b: [7]}), ["a", b], delete_only=True)
    assert f"Column {b!r}" in _refused(lake, pl.DataFrame({"a": [1], b: [7], "at": [9]}), ["a", b],
                                       delete_only=True, newer_than="at")
    told = _refused(lake, pl.DataFrame({"a": [1], "s": [{"n": "1"}]}), ["a", "s"], delete_only=True)
    assert "Column 's'" in told and "Struct({'n': String})" in told and "Struct({'n': Int64})" in told


def test_a_key_that_older_files_hold_as_two_types_is_refused_and_takes_nothing_out(lake, type_check):
    object.__setattr__(settings_module.settings, "SUPERTABLE_WRITE_TYPE_CHECK_ENABLED", False)     # put back by type_check
    for values in ([1, 2], ["1", "x"], [3, 4]):
        _write(lake, pl.DataFrame({"id": values, "v": [str(values)] * 2}))
    object.__setattr__(settings_module.settings, "SUPERTABLE_WRITE_TYPE_CHECK_ENABLED", type_check)
    assert "the table's files as text (String)" in _refused(lake, pl.DataFrame({"id": [1]}), ["id"], delete_only=True)
    assert "the table's files as Int64" in _refused(lake, pl.DataFrame({"id": ["1"]}), ["id"], delete_only=True)
    assert _rows(lake, "SELECT count(*) FROM t") == [(6,)]


def test_a_write_that_goes_through_asks_for_no_type(lake, monkeypatch):
    for number in range(3):
        _write(lake, pl.DataFrame({"id": [number, 10 + number], "v": ["old"] * 2}))

    def asked(*_args):
        raise AssertionError("only a refused join asks what its columns are")
    monkeypatch.setattr(processing, "_name_the_key_refused", asked)
    _write(lake, pl.DataFrame({"id": [0, 12], "v": ["new"] * 2}), ["id"])
    assert _rows(lake, "SELECT id FROM t WHERE v = 'new' ORDER BY id") == [(0,), (12,)]
