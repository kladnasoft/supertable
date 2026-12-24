"""
A column that is not of one type in every file is compared as it is read.

``supertable/engine/tests/test_a_column_of_several_types_is_compared_as_it_is_read.py``
says what was wrong (DuckDB turns the constant of a comparison into each
file's own type: ``n = -15.5`` returned the row of -16 from a file where ``n``
is a whole number) and holds the statement the reader writes against DuckDB.

Here the real writer makes such tables and the real reader reads them:

  * every comparison returns the rows that the same rows return as one table
    (``raw_files_oracle``: the files of the snapshot in a TABLE, less the
    rows of the deletion vector), pruned and with ``fullscan``, for each pair
    of types, with the reflection a view, a table, read by URL and not kept;
  * the reported rows, written out;
  * the row filter of a role and of a share hides the rows it is to hide;
  * joins, a struct's field, a deletion vector, the first rows by the column;
  * a table without statistics is read right as well;
  * a table whose files agree is read as it was, and so is every column of a
    table that the files agree on.
"""
from __future__ import annotations

import dataclasses
import datetime as dt
import decimal
import os
import uuid

import polars as pl
import pytest

from supertable import system_query
from supertable.config.settings import settings as real_settings
from supertable.data_reader import DataReader, engine
from supertable.data_writer import DataWriter
from supertable.engine import duckdb as engine_duckdb
from supertable.engine import engine_common
from supertable.rbac.role_manager import RoleManager
from supertable.redis_catalog import RedisCatalog
from supertable.storage.local_storage import LocalStorage
from supertable.super_table import SuperTable
from tests.characterization.raw_files_oracle import ORG, oracle, rows_of

# The tables here hold files of several types, which a writer that compares
# types no longer makes.
pytestmark = pytest.mark.usefixtures("every_frame_is_taken_as_it_is")

ADMIN = "superadmin"
D = decimal.Decimal
T = dt.datetime


@pytest.fixture(autouse=True)
def _fresh_engine():
    engine_duckdb.reset_shared_duckdb_state()
    system_query._admit_row_predicate.cache_clear()
    yield
    engine_duckdb.reset_shared_duckdb_state()
    system_query._admit_row_predicate.cache_clear()


def _settings(monkeypatch, **changed):
    replaced = dataclasses.replace(real_settings, **changed)
    monkeypatch.setattr(engine_common, "settings", replaced)
    monkeypatch.setattr(engine_duckdb, "settings", replaced)


def _files_by_url(monkeypatch):
    home = os.environ["SUPERTABLE_HOME"]
    monkeypatch.setattr(
        LocalStorage, "to_duckdb_path",
        lambda self, key: key if "://" in key else "file://" + (
            key if os.path.isabs(key) else os.path.join(home, key)),
        raising=False)


VARIANTS = {
    "local files, views kept": lambda mp: None,
    "files by URL": lambda mp: (_settings(mp, SUPERTABLE_DUCKDB_FILE_ACCESS_LOCK=False),
                                _files_by_url(mp)),
    "the reflection a table": lambda mp: _settings(mp, SUPERTABLE_DUCKDB_MATERIALIZE="table"),
    "no view kept": lambda mp: _settings(mp, SUPERTABLE_DUCKDB_VIEW_CACHE_MAX=0),
}


def lake(*frames, table="t", key=None) -> str:
    """A lake whose table has one file for each of *frames*."""
    sup = f"kinds_{uuid.uuid4().hex[:10]}"
    SuperTable(sup, ORG)
    writer = DataWriter(super_name=sup, organization=ORG)
    for frame in frames:
        writer.write(role_name=ADMIN, simple_name=table, overwrite_columns=[key] if key else [], data=frame)
    return sup


def read(sup, sql, role=ADMIN, **options):
    frame, status, message = DataReader(super_name=sup, organization=ORG, query=sql).execute(
        role_name=role, engine=engine.DUCKDB, **options)
    assert str(status).endswith("OK"), f"{message} :: {sql}"
    return frame


def ids(sup, where, role=ADMIN, **options):
    return sorted(read(sup, f"SELECT id FROM t WHERE {where}", role, **options).get_column("id").to_list())


def frame(ids_, values, dtype):
    return pl.DataFrame({"id": pl.Series("id", ids_, pl.Int64), "n": pl.Series("n", values, dtype)})


def whole_and_fraction():
    """``n`` is BIGINT in the first file and DOUBLE in the second."""
    return lake(frame([1, 2, 3], [-16, 0, 7], pl.Int64), frame([4, 5], [-15.5, 0.25], pl.Float64))


#: name -> (the two frames, constants to compare the column with)
PAIRS = {
    "a whole number and a fraction": (
        frame([1, 2, 3, 4], [-16, 0, 7, None], pl.Int64), frame([101, 102, 103], [-15.5, 0.25, None], pl.Float64),
        ["-15.5", "0.5", "0.25", "6.5", "7", "0", "0.4"]),
    "a fraction and a whole number": (
        frame([1, 2], [-15.5, 0.25], pl.Float64), frame([101, 102, 103], [-16, 0, 7], pl.Int64),
        ["-15.5", "0.5", "7"]),
    "a float and a double": (
        frame([1, 2], [0.1, 1.5], pl.Float32), frame([101, 102], [0.1, 2.5], pl.Float64),
        ["0.1", "0.10000000149011612", "1.5"]),
    "a date and a timestamp": (
        frame([1, 2], [dt.date(2024, 1, 1), dt.date(2024, 1, 2)], pl.Date),
        frame([101, 102], [T(2024, 1, 1, 12), T(2024, 1, 3)], pl.Datetime("us")),
        ["TIMESTAMP '2024-01-01 12:00:00'", "TIMESTAMP '2024-01-01 00:00:00'", "TIMESTAMP '2024-01-02 00:00:01'"]),
    "two scales of a decimal": (
        frame([1, 2], [D("1.23"), D("2.00")], pl.Decimal(10, 2)),
        frame([101, 102], [D("1.2345"), D("1.2300")], pl.Decimal(10, 4)),
        ["1.234", "1.23", "1.2345", "1.235"]),
    "a decimal and a fraction": (
        frame([1, 2], [D("1.23"), D("2.00")], pl.Decimal(10, 2)), frame([101, 102], [1.234, 0.1], pl.Float64),
        ["1.234", "1.23", "1.2349", "0.1"]),
    "a decimal and a whole number": (
        frame([1, 2], [D("1.50"), D("2.00")], pl.Decimal(10, 2)), frame([101, 102], [2, 1], pl.Int64),
        ["1.5", "2", "1.4"]),
}

COMPARISONS = [
    "n = {c}", "n <> {c}", "n < {c}", "n <= {c}", "n > {c}", "n >= {c}",
    "n IN ({c})", "n NOT IN ({c})", "n BETWEEN {c} AND {c}", "NOT (n = {c})",
    "n = {c} OR id = 101", "id < 102 AND n >= {c}",
]


# ---------------------------------------------------------------------------
# Every comparison, for each pair of types
# ---------------------------------------------------------------------------

@pytest.mark.parametrize("variant", list(VARIANTS))
@pytest.mark.parametrize("name", list(PAIRS))
def test_a_comparison_returns_the_rows_it_holds_for(monkeypatch, name, variant):
    first, second, constants = PAIRS[name]
    sup = lake(first, second)
    VARIANTS[variant](monkeypatch)
    held = oracle(sup, ["t"])
    assert rows_of(read(sup, "SELECT * FROM t")) == rows_of(held.execute("SELECT * FROM t"))
    wrong = []
    for constant in constants:
        for comparison in COMPARISONS:
            sql = f"SELECT id FROM t WHERE {comparison.format(c=constant)}"
            meant = rows_of(held.execute(sql))
            for how in ({}, {"fullscan": True}):
                got = rows_of(read(sup, sql, **how))
                if got != meant:
                    wrong.append((sql, how, meant, got))
    assert wrong == []


# ---------------------------------------------------------------------------
# The reported rows
# ---------------------------------------------------------------------------

@pytest.mark.parametrize("how", [{}, {"fullscan": True}], ids=["pruned", "fullscan"])
def test_the_reported_rows(how):
    sup = whole_and_fraction()
    assert ids(sup, "n = -15.5", **how) == [4]                      # was [1, 4]
    assert ids(sup, "n < 0.5", **how) == [1, 2, 4, 5]               # was [1, 4, 5]
    assert ids(sup, "n <> 0.25", **how) == [1, 2, 3, 4]             # was [1, 3, 4]
    assert ids(sup, "n BETWEEN -15.9 AND -15.1", **how) == [4]      # was [1, 4]
    assert read(sup, "SELECT count(*) AS c FROM t WHERE n = 0.4", **how).row(0) == (0,)    # was 1
    assert read(sup, "SELECT * FROM t WHERE n = -15.5", **how).rows() == [(4, -15.5)]
    assert read(sup, "SELECT id, n FROM t ORDER BY id", **how).rows() == [
        (1, -16.0), (2, 0.0), (3, 7.0), (4, -15.5), (5, 0.25)]


def test_in_a_join_a_subquery_and_the_first_rows_by_the_column():
    sup = whole_and_fraction()
    assert read(sup, "SELECT a.id FROM t a JOIN t b ON a.id = b.id WHERE b.n = -15.5").rows() == [(4,)]
    assert sorted(read(sup, "SELECT a.id FROM t a JOIN t b ON a.n = b.n WHERE a.n < 0.5").rows()) == [
        (1,), (2,), (4,), (5,)]
    assert read(sup, "SELECT id FROM t WHERE n IN (SELECT n FROM t WHERE n = -15.5)").rows() == [(4,)]
    assert read(sup, "SELECT id FROM t WHERE n > -15.9 ORDER BY n LIMIT 2").rows() == [(4,), (2,)]
    assert read(sup, "SELECT id FROM t ORDER BY n DESC LIMIT 2").rows() == [(3,), (5,)]
    assert read(sup, "SELECT count(*) AS c, min(n) AS low FROM t WHERE n > -16").row(0) == (4, -15.5)
    assert sorted(read(sup, "SELECT id FROM t WHERE id > 1 AND n < 0.5").rows()) == [(2,), (4,), (5,)]


def test_a_whole_number_past_2_53_is_compared_as_the_double_it_is_read_as():
    """What a read shows of the row is what a condition on the column means."""
    sup = lake(frame([1, 2], [7, 2 ** 53 + 1], pl.Int64), frame([3, 4], [1.5, 2 ** 53 + 2.0], pl.Float64))
    assert read(sup, "SELECT id, n FROM t WHERE id = 2").rows() == [(2, 9007199254740992.0)]
    for how in ({}, {"fullscan": True}):
        assert ids(sup, "n = 9007199254740992", **how) == [2]          # was []
        assert ids(sup, "n = 9007199254740993", **how) == [2]          # was []
        assert ids(sup, "n > 9007199254740992", **how) == [4]          # was [2, 4]


def test_under_a_deletion_vector():
    sup = lake(frame([1, 2, 3], [-16, 0, 7], pl.Int64), frame([4, 5], [-15.5, 0.25], pl.Float64), key="id")
    DataWriter(super_name=sup, organization=ORG).write(
        role_name=ADMIN, simple_name="t", overwrite_columns=["id"], delete_only=True,
        data=pl.DataFrame({"id": [2]}))
    for how in ({}, {"fullscan": True}):
        assert ids(sup, "n = -15.5", **how) == [4]
        assert ids(sup, "n < 0.5", **how) == [1, 4, 5]
        assert ids(sup, "n <> 0.25", **how) == [1, 3, 4]


def test_a_field_of_a_struct():
    sup = lake(
        pl.DataFrame({"id": [1, 2, 3], "s": [{"a": -16}, {"a": 0}, {"a": 7}]},
                     schema={"id": pl.Int64, "s": pl.Struct({"a": pl.Int64})}),
        pl.DataFrame({"id": [4, 5], "s": [{"a": -15.5}, {"a": 0.25}]},
                     schema={"id": pl.Int64, "s": pl.Struct({"a": pl.Float64})}))
    held = oracle(sup, ["t"])
    for where in ("s.a = -15.5", "s.a < 0.5", "s.a <> 0.25", "s.a BETWEEN -15.9 AND 6.5"):
        sql = f"SELECT id FROM t WHERE {where}"
        assert rows_of(read(sup, sql)) == rows_of(held.execute(sql)), where
    assert ids(sup, "s.a = -15.5") == [4]
    assert ids(sup, "s.a < 0.5") == [1, 2, 4, 5]


# ---------------------------------------------------------------------------
# The row filter of a role and of a share
# ---------------------------------------------------------------------------

def _role(sup, name, column_filter):
    RoleManager(super_name=sup, organization=ORG, actor_role_name=ADMIN).create_role(
        {"role_name": name, "role": "reader",
         "tables": {"t": {"columns": ["*"], "filters": {"n": column_filter}}}})


@pytest.mark.parametrize("variant", list(VARIANTS))
def test_a_roles_filter_hides_the_rows_it_is_to_hide(monkeypatch, variant):
    sup = whole_and_fraction()
    _role(sup, "from_minus_15_5", {"operation": ">=", "type": "value", "value": "-15.5"})
    _role(sup, "not_a_quarter", {"operation": "<>", "type": "value", "value": "0.25"})
    _role(sup, "below_a_half", {"operation": "<", "type": "value", "value": "0.5"})
    VARIANTS[variant](monkeypatch)
    for how in ({}, {"fullscan": True}):
        # -16 is below -15.5 and was shown: the filter asked the file of whole numbers for n >= -16
        assert ids(sup, "id > 0", role="from_minus_15_5", **how) == [2, 3, 4, 5]
        assert ids(sup, "id > 0", role="not_a_quarter", **how) == [1, 2, 3, 4]       # 2 was hidden
        assert ids(sup, "id > 0", role="below_a_half", **how) == [1, 2, 4, 5]        # 2 was hidden
        assert ids(sup, "n < 0", role="from_minus_15_5", **how) == [4]
        assert read(sup, "SELECT count(*) AS c FROM t", role="from_minus_15_5", **how).row(0) == (4,)


@pytest.mark.parametrize("row_filter, shown", [
    ("n >= -15.5", [2, 3, 4, 5]),          # was [1, 2, 3, 4, 5]
    ("n <> 0.25", [1, 2, 3, 4]),           # was [1, 3, 4]
    ("n < 0.5", [1, 2, 4, 5]),             # was [1, 4, 5]
])
def test_a_shares_filter_hides_the_rows_it_is_to_hide(row_filter, shown):
    sup = whole_and_fraction()
    leaf = RedisCatalog().get_leaf(ORG, sup, "t")
    payload = dict(leaf["payload"])
    payload["_row_filter"] = row_filter
    RedisCatalog().set_leaf_payload_cas(ORG, sup, "t", payload, leaf["path"])
    assert ids(sup, "id > 0") == shown
    assert ids(sup, "id > 0", fullscan=True) == shown


# ---------------------------------------------------------------------------
# What the reader is told, and what it is not
# ---------------------------------------------------------------------------

@pytest.fixture
def told(monkeypatch):
    """What each reflection of a read was told to show through an expression."""
    seen = []
    real = engine_common.files_read

    def files_read(files, several=None):
        seen.append(tuple(several or ()))
        return real(files, several)

    monkeypatch.setattr(engine_common, "files_read", files_read)
    return seen


def test_a_table_whose_files_agree_is_read_as_it_was(told):
    sup = lake(frame([1, 2, 3], [-16.0, 0.0, 7.0], pl.Float64), frame([4, 5], [-15.5, 0.25], pl.Float64))
    assert ids(sup, "n = -15.5") == [4]
    assert ids(sup, "n < 0.5", fullscan=True) == [1, 2, 4, 5]
    assert read(sup, "SELECT * FROM t").height == 5
    # The audited baseline's include_floats=True path tracks this Float64
    # column even though both files agree on its physical and logical type.
    assert told and set(told) == {("n",)}


def test_only_the_column_the_files_differ_in_is_shown_through_an_expression(told):
    sup = lake(
        pl.DataFrame({"id": [1, 2, 3], "n": [-16, 0, 7], "same": ["a", "b", "c"]}),
        pl.DataFrame({"id": [4, 5], "n": [-15.5, 0.25], "same": ["d", "e"]}))
    assert ids(sup, "n = -15.5") == [4]
    assert ids(sup, "same = 'B'") == [2]
    assert read(sup, "SELECT * FROM t").height == 5
    assert told and set(told) == {("n",)}


def test_a_table_of_one_file_is_read_as_it_was(told):
    sup = lake(frame([1, 2, 3], [-16, 0, 7], pl.Int64))
    assert ids(sup, "n < 0.5") == [1, 2]
    assert told and set(told) == {()}


def test_a_table_without_statistics_is_read_right_too(told):
    """What its files hold is then not known: every column is shown through
    an expression."""
    sup = whole_and_fraction()
    leaf = RedisCatalog().get_leaf(ORG, sup, "t")
    payload = dict(leaf["payload"])
    assert payload.pop("stats_file")
    RedisCatalog().set_leaf_payload_cas(ORG, sup, "t", payload, leaf["path"])
    for how in ({}, {"fullscan": True}):
        assert ids(sup, "n = -15.5", **how) == [4]
        assert ids(sup, "n < 0.5", **how) == [1, 2, 4, 5]
        assert ids(sup, "n <> 0.25", **how) == [1, 2, 3, 4]
    assert read(sup, "SELECT * FROM t ORDER BY id").rows() == [
        (1, -16.0), (2, 0.0), (3, 7.0), (4, -15.5), (5, 0.25)]
    assert told and set(told) == {(engine_common.EVERY_COLUMN,)}
