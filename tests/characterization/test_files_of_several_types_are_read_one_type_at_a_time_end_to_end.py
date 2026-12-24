"""
Files that hold a column as several types are read one type at a time.

Tables written before the writer compared types (``column_types``) hold such
files, and files are never changed in place.  DuckDB gives the column one type
and casts each file to it: a FLOAT made whole numbers and decimals FLOATs of
24 bits (D-21), a timestamp without a zone was local time of the reader's host
beside one with a zone, or lost its zone in nanoseconds (D-08), nanoseconds
did not reach the year 9999 (R-04), and a file of nothing but NULL text made
every row text (D-07).  The files of one type are now cast where they are
scanned (``engine/decimal_scan.py``).

A row filter is decided there too, on the value as it is stored
(``engine/row_filter_scan.py``).  Decided on the DOUBLE that a whole-number
column beside a float file is read as, it showed a role the rows of every
tenant whose id rounds to the same number (S-09).

The real writer and reader run over the hermetic fake Redis on LOCAL storage.
"""

from __future__ import annotations

import datetime as dt
import io
import uuid
from decimal import Decimal
from zoneinfo import ZoneInfo

import polars as pl
import pytest

from supertable import processing
from supertable.config import settings as settings_module
from supertable.data_reader import DataReader, Status, engine
from supertable.data_writer import DataWriter
from supertable.rbac.role_manager import RoleManager
from supertable.simple_table import SimpleTable
from supertable.super_table import SuperTable
from tests.characterization.engine_zone import engine_in, the_engine_is_given_back  # noqa: F401

ORG = "kladna-soft"
ROLE = "superadmin"
TABLE = "facts"
NOON = dt.datetime(2024, 7, 1, 12)
ID = 1234567890123456769                                               # a DOUBLE holds only its even neighbours


@pytest.fixture
def lake():
    """A lake whose writer takes every frame as it is, as older releases did."""
    name = f"mixed_{uuid.uuid4().hex[:8]}"
    before = settings_module.settings.SUPERTABLE_WRITE_TYPE_CHECK_ENABLED
    object.__setattr__(settings_module.settings, "SUPERTABLE_WRITE_TYPE_CHECK_ENABLED", False)
    yield SuperTable(name, ORG), DataWriter(super_name=name, organization=ORG)
    object.__setattr__(settings_module.settings, "SUPERTABLE_WRITE_TYPE_CHECK_ENABLED", before)


def _files(lake, *columns, name="x"):
    """One file for each of *columns*; ``k`` numbers the rows of all."""
    start = 0
    for values in columns:
        frame = pl.DataFrame({"k": range(start, start + len(values))})
        if values.dtype != pl.Object:
            frame = frame.with_columns(values.alias(name))
        lake[1].write(role_name=ROLE, simple_name=TABLE, data=frame, overwrite_columns=[])
        start += len(values)


def _read(lake, query=f"SELECT k, x FROM {TABLE} ORDER BY k", role=ROLE):
    frame, status, message = DataReader(super_name=lake[0].super_name, organization=ORG, query=query).execute(
        role_name=role, engine=engine.DUCKDB)
    assert status == Status.OK, message
    return frame


# ---------------------------------------------------------------------------
# The values
# ---------------------------------------------------------------------------

@pytest.mark.parametrize("turned", [False, True])
@pytest.mark.parametrize("one, other, wanted", [
    (pl.Series([16777217, 123456789]), pl.Series([1.5, None], dtype=pl.Float32), pl.Float64),
    (pl.Series([16777217], dtype=pl.Int32), pl.Series([0.5], dtype=pl.Float32), pl.Float64),
    (pl.Series([[16777217]]), pl.Series([[1.5]], dtype=pl.List(pl.Float32)), pl.List(pl.Float64)),
    (pl.Series([{"a": 16777217}]), pl.Series([{"a": 1.5}], dtype=pl.Struct({"a": pl.Float32})),
     pl.Struct({"a": pl.Float64})),
    (pl.Series([300], dtype=pl.Int16), pl.Series([0.5], dtype=pl.Float32), pl.Float32),            # 24 bits do
    (pl.Series([dt.datetime(9999, 12, 31)], dtype=pl.Datetime("us")), pl.Series([NOON], dtype=pl.Datetime("ns")),
     pl.Datetime("us")),
    (pl.Series([2 ** 53 + 1]), pl.Series([None, None], dtype=pl.String), pl.Int64),
    (pl.Series([NOON.date()]), pl.Series([None], dtype=pl.Boolean), pl.Date),
    (pl.Series([[1]]), pl.Series([None], dtype=pl.Int64), pl.List(pl.Int64)),
    (pl.Series([5]), pl.Series([None], dtype=pl.Time), pl.Int64),
])
def test_every_value_is_read_as_its_file_holds_it(lake, one, other, wanted, turned):
    columns = (other, one) if turned else (one, other)
    _files(lake, *columns)
    got = _read(lake)
    assert got.schema["x"] == wanted
    assert got.get_column("x").to_list() == [*columns[0].to_list(), *columns[1].to_list()]


def test_decimals_beside_a_float_keep_their_digits(lake):
    _files(lake, pl.Series([Decimal("1234567.89")], dtype=pl.Decimal(12, 2)), pl.Series([0.5], dtype=pl.Float32))
    assert _read(lake).get_column("x").to_list() == [1234567.89, 0.5]
    assert _read(lake, f"SELECT k FROM {TABLE} WHERE x = 1234567.89").rows() == [(0,)]


@pytest.mark.parametrize("unit", ["ms", "us", "ns"])
@pytest.mark.parametrize("zone", ["America/New_York", "Asia/Tokyo", "UTC"])
def test_a_timestamp_without_a_zone_beside_one_with_a_zone_is_utc_on_every_host(
        lake, monkeypatch, the_engine_is_given_back, unit, zone):  # noqa: F811
    zoned = pl.Series([NOON]).dt.cast_time_unit(unit).dt.replace_time_zone("UTC")
    _files(lake, pl.Series([NOON]).dt.cast_time_unit(unit), zoned, pl.Series([NOON.date()]))
    engine_in(monkeypatch, zone)
    assert _read(lake).get_column("x").dt.convert_time_zone("UTC").to_list() == [
        moment.replace(tzinfo=dt.timezone.utc) for moment in (NOON, NOON, dt.datetime(2024, 7, 1))]
    # And no file is ruled out that holds a row of the range asked for.
    asked = "x BETWEEN TIMESTAMPTZ '2024-07-01 11:59:00+00' AND TIMESTAMPTZ '2024-07-01 12:01:00+00'"
    assert _read(lake, f"SELECT k FROM {TABLE} WHERE {asked} ORDER BY k").rows() == [(0,), (1,)]
    here = NOON.replace(tzinfo=dt.timezone.utc).astimezone(ZoneInfo(zone)).replace(tzinfo=None)
    asked = f"x BETWEEN TIMESTAMP '{here - dt.timedelta(minutes=1)}' AND TIMESTAMP '{here + dt.timedelta(minutes=1)}'"
    assert _read(lake, f"SELECT k FROM {TABLE} WHERE {asked} ORDER BY k").rows() == [(0,), (1,)]
    midnight = here - dt.timedelta(hours=12)
    assert _read(lake, f"SELECT k FROM {TABLE} WHERE x = '{midnight}'").rows() == [(2,)]


def _as_an_older_release_described_them(lake):
    """Statistics without the exact type, as 3.5.8 wrote them: they have one
    name for a timestamp with a zone and one without."""
    snapshot, path = SimpleTable(lake[0], TABLE).get_simple_table_snapshot()
    described = io.BytesIO()
    processing.load_stats(snapshot["stats_file"], allow_cache=False).drop("exact_type").write_parquet(described)
    lake[0].storage.write_bytes(snapshot["stats_file"], described.getvalue())
    processing._STATS_CACHE.clear()
    processing.forget_stats_derived()


@pytest.mark.parametrize("turned", [False, True])
@pytest.mark.parametrize("unit", ["us", "ns"])
@pytest.mark.parametrize("zone", ["America/New_York", "Asia/Tokyo"])
def test_a_table_of_an_older_release_holds_the_same_moments_on_every_host(
        lake, monkeypatch, the_engine_is_given_back, unit, zone, turned):  # noqa: F811
    plain = pl.Series([NOON]).dt.cast_time_unit(unit)
    columns = (plain, plain.dt.replace_time_zone("UTC"))
    _files(lake, *(reversed(columns) if turned else columns))
    _as_an_older_release_described_them(lake)
    engine_in(monkeypatch, zone)
    for query in (f"SELECT k, x FROM {TABLE} ORDER BY k", f"SELECT * FROM {TABLE} ORDER BY k"):
        assert _read(lake, query).get_column("x").dt.convert_time_zone("UTC").to_list() == [
            NOON.replace(tzinfo=dt.timezone.utc)] * 2
    before = "x < TIMESTAMPTZ '2024-07-01 12:01:00+00'"
    assert _read(lake, f"SELECT k FROM {TABLE} WHERE {before} ORDER BY k").rows() == [(0,), (1,)]
    role = _role(lake, {"x": {"operation": "<", "type": "value", "value": "2024-07-01 12:01:00+00:00"}})
    assert _read(lake, f"SELECT k FROM {TABLE} ORDER BY k", role).rows() == [(0,), (1,)]


@pytest.mark.parametrize("zone", ["UTC", "Asia/Tokyo"])
def test_the_footers_of_an_older_release_are_read_once_and_for_a_timestamp_alone(
        lake, monkeypatch, the_engine_is_given_back, zone):  # noqa: F811
    from supertable.engine import decimal_scan

    _files(lake, pl.Series([NOON]), pl.Series([NOON]))
    _as_an_older_release_described_them(lake)
    engine_in(monkeypatch, zone)
    schemas = decimal_scan.OrderedDict()
    monkeypatch.setattr(decimal_scan, "_SCHEMAS", schemas)
    assert _read(lake, f"SELECT count(k) FROM {TABLE}").item() == 2
    assert not schemas                                                  # no timestamp is asked for
    for _ in range(2):
        assert _read(lake).get_column("x").to_list() == [NOON, NOON]
        assert len(schemas) == 2


def test_nanoseconds_that_microseconds_do_not_hold_are_an_error_and_not_cut(lake):
    fine = pl.Series([1704110400000000001]).cast(pl.Datetime("ns"))
    _files(lake, pl.Series([dt.datetime(9999, 12, 31)], dtype=pl.Datetime("us")), fine)
    _frame, status, message = DataReader(
        super_name=lake[0].super_name, organization=ORG, query=f"SELECT x FROM {TABLE}").execute(
        role_name=ROLE, engine=engine.DUCKDB)
    assert status == Status.ERROR and "finer than a microsecond" in str(message)


def _described_before_the_exact_type(monkeypatch):
    """The statistics of the next writes are those of 3.5.8: a timestamp is
    one, and neither its zone nor its unit is said."""
    monkeypatch.setattr(processing, "_exact_types", lambda md: [None] * int(md.num_columns))


@pytest.mark.parametrize("zone", ["America/New_York", "UTC"])
def test_a_timestamp_without_a_zone_is_utc_in_a_table_an_older_release_wrote(
        lake, monkeypatch, the_engine_is_given_back, zone):  # noqa: F811
    with monkeypatch.context() as older:
        _described_before_the_exact_type(older)
        _files(lake, pl.Series([NOON]), pl.Series([NOON]).dt.replace_time_zone("UTC"))
    engine_in(monkeypatch, zone)
    wanted = [NOON.replace(tzinfo=dt.timezone.utc)] * 2
    assert _read(lake).get_column("x").dt.convert_time_zone("UTC").to_list() == wanted
    assert _read(lake, f"SELECT k FROM {TABLE} WHERE x = TIMESTAMPTZ '2024-07-01 12:00:00+00' ORDER BY k").rows() == [
        (0,), (1,)]
    # A value does not move when this release adds a file.
    lake[1].write(role_name=ROLE, simple_name=TABLE, overwrite_columns=[],
                  data=pl.DataFrame({"k": [2], "x": [wanted[0]]}, schema_overrides={"x": pl.Datetime("us", "UTC")}))
    assert _read(lake).get_column("x").dt.convert_time_zone("UTC").to_list() == [*wanted, wanted[0]]


@pytest.mark.parametrize("far", [pl.Series([dt.date(9999, 12, 31)]),
                                 pl.Series([dt.datetime(9999, 12, 31)], dtype=pl.Datetime("ms"))])
def test_the_year_9999_beside_nanoseconds_is_read_in_a_table_an_older_release_wrote(lake, monkeypatch, far):
    _described_before_the_exact_type(monkeypatch)
    _files(lake, pl.Series([NOON], dtype=pl.Datetime("ns")), far)
    assert _read(lake).get_column("x").to_list() == [NOON, dt.datetime(9999, 12, 31)]


def test_a_nested_layout_is_bound_once_for_the_files_that_have_it(tmp_path):
    import duckdb

    from supertable.engine import decimal_scan

    bound = []

    class Connection:
        def __init__(self):
            self.con = duckdb.connect()

        def execute(self, *args):
            return self.con.execute(*args)

        def from_parquet(self, path, **options):
            bound.append(path)
            return self.con.from_parquet(path, **options)

    values = [[1], [2], ["a"]]
    paths = [str(tmp_path / f"{position}.parquet") for position in range(3)]
    for path, value in zip(paths, values):
        pl.DataFrame({"s": [{"at": NOON, "v": value}]}).write_parquet(path)
    found = decimal_scan._describe(Connection(), None, {path: path for path in paths}, presigned=False, log_prefix="")
    assert bound == [paths[0], paths[2]]
    assert found[paths[0]] is found[paths[1]] and [leaf.type_name for leaf in found[paths[2]]] == [
        "TIMESTAMP", "VARCHAR"]


def test_the_files_that_take_turns_are_scanned_in_one_part_for_each_type(tmp_path):
    from supertable.engine.engine_common import files_scanned

    files = [str(tmp_path / f"{position}.parquet") for position in range(100)]
    options = {position: ("*", position % 2) for position in range(100)}
    assert files_scanned(files, decimal_projections=options).count("parquet_scan") == 2
    few = files_scanned(files[:10], decimal_projections={position: options[position] for position in range(10)})
    assert few.count("parquet_scan") == 10                             # in the order they are listed


# ---------------------------------------------------------------------------
# Row filters
# ---------------------------------------------------------------------------

def _role(lake, *filters):
    name = f"r{uuid.uuid4().hex[:8]}"
    RoleManager(super_name=lake[0].super_name, organization=ORG, actor_role_name=ROLE).create_role({
        "role": "reader", "role_name": name, "tables": {TABLE: {"columns": ["*"], "filters": list(filters)}}})
    return name


def _is(operation, value, column="x"):
    return {column: {"operation": operation, "type": "value", "value": value}}


def _shown(lake, role, where=""):
    rows = [row[0] for row in _read(lake, f"SELECT k FROM {TABLE} {where} ORDER BY k", role).rows()]
    assert _read(lake, f"SELECT count(*) FROM {TABLE} {where}", role).rows() == [(len(rows),)]
    return rows


TENANTS = pl.Series([ID - 1, ID, ID + 1, 7, -16, None])                # rows 0 to 5


def test_a_role_sees_its_own_tenant_alone_beside_a_float_file(lake):
    _files(lake, TENANTS, pl.Series([float(ID), 7.0, None, -15.5]))      # rows 6 to 9; row 6 holds ID - 1
    assert _shown(lake, _role(lake, _is("=", ID))) == [1]
    assert _shown(lake, _role(lake, _is("=", ID - 1))) == [0, 6]
    assert _shown(lake, _role(lake, _is("=", ID)), "WHERE x > 0") == [1]
    assert _shown(lake, _role(lake, {"OR": [_is("=", ID), _is("=", 7)]})) == [1, 3, 7]
    assert _shown(lake, _role(lake, {"NOT": _is("=", ID)})) == [0, 2, 3, 4, 6, 7, 9]
    assert _shown(lake, _role(lake, _is(">", ID))) == [2]
    assert _shown(lake, _role(lake, {"x": {"operation": "IS", "type": "null"}})) == [5, 8]
    # A limit with decimals is not rounded to the whole numbers' type.
    assert _shown(lake, _role(lake, _is(">=", "-15.5"), _is("<", 0))) == [9]


@pytest.mark.parametrize("held, brought, mine", [
    (pl.Series([123456788, 123456789, 123456790]), pl.Series([7.0], dtype=pl.Float32), 123456789),
    (pl.Series([Decimal(ID - 1), Decimal(ID), Decimal(ID + 1)], dtype=pl.Decimal(19, 0)), pl.Series([7.0]), ID),
    (pl.Series([2 ** 63 + 1, 2 ** 63 + 3, 2 ** 63 + 5], dtype=pl.UInt64), pl.Series([7.0]), 2 ** 63 + 3),
])
def test_the_filter_is_exact_for_every_type_an_id_can_have(lake, held, brought, mine):
    _files(lake, held, brought)
    assert _shown(lake, _role(lake, _is("=", mine))) == [1]


def test_a_file_without_the_filters_column_shows_no_row(lake):
    _files(lake, TENANTS, pl.Series([0.5]))
    lake[1].write(role_name=ROLE, simple_name=TABLE, data=pl.DataFrame({"k": [90]}), overwrite_columns=[])
    assert _shown(lake, _role(lake, _is("=", ID))) == [1]
    assert _shown(lake, _role(lake, {"x": {"operation": "IS", "type": "null"}})) == [5, 90]


def test_the_filter_holds_beside_deleted_rows_and_after_a_compaction(lake):
    _files(lake, TENANTS, pl.Series([float(ID), 7.0]))
    mine, null = _role(lake, _is("=", ID)), _role(lake, _is("=", 7))
    lake[1].write(role_name=ROLE, simple_name=TABLE, data=pl.DataFrame({"k": [3]}), overwrite_columns=["k"],
                  delete_only=True)
    assert (_shown(lake, mine), _shown(lake, null)) == ([1], [7])
    lake[1].compact(role_name=ROLE, simple_name=TABLE, small_only=False)
    assert (_shown(lake, mine), _shown(lake, null)) == ([1], [7])


def test_the_filters_column_need_not_be_asked_for(lake):
    _files(lake, TENANTS, pl.Series([0.5]))
    frame = _read(lake, f"SELECT * FROM {TABLE}", _role(lake, _is("=", ID)))
    assert frame.columns == ["k", "x"] and frame.get_column("k").to_list() == [1]


def test_a_number_is_compared_as_a_number_beside_a_file_of_text(lake):
    _files(lake, pl.Series([9, 100, 60]), pl.Series(["7", "n/a"]))
    # As text '100' comes before '9'.
    assert _shown(lake, _role(lake, _is("<=", "9"))) == [0, 3]


def test_a_shares_filter_is_decided_in_the_files_too(lake):
    _files(lake, TENANTS, pl.Series([float(ID), 7.0]))
    snapshot, path = SimpleTable(lake[0], TABLE).get_simple_table_snapshot()
    snapshot["_row_filter"] = f"x = {ID}"
    lake[1].catalog.set_leaf_payload_cas(ORG, lake[0].super_name, TABLE, snapshot, path)
    assert _shown(lake, ROLE) == [1]


def test_the_filter_is_exact_when_no_statistics_describe_the_float_file(lake):
    _files(lake, TENANTS, pl.Series([float(ID), 7.0]))
    mine = _role(lake, _is("=", ID))
    snapshot, path = SimpleTable(lake[0], TABLE).get_simple_table_snapshot()
    stats = processing.load_stats(snapshot["stats_file"], allow_cache=False)
    floats = stats.filter(pl.col("physical_type") == "DOUBLE").get_column("file_path").to_list()
    described = io.BytesIO()
    stats.filter(~pl.col("file_path").is_in(floats)).write_parquet(described)
    lake[0].storage.write_bytes(snapshot["stats_file"], described.getvalue())
    processing._STATS_CACHE.clear()
    processing.forget_stats_derived()
    lake[1].catalog.set_leaf_payload_cas(ORG, lake[0].super_name, TABLE, snapshot, path)
    assert _shown(lake, mine) == [1]


def test_an_error_does_not_quote_the_filter_to_the_role(lake):
    _files(lake, TENANTS, pl.Series([0.5]))
    role = _role(lake, {"x": {"operation": "LIKE", "type": "value", "value": "secret%"}})
    _frame, status, message = DataReader(
        super_name=lake[0].super_name, organization=ORG, query=f"SELECT k FROM {TABLE}").execute(
        role_name=role, engine=engine.DUCKDB)
    assert status == Status.ERROR and "Could not apply the row filter" in str(message)
    assert "secret" not in str(message) and "parquet" not in str(message)


def test_a_filter_that_cannot_be_decided_in_the_files_is_refused(lake):
    _files(lake, TENANTS, pl.Series([0.5]))
    snapshot, path = SimpleTable(lake[0], TABLE).get_simple_table_snapshot()
    snapshot["_row_filter"] = "x > '1.5' AND right(CAST(x AS VARCHAR), 1) = '9'"
    lake[1].catalog.set_leaf_payload_cas(ORG, lake[0].super_name, TABLE, snapshot, path)
    _frame, status, message = DataReader(
        super_name=lake[0].super_name, organization=ORG, query=f"SELECT k FROM {TABLE}").execute(
        role_name=ROLE, engine=engine.DUCKDB)
    assert status == Status.ERROR and "Could not apply the row filter" in str(message)
