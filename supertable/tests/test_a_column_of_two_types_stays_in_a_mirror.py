"""
A column the table's files hold in two types stays in its Delta and Iceberg
mirrors, where one of the types holds every value of the other.

One write of whole numbers into a column of doubles (``price=7``) took the
column out of both mirrors, for every row of the table and for good: the
formats give a column one type for all files, and the schema left it out,
with a line in the log and the status ``ok`` (D-40).  The mirror's copy of
such a file is written with the wider type now (``mirror_cast``), when every
value is held exactly, and a column that is still left out is said.

Read here with delta-rs and pyiceberg; the values expected are written out.
"""
from __future__ import annotations

import dataclasses
import datetime as dt
import os
from decimal import Decimal

import polars as pl
import pytest

from supertable import processing
from supertable.config import settings as settings_module
from supertable.mirroring import mirror_cast
from supertable.mirroring.mirror_delta import write_delta_table
from supertable.mirroring.mirror_iceberg import write_iceberg_table
from supertable.tests.test_a_mirror_copies_what_is_new_to_it import T, _Lake

deltalake = pytest.importorskip("deltalake")
pytest.importorskip("pyiceberg")


@pytest.fixture
def lake(tmp_path, monkeypatch):
    lake = _Lake(tmp_path, monkeypatch)
    monkeypatch.setattr(processing, "_get_storage", lambda: lake.storage)
    return lake


def _mirrored(lake, *names, **options) -> dict:
    """Both mirrors brought to the files *names*: what each said it leaves out."""
    snapshot = lake.snapshot(*names, **options)
    return {"DELTA": write_delta_table(lake.super_table, T, snapshot),
            "ICEBERG": write_iceberg_table(lake.super_table, T, snapshot)}


def _read(lake) -> dict:
    from pyiceberg.table import StaticTable
    metadata = os.path.join(os.path.abspath(lake.iceberg_dir), "metadata", f"v{lake.hint()}.metadata.json")
    return {"DELTA": pl.from_arrow(deltalake.DeltaTable(lake.delta_dir).to_pyarrow_table()),
            "ICEBERG": pl.from_arrow(StaticTable.from_metadata("file://" + metadata).scan().to_arrow())}


def _file(lake, name: str, first: int, column: pl.Series) -> None:
    lake.file(name, pl.DataFrame({"k": list(range(first, first + len(column))), "c": column}))


D = Decimal
KINDS = {
    "a double, then a whole number": (
        pl.Series([1.5, None]), pl.Series([7]), pl.Float64, [1.5, None, 7.0]),
    "a whole number, then a double": (
        pl.Series([2 ** 53, -3]), pl.Series([7.5]), pl.Float64, [2.0 ** 53, -3.0, 7.5]),
    "a double of four bytes and a whole number it does not hold": (
        pl.Series([1.5], dtype=pl.Float32), pl.Series([16777217]), pl.Float64, [1.5, 16777217.0]),
    "decimals of two scales": (
        pl.Series([D("1.50"), None], dtype=pl.Decimal(12, 2)), pl.Series([D("2.5")], dtype=pl.Decimal(12, 1)),
        pl.Decimal(13, 2), [D("1.50"), None, D("2.50")]),
    "a decimal and a whole number": (
        pl.Series([D("1.50")], dtype=pl.Decimal(12, 2)), pl.Series([2 ** 63 - 1, -2 ** 63]),
        pl.Decimal(22, 2), [D("1.50"), D(2 ** 63 - 1), D(-2 ** 63)]),
    "a date and a time": (
        pl.Series([dt.date(1, 1, 1), dt.date(9999, 12, 31)]), pl.Series([dt.datetime(2026, 1, 2, 3, 4, 5, 6)]),
        pl.Datetime("us"), [dt.datetime(1, 1, 1), dt.datetime(9999, 12, 31), dt.datetime(2026, 1, 2, 3, 4, 5, 6)]),
    "a whole number and text": (
        pl.Series([1, -2]), pl.Series(["x"]), pl.String, ["1", "-2", "x"]),
}


@pytest.mark.parametrize("kind", list(KINDS))
def test_the_column_is_read_with_every_value(lake, kind):
    was, then, dtype, values = KINDS[kind]
    _file(lake, "a", 0, was), _file(lake, "b", len(was), then)

    assert _mirrored(lake, "a") == {"DELTA": {}, "ICEBERG": {}}
    assert _mirrored(lake, "a", "b") == {"DELTA": {}, "ICEBERG": {}}

    for fmt, frame in _read(lake).items():
        assert frame.columns == ["k", "c"] and frame.schema["c"] == dtype, fmt
        assert frame.sort("k")["c"].to_list() == values, fmt


REFUSED = {
    "a whole number that is no double": (
        pl.Series([1.5]), pl.Series([1, 2 ** 53 + 1]), "that float64 does not hold exactly"),
    "a decimal too long": (
        pl.Series([D("0.12345")], dtype=pl.Decimal(38, 5)), pl.Series([D(10 ** 36)], dtype=pl.Decimal(38, 0)),
        "that decimal(38,5) does not hold exactly"),
    "a double and text": (pl.Series([1.5]), pl.Series(["x"]), "double in one file and string in another"),
    "a decimal and a double": (
        pl.Series([D("1.50")], dtype=pl.Decimal(12, 2)), pl.Series([0.1]), "decimal(12,2) in one file and double"),
    "a time with a zone and one without": (
        pl.Series([dt.datetime(2026, 1, 1)]),
        pl.Series([dt.datetime(2026, 1, 1)]).dt.replace_time_zone("UTC"), " in one file and timestamp"),
}


@pytest.mark.parametrize("kind", list(REFUSED))
def test_a_column_no_type_holds_exactly_is_left_out_and_said(lake, kind):
    was, then, why = REFUSED[kind]
    _file(lake, "a", 0, was), _file(lake, "b", len(was), then)
    _mirrored(lake, "a")

    left = _mirrored(lake, "a", "b")

    assert {fmt: list(columns) for fmt, columns in left.items()} == {"DELTA": ["c"], "ICEBERG": ["c"]}
    assert why in left["DELTA"]["c"] and why in left["ICEBERG"]["c"]
    for frame in _read(lake).values():
        assert frame.columns == ["k"] and frame.height == len(was) + len(then)
    assert _mirrored(lake, "a", "b") == left, "and said again by a write that changes nothing"


def _reads(lake, monkeypatch) -> list:
    read, real = [], mirror_cast._written_as
    monkeypatch.setattr(mirror_cast, "_written_as",
                        lambda storage, file, casts: read.append(os.path.basename(file.source)) or real(
                            storage, file, casts))
    return read


def test_a_file_is_cast_once_and_one_that_cannot_be_is_tried_once(lake, monkeypatch):
    _file(lake, "a", 0, pl.Series([1.5]))
    _file(lake, "b", 1, pl.Series([7]))
    lake.file("c", pl.DataFrame({"k": [2], "c": [2.5]}))
    _file(lake, "d", 3, pl.Series([2 ** 53 + 1]))
    lake.file("e", pl.DataFrame({"k": [4], "c": [3.5]}))
    read = _reads(lake, monkeypatch)

    _mirrored(lake, "a", "b")
    assert read == ["b.parquet"] * 2, "one for each mirror"
    del read[:], lake.copied[:]
    _mirrored(lake, "a", "b", "c")
    assert read == [] and lake.copied == ["c.parquet"] * 2

    assert "c" in _mirrored(lake, "a", "b", "c", "d")["DELTA"]
    assert read == ["d.parquet"] * 2
    del read[:]
    assert "c" in _mirrored(lake, "a", "b", "c", "d", "e")["DELTA"]
    assert read == [], "what was found out is in the mirror's record"

    # The write that takes the odd value out brings the column back.
    assert _mirrored(lake, "a", "b", "c", "e") == {"DELTA": {}, "ICEBERG": {}}
    for frame in _read(lake).values():
        assert frame.sort("k")["c"].to_list() == [1.5, 7.0, 2.5, 3.5]


def test_the_plain_copies_are_back_when_the_files_agree(lake):
    _file(lake, "a", 0, pl.Series([7])), _file(lake, "b", 1, pl.Series([1.5])), _file(lake, "c", 2, pl.Series([8]))
    _mirrored(lake, "a", "b")
    assert lake.name("a") not in lake.delta_files() and len(lake.delta_files()) == 2

    _mirrored(lake, "a", "c")

    assert lake.delta_files() == lake.iceberg_files() == sorted([lake.name("a"), lake.name("c")])
    assert not lake.state("delta")["cast"] and not lake.state("iceberg")["cast"]
    for frame in _read(lake).values():
        assert frame.schema["c"] == pl.Int64 and frame.sort("k")["c"].to_list() == [7, 8]


@pytest.mark.parametrize("limit", [0, 100])
def test_no_more_is_cast_in_one_step_than_the_operator_allows(lake, monkeypatch, limit):
    monkeypatch.setattr(mirror_cast, "_written_as", lambda *args: pytest.fail("a file was read"))
    monkeypatch.setattr(settings_module, "settings", dataclasses.replace(
        settings_module.settings, SUPERTABLE_MIRROR_CAST_MAX_BYTES=limit))
    _file(lake, "a", 0, pl.Series([1.5])), _file(lake, "b", 1, pl.Series([7]))

    left = _mirrored(lake, "a", "b")

    assert all("SUPERTABLE_MIRROR_CAST_MAX_BYTES" in columns["c"] for columns in left.values())


def test_a_column_over_the_limit_takes_no_other_with_it(lake, monkeypatch):
    lake.file("a", pl.DataFrame({"k": [1], "c": [7], "d": [8]}))
    lake.file("b", pl.DataFrame({"k": [2], "c": [1.5], "d": [9]}))
    lake.file("c", pl.DataFrame({"k": [3], "c": [2.5], "d": [0.5]}))
    assert _mirrored(lake, "a", "b") == {"DELTA": {}, "ICEBERG": {}}
    monkeypatch.setattr(settings_module, "settings", dataclasses.replace(
        settings_module.settings, SUPERTABLE_MIRROR_CAST_MAX_BYTES=0))

    left = _mirrored(lake, "a", "b", "c")

    assert [list(columns) for columns in left.values()] == [["d"], ["d"]]
    for frame in _read(lake).values():
        assert frame.columns == ["k", "c"] and frame.sort("k")["c"].to_list() == [7.0, 1.5, 2.5]


def test_a_cast_copy_that_is_gone_is_made_again_by_a_tidying_and_after_a_lost_record(lake):
    _file(lake, "a", 0, pl.Series([1.5])), _file(lake, "b", 1, pl.Series([7]))
    _mirrored(lake, "a", "b")
    cast = lake.state("delta")["cast"][lake.name("b")]["name"]
    files = lake.delta_files()
    assert cast in files and lake.name("b") not in files
    os.remove(os.path.join(lake.delta_dir, "files", cast))

    _mirrored(lake, "a", "b", tidy=True)
    assert lake.delta_files() == files and lake.commits() == [0]
    assert _read(lake)["DELTA"].sort("k")["c"].to_list() == [1.5, 7.0]

    os.remove(os.path.join(lake.delta_dir, "_mirror_state.json"))
    _file(lake, "c", 2, pl.Series([9]))
    _mirrored(lake, "a", "b", "c")
    assert _read(lake)["DELTA"].sort("k")["c"].to_list() == [1.5, 7.0, 9.0]


def test_a_release_that_does_not_know_of_casts_may_write_in_between(lake):
    """Two releases write to one lake while a deployment runs.  The older one
    puts the plain copy back, removes the cast one and leaves ``cast`` in the
    record; the newer one then named a copy that was not there, and no reader
    could open either mirror, with the status ``ok``."""
    from supertable.mirroring import mirror_common

    _file(lake, "a", 0, pl.Series([1.5])), _file(lake, "b", 1, pl.Series([7])), _file(lake, "c", 2, pl.Series([2.5]))
    _mirrored(lake, "a", "b")
    lake.file("older", pl.DataFrame({"k": [3], "c": [3.5]}))
    for write in (write_delta_table, write_iceberg_table):
        with pytest.MonkeyPatch.context() as older:
            older.setattr(mirror_cast, "settled", lambda fmt, storage, directory, files, state, footers: (
                mirror_cast.Settled(mirror_common.stock(storage, files, state, footers), files, {}, {})))
            write(lake.super_table, T, lake.snapshot("a", "b", "older"))
    assert all("c" not in frame.columns for frame in _read(lake).values())

    assert _mirrored(lake, "a", "b", "older", "c") == {"DELTA": {}, "ICEBERG": {}}
    for frame in _read(lake).values():
        assert frame.sort("k")["c"].to_list() == [1.5, 7.0, 2.5, 3.5]


def test_the_record_names_the_columns_of_many_cast_files_once(lake):
    """It is written at every write: with the columns beside each file it had
    2.6 MB for 1,000 files of 50 columns, where it has 42 kB without a cast."""
    wide = {f"a_column_{at}": [at] for at in range(40)}
    names = [f"n{at}" for at in range(12)]
    for at, name in enumerate(names):
        lake.file(name, pl.DataFrame({"k": [at], "c": [at], **wide}))
    lake.file("odd", pl.DataFrame({"k": [99], "c": [0.5], **wide}))
    record = os.path.join(lake.delta_dir, "_mirror_state.json")
    _mirrored(lake, *names)
    before = os.path.getsize(record)

    assert _mirrored(lake, *names, "odd") == {"DELTA": {}, "ICEBERG": {}}

    assert len(lake.state("delta")["cast"]) == 12
    assert os.path.getsize(record) < 5 * before
    _file(lake, "next", 100, pl.Series([1.5]))
    _mirrored(lake, *names, "odd", "next")
    assert _read(lake)["DELTA"].sort("k")["c"].to_list() == [*map(float, range(12)), 0.5, 1.5]


def test_small_files_count_for_the_time_they_take(lake, monkeypatch):
    """1,000 files of one row took half a minute for each mirror, under the
    lock of the table, for one row written; by their bytes they are nothing."""
    monkeypatch.setattr(settings_module, "settings", dataclasses.replace(
        settings_module.settings, SUPERTABLE_MIRROR_CAST_MAX_BYTES=3 * mirror_cast._LEAST_COUNTED))
    for at in range(4):
        _file(lake, f"n{at}", at, pl.Series([at]))
    _file(lake, "odd", 9, pl.Series([0.5]))

    assert _mirrored(lake, "n0", "n1", "n2", "odd") == {"DELTA": {}, "ICEBERG": {}}
    os.remove(os.path.join(lake.delta_dir, "_mirror_state.json"))
    read = _reads(lake, monkeypatch)
    left = _mirrored(lake, "n0", "n1", "n2", "n3", "odd")
    assert "SUPERTABLE_MIRROR_CAST_MAX_BYTES" in left["DELTA"]["c"] and left["ICEBERG"] == {}
    assert read == ["n3.parquet"], "the Iceberg mirror has the other three"


def test_a_column_spelled_two_ways_is_not_cast(lake):
    lake.file("a", pl.DataFrame({"k": [1], "Price": [1.5]}))
    lake.file("b", pl.DataFrame({"k": [2], "price": [7]}))
    left = _mirrored(lake, "a", "b")
    assert left["DELTA"] and not lake.state("delta")["cast"]
