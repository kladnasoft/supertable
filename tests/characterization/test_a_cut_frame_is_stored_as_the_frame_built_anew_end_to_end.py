"""
A frame that is a slice, a filter result or several slices put together is
stored as the same rows built anew are.

``supertable/tests/test_a_polars_column_is_handed_to_arrow_with_its_own_rows.py``
says what was wrong: polars hands a cut struct (or fixed-size list) with NULL
rows to Arrow with an offset pyarrow reads other rows by, and the writer asks
Arrow about a frame's values in four places.  So a ``newer_than`` write with
one stale row, an append of ``frame.filter(...)`` and a write of
``concat([frame.slice(0, 2), frame.slice(2)])`` were refused with
``ArrowInvalid: Struct child array #0 has length smaller than expected``,
and a date the engine reads as infinity was stored unchecked from
``frame.slice(2)``.

Here the real writer is handed such frames in every write mode, and what it
stored is compared with a plain model of the table.
"""
from __future__ import annotations

import datetime as dt
import uuid

import polars as pl
import pytest

from supertable.data_reader import DataReader, engine
from supertable.data_writer import DataWriter
from supertable.super_table import SuperTable
from tests.characterization.raw_files_oracle import ORG

ROLE = "superadmin"
FLOATS = pl.Struct({"a": pl.Int64, "n": pl.Float64})
DATES = pl.Struct({"d": pl.Date})


@pytest.fixture
def lake():
    sup = f"cut_{uuid.uuid4().hex[:10]}"
    SuperTable(sup, ORG)
    return sup, DataWriter(super_name=sup, organization=ORG)


def rows_of(sup, table):
    frame, status, message = DataReader(
        super_name=sup, organization=ORG, query=f"SELECT k, ver, s FROM {table} ORDER BY k, ver",
    ).execute(role_name=ROLE, engine=engine.DUCKDB)
    assert str(status).endswith("OK"), message
    return frame.rows()


def frame_of(dtype, rows):
    return pl.DataFrame({
        "k": [row[0] for row in rows], "ver": [row[1] for row in rows],
        "s": pl.Series([row[2] for row in rows], dtype=dtype),
    })


def test_a_newer_than_write_with_a_stale_row_stores_its_other_rows(lake):
    sup, writer = lake
    writer.write(role_name=ROLE, simple_name="t", overwrite_columns=["k"],
                 data=frame_of(FLOATS, [(1, 5, {"a": 1, "n": 0.5}), (2, 5, {"a": 2, "n": 1.0})]))
    incoming = frame_of(FLOATS, [(1, 1, {"a": 9, "n": 9.5}), (2, 9, None), (3, 9, {"a": 3, "n": 1.5})])
    result = writer.write(role_name=ROLE, simple_name="t", data=incoming, overwrite_columns=["k"], newer_than="ver")
    assert tuple(result) == (3, 2, 2, 1)                                     # was: ArrowInvalid
    assert rows_of(sup, "t") == [(1, 5, {"a": 1, "n": 0.5}), (2, 9, None), (3, 9, {"a": 3, "n": 1.5})]


CUTS = {
    "a filter": lambda frame: frame.filter(pl.col("k") > 1),
    "a slice": lambda frame: frame.slice(2),
    "slices put together": lambda frame: pl.concat([frame.slice(0, 2), frame.slice(2)], rechunk=False),
    "vstack of slices": lambda frame: frame.slice(0, 2).vstack(frame.slice(2)),
    "an Arrow table, sliced": lambda frame: frame.to_arrow().slice(1),
}


@pytest.mark.parametrize("dtype,value", [
    (FLOATS, lambda at: {"a": at, "n": at / 2}), (DATES, lambda at: {"d": dt.date(2024, 1, at)}),
    (pl.Struct({"t": pl.Datetime("us", "UTC"), "n": pl.Float64}),
     lambda at: {"t": dt.datetime(2024, 1, at, tzinfo=dt.timezone.utc), "n": float(at)}),
], ids=["floats", "dates", "timestamps and floats"])
@pytest.mark.parametrize("mode", ["first write", "append", "upsert"])
@pytest.mark.parametrize("cut", sorted(CUTS))
def test_a_cut_frame_is_stored_in_every_mode(lake, cut, mode, dtype, value):
    sup, writer = lake
    whole = frame_of(dtype, [(1, 1, None), (2, 1, value(2)), (3, 1, value(3)), (4, 1, None)])
    held = CUTS[cut](whole)
    given = pl.from_arrow(held) if not isinstance(held, pl.DataFrame) else held
    model = {}
    if mode != "first write":
        seeded = frame_of(dtype, [(3, 0, value(5)), (9, 0, None)])
        writer.write(role_name=ROLE, simple_name="t", data=seeded, overwrite_columns=["k"])
        model = {(row[0], row[1]): row for row in seeded.rows()}
    if mode == "upsert":
        model = {key: row for key, row in model.items() if key[0] not in given.get_column("k").to_list()}
    model.update({(row[0], row[1]): row for row in given.rows()})
    writer.write(role_name=ROLE, simple_name="t", data=held, overwrite_columns=["k"] if mode == "upsert" else [])
    stored = rows_of(sup, "t")
    assert len(stored) == len(model)
    for row in stored:                                                       # a zoned value is read in the session's zone
        meant = model[(row[0], row[1])]
        assert (row[2] is None) == (meant[2] is None) and (row[2] is None or list(row[2].values()) == list(meant[2].values()))


def test_a_date_the_engine_reads_as_infinity_is_refused_from_a_cut_frame(lake):
    sup, writer = lake
    days = pl.DataFrame({"k": [1, 2, 3, 4], "ver": [1, 1, 1, 1],
                         "d": pl.Series([None, 1, 2 ** 31 - 1, None], dtype=pl.Int32).cast(pl.Date)})
    whole = days.select("k", "ver", s=pl.when(pl.col("d").is_not_null()).then(pl.struct("d")))
    for cut in (lambda frame: frame.slice(2), lambda frame: frame.filter(pl.col("k") > 2), lambda frame: frame):
        with pytest.raises(ValueError, match="'s' holds a timestamp or date value the engine reads as infinity"):
            writer.write(role_name=ROLE, simple_name="t", data=cut(whole), overwrite_columns=[])   # was: stored
        assert not writer.catalog.leaf_exists(ORG, sup, "t")


def test_an_operation_is_one_operation_however_its_frame_is_cut(lake):
    sup, writer = lake
    whole = frame_of(pl.Struct({"a": pl.Int64}), [(1, 1, None), (2, 1, {"a": 2}), (3, 1, {"a": 3}), (4, 1, None)])
    operation = writer.prepare_operation(ROLE, "t")
    first = writer.write(role_name=ROLE, simple_name="t", data=whole.slice(2), overwrite_columns=[],
                         operation_id=operation)                             # was: ArrowInvalid
    anew = frame_of(pl.Struct({"a": pl.Int64}), [(3, 1, {"a": 3}), (4, 1, None)])
    again = writer.write(role_name=ROLE, simple_name="t", data=anew, overwrite_columns=[], operation_id=operation)
    assert tuple(again) == tuple(first)
    assert rows_of(sup, "t") == [(3, 1, {"a": 3}), (4, 1, None)]             # once, not twice
