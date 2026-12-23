"""
A polars column is handed to Arrow with its own rows.

The writer asks Arrow about a frame's values in four places: whether a date
or a timestamp is one the engine reads as infinity, whether a time of day is
finer than a microsecond, whether a float inside a list or a struct is NaN
(so that the file's bounds are sound), and what an operation's fingerprint
is.  Each hands a polars column to Arrow.

polars (1.40.1) hands a struct, or a fixed-size list, that is a slice or a
filter result and has NULL rows to Arrow with the slice's offset on the
parent over children that are sliced already.  Arrow then reads other rows
than the column's.  With ``s = [NULL, {d: 2024-01-01}, {d: 2024-01-02}, NULL]``:

    frame.slice(2)                       the checks read no row of ``s`` at all:
                                         a date of 2^31-1 days and a time of
                                         1 ns were stored unchecked
    concat([frame.slice(0, 2),           refused: "ArrowInvalid: Struct child
            frame.slice(2)])             array #0 has length smaller than
                                         expected" (the frame is fine)
    newer_than with a stale row,         refused the same way when the struct
    an append of frame.filter(...)       has a float field
    frame.tail(3), a deep slice          pyarrow stopped the process (SIGABRT)

``polars_arrow_chunks`` hands the column over as before, in one call, and
looks at what came: unless a struct or a fixed-size list in it comes with an
offset (polars never needs one: it slices the children), that is what the
check is given.  Otherwise the column is handed over chunk by chunk, and a
chunk with such an offset is written out and read back by polars, which
lays it out anew; nothing else is copied.

Held here on the conversion and on the four checks.  ``tests/characterization``
writes such frames and reads them back.
"""
from __future__ import annotations

import datetime as dt
import importlib
import io
import subprocess
import sys

import polars as pl
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

data_writer = importlib.import_module("supertable.data_writer")
processing = importlib.import_module("supertable.processing")
schema = importlib.import_module("supertable.utils.schema")

N = 21
NULL_ROWS = (0, 5, 20)


def day(at):
    return dt.date(2024, 1, 1) + dt.timedelta(days=at)


def column(dtype, value, null_rows=NULL_ROWS):
    return pl.Series("c", [None if at in null_rows else value(at) for at in range(N)], dtype=dtype)


#: name -> a column polars hands over wrongly once it is cut
COLUMNS = {
    "a struct of a date": column(pl.Struct({"d": pl.Date}), lambda at: {"d": day(at)}),
    "a struct of a float": column(pl.Struct({"a": pl.Int64, "n": pl.Float64}), lambda at: {"a": at, "n": at / 2}),
    "a struct of text and a timestamp": column(
        pl.Struct({"s": pl.String, "t": pl.Datetime("us", "UTC")}),
        lambda at: {"s": f"x{at}", "t": dt.datetime(2024, 1, 1, 0, 0, at, tzinfo=dt.timezone.utc)}),
    "a struct in a struct": column(
        pl.Struct({"p": pl.Struct({"q": pl.Float64, "d": pl.Date})}),
        lambda at: {"p": None if at % 4 == 1 else {"q": at / 2, "d": day(at)}}),
    "a struct of a list": column(pl.Struct({"l": pl.List(pl.Float64)}), lambda at: {"l": [at / 2] * (at % 3)}),
    "a fixed-size list of floats": column(pl.Array(pl.Float64, 2), lambda at: [at / 2, None]),
    "a fixed-size list of dates": column(pl.Array(pl.Date, 2), lambda at: [day(at), None]),
    "a fixed-size list of structs": column(pl.Array(pl.Struct({"n": pl.Float64}), 2), lambda at: [{"n": at / 2}, None]),
}

#: name -> a cut of a column, as a caller makes one
CUTS = {
    "slice(1)": lambda held: held.slice(1),
    "slice(2)": lambda held: held.slice(2),
    "slice(8)": lambda held: held.slice(8),
    "slice(3, 9)": lambda held: held.slice(3, 9),
    "slice(16)": lambda held: held.slice(16),
    "tail": lambda held: held.tail(7),
    "a filter": lambda held: held.filter(pl.Series([at > 9 for at in range(N)])),
    "slices put together": lambda held: pl.concat([held.slice(0, 5), held.slice(5, 6), held.slice(11)], rechunk=False),
    "vstack of slices": lambda held: held.to_frame().slice(0, 3).vstack(held.to_frame().slice(3)).to_series(),
    "a slice, rechunked": lambda held: held.slice(2).rechunk(),
}


def anew(held):
    """The same values in a column built from nothing."""
    return pl.Series(held.name, held.to_list(), dtype=held.dtype)


@pytest.mark.parametrize("whole", [False, True], ids=["by chunk", "whole"])
@pytest.mark.parametrize("cut", sorted(CUTS))
@pytest.mark.parametrize("name", sorted(COLUMNS))
def test_a_cut_column_reaches_arrow_as_the_column_built_anew_does(name, cut, whole):
    held = CUTS[cut](COLUMNS[name])
    arrays = list(schema.polars_arrow_chunks(held, whole=whole))
    for array in arrays:
        array.validate(full=True)
    meant = anew(held).to_arrow()
    assert pa.chunked_array(arrays, type=meant.type).to_pylist() == meant.to_pylist()


def test_a_column_polars_hands_over_as_it_is_is_not_copied(monkeypatch):
    read_back = []
    monkeypatch.setattr(pl, "read_ipc_stream", lambda *a, **k: read_back.append(1) or 1 / 0)
    for name, held in COLUMNS.items():
        for shape in (held, held.head(7), pl.concat([anew(held.slice(0, 9)), anew(held.slice(9))], rechunk=False)):
            arrays = list(schema.polars_arrow_chunks(shape))
            assert [len(array) for array in arrays] == [chunk.len() for chunk in shape.get_chunks()], name
    flat = pl.Series("c", range(N)).slice(3)
    whole = COLUMNS["a struct of a float"]
    assert [a.to_pylist() for a in schema.polars_arrow_chunks(flat)] == [list(range(3, N))]
    table = schema.frame_as_arrow(pl.DataFrame({"k": range(N), "c": whole}))
    assert table.column("c").to_pylist() == whole.to_list()
    assert read_back == []


def test_a_column_is_handed_to_arrow_in_one_call_as_before(monkeypatch):
    calls = []
    for owner in (pl.Series, pl.DataFrame):
        real = owner.to_arrow
        monkeypatch.setattr(owner, "to_arrow", lambda self, *a, _real=real, _owner=owner, **k:
                            calls.append(_owner.__name__) or _real(self, *a, **k))
    held = COLUMNS["a struct of a float"]
    many = pl.concat([anew(held.slice(at, 3)) for at in range(0, N, 3)], rechunk=False)
    assert many.n_chunks() == 7
    for shape, whole, made in ((held, False, ["Series"]), (many, False, ["DataFrame"]), (many, True, ["Series"])):
        calls.clear()
        arrays = list(schema.polars_arrow_chunks(shape, whole=whole))
        assert calls == made and sum(map(len, arrays)) == N
    calls.clear()
    assert schema.frame_as_arrow(pl.DataFrame({"k": range(N), "c": many})).num_rows == N
    assert calls == ["DataFrame"]


def test_only_the_chunk_that_needs_it_is_laid_out_anew(monkeypatch):
    read, seen = pl.read_ipc_stream, []
    monkeypatch.setattr(pl, "read_ipc_stream", lambda source, *a, **k: seen.append(1) or read(source, *a, **k))
    held = COLUMNS["a struct of a date"]
    in_chunks = pl.concat([anew(held.slice(0, 9)), held.slice(9), anew(held.slice(0, 4))], rechunk=False)
    raw_arrays = list(in_chunks.to_frame().to_arrow().column(0).chunks)
    needs_relayout = sum(schema._offset_inside(array) for array in raw_arrays)
    arrays = list(schema.polars_arrow_chunks(in_chunks))
    assert len(seen) == needs_relayout, "only an array with a nested offset is laid out anew"
    assert [len(array) for array in arrays] == [9, 12, 4]


# ---------------------------------------------------------------------------
# the four checks
# ---------------------------------------------------------------------------

def frame_of(dtype, values):
    return pl.DataFrame({"k": list(range(len(values))), "s": pl.Series(values, dtype=dtype)})


def dates(days):
    """``Struct{d: Date}`` rows of the day numbers; None is a NULL struct."""
    held = pl.DataFrame({"k": list(range(len(days))), "d": pl.Series(days, dtype=pl.Int32).cast(pl.Date)})
    return held.select("k", s=pl.when(pl.col("d").is_not_null()).then(pl.struct("d")))


INFINITY = 2 ** 31 - 1


@pytest.mark.parametrize("cut", [
    lambda frame: frame.slice(2), lambda frame: frame.filter(pl.col("k") > 1),
    lambda frame: frame.slice(1), lambda frame: pl.concat([frame.slice(0, 2), frame.slice(2)], rechunk=False),
], ids=["slice(2)", "a filter", "slice(1)", "slices put together"])
def test_a_date_the_engine_reads_as_infinity_is_seen_in_a_cut_struct(cut):
    held = cut(dates([None, 3, INFINITY, None, 5]))
    with pytest.raises(ValueError, match="'s' holds a timestamp or date value the engine reads as infinity"):
        data_writer._refuse_instants_no_read_returns(held)
    data_writer._refuse_instants_no_read_returns(cut(dates([None, 3, 4, None, 5])))       # nothing to refuse


def test_a_date_the_engine_reads_as_infinity_is_seen_in_a_cut_fixed_size_list():
    days = pl.Series([None if at in (0, 5, 11) else [INFINITY if at == 2 else at, at] for at in range(12)],
                     dtype=pl.Array(pl.Int32, 2)).cast(pl.Array(pl.Date, 2))
    held = pl.DataFrame({"k": list(range(12)), "s": days})
    with pytest.raises(ValueError, match="reads as infinity"):
        data_writer._refuse_instants_no_read_returns(held.slice(2))
    data_writer._refuse_instants_no_read_returns(held.slice(3))                           # the date is not in it


def test_a_date_the_engine_reads_as_infinity_is_seen_in_stacked_fixed_size_lists():
    # Two chunks, the second a cut: a5c33c3 looked at other rows of it and stored the date.
    days = pl.Series([None if at in (0, 5, 11) else [INFINITY if at == 10 else 19000 + at, None] for at in range(12)],
                     dtype=pl.Array(pl.Int32, 2)).cast(pl.Array(pl.Date, 2))
    held = pl.DataFrame({"k": list(range(12)), "s": days})
    stacked = held.slice(0, 6).vstack(held.slice(6))
    assert stacked.get_column("s").n_chunks() == 2
    with pytest.raises(ValueError, match="'s' holds a timestamp or date value the engine reads as infinity"):
        data_writer._refuse_instants_no_read_returns(stacked)
    data_writer._refuse_instants_no_read_returns(held.slice(0, 6).vstack(held.slice(6, 4)))   # the date is not in it


def test_a_time_finer_than_a_microsecond_is_seen_in_a_cut_struct():
    def times(nanoseconds):
        held = pl.DataFrame({"k": [0, 1, 2, 3], "t": pl.Series([None, 1000, nanoseconds, None], dtype=pl.Int64).cast(pl.Time)})
        return held.select("k", s=pl.when(pl.col("t").is_not_null()).then(pl.struct("t")))

    for cut in (lambda frame: frame.slice(2), lambda frame: pl.concat([frame.slice(0, 2), frame.slice(2)], rechunk=False)):
        with pytest.raises(ValueError, match="'s' holds a time of day finer than a microsecond"):
            data_writer._refuse_times_finer_than_a_microsecond(cut(times(1)))
        data_writer._refuse_times_finer_than_a_microsecond(cut(times(2000)))


FLOATS = pl.Struct({"a": pl.Int64, "n": pl.Float64})
NAN = float("nan")


@pytest.mark.parametrize("cut", [
    lambda frame: frame.slice(2), lambda frame: frame.filter(pl.col("k") != 1),
    lambda frame: pl.concat([frame.slice(0, 2), frame.slice(2)], rechunk=False),
], ids=["slice(2)", "a filter", "slices put together"])
def test_the_bounds_of_a_cut_struct_are_judged_by_its_own_floats(cut):
    sound = frame_of(FLOATS, [None, {"a": 1, "n": 0.5}, {"a": 2, "n": 1.5}, None, {"a": 4, "n": 2.5}])
    with_nan = frame_of(FLOATS, [None, {"a": 1, "n": 0.5}, {"a": 2, "n": NAN}, None, {"a": 4, "n": 2.5}])
    assert processing.parquet_statistics_are_safe(cut(sound)) is True                     # was: ArrowInvalid
    assert processing.parquet_statistics_are_safe(cut(with_nan)) is False


def test_a_nan_in_the_first_rows_of_a_cut_fixed_size_list_is_seen():
    held = pl.DataFrame({"k": list(range(12)), "s": pl.Series(
        [None if at in (0, 5, 11) else [float(at), NAN if at == 2 else 1.0] for at in range(12)],
        dtype=pl.Array(pl.Float64, 2))})
    assert processing.parquet_statistics_are_safe(held.slice(2)) is False                 # was: True
    assert processing.parquet_statistics_are_safe(held.slice(3)) is True


DEEP_CUT = """
import io, sys
import polars as pl
from supertable import data_writer, processing
import datetime as dt
kind = sys.argv[1]
value = {"float": lambda at: [float(at), 0.5], "date": lambda at: [dt.date(2024, 1, 1 + at), None],
         "whole": lambda at: [at, at * 10], "a struct of a date": lambda at: {"d": dt.date(2024, 1, 1 + at)}}[kind]
dtype = {"float": pl.Array(pl.Float64, 2), "date": pl.Array(pl.Date, 2), "whole": pl.Array(pl.Int64, 2),
         "a struct of a date": pl.Struct({"d": pl.Date})}[kind]
frame = pl.DataFrame({
    "k": list(range(12)), "f": [float("nan") if at == 10 else float(at) for at in range(12)],
    "a": pl.Series([None if at in (0, 5, 11) else value(at) for at in range(12)], dtype=dtype),
}).slice(9)
data_writer._refuse_instants_no_read_returns(frame)
assert processing.parquet_statistics_are_safe(frame.select("k", "a")) is True
out = io.BytesIO()
processing.write_parquet_with_safe_statistics(frame, out, 1, statistics_safe=False)
held = pl.read_parquet(io.BytesIO(out.getvalue()))
assert held.get_column("a").to_list() == frame.get_column("a").to_list(), held
print("stored")
"""


@pytest.mark.parametrize("kind", ["float", "date", "whole", "a struct of a date"])
def test_a_deep_cut_does_not_stop_the_process(kind):
    # pyarrow aborted (SIGABRT) on what polars handed it, so this runs in a process of its own.
    ran = subprocess.run([sys.executable, "-c", DEEP_CUT, kind], capture_output=True, text=True, timeout=300)
    assert ran.returncode == 0 and ran.stdout.strip() == "stored", (ran.returncode, ran.stderr[-600:])


def test_an_operation_has_one_fingerprint_however_its_frame_is_cut():
    rows = [None, {"a": 1, "n": 0.5}, {"a": 2, "n": 1.5}, None, {"a": 4, "n": 2.5}]
    lists = pl.Series([None if at in (0, 3) else [at, at * 10] for at in range(5)], dtype=pl.Array(pl.Int64, 2))
    whole = frame_of(FLOATS, rows).with_columns(a=lists)
    for cut in (lambda frame: frame.slice(2), lambda frame: frame.slice(1), lambda frame: frame.filter(pl.col("k") > 2)):
        held = cut(whole)
        meant = pl.DataFrame({name: anew(held.get_column(name)) for name in held.columns})
        assert held.to_dict(as_series=False) == meant.to_dict(as_series=False)
        assert (data_writer._operation_fingerprint("write", {}, held)              # was: ArrowInvalid
                == data_writer._operation_fingerprint("write", {}, meant))
    assert (data_writer._operation_fingerprint("write", {}, whole.slice(2))
            != data_writer._operation_fingerprint("write", {}, whole.slice(1)))


def test_a_cut_frame_with_a_nan_is_written_as_the_frame_built_anew_is():
    rows = [None, {"a": 1, "n": 0.5}, {"a": 2, "n": NAN}, None, {"a": 4, "n": 2.5}]
    held = frame_of(FLOATS, rows).with_columns(v=pl.Series([1.0, 2.0, 3.0, 4.0, 5.0])).slice(2)
    meant = pl.DataFrame({name: anew(held.get_column(name)) for name in held.columns})
    written = []
    for frame in (held, meant):
        out = io.BytesIO()
        processing.write_parquet_with_safe_statistics(frame, out, 1, statistics_safe=False)
        written.append(pq.ParquetFile(io.BytesIO(out.getvalue())))
    of_the_cut, of_the_new = written
    assert repr(of_the_cut.read().to_pylist()) == repr(of_the_new.read().to_pylist())
    assert of_the_cut.schema_arrow == of_the_new.schema_arrow
    bounds = lambda file: [(c.path_in_schema, c.statistics is not None and c.statistics.has_min_max)
                           for c in (file.metadata.row_group(0).column(at) for at in range(file.metadata.num_columns))]
    assert bounds(of_the_cut) == bounds(of_the_new)                                # was: no bounds at all
    assert dict(bounds(of_the_cut)) == {"k": True, "s.a": True, "s.n": False, "v": True}


def test_a_chunk_forced_to_carry_an_offset_is_the_only_one_rewritten(monkeypatch):
    """Keep the copy path deterministic on Polars versions that fixed the offset."""
    read, seen = pl.read_ipc_stream, []
    monkeypatch.setattr(pl, "read_ipc_stream", lambda source, *a, **k: seen.append(1) or read(source, *a, **k))
    held = COLUMNS["a struct of a date"]
    in_chunks = pl.concat([anew(held.slice(0, 9)), held.slice(9), anew(held.slice(0, 4))], rechunk=False)
    offset_checks = []

    def forced(array):
        if len(array) != 12:
            return False
        offset_checks.append(len(array))
        # The whole-column check and the chunk's pre-copy check both see the
        # synthetic offset. Its post-IPC validation sees the repaired layout.
        return len(offset_checks) <= 2

    monkeypatch.setattr(schema, "_offset_inside", forced)
    arrays = list(schema.polars_arrow_chunks(in_chunks))
    assert len(seen) == 1
    assert len(offset_checks) == 3
    assert [len(array) for array in arrays] == [9, 12, 4]
    assert pa.chunked_array(arrays).to_pylist() == in_chunks.to_list()
