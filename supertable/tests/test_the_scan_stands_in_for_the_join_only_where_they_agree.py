"""
The DuckDB scan finds the rows a keyed write replaces only where it compares
keys as the join does.

The rows a keyed write replaces are found by a join in polars, or, with
``SUPERTABLE_DUCKDB_WRITE_PROBE``, by one scan of the candidate files in
DuckDB.  The scan is a faster way to the same rows.  It was not the same rows
everywhere:

* DuckDB holds a timestamp with a zone in microseconds.  A key of
  ``Datetime("ns", zone)`` was matched cut to the microsecond: a delete of
  T + 1 ns deleted nothing, and a delete of T took T + 1 ns with it.  A
  version of that type let an older row replace a newer one.
* The scan gives a column one type over the files it is handed.  Where the
  files do not agree about the key's type, that type depended on which files
  the statistics had left: 16777217 beside a FLOAT file was compared as a
  FLOAT, a timestamp beside a text file as text, a timestamp without a zone
  beside a zoned one in the session's zone.
* An incoming key of another type than the files' was coerced by the scan and
  refused by the join.

``_the_scan_compares_as_the_join`` lets the scan stand in only where the
statistics show every candidate file to hold the key and version columns in
the one kind the incoming frame has them in, and that kind is one DuckDB
holds exactly.  Everywhere else the join decides, with the probe on as with
it off.
"""
from __future__ import annotations

import dataclasses
import datetime as dt
import decimal

import polars as pl
import pyarrow.parquet as pq
import pytest

from supertable import processing as proc
from supertable.processing import (
    ROWID_COL,
    STATS_SCHEMA,
    _incoming_kinds,
    _stats_rows_for_metadata,
    _the_scan_compares_as_the_join,
    _the_scan_holds,
    delete_pairs_to_list,
    resolve_overwrite_writes,
)
from supertable.storage.local_storage import LocalStorage
from supertable.utils.profiler import Profiler

T = dt.datetime(2024, 1, 1, 12)


def _table(folder, frames, before=()) -> tuple:
    """Files of one table on a local disk, as the candidates of a write, and
    the statistics describing them."""
    files, rows = [], []
    for number, frame in enumerate(frames):
        path = str(folder / f"file_{number}.parquet")
        frame.write_parquet(path, statistics=True)
        files.append((path, True, (folder / f"file_{number}.parquet").stat().st_size))
        described = _stats_rows_for_metadata(path, pq.read_metadata(path))
        if number in before:
            described = [{**row, "exact_type": None} for row in described]
        rows.extend(described)
    return files, pl.DataFrame(rows, schema=STATS_SCHEMA)


def _rows(dtype, values, first_rowid=0, **more) -> pl.DataFrame:
    keys = values.alias("k") if isinstance(values, pl.Series) else pl.Series("k", values, dtype=dtype)
    return pl.DataFrame({
        "k": keys, **more,
        ROWID_COL: pl.Series(range(first_rowid, first_rowid + len(keys)), dtype=pl.Int64),
    })


def _a_nanosecond_apart() -> pl.Series:
    """T and T + 1 ns, with a zone.  (Not through Python values, which hold microseconds.)"""
    return pl.Series(
        [1_704_110_400_000_000_000, 1_704_110_400_000_000_001], dtype=pl.Int64,
    ).cast(pl.Datetime("ns")).dt.replace_time_zone("UTC")


def _agree(incoming: pl.DataFrame, files, stats, columns=("k",)) -> bool:
    return _the_scan_compares_as_the_join(incoming, list(columns), [(f, s) for f, _o, s in files], stats)


@pytest.fixture
def probe_on(monkeypatch):
    from supertable.config.settings import settings
    monkeypatch.setattr(proc, "_get_storage", lambda: LocalStorage())
    monkeypatch.setattr(proc, "settings", dataclasses.replace(settings, SUPERTABLE_DUCKDB_WRITE_PROBE=True))


def _resolve(incoming, files, stats="not given", newer_than=None):
    profiler = Profiler()
    options = {} if isinstance(stats, str) else {"statistics": stats}
    filtered, pairs = resolve_overwrite_writes(
        incoming_df=incoming, overlapping_files=set(files), overwrite_columns=["k"],
        newer_than_col=newer_than, profiler=profiler, **options)
    return filtered, sorted(delete_pairs_to_list(pairs)), profiler.emit_counts()


# ---------------------------------------------------------------------------
# What DuckDB holds as polars does
# ---------------------------------------------------------------------------

@pytest.mark.parametrize("dtype", [
    pl.Int8, pl.Int64, pl.UInt32, pl.UInt64, pl.Float32, pl.Float64, pl.Boolean, pl.Utf8, pl.Date,
    pl.Datetime("ms"), pl.Datetime("us"), pl.Datetime("ns"), pl.Datetime("us", "UTC"),
    pl.Datetime("ms", "Europe/Budapest"), pl.Decimal(10, 2),
])
def test_a_type_the_scan_may_be_given(dtype):
    assert _the_scan_holds(dtype)


@pytest.mark.parametrize("dtype", [
    pl.Datetime("ns", "UTC"), pl.Datetime("ns", "Europe/Budapest"), pl.Time, pl.Duration("us"), pl.Binary,
    pl.Categorical, pl.Null, pl.List(pl.Int64), pl.Struct({"a": pl.Int64}),
])
def test_a_type_it_may_not(dtype):
    """Nanoseconds with a zone are cut to microseconds; a time of day and a
    duration are nanoseconds here; the rest is not compared by value alone."""
    assert not _the_scan_holds(dtype)


def test_the_kinds_of_an_incoming_frame_are_those_its_file_would_record(tmp_path):
    frame = pl.DataFrame({
        "a": pl.Series([1], dtype=pl.Int16), "b": pl.Series([T], dtype=pl.Datetime("ns", "UTC")),
        "c": ["x"], "d": pl.Series([decimal.Decimal("1.5")], dtype=pl.Decimal(10, 2)),
    })
    _files, stats = _table(tmp_path, [frame])
    recorded = {row["column_name"]: (row["physical_type"], row["logical_type"], row["exact_type"])
                for row in stats.iter_rows(named=True)}

    assert _incoming_kinds(frame, ["a", "b", "c", "d"]) == recorded
    assert _incoming_kinds(frame.clear(), ["c"]) == {"c": ("BYTE_ARRAY", "STRING", "BYTE_ARRAY STRING")}


# ---------------------------------------------------------------------------
# Where the two agree
# ---------------------------------------------------------------------------

def test_files_of_the_incoming_kind(tmp_path):
    files, stats = _table(tmp_path, [_rows(pl.Int64, [1, 2]), _rows(pl.Int64, [3], 2)])

    assert _agree(pl.DataFrame({"k": [2]}), files, stats)


@pytest.mark.parametrize("stored, incoming", [
    (pl.Int64, pl.Series([1.0])),                                   # coerced by the scan, refused by the join
    (pl.Int64, pl.Series([1], dtype=pl.Int32)),                     # another width: the join handles it
    (pl.Float32, pl.Series([1.5], dtype=pl.Float64)),
    (pl.Utf8, pl.Series([1])),
    (pl.Datetime("us"), pl.Series([T], dtype=pl.Datetime("ns"))),
    (pl.Datetime("us"), pl.Series([T], dtype=pl.Datetime("us", "UTC"))),
    (pl.Date, pl.Series([T], dtype=pl.Datetime("us"))),
    (pl.Decimal(10, 2), pl.Series([decimal.Decimal("1.5")], dtype=pl.Decimal(12, 4))),
])
def test_an_incoming_key_of_another_kind_than_the_files(tmp_path, stored, incoming):
    value = {pl.Utf8: "1", pl.Date: T.date(), pl.Datetime("us"): T, pl.Decimal(10, 2): decimal.Decimal("1.50")}.get(stored, 1)
    files, stats = _table(tmp_path, [_rows(stored, [value])])

    assert not _agree(pl.DataFrame({"k": incoming}), files, stats)


def test_files_that_do_not_agree_among_themselves(tmp_path):
    files, stats = _table(tmp_path, [_rows(pl.Int64, [16777217]), _rows(pl.Float32, [1e9], 1)])

    assert not _agree(pl.DataFrame({"k": [16777217]}), files, stats)
    assert not _agree(pl.DataFrame({"k": [16777217]}), files[:1], stats), "also when the odd file is not a candidate"


def test_a_key_the_scan_does_not_hold(tmp_path):
    zoned = pl.Series([T], dtype=pl.Datetime("ns", "UTC"))
    files, stats = _table(tmp_path, [_rows(pl.Datetime("ns", "UTC"), [T])])

    assert not _agree(pl.DataFrame({"k": zoned}), files, stats)


def test_a_version_column_counts_like_a_key(tmp_path):
    files, stats = _table(tmp_path, [_rows(pl.Int64, [1], rev=pl.Series([T], dtype=pl.Datetime("ns", "UTC")))])
    incoming = pl.DataFrame({"k": [1], "rev": pl.Series([T], dtype=pl.Datetime("ns", "UTC"))})

    assert _agree(incoming, files, stats, columns=("k",))
    assert not _agree(incoming, files, stats, columns=("k", "rev"))


def test_no_statistics_or_a_candidate_they_do_not_describe(tmp_path):
    files, stats = _table(tmp_path, [_rows(pl.Int64, [1]), _rows(pl.Int64, [2], 1)])
    incoming = pl.DataFrame({"k": [1]})

    assert not _agree(incoming, files, None)
    assert not _agree(incoming, files, stats.clear())
    assert not _agree(incoming, files, stats.filter(pl.col("file_path") == files[0][0]))
    assert _agree(incoming, files[:1], stats.filter(pl.col("file_path") == files[0][0]))


def test_a_file_that_does_not_have_the_column_does_not_disagree(tmp_path):
    """The scan reads NULL for it, and so does the join now."""
    files, stats = _table(tmp_path, [_rows(pl.Int64, [1]), pl.DataFrame({"other": [1], ROWID_COL: [5]})])

    assert _agree(pl.DataFrame({"k": [1]}), files, stats)


def test_files_described_before_the_exact_type(tmp_path, monkeypatch):
    """By the two names the statistics knew: enough for whole numbers and
    text.  Nothing is asked of the files for those."""
    asked = []
    monkeypatch.setattr(proc, "_describe_by_the_scan", lambda *a, **k: asked.append(a) or {})
    files, stats = _table(tmp_path, [_rows(pl.Int64, [1]), _rows(pl.Int64, [2], 1)], before={0})

    assert _agree(pl.DataFrame({"k": [1]}), files, stats)
    assert not _agree(pl.DataFrame({"k": [1.0]}), files, stats)
    assert asked == []


def test_a_column_named_like_a_structs_field(tmp_path):
    """The struct's field is not the key: its row is not asked."""
    frame = pl.DataFrame({"s.x": [1, 2], "s": [{"x": 1.5}, {"x": 2.5}], ROWID_COL: [0, 1]})
    files, stats = _table(tmp_path, [frame])

    assert _agree(pl.DataFrame({"s.x": [2]}), files, stats, columns=("s.x",)), (
        "a FLOAT field of that name does not make a whole-number key another kind")


# ---------------------------------------------------------------------------
# Through the resolver
# ---------------------------------------------------------------------------

def test_with_statistics_the_scan_is_used_where_the_kinds_agree(tmp_path, probe_on):
    files, stats = _table(tmp_path, [_rows(pl.Int64, [1, 2, 3]), _rows(pl.Int64, [4, 5], 3)])

    _filtered, pairs, counts = _resolve(pl.DataFrame({"k": [2, 5]}), files, stats)

    assert pairs == [(files[0][0], 1), (files[1][0], 4)]
    assert counts["probe_files"] == 2 and "overwrite_resolve_fallback" not in counts


def test_a_zoned_nanosecond_key_is_left_to_the_join(tmp_path, probe_on):
    """T and T + 1 ns: the scan took them for one key."""
    keys = _a_nanosecond_apart()
    files, stats = _table(tmp_path, [_rows(None, keys)])
    one_nanosecond_later = pl.DataFrame({"k": keys.slice(1, 1)})

    _filtered, pairs, counts = _resolve(one_nanosecond_later, files, stats)

    assert pairs == [(files[0][0], 1)], "the one row, and not the row a nanosecond before it"
    assert counts["probe_left_to_the_join"] == 1 and counts["overwrite_resolve_fallback"] == 1
    assert "probe_files" not in counts


def test_what_the_scan_did_with_it(tmp_path, probe_on):
    """Without the statistics the resolver is given the scan as before, and
    the scan matches both rows: what the gate is there for.  If this stops
    failing the engine holds such keys exactly and the type can be let in."""
    keys = _a_nanosecond_apart()
    files, _stats = _table(tmp_path, [_rows(None, keys)])

    _filtered, pairs, counts = _resolve(pl.DataFrame({"k": keys.slice(1, 1)}), files)

    assert counts.get("probe_files") == 1
    assert pairs == [], "it found no row for T + 1 ns"
    _filtered, pairs, _counts = _resolve(pl.DataFrame({"k": keys.slice(0, 1)}), files)
    assert pairs == [(files[0][0], 0), (files[0][0], 1)], "and both rows for T"


def test_files_that_disagree_are_left_to_the_join_whichever_are_candidates(tmp_path, probe_on):
    """16777217 beside a FLOAT file: compared as a FLOAT it equals 16777216."""
    files, stats = _table(tmp_path, [_rows(pl.Int64, [16777216, 16777217]), _rows(pl.Float32, [1e9], 2)])
    incoming = pl.DataFrame({"k": [16777217]})

    _filtered, pairs, counts = _resolve(incoming, files[:1], stats)

    assert pairs == [(files[0][0], 1)]
    assert counts["probe_left_to_the_join"] == 1


def test_with_the_probe_off_nothing_is_asked(tmp_path, monkeypatch):
    monkeypatch.setattr(proc, "_get_storage", lambda: LocalStorage())
    files, stats = _table(tmp_path, [_rows(pl.Int64, [1, 2])])
    asked = []
    monkeypatch.setattr(proc, "_the_scan_compares_as_the_join", lambda *a, **k: asked.append(1) or True)

    _filtered, pairs, counts = _resolve(pl.DataFrame({"k": [2]}), files, stats)

    assert pairs == [(files[0][0], 1)] and asked == []
    assert "probe_left_to_the_join" not in counts


# ---------------------------------------------------------------------------
# Files described before the exact type: what the scan tells of them
# ---------------------------------------------------------------------------
# Of a timestamp the two type names say that it is one, and of a DECIMAL
# that it is one.  Left to the join for that, every keyed write to a table
# written before the exact type lost the scan until its files were rewritten.
# The engine that scans the files is asked instead, once a file.

from supertable.processing import (
    _columns_told_by_the_scan,
    _describe_by_the_scan,
    _exact_type_told_by_the_scan,
    _exact_types,
    _kinds_told_by_the_scan,
    _with_the_kinds_the_scan_told,
    build_stats_file,
)


@pytest.fixture
def local(monkeypatch):
    monkeypatch.setattr(proc, "_get_storage", lambda: LocalStorage())


def _every_kind() -> pl.DataFrame:
    return pl.DataFrame({
        "i8": pl.Series([1], dtype=pl.Int8), "i16": pl.Series([1], dtype=pl.Int16),
        "i32": pl.Series([1], dtype=pl.Int32), "i64": pl.Series([1], dtype=pl.Int64),
        "u8": pl.Series([1], dtype=pl.UInt8), "u16": pl.Series([1], dtype=pl.UInt16),
        "u32": pl.Series([1], dtype=pl.UInt32), "u64": pl.Series([1], dtype=pl.UInt64),
        "f32": pl.Series([1.5], dtype=pl.Float32), "f64": pl.Series([1.5]), "b": pl.Series([True]),
        "s": pl.Series(["x"]), "bin": pl.Series([b"x"]), "cat": pl.Series(["x"], dtype=pl.Categorical),
        "d": pl.Series([dt.date(2024, 1, 1)]),
        "ts_ms": pl.Series([T], dtype=pl.Datetime("ms")), "ts_us": pl.Series([T], dtype=pl.Datetime("us")),
        "ts_ns": pl.Series([T], dtype=pl.Datetime("ns")),
        "tz_ms": pl.Series([T], dtype=pl.Datetime("ms", "UTC")), "tz_us": pl.Series([T], dtype=pl.Datetime("us", "UTC")),
        "tz_ns": pl.Series([T], dtype=pl.Datetime("ns", "UTC")),
        "tz_named": pl.Series([T], dtype=pl.Datetime("us")).dt.replace_time_zone("Europe/Budapest"),
        "dec": pl.Series([decimal.Decimal("1.10")], dtype=pl.Decimal(10, 2)),
        "dec9": pl.Series([decimal.Decimal("1.1")], dtype=pl.Decimal(9, 1)),
        "dec38": pl.Series([decimal.Decimal("1.10")], dtype=pl.Decimal(38, 9)),
        "dur": pl.Series([dt.timedelta(microseconds=5)]), "time": pl.Series([dt.time(1, 2, 3)]),
        "st": pl.Series([{"a": 1}]), "li": pl.Series([[1, 2]]), "after": pl.Series([7], dtype=pl.Int16),
    })


@pytest.mark.parametrize("writer", ["polars", "pyarrow"])
def test_the_scan_tells_a_column_as_the_statistics_record_it(tmp_path, local, writer):
    """The same text, to the letter, for a file of either writer: it is put
    into the statistics beside the texts made from the files' footers."""
    path = str(tmp_path / "every_kind.parquet")
    frame = _every_kind()
    if writer == "polars":
        frame.write_parquet(path)
    else:
        pq.write_table(frame.to_arrow(), path)
    md = pq.read_metadata(path)
    recorded = dict(zip([str(md.schema.column(at).path) for at in range(md.num_columns)], _exact_types(md)))

    told = _describe_by_the_scan([path])[path]

    assert set(told) == {name for name in frame.columns if name not in ("st", "li")}, "what is nested is not told"
    for name, text in told.items():
        assert text == recorded[name], name
    for name in ("ts_ms", "ts_us", "ts_ns", "tz_ms", "tz_us", "tz_ns", "tz_named", "dec", "dec9", "dec38",
                 "i8", "u64", "s", "d", "after"):
        assert told[name], name


@pytest.mark.parametrize("row, text", [
    (("INT64", None, None, None, None, "TimestampType(isAdjustedToUTC=1, unit=TimeUnit(MILLIS=<null>, "
      "MICROS=MicroSeconds(), NANOS=<null>))"), "INT64 TIMESTAMP(microseconds,utc)"),
    (("INT64", None, "TIMESTAMP_MICROS", None, None, "TimestampType(isAdjustedToUTC=0, unit=TimeUnit("
      "MILLIS=<null>, MICROS=MicroSeconds(), NANOS=<null>))"), "INT64 TIMESTAMP(microseconds,local)"),
    (("FIXED_LEN_BYTE_ARRAY", "16", "DECIMAL", 9, 38, "DecimalType(scale=9, precision=38)"),
     "FIXED_LEN_BYTE_ARRAY(16) DECIMAL(38,9)"),
    (("INT32", None, "INT_8", None, None, "IntType(bitWidth=\x08, isSigned=1)"), "INT32 INT(8,signed)"),
    (("DOUBLE", None, None, None, None, None), "DOUBLE"),
    # what is not understood to the letter is not told
    (("INT64", None, "TIMESTAMP_MICROS", None, None, None), None),               # named by a converted type alone
    (("INT64", None, None, None, None, "TimestampType(isAdjustedToUTC=true, unit=MICROS)"), None),
    (("INT64", None, None, None, None, "TimestampType(isAdjustedToUTC=1, unit=TimeUnit(MILLIS=MilliSeconds(), "
      "MICROS=MicroSeconds(), NANOS=<null>))"), None),
    (("INT64", None, "DECIMAL", 2, 10, "DecimalType(scale=3, precision=10)"), None),
    (("INT64", None, "DECIMAL", None, 10, "DecimalType(scale=2, precision=10)"), None),
    (("INT32", None, None, None, None, "IntType(bitWidth=\x08, isSigned=1)"), None),
    (("FIXED_LEN_BYTE_ARRAY", None, "DECIMAL", 2, 10, "DecimalType(scale=2, precision=10)"), None),
    (("BYTE_ARRAY", None, None, None, None, "JsonType()"), None),
    (("INT32", None, None, None, None, "NullType()"), None),
    (("VARCHAR", None, None, None, None, None), None),
    ((None, None, None, None, None, None), None),
])
def test_a_description_is_taken_to_the_letter_or_not_at_all(row, text):
    physical, length, converted, scale, precision, logical = row

    assert _exact_type_told_by_the_scan(physical, length, converted, scale, precision, logical) == text


def test_the_columns_of_a_file_are_those_of_its_schema_that_are_not_nested():
    leaf = ("INT64", None, None, None, None, None, None)
    rows = [
        ("root", None, None, 4, None, None, None, None),
        ("k",) + leaf,
        ("s", None, None, 2, None, None, None, None), ("k",) + leaf, ("x", "DOUBLE", None, None, None, None, None, None),
        ("li", None, None, 1, "LIST", None, None, "ListType()"), ("list", None, None, 1, None, None, None, None),
        ("element",) + leaf,
        ("x",) + leaf,
    ]

    assert _columns_told_by_the_scan(rows) == {"k": "INT64", "x": "INT64"}, "not the struct's k and x"
    assert _columns_told_by_the_scan(rows[:-1]) is None, "a column short"
    assert _columns_told_by_the_scan(rows + [("more",) + leaf]) is None, "a row too many"
    assert _columns_told_by_the_scan(rows[1:]) is None, "no root"
    assert _columns_told_by_the_scan([]) is None
    twice = [("root", None, None, 2, None, None, None, None), ("k",) + leaf, ("k",) + leaf]
    assert _columns_told_by_the_scan(twice) is None, "two columns of one name"


def test_a_file_whose_rows_are_not_all_together_is_not_described():
    """The order of a file's rows is its schema; rows of two files that
    alternate say nothing of either."""
    rows = [("a", 1), ("a", 2), ("b", 1), ("c", 1), ("c", 2), ("b", 2), ("d", 1)]

    assert proc._schema_rows_of_each_file(rows) == {"a": [(1,), (2,)], "c": [(1,), (2,)], "d": [(1,)]}
    assert proc._schema_rows_of_each_file([]) == {}


def _before(tmp_path, frames) -> tuple:
    return _table(tmp_path, frames, before=set(range(len(frames))))


def test_a_timestamp_described_before_is_asked_of_the_file_once(tmp_path, local, monkeypatch):
    described = []
    really = proc._describe_by_the_scan
    monkeypatch.setattr(proc, "_describe_by_the_scan",
                        lambda files, **k: described.append(sorted(files)) or really(files, **k))
    files, stats = _before(tmp_path, [_rows(pl.Datetime("us"), [T]), _rows(pl.Datetime("us"), [T], 1)])
    incoming = pl.DataFrame({"k": pl.Series([T], dtype=pl.Datetime("us"))})

    assert _agree(incoming, files, stats)
    assert described == [sorted(f for f, _o, _s in files)]
    assert _agree(incoming, files, stats) and _agree(incoming, files[:1], stats)
    assert len(described) == 1, "what a file was told to be it stays: nothing is asked again"


@pytest.mark.parametrize("stored, incoming", [
    (pl.Datetime("ms"), pl.Datetime("us")), (pl.Datetime("ns"), pl.Datetime("us")),
    (pl.Datetime("us", "UTC"), pl.Datetime("us")), (pl.Datetime("us"), pl.Datetime("us", "UTC")),
    (pl.Datetime("ns", "UTC"), pl.Datetime("us", "UTC")),
    (pl.Decimal(12, 4), pl.Decimal(10, 2)), (pl.Decimal(10, 2), pl.Decimal(12, 2)),
])
def test_a_file_described_before_that_is_of_another_kind(tmp_path, local, stored, incoming):
    """What the two names do not say, and the scan and the join disagree about."""
    files, stats = _before(tmp_path, [_rows(stored, pl.Series("k", [None], dtype=stored)),
                                      _rows(incoming, pl.Series("k", [None], dtype=incoming), 1)])
    frame = pl.DataFrame({"k": pl.Series([None], dtype=incoming)})

    assert not _agree(frame, files, stats)
    assert _agree(frame, files[1:], stats), "the file of the incoming kind alone"


@pytest.mark.parametrize("dtype", [pl.Decimal(10, 2), pl.Decimal(38, 9), pl.Datetime("ms"), pl.Datetime("ns"),
                                   pl.Datetime("us", "UTC"), pl.Datetime("ms", "Europe/Budapest")])
def test_files_described_before_that_are_of_the_incoming_kind(tmp_path, local, dtype):
    column = pl.Series("k", [None], dtype=dtype)
    files, stats = _before(tmp_path, [_rows(dtype, column), _rows(dtype, column, 1)])

    assert _agree(pl.DataFrame({"k": column}), files, stats)


def test_a_file_the_scan_cannot_describe_is_left_to_the_join(tmp_path, local, monkeypatch):
    files, stats = _before(tmp_path, [_rows(pl.Datetime("us"), [T])])
    incoming = pl.DataFrame({"k": pl.Series([T], dtype=pl.Datetime("us"))})

    monkeypatch.setattr(proc, "_describe_by_the_scan", lambda files, **k: None)       # no engine
    assert not _agree(incoming, files, stats)
    monkeypatch.setattr(proc, "_describe_by_the_scan", lambda files, **k: {})         # not understood
    assert not _agree(incoming, files, stats)
    assert proc._KINDS_TOLD_BY_THE_SCAN[files[0][0]] == {"k": None}


def test_only_files_described_before_are_asked_and_only_for_such_columns(tmp_path, local, monkeypatch):
    asked = []
    really = proc._kinds_told_by_the_scan
    monkeypatch.setattr(proc, "_kinds_told_by_the_scan",
                        lambda files, columns, **k: asked.append((sorted(files), columns)) or really(files, columns, **k))
    frames = [_rows(pl.Int64, [1], rev=pl.Series([T], dtype=pl.Datetime("us"))),
              _rows(pl.Int64, [2], 1, rev=pl.Series([T], dtype=pl.Datetime("us")))]
    files, stats = _table(tmp_path, frames, before={0})
    incoming = pl.DataFrame({"k": [1], "rev": pl.Series([T], dtype=pl.Datetime("us"))})

    assert _agree(incoming, files, stats, columns=("k", "rev"))
    assert asked == [([files[0][0]], ["rev"])]


def test_what_the_scan_told_is_put_into_the_statistics(tmp_path, local):
    frames = [_rows(pl.Datetime("us"), [T], v=[1]), _rows(pl.Datetime("us"), [T], 1, v=[2]),
              _rows(pl.Datetime("us"), [T], 2, v=[3])]
    files, stats = _table(tmp_path, frames, before={0, 1})
    one, two, three = (f for f, _o, _s in files)
    assert _kinds_told_by_the_scan([one], ["k"]) == {one: {"k": "INT64 TIMESTAMP(microseconds,local)"}}

    filled = _with_the_kinds_the_scan_told(stats)

    assert filled.columns == stats.columns and filled.height == stats.height
    assert filled.drop("exact_type").equals(stats.drop("exact_type")), "nothing else of a row, and no row moved"
    exact = {(row["file_path"], row["column_name"]): row["exact_type"] for row in filled.iter_rows(named=True)}
    assert exact[(one, "k")] == "INT64 TIMESTAMP(microseconds,local)"
    assert exact[(one, "v")] is None, "what was not asked for is not filled in"
    assert exact[(two, "k")] is None, "nor a file that was not asked"
    assert exact[(three, "k")] == "INT64 TIMESTAMP(microseconds,local)", "what the file's footer said stays"
    assert not proc._KINDS_TO_RECORD, "it waits no longer"
    assert _with_the_kinds_the_scan_told(filled) is filled


def test_what_was_told_of_another_tables_file_goes_on_waiting(tmp_path, local):
    files, stats = _before(tmp_path, [_rows(pl.Datetime("us"), [T])])
    proc._KINDS_TO_RECORD["another/table/file.parquet"] = {"k": "INT64"}

    assert _with_the_kinds_the_scan_told(stats) is stats
    assert list(proc._KINDS_TO_RECORD) == ["another/table/file.parquet"]


def test_a_text_that_does_not_fit_the_row_is_not_filled_in(tmp_path, local):
    """The row and the text are of one file, read at two times by two
    readers: where they do not agree nothing is recorded."""
    files, stats = _before(tmp_path, [_rows(pl.Datetime("us"), [T])])
    proc._KINDS_TO_RECORD[files[0][0]] = {"k": "INT32 DATE"}

    assert _with_the_kinds_the_scan_told(stats)["exact_type"].to_list() == [None]


def test_a_name_that_is_in_a_file_twice_is_not_filled_in(tmp_path, local):
    """A column ``"s.x"`` and the field ``x`` of a struct ``s``: two rows of
    one name, and the text is the column's alone."""
    frame = pl.DataFrame({"s.x": pl.Series([T], dtype=pl.Datetime("us")), "s": [{"x": T}], ROWID_COL: [0]})
    files, stats = _before(tmp_path, [frame])
    assert _kinds_told_by_the_scan([files[0][0]], ["s.x"])[files[0][0]] == {
        "s.x": "INT64 TIMESTAMP(microseconds,local)"}

    assert _with_the_kinds_the_scan_told(stats)["exact_type"].to_list() == [None, None]


def test_the_statistics_file_a_write_builds_holds_what_the_scan_told(tmp_path, local):
    files, stats = _before(tmp_path, [_rows(pl.Datetime("us"), [T]), _rows(pl.Datetime("us"), [T], 1)])
    previous = str(tmp_path / "stats" / "previous.parquet")
    (tmp_path / "stats").mkdir()
    stats.write_parquet(previous)
    assert _agree(pl.DataFrame({"k": pl.Series([T], dtype=pl.Datetime("us"))}), files, stats)
    new_file, new_rows = _table(tmp_path / "stats", [_rows(pl.Datetime("us"), [T], 2)])

    path, combined = build_stats_file(str(tmp_path / "stats"), previous, new_rows, set(), 1)

    written = pl.read_parquet(path)
    assert written.equals(combined)
    assert written["exact_type"].to_list() == ["INT64 TIMESTAMP(microseconds,local)"] * 3
    # a process that has not met the files finds them described, and asks nothing
    proc._KINDS_TOLD_BY_THE_SCAN.clear()
    assert not proc._KINDS_TO_RECORD


def test_through_the_resolver_a_table_written_before_keeps_the_scan(tmp_path, probe_on):
    """An upsert with ``newer_than`` on a timestamp, every file described
    before the exact type: the scan, and the rows the join finds."""
    at = pl.Series([T, T], dtype=pl.Datetime("us"))
    files, stats = _before(tmp_path, [_rows(pl.Int64, [1, 2], rev=at), _rows(pl.Int64, [3, 4], 2, rev=at)])
    incoming = pl.DataFrame({"k": [2, 3], "rev": pl.Series([T + dt.timedelta(seconds=1), T], dtype=pl.Datetime("us"))})

    filtered, pairs, counts = _resolve(incoming, files, stats, newer_than="rev")

    assert filtered["k"].to_list() == [2] and pairs == [(files[0][0], 1)]
    assert counts["probe_files"] == 2 and counts["probe_files_described"] == 2
    assert "probe_left_to_the_join" not in counts
    _filtered, _pairs, counts = _resolve(incoming, files, stats, newer_than="rev")
    assert "probe_files_described" not in counts and counts["probe_files"] == 2


def test_through_the_resolver_a_file_of_another_unit_is_left_to_the_join(tmp_path, probe_on):
    files, stats = _before(tmp_path, [
        _rows(pl.Int64, [1], rev=pl.Series([T], dtype=pl.Datetime("ms"))),
        _rows(pl.Int64, [2], 1, rev=pl.Series([T], dtype=pl.Datetime("us")))])
    incoming = pl.DataFrame({"k": [1, 2], "rev": pl.Series([T + dt.timedelta(microseconds=500), T], dtype=pl.Datetime("us"))})

    filtered, pairs, counts = _resolve(incoming, files, stats, newer_than="rev")

    assert filtered["k"].to_list() == [1], "newer by half a millisecond"
    assert pairs == [(files[0][0], 0)]
    assert counts["probe_left_to_the_join"] == 1 and "probe_files" not in counts


# ---------------------------------------------------------------------------
# What the pruning met is what is asked here
# ---------------------------------------------------------------------------

from supertable.processing import probe_ranges_from_df, prune_overlapping_files_by_stats


def _seen_by_the_pruning(files, stats, incoming: pl.DataFrame, keys, version=None) -> dict:
    seen: dict = {}
    prune_overlapping_files_by_stats(
        set(files), stats, probe_ranges_from_df(incoming, keys),
        incoming_types={key: incoming.schema[key] for key in keys},
        also_walk=[version] if version else None, kinds_out=seen)
    return seen


@pytest.mark.parametrize("stored, incoming", [
    (pl.Int64, pl.Int64), (pl.Int64, pl.Int8), (pl.Datetime("us"), pl.Datetime("us")),
    (pl.Datetime("us"), pl.Datetime("ns")), (pl.Datetime("us", "UTC"), pl.Datetime("us")), (pl.Utf8, pl.Utf8),
])
@pytest.mark.parametrize("before", [(), (0,), (0, 1)])
def test_the_answer_is_the_same_from_what_the_pruning_met(tmp_path, local, stored, incoming, before):
    """The pruning walks the rows of the key and version columns and says
    what kinds it met; asked from that, or from the statistics once more,
    the answer is one."""
    def version(dtype) -> pl.Series:
        value = T if isinstance(dtype, pl.Datetime) else ("x" if dtype == pl.Utf8 else 5)
        return pl.Series("rev", [value], dtype=dtype)

    at = version(stored)
    files, stats = _table(tmp_path, [_rows(pl.Int64, [1, 2], rev=pl.concat([at, at])),
                                     _rows(pl.Int64, [3], 2, rev=at)], before=set(before))
    frame = pl.DataFrame({"k": [2], "rev": version(incoming)})
    seen = _seen_by_the_pruning(files, stats, frame, ["k"], version="rev")
    assert set(seen) == {"k", "rev"} and all(seen.values())
    candidates = [(f, s) for f, _o, s in files]

    plain = _the_scan_compares_as_the_join(frame, ["k", "rev"], candidates, stats)
    proc._KINDS_TOLD_BY_THE_SCAN.clear()
    assert _the_scan_compares_as_the_join(frame, ["k", "rev"], candidates, stats, kinds_seen=seen) is plain
    assert plain is (stored == incoming)


def test_what_the_pruning_met_is_not_used_for_a_column_it_did_not_walk(tmp_path, local):
    files, stats = _table(tmp_path, [_rows(pl.Int64, [1], rev=pl.Series([T], dtype=pl.Datetime("ns", "UTC")))])
    frame = pl.DataFrame({"k": [1], "rev": pl.Series([T], dtype=pl.Datetime("ns", "UTC"))})
    seen = _seen_by_the_pruning(files, stats, frame, ["k"])
    assert set(seen) == {"k"}
    candidates = [(f, s) for f, _o, s in files]

    assert _the_scan_compares_as_the_join(frame, ["k"], candidates, stats, kinds_seen=seen)
    assert not _the_scan_compares_as_the_join(frame, ["k", "rev"], candidates, stats, kinds_seen=seen), (
        "the version column was not walked: the statistics are asked, and it is a type the scan does not hold")
    # and for one it does hold, the statistics that are asked say yes
    files, stats = _table(tmp_path, [_rows(pl.Int64, [1], rev=pl.Series([T], dtype=pl.Datetime("us")))])
    frame = pl.DataFrame({"k": [1], "rev": pl.Series([T], dtype=pl.Datetime("us"))})
    seen = _seen_by_the_pruning(files, stats, frame, ["k"])
    assert _the_scan_compares_as_the_join(frame, ["k", "rev"], [(f, s) for f, _o, s in files], stats, kinds_seen=seen)


def test_the_pruning_says_nothing_when_it_walks_nothing(tmp_path, local):
    """Keys it has no range for: it returns before the rows are walked."""
    files, stats = _table(tmp_path, [_rows(pl.Int64, [1])])
    with_a_null = pl.DataFrame({"k": pl.Series([None], dtype=pl.Int64)})

    assert _seen_by_the_pruning(files, stats, with_a_null, ["k"]) == {}


def test_a_column_no_file_has_is_met_as_nothing(tmp_path, local):
    files, stats = _table(tmp_path, [_rows(pl.Int64, [1])])
    frame = pl.DataFrame({"k": [1], "rev": pl.Series([T], dtype=pl.Datetime("us"))})
    seen = _seen_by_the_pruning(files, stats, frame, ["k"], version="rev")
    assert seen["rev"] == set()

    assert _the_scan_compares_as_the_join(frame, ["k", "rev"], [(f, s) for f, _o, s in files], stats, kinds_seen=seen)
