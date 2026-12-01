"""
The statistics record what a column is exactly, and a pruned read uses it.

A reader of several files gives a column one type that all of them can be read
as.  A read that is handed fewer files has to be handed files that show it the
same types, and the statistics have to tell the types apart for that.  They
recorded a column's physical type and the name of its logical type, which are
the same for

    a whole number of 8 and of 16 bits, signed or not      INT32 / INT
    a timestamp in any unit, with a zone or without        INT64 / TIMESTAMP
    a decimal of any precision and scale                   INT64 / DECIMAL
    the field ``a`` of a struct ``s`` and a column "s.a"   the name ``s.a``

so files that differed only in that were taken to agree, and a pruned read
gave such a column another type than a read of every file: ``TINYINT`` where
the table's column is ``SMALLINT``, a timestamp without its zone, a
``DECIMAL(10,2)`` for a ``DECIMAL(12,4)``.  No row was lost by it.

The artifact has one more column for it, ``exact_type``, added last.  A row
written before it holds nothing there and is read as it was read before; a
row that has it is compared by it.  The oracle for what a reader makes of
several files is DuckDB reading real Parquet.
"""
from __future__ import annotations

import datetime as dt
import decimal
import io
import itertools

import duckdb
import polars as pl
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from supertable import processing
from supertable.processing import (
    STATS_SCHEMA,
    _exact_types,
    _kinds_shown,
    _stats_rows_for_metadata,
    build_stats_file,
    extract_stats_rows,
    order_files_by_stats,
    prune_files_by_predicates,
)
from supertable.storage.local_storage import LocalStorage
from supertable.utils.sql_parser import SQLParser

SUPER = "maindb"
MOMENT = dt.datetime(2024, 1, 1, 10)
BEFORE = [name for name in STATS_SCHEMA if name != "exact_type"]     # the artifact's columns up to 3.5.9


def _footer(frame: pl.DataFrame, **options):
    buffer = io.BytesIO()
    frame.write_parquet(buffer, statistics=True, **options)
    buffer.seek(0)
    return pq.read_metadata(buffer)


def _exact(frame: pl.DataFrame, **options) -> dict:
    """``column_name -> exact_type`` of a file polars wrote, as the library writes them."""
    rows = _stats_rows_for_metadata("f.parquet", _footer(frame, **options))
    return {row["column_name"]: row["exact_type"] for row in rows}


# ---------------------------------------------------------------------------
# What is recorded
# ---------------------------------------------------------------------------

KINDS = [
    (pl.Int8, [1], "INT32 INT(8,signed)"),
    (pl.Int16, [1], "INT32 INT(16,signed)"),
    (pl.Int32, [1], "INT32"),
    (pl.Int64, [1], "INT64"),
    (pl.UInt8, [1], "INT32 INT(8,unsigned)"),
    (pl.UInt16, [1], "INT32 INT(16,unsigned)"),
    (pl.UInt32, [1], "INT32 INT(32,unsigned)"),
    (pl.UInt64, [1], "INT64 INT(64,unsigned)"),
    (pl.Float32, [1.5], "FLOAT"),
    (pl.Float64, [1.5], "DOUBLE"),
    (pl.Boolean, [True], "BOOLEAN"),
    (pl.Utf8, ["a"], "BYTE_ARRAY STRING"),
    (pl.Binary, [b"a"], "BYTE_ARRAY"),
    (pl.Date, [dt.date(2024, 1, 1)], "INT32 DATE"),
    (pl.Datetime("ms"), [MOMENT], "INT64 TIMESTAMP(milliseconds,local)"),
    (pl.Datetime("us"), [MOMENT], "INT64 TIMESTAMP(microseconds,local)"),
    (pl.Datetime("ns"), [MOMENT], "INT64 TIMESTAMP(nanoseconds,local)"),
    (pl.Datetime("ms", "UTC"), [MOMENT], "INT64 TIMESTAMP(milliseconds,utc)"),
    (pl.Datetime("us", "UTC"), [MOMENT], "INT64 TIMESTAMP(microseconds,utc)"),
    (pl.Datetime("ns", "UTC"), [MOMENT], "INT64 TIMESTAMP(nanoseconds,utc)"),
    # the zone a writer names is not in the file's schema: every zone is "utc" there
    (pl.Datetime("us", "Europe/Budapest"), [MOMENT], "INT64 TIMESTAMP(microseconds,utc)"),
    (pl.Time, [dt.time(1, 2, 3)], "INT64 TIME(nanoseconds,local)"),
    (pl.Decimal(10, 2), [decimal.Decimal("1.10")], "INT64 DECIMAL(10,2)"),
    (pl.Decimal(12, 4), [decimal.Decimal("1.1000")], "INT64 DECIMAL(12,4)"),
    (pl.Decimal(38, 9), [decimal.Decimal("1.1")], "FIXED_LEN_BYTE_ARRAY(16) DECIMAL(38,9)"),
]


@pytest.mark.parametrize("dtype, values, expected", KINDS, ids=[str(kind[0]) for kind in KINDS])
def test_a_column_is_recorded_as_what_the_file_says_it_is(dtype, values, expected):
    assert _exact(pl.DataFrame({"c": pl.Series(values, dtype=dtype)})) == {"c": expected}


def test_no_two_kinds_a_reader_tells_apart_have_the_same_text(tmp_path):
    """Whatever DuckDB reads as two types is recorded as two texts.  (The other
    way round does not hold and need not: a file's schema says more than the
    reader makes of it.)"""
    con = duckdb.connect()
    read_as, text_of = {}, {}
    for number, (dtype, values, expected) in enumerate(KINDS):
        path = str(tmp_path / f"{number}.parquet")
        pl.DataFrame({"c": pl.Series(values, dtype=dtype)}).write_parquet(path)
        read_as[number] = con.execute(f"SELECT typeof(c) FROM parquet_scan('{path}')").fetchone()[0]
        text_of[number] = expected
    for a, b in itertools.combinations(read_as, 2):
        if read_as[a] != read_as[b]:
            assert text_of[a] != text_of[b], (read_as[a], read_as[b])


def test_a_nested_field_says_where_it_sits():
    found = _exact(pl.DataFrame({
        "s": [{"a": 1, "b": "x"}],
        "tags": [[1, 2]],
        "deep": [{"x": {"y": [1]}, "z.w": 1}],
        "k": [1],
    }))

    assert found == {
        "s.a": 'INT64 in ["s","a"]',
        "s.b": 'BYTE_ARRAY STRING in ["s","b"]',
        "tags.list.element": 'INT64 in ["tags",0]',
        "deep.x.y.list.element": 'INT64 in ["deep","x","y",0]',
        "deep.z.w": 'INT64 in ["deep","z.w"]',
        "k": "INT64",
    }


def test_a_structs_field_and_a_column_with_a_dot_in_its_name_are_told_apart():
    """The statistics name both ``s.a``."""
    field = _exact(pl.DataFrame({"s": [{"a": 1}]}))
    column = _exact(pl.DataFrame({"s.a": [1]}))

    assert list(field) == list(column) == ["s.a"]
    assert field["s.a"] == 'INT64 in ["s","a"]' and column["s.a"] == "INT64"


def test_a_field_named_with_a_dot_and_a_struct_inside_a_struct_are_told_apart():
    one = _exact(pl.DataFrame({"s": [{"a.b": 1}]}))
    other = _exact(pl.DataFrame({"s": [{"a": {"b": 1}}]}))

    assert list(one) == list(other) == ["s.a.b"]
    assert one["s.a.b"] == 'INT64 in ["s","a.b"]' and other["s.a.b"] == 'INT64 in ["s","a","b"]'


def test_a_map_and_a_list_of_a_fixed_size_from_another_writer():
    table = pa.table({
        "m": pa.array([[("a", 1)]], pa.map_(pa.string(), pa.int32())),
        "pair": pa.array([[1, 2]], pa.list_(pa.int8(), 2)),
        "id": pa.array([b"0123456789abcdef"], pa.binary(16)),
        "at": pa.array([MOMENT], pa.timestamp("s")),
        "t": pa.array([1], pa.time32("ms")),
    })
    buffer = io.BytesIO()
    pq.write_table(table, buffer)
    buffer.seek(0)

    rows = _stats_rows_for_metadata("f.parquet", pq.read_metadata(buffer))

    assert {row["column_name"]: row["exact_type"] for row in rows} == {
        "m.key_value.key": 'BYTE_ARRAY STRING in ["m",1]',
        "m.key_value.value": 'INT32 in ["m",2]',
        "pair.list.element": 'INT32 INT(8,signed) in ["pair",0]',
        "id": "FIXED_LEN_BYTE_ARRAY(16)",
        "at": "INT64 TIMESTAMP(milliseconds,local)",      # Parquet has no seconds
        "t": "INT32 TIME(milliseconds,local)",
    }


def _by_pyarrow(frame: pl.DataFrame) -> dict:
    buffer = io.BytesIO()
    pq.write_table(frame.to_arrow(), buffer)
    buffer.seek(0)
    return {row["column_name"]: row["exact_type"]
            for row in _stats_rows_for_metadata("f.parquet", pq.read_metadata(buffer))}


def test_the_same_schema_is_the_same_text_whoever_wrote_the_file():
    """Files that agree must not be taken to differ because another library
    wrote one of them: the text is made from the schema's numbers and names,
    not from the types a library prints (the two here print a text column as
    ``large_string`` and as ``string``)."""
    frame = pl.DataFrame({
        "a": pl.Series([1], dtype=pl.Int16), "b": pl.Series([MOMENT], dtype=pl.Datetime("us", "UTC")),
        "d": ["x"], "e": [1.5], "s": [{"f": [1]}],
    })

    assert _exact(frame) == _by_pyarrow(frame)


def test_another_schema_for_the_same_values_is_another_text():
    """A DECIMAL(10,2) is eight bytes to one writer and five to the other.
    The two files differ in their physical type, which the statistics told
    apart before the column too."""
    frame = pl.DataFrame({"c": pl.Series([decimal.Decimal("1.10")], dtype=pl.Decimal(10, 2))})

    assert _exact(frame) == {"c": "INT64 DECIMAL(10,2)"}
    assert _by_pyarrow(frame) == {"c": "FIXED_LEN_BYTE_ARRAY(5) DECIMAL(10,2)"}


def test_every_row_group_of_a_file_says_the_same():
    frame = pl.DataFrame({"k": pl.Series([1, 2, 3], dtype=pl.Int16), "s": [{"a": 1}, {"a": 2}, {"a": 3}]})

    rows = _stats_rows_for_metadata("f.parquet", _footer(frame, row_group_size=1))

    assert sorted({row["row_group_id"] for row in rows}) == [0, 1, 2]
    for name, expected in (("k", "INT32 INT(16,signed)"), ("s.a", 'INT64 in ["s","a"]')):
        assert [row["exact_type"] for row in rows if row["column_name"] == name] == [expected] * 3


def test_the_system_columns_are_left_out_and_the_others_keep_their_own():
    """The texts are found by a column's place in the file; the rows of the
    system columns are not written, and the places of the others stay."""
    frame = pl.DataFrame({
        "a": pl.Series([1], dtype=pl.Int8), "__rowid__": [7],
        "b": pl.Series([1], dtype=pl.UInt16), "__timestamp__": [MOMENT], "c": ["x"],
    })

    assert _exact(frame) == {"a": "INT32 INT(8,signed)", "b": "INT32 INT(16,unsigned)", "c": "BYTE_ARRAY STRING"}


def test_a_schema_that_is_not_understood_leaves_the_text_empty_and_the_rows_whole(monkeypatch):
    """Then the file is read as one written before the column."""
    frame = pl.DataFrame({"k": [1, 2], "s": [{"a": 1}, {"a": 2}]})
    whole = _stats_rows_for_metadata("f.parquet", _footer(frame))

    def one_leaf_too_many(arrow_type, steps, out):
        out.extend([steps, steps])
    monkeypatch.setattr(processing, "_steps_to_leaves", one_leaf_too_many)
    counted = _stats_rows_for_metadata("f.parquet", _footer(frame))

    def raising(arrow_type, steps, out):
        raise RuntimeError("a type from the future")
    monkeypatch.setattr(processing, "_steps_to_leaves", raising)
    raised = _stats_rows_for_metadata("f.parquet", _footer(frame))

    for rows in (counted, raised):
        assert [row["exact_type"] for row in rows] == [None, None]
        assert [{**row, "exact_type": None} for row in whole] == rows


def test_leaves_that_are_not_where_the_schema_puts_them_leave_the_text_empty(monkeypatch):
    """The nesting is matched with the leaves by their names too."""
    frame = pl.DataFrame({"s": [{"a": 1}], "k": [1]})

    def another_name(arrow_type, steps, out):
        out.append(("renamed",) if steps == ("k",) else steps + ("a",))
    monkeypatch.setattr(processing, "_steps_to_leaves", another_name)

    assert _exact_types(_footer(frame)) == [None, None]


def test_a_leaf_the_schema_as_a_whole_does_not_show_leaves_the_text_empty(monkeypatch):
    """Fewer leaves than the file has columns: none of them is trusted."""
    frame = pl.DataFrame({"a": [1], "b": [2], "c": [3]})

    def without_the_last(arrow_type, steps, out):
        if steps != ("c",):
            out.append(steps)
    monkeypatch.setattr(processing, "_steps_to_leaves", without_the_last)

    assert _exact_types(_footer(frame)) == [None, None, None]


def test_one_leaf_that_cannot_be_told_leaves_the_others_theirs(monkeypatch):
    frame = pl.DataFrame({"a": pl.Series([1], dtype=pl.Int8), "b": ["x"]})
    real = processing._exact_leaf_type
    monkeypatch.setattr(processing, "_exact_leaf_type",
                        lambda column: None if column.path == "a" else real(column))

    assert _exact_types(_footer(frame)) == [None, "BYTE_ARRAY STRING"]


# ---------------------------------------------------------------------------
# The artifact before the column, and a library before it
# ---------------------------------------------------------------------------

@pytest.fixture
def storage(tmp_path, monkeypatch):
    monkeypatch.setattr(processing, "_get_storage", lambda: LocalStorage())
    processing._STATS_CACHE.clear()
    yield tmp_path
    processing._STATS_CACHE.clear()


def _data_file(folder, name: str, frame: pl.DataFrame) -> str:
    (folder / "data").mkdir(exist_ok=True)
    path = str(folder / "data" / name)
    frame.write_parquet(path, statistics=True)
    return path


def test_the_column_is_the_last_and_the_others_are_where_they_were():
    assert list(STATS_SCHEMA)[-1] == "exact_type" and STATS_SCHEMA["exact_type"] == pl.Utf8
    assert list(STATS_SCHEMA)[:-1] == BEFORE


def test_an_artifact_from_before_is_carried_forward_with_the_column_empty(storage):
    old = _data_file(storage, "old.parquet", pl.DataFrame({"k": pl.Series([1], dtype=pl.Int8)}))
    new = _data_file(storage, "new.parquet", pl.DataFrame({"k": pl.Series([2], dtype=pl.Int16)}))
    (storage / "stats").mkdir()
    before = str(storage / "stats" / "before.parquet")
    extract_stats_rows([old]).select(BEFORE).write_parquet(before)
    assert "exact_type" not in pl.read_parquet(before).columns

    path, frame = build_stats_file(str(storage / "stats"), before, extract_stats_rows([new]), None, 1)

    written = pl.read_parquet(path)
    assert list(written.columns) == list(STATS_SCHEMA) and written.schema["exact_type"] == pl.Utf8
    assert dict(zip(written["file_path"], written["exact_type"])) == {old: None, new: "INT32 INT(16,signed)"}
    assert frame.equals(written)
    # everything else about the old file's row is what the old artifact said
    assert written.filter(pl.col("file_path") == old).select(BEFORE).equals(pl.read_parquet(before))


def test_an_artifact_from_before_that_only_loses_files_gets_the_column_too(storage):
    files = [_data_file(storage, f"{n}.parquet", pl.DataFrame({"k": [n]})) for n in range(3)]
    (storage / "stats").mkdir()
    before = str(storage / "stats" / "before.parquet")
    extract_stats_rows(files).select(BEFORE).write_parquet(before)

    path, frame = build_stats_file(str(storage / "stats"), before, None, {files[1]}, 1)

    assert list(frame.columns) == list(STATS_SCHEMA)
    assert frame["file_path"].to_list() == [files[0], files[2]] and frame["exact_type"].to_list() == [None, None]


def test_a_library_from_before_reads_an_artifact_with_the_column(storage):
    """It asks for its own columns by name (``_conform_stats_schema`` selects
    them), finds them, and writes them on without this one: the files it
    carries forward are then described as before the column."""
    files = [_data_file(storage, f"{n}.parquet", pl.DataFrame({"k": pl.Series([n], dtype=pl.Int8)})) for n in range(2)]
    path, _ = build_stats_file(str(storage / "stats"), None, extract_stats_rows(files), None, 1)

    as_before = pl.read_parquet(path).select(BEFORE)

    assert as_before.equals(extract_stats_rows(files).select(BEFORE))
    assert [str(as_before.schema[name]) for name in BEFORE] == [str(STATS_SCHEMA[name]) for name in BEFORE]


# ---------------------------------------------------------------------------
# A pruned read is handed files that show the types of all
# ---------------------------------------------------------------------------

class _Files:
    """Parquet files with one row of ``k`` each (1, 2, ...) and a column ``v``,
    and the statistics describing them."""

    def __init__(self, folder, columns, before=(), name="v"):
        self.paths = []
        for number, column in enumerate(columns):
            path = str(folder / f"file_{number}.parquet")
            frame = column if isinstance(column, pl.DataFrame) else pl.DataFrame({"k": [number + 1], name: column})
            frame.write_parquet(path, statistics=True)
            self.paths.append(path)
        rows = []
        for number, path in enumerate(self.paths):
            described = _stats_rows_for_metadata(path, pq.read_metadata(path))
            if number in before:                      # described before the column
                described = [{**row, "exact_type": None} for row in described]
            rows.extend(described)
        self.stats = pl.DataFrame(rows, schema=STATS_SCHEMA)

    def kept(self, where: str, stats=None) -> list:
        query = f"SELECT * FROM t WHERE {where}"
        occurrences = SQLParser(SUPER, query, "duckdb").get_predicate_constraints().get((SUPER, "t"))
        kept = prune_files_by_predicates(self.paths, self.stats if stats is None else stats, occurrences)
        return [self.paths.index(path) for path in kept]

    def read(self, where: str, files: list):
        """Columns, their types and the rows of a read of *files*, as the
        library reads them."""
        listed = "[" + ", ".join(f"'{self.paths[n]}'" for n in files) + "]"
        con = duckdb.connect()
        try:
            relation = con.sql(
                f"SELECT * FROM parquet_scan({listed}, union_by_name=TRUE, HIVE_PARTITIONING=FALSE) AS t "
                f"WHERE {where}")
            return relation.columns, [str(t) for t in relation.types], sorted(relation.fetchall(), key=repr)
        finally:
            con.close()

    def same_both_ways(self, where: str) -> list:
        kept = self.kept(where)
        assert self.read(where, kept) == self.read(where, list(range(len(self.paths)))), where
        return kept


def _of(dtype, value) -> pl.Series:
    return pl.Series([value], dtype=dtype)


#: Files that differ only in what the two type names do not say, and the type
#: a reader of all of them gives the column.
DIFFERING = {
    "the width of a whole number": ([_of(pl.Int8, 1), _of(pl.Int16, 300), _of(pl.Int8, 3)], "SMALLINT"),
    "its sign": ([_of(pl.Int8, -1), _of(pl.UInt8, 200), _of(pl.Int8, 3)], "SMALLINT"),
    "sign and width": ([_of(pl.UInt16, 1), _of(pl.Int8, -2), _of(pl.UInt16, 3)], "INTEGER"),
    "the unit of a timestamp": (
        [_of(pl.Datetime("us"), MOMENT), _of(pl.Datetime("ns"), MOMENT), _of(pl.Datetime("us"), MOMENT)],
        "TIMESTAMP_NS"),
    "its zone": (
        [_of(pl.Datetime("us"), MOMENT), _of(pl.Datetime("us", "UTC"), MOMENT), _of(pl.Datetime("us"), MOMENT)],
        "TIMESTAMP WITH TIME ZONE"),
    "the precision of a decimal": (
        [_of(pl.Decimal(10, 2), decimal.Decimal("1.10")), _of(pl.Decimal(12, 4), decimal.Decimal("2.2000")),
         _of(pl.Decimal(10, 2), decimal.Decimal("3.30"))], "DECIMAL(12,4)"),
    "what a list holds": (
        [_of(pl.List(pl.Int8), [1]), _of(pl.List(pl.Int16), [300]), _of(pl.List(pl.Int8), [3])], "SMALLINT[]"),
    "what a struct's field is": (
        [_of(pl.Struct({"a": pl.Int8}), {"a": 1}), _of(pl.Struct({"a": pl.Int16}), {"a": 300}),
         _of(pl.Struct({"a": pl.Int8}), {"a": 3})], "STRUCT(a SMALLINT)"),
}
WHERES = ["k = 1", "k = 2", "k = 3", "k > 1", "k < 3", "k IN (1, 3)", "k = 99", "k BETWEEN 2 AND 3"]


@pytest.mark.parametrize("table", sorted(DIFFERING))
def test_a_pruned_read_gives_the_column_the_type_a_read_of_every_file_does(tmp_path, table):
    columns, read_as = DIFFERING[table]
    files = _Files(tmp_path, columns)
    everything = list(range(len(files.paths)))
    assert files.read("TRUE", everything)[1] == ["BIGINT", read_as]

    for where in WHERES:
        kept = files.same_both_ways(where)
        assert files.read(where, kept)[1] == ["BIGINT", read_as], where

    assert files.kept("k = 1") == [0, 1], "the file of the other kind is read for its type"
    assert files.kept("k = 2") == [0, 1], "and one of the first kind beside it"
    assert files.kept("k = 3") == [1, 2]


@pytest.mark.parametrize("table", sorted(DIFFERING))
def test_it_did_not_while_the_files_were_told_apart_by_two_names(tmp_path, table):
    """The same tables described as before the column: the file that holds
    the rows and no other, and with it the type of that file alone.  This is
    what a table keeps doing whose files were all described before."""
    columns, read_as = DIFFERING[table]
    files = _Files(tmp_path, columns, before={0, 1, 2})

    assert files.kept("k = 1") == [0] and files.kept("k = 2") == [1] and files.kept("k = 3") == [2]
    assert files.read("k = 1", [0])[1] != ["BIGINT", read_as]
    for where in WHERES:                                   # and no row is lost by it
        assert ([row[0] for row in files.read(where, files.kept(where))[2]]
                == [row[0] for row in files.read(where, [0, 1, 2])[2]])


def test_files_that_agree_exactly_are_pruned_as_before(tmp_path):
    files = _Files(tmp_path, [_of(pl.Int16, n) for n in range(5)])

    assert files.kept("k = 2") == [1] and files.kept("k > 3") == [3, 4]
    assert files.kept("k = 99") == [0], "nothing matches: one file, for its columns"


def test_a_column_named_with_a_dot_beside_a_struct_of_that_name(tmp_path):
    """Two columns to a reader (``s`` and ``"s.a"``), one name to the
    statistics."""
    files = _Files(tmp_path, [
        pl.DataFrame({"k": [1], "s": [{"a": 1}]}), pl.DataFrame({"k": [2], "s.a": [2]}),
        pl.DataFrame({"k": [3], "s": [{"a": 3}]}),
    ])

    for where in WHERES:
        files.same_both_ways(where)
    assert files.kept("k = 1") == [0, 1] and files.kept("k = 2") == [0, 1]
    assert files.read("k = 1", [0, 1])[0] == ["k", "s", "s.a"]


# ---------------------------------------------------------------------------
# Files described before the column, among files described with it
# ---------------------------------------------------------------------------

def test_a_file_described_before_is_taken_to_agree_with_the_others(tmp_path):
    """As every file was.  A table is not read differently while its files
    are described one write after another: no file is added back for a type
    that is the same in all of them."""
    files = _Files(tmp_path, [_of(pl.Int16, n) for n in range(6)], before={0, 1, 2})

    for number in range(6):
        assert files.kept(f"k = {number + 1}") == [number]
    assert files.kept("k > 4") == [4, 5] and files.kept("k < 3") == [0, 1]
    for where in WHERES:
        files.same_both_ways(where)


def test_and_with_the_one_kind_the_others_record_whatever_it_is_itself(tmp_path):
    """The file from before is of 8 bits and those after it of 16: it is taken
    to agree, as before, and a read of it alone is as before (``TINYINT``)."""
    files = _Files(tmp_path, [_of(pl.Int8, 1), _of(pl.Int16, 300), _of(pl.Int16, 301)], before={0})

    assert files.kept("k = 1") == [0]
    assert files.read("k = 1", [0])[1] == ["BIGINT", "TINYINT"]
    assert files.read("k = 1", [0])[2] == files.read("k = 1", [0, 1, 2])[2]


def test_where_the_others_record_two_kinds_all_are_shown(tmp_path):
    """Then the file from before agrees with one of them at most, and what is
    recorded is used.  Its own kind is not known, which makes three: a read
    is handed the first file of each, in the order a read of all meets
    them."""
    files = _Files(tmp_path, [_of(pl.Int8, 1), _of(pl.Int8, 2), _of(pl.Int16, 300), _of(pl.Int8, 4)],
                   before={0})

    assert files.kept("k = 2") == [0, 1, 2]
    assert files.kept("k = 3") == [0, 1, 2]
    assert files.kept("k = 4") == [0, 1, 2, 3]
    for where in WHERES + ["k = 4"]:
        files.same_both_ways(where)


def test_a_file_described_before_is_not_taken_for_one_with_a_struct(tmp_path):
    """Its column is named ``s.a``, and so is the field of the newer files'
    struct to the statistics.  Given their exact type it was a file with the
    struct: left out of a read as showing nothing new, and the read then had
    no column ``"s.a"`` (a query that names it failed in the engine)."""
    files = _Files(tmp_path, [
        pl.DataFrame({"k": [1], "s.a": [1]}),
        pl.DataFrame({"k": [2], "s": [{"a": 2}]}), pl.DataFrame({"k": [3], "s": [{"a": 3}]}),
    ], before={0})

    for where in WHERES:
        files.same_both_ways(where)
    assert files.kept("k = 2") == [0, 1], "the file from before is read for its column"
    assert files.read("k = 2", [0, 1])[0] == ["k", "s.a", "s"]


def test_nor_one_with_a_struct_for_one_with_a_column_of_that_name(tmp_path):
    files = _Files(tmp_path, [
        pl.DataFrame({"k": [1], "s": [{"a": 1}]}),
        pl.DataFrame({"k": [2], "s.a": [2]}), pl.DataFrame({"k": [3], "s.a": [3]}),
    ], before={0})

    for where in WHERES:
        files.same_both_ways(where)
    assert files.kept("k = 3") == [0, 2]
    assert files.read("k = 3", [0, 2])[0] == ["k", "s", "s.a"]


@pytest.mark.parametrize("column", [
    pl.Series([[1, 2]], dtype=pl.List(pl.Int64)), pl.Series([{"a": 1}], dtype=pl.Struct({"a": pl.Int64}))])
def test_a_nested_column_described_before_costs_a_read_one_file(tmp_path, column):
    """What a nested column of a file from before is cannot be taken from the
    others, so a read is handed one such file beside the ones it asked for;
    its rows are filtered like any others.  (A column without a dot in its
    name is taken to agree, as before.)"""
    files = _Files(tmp_path, [column] * 5, before={0, 1})

    assert files.kept("k = 4") == [0, 3] and files.kept("k = 2") == [1, 2]
    for where in WHERES:
        files.same_both_ways(where)


def test_statistics_without_the_column_are_read_as_with_it_empty(tmp_path):
    """An artifact written before the column, as it is loaded."""
    columns, _read_as = DIFFERING["the width of a whole number"]
    emptied = _Files(tmp_path, columns, before={0, 1, 2})
    without = emptied.stats.drop("exact_type")

    for where in WHERES:
        assert emptied.kept(where, stats=without) == emptied.kept(where), where
    assert processing._column_kinds(without) == processing._column_kinds(emptied.stats)


# ---------------------------------------------------------------------------
# Three kinds of one column: the order of the files decides its type
# ---------------------------------------------------------------------------

def _three_kinds(tmp_path) -> _Files:
    """BIGINT, UBIGINT, DECIMAL(10,2), UBIGINT: read in that order the column
    is DECIMAL(38,2), and DECIMAL(22,2) with the decimal file before the
    second kind of whole number."""
    return _Files(tmp_path, [
        _of(pl.Int64, 5), _of(pl.UInt64, 7), _of(pl.Decimal(10, 2), decimal.Decimal("1.10")), _of(pl.UInt64, 9),
    ])


def test_the_engine_gives_three_kinds_a_type_by_the_order_it_meets_them_in(tmp_path):
    """The premise.  If this stops being so, the rule below is no longer
    needed; if two kinds start to depend on the order, it is no longer
    enough (``test_two_kinds_are_one_type_in_either_order``)."""
    files = _three_kinds(tmp_path)

    assert files.read("TRUE", [0, 1, 2])[1] == ["BIGINT", "DECIMAL(38,2)"]
    assert files.read("TRUE", [0, 2, 1])[1] == ["BIGINT", "DECIMAL(22,2)"]
    assert files.read("TRUE", [0, 2, 3])[1] == ["BIGINT", "DECIMAL(22,2)"]
    # the kinds in the order they are first met, however often they come again
    assert files.read("TRUE", [0, 1, 2, 3, 0, 2])[1] == ["BIGINT", "DECIMAL(38,2)"]


def test_a_pruned_read_meets_three_kinds_in_the_order_a_read_of_all_does(tmp_path):
    """``k >= 3`` holds rows in the decimal file and the last one.  Handed
    those two and the first file for its kind, the column was DECIMAL(22,2);
    handed the first file of each kind, it is what every file makes it."""
    files = _three_kinds(tmp_path)

    assert files.kept("k >= 3") == [0, 1, 2, 3]
    for where in WHERES + ["k >= 3", "k = 4", "k IN (3, 4)"]:
        kept = files.same_both_ways(where)
        assert files.read(where, kept)[1] == ["BIGINT", "DECIMAL(38,2)"], where


@pytest.mark.parametrize("order", list(itertools.permutations(range(3))))
def test_in_whichever_order_the_table_lists_its_three_kinds(tmp_path, order):
    kinds = [_of(pl.Int64, 5), _of(pl.UInt64, 7), _of(pl.Decimal(10, 2), decimal.Decimal("1.10"))]
    files = _Files(tmp_path, [kinds[n] for n in order] + [kinds[order[1]], kinds[order[0]], kinds[order[2]]])

    for where in ["k = 1", "k = 4", "k = 5", "k = 6", "k >= 4", "k IN (2, 6)", "k = 99"]:
        files.same_both_ways(where)


def test_the_first_file_of_each_kind_is_added_and_no_other(tmp_path):
    """Ten files of three kinds: a read of the last is handed four."""
    kinds = [_of(pl.Int64, 5), _of(pl.UInt64, 7), _of(pl.Decimal(10, 2), decimal.Decimal("1.10"))]
    files = _Files(tmp_path, [kinds[n % 3] for n in range(10)])

    assert files.kept("k = 10") == [0, 1, 2, 9]
    assert files.kept("k = 2") == [0, 1, 2]
    files.same_both_ways("k = 10")


def test_what_the_files_show_and_which_columns_the_order_decides():
    kinds = [
        (("k", "INT64", "", "INT64"), ("v", "INT32", "INT", "INT32 INT(8,signed)")),
        (("k", "INT64", "", "INT64"), ("v", "INT32", "INT", "INT32 INT(16,signed)")),
        (("K", "INT64", "", ""), ("v", "INT32", "INT", "")),                       # described before
        (("k", "INT64", "", "INT64"), ("v", "INT64", "", "INT64")),
    ]

    shown, decided, leaves = _kinds_shown(kinds, {0, 2})
    assert shown[2] == shown[0] == frozenset({("k", "INT64", "", "INT64"), ("v", "INT32", "INT", "INT32 INT(8,signed)")})
    assert decided == frozenset()
    assert leaves == {0: (("k", ""), ("v", "")), 2: (("K", ""), ("v", ""))}, "spelled as the file spells them"

    shown, decided, _leaves = _kinds_shown(kinds, {0, 1, 2})
    assert shown[2] == frozenset({("k", "INT64", "", "INT64"), ("v", "INT32", "INT", "")}), "two are recorded: its own"
    assert decided == frozenset({"v"}), "8 bits, 16 bits and one that is not known"

    shown, decided, _leaves = _kinds_shown(kinds, {0, 1, 3})
    assert decided == frozenset({"v"}) and len(set(shown.values())) == 3
    assert _kinds_shown(kinds, {0, 3})[1] == frozenset(), "two kinds: either order"
    assert _kinds_shown(kinds, {2})[0][2] == frozenset({("k", "INT64", "", ""), ("v", "INT32", "INT", "")})


def test_a_leaf_says_where_it_sits():
    kinds = [
        (("k", "INT64", "", "INT64"), ("s.a", "INT64", "", 'INT64 in ["s","a"]')),
        (("k", "INT64", "", "INT64"), ("s.a", "INT64", "", "INT64")),
        (("k", "INT64", "", ""), ("s.a", "INT64", "", "")),                         # described before
    ]

    _shown, _decided, leaves = _kinds_shown(kinds, {0, 1, 2})
    assert leaves[0] == (("k", ""), ("s.a", '["s","a"]')) and leaves[1] == leaves[2] == (("k", ""), ("s.a", ""))
    # a name with a dot, from before: a struct's field or a column, and nothing says which,
    # so it is not given the kind recorded beside it (a name without a dot is: ``k``)
    shown, _decided, leaves = _kinds_shown(kinds, {0, 2})
    assert leaves[2] == (("k", ""), ("s.a", ""))
    assert shown[2] == frozenset({("k", "INT64", "", "INT64"), ("s.a", "INT64", "", "")})
    assert shown[2] != shown[0]


def test_a_top_n_read_leaves_files_of_three_kinds_as_listed(tmp_path):
    """Their order decides the column's type, and the type of a read is not
    a matter of which rows it takes first."""
    files = _three_kinds(tmp_path)
    listed = list(files.paths)

    assert order_files_by_stats(listed, files.stats, "k", True, every_column=True) is listed
    assert order_files_by_stats(listed, files.stats, "k", True, every_column=False) is listed


def test_a_top_n_read_orders_files_of_two_kinds(tmp_path):
    columns, _read_as = DIFFERING["the width of a whole number"]
    files = _Files(tmp_path, columns)
    listed = list(files.paths)

    assert order_files_by_stats(listed, files.stats, "k", True, every_column=True) == listed[::-1]


def test_a_top_n_read_orders_files_described_before_and_after(tmp_path):
    """One kind is recorded, and the files from before are taken to be of it."""
    files = _Files(tmp_path, [_of(pl.Int16, n) for n in range(4)], before={0, 1})
    listed = list(files.paths)

    assert order_files_by_stats(listed, files.stats, "k", True, every_column=True) == listed[::-1]
    # two kinds recorded and a file from before, whose own is not known: three
    columns, _read_as = DIFFERING["the width of a whole number"]
    mixed = _Files(tmp_path, columns, before={0})
    assert order_files_by_stats(listed[:3], mixed.stats, "k", True, every_column=True) == listed[:3]


# ---------------------------------------------------------------------------
# What the rules above take the engine to do
# ---------------------------------------------------------------------------

_SEALED = [
    ("i8", pl.Int8, 1), ("i16", pl.Int16, 1), ("i32", pl.Int32, 1), ("i64", pl.Int64, 1),
    ("u8", pl.UInt8, 1), ("u16", pl.UInt16, 1), ("u32", pl.UInt32, 1), ("u64", pl.UInt64, 1),
    ("f32", pl.Float32, 1.5), ("f64", pl.Float64, 1.5), ("bool", pl.Boolean, True), ("text", pl.Utf8, "1"),
    ("date", pl.Date, dt.date(2024, 1, 1)), ("ms", pl.Datetime("ms"), MOMENT), ("us", pl.Datetime("us"), MOMENT),
    ("ns", pl.Datetime("ns"), MOMENT), ("zus", pl.Datetime("us", "UTC"), MOMENT),
    ("zns", pl.Datetime("ns", "UTC"), MOMENT), ("d10_2", pl.Decimal(10, 2), decimal.Decimal("1.10")),
    ("d18_0", pl.Decimal(18, 0), decimal.Decimal("1")), ("d38_9", pl.Decimal(38, 9), decimal.Decimal("1.1")),
    ("li8", pl.List(pl.Int8), [1]), ("li64", pl.List(pl.Int64), [1]),
    ("st8", pl.Struct({"a": pl.Int8}), {"a": 1}), ("st64", pl.Struct({"a": pl.Int64}), {"a": 1}),
]


@pytest.fixture(scope="module")
def sealed(tmp_path_factory):
    folder = tmp_path_factory.mktemp("kinds")
    paths = {}
    for name, dtype, value in _SEALED:
        paths[name] = str(folder / f"{name}.parquet")
        pl.DataFrame({"c": pl.Series([value], dtype=dtype)}).write_parquet(paths[name])
    con = duckdb.connect()

    def read_as(*names) -> str:
        listed = "[" + ", ".join(f"'{paths[name]}'" for name in names) + "]"
        try:
            return con.execute(
                f"SELECT typeof(c) FROM parquet_scan({listed}, union_by_name=TRUE, HIVE_PARTITIONING=FALSE) LIMIT 1"
            ).fetchone()[0]
        except duckdb.Error:
            return "cannot be read together"
    yield read_as
    con.close()


def test_two_kinds_are_one_type_in_either_order(sealed):
    """What ``_KINDS_THE_ORDER_DECIDES_FROM = 3`` stands on.  (Structs whose
    fields are in another order are told by their names, in
    ``_columns_read_together``.)"""
    names = [name for name, _dtype, _value in _SEALED]
    for a, b in itertools.combinations(names, 2):
        assert sealed(a, b) == sealed(b, a), (a, b)
        assert sealed(a, b, a) == sealed(a, b, b) == sealed(a, b), (a, b)


def test_the_order_the_kinds_are_first_met_in_decides_and_nothing_after(sealed):
    """What handing a read the first file of each kind stands on."""
    names = [name for name, _dtype, _value in _SEALED]
    differing = 0
    for trio in itertools.combinations(names[:8] + names[18:21], 3):
        seen = set()
        for a, b, c in itertools.permutations(trio):
            first = sealed(a, b, c)
            seen.add(first)
            assert sealed(a, b, c, c, b, a) == sealed(a, b, c, b) == sealed(a, b, a, c, a) == first, (a, b, c)
        differing += len(seen) > 1
    assert differing, "no three kinds whose order decides: the rule for them is no longer needed"
