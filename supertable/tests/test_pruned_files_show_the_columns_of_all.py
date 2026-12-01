"""
The files a pruned read is handed show it the columns that all of them would.

A table's files need not have the same columns: a write adds one, and the
files before it do not have it.  The scan reads them by name
(``union_by_name``), so the columns of a query are those of the files it is
handed, every name where it first appears, each with a type that all files
holding it can be read as.

Pruning hands a query fewer files.  It handed ``SELECT * FROM t WHERE k = 2``
the one file holding ``k = 2``, and the query came back with that file's
columns: an audit of 3.5.9 wrote ``(k, retired)`` and then ``(k, added)`` and
read ``(k, added)`` where a read of every file returned
``(k, retired, added)``.  A column named in the query and held only by a file
left out was unknown to the reader, and a column whose type differs between
files changed its type.

``_with_the_columns_of_all`` adds files back until what is left shows what all
of them show.  The oracle here is DuckDB reading real Parquet both ways.
"""
from __future__ import annotations

import duckdb
import polars as pl
import pyarrow.parquet as pq
import pytest

from supertable.data_classes import PredInterval
from supertable.processing import (
    STATS_SCHEMA,
    _stats_rows_for_metadata,
    _with_the_columns_of_all,
    prune_files_by_predicates,
)
from supertable.utils.sql_parser import SQLParser

SUPER = "maindb"


class _Files:
    def __init__(self, folder, frames, described=None):
        self.paths = []
        for number, frame in enumerate(frames):
            path = str(folder / f"file_{number}.parquet")
            frame.write_parquet(path, statistics=True)
            self.paths.append(path)
        rows = []
        for number, path in enumerate(self.paths):
            if described is None or number in described:
                rows.extend(_stats_rows_for_metadata(path, pq.read_metadata(path)))
        self.stats = pl.DataFrame(rows, schema=STATS_SCHEMA)

    def kept(self, where: str) -> list:
        query = f"SELECT * FROM t WHERE {where}"
        occurrences = SQLParser(SUPER, query, "duckdb").get_predicate_constraints().get((SUPER, "t"))
        kept = prune_files_by_predicates(self.paths, self.stats, occurrences)
        return [self.paths.index(path) for path in kept]

    def read(self, select: str, where: str, files: list):
        """Columns, their types and the rows of ``SELECT select ... WHERE where``
        over *files*, read as the library reads them."""
        listed = "[" + ", ".join(f"'{self.paths[n]}'" for n in files) + "]"
        source = f"parquet_scan({listed}, union_by_name=TRUE, HIVE_PARTITIONING=FALSE)"
        con = duckdb.connect()
        try:
            relation = con.sql(f"SELECT {select} FROM {source} AS t WHERE {where}")
            return (relation.columns, [str(t) for t in relation.types],
                    sorted(relation.fetchall(), key=repr))
        finally:
            con.close()

    def same_both_ways(self, where: str, select: str = "*"):
        everything = list(range(len(self.paths)))
        kept = self.kept(where)
        assert self.read(select, where, kept) == self.read(select, where, everything), where
        return kept


def _rows(**columns) -> pl.DataFrame:
    return pl.DataFrame(columns)


# ---------------------------------------------------------------------------
# The audit's table
# ---------------------------------------------------------------------------

def test_a_star_has_the_column_only_the_file_left_out_holds(tmp_path):
    files = _Files(tmp_path, [_rows(k=[1], retired=["old"]), _rows(k=[2], added=["new"])])

    kept = files.same_both_ways("k = 2")

    assert kept == [0, 1], "the file without a matching row is read for its column"
    assert files.read("*", "k = 2", kept) == (
        ["k", "retired", "added"], ["BIGINT", "VARCHAR", "VARCHAR"], [(2, None, "new")])


def test_a_column_named_in_the_query_is_known_to_the_reader(tmp_path):
    """It was not: ``SELECT k, added ... WHERE k = 1`` was handed the one file
    that has no ``added``, and the reader refused the name."""
    files = _Files(tmp_path, [_rows(k=[1], retired=["old"]), _rows(k=[2], added=["new"])])

    files.same_both_ways("k = 1", select="k, added")
    files.same_both_ways("k = 1", select="k, retired, added")
    assert files.read("k, added", "k = 1", files.kept("k = 1"))[2] == [(1, None)]


# ---------------------------------------------------------------------------
# Names, their order, and the kinds of the columns
# ---------------------------------------------------------------------------

EVOLVED = {
    "a column added": [_rows(k=[1], a=[1]), _rows(k=[2], a=[2], b=["x"]), _rows(k=[3], a=[3], b=["y"])],
    "a column dropped": [_rows(k=[1], a=[1], gone=[1.5]), _rows(k=[2], a=[2]), _rows(k=[3], a=[3])],
    "added in the middle": [_rows(k=[1], z=[1]), _rows(k=[2], m=["x"], z=[2]), _rows(k=[3], z=[3])],
    "three files, three sets": [_rows(k=[1], x=[1]), _rows(k=[2], y=[2]), _rows(k=[3], y=[3], x=[3])],
    "the same columns in another order": [_rows(k=[1], x=[1], y=[1]), _rows(y=[2], x=[2], k=[2]),
                                          _rows(k=[3], x=[3], y=[3])],
    "a whole number that became a fraction": [
        _rows(k=[1], v=[1]), _rows(k=[2], v=[2.5]), _rows(k=[3], v=[3])],
    "a number that became text": [
        _rows(k=[1], v=[1]), _rows(k=[2], v=["two"]), _rows(k=[3], v=[3])],
    "a name in another case": [_rows(k=[1], Name=["a"]), _rows(k=[2], name=["b"]), _rows(k=[3], NAME=["c"])],
    "a struct that grew a field": [
        pl.DataFrame({"k": [1], "s": [{"a": 1}]}), pl.DataFrame({"k": [2], "s": [{"a": 2, "b": "x"}]}),
        pl.DataFrame({"k": [3], "s": [{"a": 3}]})],
    "a list beside plain columns": [
        pl.DataFrame({"k": [1], "tags": [["a", "b"]]}), _rows(k=[2], extra=[1]), _rows(k=[3], extra=[2])],
    "every file the same": [_rows(k=[1], a=[1]), _rows(k=[2], a=[2]), _rows(k=[3], a=[3])],
}
WHERES = ["k = 1", "k = 2", "k = 3", "k > 1", "k < 3", "k >= 2 AND k <= 2", "k IN (1, 3)",
          "k = 99", "k < 0", "k BETWEEN 1 AND 2", "k > 2"]


@pytest.mark.parametrize("table", sorted(EVOLVED))
def test_a_pruned_star_is_the_star_of_every_file(tmp_path, table):
    files = _Files(tmp_path, EVOLVED[table])

    for where in WHERES:
        try:
            files.read("*", where, list(range(len(files.paths))))
        except duckdb.Error:
            continue        # files the engine cannot read together at all
        files.same_both_ways(where)


def test_files_that_agree_are_pruned_as_before(tmp_path):
    files = _Files(tmp_path, EVOLVED["every file the same"])

    assert files.kept("k = 2") == [1]
    assert files.kept("k > 1") == [1, 2]
    assert files.kept("k = 99") == [0], "nothing matches: one file, for its columns"


def test_only_the_files_it_takes_are_added_back(tmp_path):
    """Ten files, one of which has a column of its own: a read of one other
    file is handed that file and the one it asked for."""
    frames = [_rows(k=[n], a=[n]) for n in range(10)]
    frames[4] = _rows(k=[4], a=[4], only_here=["x"])
    files = _Files(tmp_path, frames)

    assert files.kept("k = 7") == [4, 7]
    assert files.kept("k = 0") == [0, 4]
    assert files.kept("k = 4") == [4], "by itself it shows every column, in the order of all"
    files.same_both_ways("k = 7")
    files.same_both_ways("k = 4")


def test_when_the_order_cannot_be_kept_every_file_is_read(tmp_path):
    """Two files hold every name between them, in an order no pair of files
    gives: ``(k, x)``, ``(k, y)`` and ``(k, y, x)`` read together are
    ``k, x, y``, and the third alone is ``k, y, x``."""
    files = _Files(tmp_path, EVOLVED["three files, three sets"])

    assert files.kept("k = 3") == [0, 1, 2]
    files.same_both_ways("k = 3")


def test_a_file_the_statistics_do_not_describe_keeps_every_file(tmp_path):
    """What it holds is not known, so neither is what a reader of all finds."""
    frames = [_rows(k=[1], a=[1]), _rows(k=[2], a=[2], b=["x"]), _rows(k=[3], a=[3])]
    files = _Files(tmp_path, frames, described={0, 2})

    assert files.kept("k = 1") == [0, 1, 2]
    files.same_both_ways("k = 1")


def test_a_read_that_rules_out_every_file_still_has_every_column(tmp_path):
    files = _Files(tmp_path, EVOLVED["a column added"])

    kept = files.same_both_ways("k = 99")

    assert kept == [1], "one file that has every column, and not the first, which has no ``b``"
    assert files.read("*", "k = 99", kept)[0] == ["k", "a", "b"]


# ---------------------------------------------------------------------------
# The step by itself
# ---------------------------------------------------------------------------

def _described(spec: dict) -> pl.DataFrame:
    rows = []
    for path, columns in spec.items():
        for name, physical in columns:
            row = {key: None for key in STATS_SCHEMA}
            row.update(file_path=path, row_group_id=0, column_name=name, physical_type=physical,
                       logical_type="", stats_available=False)
            rows.append(row)
    return pl.DataFrame(rows, schema=STATS_SCHEMA)


def test_nothing_left_out_nothing_to_do():
    stats = _described({"a": [("k", "INT64")], "b": [("k", "INT64"), ("x", "INT64")]})

    assert _with_the_columns_of_all(["a", "b"], ["a", "b"], stats) == ["a", "b"]
    assert _with_the_columns_of_all(["a", "b"], ["b"], None) == ["b"]
    assert _with_the_columns_of_all(["a", "b"], ["b"], stats.clear()) == ["b"]


def test_the_files_come_back_in_the_order_they_were_listed():
    stats = _described({"a": [("k", "INT64"), ("x", "INT64")], "b": [("k", "INT64")],
                        "c": [("k", "INT64"), ("x", "INT64"), ("y", "INT64")]})

    assert _with_the_columns_of_all(["a", "b", "c"], ["b"], stats) == ["a", "b", "c"]
    assert _with_the_columns_of_all(["a", "b", "c"], ["c"], stats) == ["c"], "it has them all, in that order"
    assert _with_the_columns_of_all(["c", "b", "a"], ["a"], stats) == ["c", "a"]


def test_a_kind_is_a_column_of_its_own():
    stats = _described({"a": [("k", "INT64")], "b": [("k", "DOUBLE")], "c": [("k", "INT64")]})

    assert _with_the_columns_of_all(["a", "b", "c"], ["a"], stats) == ["a", "b"]
    assert _with_the_columns_of_all(["a", "b", "c"], ["c"], stats) == ["b", "c"]
    assert _with_the_columns_of_all(["a", "b", "c"], ["b"], stats) == ["a", "b"]


def test_statistics_that_record_no_kinds_tell_the_files_apart_by_name():
    """A frame written before the kinds were recorded, or one built by hand."""
    stats = pl.DataFrame([
        {"file_path": "a", "row_group_id": 0, "column_name": "k"},
        {"file_path": "b", "row_group_id": 0, "column_name": "k"},
        {"file_path": "b", "row_group_id": 0, "column_name": "x"},
    ])

    assert _with_the_columns_of_all(["a", "b"], ["a"], stats) == ["a", "b"]
    assert _with_the_columns_of_all(["a", "b"], ["b"], stats) == ["b"], "it shows both names by itself"


def test_the_pruner_counts_what_it_handed_back(tmp_path):
    from supertable.utils.profiler import Profiler
    files = _Files(tmp_path, [_rows(k=[n], a=[n]) for n in range(5)] + [_rows(k=[5], a=[5], b=["x"])])
    profiler = Profiler()
    occurrence = [{"k": PredInterval("numeric", 1, True, 1, True)}]

    kept = prune_files_by_predicates(files.paths, files.stats, occurrence, profiler=profiler)

    assert [files.paths.index(p) for p in kept] == [1, 5]
    assert profiler.counts["read_pruned_files"] == 4


# ---------------------------------------------------------------------------
# The columns of each file, for a frame of any size
# ---------------------------------------------------------------------------

def _random_statistics(seed: int) -> pl.DataFrame:
    """Rows as the artifact holds them: a file's columns one after another,
    row group by row group, with files that differ in every way they can."""
    import random
    rng = random.Random(seed)
    names = ["k", "v", "Name", "name", "s.a", "tags.list.element", "x\x1fy", "x\x1ey", "é", ""]
    rows = []
    for number in range(rng.randint(1, 40)):
        columns = rng.sample(names, rng.randint(1, len(names)))
        if rng.random() < 0.2:
            columns.append(rng.choice(columns))                 # a name twice in a file
        kinds = [(name, rng.choice(["INT64", "DOUBLE", "BYTE_ARRAY", None]), rng.choice(["", "STRING", None]),
                  rng.choice(["", None, "INT64", "INT32 INT(8,signed)", 'INT64 in ["s","a"]', "x\x1fy"]))
                 for name in columns]
        for group in range(rng.randint(1, 3)):
            for name, physical, logical, exact in kinds:
                row = {key: None for key in STATS_SCHEMA}
                row.update(file_path=f"f{number}", row_group_id=group, column_name=name,
                           physical_type=physical, logical_type=logical, exact_type=exact)
                rows.append(row)
        if rng.random() < 0.1:
            row = {key: None for key in STATS_SCHEMA}
            row.update(file_path=None, row_group_id=0, column_name="lost")
            rows.append(row)
    return pl.DataFrame(rows, schema=STATS_SCHEMA)


@pytest.mark.parametrize("seed", range(40))
def test_a_large_frame_is_grouped_by_the_engine_to_the_answer_of_the_walk(seed):
    """Row by row for a small frame, by the engine for a large one: the same
    files under the same numbers, the same columns in the same order."""
    from supertable import processing

    stats = _random_statistics(seed)

    walked = processing._column_kinds_row_by_row(stats)
    assert processing._column_kinds_of_many_rows(stats) == walked
    assert processing._column_kinds(stats) == walked
    for gone in (["exact_type"], ["physical_type", "logical_type"], ["physical_type", "logical_type", "exact_type"]):
        without = stats.drop(gone)                  # an artifact from before one of them was recorded
        assert processing._column_kinds_of_many_rows(without) == processing._column_kinds_row_by_row(without)
    assert all(len(column) == 4 for sequence in walked[1] for column in sequence)


def test_the_engine_is_asked_from_a_size_on(monkeypatch):
    from supertable import processing
    asked = []
    real = processing._column_kinds_of_many_rows
    monkeypatch.setattr(processing, "_column_kinds_of_many_rows", lambda frame: asked.append(1) or real(frame))
    stats = _random_statistics(3)

    processing._column_kinds(stats)
    assert asked == []
    monkeypatch.setattr(processing, "_COLUMN_KINDS_IN_ENGINE_FROM", 1)
    assert processing._column_kinds(stats) == processing._column_kinds_row_by_row(stats) and asked == [1]
