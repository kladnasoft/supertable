"""
Two columns whose names differ in a letter outside A to Z are two columns to
the code that says which files a pruned read needs.

To the engine a column's name is one with another by the case of the letters A
to Z and nothing else: ``É`` and ``é`` are two columns, in one file or in two.
The code that adds files back after pruning, so that the files left show the
columns all of them would (``_with_the_columns_of_all``), folded names with
``str.lower()`` and took the two for one.  With ``É`` in one file and ``é`` in
another:

    SELECT * FROM t WHERE k = 1         every file: k, É, é      pruned: k, É
    SELECT k, "é" FROM t WHERE k = 1    every file: (1, NULL)    pruned: Binder Error

The file left out was the only one that holds ``é``, and nothing said so.
Names are folded as the engine folds them (``helper.fold_column_name``) in
every place of that code, and where a column's kinds and bounds are asked by
name.  The oracle is DuckDB reading real Parquet both ways.

``tests/characterization`` reads such a table through the reader.
"""
from __future__ import annotations

import duckdb
import polars as pl
import pyarrow.parquet as pq
import pytest

from supertable.processing import (
    STATS_SCHEMA,
    _column_kinds,
    _columns_of_several_kinds,
    _columns_read_together,
    _column_sequences,
    _file_bounds,
    _stats_rows_for_metadata,
    prune_files_by_predicates,
)
from supertable.utils.sql_parser import SQLParser

SUPER = "maindb"


class _Files:
    def __init__(self, folder, frames):
        self.paths = []
        for number, frame in enumerate(frames):
            path = str(folder / f"file_{number}.parquet")
            frame.write_parquet(path, statistics=True)
            self.paths.append(path)
        rows = []
        for path in self.paths:
            rows.extend(_stats_rows_for_metadata(path, pq.read_metadata(path)))
        self.stats = pl.DataFrame(rows, schema=STATS_SCHEMA)

    def kept(self, where: str) -> list:
        query = f"SELECT * FROM t WHERE {where}"
        occurrences = SQLParser(SUPER, query, "duckdb").get_predicate_constraints().get((SUPER, "t"))
        kept = prune_files_by_predicates(self.paths, self.stats, occurrences)
        return [self.paths.index(path) for path in kept]

    def read(self, select: str, where: str, files: list):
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
        assert self.read(select, where, kept) == self.read(select, where, everything), (select, where)
        return kept


def one_spelling_a_file(folder) -> _Files:
    return _Files(folder, [pl.DataFrame({"k": [1], "É": [10]}), pl.DataFrame({"k": [2], "é": [20]})])


def test_a_star_has_both_columns(tmp_path):
    files = one_spelling_a_file(tmp_path)

    kept = files.same_both_ways("k = 1")

    assert kept == [0, 1], "the file without a matching row is read for the column only it holds"
    assert files.read("*", "k = 1", kept) == (["k", "É", "é"], ["BIGINT", "BIGINT", "BIGINT"], [(1, 10, None)])
    assert files.same_both_ways("k = 2") == [0, 1]


@pytest.mark.parametrize("select, where, expected", [
    ('k, "é"', "k = 1", [(1, None)]),                       # a binder error: no file read had the column
    ('k, "É"', "k = 2", [(2, None)]),
    ('k, "É", "é"', "k = 1", [(1, 10, None)]),
    ('count("é") AS n', "k = 1", [(0,)]),
    ('k, coalesce("é", -1) AS e', "k = 1", [(1, -1)]),
])
def test_a_column_named_in_the_query_is_there(tmp_path, select, where, expected):
    files = one_spelling_a_file(tmp_path)

    kept = files.same_both_ways(where, select)

    assert files.read(select, where, kept)[2] == expected


def test_the_two_in_one_file_and_one_of_them_in_another(tmp_path):
    files = _Files(tmp_path, [
        pl.DataFrame({"k": [1], "É": [10], "é": [11]}),
        pl.DataFrame({"k": [2], "é": [20]}),
        pl.DataFrame({"k": [3], "É": [30]}),
    ])

    for where in ("k = 1", "k = 2", "k = 3", '"é" = 20', '"É" = 30', '"é" = 11 AND "É" = 10'):
        files.same_both_ways(where)
        files.same_both_ways(where, 'k, "é", "É"')
    assert files.read("*", '"é" = 20', files.kept('"é" = 20'))[2] == [(2, None, 20)]


def test_a_name_that_differs_by_the_case_of_a_to_z_is_one_column_as_before(tmp_path):
    files = _Files(tmp_path, [
        pl.DataFrame({"k": [1], "Val": [10]}), pl.DataFrame({"k": [2], "val": [20]}),
        pl.DataFrame({"k": [3], "VAL": [30]}),
    ])

    kept = files.same_both_ways("k = 2")
    assert {0, 1} <= set(kept)                               # the first file names the column
    assert files.read("*", "k = 2", kept) == (["k", "Val"], ["BIGINT", "BIGINT"], [(2, 20)])
    files.same_both_ways("k = 3")
    files.same_both_ways("k = 1")


def test_the_same_spelling_everywhere_is_pruned_as_before(tmp_path):
    files = _Files(tmp_path, [pl.DataFrame({"k": [1], "é": [10]}), pl.DataFrame({"k": [2], "é": [20]}),
                              pl.DataFrame({"k": [3], "é": [30]})])

    assert files.same_both_ways("k = 2") == [1]
    assert files.same_both_ways('"é" = 30') == [2]


# ---------------------------------------------------------------------------
# The parts
# ---------------------------------------------------------------------------

def test_which_columns_are_read_together_takes_the_two_for_two(tmp_path):
    files = one_spelling_a_file(tmp_path)
    of_file, sequences = _column_sequences(files.stats)
    order = [of_file[path] for path in files.paths]

    assert _columns_read_together(order, sequences) == ("k", "É", "é")          # was ("k", "É")
    assert _columns_read_together(order[::-1], sequences) == ("k", "é", "É")


def test_a_column_of_several_kinds_is_told_by_its_own_name(tmp_path):
    """``É`` is whole numbers and ``é`` is text: two columns, each of one
    kind.  Taken for one they were "a column of several kinds", and no file
    was ruled out by either."""
    files = _Files(tmp_path, [pl.DataFrame({"k": [1], "É": [10]}), pl.DataFrame({"k": [2], "é": ["x"]}),
                              pl.DataFrame({"k": [3], "N": [1]}), pl.DataFrame({"k": [4], "n": [1.5]})])
    of_file, kinds = _column_kinds(files.stats)
    listed = {of_file[path] for path in files.paths}

    assert _columns_of_several_kinds(listed, kinds) == {"n"}                    # was {"é", "n"}


def test_the_bounds_of_a_column_are_its_own(tmp_path):
    files = _Files(tmp_path, [pl.DataFrame({"k": [1, 2], "É": [10, 12], "é": [500, 700]}),
                              pl.DataFrame({"k": [3], "é": [20]})])

    lower = _file_bounds(files.stats, "é")
    upper = _file_bounds(files.stats, "É")

    assert lower == {files.paths[0]: ("bigint", 500, 700), files.paths[1]: ("bigint", 20, 20)}   # was (10, 700)
    assert upper == {files.paths[0]: ("bigint", 10, 12)}
    assert _file_bounds(files.stats, "K") == _file_bounds(files.stats, "k") != {}
