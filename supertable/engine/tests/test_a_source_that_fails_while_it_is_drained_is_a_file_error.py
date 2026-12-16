"""A source that fails while it is drained is a file error, in the library's words.

When the copy of a row filter's rows fails, ``_materialize_row_policy`` reads
the unfiltered source alone to tell a file that cannot be read from a filter
that cannot be applied.  It drains that read through an Arrow reader.  What
DuckDB raises at ``execute`` is a ``duckdb.Error``; what it raises once the
reader is being drained reaches Python as a builtin ``OSError`` whatever its
class was (the Arrow stream has one error code), carrying DuckDB's text: the
absolute path of the data file, or ``INTERRUPT Error: Interrupted!`` when
another thread's failure stopped the read first.  A damaged chunk past the
rows ``execute`` reads fails there, and the ``OSError`` left the probe as it
was: a role held to some rows was told where the lake is.

Whichever way the source's own read fails, the caller is told that the data
files could not be read, and nothing else.
"""

from __future__ import annotations

import hashlib

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from supertable.engine import duckdb as duck

FILE_ERROR = "Could not read the data files for table alias 'facts'."
PATH = "/srv/lake/acme/tables/facts/data/part-0001.parquet"


class _Drained:
    """What ``cursor.execute`` hands back for the source's own read."""

    def __init__(self, failure):
        self.failure = failure

    def to_arrow_reader(self, _rows):
        return self

    def __enter__(self):
        return self

    def __exit__(self, *_):
        return False

    def __iter__(self):
        yield object()
        if self.failure is not None:
            raise self.failure


class _Cursor:
    """The copy fails; the source's own read fails while it is drained, or not at all."""

    def __init__(self, copy_failure, drain_failure):
        self.copy_failure, self.drain_failure = copy_failure, drain_failure
        self.statements = []

    def execute(self, sql):
        self.statements.append(sql)
        if sql.startswith("CREATE TABLE"):
            raise self.copy_failure
        return _Drained(self.drain_failure)


@pytest.mark.parametrize("while_drained", [
    OSError(f'Invalid Input Error: Failed to read file "{PATH}": ZSTD Decompression failure'),
    OSError("INTERRUPT Error: Interrupted!"),
    OSError("Conversion Error: Could not convert string 'a value of a hidden row' to INT64"),
    duckdb.InvalidInputException(f'Failed to read file "{PATH}"'),
])
def test_a_failure_while_the_source_is_drained_is_reported_in_the_librarys_words(while_drained):
    cursor = _Cursor(duckdb.InvalidInputException(f'Failed to read file "{PATH}": ZSTD Decompression failure'),
                     while_drained)
    with pytest.raises(duckdb.IOException) as raised:
        duck._materialize_row_policy(cursor, None, None, "rows", "SELECT id FROM src WHERE region = 'EU'", "facts", "src")
    assert str(raised.value) == FILE_ERROR
    assert raised.value.__suppress_context__
    assert cursor.statements[1] == 'SELECT * FROM "src"'


def test_a_source_that_can_be_read_leaves_the_failure_with_the_filter():
    """The other answer of the same probe is unchanged: a copy that fails over
    a source that reads to its end is the filter's failure."""
    cursor = _Cursor(duckdb.InvalidInputException("a hidden value"), None)
    with pytest.raises(PermissionError) as raised:
        duck._materialize_row_policy(cursor, None, None, "rows", "SELECT id FROM src WHERE bad", "facts", "src")
    assert str(raised.value) == "Could not apply the row filter for table alias 'facts'."


def test_what_is_not_the_sources_failure_is_not_taken_for_one():
    """Only what the engine and the reader raise is the source's failure."""
    cursor = _Cursor(duckdb.InvalidInputException("x"), KeyboardInterrupt())
    with pytest.raises(KeyboardInterrupt):
        duck._materialize_row_policy(cursor, None, None, "rows", "SELECT id FROM src", "facts", "src")


@pytest.fixture
def damaged_past_the_first_rows(tmp_path):
    """A file of three row groups whose last ``txt`` chunk is damaged, footer intact."""
    rows, group = 150_000, 50_000
    path = str(tmp_path / "facts.parquet")
    pq.write_table(pa.table({
        "id": list(range(rows)),
        "region": ["EU", "US"] * (rows // 2),
        "txt": [hashlib.sha256(str(key).encode()).hexdigest()[:40] for key in range(rows)],
    }), path, row_group_size=group, compression="zstd")
    footer = pq.ParquetFile(path).metadata
    last = footer.row_group(footer.num_row_groups - 1)
    chunk = next(last.column(at) for at in range(last.num_columns) if last.column(at).path_in_schema == "txt")
    start = chunk.dictionary_page_offset or chunk.data_page_offset
    first, end = start + chunk.total_compressed_size // 4, start + chunk.total_compressed_size * 3 // 4
    with open(path, "r+b") as file:
        file.seek(first)
        file.write(bytes(end - first))
    assert pq.ParquetFile(path).metadata.num_rows == rows
    return path


def test_a_damaged_chunk_past_the_first_rows_is_a_file_error(damaged_past_the_first_rows):
    """With DuckDB itself.  One thread reads the row groups in their order, and
    each is larger than what DuckDB reads ahead (its streaming buffer), so the
    damage in the last of them is met only while the reader is drained."""
    path = damaged_past_the_first_rows
    connection = duckdb.connect()
    try:
        connection.execute("SET threads=1")
        connection.execute(f"CREATE VIEW src AS SELECT * FROM read_parquet('{path}')")
        # What this test stands on: DuckDB raises one way at execute, another under the reader.
        with pytest.raises(duckdb.Error):
            connection.execute("CREATE TABLE copied AS SELECT txt FROM src WHERE region = 'EU'")
        with pytest.raises(OSError) as drained:
            with connection.execute("SELECT * FROM src").to_arrow_reader(65_536) as batches:
                for _ in batches:
                    pass
        assert not isinstance(drained.value, duckdb.Error) and path in str(drained.value)

        cursor = connection.cursor()
        with pytest.raises(duckdb.IOException) as raised:
            duck._materialize_row_policy(
                cursor, None, None, "rows", "SELECT txt FROM src WHERE region = 'EU'", "facts", "src")
        assert str(raised.value) == FILE_ERROR
    finally:
        connection.close()
