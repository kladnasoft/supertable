"""What the files of a filtered table raise is told in the library's words.

A read's set-up opens the files of each table to make its view, before a row
filter's copy of the permitted rows is made.  What DuckDB raises there for a
table a row filter holds (a role's, or a share's) is not the caller's to
see: its text names the data file by its absolute path, and can hold a value
of a row the filter hides.  ``_told_of_files`` gives the caller the
library's words instead, as the copy does, and decides by the type of the
error alone.

What is no failure of the files stays as it is: DuckDB's errors for the
statement or the memory, an interrupted read, a database DuckDB can no longer
use, and the library's own policy refusals. Storage paths are private
for every caller. Conversion errors name the type or filter check.
"""

from __future__ import annotations

from types import SimpleNamespace

import duckdb
import pytest

from supertable.engine import duckdb as duck

PATH = "/srv/lake/acme/tables/facts/data/part-0001.parquet"
TOLD = "Could not read the data files for table alias 'facts'."


def _reflection(where_clause="region = 'EU'"):
    return SimpleNamespace(rbac_views={"facts": SimpleNamespace(where_clause=where_clause),
                                       "plain": SimpleNamespace(where_clause=None)})


@pytest.mark.parametrize("error,told_as", [
    (duckdb.IOException(f'IO Error: No files found that match the pattern "{PATH}"'), duckdb.IOException),
    (duckdb.HTTPException(f"HTTP Error: 404 {PATH}"), duckdb.HTTPException),
    (duckdb.InvalidInputException(f'Failed to read file "{PATH}": ZSTD Decompression failure'), duckdb.IOException),
    (duckdb.InvalidInputException(f"No magic bytes found at end of file '{PATH}'"), duckdb.IOException),
    (duckdb.ConversionException("Could not convert string 'a value of a hidden row' to INT64"), duckdb.IOException),
    (duckdb.PermissionException(f"File {PATH} is disabled by configuration"), duckdb.IOException),
])
def test_a_failure_of_the_files_is_told_in_the_librarys_words(error, told_as):
    told = duck._told_of_files(error, "facts", _reflection())
    if isinstance(error, duckdb.ConversionException):
        assert type(told) is duckdb.ConversionException
        assert str(told) == "Could not convert a value for table alias 'facts'. Check the column types and row filter."
    else:
        assert type(told) is told_as
        assert str(told) == TOLD
    assert PATH not in str(told) and "IO Error" not in str(told)


@pytest.mark.parametrize("error", [
    duckdb.TransactionException('TransactionContext Error: Catalog write-write conflict on create with "v"'),
    duckdb.ConnectionException("Connection Error: Connection already closed!"),
    duckdb.IOException("IO Error: Could not create directory '/srv/spill/duckdb_temp': Permission denied"),
    duckdb.InvalidInputException("Invalid Input Error: a value of a hidden row is not allowed here"),
    duckdb.OutOfRangeException("Out of Range Error: Overflow in multiplication of INT64 (987654321 * 99)"),
    duckdb.NotImplementedException(f"Not implemented Error: Unsupported compression codec in '{PATH}'"),
    duckdb.SerializationException(f"Serialization Error: Failed to deserialize the footer of '{PATH}'"),
    duckdb.TypeMismatchException("Type Mismatch Error: a value of a hidden row"),
    duckdb.DependencyException("Dependency Error: v depends on w"),
])
def test_any_other_error_duckdb_raises_there_is_told_as_the_files_and_never_in_its_words(error):
    """Whatever else DuckDB raises while a filtered table's files are made
    ready is told the same way: the class alone decides, and DuckDB's text,
    which goes to the operator's log, can hold a path or a value whatever its
    class.  For an error that is no fault of the data files (a conflict of
    the catalog, a closed connection, a spill directory that cannot be
    written) the words say less than DuckDB's would."""
    told = duck._told_of_files(error, "facts", _reflection())
    if isinstance(error, duckdb.OutOfRangeException):
        assert type(told) is duckdb.OutOfRangeException
        assert str(told) == "Could not represent a value in range for table alias 'facts'. Check the column types and row filter."
    else:
        assert type(told) is duckdb.IOException
        assert str(told) == TOLD
    assert PATH not in str(told) and "IO Error" not in str(told)


@pytest.mark.parametrize("error", [
    duckdb.BinderException('Referenced column "x" not found'),
    duckdb.CatalogException("Table with name t does not exist"),
    duckdb.ParserException("syntax error at or near"),
    duckdb.OutOfMemoryException("could not allocate block of size 256.0 KiB"),
    duckdb.InterruptException("INTERRUPT Error: Interrupted!"),
    duckdb.FatalException("FATAL Error: database has been invalidated"),
    duckdb.InternalException("INTERNAL Error: an assertion failed"),
    PermissionError("No column is visible under the table's column policy."),
    ValueError("this table's column has several types"),
    OSError(f"[Errno 2] No such file or directory: '{PATH}'"),
    TimeoutError("timed out"),
])
def test_what_is_no_failure_of_the_files_stays_as_it_is(error):
    told = duck._told_of_files(error, "facts", _reflection())
    if type(error) is OSError:
        assert type(told) is OSError and str(told) == TOLD
    else:
        assert told is error
    assert PATH not in str(told) and "IO Error" not in str(told)


@pytest.mark.parametrize("alias,reflection", [
    ("plain", _reflection()),                       # a table no row filter holds
    ("facts", _reflection(where_clause=None)),      # a column list without a row filter
    ("facts", SimpleNamespace()),                   # no access rules at all
    (None, _reflection()),                          # no table's files were being made ready
    ("other", _reflection()),                       # a table the rules do not name
])
def test_an_error_of_a_table_no_row_filter_holds_stays_as_it_is(alias, reflection):
    error = duckdb.IOException(f'IO Error: No files found that match the pattern "{PATH}"')
    told = duck._told_of_files(error, alias, reflection)
    assert type(told) is duckdb.IOException
    assert str(told) == (f"Could not read the data files for table alias {alias!r}." if alias else
                         "Could not read the data files. Check that the table is still available.")
    assert PATH not in str(told) and "IO Error" not in str(told)


def test_a_conversion_failure_while_draining_a_stream_is_not_a_file_failure():
    failure = OSError("Conversion Error: Could not convert string 'bad.parquet' to INT32")
    assert duck._told_of_files(failure, None, None) is failure


@pytest.mark.parametrize("text", [
    "Invalid Error: Prefetch registered for bytes outside file: {}, attempted range: [4, 260), file size: 3",
    "Invalid Input Error: File '{}' too small to be a Parquet file",
    "Invalid Input Error: Footer length error in file '{}'",
    "Invalid Input Error: Failed to read Parquet file \"{}\": row group does not have enough columns",
    "Invalid Input Error: Invalid string encoding found in Parquet file \"{}\": value \"\\xFF\" is not valid UTF8!",
])
def test_a_file_that_was_replaced_under_a_stream_is_not_named(text):
    """Seen of the first: a shorter file in the place of one a read had begun."""
    for path in (PATH, "s3://lake/acme/tables/facts/data/part-0001.parquet"):
        told = duck._told_of_files(OSError(text.format(path)), None, None)
        assert type(told) is OSError
        assert str(told) == "Could not read the data files. Check that the table is still available."


@pytest.mark.parametrize("kind", [TimeoutError, ConnectionError])
def test_an_errno_message_may_contain_a_slash_without_naming_a_file(kind):
    failure = kind("[Errno 110] socket read/write timed out")
    assert duck._told_of_files(failure, None, None) is failure
    failure = kind(110, "storage connection failed", PATH)
    told = duck._told_of_files(failure, None, None)
    assert type(told) is kind and "data files" in str(told)
    assert PATH not in str(told) and "/" not in str(told)
