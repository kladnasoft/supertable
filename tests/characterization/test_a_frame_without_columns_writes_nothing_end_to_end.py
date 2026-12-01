"""
A frame without columns writes nothing.

``pl.DataFrame()``, ``pl.DataFrame([])`` (an empty batch of records) and an
Arrow table of no fields have no rows and no columns.  Handed to
``DataWriter.write`` as an append, such a frame stored a row: the writer adds
``__timestamp__`` to a frame as a literal, a literal has nothing to take its
height from in a frame of no columns, and the frame came out one row high.
No row id had been reserved for a frame of no rows.  A file of one row that
holds only ``__timestamp__`` joined the table:

    write(pl.DataFrame())   returned (0, 1, 1, 0)
    SELECT * FROM t         [(1, 'a'), (2, 'b'), (None, None)]

No keyed delete could take the row out (it has no row id), and as the first
write of a name it made a table no query could read.

Here, with the real writer and reader, and the table's files read directly:

  * such a frame changes nothing: no row, no file, no new snapshot, and as a
    first write no table;
  * a frame with columns and no rows is written as it was;
  * a keyed write of a frame without columns is refused, as it was;
  * a delete of everything takes no notice of what the frame holds, as it was.
"""
from __future__ import annotations

import os
import uuid

import polars as pl
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from supertable.data_reader import DataReader, engine
from supertable.data_writer import DataWriter
from supertable.simple_table import SimpleTable
from supertable.super_table import SuperTable
from tests.characterization.raw_files_oracle import ORG

ROLE = "superadmin"

#: every way of handing over a frame that has no columns
NOTHING = {
    "pl.DataFrame()": lambda: pl.DataFrame(),
    "pl.DataFrame([])": lambda: pl.DataFrame([]),
    "pa.table({})": lambda: pa.table({}),
    "a frame with its columns dropped": lambda: pl.DataFrame({"k": [1]}).drop("k"),
}


@pytest.fixture
def lake():
    """A table ``t`` of two rows."""
    sup = f"nocol_{uuid.uuid4().hex[:10]}"
    SuperTable(sup, ORG)
    writer = DataWriter(super_name=sup, organization=ORG)
    writer.write(role_name=ROLE, simple_name="t", overwrite_columns=[],
                 data=pl.DataFrame({"k": [1, 2], "v": ["a", "b"]}))
    return sup, writer


def read(sup, sql="SELECT k, v FROM t ORDER BY k"):
    frame, status, message = DataReader(super_name=sup, organization=ORG, query=sql).execute(
        role_name=ROLE, engine=engine.DUCKDB)
    return frame.rows(), str(status).rsplit(".", 1)[-1], message


def snapshot(sup, name="t"):
    return SimpleTable(SuperTable(sup, ORG), name).get_simple_table_snapshot()


def files_as_they_are(sup, name="t"):
    """``[(columns, rows)]`` of the table's files, read with pyarrow."""
    snap, _path = snapshot(sup, name)
    out = []
    for resource in snap["resources"]:
        table = pq.ParquetFile(os.path.join(os.environ["SUPERTABLE_HOME"], resource["file"])).read()
        out.append((table.column_names, table.num_rows))
    return out


@pytest.mark.parametrize("how", list(NOTHING))
def test_appended_to_a_table_it_changes_nothing(lake, how):
    sup, writer = lake
    before, path_before = snapshot(sup)

    returned = writer.write(role_name=ROLE, simple_name="t", overwrite_columns=[], data=NOTHING[how]())

    assert returned == (0, 0, 0, 0)
    assert read(sup, "SELECT * FROM t ORDER BY k")[0] == [(1, "a"), (2, "b")]
    assert read(sup, "SELECT count(*) FROM t")[0] == [(2,)]
    after, path_after = snapshot(sup)
    assert path_after == path_before, "nothing was published"
    assert after["resources"] == before["resources"]
    assert files_as_they_are(sup) == [(["k", "v", "__rowid__", "__timestamp__"], 2)]


def test_three_such_writes_and_then_rows(lake):
    sup, writer = lake
    for how in ("pl.DataFrame()", "pa.table({})", "pl.DataFrame([])"):
        assert writer.write(role_name=ROLE, simple_name="t", overwrite_columns=[], data=NOTHING[how]()) == (0, 0, 0, 0)
    assert writer.write(role_name=ROLE, simple_name="t", overwrite_columns=["k"],
                        data=pl.DataFrame({"k": [2, 3], "v": ["B", "c"]})) == (2, 2, 2, 1)
    assert read(sup)[0] == [(1, "a"), (2, "B"), (3, "c")]
    # every row of the table has a row id, so every row can be deleted by its key
    assert all("__rowid__" in columns for columns, _rows in files_as_they_are(sup))
    assert writer.write(role_name=ROLE, simple_name="t", overwrite_columns=["k"], delete_only=True,
                        data=pl.DataFrame({"k": [1, 2, 3]})) == (1, 0, 0, 3)
    assert read(sup)[0] == []


@pytest.mark.parametrize("how", list(NOTHING))
def test_as_the_first_write_of_a_name_it_makes_no_table(lake, how):
    sup, writer = lake

    assert writer.write(role_name=ROLE, simple_name="fresh", overwrite_columns=[], data=NOTHING[how]()) == (0, 0, 0, 0)

    rows, status, message = read(sup, "SELECT * FROM fresh")
    assert (rows, status) == ([], "ERROR")
    assert "not found" in (message or "").lower(), message
    # and the name is free for the write that brings rows
    assert writer.write(role_name=ROLE, simple_name="fresh", overwrite_columns=[],
                        data=pl.DataFrame({"k": [7]})) == (1, 1, 1, 0)
    assert read(sup, "SELECT k FROM fresh")[0] == [(7,)]


def test_a_frame_with_columns_and_no_rows_is_written_as_it_was(lake):
    sup, writer = lake
    empty = pl.DataFrame({"k": [], "v": []}, schema={"k": pl.Int64, "v": pl.String})

    assert writer.write(role_name=ROLE, simple_name="t", overwrite_columns=[], data=empty) == (2, 0, 0, 0)
    assert writer.write(role_name=ROLE, simple_name="t", overwrite_columns=["k"], data=empty) == (2, 0, 0, 0)

    assert read(sup)[0] == [(1, "a"), (2, "b")]
    assert files_as_they_are(sup) == [(["k", "v", "__rowid__", "__timestamp__"], 2)]


def test_a_keyed_write_of_a_frame_without_columns_is_refused_as_it_was(lake):
    sup, writer = lake
    _before, path_before = snapshot(sup)

    with pytest.raises(ValueError, match="overwrite columns"):
        writer.write(role_name=ROLE, simple_name="t", overwrite_columns=["k"], data=pl.DataFrame())
    with pytest.raises(ValueError, match="overwrite columns"):
        writer.write(role_name=ROLE, simple_name="t", overwrite_columns=["k"], delete_only=True, data=pl.DataFrame())

    assert snapshot(sup)[1] == path_before
    assert read(sup)[0] == [(1, "a"), (2, "b")]


def test_a_delete_of_everything_takes_no_notice_of_the_frame(lake):
    sup, writer = lake

    assert writer.write(role_name=ROLE, simple_name="t", overwrite_columns=[], delete_only=True,
                        data=pl.DataFrame()) == (0, 0, 0, 2)

    assert read(sup)[0] == []
    assert snapshot(sup)[0]["resources"] == []
