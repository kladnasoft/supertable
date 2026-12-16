"""
Every row of a table deleted, and its schema spelling a column two ways, the
table is read as an empty one, through the public writer and reader.

Two ways in:

    a file spelled k1 that a compaction leaves, files spelled K1 it merges:
    the schema lists k1, v, K1
    a table written until a5c33c3 with a user column __ROWID__: the schema
    lists it beside the writer's own __rowid__

Then a delete of every row.  Each read of such a table was refused until a
write brought rows again: ``SELECT *``, ``count(*)``, and for the second any
column at all ("column 'k1' has ambiguous spellings in the empty table
schema").  Such a column is now shown as a read of the files showed it, where
the schema's declarations agree about its type; a legacy spelling of a system
column, which only a file shows, under a suffix, is left out.

``supertable/engine/tests/test_an_emptied_table_is_read_under_the_spelling_met_first.py``
asks the function that writes the empty relation.
"""
from __future__ import annotations

import uuid

import polars as pl
import pytest

from supertable.data_reader import DataReader, engine, query_sql
from supertable.data_writer import DataWriter
from supertable.simple_table import SimpleTable
from supertable.super_table import SuperTable
from tests.characterization.raw_files_oracle import ORG

ROLE = "superadmin"
T = "facts"


class Lake:
    def __init__(self):
        self.sup = f"emptied_{uuid.uuid4().hex[:10]}"
        self.super_table = SuperTable(self.sup, ORG)
        self.writer = DataWriter(super_name=self.sup, organization=ORG)

    def write(self, frame, keys=(), **options):
        return tuple(self.writer.write(role_name=ROLE, simple_name=T, data=pl.DataFrame(frame),
                                       overwrite_columns=list(keys), **options))[2:]

    def schema(self) -> list:
        declared = SimpleTable(self.super_table, T).get_simple_table_snapshot()[0]["schema"]
        return [name for name in declared if not name.startswith("__")]

    def read(self, sql: str) -> pl.DataFrame:
        frame, status, message = DataReader(super_name=self.sup, organization=ORG, query=sql).execute(
            role_name=ROLE, engine=engine.DUCKDB)
        assert str(status).endswith("OK"), message
        return frame


@pytest.fixture
def lake(hermetic_fakeredis):
    yield Lake()


@pytest.fixture
def spelled_k1_and_K1(lake):
    """A compaction leaves the large file (k1) and merges the small ones (K1)."""
    lake.write({"k1": list(range(3000)), "v": [10] * 3000}, keys=["k1"])
    lake.writer.configure_table(role_name=ROLE, simple_name=T, max_memory_chunk_size=4096)
    for k in (3000, 3001):
        lake.write({"K1": [k], "v": [20]}, keys=["K1"])
    lake.writer.compact(role_name=ROLE, simple_name=T, small_only=False)
    assert lake.schema() == ["k1", "v", "K1"]
    return lake


@pytest.mark.parametrize("keys", [(), ("k1",)], ids=["every row at once", "by key"])
def test_the_emptied_table_is_read_as_its_files_were(spelled_k1_and_K1, keys):
    lake = spelled_k1_and_K1
    whole = lake.read(f"SELECT * FROM {T}")
    rows = {"k1": list(range(3002))} if keys else {"k1": [0]}

    assert lake.write(rows, keys=keys, delete_only=True) == (0, 3002)

    assert lake.read(f"SELECT * FROM {T}").equals(whole.clear())
    assert lake.read(f"SELECT count(*) AS n FROM {T}").rows() == [(0,)]
    for name in ("k1", "K1"):
        frame = lake.read(f"SELECT {name}, max(v) OVER () AS m FROM {T}")
        assert frame.height == 0 and frame.columns[0].lower() == "k1"
    columns, rows, _meta = query_sql(ORG, lake.sup, f"SELECT k1, v FROM {T}", 10, engine.DUCKDB, ROLE)
    assert list(columns) == ["k1", "v"] and rows == []
    lake.writer.compact(role_name=ROLE, simple_name=T, small_only=False)
    assert lake.read(f"SELECT count(*) AS n FROM {T}").rows() == [(0,)]


@pytest.mark.parametrize("legacy", [{"__ROWID__": [901, 902]}, {"__ROWID__": ["a", "b"], "__RowId__": [1, None]}])
def test_an_emptied_legacy_table_is_read(lake, monkeypatch, legacy):
    with monkeypatch.context() as before:
        before.setattr(DataWriter, "_refuse_columns_a_read_takes_for_one", staticmethod(lambda columns: None))
        lake.write({"k": [1, 2], **legacy})

    assert lake.write({"k": [1]}, delete_only=True) == (0, 2)

    assert lake.read(f"SELECT * FROM {T}").equals(pl.DataFrame({"k": []}, schema={"k": pl.Int64}))
    assert lake.read(f"SELECT k FROM {T}").height == 0
    assert lake.read(f"SELECT count(*) AS n FROM {T}").rows() == [(0,)]
    assert lake.write({"k": [7]}, keys=["k"]) == (1, 0)
    assert lake.read(f"SELECT * FROM {T}").rows() == [(7,)]


def test_a_legacy_table_emptied_by_key_is_read(lake, monkeypatch):
    """One spelling of a system column, in every file: a delete of every key
    takes its files out with their rows, and the table is empty."""
    with monkeypatch.context() as before:
        before.setattr(DataWriter, "_refuse_columns_a_read_takes_for_one", staticmethod(lambda columns: None))
        lake.write({"k": [1, 2], "__ROWID__": [901, 902]})
        lake.write({"k": [3], "__ROWID__": [903]})

    assert lake.write({"k": [1, 2, 3]}, keys=["k"], delete_only=True) == (0, 3)

    assert lake.read(f"SELECT * FROM {T}").equals(pl.DataFrame({"k": []}, schema={"k": pl.Int64}))
    assert lake.read(f"SELECT count(*) AS n FROM {T}").rows() == [(0,)]
