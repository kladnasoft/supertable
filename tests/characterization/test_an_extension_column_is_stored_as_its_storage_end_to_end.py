"""
A column of an extension type is written as its storage type is: stored
exactly, or refused with the reason.

``supertable/tests/test_an_extension_type_is_taken_as_its_storage.py`` says
what was wrong: the writer's checks look at types, and saw none under the
name of an Arrow extension type (``pa.opaque``, a registered
``pa.ExtensionType``) or of a polars one.  A table handed over with
``extension<timestamp[s]>`` 2^63-1 was stored as -1 s under a success
return, a time of day of 24:00 as NULL, a NULL map as an empty one.

Here the real writer is handed such tables in every write mode, and the
table is read back from its files and through ``DataReader``.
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
BIG = 2 ** 63 - 1
M = pa.map_(pa.string(), pa.int64())


class Named(pa.ExtensionType):
    def __init__(self, storage):
        super().__init__(storage, "supertable.tests.named_end_to_end")

    def __arrow_ext_serialize__(self):
        return b""

    @classmethod
    def __arrow_ext_deserialize__(cls, storage_type, serialized):
        return cls(storage_type)


try:
    pa.register_extension_type(Named(pa.int8()))
except pa.ArrowKeyError:
    pass


def named(column):
    return pa.ExtensionArray.from_storage(Named(column.type), column)


def opaque(column):
    return pa.ExtensionArray.from_storage(pa.opaque(column.type, "thing", "vendor"), column)


WRAPPERS = [named] + ([opaque] if hasattr(pa, "opaque") else [])
by_name = pytest.mark.parametrize("wrap", WRAPPERS, ids=lambda wrap: wrap.__name__)


@pytest.fixture
def lake():
    sup = f"ext_{uuid.uuid4().hex[:10]}"
    SuperTable(sup, ORG)
    return sup, DataWriter(super_name=sup, organization=ORG)


def read(sup, sql):
    frame, status, message = DataReader(super_name=sup, organization=ORG, query=sql).execute(
        role_name=ROLE, engine=engine.DUCKDB)
    assert str(status).endswith("OK"), f"{message} :: {sql}"
    return frame


def files(sup, table):
    snapshot, _path = SimpleTable(SuperTable(sup, ORG), table).get_simple_table_snapshot()
    held = [pq.ParquetFile(os.path.join(os.environ["SUPERTABLE_HOME"], resource["file"])).read()
            for resource in snapshot["resources"]]
    return pa.concat_tables(held).sort_by("k"), snapshot


def table_of(column, keys=None):
    keys = list(range(len(column))) if keys is None else keys
    return pa.table({"k": pa.array(keys, pa.int64()), "c": column})


OUT_OF_RANGE = {
    "seconds": (lambda: pa.array([BIG, 7], pa.timestamp("s")), "does not fit in milliseconds"),
    "a duration": (lambda: pa.array([-BIG - 1, 7], pa.duration("s")), "does not fit in milliseconds"),
    "a time of 24:00": (lambda: pa.array([86_400, 1], pa.time32("s")), "time of day outside"),
    "a time below zero": (lambda: pa.array([-1, 1], pa.time32("ms")), "time of day outside"),
}


@by_name
@pytest.mark.parametrize("case", sorted(OUT_OF_RANGE))
def test_a_first_write_of_a_value_out_of_range_is_refused_and_leaves_no_table(lake, case, wrap):
    sup, writer = lake
    make, reason = OUT_OF_RANGE[case]
    with pytest.raises(ValueError, match=reason):
        writer.write(role_name=ROLE, simple_name="t", data=table_of(wrap(make())), overwrite_columns=[])
    assert not writer.catalog.leaf_exists(ORG, sup, "t")


@by_name
@pytest.mark.parametrize("mode", ["append", "upsert", "newer_than"])
def test_it_is_refused_in_every_mode_that_stores_rows_and_the_table_stays(lake, mode, wrap):
    sup, writer = lake
    seconds = lambda values: pa.array(values, pa.timestamp("s"))
    writer.write(role_name=ROLE, simple_name="t", data=table_of(seconds([1, 2])), overwrite_columns=["k"])
    options = {"append": dict(overwrite_columns=[]), "upsert": dict(overwrite_columns=["k"]),
               "newer_than": dict(overwrite_columns=["k"], newer_than="c")}[mode]
    with pytest.raises(ValueError, match="'c' holds a value in seconds that does not fit in milliseconds"):
        writer.write(role_name=ROLE, simple_name="t", data=table_of(wrap(seconds([BIG, 7]))), **options)
    assert read(sup, "SELECT k, epoch(c)::BIGINT FROM t ORDER BY k").rows() == [(0, 1), (1, 2)]

    # in range it is the write its storage is
    assert tuple(writer.write(role_name=ROLE, simple_name="t", data=table_of(wrap(seconds([5, 7]))), **options))[:3] \
        == tuple(writer.write(role_name=ROLE, simple_name="u", data=table_of(seconds([5, 7])), overwrite_columns=["k"]))[:3]
    expected = [(0, 1), (0, 5), (1, 2), (1, 7)] if mode == "append" else [(0, 5), (1, 7)]
    assert read(sup, "SELECT k, epoch(c)::BIGINT FROM t ORDER BY k, 2").rows() == expected


@by_name
def test_a_null_map_is_stored_null(lake, wrap):
    sup, writer = lake
    columns = pa.table({
        "k": pa.array([0, 1, 2], pa.int64()),
        "m": wrap(pa.array([[("a", 1)], None, []], M)),
        "s": pa.StructArray.from_arrays([wrap(pa.array([[("a", 1)], None, []], M))], names=["m"]),
    })
    assert tuple(writer.write(role_name=ROLE, simple_name="t", data=columns, overwrite_columns=[]))[:3] == (3, 3, 3)
    held, _snapshot = files(sup, "t")
    assert [row is None for row in held.column("m").to_pylist()] == [False, True, False]
    assert [row["m"] is None for row in held.column("s").to_pylist()] == [False, True, False]
    assert read(sup, "SELECT k, m IS NULL, s.m IS NULL, len(m) FROM t ORDER BY k").rows() == [
        (0, False, False, 1), (1, True, True, None), (2, False, False, 0)]


@by_name
def test_a_delete_keyed_on_an_extension_column_removes_the_row(lake, wrap):
    sup, writer = lake
    writer.write(role_name=ROLE, simple_name="t", data=table_of(pa.array(["a", "b", "c"])), overwrite_columns=[])
    keys = pa.table({"k": wrap(pa.array([1], pa.int64()))})
    assert tuple(writer.write(role_name=ROLE, simple_name="t", data=keys, overwrite_columns=["k"], delete_only=True))[3] == 1
    assert read(sup, "SELECT k FROM t ORDER BY k").rows() == [(0,), (2,)]
    # a delete stores nothing: a column it does not use is not looked at, as before
    unused = pa.table({"k": pa.array([2], pa.int64()), "c": wrap(pa.array([BIG], pa.timestamp("s")))})
    writer.write(role_name=ROLE, simple_name="t", data=unused, overwrite_columns=["k"], delete_only=True)
    assert read(sup, "SELECT k FROM t ORDER BY k").rows() == [(0,)]


HARMLESS = {
    "whole numbers": lambda: pa.array([1, None, -3], pa.int64()),
    "text": lambda: pa.array(["a", None, "c"]),
    "sixteen bytes": lambda: pa.array([b"0123456789abcdef", None, b"fedcba9876543210"], pa.binary(16)),
    "a zoned timestamp": lambda: pa.array([1, None, 3], pa.timestamp("us", "UTC")),
    "seconds in range": lambda: pa.array([1, None, -3], pa.timestamp("s")),
    "a list of floats": lambda: pa.array([[1.5, None], None, []], pa.list_(pa.float64())),
    "a map without a NULL": lambda: pa.array([[("a", 1)], [], [("b", None)]], M),
}


@by_name
@pytest.mark.parametrize("case", sorted(HARMLESS))
def test_a_harmless_extension_column_is_stored_as_its_storage_is(lake, case, wrap):
    sup, writer = lake
    column = HARMLESS[case]()
    under = writer.write(role_name=ROLE, simple_name="under", data=table_of(wrap(column)), overwrite_columns=["k"])
    plain = writer.write(role_name=ROLE, simple_name="plain", data=table_of(column), overwrite_columns=["k"])
    assert tuple(under) == tuple(plain)
    (held_under, snap_under), (held_plain, snap_plain) = files(sup, "under"), files(sup, "plain")
    assert held_under.schema.field("c").type == held_plain.schema.field("c").type
    assert held_under.column("c").to_pylist() == held_plain.column("c").to_pylist()
    assert snap_under["schema"] == snap_plain["schema"]
    assert read(sup, "SELECT * FROM under ORDER BY k").equals(read(sup, "SELECT * FROM plain ORDER BY k"))


@pytest.mark.skipif(not hasattr(pl, "Extension"), reason="this polars has no extension type")
def test_a_polars_extension_column_is_checked_and_stored_as_its_storage(lake):
    sup, writer = lake
    under = lambda series: series.ext.to(pl.Extension("supertable.tests.tag", series.dtype, None))
    days = lambda values: pl.Series(values, dtype=pl.Int32).cast(pl.Date)
    for column in (under(days([1, 2 ** 31 - 1])),
                   pl.DataFrame({"d": under(days([1, 2 ** 31 - 1]))}).select(s=pl.struct("d")).to_series(),
                   pl.DataFrame({"d": under(days([1, 2 ** 31 - 1]))}).select(s=pl.concat_list("d")).to_series()):
        with pytest.raises(ValueError, match="reads as infinity"):
            writer.write(role_name=ROLE, simple_name="t", data=pl.DataFrame({"k": [0, 1], "c": column}),
                         overwrite_columns=[])
        assert not writer.catalog.leaf_exists(ORG, sup, "t")

    writer.write(role_name=ROLE, simple_name="under", overwrite_columns=["k"],
                 data=pl.DataFrame({"k": under(pl.Series([0, 1])), "c": under(days([1, 2]))}))
    writer.write(role_name=ROLE, simple_name="plain", overwrite_columns=["k"],
                 data=pl.DataFrame({"k": [0, 1], "c": days([1, 2])}))
    (held_under, snap_under), (held_plain, snap_plain) = files(sup, "under"), files(sup, "plain")
    assert held_under.select(["k", "c"]).to_pylist() == held_plain.select(["k", "c"]).to_pylist()
    assert snap_under["schema"] == snap_plain["schema"]
    # and it is a key like its storage: the row is replaced, not stored twice
    writer.write(role_name=ROLE, simple_name="under", overwrite_columns=["k"],
                 data=pl.DataFrame({"k": under(pl.Series([1])), "c": under(days([9]))}))
    assert read(sup, "SELECT k, c - DATE '1970-01-01' FROM under ORDER BY k").rows() == [(0, 1), (1, 9)]
