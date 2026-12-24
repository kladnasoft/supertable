"""
Every Parquet file the writer stores is one whole file, whichever encoder
made it.

A frame that holds a NaN is encoded by Arrow first, and by polars when Arrow
refuses it: it does a column of vectors (a fixed-size list) in which a row has
none.  Both wrote into one buffer.  The Arrow writer that had given up wrote
its footer into it once more when it was freed, in front of the polars file,
and every page of that file was then looked for in the wrong place.  The write
reported success, and so did a compaction that replaced healthy files by such
a file; no read of the table, keyed write or compaction worked after it.
"""
from __future__ import annotations

import io
import uuid

import polars as pl
import pyarrow.parquet as pq
import pytest

import supertable.processing as processing
from supertable.data_writer import DataWriter
from supertable.mirroring.mirror_formats import MirrorFormats
from supertable.simple_table import SimpleTable
from supertable.super_table import SuperTable

ORG = "kladna-soft"
ROLE = "superadmin"
T = "vectors"
NAN = float("nan")
VECTOR = pl.Array(pl.Float32, 3)


def _frame(ids, vectors, scores, first="vec") -> pl.DataFrame:
    vectors = pl.Series("vec", vectors, dtype=VECTOR)
    if first == "in a struct":
        vectors = pl.DataFrame({"vec": vectors}).select(pl.struct("vec").alias("vec")).to_series()
    return pl.DataFrame({"vec": vectors, "id": ids, "score": scores})


class Lake:
    def __init__(self):
        self.sup = f"whole_{uuid.uuid4().hex[:10]}"
        self.super_table = SuperTable(self.sup, ORG)
        self.storage = self.super_table.storage
        self.writer = DataWriter(super_name=self.sup, organization=ORG)

    def write(self, frame, keys=(), **options):
        return tuple(self.writer.write(role_name=ROLE, simple_name=T, data=frame,
                                       overwrite_columns=list(keys), **options))[2:]

    def files(self) -> list:
        return [r["file"] for r in SimpleTable(self.super_table, T).get_simple_table_snapshot()[0]["resources"]]

    def ids(self) -> list:
        """Of the files as they are stored, each whole."""
        out = []
        for file in self.files():
            data = self.storage.read_bytes(file)
            assert data[:4] == b"PAR1" == data[-4:]
            out += pl.read_parquet(io.BytesIO(data)).get_column("id").to_list()
        return sorted(out)


@pytest.fixture
def lake(hermetic_fakeredis):
    yield Lake()


@pytest.mark.parametrize("first", ["vec", "in a struct"])
def test_a_write_with_a_vector_that_is_not_there_and_a_nan(lake, first):
    assert lake.write(_frame([1, 2, 3], [[1, 2, 3], None, [4, 5, 6]], [0.5, NAN, 0.7], first)) == (3, 0)
    assert lake.ids() == [1, 2, 3]
    assert lake.write(_frame([2], [[7, 8, 9]], [1.0], first), ["id"]) == (1, 1)


def test_the_nan_may_be_inside_a_vector(lake):
    lake.write(_frame([1, 2, 3], [[1, NAN, 3], None, [4, 5, 6]], [0.5, 0.6, 0.7]))
    assert lake.ids() == [1, 2, 3]


@pytest.mark.parametrize("how", ["compact()", "an append that merges"])
def test_a_merge_of_healthy_files(lake, how):
    """One file has the row without a vector and the other the NaN."""
    if how != "compact()":
        lake.writer.configure_table(role_name=ROLE, simple_name=T, max_overlapping_files=2)
    lake.write(_frame([1, 2, 3], [[1, 2, 3], None, [4, 5, 6]], [0.5, 0.6, 0.7]))
    lake.write(_frame([4], [[7, 8, 9]], [NAN]))
    if how == "compact()":
        lake.writer.compact(role_name=ROLE, simple_name=T)
    assert len(lake.files()) == 1
    assert lake.ids() == [1, 2, 3, 4]


def test_the_copy_a_mirror_is_given_after_a_delete(lake):
    MirrorFormats.enable_with_lock(lake.super_table, "PARQUET")
    lake.write(_frame([1, 2, 3, 4], [[1, 2, 3], None, [4, 5, 6], [1, 1, 1]], [0.5, NAN, 0.7, 0.8]))
    assert lake.write(pl.DataFrame({"id": [4]}), ["id"], delete_only=True) == (0, 1)
    live = [f for f in lake.storage.get_directory_structure(f"{ORG}/{lake.sup}/tables/{T}/mirror_live")]
    assert live
    for name in live:
        data = lake.storage.read_bytes(f"{ORG}/{lake.sup}/tables/{T}/mirror_live/{name}")
        assert data[:4] == b"PAR1"
        assert pl.read_parquet(io.BytesIO(data)).get_column("id").to_list() == [1, 2, 3]


def test_a_local_path_gets_the_same_file(tmp_path):
    frame = _frame([1, 2, 3], [[1, 2, 3], None, [4, 5, 6]], [0.5, NAN, 0.7])
    processing.write_parquet_with_safe_statistics(frame, str(tmp_path / "f.parquet"), 1, statistics_safe=False)
    assert pl.read_parquet(tmp_path / "f.parquet").equals(frame, null_equal=True)


@pytest.mark.parametrize("what", ["bytes in front", "rows missing", "cut short"])
@pytest.mark.parametrize("frame", ["finite", "with a NaN"])
def test_what_is_no_whole_file_is_not_stored(lake, monkeypatch, what, frame):
    """Whatever an encoder returns: the write fails and the table is as it was."""
    lake.write(_frame([1], [[1, 2, 3]], [0.5]))
    real = pl.DataFrame.write_parquet

    def broken(self, file, **options):
        out = io.BytesIO()
        real(self.head(0) if what == "rows missing" else self, out, **options)
        file.write({"bytes in front": b"\x15\x04" + out.getvalue(), "cut short": out.getvalue()[:-1]}.get(
            what, out.getvalue()))

    monkeypatch.setattr(pl.DataFrame, "write_parquet", broken)
    monkeypatch.setattr(processing.pq, "write_table",
                        lambda table, where, **options: broken(pl.from_arrow(table), where, compression="zstd"))
    before = lake.files()
    with pytest.raises(processing.NotAParquetFile):
        lake.write(_frame([2], [[1, 2, 3]], [0.5 if frame == "finite" else NAN]))
    assert lake.files() == before
    assert lake.ids() == [1]


def test_a_file_whose_footer_arrow_does_not_take_is_still_checked():
    frame = pl.DataFrame({"n": pl.Series([1, None], dtype=pl.Int128)})
    out = io.BytesIO()
    assert processing.write_parquet_with_safe_statistics(frame, out, 1, statistics_safe=True) is None
    with pytest.raises(Exception):
        pq.read_metadata(io.BytesIO(out.getvalue()))
    with pytest.raises(processing.NotAParquetFile):
        processing._footer_of_a_whole_file(out, 3)
