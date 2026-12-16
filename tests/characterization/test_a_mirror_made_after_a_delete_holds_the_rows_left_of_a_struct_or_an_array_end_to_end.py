"""
A mirror made after a delete holds the rows the table has left, when the
table has a struct or a fixed-size list with a NULL row.

The mirrors are handed each data file with its deleted rows filtered out
(``supertable/mirroring/mirror_live.py``), and the mirror asks of that frame
whether its floats allow statistics (``processing.parquet_statistics_are_safe``)
before it writes it.  A filter that keeps whole runs of rows gives polars a
cut of the file, which polars hands to Arrow with an offset pyarrow reads
other rows by (see ``supertable/tests/test_a_polars_column_is_handed_to_arrow_with_its_own_rows.py``):
over a struct with a NULL row the question raised ``ArrowInvalid``, the
mirror was not made, and its folder kept the rows the delete took out of the
table, while the delete itself reported success; over a fixed-size list
pyarrow stopped the process that made the delete (SIGABRT).

Whether a filter gives polars a cut depends on how many threads polars has:
with ``POLARS_MAX_THREADS=4`` the delete of the first two rows of a file of a
fixed-size list stopped the process, with 16 it did not.  The process of its
own below has four.
"""
from __future__ import annotations

import datetime as dt
import io
import os
import subprocess
import sys
import uuid
from pathlib import Path

import polars as pl
import pytest

from supertable.data_reader import DataReader, engine
from supertable.data_writer import DataWriter
from supertable.mirroring.mirror_formats import MirrorFormats
from supertable.super_table import SuperTable

ORG = "kladna-soft"
ROLE = "superadmin"
REPO = Path(__file__).resolve().parents[2]
NULLS = (3, 9)
STRUCT = pl.Struct({"d": pl.Date, "n": pl.Float64})


def frame(first, last, dtype, value):
    return pl.DataFrame({"k": list(range(first, last)),
                         "s": pl.Series([None if at in NULLS else value(at) for at in range(first, last)], dtype=dtype)})


def in_struct(at):
    return {"d": dt.date(2024, 1, 1) + dt.timedelta(days=at), "n": at / 2}


@pytest.mark.parametrize("dead", [[0, 1], [10, 11], [5], [0, 1, 2, 3, 4, 5, 6, 7, 8]],
                         ids=["the first rows", "the last rows", "a row inside", "all rows but the last three"])
def test_the_parquet_mirror_after_a_delete_holds_the_rows_left(dead):
    sup = f"mirror_{uuid.uuid4().hex[:10]}"
    held = SuperTable(sup, ORG)
    writer = DataWriter(super_name=sup, organization=ORG)
    MirrorFormats.set_with_lock(held, ["PARQUET"])
    writer.write(role_name=ROLE, simple_name="t", data=frame(0, 12, STRUCT, in_struct), overwrite_columns=[])
    result = writer.write(role_name=ROLE, simple_name="t", data=pl.DataFrame({"k": dead}),
                          overwrite_columns=["k"], delete_only=True)
    assert tuple(result)[3] == len(dead)
    left = sorted(row for row in frame(0, 12, STRUCT, in_struct).rows() if row[0] not in dead)

    read, status, message = DataReader(super_name=sup, organization=ORG, query="SELECT k, s FROM t").execute(
        role_name=ROLE, engine=engine.DUCKDB)
    assert str(status).endswith("OK"), message
    assert sorted(read.rows()) == left

    folder = f"{ORG}/{sup}/parquet/t/files"
    mirrored = sorted(row for path in held.storage.list_files(folder, "*.parquet")
                      for row in pl.read_parquet(io.BytesIO(held.storage.read_bytes(path))).select("k", "s").rows())
    assert mirrored == left                                  # was: every row, the deleted ones too


IN_A_PROCESS = """
import io, sys
sys.path.insert(0, sys.argv[1])
from tests.characterization.harness import bootstrap_hermetic_env, install_fake_redis
bootstrap_hermetic_env(sys.argv[2])
install_fake_redis()
import polars as pl
from supertable.data_writer import DataWriter
from supertable.mirroring.mirror_formats import MirrorFormats
from supertable.super_table import SuperTable
import datetime as dt
dtype, value = {
    "array": (pl.Array(pl.Float64, 2), lambda at: [at / 2, None]),
    "struct": (pl.Struct({"d": pl.Date, "n": pl.Float64}), lambda at: {"d": dt.date(2024, 1, 1 + at), "n": at / 2}),
}[sys.argv[3]]
rows = lambda first, last: pl.DataFrame({"k": list(range(first, last)), "s": pl.Series(
    [None if at in (3, 9) else value(at) for at in range(first, last)], dtype=dtype)})
held = SuperTable("mirror_array", "kladna-soft")
writer = DataWriter(super_name="mirror_array", organization="kladna-soft")
MirrorFormats.set_with_lock(held, ["PARQUET"])
writer.write(role_name="superadmin", simple_name="t", data=rows(0, 12), overwrite_columns=[])
writer.write(role_name="superadmin", simple_name="t", data=pl.DataFrame({"k": [0, 1]}), overwrite_columns=["k"],
             delete_only=True)
folder = "kladna-soft/mirror_array/parquet/t/files"
plain = lambda value: value if value is None or isinstance(value, dict) else list(value)
mirrored = sorted((k, plain(s)) for path in held.storage.list_files(folder, "*.parquet")
                  for k, s in pl.read_parquet(io.BytesIO(held.storage.read_bytes(path))).select("k", "s").rows())
print("RIGHT" if mirrored == sorted((k, plain(s)) for k, s in rows(2, 12).rows()) else f"WRONG {mirrored}")
"""


@pytest.mark.parametrize("kind", ["array", "struct"], ids=["a fixed-size list", "a struct"])
def test_a_delete_on_a_mirrored_table_does_not_stop_the_process_and_the_mirror_holds_the_rows_left(tmp_path, kind):
    # pyarrow stopped the process (SIGABRT), so the delete runs in a process of its own, with four threads.
    ran = subprocess.run([sys.executable, "-c", IN_A_PROCESS, str(REPO), str(tmp_path), kind],
                         capture_output=True, text=True, timeout=300, env={**os.environ, "POLARS_MAX_THREADS": "4"})
    assert ran.returncode == 0 and ran.stdout.strip().splitlines()[-1:] == ["RIGHT"], (ran.returncode, ran.stderr[-600:])
