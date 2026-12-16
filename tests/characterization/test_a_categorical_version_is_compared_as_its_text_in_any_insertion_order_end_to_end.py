"""A Categorical version is compared as its text, whatever order its
categories were met in, and its greatest value is taken in the Categorical
itself.

Polars numbers a category by when it is first met; the text order is
another.  ``"v20"`` met before ``"v100"`` has the smaller number and the
greater text: the version ``"v100"`` is older than ``"v20"``, and ``"v15"``
too.  A test whose values were met in their text order could not tell the
two orders apart.  The greatest stored version of a key is taken in the
Categorical, not after a cast of every stored row to text (N32).
"""

from __future__ import annotations

import dataclasses
import uuid

import polars as pl
import pytest

from supertable import processing
from supertable.data_reader import DataReader, engine
from supertable.data_writer import DataWriter
from supertable.processing import _greatest_version, _is_newer
from supertable.super_table import SuperTable


ORG = "kladna-soft"
ROLE = "superadmin"
TABLE = "facts"


@pytest.fixture
def versions():
    """Three texts of one fresh prefix, met in the order v20, v100, v15."""
    prefix = f"r{uuid.uuid4().hex[:8]}_"
    texts = {name: prefix + name for name in ("v20", "v100", "v15")}
    for name in ("v20", "v100", "v15"):
        pl.Series([texts[name]], dtype=pl.Categorical)
    return texts


@pytest.fixture(params=[False, True], ids=["join", "probe"])
def lake(request, monkeypatch):
    monkeypatch.setattr(processing, "settings", dataclasses.replace(
        processing.settings, SUPERTABLE_DUCKDB_WRITE_PROBE=request.param,
    ))
    name = f"categorical_order_{uuid.uuid4().hex[:8]}"
    SuperTable(name, ORG)
    return name, DataWriter(super_name=name, organization=ORG)


def _rows(lake):
    frame, status, message = DataReader(
        super_name=lake[0], organization=ORG, query=f"SELECT k, CAST(v AS VARCHAR) AS v FROM {TABLE}",
    ).execute(role_name=ROLE, engine=engine.DUCKDB)
    assert str(status).split(".")[-1] == "OK", message
    return sorted(frame.rows())


def test_the_greatest_categorical_version_is_the_greatest_text_and_stays_categorical(versions):
    frame = pl.DataFrame({"k": [1, 1, 1], "v": pl.Series(
        [versions["v20"], versions["v100"], versions["v15"]], dtype=pl.Categorical)})
    stored = frame.schema["v"]           # the type a file's rows come in
    greatest = frame.group_by("k").agg(_greatest_version("v", stored, stored).alias("g"))
    assert greatest.schema["g"] == pl.Categorical
    assert greatest.get_column("g").cast(pl.String).to_list() == [versions["v20"]]


def test_a_categorical_version_is_newer_by_its_text(versions):
    pair = pl.DataFrame({
        "incoming": pl.Series([versions["v100"], versions["v15"], versions["v20"]], dtype=pl.Categorical),
        "live": pl.Series([versions["v20"], versions["v100"], versions["v15"]], dtype=pl.Categorical),
    })
    kind = pair.schema["incoming"]
    newer = pair.select(_is_newer(pl.col("incoming"), pl.col("live"), kind, pair.schema["live"]))
    assert newer.to_series().to_list() == [False, True, True]


@pytest.mark.parametrize("kind", [pl.Categorical, pl.String])
@pytest.mark.parametrize("stored", [pl.Categorical, pl.String])
def test_a_version_older_by_its_text_is_stale_whatever_order_its_categories_were_met_in(lake, versions, kind, stored):
    writer = lake[1]
    live = pl.DataFrame({"k": [1, 1], "v": pl.Series([versions["v20"], versions["v100"]], dtype=stored)})
    writer.write(ROLE, TABLE, live, [])
    for older in ("v100", "v15"):
        frame = pl.DataFrame({"k": [1], "v": pl.Series([versions[older]], dtype=kind)})
        assert writer.write(ROLE, TABLE, frame, ["k"], newer_than="v") == (2, 0, 0, 0), older
    assert _rows(lake) == [(1, versions["v100"]), (1, versions["v20"])]
    newer = pl.DataFrame({"k": [1], "v": pl.Series([versions["v20"] + "0"], dtype=kind)})
    assert writer.write(ROLE, TABLE, newer, ["k"], newer_than="v") == (2, 1, 1, 2)
    assert _rows(lake) == [(1, versions["v20"] + "0")]
