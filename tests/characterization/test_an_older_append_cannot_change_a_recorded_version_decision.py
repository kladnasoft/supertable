"""An older writer changes the schema while retaining unknown fields."""
from __future__ import annotations

import dataclasses
import json
import uuid

import polars as pl
import pytest

from supertable import processing
from supertable.data_reader import DataReader, engine
from supertable.data_writer import DataWriter
from supertable.super_table import SuperTable


ORG = "kladna-soft"
ROLE = "superadmin"
TABLE = "facts"
ORDER = ["b", "a"]                     # against the text order


@pytest.fixture(params=[False, True], ids=["join", "probe"])
def lake(request, monkeypatch):
    monkeypatch.setattr(processing, "settings", dataclasses.replace(
        processing.settings, SUPERTABLE_DUCKDB_WRITE_PROBE=request.param,
    ))
    name = f"order_record_{uuid.uuid4().hex[:8]}"
    SuperTable(name, ORG)
    return name, DataWriter(super_name=name, organization=ORG)


def _write(lake, frame, keys=(), **kwargs):
    return lake[1].write(ROLE, TABLE, frame, list(keys), **kwargs)


def _payload(lake):
    return lake[1].catalog.get_leaf(ORG, lake[0], TABLE)["payload"]


def _orders(lake):
    return _payload(lake).get("version_orders") or {}


def _rows(lake):
    frame, status, message = DataReader(
        super_name=lake[0], organization=ORG, query=f"SELECT k, CAST(v AS VARCHAR) AS v FROM {TABLE}",
    ).execute(role_name=ROLE, engine=engine.DUCKDB)
    assert str(status).split(".")[-1] == "OK", message
    return sorted(frame.rows())


def _version(key, value, kind=pl.String, **more):
    return pl.DataFrame({"k": [key], "v": pl.Series([value], dtype=kind), **more})


def _is_stale_by_the_order(lake, key=1):
    """Whether a text "b" over the live "a" of *key* is stale: it is in ``ORDER``, not in the text order."""
    before = _rows(lake)
    result = _write(lake, _version(key, "b"), ["k"], newer_than="v")
    assert _rows(lake) == (before if result[2] == 0 else sorted(
        [row for row in before if row[0] != key] + [(key, "b")]))
    return result == (2, 0, 0, 0)



def test_schema_replacement_cannot_change_a_stale_delete(lake):
    _write(lake, _version(1, "a", pl.Enum(ORDER)), ["k"], newer_than="v")
    assert _orders(lake) == {"v": ORDER}
    leaf = lake[1].catalog.get_leaf(ORG, lake[0], TABLE)
    payload = dict(leaf["payload"])
    payload["schema"] = {**payload["schema"], "v": "String"}
    assert lake[1].catalog.set_leaf_payload_cas(ORG, lake[0], TABLE, payload, leaf["path"])
    assert _is_stale_by_the_order(lake)
    _write(lake, _version(1, "b"), ["k"], newer_than="v", delete_only=True)
    assert _rows(lake) == [(1, "a")]
