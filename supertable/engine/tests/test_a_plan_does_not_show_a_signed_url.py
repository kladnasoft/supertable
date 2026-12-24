# route: supertable.engine.tests.test_a_plan_does_not_show_a_signed_url
"""A signed URL does not reach the caller in a plan, an error or a stored plan.

``EXPLAIN ANALYZE`` lists the files it read.  A file read through a signed URL
has that URL for its name, and whoever has it reads the file with every column
and row, without a role, until it expires.  DuckDB draws the plan as boxes and
breaks the name over their lines, so the redaction of the library, which looks
for ``X-Amz-Signature=...``, found nothing in it.
"""
from __future__ import annotations

import hashlib
import json
import re
from types import SimpleNamespace

import duckdb
import pytest

import supertable.engine.duckdb as engine_duckdb
from supertable.engine.tests.test_presign_fallback_and_materialised_reads import (  # noqa: F401 - fixtures
    DATA_KEY, RUNTIME, httpfs, lake, store,
)
from supertable.data_classes import Reflection, SuperSnapshot
from supertable.utils import diagnostic_redaction
from supertable.utils.sql_parser import SQLParser

SIGNATURES = [hashlib.sha256(str(n).encode()).hexdigest() for n in range(6)]


def _query(n: int) -> str:
    return (f"X-Amz-Algorithm=AWS4-HMAC-SHA256&X-Amz-Credential=key%2F20261224%2Fus-east-1&X-Amz-Expires=3600"
            f"&X-Amz-SignedHeaders=host&X-Amz-Signature={SIGNATURES[n]}&sig=ok")


def _pieces_shown(text: str, length: int = 8) -> list:
    """The runs of *length* characters of a signature or key that *text* shows."""
    secrets = SIGNATURES + ["key%2F20261224%2Fus-east-1"]
    return [secret[at:at + length] for secret in secrets for at in range(len(secret) - length + 1)
            if secret[at:at + length] in text]


# ---------------------------------------------------------------------------
# A real plan, over a store that wants a signature
# ---------------------------------------------------------------------------

def _explained(store, lake, query, files, options="ANALYZE", tables=("emp",)):
    reflection = Reflection(storage_type="LOCAL", reflection_bytes=0, total_reflections=1, supers=[
        SuperSnapshot(super_name="lake", simple_name=table, simple_version=1, files=list(files),
                      columns={"id", "region"}, column_types={"id": "Int64", "region": "String"})
        for table in tables])
    handle = engine_duckdb.DuckDBEngine(storage=store.storage).stream(
        reflection, SQLParser("lake", query, "duckdb"), SimpleNamespace(temp_dir=str(lake.home / "tmp" / "spill")),
        lambda *_: None, engine_config=RUNTIME, batch_rows=1, explain=True, explain_options=options)
    assert handle.schema.names == ["explain_key", "explain_value"]
    return "\n".join(value for batch in handle.batches() for value in batch.column(1).to_pylist())


@pytest.fixture
def signed(store, lake):
    """Copies of the one data file, each named by a signed URL."""
    data = (lake.home / DATA_KEY).read_bytes()
    keys = [DATA_KEY.replace("part-0", f"part-{n}") for n in range(len(SIGNATURES))]
    for key in keys:
        (lake.home / key).write_bytes(data)
    return [f"{store.url(key)}?{_query(n)}" for n, key in enumerate(keys)]


@pytest.mark.parametrize("files", [1, 3, 6])
def test_an_analysed_plan_names_the_files_without_their_signatures(store, lake, signed, files):
    plan = _explained(store, lake, "SELECT id FROM emp WHERE region <> 'x'", signed[:files])

    assert "Filename(s):" in plan and "http://127.0.0.1" in plan
    assert _pieces_shown(plan) == []                         # was: every signature, in pieces of 25
    assert "X-Amz" not in plan
    # Nothing else of it changed: the boxes are as wide as they were.
    assert "TABLE_SCAN" in plan and f"Total Files Read: {files}" in plan
    boxes = [line for line in plan.split("\n") if line.startswith("│ ") and line.count("│") == 2]
    assert len(boxes) > 20 and {len(line) for line in boxes} == {29}


def test_two_scans_drawn_side_by_side_are_both_cleared(store, lake, signed):
    # A wide letter and a bar of the caller's own stand between the pieces.
    plan = _explained(
        store, lake, "SELECT a.id FROM emp a JOIN dept b ON a.id = b.id WHERE a.region <> '日本語日本語' "
        "AND b.region <> '│ │'", signed[:3], tables=("emp", "dept"))
    assert plan.count("Filename(s):") == 2
    assert _pieces_shown(plan) == [] and "X-Amz" not in plan


def test_a_file_signed_after_the_store_refused_it_is_cleared_as_well(store, lake, monkeypatch):
    """The reflection names it unsigned; the retry signs it."""
    monkeypatch.setattr(store.storage, "presign", lambda key: f"{store.url(key)}?{_query(0)}", raising=False)
    plan = _explained(store, lake, "SELECT id FROM emp", [store.url(DATA_KEY)])
    assert store.signed(DATA_KEY)
    assert "Filename(s):" in plan and _pieces_shown(plan) == [] and "X-Amz" not in plan


def test_a_plan_of_files_without_signatures_is_as_it_was(store, lake):
    plan = _explained(store, lake, "SELECT id FROM emp", [DATA_KEY])
    assert "Filename(s):" in plan
    assert "part-0" in re.sub(r"[\s│]", "", plan)


# ---------------------------------------------------------------------------
# The rule by itself
# ---------------------------------------------------------------------------

def _drawn(name: str, width: int) -> str:
    """*name* as DuckDB breaks it over the lines of a box, *width* wide."""
    lines = [name[at:at + width] for at in range(0, len(name), width)]
    return "\n".join(["│" + line.strip().center(width) + "││" + str(n).center(width) + "│"
                      for n, line in enumerate(lines)])


@pytest.mark.parametrize("width", range(17, 40))
def test_no_piece_is_left_wherever_the_name_is_broken(width):
    names = [f"https://store.example/lake/t/part-{n}.parquet?{_query(n)}" for n in range(3)]
    statement = f"CREATE VIEW v AS SELECT * FROM read_parquet({names!r});"
    drawn = _drawn(", ".join(names), width)
    assert _pieces_shown(drawn)

    plan = diagnostic_redaction.hide_url_queries(drawn, [statement])

    assert _pieces_shown(plan, length=8) == []
    assert [len(line) for line in plan.split("\n")] == [len(line) for line in drawn.split("\n")]
    assert "part-0" in re.sub(r"[\s│]|\d", "", plan) or "part-" in plan


def test_an_azure_signature_is_a_query_like_any_other():
    query = "se=2026-12-25T00%3A00%3A00Z&sp=r&sv=2024-11-04&sr=b&sig=" + "aB3%2Fq" * 8 + "%3D"
    drawn = _drawn(f"https://account.blob.core.windows.net/lake/f.parquet?{query}", 25)
    plan = diagnostic_redaction.hide_url_queries(drawn, [f"read_parquet(['https://a/f.parquet?{query}'])"])
    assert "sig" not in plan and "aB3" not in plan


def test_text_that_holds_no_such_piece_is_not_touched():
    plan = "│ Filters: a = 'why?' ││ 3 rows │\n│ host │"
    assert diagnostic_redaction.hide_url_queries(plan, []) == plan
    assert diagnostic_redaction.hide_url_queries(plan, [f"'https://a/b?{_query(0)}'", None]) == plan


# ---------------------------------------------------------------------------
# Errors and stored plans
# ---------------------------------------------------------------------------

URL = f"https://store.example/f.parquet?{_query(1)}"


@pytest.mark.parametrize("error", [
    duckdb.InvalidInputException(f"Invalid Input Error: column chunk of '{URL}' is damaged"),
    OSError(f"TProtocolException: Invalid data in '{URL}'"),
    duckdb.HTTPException(f"HTTP Error: HTTP GET error on '{URL}' (HTTP 403)"),
])
def test_an_error_in_the_middle_of_a_stream_does_not_show_it(error):
    told = engine_duckdb._told_of_files(error, None, None)
    assert type(told) is type(error)
    assert _pieces_shown(str(told)) == []


@pytest.mark.parametrize("text", [
    f"FileScan parquet [id] Location: InMemoryFileIndex(1 paths)[{URL}]",
    f"Location: [https://store.example/f.parquet%3FX-Amz-Credential%3Dkey%252F20261224&X-Amz-Signature%3D{SIGNATURES[1]}]",
])
def test_a_stored_plan_does_not_show_it(text):
    stored = json.dumps(diagnostic_redaction.redact_data(diagnostic_redaction.redact_diagnostic({"physical_plan": text})))
    assert _pieces_shown(stored) == []
