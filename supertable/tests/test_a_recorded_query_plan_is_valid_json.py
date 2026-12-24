"""
The three JSON texts of a read's monitoring row are JSON, whatever the plan.

The finished text went through the redaction of texts, which cut it at 16,000
characters and took the quote behind ``password=...`` for a part of the secret:
the row then held no JSON, and the console showed no plan. Now what is in the
plan is redacted and made shorter, and the text is written last.
"""
from __future__ import annotations

import json
from types import SimpleNamespace

import pytest

from supertable import plan_extender

SECRET = "unit-test-secret-marker"
FIELDS = ("execution_timings", "profile_overview", "query_profile")
LIMIT = 16_000


@pytest.fixture
def record(tmp_path, monkeypatch):
    """Records a read with this plan, and gives back its three fields."""
    rows = []

    class Monitor:
        def __init__(self, **_kwargs):
            pass

        def __enter__(self):
            return self

        def __exit__(self, *_args):
            return False

        def log_metric(self, row):
            rows.append(row)

    monkeypatch.setattr(plan_extender, "MonitoringWriter", Monitor)

    def run(plan, timing=(), stats=()):
        path = tmp_path / "plan.json"
        path.write_text(json.dumps(plan), encoding="utf-8")
        manager = SimpleNamespace(query_plan_path=str(path), query_id="q", organization="org", super_name="lake",
                                  original_table="orders", query="SELECT 1")
        plan_extender.extend_execution_plan(
            manager, "reader", list(timing), SimpleNamespace(stats=list(stats)), "ok", "", (1, 1))
        assert SECRET not in str(rows[-1])
        assert all(len(rows[-1][field]) <= LIMIT for field in FIELDS)
        return [json.loads(rows[-1][field], parse_constant=pytest.fail) for field in FIELDS]
    return run


def _spark(columns):
    names = [f"customer_attribute_{number}" for number in range(columns)]
    tagged = ", ".join(f"{name}#{number}" for number, name in enumerate(names))
    return {
        "engine": "spark_sql",
        "analyzed_logical_plan": ", ".join(f"{name}: string" for name in names) + f"\nProject [{tagged}]\n+- Relation",
        "optimized_logical_plan": f"Relation [{tagged}] parquet",
        "physical_plan": f"*(1) Project [{tagged}]\n+- *(1) Filter isnotnull(a#1)\n   +- FileScan parquet [{tagged}]",
    }


def _operators(node):
    return [(node["operator_name"], node["operator_timing"], node["operator_cardinality"])] + [
        found for child in node["children"] for found in _operators(child)]


def _duckdb(depth, columns, more=0):
    node = {"operator_name": "TABLE_SCAN", "operator_timing": 0.25, "operator_cardinality": 9, "children": [],
            "extra_info": {"Projections": [f"customer_attribute_{number}" for number in range(columns)]}}
    for level in range(depth):
        node = {"operator_name": f"OPERATOR_{level}", "operator_timing": 0.5, "operator_cardinality": level,
                "extra_info": {"Expressions": "x = 1 AND " * columns}, "children": [node],
                **{f"counter_{number}": 1234567 for number in range(more)}}
    return node


def test_a_plan_that_fits_is_recorded_as_it_is(record):
    timings, stats = [{"TOTAL_EXECUTE": 1.5}], [{"REFLECTIONS": 2}, {"ENGINE": "duckdb"}]
    for plan in (_spark(20), _duckdb(3, 10), {}):
        assert record(plan, timings, stats) == [timings, stats, plan]


@pytest.mark.parametrize("columns", [120, 400, 3000])
def test_the_plan_of_a_wide_spark_read_keeps_its_operators(record, columns):
    plan = record(_spark(columns))[2]
    assert plan["truncated"] is True and plan["engine"] == "spark_sql"
    assert plan["optimized_logical_plan"].endswith("<truncated>")
    lines = plan["physical_plan"].split("\n")
    assert lines[0].startswith("*(1) Project [customer_attribute_0#0")
    if columns < 500:       # a text of more than 16,000 characters is cut before it is saved
        assert lines[1] == "+- *(1) Filter isnotnull(a#1)"
        assert lines[2].startswith("   +- FileScan parquet [customer_attribute_0#0")


@pytest.mark.parametrize("depth, columns, more", [(5, 400, 0), (14, 5000, 0), (14, 50, 60)])
def test_a_tree_keeps_the_name_the_time_and_the_rows_of_every_operator(record, depth, columns, more):
    plan = _duckdb(depth, columns, more)
    recorded = record(plan)[2]
    assert recorded["truncated"] is True
    assert _operators(recorded) == _operators(plan)


def test_a_plan_of_too_many_operators_loses_the_lowest(record):
    plan = _duckdb(0, 1)
    for _ in range(2):
        plan = {"operator_name": "UNION", "operator_timing": 0.5, "operator_cardinality": 1, "children": [plan] * 15}
    recorded = record(plan)[2]
    assert recorded["truncated"] is True and recorded["operator_name"] == "UNION" and recorded["children"]


@pytest.mark.parametrize("value", [
    f"Filter (url = password={SECRET})", f"token={SECRET}", f"secret='{SECRET}", f'read "x?X-Amz-Signature={SECRET}"',
    f"Bearer {SECRET}", f"Authorization: {SECRET}", f"s3://user:{SECRET}@host/file",
])
def test_a_secret_in_a_plan_is_redacted_and_the_plan_stays_json(record, value):
    timings, stats, plan = record({"physical_plan": value, "children": [value]}, [{"note": value}], [{"NOTE": value}])
    assert "<redacted>" in plan["physical_plan"] and "<redacted>" in plan["children"][0]
    assert "<redacted>" in timings[0]["note"] and "<redacted>" in stats[0]["NOTE"]


@pytest.mark.parametrize("name", ["password", "bearer", "session_token", "x-api-key"])
def test_the_value_of_a_secret_field_is_redacted(record, name):
    assert record({"options": {name: SECRET}, "rows": 7})[2] == {"options": {name: "<redacted>"}, "rows": 7}


def test_long_lists_and_numbers_without_a_json_form(record):
    timings, stats, plan = record(
        {"latency": float("nan"), "peak": float("inf")}, [{"STEP": 0.5}] * 5000, [{"ENGINE": "duckdb"}, {"N": "n" * 90_000}])
    assert plan == {"latency": "NaN", "peak": "Infinity"}
    assert timings[0] == {"STEP": 0.5} and timings[-1].endswith("<truncated>")
    assert stats[0] == {"ENGINE": "duckdb"} and stats[1]["N"].endswith("<truncated>")


def test_nothing_is_recorded_of_what_cannot_be_redacted(monkeypatch):
    def fails(_value):
        raise RuntimeError(SECRET)
    monkeypatch.setattr(plan_extender, "redact_data", fails)
    assert plan_extender._safe_json({"physical_plan": SECRET}) == "{}"


def test_what_no_step_makes_short_enough_is_left_out():
    wide = {f"name_{number}" * 9: {f"name_{inner}" * 9: "name" * 30 for inner in range(30)} for number in range(30)}
    assert json.loads(plan_extender._safe_json(wide)) == {"truncated": True}
