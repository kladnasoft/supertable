"""
A quick check keeps what the custom rules and the deep profile last found.

The three checks have schedules of their own and share one stored result. The
quick check wrote it from nothing: a table whose critical rule was violated was
``ok`` again a few minutes later, with nothing repaired, and the deep figures of
its columns were gone, which no history row held either.

The real writer, reader and RBAC run here, the catalog's Lua on fakeredis and
LOCAL storage.
"""
from __future__ import annotations

import json

import polars as pl
import pytest

from supertable.data_reader import DataReader
from supertable.data_writer import DataWriter
from supertable.quality import run_check
from supertable.quality.config import DQConfig
from supertable.super_table import SuperTable

ORG = "kladna-soft"
SUPER = "dq"
ROLE = "superadmin"


def _write(**columns):
    DataWriter(super_name=SUPER, organization=ORG).write(
        role_name=ROLE, simple_name="orders", overwrite_columns=["id"], data=pl.DataFrame(columns))


@pytest.fixture
def dqc(hermetic_fakeredis):
    SuperTable(SUPER, ORG)
    _write(id=[1, 2, 3], amount=[1.0, -5.0, 3.0], name=["a", "n/a", None])
    config = DQConfig(hermetic_fakeredis, ORG, SUPER, actor_role_name=ROLE)
    config.set_table_config("orders", {"checks": {"D1": {"enabled": True}}})
    return config


def _run(dqc, mode):
    outcome = run_check(dqc.r, ORG, SUPER, "orders", mode, dqc, 0)
    return outcome.state


def _rule(dqc, **changes):
    return dqc.create_rule({"table_name": "orders", "rule_type": "column_min", "column_name": "amount",
                            "threshold": 0, "severity": "critical", **changes})


def _state(dqc):
    latest = dqc.get_latest("orders")
    return (latest["status"], latest["critical"], [r["rule_id"] for r in latest["rule_results"]],
            [a["check_id"] for a in latest["anomalies"] if a["check_id"].startswith("R_")])


def test_a_violated_rule_stays_until_the_rules_run_again(dqc):
    assert _run(dqc, "quick") == "success"
    clean = dqc.get_latest("orders")
    rule = _rule(dqc)["rule_id"]
    assert _run(dqc, "custom") == "success"
    after_rules = dqc.get_latest("orders")
    assert _state(dqc) == ("critical", 1, [rule], [f"R_{rule}"])

    assert _run(dqc, "quick") == "success"

    assert _state(dqc) == ("critical", 1, [rule], [f"R_{rule}"])
    latest = dqc.get_latest("orders")
    assert latest["check_type"] == "quick" and latest["custom_checked_at"] == after_rules["custom_checked_at"]
    assert dqc.get_anomalies("orders") == latest["anomalies"]
    # Both checks count the same way, however often each of them runs.
    assert latest["total_checks"] == after_rules["total_checks"] == clean["total_checks"] + 1
    assert latest["quality_score"] == after_rules["quality_score"] < clean["quality_score"]
    # A rule is no finding of the column's profile.
    assert dqc.get_latest_column("orders", "amount")["status"] == "ok"

    _write(id=[2], amount=[5.0], name=["b"])
    assert _run(dqc, "custom") == _run(dqc, "quick") == "success"
    assert _state(dqc) == ("ok", 0, [rule], [])
    assert dqc.get_latest("orders")["total_checks"] == clean["total_checks"] + 1


@pytest.mark.parametrize("gone", ["deleted", "disabled", "moved to another table"])
def test_a_rule_that_is_no_longer_in_force_leaves_the_result(dqc, gone):
    kept, dropped = _rule(dqc, severity="warning")["rule_id"], _rule(dqc)["rule_id"]
    assert _run(dqc, "custom") == "success"
    assert _state(dqc)[0] == "critical"

    if gone == "deleted":
        assert dqc.delete_rule(dropped)
    else:
        dqc.update_rule(dropped, {"enabled": False} if gone == "disabled" else {"table_name": "customers"})
    assert _run(dqc, "quick") == "success"

    assert _state(dqc) == ("warning", 0, [kept], [f"R_{kept}"])


def test_the_deep_figures_of_a_column_stay_until_it_is_profiled_again(dqc):
    assert _run(dqc, "quick") == _run(dqc, "deep") == "success"
    before = dqc.get_latest_column("orders", "amount")
    _write(id=[9], amount=[100.0], name=["z"])

    assert _run(dqc, "quick") == "success"

    column = dqc.get_latest_column("orders", "amount")
    assert column["max"] == 100.0, "the quick figures are new"
    assert (column["deep"], column["deep_checked_at"]) == (before["deep"], before["deep_checked_at"])
    assert column["deep"]["median_value"] == 1.0
    assert dqc.get_latest_column("orders", "name")["deep"]["non_nulls"] == 2


def test_the_history_row_of_a_deep_check_holds_its_figures_and_no_value(dqc):
    assert _run(dqc, "deep") == "success"
    rows, _, _ = DataReader(SUPER, ORG, "SELECT column_stats_json FROM __data_quality__ "
                                        "WHERE check_type = 'deep'").execute(role_name=ROLE)
    figures = {name: column["deep"] for name, column in json.loads(rows.item()).items()}

    assert set(figures) == {"id", "amount", "name"}
    assert figures["amount"]["negative_rate"] == pytest.approx(1 / 3)
    assert (figures["name"]["non_nulls"], figures["name"]["max_length"]) == (2, 3)
    for kept in figures.values():
        assert not {"min_value", "max_value", "median_value", "topx_values", "buckets"} & set(kept)


@pytest.mark.parametrize("mode", ["quick", "custom", "deep"])
def test_a_stored_result_that_cannot_be_read_is_not_written_over(dqc, monkeypatch, mode):
    """A Redis error was taken for "nothing stored", and the check wrote its
    own part over all of it."""
    _rule(dqc)
    for each in ("quick", "deep", "custom"):
        assert _run(dqc, each) == "success"
    latest = dqc._key("latest", "orders")
    keys = [latest] + [dqc._key("latest", "orders", name) for name in ("id", "amount", "name")]
    before = [dqc.r.get(key) for key in keys]

    read = type(dqc.r).get

    def unreadable(self, name, *args, **kwargs):
        if str(name).startswith(latest):
            raise ConnectionError("no route to Redis")
        return read(self, name, *args, **kwargs)

    with monkeypatch.context() as broken:
        broken.setattr(type(dqc.r), "get", unreadable)
        assert _run(dqc, mode) == "failed"
    assert [dqc.r.get(key) for key in keys] == before


def test_rules_that_cannot_be_read_are_not_taken_for_deleted(dqc, monkeypatch):
    rule = _rule(dqc)["rule_id"]
    assert _run(dqc, "custom") == "success"

    with monkeypatch.context() as broken:
        broken.setattr(type(dqc.r), "smembers", lambda *a, **k: (_ for _ in ()).throw(ConnectionError("gone")))
        assert _run(dqc, "quick") == "failed"
    assert _state(dqc) == ("critical", 1, [rule], [f"R_{rule}"])
