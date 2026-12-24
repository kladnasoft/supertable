from __future__ import annotations

import csv
import io
import json
from unittest.mock import patch

import pytest

from supertable.audit.export import export_events, export_soc2_evidence


def test_unknown_soc2_criterion_is_rejected_without_querying():
    with patch("supertable.audit.reader.query_audit_log") as query:
        with pytest.raises(ValueError, match="Unsupported SOC 2 criterion"):
            export_soc2_evidence("org", "NOT-A-CRITERION", 1, 2)
    query.assert_not_called()


def test_action_filter_reaches_the_query_before_its_limit():
    events = [{
        "event_id": "old-match",
        "category": "authentication",
        "action": "login_failure",
        "timestamp_ms": 1,
    }]
    events.extend({
        "event_id": f"new-{index}",
        "category": "authentication",
        "action": "login_success",
        "timestamp_ms": index + 2,
    } for index in range(50_000))

    def query(*args, **kwargs):
        selected = [
            event for event in events
            if event["category"] == kwargs.get("category")
            and event["action"] == kwargs.get("action")
        ]
        selected.sort(key=lambda event: event["timestamp_ms"], reverse=True)
        return selected[:kwargs["limit"]]

    with patch("supertable.audit.reader.query_audit_log", side_effect=query) as mocked:
        payload = export_soc2_evidence("org", "CC7.2", 1, 100_000)

    assert [json.loads(line)["event_id"] for line in payload.splitlines()] == ["old-match"]
    assert mocked.call_count > 1
    for call in mocked.call_args_list:
        assert call.kwargs["action"] is not None


@pytest.mark.parametrize("value", [
    "=HYPERLINK(\"https://attacker.invalid\",\"open\")",
    "+1+2",
    "-1+2",
    "@SUM(1)",
    "\t=1+1",
    "\r=1+1",
    "  =1+1",
])
def test_csv_neutralizes_spreadsheet_formula_cells(value):
    payload = export_events([{"actor_username": value}], "csv")
    row = next(csv.DictReader(io.StringIO(payload.decode("utf-8"))))
    assert row["actor_username"] == "'" + value


def test_csv_preserves_ordinary_text():
    payload = export_events([{"actor_username": "alice", "detail": "normal"}], "csv")
    row = next(csv.DictReader(io.StringIO(payload.decode("utf-8"))))
    assert row == {"actor_username": "alice", "detail": "normal"}


def test_csv_has_a_column_for_every_field_of_every_event():
    """The first event alone gave the columns: a record with fewer fields in
    front took the detail of all others out of the file."""
    events = [
        {"audit_source": "core", "event_id": "1", "=formula": "x"},
        {"event_id": "2", "detail": "what happened", "timestamp_ms": 5, "instance_id": "host-1"},
        {"event_id": "3", "signature": "s"},
    ]
    payload = export_events(events, "csv").decode("utf-8")

    rows = list(csv.DictReader(io.StringIO(payload)))
    # The fields of the audit log first, in their order.
    assert list(rows[0]) == [
        "event_id", "timestamp_ms", "detail", "instance_id", "audit_source", "'=formula", "signature",
    ]
    assert [row["detail"] for row in rows] == ["", "what happened", ""]
    assert [(row["audit_source"], row["signature"]) for row in rows] == [("core", ""), ("", ""), ("", "s")]
