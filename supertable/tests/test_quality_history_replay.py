from __future__ import annotations

import json
from unittest.mock import patch

from fakeredis import FakeRedis

from supertable.quality.config import _dq_key
from supertable.quality import history


ORG = "org"
SUP = "lake"


def _row(identifier, table="orders"):
    return {
        "dq_id": identifier,
        "table_name": table,
        "check_type": "quick",
        "checked_at": "2026-12-23T00:00:00+00:00",
        "status": "ok",
    }


def test_fallback_replay_deletes_only_fully_written_handle():
    client = FakeRedis(decode_responses=True)
    source = _dq_key(ORG, SUP, "history")
    handle = _dq_key(ORG, SUP, "history_replay")
    client.lpush(source, json.dumps(_row("one")), json.dumps(_row("two")))

    with patch.object(history, "write_history", return_value=True) as write:
        result = history.replay_history_fallback(ORG, SUP, redis_client=client)

    assert result == {"success": True, "replayed": 2, "remaining": 0}
    assert [call.kwargs["_record"]["dq_id"] for call in write.call_args_list] == ["two", "one"]
    assert not client.exists(source)
    assert not client.exists(handle)


def test_failed_replay_is_retried_and_new_source_rows_survive():
    client = FakeRedis(decode_responses=True)
    source = _dq_key(ORG, SUP, "history")
    handle = _dq_key(ORG, SUP, "history_replay")
    client.lpush(source, json.dumps(_row("one")), json.dumps(_row("two")))

    with patch.object(history, "write_history", side_effect=[True, False]):
        failed = history.replay_history_fallback(ORG, SUP, redis_client=client)

    assert failed["success"] is False
    assert failed["replayed"] == 1
    assert failed["remaining"] == 2, "both retained rows still need their recovery handle"
    assert client.llen(handle) == 2, "retry keeps both rows because the native upsert is idempotent"

    def write_and_receive_new_row(*args, **kwargs):
        if kwargs["_record"]["dq_id"] == "two":
            client.lpush(source, json.dumps(_row("new")))
        return True

    with patch.object(history, "write_history", side_effect=write_and_receive_new_row):
        recovered = history.replay_history_fallback(ORG, SUP, redis_client=client)

    assert recovered["success"] is True
    assert recovered["replayed"] == 2
    assert recovered["remaining"] == 1, "a row arriving during replay remains pending"
    assert client.llen(source) == 1
    assert not client.exists(handle)

    with patch.object(history, "write_history", return_value=True) as write:
        final = history.replay_history_fallback(ORG, SUP, redis_client=client)
    assert final == {"success": True, "replayed": 1, "remaining": 0}
    assert write.call_args.kwargs["_record"]["dq_id"] == "new"
    assert not client.exists(source)


def test_fallback_row_count_falls_back_when_nested_total_is_null():
    row = history.build_history_row(
        "orders", "quick", {"dq_id": "one", "row_count": 12, "parsed": {"total": None}}
    )

    assert row["dq_id"] == "one"
    assert row["row_count"] == 12


def test_malformed_fallback_record_is_not_deleted():
    client = FakeRedis(decode_responses=True)
    source = _dq_key(ORG, SUP, "history")
    handle = _dq_key(ORG, SUP, "history_replay")
    client.lpush(source, "not-json")

    result = history.replay_history_fallback(ORG, SUP, redis_client=client)

    assert result["success"] is False
    assert client.llen(handle) == 1
    assert not client.exists(source)


def test_native_history_write_upserts_stable_ids_for_replay():
    with patch("supertable.data_writer.DataWriter") as writer_class:
        writer = writer_class.return_value
        assert history.write_history(ORG, SUP, "orders", "quick", {}) is True

    assert writer.write.call_args.kwargs["overwrite_columns"] == ["dq_id"]
