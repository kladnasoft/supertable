"""S5/S12: executable proof at every diagnostic trust boundary."""

import json
from dataclasses import fields, replace
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import polars as pl
import pytest

from supertable.config.settings import Settings, settings
from supertable.tests.query_stream_double import set_query_result
from supertable.utils import diagnostic_redaction as redaction


SIGNATURE = "unit-test-signature-marker"
PASSWORD = "unit-test-password-marker"
BEARER = "unit-test-bearer-marker"


def test_recursive_redaction_preserves_structure_and_nonsecret_diagnostics():
    payload = {
        "message": f"GET https://lake.test/f?X-Amz-Signature={SIGNATURE}&part=1",
        "password": PASSWORD,
        "nested": [{"Authorization": f"Bearer {BEARER}"}],
        "table": "secret_orders",
        "duration_ms": 12.5,
    }
    cleaned = redaction.redact_data(payload)
    encoded = json.dumps(cleaned)
    assert SIGNATURE not in encoded
    assert PASSWORD not in encoded
    assert BEARER not in encoded
    assert cleaned["table"] == "secret_orders"
    assert cleaned["duration_ms"] == 12.5
    assert "part=1" in cleaned["message"]


@pytest.mark.parametrize("text", [
    f"SET spark.hadoop.fs.s3a.secret.key={PASSWORD}",
    f"redis://unit:{PASSWORD}@localhost:6379/0",
    f"AccountKey={PASSWORD};EndpointSuffix=unit.test",
    f'{{"session_token": "{PASSWORD}"}}',
    f"Authorization: {PASSWORD}",
    f"SUPERTABLE_AUDIT_PROOF_KEY={PASSWORD}",
    f'{{"proof-key": "{PASSWORD}"}}',
])
def test_text_redaction_covers_sql_connections_json_and_headers(text):
    cleaned = redaction.redact_text(text)
    assert PASSWORD not in cleaned
    assert "<redacted>" in cleaned


def test_redaction_fails_closed_and_bounds_oversized_content():
    class BadString:
        def __str__(self):
            raise RuntimeError("cannot render")

    assert "cannot render" not in redaction.redact_text(BadString())
    assert "failed" in redaction.redact_text(BadString())
    cleaned = redaction.redact_text("safe:" + "x" * 20_000)
    assert len(cleaned) < 17_000
    assert cleaned.endswith("<truncated>")


def test_the_key_that_signs_the_audit_proofs_is_a_secret_by_its_name():
    cleaned = redaction.redact_data({"SUPERTABLE_AUDIT_PROOF_KEY": PASSWORD, "proof": "of the day"})
    assert cleaned == {"SUPERTABLE_AUDIT_PROOF_KEY": "<redacted>", "proof": "of the day"}


@pytest.mark.parametrize("name", [
    field.name for field in fields(Settings)
    if field.name.endswith(("_KEY", "_TOKEN", "_SECRET", "_PASSWORD", "_CREDENTIALS", "_JSON", "_WEBHOOK"))
])
def test_settings_repr_masks_every_setting_with_the_name_of_a_credential(name):
    """Of a webhook the path is the secret, so its address is masked whole."""
    rendered = repr(replace(settings, **{name: f"https://hooks.unit.test/T0/{PASSWORD}"}))
    assert f"{name}=<redacted>" in rendered.replace("'", "") and PASSWORD not in rendered


def test_settings_repr_masks_every_sensitive_field_without_hiding_safe_fields():
    configured = replace(
        settings,
        SUPERTABLE_API_KEY=PASSWORD,
        SUPERTABLE_BEARER_TOKEN=PASSWORD,
        SUPERTABLE_SUPERUSER_TOKEN=PASSWORD,
        SUPERTABLE_SESSION_SECRET=PASSWORD,
        SUPERTABLE_MCP_TOKEN=PASSWORD,
        SUPERTABLE_MCP_HTTP_TOKEN=PASSWORD,
        SUPERTABLE_REDIS_PASSWORD=PASSWORD,
        SUPERTABLE_REDIS_SENTINEL_PASSWORD=PASSWORD,
        SUPERTABLE_REDIS_URL=f"redis://unit:{PASSWORD}@localhost/0",
        STORAGE_ACCESS_KEY=PASSWORD,
        STORAGE_SECRET_KEY=PASSWORD,
        STORAGE_SESSION_TOKEN=PASSWORD,
        AZURE_STORAGE_KEY=PASSWORD,
        AZURE_STORAGE_CONNECTION_STRING=f"AccountKey={PASSWORD}",
        AZURE_SAS_TOKEN=PASSWORD,
        GCP_SA_JSON=f'{{"private_key": "{PASSWORD}"}}',
        SUPERTABLE_AUDIT_FERNET_KEY=PASSWORD,
        SUPERTABLE_AUDIT_ALERT_WEBHOOK=f"https://hook.test/?sig={PASSWORD}",
        SUPERTABLE_ORGANIZATION="ordinary-org",
    )
    rendered = repr(configured)
    assert PASSWORD not in rendered
    assert "ordinary-org" in rendered
    assert "<redacted>" in rendered


def test_plan_profile_monitoring_and_api_serialization_share_one_boundary(tmp_path, monkeypatch):
    from supertable import plan_extender

    plan_path = tmp_path / "plan.json"
    plan_path.write_text(json.dumps({
        "message": f"https://lake.test/f?X-Amz-Signature={SIGNATURE}",
        "rows": 7,
    }), encoding="utf-8")
    qpm = SimpleNamespace(
        query_plan_path=str(plan_path), query_profile=None,
        query_id="qid", query_hash="hash", organization="org", super_name="lake",
        source_type="api", original_table="orders", query="SELECT 1",
    )
    captured = []

    class Monitor:
        def __call__(self, **_kwargs):
            return self
        def __enter__(self):
            return self
        def __exit__(self, *_args):
            return False
        def log_metric(self, value):
            captured.append(value)

    monkeypatch.setattr(plan_extender, "MonitoringWriter", Monitor())
    plan_extender.extend_execution_plan(
        qpm, "reader", {"TOTAL": 1.0}, SimpleNamespace(stats=[{"ENGINE": "duckdb"}]),
        "error", f"request failed: Bearer {BEARER}", (0, 0),
    )

    # qpm.query_profile is what the API serializes into its response.
    api_payload = json.dumps(qpm.query_profile)
    monitoring_payload = json.dumps(captured[0])
    assert SIGNATURE not in api_payload + monitoring_payload
    assert BEARER not in monitoring_payload
    assert '"rows": 7' in api_payload
    assert captured[0]["table_name"] == "orders"
    assert captured[0]["status"] == "error"


def test_query_sql_error_response_redacts_the_reader_message():
    from supertable.data_reader import Status, query_sql

    with patch("supertable.data_reader.DataReader") as reader_type:
        reader = reader_type.return_value
        set_query_result(
            reader, pl.DataFrame(), Status.ERROR,
            f"GET https://lake.test/f?X-Amz-Signature={SIGNATURE}",
        )
        with pytest.raises(RuntimeError) as raised:
            query_sql("org", "lake", "SELECT 1", 10, MagicMock(), "reader")
    assert SIGNATURE not in str(raised.value)


def test_spark_plan_writer_redacts_before_persistence(tmp_path):
    from supertable.engine import spark_thrift as spark

    destination = tmp_path / "spark-plan.json"
    manager = SimpleNamespace(query_plan_path=str(destination))
    spark._write_spark_plan(manager, {
        "physical_plan": f"read https://lake.test/f?X-Amz-Signature={SIGNATURE}",
        "rows": 3,
    })
    persisted = destination.read_text(encoding="utf-8")
    assert SIGNATURE not in persisted
    assert json.loads(persisted)["rows"] == 3
