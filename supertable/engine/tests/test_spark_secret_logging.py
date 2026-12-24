"""S4, S-05: Spark session configuration must not disclose synthetic credentials.

They were sent as ``SET spark.hadoop.fs.s3a.secret.key=...`` with every query.
Spark writes each statement to its log and shows it in its web page, and the
statement had no effect: Spark reads names that begin with ``spark.hadoop.``
only when it starts.
"""

import dataclasses
import sys
from types import SimpleNamespace

import pytest

from supertable.engine import spark_thrift as spark


CLUSTER = {
    "cluster_id": "c", "thrift_host": "spark.invalid", "thrift_port": 10000,
    "s3_endpoint": "http://minio:9000",
    "s3_access_key": "unit-test-access-marker",
    "s3_secret_key": "unit-test-secret-marker",
    "s3_session_token": "unit-test-session-marker",
    "s3_region": "eu-west-1", "s3_use_ssl": False, "s3_path_style": True,
}
MARKERS = ("unit-test-access-marker", "unit-test-secret-marker", "unit-test-session-marker")


class _Hive:
    """PyHive as far as a connection is opened and spoken to."""

    def __init__(self):
        self.opened = []
        self.statements = []

    def connect(self, **kwargs):
        self.opened.append(kwargs)
        cursor = SimpleNamespace(execute=self.execute, fetchall=lambda: [(1,)], close=lambda: None,
                                 description=[("v", "BIGINT_TYPE", None, None, None, None, True)])
        return SimpleNamespace(cursor=lambda: cursor, close=lambda: None)

    def execute(self, sql):
        self.statements.append(sql)


@pytest.fixture
def hive(monkeypatch):
    hive = _Hive()
    monkeypatch.setitem(sys.modules, "pyhive", SimpleNamespace(hive=hive))
    monkeypatch.setattr(spark, "_thrift_transport", lambda *_args: None, raising=False)
    monkeypatch.setattr(spark, "_spark_description", lambda cursor, _connection: cursor.description)
    return hive


def _read(monkeypatch, **options):
    monkeypatch.setattr(spark, "settings", dataclasses.replace(spark.settings, **options))
    executor = spark.SparkThriftExecutor.__new__(spark.SparkThriftExecutor)
    executor.storage, executor.organization = None, "org"
    executor.catalog = SimpleNamespace(select_spark_cluster=lambda *_args, **_kwargs: dict(CLUSTER))
    records = []
    log = lambda message, *args, **_kwargs: records.append(str(message) % args if args else str(message))  # noqa: E731
    monkeypatch.setattr(spark, "logger", SimpleNamespace(debug=log, info=log, warning=log, error=log))
    executor.execute(
        SimpleNamespace(reflection_bytes=0, supers=[], rbac_views={}, tombstone_views={}),
        SimpleNamespace(get_table_tuples=lambda: [], original_query="SELECT 1 AS v", executing_query=None),
        None, lambda _event: None)
    return "\n".join(records)


def test_no_statement_and_no_log_line_holds_a_registered_key(hive, monkeypatch):
    logged = _read(monkeypatch)
    sent = "\n".join(hive.statements)
    assert "SELECT 1 AS v" in sent
    for marker in MARKERS:
        assert marker not in sent and marker not in logged
    assert "fs.s3a" not in sent


def test_the_options_open_the_session_only_where_that_is_asked_for(hive, monkeypatch):
    _read(monkeypatch)
    assert hive.opened[0]["configuration"] == {}

    logged = _read(monkeypatch, SUPERTABLE_SPARK_SEND_S3_OPTIONS=True)
    assert hive.opened[1]["configuration"] == {
        "set:hiveconf:fs.s3a.endpoint": "http://minio:9000",
        "set:hiveconf:fs.s3a.access.key": "unit-test-access-marker",
        "set:hiveconf:fs.s3a.secret.key": "unit-test-secret-marker",
        "set:hiveconf:fs.s3a.session.token": "unit-test-session-marker",
        "set:hiveconf:fs.s3a.endpoint.region": "eu-west-1",
        "set:hiveconf:fs.s3a.connection.ssl.enabled": "false",
        "set:hiveconf:fs.s3a.path.style.access": "true",
    }
    for marker in MARKERS:
        assert marker not in "\n".join(hive.statements) and marker not in logged
