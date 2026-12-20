"""S4: Spark session configuration must not disclose synthetic credentials."""

from supertable.engine import spark_thrift as spark


ACCESS_MARKER = "unit-test-access-marker"
SECRET_MARKER = "unit-test-secret-marker"


def test_spark_s3_logs_and_execution_errors_never_contain_credentials(monkeypatch):
    statements = []
    records = []

    class LogCapture:
        def debug(self, message, *args):
            records.append(str(message) % args if args else str(message))


    def execute(sql):
        statements.append(sql)
        if "secret.key" in sql:
            raise RuntimeError(f"Thrift rejected statement: {sql}")

    monkeypatch.setattr(spark, "logger", LogCapture())
    spark._configure_spark_s3(type("Cursor", (), {"execute": staticmethod(execute)})(), {
        "s3_endpoint": "http://minio:9000",
        "s3_access_key": ACCESS_MARKER,
        "s3_secret_key": SECRET_MARKER,
        "s3_session_token": "unit-test-session-marker",
        "s3_region": "eu-west-1",
    })

    # The real cursor still receives the setting; only diagnostic output is masked.
    assert any(sql.endswith(SECRET_MARKER) for sql in statements if "secret.key" in sql)
    assert any(sql.endswith("unit-test-session-marker") for sql in statements if "session.token" in sql)
    logged = "\n".join(records)
    assert ACCESS_MARKER not in logged
    assert SECRET_MARKER not in logged
    assert "unit-test-session-marker" not in logged
    assert "spark.hadoop.fs.s3a.secret.key" in logged
    assert "<redacted>" in logged.lower()
