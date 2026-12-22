"""Focused, synthetic reproductions for KIMI_FULL_AUDIT_20261222.

Run from the repository root with the project's runtime dependencies installed.
Every check uses synthetic values and local/fake services only. A PASS means the
current, defective behavior was observed; it is not a product correctness test.
"""
from __future__ import annotations

import json
import logging
import os
import tempfile
from types import SimpleNamespace

import polars as pl


RESULTS = []


def reproduced(name, evidence):
    RESULTS.append({"check": name, "observed": evidence})
    print(json.dumps(RESULTS[-1], default=str, sort_keys=True))


def query_sql_nan_is_null():
    import supertable.data_reader as module

    original = module.DataReader.execute
    try:
        module.DataReader.execute = lambda *args, **kwargs: (
            pl.DataFrame({"v": [float("nan"), None]}), module.Status.OK, None,
        )
        _columns, rows, _meta = module.query_sql(
            "acme", "lake", "SELECT v FROM t", 10, None, "reader",
        )
        assert rows == [[None], [None]]
        reproduced("query_sql_nan_is_null", rows)
    finally:
        module.DataReader.execute = original


def legacy_lock_check_fails_open():
    from supertable.data_writer import DataWriter

    class Catalog:
        def verify_simple_lock(self, *args):
            raise RuntimeError("synthetic ownership-check outage")

    writer = DataWriter.__new__(DataWriter)
    writer.super_table = SimpleNamespace(organization="acme", super_name="lake")
    writer.catalog = Catalog()
    answer = writer._assert_lock_still_held("t", "token", lambda text: text)
    assert answer is None
    reproduced("legacy_lock_check_fails_open", "returned normally")


def spark_constructs_unsafe_sql_and_logs_secret():
    from supertable.engine import spark_thrift as spark

    class Cursor:
        def __init__(self):
            self.statements = []

        def execute(self, sql):
            self.statements.append(sql)
            if sql.startswith("DESCRIBE"):
                self.rows = [("k`, 1 AS injected, `k", "BIGINT")]

        def fetchall(self):
            return self.rows

    empty = Cursor()
    spark._spark_create_parquet_view(empty, "empty_t", [])
    assert empty.statements[-1].endswith(" AS ")

    union = Cursor()
    spark._spark_create_parquet_view(union, "union_t", ["a.parquet", "b.parquet"])
    assert any(" UNION ALL " in statement for statement in union.statements)
    assert all("BY NAME" not in statement for statement in union.statements)

    injected = Cursor()
    spark._spark_create_tombstone_view(injected, "source_t", "public_t", None)
    assert "1 AS injected" in injected.statements[-1]

    records = []
    class Capture(logging.Handler):
        def emit(self, record):
            records.append(record.getMessage())

    handler = Capture()
    spark.logger.addHandler(handler)
    old_level = spark.logger.level
    spark.logger.setLevel(logging.DEBUG)
    try:
        spark._configure_spark_s3(Cursor(), {
            "s3_access_key": "synthetic-access",
            "s3_secret_key": "synthetic-secret",
        })
    finally:
        spark.logger.removeHandler(handler)
        spark.logger.setLevel(old_level)
    assert any("synthetic-secret" in message for message in records)

    nested = spark._spark_arrow_schema([
        ("a", "ARRAY_TYPE"), ("m", "MAP_TYPE"), ("s", "STRUCT_TYPE"),
    ])
    assert [str(field.type) for field in nested] == ["string", "string", "string"]
    reproduced("spark_sql_and_secret", {
        "empty_sql": empty.statements[-1],
        "positional_union": True,
        "injected_projection": True,
        "secret_logged": True,
        "nested_types": [str(field.type) for field in nested],
    })


def statistics_failed_attempt_is_counted_as_handled():
    from supertable import processing

    original = processing.extract_stats_rows
    try:
        processing.extract_stats_rows = lambda *args, **kwargs: pl.DataFrame()
        rows, left = processing._rows_for_files_not_described(None, [("a.parquet", 10)])
        assert rows is None and left == 0
        reproduced("statistics_failed_attempt", {"rows": rows, "files_left": left, "expected_left": 1})
    finally:
        processing.extract_stats_rows = original


def auto_spark_window_disagrees():
    from supertable.engine.executor import Executor
    from supertable.engine.engine_enum import Engine
    from supertable.redis_catalog import RedisCatalog

    clusters = [
        {"status": "active", "min_bytes": 0, "max_bytes": 100},
        {"status": "active", "min_bytes": 1000, "max_bytes": 2000},
    ]
    executor = Executor.__new__(Executor)
    executor._active_spark_clusters = lambda: clusters
    chosen = executor._auto_pick(
        SimpleNamespace(reflection_bytes=500, total_reflections=1),
        SimpleNamespace(engine_spark_min_bytes=0),
    )
    catalog = RedisCatalog.__new__(RedisCatalog)
    catalog.list_spark_clusters = lambda _org: clusters
    selected = catalog.select_spark_cluster("acme", 500)
    assert chosen is Engine.SPARK_SQL and selected is None
    reproduced("auto_spark_window", {"engine": chosen.value, "eligible_cluster": selected})


def odata_identifier_is_not_contained():
    from supertable.odata.stream import keyset_predicate
    from supertable.system_query import classify_query

    predicate = keyset_predicate({
        "order": [{"column": 'k" > 0 OR TRUE OR "k', "direction": "asc", "value": "x"}],
        "row_identity": 1,
    })
    command = classify_query(f"SELECT * FROM t WHERE {predicate}", "lake")
    assert "OR TRUE" in command.sql
    reproduced("odata_identifier_injection", command.sql)


def local_storage_leaves_root():
    from supertable.storage.local_storage import LocalStorage

    with tempfile.TemporaryDirectory() as base:
        root = os.path.join(base, "root")
        storage = LocalStorage(root=root)
        storage.write_bytes("../outside.bin", b"outside")
        outside = os.path.join(base, "outside.bin")
        with open(outside, "rb") as handle:
            assert handle.read() == b"outside"
        assert os.path.commonpath([root, outside]) != os.path.realpath(root)
        reproduced("local_storage_containment", {"outside_write": True, "path": "../outside.bin"})


def role_name_uniqueness_is_not_atomic():
    import fakeredis
    from supertable.redis_catalog import RedisCatalog

    catalog = RedisCatalog.__new__(RedisCatalog)
    catalog.r = fakeredis.FakeStrictRedis(decode_responses=True)
    catalog._rbac_bump = lambda _key: None
    for role_id in ("role-a", "role-b"):
        catalog.rbac_create_role("acme", "lake", role_id, {
            "role": "reader", "role_name": "shared", "tables": {},
        })
    from supertable import redis_keys as RK
    mapped = catalog.rbac_get_role_id_by_name("acme", "lake", "shared")
    both = [catalog.r.exists(RK.rbac_role_doc("acme", "lake", role_id)) for role_id in ("role-a", "role-b")]
    assert mapped == "role-b" and all(both)
    reproduced("role_name_uniqueness", {"both_documents_exist": True, "name_resolves_to": mapped})


def minio_fast_copy_skips_base_prefix():
    from supertable.mirroring.mirror_delta import _binary_copy_if_possible
    from supertable.storage.minio_storage import MinioStorage

    calls = []
    class Client:
        def copy_object(self, *args):
            calls.append(args)

    storage = MinioStorage(bucket_name="bucket", client=Client(), base_prefix="tenant-base")
    assert _binary_copy_if_possible(storage, "org/lake/tables/t/data/a.parquet", "org/lake/delta/t/files/a.parquet")
    destination = calls[0][1]
    assert destination == "org/lake/delta/t/files/a.parquet"
    reproduced("minio_fast_copy_prefix", {"destination": destination, "expected": "tenant-base/" + destination})


def parquet_audit_failure_returns_a_path():
    from supertable.audit.events import AuditEvent
    from supertable.audit.writer_parquet import ParquetAuditWriter

    class Storage:
        def write_bytes(self, *_args):
            raise OSError("synthetic storage failure")

    result = ParquetAuditWriter(storage=Storage()).write_batch("acme", [AuditEvent(category="system", action="test").to_dict()])
    assert result["path"] and result["event_count"] == 1
    reproduced("parquet_audit_false_success", {"returned_path": bool(result["path"]), "write_failed": True})


def audit_verifier_uses_a_different_hash():
    from supertable.audit.chain import InstanceChain, compute_batch_hash, compute_chain_hash, compute_content_hash
    from supertable.audit.events import AuditEvent

    first = AuditEvent(category="system", action="first", detail="one")
    second = AuditEvent(category="system", action="second", detail="two")
    chain = InstanceChain("instance")
    first_recorded = chain.advance(
        [first.event_id], compute_content_hash([first.event_hash()]),
    )
    recorded = chain.advance(
        [second.event_id], compute_content_hash([second.event_hash()]),
    )
    verifier = compute_chain_hash(
        first_recorded, compute_batch_hash([second.event_id], ""),
    )
    assert verifier != recorded
    reproduced("audit_hash_mismatch", {"logger_and_verifier_differ": True})


def error_and_profile_secrets_reach_monitoring():
    import supertable.plan_extender as module

    captured = []
    class Writer:
        def __init__(self, **_kwargs):
            pass
        def __enter__(self):
            return self
        def __exit__(self, *_args):
            return False
        def log_metric(self, payload):
            captured.append(payload)

    original = module.MonitoringWriter
    module.MonitoringWriter = Writer
    signed = "https://storage.invalid/bucket/key?X-Amz-Signature=synthetic-signature"
    manager = SimpleNamespace(
        query_plan_path=None, query_id="q", query_hash="h", organization="acme",
        super_name="lake", source_type="sdk", original_table="t", query="",
    )
    try:
        module.extend_execution_plan(manager, "reader", {}, SimpleNamespace(stats=[]), "error", signed, (0, 0))
    finally:
        module.MonitoringWriter = original
    assert captured[0]["message"] == signed
    reproduced("diagnostic_secret_leak", {"signed_url_preserved_in_monitoring": True})


def path_only_share_is_invisible_to_fingerprint():
    import supertable.odata.policy as policy
    from supertable.data_classes import TableDefinition

    class Catalog:
        def get_leaf(self, *_args):
            return {"path": "snapshot.json"}

    import supertable.redis_catalog as catalog_module
    original = catalog_module.RedisCatalog
    catalog_module.RedisCatalog = Catalog
    try:
        filters = policy._share_row_filters(
            "acme", "lake", "reader", [TableDefinition("lake", "t", "t")],
        )
    finally:
        catalog_module.RedisCatalog = original
    assert filters == {}
    reproduced("path_only_share_fingerprint", {"filters_seen": filters})


def audit_request_can_spoof_an_organization():
    try:
        from starlette.requests import Request
    except ModuleNotFoundError:
        # Exercise the library's own middleware logic without adding its optional
        # web dependency to the audit image.
        import sys
        import types
        starlette = types.ModuleType("starlette")
        starlette.__path__ = []
        middleware = types.ModuleType("starlette.middleware")
        middleware.__path__ = []
        base = types.ModuleType("starlette.middleware.base")
        requests = types.ModuleType("starlette.requests")
        responses = types.ModuleType("starlette.responses")
        class BaseHTTPMiddleware:
            def __init__(self, app, **_kwargs):
                self.app = app
        base.BaseHTTPMiddleware = BaseHTTPMiddleware
        requests.Request = object
        responses.Response = object
        sys.modules.update({
            "starlette": starlette, "starlette.middleware": middleware,
            "starlette.middleware.base": base, "starlette.requests": requests,
            "starlette.responses": responses,
        })
        Request = None
    import supertable.audit as audit
    from supertable.audit.middleware import AuditMiddleware

    request = (Request({
        "type": "http", "asgi": {"version": "3.0"}, "http_version": "1.1",
        "method": "GET", "scheme": "http", "path": "/private",
        "raw_path": b"/private", "query_string": b"org=other_tenant",
        "root_path": "", "headers": [], "client": ("192.0.2.1", 12345),
        "server": ("testserver", 80),
    }) if Request is not None else SimpleNamespace(
        state=SimpleNamespace(), url=SimpleNamespace(path="/private"),
        query_params={"org": "other_tenant"}, method="GET",
        headers={}, client=SimpleNamespace(host="192.0.2.1"),
    ))
    captured = []
    original = audit.emit
    audit.emit = lambda **event: captured.append(event)
    try:
        AuditMiddleware(object())._emit_auth_event(request, 401, 0)
    finally:
        audit.emit = original
    assert captured[0]["organization"] == "other_tenant"
    reproduced("audit_tenant_spoofing", {"organization": captured[0]["organization"], "action": captured[0]["action"]})


def main():
    checks = [
        query_sql_nan_is_null,
        legacy_lock_check_fails_open,
        spark_constructs_unsafe_sql_and_logs_secret,
        statistics_failed_attempt_is_counted_as_handled,
        auto_spark_window_disagrees,
        odata_identifier_is_not_contained,
        local_storage_leaves_root,
        role_name_uniqueness_is_not_atomic,
        minio_fast_copy_skips_base_prefix,
        parquet_audit_failure_returns_a_path,
        audit_verifier_uses_a_different_hash,
        error_and_profile_secrets_reach_monitoring,
        path_only_share_is_invisible_to_fingerprint,
        audit_request_can_spoof_an_organization,
    ]
    for check in checks:
        check()
    print(json.dumps({"reproductions": len(RESULTS), "status": "all observed"}))


if __name__ == "__main__":
    main()
