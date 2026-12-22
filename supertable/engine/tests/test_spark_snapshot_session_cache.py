"""Snapshot-session identity, vector invalidation, and the five-version cap."""

from importlib import import_module
from types import SimpleNamespace

spark = import_module("supertable.engine.spark_thrift")


def _reflection(version, parts, signature):
    file = (
        "http://minio/lake/org/sup/tables/events/data/file.parquet?"
        f"X-Amz-Signature={signature}"
    )
    vector = SimpleNamespace(
        cache_key="lake/org/sup/tables/events/tombstone/current",
        parts_key=tuple(parts), tombstone_path=list(parts),
    )
    return SimpleNamespace(
        supers=[SimpleNamespace(
            super_name="sup", simple_name="events", simple_version=version,
            files=[file],
        )],
        tombstone_views={"events": vector}, rbac_views={},
    )


def _parser():
    return SimpleNamespace(
        get_table_tuples=lambda: [SimpleNamespace(
            alias="events", super_name="sup", simple_name="events",
        )]
    )


def _cluster():
    return {"cluster_id": "one", "thrift_host": "spark", "thrift_port": 10000}


def test_presignatures_do_not_change_snapshot_session_identity():
    first = spark._spark_session_key(_cluster(), "org", _reflection(3, ["part-1"], "one"), _parser())
    second = spark._spark_session_key(_cluster(), "org", _reflection(3, ["part-1"], "two"), _parser())
    assert first == second


def test_a_new_vector_part_changes_state_but_not_the_table_group():
    first = spark._spark_session_key(_cluster(), "org", _reflection(3, ["part-1"], "same"), _parser())
    second = spark._spark_session_key(_cluster(), "org", _reflection(3, ["part-1", "part-2"], "same"), _parser())
    assert first[0] != second[0]
    assert first[1] == second[1]


class _Closeable:
    def __init__(self):
        self.closed = False
        self._transport = None

    def close(self):
        self.closed = True


class _Connection(_Closeable):
    def __init__(self):
        super().__init__()
        self.cur = _Closeable()

    def cursor(self):
        return self.cur


def test_only_five_idle_versions_of_one_table_are_retained(monkeypatch):
    monkeypatch.setenv("SUPERTABLE_SPARK_SESSION_VERSIONS_MAX", "5")
    monkeypatch.setenv("SUPERTABLE_SPARK_SESSION_CACHE_MAX", "64")
    spark._SPARK_SESSIONS.clear()
    group = b"group-for-this-test"
    try:
        for version in range(9):
            spark._offer_spark_session((f"state-{version}".encode(), group), spark._SparkSession(_Connection(), _Closeable()))
        keys = list(spark._SPARK_SESSIONS)
        assert len(keys) == 5
        assert {key[0] for key in keys} == {f"state-{version}".encode() for version in range(4, 9)}
        assert all(len(sessions) == 1 for sessions in spark._SPARK_SESSIONS.values())
    finally:
        for sessions in list(spark._SPARK_SESSIONS.values()):
            for session in sessions:
                spark._close_spark_session(session)
        spark._SPARK_SESSIONS.clear()
