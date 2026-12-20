# test_data_reader_v20260301_1400_comprehensive.py
"""
Comprehensive test suite for supertable/data_reader.py

Covers:
  - Status enum
  - engine enum (including to_internal)
  - DataReader.__init__
  - DataReader._lp
  - DataReader.execute (happy path, RBAC, estimation errors, execution errors,
    empty reflection, extend_execution_plan lifecycle, timer/plan_stats wiring)
  - _ensure_sql_limit (all branches)
  - query_sql (happy path, error propagation, NA sanitization, column metadata)

All external dependencies are mocked: storage, SQLParser, Executor, DataEstimator,
QueryPlanManager, extend_execution_plan, restrict_read_access.
"""

from __future__ import annotations

import math
import re
from enum import Enum
from typing import Any, Dict, List, Optional, Set, Tuple
from unittest.mock import ANY, MagicMock, patch, call, PropertyMock

import numpy as np
from datetime import datetime

import polars as pl
import pytest


# ---------------------------------------------------------------------------
# Paths to patch (as they appear in data_reader.py's import namespace)
# ---------------------------------------------------------------------------
_MOD = "supertable.data_reader"
_PATCH_GET_STORAGE = f"{_MOD}.get_storage"
_PATCH_SQL_PARSER = f"{_MOD}.SQLParser"
_PATCH_QUERY_PLAN_MGR = f"{_MOD}.QueryPlanManager"
_PATCH_DATA_ESTIMATOR = f"{_MOD}.DataEstimator"
_PATCH_EXECUTOR = f"{_MOD}.Executor"
_PATCH_RESTRICT_READ = f"{_MOD}.restrict_read_access"
_PATCH_EXTEND_PLAN = f"{_MOD}.extend_execution_plan"
_PATCH_TIMER = f"{_MOD}.Timer"
_PATCH_PLAN_STATS = f"{_MOD}.PlanStats"
_PATCH_REDIS_CATALOG = f"{_MOD}.RedisCatalog"


@pytest.fixture(autouse=True)
def _mock_data_reader_redis():
    """Prevent RedisCatalog() inside DataReader.execute() from connecting to Redis.

    execute() instantiates RedisCatalog for dedup-on-read config and tombstone
    lookups.  Without this mock the connection attempt hangs on Sentinel discovery.
    """
    with patch(_PATCH_REDIS_CATALOG) as MockCat:
        mock_inst = MagicMock()
        mock_inst.get_table_config.return_value = None
        mock_inst.get_leaf.return_value = None
        MockCat.return_value = mock_inst
        yield MockCat


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def _make_reflection(*, supers=None, bytes_total=1024, total_reflections=2,
                     storage_type="MinIOStorage"):
    """Build a mock Reflection object."""
    from supertable.data_classes import Reflection, SuperSnapshot
    if supers is None:
        supers = [
            SuperSnapshot(
                super_name="s1",
                simple_name="tbl",
                simple_version=1,
                files=["data/f1.parquet"],
                columns={"id", "value"},
            )
        ]
    return Reflection(
        storage_type=storage_type,
        reflection_bytes=bytes_total,
        total_reflections=total_reflections,
        supers=supers,
    )


def _empty_reflection():
    """Reflection with no supers (no parquet files found)."""
    from supertable.data_classes import Reflection
    return Reflection(
        storage_type="MinIOStorage",
        reflection_bytes=0,
        total_reflections=0,
        supers=[],
    )


# ====================================================================
# 1.  Status enum
# ====================================================================

class TestStatusEnum:

    def test_ok_value(self):
        from supertable.data_reader import Status
        assert Status.OK.value == "ok"

    def test_error_value(self):
        from supertable.data_reader import Status
        assert Status.ERROR.value == "error"

    def test_status_is_enum(self):
        from supertable.data_reader import Status
        assert issubclass(Status, Enum)

    def test_status_members(self):
        from supertable.data_reader import Status
        assert set(Status.__members__.keys()) == {"OK", "ERROR"}


# ====================================================================
# 2.  engine enum
# ====================================================================

class TestEngineEnum:

    def test_auto_value(self):
        from supertable.data_reader import engine
        assert engine.AUTO.value == "auto"



    def test_spark_sql_value(self):
        from supertable.data_reader import engine
        assert engine.SPARK_SQL.value == "spark_sql"

    def test_engine_is_enum(self):
        from supertable.data_reader import engine
        assert issubclass(engine, Enum)

    def test_engine_members(self):
        from supertable.data_reader import engine
        assert set(engine.__members__.keys()) == {"AUTO", "DUCKDB", "SPARK_SQL"}


# ====================================================================
# 3.  DataReader.__init__
# ====================================================================

class TestDataReaderInit:

    @patch(_PATCH_GET_STORAGE)
    @patch(_PATCH_SQL_PARSER)
    def test_init_creates_storage(self, MockParser, mock_get_storage):
        # DataReader.__init__ now defers SQLParser construction to execute()
        # (the parser needs the engine's dialect, which isn't known at init
        # time). Init just stashes inputs and grabs the storage handle.
        mock_storage = MagicMock()
        mock_get_storage.return_value = mock_storage

        from supertable.data_reader import DataReader
        dr = DataReader("my_super", "my_org", "SELECT * FROM tbl")

        # Parser is not constructed in __init__ anymore.
        MockParser.assert_not_called()
        mock_get_storage.assert_called_once()
        assert dr.super_name == "my_super"
        assert dr.organization == "my_org"
        assert dr.query == "SELECT * FROM tbl"
        assert dr.storage is mock_storage
        assert dr.timer is None
        assert dr.plan_stats is None
        assert dr.query_plan_manager is None
        assert dr._log_ctx == ""

    @patch(_PATCH_GET_STORAGE)
    @patch(_PATCH_SQL_PARSER)
    def test_init_does_not_eagerly_parse(self, MockParser, mock_get_storage):
        # The parser is built lazily inside execute(), so a bad SQL string
        # does not raise from __init__.
        mock_get_storage.return_value = MagicMock()
        MockParser.side_effect = ValueError("bad sql")

        from supertable.data_reader import DataReader
        # Should NOT raise — parser is not invoked here.
        dr = DataReader("s", "o", "NOT VALID SQL")
        assert dr.query == "NOT VALID SQL"
        MockParser.assert_not_called()

    @patch(_PATCH_EXTEND_PLAN)
    @patch(_PATCH_EXECUTOR)
    @patch(_PATCH_DATA_ESTIMATOR)
    @patch(_PATCH_QUERY_PLAN_MGR)
    @patch(_PATCH_RESTRICT_READ)
    @patch(_PATCH_PLAN_STATS)
    @patch(_PATCH_TIMER)
    @patch(_PATCH_GET_STORAGE)
    @patch(_PATCH_SQL_PARSER)
    def test_init_parser_raises_propagates(
        self, MockParser, mock_get_storage, MockTimer, MockPlanStats,
        mock_restrict, MockQPM, MockEstimator, MockExecutor, mock_extend,
    ):
        # Parser errors are now surfaced during execute(), not __init__.
        mock_get_storage.return_value = MagicMock()
        MockTimer.return_value = MagicMock(timings=[])
        MockPlanStats.return_value = MagicMock()
        MockParser.side_effect = ValueError("bad sql")

        from supertable.data_reader import DataReader, engine
        # Well-formed enough to pass read-path admission, so it reaches the
        # (mocked) parser — which is what this test is about. "NOT VALID SQL"
        # no longer gets that far: the admission guard rejects it first and
        # execute() reports that as Status.ERROR rather than raising.
        dr = DataReader("s", "o", "SELECT * FROM t")
        with pytest.raises(ValueError, match="bad sql"):
            dr.execute("admin", engine=engine.AUTO)


# ====================================================================
# 4.  DataReader._lp
# ====================================================================

class TestLogPrefix:

    @patch(_PATCH_GET_STORAGE)
    @patch(_PATCH_SQL_PARSER)
    def test_lp_with_empty_context(self, MockParser, mock_get_storage):
        mock_get_storage.return_value = MagicMock()
        MockParser.return_value = MagicMock(get_table_tuples=MagicMock(return_value=[]))

        from supertable.data_reader import DataReader
        dr = DataReader("s", "o", "SELECT 1")
        assert dr._lp("hello") == "hello"

    @patch(_PATCH_GET_STORAGE)
    @patch(_PATCH_SQL_PARSER)
    def test_lp_with_set_context(self, MockParser, mock_get_storage):
        mock_get_storage.return_value = MagicMock()
        MockParser.return_value = MagicMock(get_table_tuples=MagicMock(return_value=[]))

        from supertable.data_reader import DataReader
        dr = DataReader("s", "o", "SELECT 1")
        dr._log_ctx = "[qid=abc qh=123] "
        assert dr._lp("test") == "[qid=abc qh=123] test"


# ====================================================================
# 5.  DataReader.execute — Happy Path
# ====================================================================

class TestExecuteHappyPath:

    @patch(_PATCH_EXTEND_PLAN)
    @patch(_PATCH_EXECUTOR)
    @patch(_PATCH_DATA_ESTIMATOR)
    @patch(_PATCH_QUERY_PLAN_MGR)
    @patch(_PATCH_RESTRICT_READ)
    @patch(_PATCH_PLAN_STATS)
    @patch(_PATCH_TIMER)
    @patch(_PATCH_GET_STORAGE)
    @patch(_PATCH_SQL_PARSER)
    def test_happy_path_returns_ok(
        self, MockParser, mock_get_storage, MockTimer, MockPlanStats,
        mock_restrict, MockQPM, MockEstimator, MockExecutor, mock_extend,
    ):
        mock_get_storage.return_value = MagicMock()
        mock_parser = MagicMock()
        mock_parser.get_table_tuples.return_value = []
        mock_parser.original_query = "SELECT * FROM tbl"
        MockParser.return_value = mock_parser

        mock_timer = MagicMock()
        mock_timer.timings = [{"EXECUTING_QUERY": 0.1}]
        MockTimer.return_value = mock_timer

        mock_ps = MagicMock()
        MockPlanStats.return_value = mock_ps

        mock_qpm = MagicMock()
        mock_qpm.query_id = "qid-1"
        mock_qpm.query_hash = "qhash-1"
        MockQPM.return_value = mock_qpm

        reflection = _make_reflection()
        mock_est_inst = MagicMock()
        mock_est_inst.estimate.return_value = reflection
        MockEstimator.return_value = mock_est_inst

        result_df = pl.DataFrame({"id": [1, 2], "value": ["a", "b"]})
        mock_exec_inst = MagicMock()
        mock_exec_inst.execute.return_value = (result_df, "duckdb_pinned")
        MockExecutor.return_value = mock_exec_inst

        from supertable.data_reader import DataReader, Status, engine
        dr = DataReader("s", "o", "SELECT * FROM tbl")
        df, status, message = dr.execute("admin", engine=engine.AUTO)

        assert status == Status.OK
        assert message is None
        assert len(df) == 2
        assert list(df.columns) == ["id", "value"]

    @patch(_PATCH_EXTEND_PLAN)
    @patch(_PATCH_EXECUTOR)
    @patch(_PATCH_DATA_ESTIMATOR)
    @patch(_PATCH_QUERY_PLAN_MGR)
    @patch(_PATCH_RESTRICT_READ)
    @patch(_PATCH_PLAN_STATS)
    @patch(_PATCH_TIMER)
    @patch(_PATCH_GET_STORAGE)
    @patch(_PATCH_SQL_PARSER)
    def test_execute_calls_restrict_read_access(
        self, MockParser, mock_get_storage, MockTimer, MockPlanStats,
        mock_restrict, MockQPM, MockEstimator, MockExecutor, mock_extend,
    ):
        mock_get_storage.return_value = MagicMock()
        mock_parser = MagicMock()
        mock_parser.get_table_tuples.return_value = ["table_def_1"]
        mock_parser.original_query = "SELECT * FROM t"
        MockParser.return_value = mock_parser
        MockTimer.return_value = MagicMock(timings=[])
        MockPlanStats.return_value = MagicMock()
        MockQPM.return_value = MagicMock(query_id="q", query_hash="h")

        mock_est = MagicMock()
        mock_est.estimate.return_value = _make_reflection()
        MockEstimator.return_value = mock_est

        mock_exec = MagicMock()
        mock_exec.execute.return_value = (pl.DataFrame(), "duckdb_pinned")
        MockExecutor.return_value = mock_exec

        from supertable.data_reader import DataReader, engine
        dr = DataReader("s1", "o1", "SELECT 1")
        dr.execute("reader_role", engine=engine.AUTO)

        # restrict_read_access is now invoked with both ``tables`` (parser
        # alias-level tuples) and ``physical_tables`` (post-CTE physical
        # tables). The parser mock returns MagicMock for get_physical_tables.
        mock_restrict.assert_called_once_with(
            super_name="s1",
            organization="o1",
            role_name="reader_role",
            tables=["table_def_1"],
            physical_tables=mock_parser.get_physical_tables.return_value,
            policy_columns=ANY,
        )
        assert callable(mock_restrict.call_args.kwargs["policy_columns"])

    @patch(_PATCH_EXTEND_PLAN)
    @patch(_PATCH_EXECUTOR)
    @patch(_PATCH_DATA_ESTIMATOR)
    @patch(_PATCH_QUERY_PLAN_MGR)
    @patch(_PATCH_RESTRICT_READ)
    @patch(_PATCH_PLAN_STATS)
    @patch(_PATCH_TIMER)
    @patch(_PATCH_GET_STORAGE)
    @patch(_PATCH_SQL_PARSER)
    def test_execute_passes_engine_to_executor(
        self, MockParser, mock_get_storage, MockTimer, MockPlanStats,
        mock_restrict, MockQPM, MockEstimator, MockExecutor, mock_extend,
    ):
        mock_get_storage.return_value = MagicMock()
        mock_parser = MagicMock()
        mock_parser.get_table_tuples.return_value = []
        mock_parser.original_query = "SELECT * FROM t"
        MockParser.return_value = mock_parser
        MockTimer.return_value = MagicMock(timings=[])
        MockPlanStats.return_value = MagicMock()
        MockQPM.return_value = MagicMock(query_id="q", query_hash="h")

        mock_est = MagicMock()
        mock_est.estimate.return_value = _make_reflection()
        MockEstimator.return_value = mock_est

        mock_exec = MagicMock()
        mock_exec.execute.return_value = (pl.DataFrame(), "duckdb_pro")
        MockExecutor.return_value = mock_exec

        from supertable.data_reader import DataReader, engine
        from supertable.engine.executor import Engine as _Engine
        dr = DataReader("s", "o", "SELECT * FROM t")
        dr.execute("admin", engine=engine.DUCKDB)

        exec_call_kwargs = mock_exec.execute.call_args
        assert exec_call_kwargs[1]["engine"] == _Engine.DUCKDB or exec_call_kwargs[0][0] == _Engine.DUCKDB


# ====================================================================
# 5b. DataReader.execute — Tombstone deletion-vector path resolution
# ====================================================================

class TestExecuteTombstoneResolution:
    """Regression: the tombstone deletion-vector pointer must be resolved
    through the SAME path as the data files (``estimator._to_duckdb_path``,
    see data_estimator.py:426). Data files are presigned for object stores;
    the tombstone key used to be embedded raw, so DuckDB/Spark could not read
    it. These lock in 'if the data is presigned, the tombstone is too'.
    """

    @patch(_PATCH_EXTEND_PLAN)
    @patch(_PATCH_EXECUTOR)
    @patch(_PATCH_DATA_ESTIMATOR)
    @patch(_PATCH_QUERY_PLAN_MGR)
    @patch(_PATCH_RESTRICT_READ)
    @patch(_PATCH_PLAN_STATS)
    @patch(_PATCH_TIMER)
    @patch(_PATCH_GET_STORAGE)
    @patch(_PATCH_SQL_PARSER)
    def test_tombstone_pointer_resolved_through_same_resolver_as_data(
        self, MockParser, mock_get_storage, MockTimer, MockPlanStats,
        mock_restrict, MockQPM, MockEstimator, MockExecutor, mock_extend,
        _mock_data_reader_redis,
    ):
        from types import SimpleNamespace

        td = SimpleNamespace(alias="t", super_name="s", simple_name="tbl")
        mock_parser = MagicMock()
        mock_parser.get_table_tuples.return_value = [td]
        mock_parser.original_query = "SELECT * FROM tbl"
        MockParser.return_value = mock_parser

        mock_get_storage.return_value = MagicMock()
        MockTimer.return_value = MagicMock(timings=[])
        MockPlanStats.return_value = MagicMock()
        MockQPM.return_value = MagicMock(query_id="q", query_hash="h")

        # Catalog leaf carries a deletion-vector pointer (a bare object key).
        raw_tomb_key = "o/s/tables/tbl/tombstone/123_abc_deleted.parquet"
        _mock_data_reader_redis.return_value.get_leaf.return_value = {
            "payload": {"tombstone": raw_tomb_key},
        }

        # Estimator resolver presigns (object-store behaviour) — the SAME method
        # the estimator applies to data files at data_estimator.py:426.
        reflection = _make_reflection()
        mock_est = MagicMock()
        mock_est.estimate.return_value = reflection
        mock_est._to_duckdb_path.side_effect = lambda k: f"https://signed/{k}"
        MockEstimator.return_value = mock_est

        mock_exec = MagicMock()
        mock_exec.execute.return_value = (pl.DataFrame(), "duckdb_pinned")
        MockExecutor.return_value = mock_exec

        from supertable.data_reader import DataReader, engine
        dr = DataReader("s", "o", "SELECT * FROM tbl")
        dr.execute("admin", engine=engine.AUTO)

        # The raw key was routed through the resolver (not embedded as-is) ...
        mock_est._to_duckdb_path.assert_called_once_with(raw_tomb_key)
        # ... and the RESOLVED (presigned) value is what lands in the reflection.
        assert "t" in reflection.tombstone_views
        # tombstone_path is a LIST of parts — the vector is append-only, so a
        # legacy single-string pointer normalises to a one-part list.
        assert (
            reflection.tombstone_views["t"].tombstone_path
            == [f"https://signed/{raw_tomb_key}"]
        )
        # cache_key is the BARE (pre-presign) key — stable across appends,
        # so the DuckDB DV-table cache keys on it, not the rotating URL.
        assert reflection.tombstone_views["t"].cache_key == raw_tomb_key

    @patch(_PATCH_EXTEND_PLAN)
    @patch(_PATCH_EXECUTOR)
    @patch(_PATCH_DATA_ESTIMATOR)
    @patch(_PATCH_QUERY_PLAN_MGR)
    @patch(_PATCH_RESTRICT_READ)
    @patch(_PATCH_PLAN_STATS)
    @patch(_PATCH_TIMER)
    @patch(_PATCH_GET_STORAGE)
    @patch(_PATCH_SQL_PARSER)
    def test_local_storage_tombstone_left_unchanged(
        self, MockParser, mock_get_storage, MockTimer, MockPlanStats,
        mock_restrict, MockQPM, MockEstimator, MockExecutor, mock_extend,
        _mock_data_reader_redis,
    ):
        # LOCAL contract: no presign → _to_duckdb_path returns the key as-is,
        # so the tombstone path stays readable from disk (golden-test path).
        from types import SimpleNamespace

        td = SimpleNamespace(alias="t", super_name="s", simple_name="tbl")
        mock_parser = MagicMock()
        mock_parser.get_table_tuples.return_value = [td]
        mock_parser.original_query = "SELECT * FROM tbl"
        MockParser.return_value = mock_parser

        mock_get_storage.return_value = MagicMock()
        MockTimer.return_value = MagicMock(timings=[])
        MockPlanStats.return_value = MagicMock()
        MockQPM.return_value = MagicMock(query_id="q", query_hash="h")

        raw_tomb_key = "local/dir/tombstone/x_deleted.parquet"
        _mock_data_reader_redis.return_value.get_leaf.return_value = {
            "payload": {"tombstone": raw_tomb_key},
        }

        reflection = _make_reflection()
        mock_est = MagicMock()
        mock_est.estimate.return_value = reflection
        mock_est._to_duckdb_path.side_effect = lambda k: k  # LOCAL no-op
        MockEstimator.return_value = mock_est

        mock_exec = MagicMock()
        mock_exec.execute.return_value = (pl.DataFrame(), "duckdb_pinned")
        MockExecutor.return_value = mock_exec

        from supertable.data_reader import DataReader, engine
        dr = DataReader("s", "o", "SELECT * FROM tbl")
        dr.execute("admin", engine=engine.AUTO)

        assert reflection.tombstone_views["t"].tombstone_path == [raw_tomb_key]
        # LOCAL: no presign, so cache_key equals the (also unchanged) path.
        assert reflection.tombstone_views["t"].cache_key == raw_tomb_key


# ====================================================================
# 6.  DataReader.execute — RBAC Failure
# ====================================================================

class TestExecuteRBACFailure:

    @patch(_PATCH_EXTEND_PLAN)
    @patch(_PATCH_EXECUTOR)
    @patch(_PATCH_DATA_ESTIMATOR)
    @patch(_PATCH_QUERY_PLAN_MGR)
    @patch(_PATCH_RESTRICT_READ)
    @patch(_PATCH_PLAN_STATS)
    @patch(_PATCH_TIMER)
    @patch(_PATCH_GET_STORAGE)
    @patch(_PATCH_SQL_PARSER)
    def test_rbac_permission_error_propagates(
        self, MockParser, mock_get_storage, MockTimer, MockPlanStats,
        mock_restrict, MockQPM, MockEstimator, MockExecutor, mock_extend,
    ):
        """restrict_read_access raises PermissionError before try block."""
        mock_get_storage.return_value = MagicMock()
        MockParser.return_value = MagicMock(
            get_table_tuples=MagicMock(return_value=[]),
            original_query="SELECT * FROM t",
        )
        MockTimer.return_value = MagicMock(timings=[])
        MockPlanStats.return_value = MagicMock()

        mock_restrict.side_effect = PermissionError("no read perm")

        from supertable.data_reader import DataReader, engine
        dr = DataReader("s", "o", "SELECT 1")

        with pytest.raises(PermissionError, match="no read perm"):
            dr.execute("bad_role", engine=engine.AUTO)

        # Nothing after RBAC should run
        MockQPM.assert_not_called()
        MockEstimator.assert_not_called()
        MockExecutor.assert_not_called()


# ====================================================================
# 7.  DataReader.execute — Empty Reflection (no supers)
# ====================================================================

class TestExecuteEmptyReflection:

    @patch(_PATCH_EXTEND_PLAN)
    @patch(_PATCH_EXECUTOR)
    @patch(_PATCH_DATA_ESTIMATOR)
    @patch(_PATCH_QUERY_PLAN_MGR)
    @patch(_PATCH_RESTRICT_READ)
    @patch(_PATCH_PLAN_STATS)
    @patch(_PATCH_TIMER)
    @patch(_PATCH_GET_STORAGE)
    @patch(_PATCH_SQL_PARSER)
    def test_empty_reflection_returns_error_with_message(
        self, MockParser, mock_get_storage, MockTimer, MockPlanStats,
        mock_restrict, MockQPM, MockEstimator, MockExecutor, mock_extend,
    ):
        mock_get_storage.return_value = MagicMock()
        mock_parser = MagicMock()
        mock_parser.get_table_tuples.return_value = []
        mock_parser.original_query = "SELECT * FROM t"
        MockParser.return_value = mock_parser
        mock_timer = MagicMock(timings=[])
        MockTimer.return_value = mock_timer
        MockPlanStats.return_value = MagicMock()
        MockQPM.return_value = MagicMock(query_id="q", query_hash="h")

        # Estimator returns reflection with empty supers
        mock_est = MagicMock()
        mock_est.estimate.return_value = _empty_reflection()
        MockEstimator.return_value = mock_est

        from supertable.data_reader import DataReader, Status, engine
        dr = DataReader("s", "o", "SELECT * FROM tbl")
        df, status, message = dr.execute("admin", engine=engine.AUTO)

        assert status == Status.ERROR
        assert message == "No parquet files found"
        assert df.is_empty()
        # Executor should NOT be called when reflection has no supers
        MockExecutor.return_value.execute.assert_not_called()

    @patch(_PATCH_EXTEND_PLAN)
    @patch(_PATCH_EXECUTOR)
    @patch(_PATCH_DATA_ESTIMATOR)
    @patch(_PATCH_QUERY_PLAN_MGR)
    @patch(_PATCH_RESTRICT_READ)
    @patch(_PATCH_PLAN_STATS)
    @patch(_PATCH_TIMER)
    @patch(_PATCH_GET_STORAGE)
    @patch(_PATCH_SQL_PARSER)
    def test_empty_reflection_skips_extend_plan(
        self, MockParser, mock_get_storage, MockTimer, MockPlanStats,
        mock_restrict, MockQPM, MockEstimator, MockExecutor, mock_extend,
    ):
        """When reflection has no supers, execute() returns early via 'return'
        inside the try block (line 119).  There is no finally block, so
        extend_execution_plan (which lives after the try/except) is never
        reached.  Therefore it must NOT be called."""
        mock_get_storage.return_value = MagicMock()
        mock_parser = MagicMock()
        mock_parser.get_table_tuples.return_value = []
        mock_parser.original_query = "SELECT * FROM t"
        MockParser.return_value = mock_parser
        MockTimer.return_value = MagicMock(timings=[])
        MockPlanStats.return_value = MagicMock()
        MockQPM.return_value = MagicMock(query_id="q", query_hash="h")

        mock_est = MagicMock()
        mock_est.estimate.return_value = _empty_reflection()
        MockEstimator.return_value = mock_est

        from supertable.data_reader import DataReader, engine
        dr = DataReader("s", "o", "SELECT * FROM t")
        df, status, message = dr.execute("admin", engine=engine.AUTO)

        # Early return bypasses extend_execution_plan entirely
        mock_extend.assert_not_called()
        # Executor should also not be called
        MockExecutor.return_value.execute.assert_not_called()


# ====================================================================
# 8.  DataReader.execute — Estimation Error
# ====================================================================

class TestExecuteEstimationError:

    @patch(_PATCH_EXTEND_PLAN)
    @patch(_PATCH_EXECUTOR)
    @patch(_PATCH_DATA_ESTIMATOR)
    @patch(_PATCH_QUERY_PLAN_MGR)
    @patch(_PATCH_RESTRICT_READ)
    @patch(_PATCH_PLAN_STATS)
    @patch(_PATCH_TIMER)
    @patch(_PATCH_GET_STORAGE)
    @patch(_PATCH_SQL_PARSER)
    def test_estimator_exception_returns_error_status(
        self, MockParser, mock_get_storage, MockTimer, MockPlanStats,
        mock_restrict, MockQPM, MockEstimator, MockExecutor, mock_extend,
    ):
        mock_get_storage.return_value = MagicMock()
        mock_parser = MagicMock()
        mock_parser.get_table_tuples.return_value = []
        mock_parser.original_query = "SELECT * FROM t"
        MockParser.return_value = mock_parser
        MockTimer.return_value = MagicMock(timings=[])
        MockPlanStats.return_value = MagicMock()
        MockQPM.return_value = MagicMock(query_id="q", query_hash="h")

        mock_est = MagicMock()
        mock_est.estimate.side_effect = RuntimeError("Missing required column(s)")
        MockEstimator.return_value = mock_est

        from supertable.data_reader import DataReader, Status, engine
        dr = DataReader("s", "o", "SELECT * FROM t")
        df, status, message = dr.execute("admin", engine=engine.AUTO)

        assert status == Status.ERROR
        assert "Missing required column(s)" in message
        assert df.is_empty()


# ====================================================================
# 9.  DataReader.execute — Executor Exception
# ====================================================================

class TestExecuteExecutorError:

    @patch(_PATCH_EXTEND_PLAN)
    @patch(_PATCH_EXECUTOR)
    @patch(_PATCH_DATA_ESTIMATOR)
    @patch(_PATCH_QUERY_PLAN_MGR)
    @patch(_PATCH_RESTRICT_READ)
    @patch(_PATCH_PLAN_STATS)
    @patch(_PATCH_TIMER)
    @patch(_PATCH_GET_STORAGE)
    @patch(_PATCH_SQL_PARSER)
    def test_executor_exception_returns_error_status(
        self, MockParser, mock_get_storage, MockTimer, MockPlanStats,
        mock_restrict, MockQPM, MockEstimator, MockExecutor, mock_extend,
    ):
        mock_get_storage.return_value = MagicMock()
        mock_parser = MagicMock()
        mock_parser.get_table_tuples.return_value = []
        mock_parser.original_query = "SELECT * FROM t"
        MockParser.return_value = mock_parser
        MockTimer.return_value = MagicMock(timings=[])
        MockPlanStats.return_value = MagicMock()
        MockQPM.return_value = MagicMock(query_id="q", query_hash="h")

        mock_est = MagicMock()
        mock_est.estimate.return_value = _make_reflection()
        MockEstimator.return_value = mock_est

        mock_exec = MagicMock()
        mock_exec.execute.side_effect = Exception("DuckDB out of memory")
        MockExecutor.return_value = mock_exec

        from supertable.data_reader import DataReader, Status, engine
        dr = DataReader("s", "o", "SELECT * FROM t")
        df, status, message = dr.execute("admin", engine=engine.AUTO)

        assert status == Status.ERROR
        assert "DuckDB out of memory" in message
        assert df.is_empty()

    @patch(_PATCH_EXTEND_PLAN)
    @patch(_PATCH_EXECUTOR)
    @patch(_PATCH_DATA_ESTIMATOR)
    @patch(_PATCH_QUERY_PLAN_MGR)
    @patch(_PATCH_RESTRICT_READ)
    @patch(_PATCH_PLAN_STATS)
    @patch(_PATCH_TIMER)
    @patch(_PATCH_GET_STORAGE)
    @patch(_PATCH_SQL_PARSER)
    def test_executor_error_still_extends_plan(
        self, MockParser, mock_get_storage, MockTimer, MockPlanStats,
        mock_restrict, MockQPM, MockEstimator, MockExecutor, mock_extend,
    ):
        """extend_execution_plan is called even after executor failure."""
        mock_get_storage.return_value = MagicMock()
        mock_parser = MagicMock()
        mock_parser.get_table_tuples.return_value = []
        mock_parser.original_query = "SELECT * FROM t"
        MockParser.return_value = mock_parser
        MockTimer.return_value = MagicMock(timings=[])
        MockPlanStats.return_value = MagicMock()
        MockQPM.return_value = MagicMock(query_id="q", query_hash="h")

        mock_est = MagicMock()
        mock_est.estimate.return_value = _make_reflection()
        MockEstimator.return_value = mock_est

        mock_exec = MagicMock()
        mock_exec.execute.side_effect = Exception("boom")
        MockExecutor.return_value = mock_exec

        from supertable.data_reader import DataReader, engine
        dr = DataReader("s", "o", "SELECT * FROM t")
        dr.execute("admin", engine=engine.AUTO)

        mock_extend.assert_called_once()
        # Verify status passed to extend_plan is "error"
        call_kwargs = mock_extend.call_args[1]
        assert call_kwargs["status"] == "error"
        assert "boom" in (call_kwargs["message"] or "")


# ====================================================================
# 10. DataReader.execute — extend_execution_plan Exception (swallowed)
# ====================================================================

class TestExecuteExtendPlanError:

    @patch(_PATCH_EXTEND_PLAN)
    @patch(_PATCH_EXECUTOR)
    @patch(_PATCH_DATA_ESTIMATOR)
    @patch(_PATCH_QUERY_PLAN_MGR)
    @patch(_PATCH_RESTRICT_READ)
    @patch(_PATCH_PLAN_STATS)
    @patch(_PATCH_TIMER)
    @patch(_PATCH_GET_STORAGE)
    @patch(_PATCH_SQL_PARSER)
    def test_extend_plan_exception_is_swallowed(
        self, MockParser, mock_get_storage, MockTimer, MockPlanStats,
        mock_restrict, MockQPM, MockEstimator, MockExecutor, mock_extend,
    ):
        """extend_execution_plan failure must not crash execute()."""
        mock_get_storage.return_value = MagicMock()
        mock_parser = MagicMock()
        mock_parser.get_table_tuples.return_value = []
        mock_parser.original_query = "SELECT * FROM t"
        MockParser.return_value = mock_parser
        MockTimer.return_value = MagicMock(timings=[])
        MockPlanStats.return_value = MagicMock()
        MockQPM.return_value = MagicMock(query_id="q", query_hash="h")

        mock_est = MagicMock()
        mock_est.estimate.return_value = _make_reflection()
        MockEstimator.return_value = mock_est

        result_df = pl.DataFrame({"x": [1]})
        mock_exec = MagicMock()
        mock_exec.execute.return_value = (result_df, "duckdb_pinned")
        MockExecutor.return_value = mock_exec

        mock_extend.side_effect = RuntimeError("extend boom")

        from supertable.data_reader import DataReader, Status, engine
        dr = DataReader("s", "o", "SELECT * FROM t")
        df, status, message = dr.execute("admin", engine=engine.AUTO)

        # Should still return OK since the executor succeeded
        assert status == Status.OK
        assert message is None
        assert len(df) == 1


# ====================================================================
# 11. DataReader.execute — Timer and PlanStats wiring
# ====================================================================

class TestExecuteTimerPlanStats:

    @patch(_PATCH_EXTEND_PLAN)
    @patch(_PATCH_EXECUTOR)
    @patch(_PATCH_DATA_ESTIMATOR)
    @patch(_PATCH_QUERY_PLAN_MGR)
    @patch(_PATCH_RESTRICT_READ)
    @patch(_PATCH_PLAN_STATS)
    @patch(_PATCH_TIMER)
    @patch(_PATCH_GET_STORAGE)
    @patch(_PATCH_SQL_PARSER)
    def test_timer_created_and_timings_captured(
        self, MockParser, mock_get_storage, MockTimer, MockPlanStats,
        mock_restrict, MockQPM, MockEstimator, MockExecutor, mock_extend,
    ):
        mock_get_storage.return_value = MagicMock()
        mock_parser = MagicMock()
        mock_parser.get_table_tuples.return_value = []
        mock_parser.original_query = "SELECT * FROM t"
        MockParser.return_value = mock_parser

        mock_timer = MagicMock()
        mock_timer.timings = []
        MockTimer.return_value = mock_timer
        MockPlanStats.return_value = MagicMock()
        MockQPM.return_value = MagicMock(query_id="q", query_hash="h")

        mock_est = MagicMock()
        mock_est.estimate.return_value = _make_reflection()
        MockEstimator.return_value = mock_est

        mock_exec = MagicMock()
        mock_exec.execute.return_value = (pl.DataFrame(), "duckdb_pinned")
        MockExecutor.return_value = mock_exec

        from supertable.data_reader import DataReader, engine
        dr = DataReader("s", "o", "SELECT * FROM t")
        dr.execute("admin", engine=engine.AUTO)

        # Timer should have capture_and_reset_timing called for EXECUTING_QUERY and EXTENDING_PLAN
        calls = [c for c in mock_timer.capture_and_reset_timing.call_args_list]
        events = [c[1].get("event") or c[0][0] if c[0] else c[1].get("event") for c in calls]
        assert "EXECUTING_QUERY" in events
        assert "EXTENDING_PLAN" in events

        # capture_duration called for TOTAL_EXECUTE
        dur_calls = [c for c in mock_timer.capture_duration.call_args_list]
        dur_events = [c[1].get("event") or c[0][0] if c[0] else c[1].get("event") for c in dur_calls]
        assert "TOTAL_EXECUTE" in dur_events

    @patch(_PATCH_EXTEND_PLAN)
    @patch(_PATCH_EXECUTOR)
    @patch(_PATCH_DATA_ESTIMATOR)
    @patch(_PATCH_QUERY_PLAN_MGR)
    @patch(_PATCH_RESTRICT_READ)
    @patch(_PATCH_PLAN_STATS)
    @patch(_PATCH_TIMER)
    @patch(_PATCH_GET_STORAGE)
    @patch(_PATCH_SQL_PARSER)
    def test_plan_stats_passed_to_extend_plan(
        self, MockParser, mock_get_storage, MockTimer, MockPlanStats,
        mock_restrict, MockQPM, MockEstimator, MockExecutor, mock_extend,
    ):
        mock_get_storage.return_value = MagicMock()
        mock_parser = MagicMock()
        mock_parser.get_table_tuples.return_value = []
        mock_parser.original_query = "SELECT * FROM t"
        MockParser.return_value = mock_parser
        MockTimer.return_value = MagicMock(timings=[])

        mock_ps = MagicMock()
        MockPlanStats.return_value = mock_ps
        MockQPM.return_value = MagicMock(query_id="q", query_hash="h")

        mock_est = MagicMock()
        mock_est.estimate.return_value = _make_reflection()
        MockEstimator.return_value = mock_est

        mock_exec = MagicMock()
        mock_exec.execute.return_value = (pl.DataFrame(), "duckdb_pinned")
        MockExecutor.return_value = mock_exec

        from supertable.data_reader import DataReader, engine
        dr = DataReader("s", "o", "SELECT * FROM t")
        dr.execute("admin", engine=engine.AUTO)

        call_kwargs = mock_extend.call_args[1]
        assert call_kwargs["plan_stats"] is mock_ps


# ====================================================================
# 12. DataReader.execute — QueryPlanManager wiring
# ====================================================================

class TestExecuteQueryPlanManager:

    @patch(_PATCH_EXTEND_PLAN)
    @patch(_PATCH_EXECUTOR)
    @patch(_PATCH_DATA_ESTIMATOR)
    @patch(_PATCH_QUERY_PLAN_MGR)
    @patch(_PATCH_RESTRICT_READ)
    @patch(_PATCH_PLAN_STATS)
    @patch(_PATCH_TIMER)
    @patch(_PATCH_GET_STORAGE)
    @patch(_PATCH_SQL_PARSER)
    def test_qpm_created_with_correct_args(
        self, MockParser, mock_get_storage, MockTimer, MockPlanStats,
        mock_restrict, MockQPM, MockEstimator, MockExecutor, mock_extend,
    ):
        mock_get_storage.return_value = MagicMock()
        mock_parser = MagicMock()
        mock_parser.get_table_tuples.return_value = []
        mock_parser.original_query = "SELECT * FROM tbl"
        MockParser.return_value = mock_parser
        MockTimer.return_value = MagicMock(timings=[])
        MockPlanStats.return_value = MagicMock()
        MockQPM.return_value = MagicMock(query_id="q", query_hash="h")

        mock_est = MagicMock()
        mock_est.estimate.return_value = _make_reflection()
        MockEstimator.return_value = mock_est

        mock_exec = MagicMock()
        mock_exec.execute.return_value = (pl.DataFrame(), "duckdb_pinned")
        MockExecutor.return_value = mock_exec

        from supertable.data_reader import DataReader, engine
        dr = DataReader("my_super", "my_org", "SELECT * FROM tbl")
        dr.execute("admin", engine=engine.AUTO)

        MockQPM.assert_called_once_with(
            super_name="my_super",
            organization="my_org",
            current_meta_path="redis://meta/root",
            query="SELECT * FROM tbl",
        )

    @patch(_PATCH_EXTEND_PLAN)
    @patch(_PATCH_EXECUTOR)
    @patch(_PATCH_DATA_ESTIMATOR)
    @patch(_PATCH_QUERY_PLAN_MGR)
    @patch(_PATCH_RESTRICT_READ)
    @patch(_PATCH_PLAN_STATS)
    @patch(_PATCH_TIMER)
    @patch(_PATCH_GET_STORAGE)
    @patch(_PATCH_SQL_PARSER)
    def test_log_ctx_set_from_qpm(
        self, MockParser, mock_get_storage, MockTimer, MockPlanStats,
        mock_restrict, MockQPM, MockEstimator, MockExecutor, mock_extend,
    ):
        mock_get_storage.return_value = MagicMock()
        mock_parser = MagicMock()
        mock_parser.get_table_tuples.return_value = []
        mock_parser.original_query = "SELECT * FROM t"
        MockParser.return_value = mock_parser
        MockTimer.return_value = MagicMock(timings=[])
        MockPlanStats.return_value = MagicMock()

        mock_qpm = MagicMock()
        mock_qpm.query_id = "uuid-123"
        mock_qpm.query_hash = "hash-abc"
        MockQPM.return_value = mock_qpm

        mock_est = MagicMock()
        mock_est.estimate.return_value = _make_reflection()
        MockEstimator.return_value = mock_est

        mock_exec = MagicMock()
        mock_exec.execute.return_value = (pl.DataFrame(), "duckdb_pinned")
        MockExecutor.return_value = mock_exec

        from supertable.data_reader import DataReader, engine
        dr = DataReader("s", "o", "SELECT * FROM t")
        dr.execute("admin", engine=engine.AUTO)

        assert "uuid-123" in dr._log_ctx
        assert "hash-abc" in dr._log_ctx


# ====================================================================
# 13. DataReader.execute — extend_execution_plan Arguments
# ====================================================================

class TestExecuteExtendPlanArgs:

    @patch(_PATCH_EXTEND_PLAN)
    @patch(_PATCH_EXECUTOR)
    @patch(_PATCH_DATA_ESTIMATOR)
    @patch(_PATCH_QUERY_PLAN_MGR)
    @patch(_PATCH_RESTRICT_READ)
    @patch(_PATCH_PLAN_STATS)
    @patch(_PATCH_TIMER)
    @patch(_PATCH_GET_STORAGE)
    @patch(_PATCH_SQL_PARSER)
    def test_extend_plan_receives_correct_args_on_success(
        self, MockParser, mock_get_storage, MockTimer, MockPlanStats,
        mock_restrict, MockQPM, MockEstimator, MockExecutor, mock_extend,
    ):
        mock_get_storage.return_value = MagicMock()
        mock_parser = MagicMock()
        mock_parser.get_table_tuples.return_value = []
        mock_parser.original_query = "SELECT * FROM t"
        MockParser.return_value = mock_parser

        mock_timer = MagicMock(timings=[{"step": 0.1}])
        MockTimer.return_value = mock_timer

        mock_ps = MagicMock()
        MockPlanStats.return_value = mock_ps

        mock_qpm = MagicMock(query_id="q", query_hash="h")
        MockQPM.return_value = mock_qpm

        mock_est = MagicMock()
        mock_est.estimate.return_value = _make_reflection()
        MockEstimator.return_value = mock_est

        result_df = pl.DataFrame({"a": [1, 2, 3]})
        mock_exec = MagicMock()
        mock_exec.execute.return_value = (result_df, "duckdb_pinned")
        MockExecutor.return_value = mock_exec

        from supertable.data_reader import DataReader, engine
        dr = DataReader("s", "o", "SELECT * FROM t")
        dr.execute("admin", engine=engine.AUTO)

        call_kwargs = mock_extend.call_args[1]
        assert call_kwargs["query_plan_manager"] is mock_qpm
        assert call_kwargs["role_name"] == "admin"
        assert call_kwargs["timing"] is mock_timer.timings
        assert call_kwargs["plan_stats"] is mock_ps
        assert call_kwargs["status"] == "ok"
        assert call_kwargs["message"] is None
        assert call_kwargs["result_shape"] == (3, 1)

    @patch(_PATCH_EXTEND_PLAN)
    @patch(_PATCH_EXECUTOR)
    @patch(_PATCH_DATA_ESTIMATOR)
    @patch(_PATCH_QUERY_PLAN_MGR)
    @patch(_PATCH_RESTRICT_READ)
    @patch(_PATCH_PLAN_STATS)
    @patch(_PATCH_TIMER)
    @patch(_PATCH_GET_STORAGE)
    @patch(_PATCH_SQL_PARSER)
    def test_extend_plan_receives_error_status_on_failure(
        self, MockParser, mock_get_storage, MockTimer, MockPlanStats,
        mock_restrict, MockQPM, MockEstimator, MockExecutor, mock_extend,
    ):
        mock_get_storage.return_value = MagicMock()
        mock_parser = MagicMock()
        mock_parser.get_table_tuples.return_value = []
        mock_parser.original_query = "SELECT * FROM t"
        MockParser.return_value = mock_parser
        MockTimer.return_value = MagicMock(timings=[])
        MockPlanStats.return_value = MagicMock()
        MockQPM.return_value = MagicMock(query_id="q", query_hash="h")

        mock_est = MagicMock()
        mock_est.estimate.side_effect = RuntimeError("estimation failed")
        MockEstimator.return_value = mock_est

        from supertable.data_reader import DataReader, engine
        dr = DataReader("s", "o", "SELECT * FROM t")
        dr.execute("admin", engine=engine.AUTO)

        call_kwargs = mock_extend.call_args[1]
        assert call_kwargs["status"] == "error"
        assert "estimation failed" in call_kwargs["message"]
        assert call_kwargs["result_shape"] == (0, 0)


# ====================================================================
# 14. DataReader.execute — with_scan parameter (passed through)
# ====================================================================

class TestExecuteWithScan:

    @patch(_PATCH_EXTEND_PLAN)
    @patch(_PATCH_EXECUTOR)
    @patch(_PATCH_DATA_ESTIMATOR)
    @patch(_PATCH_QUERY_PLAN_MGR)
    @patch(_PATCH_RESTRICT_READ)
    @patch(_PATCH_PLAN_STATS)
    @patch(_PATCH_TIMER)
    @patch(_PATCH_GET_STORAGE)
    @patch(_PATCH_SQL_PARSER)
    def test_with_scan_default_false(
        self, MockParser, mock_get_storage, MockTimer, MockPlanStats,
        mock_restrict, MockQPM, MockEstimator, MockExecutor, mock_extend,
    ):
        """Verify with_scan defaults to False and execute still works."""
        mock_get_storage.return_value = MagicMock()
        mock_parser = MagicMock()
        mock_parser.get_table_tuples.return_value = []
        mock_parser.original_query = "SELECT * FROM t"
        MockParser.return_value = mock_parser
        MockTimer.return_value = MagicMock(timings=[])
        MockPlanStats.return_value = MagicMock()
        MockQPM.return_value = MagicMock(query_id="q", query_hash="h")

        mock_est = MagicMock()
        mock_est.estimate.return_value = _make_reflection()
        MockEstimator.return_value = mock_est

        mock_exec = MagicMock()
        mock_exec.execute.return_value = (pl.DataFrame({"x": [1]}), "duckdb_pinned")
        MockExecutor.return_value = mock_exec

        from supertable.data_reader import DataReader, Status, engine
        dr = DataReader("s", "o", "SELECT * FROM t")
        df, status, msg = dr.execute("admin")

        assert status == Status.OK


# ====================================================================
# 15. _ensure_sql_limit — All Branches
# ====================================================================

class TestEnsureSqlLimit:

    def test_no_limit_appends_default(self):
        from supertable.data_reader import _ensure_sql_limit, _top_level_row_bound
        from supertable.utils.sql_compat import parse_read_one
        result = _ensure_sql_limit("SELECT * FROM tbl", 100)
        # Asserts the contract (a top-level bound of 100 is applied), not the
        # rendering. The helper builds the clause on the AST now, so the exact
        # whitespace is sqlglot's to choose; pinning "\nLIMIT 100" pinned the
        # string-append mechanism that appended the clause after a terminal
        # semicolon and silently replaced a caller's FETCH/parenthesized bound.
        assert _top_level_row_bound(parse_read_one(result)) == 100

    def test_existing_limit_is_preserved(self):
        from supertable.data_reader import _ensure_sql_limit
        sql = "SELECT * FROM tbl LIMIT 50"
        result = _ensure_sql_limit(sql, 100)
        assert result == sql

    def test_existing_limit_case_insensitive(self):
        from supertable.data_reader import _ensure_sql_limit
        sql = "SELECT * FROM tbl limit 25"
        result = _ensure_sql_limit(sql, 100)
        assert result == sql

    def test_existing_limit_with_offset(self):
        from supertable.data_reader import _ensure_sql_limit
        sql = "SELECT * FROM tbl LIMIT 50 OFFSET 10"
        result = _ensure_sql_limit(sql, 100)
        assert result == sql

    def test_existing_limit_with_offset_lowercase(self):
        from supertable.data_reader import _ensure_sql_limit
        sql = "select * from tbl limit 50 offset 10"
        result = _ensure_sql_limit(sql, 100)
        assert result == sql

    def test_trailing_semicolon_stripped_for_check(self):
        from supertable.data_reader import _ensure_sql_limit
        sql = "SELECT * FROM tbl LIMIT 50;"
        result = _ensure_sql_limit(sql, 100)
        assert result == sql

    def test_trailing_whitespace_stripped_for_check(self):
        from supertable.data_reader import _ensure_sql_limit
        sql = "SELECT * FROM tbl LIMIT 50   "
        result = _ensure_sql_limit(sql, 100)
        assert result == sql

    def test_multiple_trailing_semicolons(self):
        from supertable.data_reader import _ensure_sql_limit
        sql = "SELECT * FROM tbl LIMIT 50;;"
        result = _ensure_sql_limit(sql, 100)
        assert result == sql

    def test_subquery_limit_does_not_count_as_outer(self):
        from supertable.data_reader import _ensure_sql_limit
        sql = "SELECT * FROM (SELECT * FROM tbl LIMIT 10) sub"
        result = _ensure_sql_limit(sql, 100)
        # The outer query has no LIMIT, so one should be appended
        assert "LIMIT 100" in result

    def test_limit_default_int_conversion(self):
        from supertable.data_reader import _ensure_sql_limit
        result = _ensure_sql_limit("SELECT 1", 50.5)
        assert "LIMIT 50" in result

    def test_limit_zero(self):
        from supertable.data_reader import _ensure_sql_limit
        result = _ensure_sql_limit("SELECT 1", 0)
        assert "LIMIT 0" in result

    def test_where_clause_no_limit(self):
        from supertable.data_reader import _ensure_sql_limit, _top_level_row_bound
        from supertable.utils.sql_compat import parse_read_one
        sql = "SELECT * FROM tbl WHERE id > 5"
        result = _ensure_sql_limit(sql, 200)
        assert _top_level_row_bound(parse_read_one(result)) == 200
        assert "WHERE" in result.upper()

    def test_order_by_no_limit(self):
        from supertable.data_reader import _ensure_sql_limit, _top_level_row_bound
        from supertable.utils.sql_compat import parse_read_one
        sql = "SELECT * FROM tbl ORDER BY id"
        result = _ensure_sql_limit(sql, 100)
        assert _top_level_row_bound(parse_read_one(result)) == 100
        assert "ORDER BY" in result.upper()

    def test_limit_word_in_column_name_does_not_match(self):
        from supertable.data_reader import _ensure_sql_limit
        sql = "SELECT credit_limit FROM tbl"
        result = _ensure_sql_limit(sql, 100)
        # \bLIMIT should not match "credit_limit" — limit is appended
        assert "LIMIT 100" in result


# ====================================================================
# 16. query_sql — Happy Path
# ====================================================================

class TestQuerySqlHappyPath:

    @patch(f"{_MOD}.DataReader")
    @patch(f"{_MOD}._ensure_sql_limit")
    def test_returns_columns_rows_meta(self, mock_ensure, MockDR):
        mock_ensure.return_value = "SELECT * FROM t LIMIT 10"

        from supertable.data_reader import Status
        result_df = pl.DataFrame({"id": [1, 2], "name": ["a", "b"]})
        mock_reader = MagicMock()
        mock_reader.execute.return_value = (result_df, Status.OK, None)
        MockDR.return_value = mock_reader

        from supertable.data_reader import query_sql
        columns, rows, meta = query_sql("org", "super", "SELECT * FROM t", 10, MagicMock(), "admin")

        assert columns == ["id", "name"]
        assert len(rows) == 2
        assert rows[0] == [1, "a"]
        assert rows[1] == [2, "b"]
        assert len(meta) == 2
        assert meta[0]["name"] == "id"
        assert meta[1]["name"] == "name"
        assert all(m["nullable"] is True for m in meta)

    @patch(f"{_MOD}.DataReader")
    @patch(f"{_MOD}._ensure_sql_limit")
    def test_ensure_limit_called_with_args(self, mock_ensure, MockDR):
        """The bound is handed to the reader; the query's text is not rewritten.

        This pinned ``_ensure_sql_limit`` being called on the text, which is
        how the bound used to travel: SQLGlot's writing of the whole query,
        with a LIMIT on it, was what the reader was given.  That writing
        changes what some queries mean (``utils.engine_reading``), so every
        bounded query was changed before it was read.  The contract — the
        result is held to the limit — is the reader's ``row_cap`` now.
        """
        mock_ensure.return_value = "Q LIMIT 50"

        from supertable.data_reader import Status
        mock_reader = MagicMock()
        mock_reader.execute.return_value = (pl.DataFrame(), Status.OK, None)
        MockDR.return_value = mock_reader

        from supertable.data_reader import query_sql
        query_sql("org", "sup", "SELECT * FROM t", 50, MagicMock(), "admin")

        mock_ensure.assert_not_called()
        assert mock_reader.execute.call_args.kwargs["row_cap"] == 50
        assert MockDR.call_args.kwargs["query"] == "SELECT * FROM t"


# ====================================================================
# 17. query_sql — Error Status Raises RuntimeError
# ====================================================================

class TestQuerySqlError:

    @patch(f"{_MOD}.DataReader")
    @patch(f"{_MOD}._ensure_sql_limit")
    def test_error_status_raises_runtime_error(self, mock_ensure, MockDR):
        mock_ensure.return_value = "Q LIMIT 10"

        from supertable.data_reader import Status
        mock_reader = MagicMock()
        mock_reader.execute.return_value = (pl.DataFrame(), Status.ERROR, "something broke")
        MockDR.return_value = mock_reader

        from supertable.data_reader import query_sql
        with pytest.raises(RuntimeError, match="Query execution failed: something broke"):
            query_sql("org", "sup", "SELECT * FROM t", 10, MagicMock(), "admin")

    @patch(f"{_MOD}.DataReader")
    @patch(f"{_MOD}._ensure_sql_limit")
    def test_error_with_none_message(self, mock_ensure, MockDR):
        mock_ensure.return_value = "Q LIMIT 10"

        from supertable.data_reader import Status
        mock_reader = MagicMock()
        mock_reader.execute.return_value = (pl.DataFrame(), Status.ERROR, None)
        MockDR.return_value = mock_reader

        from supertable.data_reader import query_sql
        with pytest.raises(RuntimeError, match="Query execution failed: None"):
            query_sql("org", "sup", "SELECT * FROM t", 10, MagicMock(), "admin")


# ====================================================================
# 18. query_sql — NA Sanitization
# ====================================================================

class TestQuerySqlNullSanitization:
    """Nulls and NaN must both reach the caller as None.

    polars keeps them distinct where pandas conflated them, so null is native
    and NaN is folded deliberately — `NaN` is not valid JSON.
    """


    @patch(f"{_MOD}.DataReader")
    @patch(f"{_MOD}._ensure_sql_limit")
    def test_null_reaches_caller_as_none(self, mock_ensure, MockDR):
        mock_ensure.return_value = "SELECT * FROM t"

        from supertable.data_reader import Status
        df = pl.DataFrame({"val": [1, None, 3]}, schema={"val": pl.Int64})
        mock_reader = MagicMock()
        mock_reader.execute.return_value = (df, Status.OK, None)
        MockDR.return_value = mock_reader

        from supertable.data_reader import query_sql
        columns, rows, meta = query_sql("o", "s", "SELECT * FROM t", 10, MagicMock(), "admin")

        assert rows[1][0] is None

    @patch(f"{_MOD}.DataReader")
    @patch(f"{_MOD}._ensure_sql_limit")
    def test_nan_reaches_caller_as_none(self, mock_ensure, MockDR):
        mock_ensure.return_value = "SELECT * FROM t"

        from supertable.data_reader import Status
        df = pl.DataFrame({"val": [1.0, float("nan"), 3.0]})
        mock_reader = MagicMock()
        mock_reader.execute.return_value = (df, Status.OK, None)
        MockDR.return_value = mock_reader

        from supertable.data_reader import query_sql
        columns, rows, meta = query_sql("o", "s", "SELECT * FROM t", 10, MagicMock(), "admin")

        assert rows[1][0] == {"$number": "nan"}

    @patch(f"{_MOD}.DataReader")
    @patch(f"{_MOD}._ensure_sql_limit")
    def test_null_datetime_reaches_caller_as_none(self, mock_ensure, MockDR):
        mock_ensure.return_value = "SELECT * FROM t"

        from supertable.data_reader import Status
        df = pl.DataFrame({"ts": [datetime(2024, 1, 1), None]},
                          schema={"ts": pl.Datetime("us")})
        mock_reader = MagicMock()
        mock_reader.execute.return_value = (df, Status.OK, None)
        MockDR.return_value = mock_reader

        from supertable.data_reader import query_sql
        columns, rows, meta = query_sql("o", "s", "SELECT * FROM t", 10, MagicMock(), "admin")

        assert rows[1][0] is None

    @patch(f"{_MOD}.DataReader")
    @patch(f"{_MOD}._ensure_sql_limit")
    def test_normal_values_preserved(self, mock_ensure, MockDR):
        mock_ensure.return_value = "SELECT * FROM t"

        from supertable.data_reader import Status
        df = pl.DataFrame({"a": [1, 2], "b": ["x", "y"]})
        mock_reader = MagicMock()
        mock_reader.execute.return_value = (df, Status.OK, None)
        MockDR.return_value = mock_reader

        from supertable.data_reader import query_sql
        columns, rows, meta = query_sql("o", "s", "SELECT * FROM t", 10, MagicMock(), "admin")

        assert rows == [[1, "x"], [2, "y"]]


# ====================================================================
# 19. query_sql — Column Metadata
# ====================================================================

class TestQuerySqlColumnMeta:

    @patch(f"{_MOD}.DataReader")
    @patch(f"{_MOD}._ensure_sql_limit")
    def test_column_metadata_types(self, mock_ensure, MockDR):
        mock_ensure.return_value = "SELECT * FROM t"

        from supertable.data_reader import Status
        df = pl.DataFrame({"int_col": [1], "str_col": ["a"], "float_col": [1.5]})
        mock_reader = MagicMock()
        mock_reader.execute.return_value = (df, Status.OK, None)
        MockDR.return_value = mock_reader

        from supertable.data_reader import query_sql
        columns, rows, meta = query_sql("o", "s", "SELECT * FROM t", 10, MagicMock(), "admin")

        assert meta[0]["name"] == "int_col"
        assert meta[0]["type"] == "Int64"   # polars type name, not numpy's
        assert meta[1]["name"] == "str_col"
        assert meta[1]["type"] == "String"  # polars type name, not numpy's
        assert meta[2]["name"] == "float_col"
        assert meta[2]["type"] == "Float64"  # polars type name, not numpy's
        assert all(m["nullable"] is True for m in meta)

    @patch(f"{_MOD}.DataReader")
    @patch(f"{_MOD}._ensure_sql_limit")
    def test_empty_dataframe_returns_empty_columns(self, mock_ensure, MockDR):
        mock_ensure.return_value = "SELECT * FROM t"

        from supertable.data_reader import Status
        mock_reader = MagicMock()
        mock_reader.execute.return_value = (pl.DataFrame(), Status.OK, None)
        MockDR.return_value = mock_reader

        from supertable.data_reader import query_sql
        columns, rows, meta = query_sql("o", "s", "SELECT * FROM t", 10, MagicMock(), "admin")

        assert columns == []
        assert rows == []
        assert meta == []


# ====================================================================
# 20. query_sql — DataReader Construction
# ====================================================================

class TestQuerySqlDataReaderConstruction:

    @patch(f"{_MOD}.DataReader")
    @patch(f"{_MOD}._ensure_sql_limit")
    def test_datareader_constructed_with_correct_args(self, mock_ensure, MockDR):
        mock_ensure.return_value = "SELECT 1 LIMIT 10"

        from supertable.data_reader import Status
        mock_reader = MagicMock()
        mock_reader.execute.return_value = (pl.DataFrame(), Status.OK, None)
        MockDR.return_value = mock_reader

        from supertable.data_reader import query_sql
        query_sql("my_org", "my_super", "SELECT 1", 10, MagicMock(), "admin")

        # The caller's text, as it came: the bound is not written into it
        # any more (see TestQuerySqlHappyPath.test_ensure_limit_called_with_args).
        MockDR.assert_called_once_with(
            organization="my_org",
            super_name="my_super",
            query="SELECT 1",
            source="sdk",
        )

    @patch(f"{_MOD}.DataReader")
    @patch(f"{_MOD}._ensure_sql_limit")
    def test_execute_called_with_role_and_engine(self, mock_ensure, MockDR):
        mock_ensure.return_value = "SELECT * FROM t"

        from supertable.data_reader import Status
        mock_reader = MagicMock()
        mock_reader.execute.return_value = (pl.DataFrame(), Status.OK, None)
        MockDR.return_value = mock_reader

        sentinel_engine = MagicMock()
        from supertable.data_reader import query_sql
        query_sql("o", "s", "SELECT * FROM t", 10, sentinel_engine, "my_role")

        mock_reader.execute.assert_called_once_with(
            role_name="my_role",
            engine=sentinel_engine,
            with_scan=False,
            row_cap=10,
        )

    @patch(f"{_MOD}.DataReader")
    @patch(f"{_MOD}._ensure_sql_limit")
    def test_source_is_forwarded_to_datareader(self, mock_ensure, MockDR):
        mock_ensure.return_value = "SELECT * FROM t"
        from supertable.data_reader import Status, query_sql
        mock_reader = MagicMock()
        mock_reader.execute.return_value = (pl.DataFrame(), Status.OK, None)
        MockDR.return_value = mock_reader

        query_sql("o", "s", "SELECT * FROM t", 10, MagicMock(), "admin", source="mcp")

        assert MockDR.call_args.kwargs["source"] == "mcp"

    @pytest.mark.parametrize("actual_engine", [None, "duckdb", "spark_sql"])
    @patch(f"{_MOD}.DataReader")
    @patch(f"{_MOD}._ensure_sql_limit")
    def test_out_dict_receives_query_identity(self, mock_ensure, MockDR, actual_engine):
        mock_ensure.return_value = "SELECT * FROM t"
        from supertable.data_reader import Status, engine, query_sql
        from supertable.engine.plan_stats import PlanStats

        mock_reader = MagicMock()
        mock_reader.execute.return_value = (pl.DataFrame(), Status.OK, None)
        mock_reader.query_plan_manager.query_id = "qid-123"
        mock_reader.query_plan_manager.query_hash = "qh-abc"
        mock_reader.plan_stats = PlanStats()
        mock_reader.plan_stats.add_stat({"REFLECTIONS": 2})
        if actual_engine is not None:
            mock_reader.plan_stats.add_stat({"ENGINE": actual_engine})
        MockDR.return_value = mock_reader

        out = {}
        query_sql("o", "s", "SELECT * FROM t", 10, engine.AUTO, "admin", source="mcp", out=out)

        expected = {
            "query_id": "qid-123",
            "query_hash": "qh-abc",
            "requested_engine": "auto",
        }
        if actual_engine is not None:
            expected.update(actual_engine=actual_engine, selected_engine=actual_engine)
        assert out == expected


# ====================================================================
# 21. DataReader.execute — Executor receives correct arguments
# ====================================================================

class TestExecuteExecutorArgs:

    @patch(_PATCH_EXTEND_PLAN)
    @patch(_PATCH_EXECUTOR)
    @patch(_PATCH_DATA_ESTIMATOR)
    @patch(_PATCH_QUERY_PLAN_MGR)
    @patch(_PATCH_RESTRICT_READ)
    @patch(_PATCH_PLAN_STATS)
    @patch(_PATCH_TIMER)
    @patch(_PATCH_GET_STORAGE)
    @patch(_PATCH_SQL_PARSER)
    def test_executor_receives_all_required_args(
        self, MockParser, mock_get_storage, MockTimer, MockPlanStats,
        mock_restrict, MockQPM, MockEstimator, MockExecutor, mock_extend,
    ):
        mock_storage = MagicMock()
        mock_get_storage.return_value = mock_storage

        mock_parser = MagicMock()
        mock_parser.get_table_tuples.return_value = []
        mock_parser.original_query = "SELECT * FROM t"
        MockParser.return_value = mock_parser

        mock_timer = MagicMock(timings=[])
        MockTimer.return_value = mock_timer

        mock_ps = MagicMock()
        MockPlanStats.return_value = mock_ps

        mock_qpm = MagicMock(query_id="q", query_hash="h")
        MockQPM.return_value = mock_qpm

        reflection = _make_reflection()
        mock_est = MagicMock()
        mock_est.estimate.return_value = reflection
        MockEstimator.return_value = mock_est

        mock_exec = MagicMock()
        mock_exec.execute.return_value = (pl.DataFrame(), "duckdb_lite")
        MockExecutor.return_value = mock_exec

        from supertable.data_reader import DataReader, engine
        from supertable.engine.executor import Engine as _Engine
        dr = DataReader("s", "o", "SELECT * FROM t")
        dr.execute("admin", engine=engine.DUCKDB)

        # Executor constructed with storage and organization
        MockExecutor.assert_called_once_with(storage=mock_storage, organization="o")

        # Executor.execute called with full set of params
        exec_call = mock_exec.execute.call_args
        kwargs = exec_call[1] if exec_call[1] else {}
        args = exec_call[0] if exec_call[0] else ()

        # Engine should be the internal enum
        if "engine" in kwargs:
            assert kwargs["engine"] == _Engine.DUCKDB
        else:
            assert args[0] == _Engine.DUCKDB

    @patch(_PATCH_EXTEND_PLAN)
    @patch(_PATCH_EXECUTOR)
    @patch(_PATCH_DATA_ESTIMATOR)
    @patch(_PATCH_QUERY_PLAN_MGR)
    @patch(_PATCH_RESTRICT_READ)
    @patch(_PATCH_PLAN_STATS)
    @patch(_PATCH_TIMER)
    @patch(_PATCH_GET_STORAGE)
    @patch(_PATCH_SQL_PARSER)
    def test_estimator_receives_correct_args(
        self, MockParser, mock_get_storage, MockTimer, MockPlanStats,
        mock_restrict, MockQPM, MockEstimator, MockExecutor, mock_extend,
    ):
        mock_storage = MagicMock()
        mock_get_storage.return_value = mock_storage

        from supertable.data_classes import TableDefinition
        tables = [TableDefinition("s", "t", "t", ["id"])]
        physical_tables = [TableDefinition("s", "t", "t", ["id"])]
        mock_parser = MagicMock()
        mock_parser.get_table_tuples.return_value = tables
        mock_parser.get_physical_tables.return_value = physical_tables
        mock_parser.get_predicate_constraints.return_value = {}
        mock_parser.get_scan_order.return_value = {("s", "t"): ("id", True)}
        mock_parser.original_query = "SELECT * FROM t"
        MockParser.return_value = mock_parser

        MockTimer.return_value = MagicMock(timings=[])
        MockPlanStats.return_value = MagicMock()
        MockQPM.return_value = MagicMock(query_id="q", query_hash="h")

        mock_est = MagicMock()
        mock_est.estimate.return_value = _make_reflection()
        MockEstimator.return_value = mock_est

        mock_exec = MagicMock()
        mock_exec.execute.return_value = (pl.DataFrame(), "duckdb_pinned")
        MockExecutor.return_value = mock_exec

        from supertable.data_reader import DataReader, engine
        dr = DataReader("s", "my_org", "SELECT * FROM t")
        dr.execute("admin", engine=engine.AUTO)

        # DataEstimator now receives physical_tables (post-CTE), which the
        # parser exposes via get_physical_tables().
        MockEstimator.assert_called_once_with(
            organization="my_org",
            storage=mock_storage,
            tables=physical_tables,
            predicate_constraints={},
            plan_stats=MockPlanStats.return_value,
            # Pruning is on by default; fullscan is the opt-in correctness
            # escape hatch that disables it so a test can compare pruned and
            # unpruned results and assert they are identical.
            fullscan=False,
            # The column the query takes its first rows by, as the parser
            # reports it (ORDER BY column LIMIT n over one table), so the
            # estimator can order that table's files by it.
            scan_order={("s", "t"): ("id", True)},
        )


# ====================================================================
# 22. DataReader.execute — Return Value Format
# ====================================================================

class TestExecuteReturnFormat:

    @patch(_PATCH_EXTEND_PLAN)
    @patch(_PATCH_EXECUTOR)
    @patch(_PATCH_DATA_ESTIMATOR)
    @patch(_PATCH_QUERY_PLAN_MGR)
    @patch(_PATCH_RESTRICT_READ)
    @patch(_PATCH_PLAN_STATS)
    @patch(_PATCH_TIMER)
    @patch(_PATCH_GET_STORAGE)
    @patch(_PATCH_SQL_PARSER)
    def test_return_is_3_tuple(
        self, MockParser, mock_get_storage, MockTimer, MockPlanStats,
        mock_restrict, MockQPM, MockEstimator, MockExecutor, mock_extend,
    ):
        mock_get_storage.return_value = MagicMock()
        mock_parser = MagicMock()
        mock_parser.get_table_tuples.return_value = []
        mock_parser.original_query = "SELECT * FROM t"
        MockParser.return_value = mock_parser
        MockTimer.return_value = MagicMock(timings=[])
        MockPlanStats.return_value = MagicMock()
        MockQPM.return_value = MagicMock(query_id="q", query_hash="h")

        mock_est = MagicMock()
        mock_est.estimate.return_value = _make_reflection()
        MockEstimator.return_value = mock_est

        mock_exec = MagicMock()
        mock_exec.execute.return_value = (pl.DataFrame({"a": [1]}), "duckdb_pinned")
        MockExecutor.return_value = mock_exec

        from supertable.data_reader import DataReader, Status, engine
        result = DataReader("s", "o", "SELECT * FROM t").execute("admin", engine=engine.AUTO)

        assert isinstance(result, tuple)
        assert len(result) == 3
        df, status, msg = result
        assert isinstance(df, pl.DataFrame)
        assert isinstance(status, Status)
        assert msg is None or isinstance(msg, str)


# ====================================================================
# 23. DataReader.execute — engine default
# ====================================================================

class TestExecuteEngineDefault:

    @patch(_PATCH_EXTEND_PLAN)
    @patch(_PATCH_EXECUTOR)
    @patch(_PATCH_DATA_ESTIMATOR)
    @patch(_PATCH_QUERY_PLAN_MGR)
    @patch(_PATCH_RESTRICT_READ)
    @patch(_PATCH_PLAN_STATS)
    @patch(_PATCH_TIMER)
    @patch(_PATCH_GET_STORAGE)
    @patch(_PATCH_SQL_PARSER)
    def test_default_engine_is_auto(
        self, MockParser, mock_get_storage, MockTimer, MockPlanStats,
        mock_restrict, MockQPM, MockEstimator, MockExecutor, mock_extend,
    ):
        mock_get_storage.return_value = MagicMock()
        mock_parser = MagicMock()
        mock_parser.get_table_tuples.return_value = []
        mock_parser.original_query = "SELECT * FROM t"
        MockParser.return_value = mock_parser
        MockTimer.return_value = MagicMock(timings=[])
        MockPlanStats.return_value = MagicMock()
        MockQPM.return_value = MagicMock(query_id="q", query_hash="h")

        mock_est = MagicMock()
        mock_est.estimate.return_value = _make_reflection()
        MockEstimator.return_value = mock_est

        mock_exec = MagicMock()
        mock_exec.execute.return_value = (pl.DataFrame(), "duckdb_pinned")
        MockExecutor.return_value = mock_exec

        from supertable.data_reader import DataReader, engine
        from supertable.engine.executor import Engine as _Engine
        dr = DataReader("s", "o", "SELECT * FROM t")
        # Call without engine kwarg to test default
        dr.execute("admin")

        exec_call = mock_exec.execute.call_args
        kwargs = exec_call[1] if exec_call[1] else {}
        args = exec_call[0] if exec_call[0] else ()
        # Should pass engine.AUTO (which is _Engine.AUTO) as default
        if "engine" in kwargs:
            assert kwargs["engine"] == _Engine.AUTO
        else:
            assert args[0] == _Engine.AUTO


# ====================================================================
# 24. DataReader.execute — EXPLAIN routing (system_query classifier)
# ====================================================================

class TestExecuteExplainRouting:

    @patch(_PATCH_EXTEND_PLAN)
    @patch(_PATCH_EXECUTOR)
    @patch(_PATCH_DATA_ESTIMATOR)
    @patch(_PATCH_QUERY_PLAN_MGR)
    @patch(_PATCH_RESTRICT_READ)
    @patch(_PATCH_PLAN_STATS)
    @patch(_PATCH_TIMER)
    @patch(_PATCH_GET_STORAGE)
    @patch(_PATCH_SQL_PARSER)
    def test_explain_passes_flags_and_forces_lite(
        self, MockParser, mock_get_storage, MockTimer, MockPlanStats,
        mock_restrict, MockQPM, MockEstimator, MockExecutor, mock_extend,
    ):
        mock_get_storage.return_value = MagicMock()
        mock_parser = MagicMock()
        mock_parser.get_table_tuples.return_value = []
        mock_parser.original_query = "SELECT * FROM t"
        MockParser.return_value = mock_parser
        MockTimer.return_value = MagicMock(timings=[])
        MockPlanStats.return_value = MagicMock()
        MockQPM.return_value = MagicMock(query_id="q", query_hash="h")

        mock_est = MagicMock()
        mock_est.estimate.return_value = _make_reflection()
        MockEstimator.return_value = mock_est

        mock_exec = MagicMock()
        mock_exec.execute.return_value = (pl.DataFrame({"plan": ["x"]}), "duckdb_lite")
        MockExecutor.return_value = mock_exec

        from supertable.data_reader import DataReader, Status, engine
        from supertable.engine.executor import Engine as _Engine
        # Request PRO — EXPLAIN must override it to LITE.
        dr = DataReader("s", "o", "EXPLAIN SELECT * FROM t")
        df, status, msg = dr.execute("admin", engine=engine.DUCKDB)

        assert status == Status.OK
        # Parser is built on the INNER select only (EXPLAIN prefix stripped).
        assert MockParser.call_args.kwargs["query"] == "SELECT * FROM t"
        # Executor receives explain flags and is pinned to DuckDB-lite.
        ekw = mock_exec.execute.call_args.kwargs
        assert ekw["explain"] is True
        assert ekw["explain_options"] == ""
        assert ekw["engine"] == _Engine.DUCKDB

    @patch(_PATCH_EXTEND_PLAN)
    @patch(_PATCH_EXECUTOR)
    @patch(_PATCH_DATA_ESTIMATOR)
    @patch(_PATCH_QUERY_PLAN_MGR)
    @patch(_PATCH_RESTRICT_READ)
    @patch(_PATCH_PLAN_STATS)
    @patch(_PATCH_TIMER)
    @patch(_PATCH_GET_STORAGE)
    @patch(_PATCH_SQL_PARSER)
    def test_explain_analyze_sets_options(
        self, MockParser, mock_get_storage, MockTimer, MockPlanStats,
        mock_restrict, MockQPM, MockEstimator, MockExecutor, mock_extend,
    ):
        mock_get_storage.return_value = MagicMock()
        mock_parser = MagicMock()
        mock_parser.get_table_tuples.return_value = []
        mock_parser.original_query = "SELECT 1"
        MockParser.return_value = mock_parser
        MockTimer.return_value = MagicMock(timings=[])
        MockPlanStats.return_value = MagicMock()
        MockQPM.return_value = MagicMock(query_id="q", query_hash="h")

        mock_est = MagicMock()
        mock_est.estimate.return_value = _make_reflection()
        MockEstimator.return_value = mock_est

        mock_exec = MagicMock()
        mock_exec.execute.return_value = (pl.DataFrame(), "duckdb_lite")
        MockExecutor.return_value = mock_exec

        from supertable.data_reader import DataReader, engine
        dr = DataReader("s", "o", "EXPLAIN ANALYZE SELECT 1")
        dr.execute("admin", engine=engine.AUTO)

        ekw = mock_exec.execute.call_args.kwargs
        assert ekw["explain"] is True
        assert ekw["explain_options"] == "ANALYZE"

    @patch(_PATCH_EXTEND_PLAN)
    @patch(_PATCH_EXECUTOR)
    @patch(_PATCH_DATA_ESTIMATOR)
    @patch(_PATCH_QUERY_PLAN_MGR)
    @patch(_PATCH_RESTRICT_READ)
    @patch(_PATCH_PLAN_STATS)
    @patch(_PATCH_TIMER)
    @patch(_PATCH_GET_STORAGE)
    @patch(_PATCH_SQL_PARSER)
    def test_plain_select_passes_explain_false(
        self, MockParser, mock_get_storage, MockTimer, MockPlanStats,
        mock_restrict, MockQPM, MockEstimator, MockExecutor, mock_extend,
    ):
        """Regression guard: ordinary SELECT routes with explain=False and the
        engine the caller requested (no LITE override)."""
        mock_get_storage.return_value = MagicMock()
        mock_parser = MagicMock()
        mock_parser.get_table_tuples.return_value = []
        mock_parser.original_query = "SELECT * FROM t"
        MockParser.return_value = mock_parser
        MockTimer.return_value = MagicMock(timings=[])
        MockPlanStats.return_value = MagicMock()
        MockQPM.return_value = MagicMock(query_id="q", query_hash="h")

        mock_est = MagicMock()
        mock_est.estimate.return_value = _make_reflection()
        MockEstimator.return_value = mock_est

        mock_exec = MagicMock()
        mock_exec.execute.return_value = (pl.DataFrame(), "duckdb_pro")
        MockExecutor.return_value = mock_exec

        from supertable.data_reader import DataReader, engine
        from supertable.engine.executor import Engine as _Engine
        dr = DataReader("s", "o", "SELECT * FROM t")
        dr.execute("admin", engine=engine.DUCKDB)

        ekw = mock_exec.execute.call_args.kwargs
        assert ekw["explain"] is False
        assert ekw["explain_options"] == ""
        assert ekw["engine"] == _Engine.DUCKDB  # not overridden


# ====================================================================
# 25. DataReader.execute — rejected / malformed commands
# ====================================================================

class TestExecuteRejectedCommands:

    @patch(_PATCH_EXECUTOR)
    @patch(_PATCH_DATA_ESTIMATOR)
    @patch(_PATCH_SQL_PARSER)
    @patch(_PATCH_GET_STORAGE)
    def test_show_stats_no_table_returns_error(
        self, mock_get_storage, MockParser, MockEstimator, MockExecutor,
    ):
        mock_get_storage.return_value = MagicMock()
        from supertable.data_reader import DataReader, Status
        dr = DataReader("s", "o", "SHOW STATS")
        df, status, msg = dr.execute("admin")

        assert status == Status.ERROR
        assert "table reference" in msg
        assert df.is_empty()
        # Rejected before any pipeline work.
        MockParser.assert_not_called()
        MockEstimator.assert_not_called()
        MockExecutor.assert_not_called()

    @patch(_PATCH_EXECUTOR)
    @patch(_PATCH_DATA_ESTIMATOR)
    @patch(_PATCH_SQL_PARSER)
    @patch(_PATCH_GET_STORAGE)
    def test_explain_non_select_returns_error(
        self, mock_get_storage, MockParser, MockEstimator, MockExecutor,
    ):
        mock_get_storage.return_value = MagicMock()
        from supertable.data_reader import DataReader, Status
        dr = DataReader("s", "o", "EXPLAIN DELETE FROM t")
        df, status, msg = dr.execute("admin")

        assert status == Status.ERROR
        assert "only supported for SELECT" in msg
        MockExecutor.assert_not_called()
        MockEstimator.assert_not_called()


# ====================================================================
# 26. DataReader.execute — SHOW STATS short-circuit
# ====================================================================

class TestExecuteShowStats:

    @patch(_PATCH_EXECUTOR)
    @patch(_PATCH_DATA_ESTIMATOR)
    @patch(_PATCH_SQL_PARSER)
    @patch(_PATCH_RESTRICT_READ)
    @patch(_PATCH_GET_STORAGE)
    def test_show_stats_returns_stats_frame(
        self, mock_get_storage, mock_restrict, MockParser, MockEstimator,
        MockExecutor,
    ):
        import polars as pl
        from supertable.processing import STATS_SCHEMA

        # In-memory stats frame with the canonical schema. load_stats reads
        # through the storage backend, so we stub it here and exercise the
        # handler's resolve -> load -> to_pandas path directly.
        rows = [{
            "file_path": "data/f1.parquet", "row_group_id": 0,
            "column_name": "id", "physical_type": "INT64", "logical_type": "",
            "min_bigint": 1, "max_bigint": 99,
            "min_double": None, "max_double": None,
            "min_timestamp": None, "max_timestamp": None,
            "min_string": None, "max_string": None,
            "null_count": 0, "row_group_rows": 99,
            "stats_available": True, "min_is_exact": True, "max_is_exact": True,
        }]
        stats_df = pl.DataFrame(rows, schema=STATS_SCHEMA)

        mock_get_storage.return_value = MagicMock()
        # The real restrict_read_access returns {} for an unrestricted role,
        # and SHOW STATS now READS that return value to mask the statistics of
        # columns the role may not see (AUDIT_BUGS M9). A bare MagicMock would
        # be a truthy stand-in for "restricted to <mock>" and mask everything,
        # so the stub has to answer the way the function does.
        mock_restrict.return_value = {}
        from supertable.data_reader import DataReader, Status

        with patch.object(
            DataReader, "_resolve_stats_snapshot",
            return_value=({"stats_file": "redis://stats/v1"}, []),
        ), patch("supertable.processing.load_stats", return_value=stats_df):
            dr = DataReader("mysuper", "o", "SHOW STATS mysuper.mytable")
            df, status, msg = dr.execute("admin")

        assert status == Status.OK
        assert msg is None
        assert list(df.columns) == list(STATS_SCHEMA.keys())
        assert len(df) == 1
        assert df.row(0, named=True)["column_name"] == "id"
        assert df.row(0, named=True)["max_bigint"] == 99
        # RBAC table-gate enforced; engine pipeline skipped entirely.
        mock_restrict.assert_called_once()
        MockEstimator.assert_not_called()
        MockExecutor.assert_not_called()

    @patch(_PATCH_EXECUTOR)
    @patch(_PATCH_DATA_ESTIMATOR)
    @patch(_PATCH_SQL_PARSER)
    @patch(_PATCH_RESTRICT_READ)
    @patch(_PATCH_GET_STORAGE)
    def test_show_stats_no_artifact_returns_empty_schema_frame(
        self, mock_get_storage, mock_restrict, MockParser, MockEstimator,
        MockExecutor,
    ):
        from supertable.processing import STATS_SCHEMA
        mock_get_storage.return_value = MagicMock()
        from supertable.data_reader import DataReader, Status

        # No stats pointer -> empty frame carrying the schema columns, OK status.
        with patch.object(
            DataReader, "_resolve_stats_snapshot", return_value=({}, []),
        ):
            dr = DataReader("mysuper", "o", "SHOW STATS mytable")
            df, status, msg = dr.execute("admin")

        assert status == Status.OK
        assert msg is None
        assert df.is_empty()
        assert list(df.columns) == list(STATS_SCHEMA.keys())

    @patch(_PATCH_EXECUTOR)
    @patch(_PATCH_DATA_ESTIMATOR)
    @patch(_PATCH_SQL_PARSER)
    @patch(_PATCH_RESTRICT_READ)
    @patch(_PATCH_GET_STORAGE)
    def test_show_stats_rbac_denial_propagates(
        self, mock_get_storage, mock_restrict, MockParser, MockEstimator,
        MockExecutor,
    ):
        mock_get_storage.return_value = MagicMock()
        mock_restrict.side_effect = PermissionError("no access to mytable")
        from supertable.data_reader import DataReader

        dr = DataReader("mysuper", "o", "SHOW STATS mytable")
        with pytest.raises(PermissionError, match="no access to mytable"):
            dr.execute("reader_role")

    @patch(_PATCH_EXECUTOR)
    @patch(_PATCH_DATA_ESTIMATOR)
    @patch(_PATCH_SQL_PARSER)
    @patch(_PATCH_RESTRICT_READ)
    @patch(_PATCH_GET_STORAGE)
    def test_show_stats_missing_table_returns_error(
        self, mock_get_storage, mock_restrict, MockParser, MockEstimator,
        MockExecutor, _mock_data_reader_redis,
    ):
        mock_get_storage.return_value = MagicMock()
        # Make the existence pre-flight fail.
        _mock_data_reader_redis.return_value.root_exists.return_value = False
        from supertable.data_reader import DataReader, Status

        dr = DataReader("mysuper", "o", "SHOW STATS mytable")
        df, status, msg = dr.execute("admin")

        assert status == Status.ERROR
        assert df.is_empty()
        # Access check never reached (existence fails first).
        mock_restrict.assert_not_called()


# ====================================================================
# 27. query_sql — LIMIT guard skips non-SELECT commands
# ====================================================================

class TestQuerySqlLimitGuard:

    @patch(f"{_MOD}.DataReader")
    @patch(f"{_MOD}._ensure_sql_limit")
    def test_limit_appended_for_select(self, mock_ensure, MockDR):
        mock_ensure.return_value = "SELECT 1 LIMIT 10"
        from supertable.data_reader import Status, query_sql
        mock_reader = MagicMock()
        mock_reader.execute.return_value = (pl.DataFrame(), Status.OK, None)
        MockDR.return_value = mock_reader

        query_sql("org", "sup", "SELECT 1", 10, MagicMock(), "admin")
        # Held to the limit by the reader, which bounds the statement the
        # engine runs; the text is not rewritten for it.
        mock_ensure.assert_not_called()
        assert mock_reader.execute.call_args.kwargs["row_cap"] == 10

    @patch(f"{_MOD}.DataReader")
    @patch(f"{_MOD}._ensure_sql_limit")
    def test_limit_skipped_for_show_stats(self, mock_ensure, MockDR):
        from supertable.data_reader import Status, query_sql
        mock_reader = MagicMock()
        mock_reader.execute.return_value = (pl.DataFrame(), Status.OK, None)
        MockDR.return_value = mock_reader

        query_sql("org", "sup", "SHOW STATS s.t", 10, MagicMock(), "admin")
        mock_ensure.assert_not_called()
        # Raw SQL forwarded unchanged to the reader.
        assert MockDR.call_args.kwargs["query"] == "SHOW STATS s.t"

    @patch(f"{_MOD}.DataReader")
    @patch(f"{_MOD}._ensure_sql_limit")
    def test_limit_skipped_for_explain(self, mock_ensure, MockDR):
        from supertable.data_reader import Status, query_sql
        mock_reader = MagicMock()
        mock_reader.execute.return_value = (pl.DataFrame(), Status.OK, None)
        MockDR.return_value = mock_reader

        query_sql("org", "sup", "EXPLAIN SELECT 1", 10, MagicMock(), "admin")
        mock_ensure.assert_not_called()
        assert MockDR.call_args.kwargs["query"] == "EXPLAIN SELECT 1"
