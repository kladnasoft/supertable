"""Top-level pytest harness for SuperTable characterization tests.

pytest imports this module before collecting any test module, so the hermetic
environment is pinned *before* the first ``supertable`` import anywhere in the
test process.  See ``tests/characterization/harness.py`` for why this matters.
"""

from __future__ import annotations

import sys
from pathlib import Path

# Repo root on sys.path first so both ``import tests.*`` and ``import supertable``
# resolve to this working tree (not an installed wheel).
_REPO = Path(__file__).resolve().parents[1]
if str(_REPO) not in sys.path:
    sys.path.insert(0, str(_REPO))

# CRITICAL: pin the hermetic env before anything imports supertable.
from tests.characterization.harness import (  # noqa: E402
    bootstrap_hermetic_env,
    install_fake_redis,
    reset_engine_singletons,
)

bootstrap_hermetic_env()

import pytest  # noqa: E402


def pytest_addoption(parser):
    parser.addoption(
        "--create-golden",
        action="store_true",
        default=False,
        help="DANGER: regenerate and RESEAL all golden outputs from the current "
        "implementation.  Normal runs must never pass this flag.",
    )
    parser.addoption(
        "--run-spark",
        action="store_true",
        default=False,
        help="Run cross-engine Spark characterization tests (requires a local "
        "Spark Thrift server; skipped by default).",
    )
    parser.addoption(
        "--run-perf",
        action="store_true",
        default=False,
        help="Run non-blocking performance benchmarks (skipped by default).",
    )


@pytest.fixture
def every_frame_is_taken_as_it_is():
    """Write files of several types into one table, as every release before
    the writer compared types did (``supertable/column_types.py``).  Tables
    that hold such files stay, and are read, merged and written to."""
    from supertable.config.settings import settings

    before = settings.SUPERTABLE_WRITE_TYPE_CHECK_ENABLED
    object.__setattr__(settings, "SUPERTABLE_WRITE_TYPE_CHECK_ENABLED", False)
    yield
    object.__setattr__(settings, "SUPERTABLE_WRITE_TYPE_CHECK_ENABLED", before)


def pytest_configure(config):
    config.addinivalue_line("markers", "golden: characterization test sealed by a golden artifact")
    config.addinivalue_line("markers", "spark: cross-engine test requiring Spark")
    config.addinivalue_line("markers", "perf: non-blocking performance benchmark")


@pytest.fixture
def create_golden(request) -> bool:
    return bool(request.config.getoption("--create-golden"))


@pytest.fixture(scope="session")
def sealed_manifest_ok(request) -> None:
    """Validate sealed SEALED_MANIFEST checksums once per session.

    Shared by the result (``test_golden``) and error (``test_errors``) suites so
    a corrupted or hand-edited fixture fails as an integrity error before any
    logical/error comparison runs.  Skipped while resealing (``--create-golden``).
    """
    if request.config.getoption("--create-golden"):
        return
    # Imported lazily so conftest load (which precedes the first supertable
    # import) stays light and does not pull polars at collection start.
    from tests.characterization.manifest import validate_manifest
    from tests.characterization.scenarios import all_scenario_ids

    problems = validate_manifest(all_scenario_ids())
    if problems:
        report = "\n".join(f"  - {p}" for p in problems)
        raise AssertionError(
            f"SEALED_MANIFEST integrity check failed ({len(problems)} problem(s)):\n"
            f"{report}\n\nReseal deliberately with "
            f"`python -m tests.generate_current_behavior_golden` if this is intended."
        )


@pytest.fixture(autouse=True)
def hermetic_fakeredis():
    """Give every test a fresh, process-local fake Redis and clean engine state."""
    fake = install_fake_redis()
    try:
        yield fake
    finally:
        try:
            fake.flushall()
        except Exception:
            pass
        reset_engine_singletons()


@pytest.fixture(autouse=True)
def _no_key_values_from_another_test():
    """Start every test with a process that knows no data file.

    The write path keeps the key values of small data files for the life of
    the process (``processing._FILE_KEY_VALUES``), by path and size.  Lakes
    here are made anew for every test; what a test taught the process is of
    no use to the next and is not left for it.
    """
    from supertable import processing
    processing._FILE_KEY_VALUES.clear()
    processing._LEFT_ALONE_BY_A_MERGE.clear()      # the same, for files a merge left unmerged
    processing._KINDS_TOLD_BY_THE_SCAN.clear()     # and for what the scan told of a file's types
    processing._KINDS_TO_RECORD.clear()
    processing._MERGE_KINDS_OF_FILE.clear()        # and of what a file's columns are, for a merge
    yield
    processing._FILE_KEY_VALUES.clear()
    processing._LEFT_ALONE_BY_A_MERGE.clear()
    processing._KINDS_TOLD_BY_THE_SCAN.clear()
    processing._KINDS_TO_RECORD.clear()
    processing._MERGE_KINDS_OF_FILE.clear()        # and of what a file's columns are, for a merge


@pytest.fixture(autouse=True)
def _reset_probe_pool():
    """Keep the thread-local write-probe connection pool from leaking across tests.

    Probes reuse a pooled DuckDB connection, so a test that injects a fake/spy
    connection via the factory would otherwise leave it in the pool and poison
    every later probe in the session.  Imported lazily so conftest load stays
    light and never pulls supertable before the hermetic env is pinned.
    """
    from supertable.engine.engine_common import reset_pooled_duckdb_connections
    reset_pooled_duckdb_connections()
    yield
    reset_pooled_duckdb_connections()
