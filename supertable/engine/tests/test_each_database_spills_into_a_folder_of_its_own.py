# supertable/engine/tests/test_each_database_spills_into_a_folder_of_its_own.py
"""DuckDB names its spill files alike in every database (``duckdb_temp_storage_
DEFAULT-0.tmp``), and a database that closes removes all of them in its folder.
Two databases in one folder therefore wrote over each other's rows: reads
returned wrong sums, or rows of a table the reader has no access to, with
status OK, and others failed or ended the process.
"""

from __future__ import annotations

import errno
import os
import subprocess
import sys
import time
from concurrent.futures import ThreadPoolExecutor

import duckdb
import pyarrow.compute as pc
import pytest

import supertable
from supertable.engine import duckdb as engine_duckdb
from supertable.engine import engine_common as ec

ROWS = 1_000_000


def _database(folder):
    con = duckdb.connect()
    ec.init_connection(con, temp_dir=str(folder))
    con.execute("PRAGMA memory_limit='100MB'")
    con.execute("SET threads=2")
    return con


def _spill_directory(con):
    return con.execute("SELECT current_setting('temp_directory')").fetchone()[0]


def _sorted_rows(con, first):
    """A sort too large for memory, read batch by batch: ids from *first* on."""
    result = con.execute(
        f"SELECT {first} + range AS id, repeat('x', 100) AS pad "
        f"FROM range({ROWS}) ORDER BY hash(range)")
    if hasattr(result, "to_arrow_reader"):
        return result.to_arrow_reader(50_000)
    return result.fetch_record_batch(50_000)                    # before DuckDB 1.5


def _summary(batches):
    ids = [batch.column("id") for batch in batches]
    return (sum(len(i) for i in ids), sum(pc.sum(i).as_py() for i in ids),
            min(pc.min(i).as_py() for i in ids), max(pc.max(i).as_py() for i in ids))


def _expected(first):
    return ROWS, ROWS * first + ROWS * (ROWS - 1) // 2, first, first + ROWS - 1


def test_two_databases_that_spill_at_once_each_read_their_own_rows(tmp_path):
    ours, theirs = _database(tmp_path), _database(tmp_path)
    reader = _sorted_rows(ours, 0)
    batches = [reader.read_next_batch()]
    assert any(files for _, _, files in os.walk(tmp_path)), "the sort did not spill"

    # The other database spills, is read to its end and closes, all while the
    # first one still has most of its rows on disk.
    assert _summary(_sorted_rows(theirs, 10**9)) == _expected(10**9)
    theirs.close()

    batches.extend(reader)
    assert _summary(batches) == _expected(0)
    ours.close()
    assert os.listdir(tmp_path) == []


def test_every_way_to_open_a_database_gives_it_its_own_folder(tmp_path, monkeypatch):
    monkeypatch.setattr(ec, "get_app_home", lambda: str(tmp_path))
    engine_duckdb.reset_shared_duckdb_state()
    ec.reset_pooled_duckdb_connections()
    engine = engine_duckdb.DuckDBEngine(storage=None)
    try:
        read = engine._get_connection(temp_dir="lake")
        assert engine._get_connection(temp_dir="lake") is read
        connections = [read, ec.get_pooled_duckdb_connection(temp_dir="lake"),
                       ec.new_duckdb_connection(temp_dir="lake")]
        folders = {_spill_directory(con) for con in connections}
        assert len(folders) == 3
        assert {os.path.dirname(f) for f in folders} == {str(tmp_path / "tmp" / "lake")}
        connections[-1].close()
    finally:
        engine_duckdb.reset_shared_duckdb_state()
        ec.reset_pooled_duckdb_connections()


def test_the_diagnostics_leave_no_folder_behind(tmp_path, monkeypatch):
    monkeypatch.setattr(ec, "get_app_home", lambda: str(tmp_path))
    checks = {c["id"]: c for c in ec.run_engine_diagnostics()["checks"]}
    assert checks["temp_dir"]["status"] != "fail", checks["temp_dir"]
    assert os.listdir(tmp_path / "tmp" / "diagnostics") == []


_A_PROCESS_THAT_SPILLS = """
import sys, time
from supertable.engine import engine_common as ec
con = ec.new_duckdb_connection(temp_dir="org/lake/tmp")
con.execute("PRAGMA memory_limit='100MB'")
con.execute("SET enable_progress_bar=false")  # `python -c` counts as interactive: printed after 2 s
folder = con.execute("SELECT current_setting('temp_directory')").fetchone()[0]
con.execute("SELECT range, repeat('x', 100) FROM range(1000000) ORDER BY hash(range)").fetchone()
print(folder, flush=True)
time.sleep(60)
"""


def _open_as_a_new_process(monkeypatch):
    """What a process does when it opens its first database."""
    monkeypatch.setattr(ec, "_SPILL_OWNERS", {})
    ec.new_duckdb_connection(temp_dir="another/lake/tmp").close()


def test_spill_files_of_a_killed_process_are_removed_and_a_living_ones_are_not(
        tmp_path, monkeypatch):
    """A killed process cannot remove its files, and no other database uses
    its folder.  How old they are says nothing: an idle database may still
    need a file it wrote days ago."""
    monkeypatch.setattr(ec, "get_app_home", lambda: str(tmp_path))
    package = os.path.dirname(os.path.dirname(supertable.__file__))
    process = subprocess.Popen(
        [sys.executable, "-c", _A_PROCESS_THAT_SPILLS], cwd=tmp_path, text=True,
        stdout=subprocess.PIPE,
        env={**os.environ, "SUPERTABLE_HOME": str(tmp_path), "PYTHONPATH": package})
    try:
        folder = process.stdout.readline().strip()
        files = [os.path.join(folder, name) for name in os.listdir(folder)]
        assert files, "the sort did not spill"
        long_ago = time.time() - 30 * 24 * 3600
        for path in files:
            os.utime(path, (long_ago, long_ago))

        _open_as_a_new_process(monkeypatch)
        assert [path for path in files if not os.path.exists(path)] == []
    finally:
        process.kill()
        process.wait()
        process.stdout.close()

    assert os.path.isdir(folder)
    _open_as_a_new_process(monkeypatch)
    assert not os.path.exists(folder)
    assert os.path.isdir(os.path.dirname(folder))
    owner = os.path.basename(folder).rpartition("-")[0]
    assert not (tmp_path / "tmp" / f"{owner}.lock").exists()


def test_a_forked_child_names_its_folders_after_itself(tmp_path, monkeypatch):
    """A forked worker ends without closing its databases, so its files must
    not count as the living parent's.  It starts with a copy of the parent's
    memory and a process id of its own."""
    monkeypatch.setattr(ec, "get_app_home", lambda: str(tmp_path))
    monkeypatch.setattr(ec, "_SPILL_OWNERS", {})
    ours = ec._spill_owner()
    assert ec._spill_owner() == ours
    monkeypatch.setattr(ec.os, "getpid", lambda: -1)
    assert ec._spill_owner() not in (ours, "")
    # The parent still holds its lock: the child did not take it for ended.
    assert (tmp_path / "tmp" / f"{ours}.lock").exists()


def test_a_forked_child_leaves_the_folder_of_another_threads_database(tmp_path, monkeypatch):
    """The child drops the other threads' connections as it starts.  DuckDB
    would remove the folder with them, and the living database could never
    spill again."""
    monkeypatch.setattr(ec, "get_app_home", lambda: str(tmp_path))

    def spill():
        con = ec.get_pooled_duckdb_connection(temp_dir="write_probe")
        con.execute("PRAGMA memory_limit='100MB'")
        return _spill_directory(con), _summary(_sorted_rows(con, 0))

    with ThreadPoolExecutor(1) as thread:
        folder, rows = thread.submit(spill).result()
        assert rows == _expected(0) and os.path.isdir(folder)
        pid = os.fork()
        if pid == 0:
            if os.fork():                            # a child that forks again
                os.wait()
            os._exit(0)
        os.waitpid(pid, 0)
        assert os.path.isdir(folder)
        assert thread.submit(spill).result() == (folder, _expected(0))
        thread.submit(ec.reset_pooled_duckdb_connections).result()
    assert not os.path.exists(folder)


@pytest.mark.parametrize("pool", ["true", "false"])
def test_parent_and_child_read_with_databases_of_their_own(tmp_path, pool):
    """The thread that forks has a database: the child must not go on with it."""
    script = """
import os, signal
from supertable.engine import duckdb
con = lambda: duckdb.DuckDBEngine(storage=None)._get_connection(temp_dir="org/lake/tmp")
folder = lambda: con().execute("SELECT current_setting('temp_directory')").fetchone()[0]
before = folder()
r, w = os.pipe()
if os.fork() == 0:
    signal.alarm(60)
    os.write(w, folder().encode())
    os._exit(0)
os.wait()
child = os.read(r, 4096).decode()
assert folder() == before and child != before and child.startswith(os.path.dirname(before)), (before, child)
"""
    env = dict(os.environ, SUPERTABLE_HOME=str(tmp_path), SUPERTABLE_DUCKDB_POOL_ENABLED=pool)
    subprocess.run([sys.executable, "-c", script], env=env, check=True, timeout=90)


@pytest.mark.parametrize("missing", ["home", "flock"])
def test_a_database_opens_when_no_lock_can_be_had(tmp_path, monkeypatch, missing):
    monkeypatch.setattr(ec, "_SPILL_OWNERS", {})
    home = tmp_path / "home"
    monkeypatch.setattr(ec, "get_app_home", lambda: str(home))
    if missing == "home":
        home.write_text("")                                     # not a directory
    else:
        def refused(*_):
            raise OSError(errno.ENOLCK, "No locks available")
        monkeypatch.setattr(ec.fcntl, "flock", refused)
    one, two = _database(tmp_path / "lake"), _database(tmp_path / "lake")
    assert _spill_directory(one) != _spill_directory(two)
    assert list(home.glob("tmp/*")) == []
