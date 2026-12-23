# supertable/staging_area.py
from __future__ import annotations

import os
import threading
import time
import uuid
from typing import Any, Dict, List, Optional

import pyarrow as pa

from supertable.config.defaults import logger
from supertable.storage.storage_factory import get_storage
from supertable.redis_catalog import RedisCatalog
from supertable.rbac.access_control import check_write_access, check_meta_access
from supertable.errors import LockLostError
from supertable.locking.redis_lock import RedisLocking
from supertable.storage.storage_interface import before_change
from supertable import redis_keys as RK


def _resolve_super_name(super_table: Any) -> Optional[str]:
    """
    Best-effort resolution for backwards compatibility.

    Some examples pass:
        Staging(super_table=SuperTable(...), organization=...)

    We try common attribute names.
    """
    if super_table is None:
        return None
    for attr in ("super_name", "name", "supertable", "table_name"):
        try:
            v = getattr(super_table, attr)
        except Exception:
            continue
        if isinstance(v, str) and v.strip():
            return v.strip()
    return None


class Staging:
    """
    Staging implementation (supports TWO modes):

    1) Manager mode (backward-compatible with examples/3.4. read_staging.py):
        staging = Staging(super_table=super_table, organization=organization)
        staging.get_directory_structure()

       In this mode, you can inspect staging structure and open a specific stage.

    2) Stage mode (current implementation):
        stage = Staging(organization=org, super_name=sup, staging_name="my_stage")
        stage.save_as_parquet(...)
        stage.list_files()
        stage.delete()

    Notes
    -----
    - Physical layout:
        {org}/{super}/staging/{stage_name}/<files...>
        {org}/{super}/staging/{stage_name}_files.json   (flat index)

    - Redis meta:
        supertable:{org}:lakes:{sup}:meta:staging:doc:{stage_name}:meta
        plus a staging:index SET for fast listing.
    """

    def __init__(
        self,
        *,
        organization: str,
        super_name: Optional[str] = None,
        super_table: Any = None,
        staging_name: Optional[str] = None,
    ):
        self.organization = organization

        # Back-compat: accept super_table instead of super_name
        resolved = super_name or _resolve_super_name(super_table)
        if not resolved:
            raise TypeError(
                "Staging requires either super_name='...' or super_table=<SuperTable ...> "
                "(with attribute .super_name or .name)."
            )
        self.super_name = resolved

        self.storage = get_storage()
        self.catalog = RedisCatalog()
        self._stage_locker = getattr(self.catalog, "_locker", None) or RedisLocking(self.catalog.r)
        self._stage_local = threading.local()

        # Validate supertable existence
        if not self.catalog.root_exists(self.organization, self.super_name):
            raise FileNotFoundError(f"SuperTable does not exist: {self.organization}/{self.super_name}")

        self.base_staging_dir = os.path.join(self.organization, self.super_name, "staging")

        # Mode
        self.staging_name = staging_name
        self._is_manager = staging_name is None

        if not self._is_manager:
            # Stage mode paths
            self.stage_dir = os.path.join(self.base_staging_dir, self.staging_name)  # type: ignore[arg-type]
            self.files_index_path = os.path.join(self.base_staging_dir, f"{self.staging_name}_files.json")
            self._with_lock(self._init_stage)
        else:
            # Manager mode doesn't create anything; just sets placeholders.
            self.stage_dir = None
            self.files_index_path = None

    # --------------------------------------------------------------------- #
    # Manager-mode helpers
    # --------------------------------------------------------------------- #

    def open(self, staging_name: str) -> "Staging":
        """Open a specific stage (returns a stage-mode instance)."""
        return Staging(
            organization=self.organization,
            super_name=self.super_name,
            staging_name=staging_name,
        )

    def get_directory_structure(self, role_name: str) -> Dict[str, Any]:
        """
        Backwards-compatible method used by examples/3.4. read_staging.py.

        Returns a JSON-serializable dict describing the staging area and stages.
        """
        check_meta_access(
            super_name=self.super_name,
            organization=self.organization,
            role_name=role_name,
            # "*" — a staging area is lake-level, not table-scoped: it is a
            # landing zone that may feed any number of tables through pipes,
            # so there is no one table to check against. This passed
            # ``self.super_name``, which looked up the *SuperTable's* name in
            # the role's *table* map — a namespace confusion that granted
            # access to any role holding a table coincidentally named after
            # the lake, and otherwise fell through to "*" anyway. Requiring
            # "*" says what was already almost true, and says it on purpose.
            table_name="*",
        )
        # Ensure base exists (read-only; no lock)
        base_exists = self.storage.exists(self.base_staging_dir)
        stagings = self.catalog.list_stagings(self.organization, self.super_name)

        stages: List[Dict[str, Any]] = []
        for name in sorted(stagings):
            stage_dir = os.path.join(self.base_staging_dir, name)
            files_index_path = os.path.join(self.base_staging_dir, f"{name}_files.json")

            files: List[str] = []
            if self.storage.exists(files_index_path):
                try:
                    data = self.storage.read_json(files_index_path) or []
                    files = [it.get("file") for it in data if isinstance(it, dict) and it.get("file")]
                except Exception as e:
                    logger.warning(f"[staging] failed reading index {files_index_path}: {e}")

            stages.append(
                {
                    "name": name,
                    "path": stage_dir,
                    "exists": bool(self.storage.exists(stage_dir)),
                    "files_index_path": files_index_path,
                    "files_index_exists": bool(self.storage.exists(files_index_path)),
                    "file_count": len(files),
                    "files": files,
                    "redis_meta": self.catalog.get_staging_meta(self.organization, self.super_name, name) or {},
                }
            )

        return {
            "organization": self.organization,
            "super_name": self.super_name,
            "base_staging_dir": self.base_staging_dir,
            "base_exists": bool(base_exists),
            "stages": stages,
            "stage_count": len(stages),
        }

    # --------------------------------------------------------------------- #
    # Stage-mode operations
    # --------------------------------------------------------------------- #

    def _require_stage_mode(self) -> None:
        if self._is_manager:
            raise RuntimeError(
                "This Staging instance is in manager mode (no staging_name was provided). "
                "Call .open(staging_name) first."
            )

    def _assert_stage_lock(self) -> None:
        local = getattr(self, "_stage_local", None)
        if local is None:
            return
        held = getattr(local, "held", None)
        if held is None:
            raise RuntimeError("Stage mutation attempted without its lease")
        key, token = held
        if not self._stage_locker.is_held(key, token):
            raise LockLostError(self.organization, self.super_name, self.staging_name)

    def _with_lock(self, fn):
        self._require_stage_mode()
        lock_key = RK.lock_stage(self.organization, self.super_name, self.staging_name)
        token = uuid.uuid4().hex
        acquired = self._stage_locker.acquire(
            lock_key, ttl_s=30, timeout_s=0, token=token,
        )
        if not acquired:
            raise RuntimeError(f"Stage {self.staging_name} is currently locked by another process.")

        self._stage_local.held = (lock_key, token)
        claimed = before_change.set(self._assert_stage_lock)
        try:
            result = fn()
            self._assert_stage_lock()
            return result
        finally:
            before_change.reset(claimed)
            self._stage_local.held = None
            self._stage_locker.release(lock_key, token)

    def _init_stage(self) -> None:
        self._require_stage_mode()

        # 1) Create the physical folder (staging/{staging_name})
        if not self.storage.exists(self.stage_dir):
            self.storage.makedirs(self.stage_dir)

        # 2) Register in Redis (No _staging.json created)
        self.catalog.upsert_staging_meta(
            self.organization,
            self.super_name,
            self.staging_name,  # type: ignore[arg-type]
            meta={"path": self.stage_dir, "created_at_ms": int(time.time() * 1000)},
        )

        # 3) Ensure files index exists in the parent 'staging' folder
        if not self.storage.exists(self.files_index_path):
            self.storage.write_json(self.files_index_path, [])

    def save_as_parquet(self, *, role_name: str, arrow_table: pa.Table, base_file_name: str,
                        source: str = "upload", duration_ms: float = 0, pipe_name: str = "", pipe_id: str = "") -> str:
        self._require_stage_mode()
        check_write_access(
            super_name=self.super_name,
            organization=self.organization,
            role_name=role_name,
            # "*" — a staging area is lake-level, not table-scoped: it is a
            # landing zone that may feed any number of tables through pipes,
            # so there is no one table to check against. This passed
            # ``self.super_name``, which looked up the *SuperTable's* name in
            # the role's *table* map — a namespace confusion that granted
            # access to any role holding a table coincidentally named after
            # the lake, and otherwise fell through to "*" anyway. Requiring
            # "*" says what was already almost true, and says it on purpose.
            table_name="*",
        )

        def _op():
            ts_ns = time.time_ns()
            clean_name = base_file_name.rsplit(".parquet", 1)[0]
            file_name = f"{clean_name}_{ts_ns}.parquet"
            file_path = os.path.join(self.stage_dir, file_name)

            self._assert_stage_lock()
            self.storage.write_parquet(arrow_table, file_path)
            self._assert_stage_lock()

            current_index = self.storage.read_json(self.files_index_path) or []
            current_index.append(
                {"file": file_name, "written_at_ns": ts_ns, "rows": arrow_table.num_rows,
                 "source": source, "duration_ms": round(duration_ms) if duration_ms else None,
                 "pipe_name": pipe_name or None, "pipe_id": pipe_id or None, "status": "ok"}
            )
            self._assert_stage_lock()
            self.storage.write_json(self.files_index_path, current_index)

            logger.info(f"[staging] saved {file_name} and updated index at {self.files_index_path}")
            return file_name

        return self._with_lock(_op)

    def list_files(self, role_name: str) -> List[str]:
        self._require_stage_mode()
        check_meta_access(
            super_name=self.super_name,
            organization=self.organization,
            role_name=role_name,
            # "*" — a staging area is lake-level, not table-scoped: it is a
            # landing zone that may feed any number of tables through pipes,
            # so there is no one table to check against. This passed
            # ``self.super_name``, which looked up the *SuperTable's* name in
            # the role's *table* map — a namespace confusion that granted
            # access to any role holding a table coincidentally named after
            # the lake, and otherwise fell through to "*" anyway. Requiring
            # "*" says what was already almost true, and says it on purpose.
            table_name="*",
        )
        if not self.storage.exists(self.files_index_path):
            return []
        data = self.storage.read_json(self.files_index_path) or []
        return [item.get("file") for item in data if isinstance(item, dict) and item.get("file")]

    def delete(self, role_name: str) -> None:
        self._require_stage_mode()
        check_write_access(
            super_name=self.super_name,
            organization=self.organization,
            role_name=role_name,
            # "*" — a staging area is lake-level, not table-scoped: it is a
            # landing zone that may feed any number of tables through pipes,
            # so there is no one table to check against. This passed
            # ``self.super_name``, which looked up the *SuperTable's* name in
            # the role's *table* map — a namespace confusion that granted
            # access to any role holding a table coincidentally named after
            # the lake, and otherwise fell through to "*" anyway. Requiring
            # "*" says what was already almost true, and says it on purpose.
            table_name="*",
        )

        def _op():
            # Prefix-listed wipe, not an existence-guarded one.  The old shape
            # was broken twice over: ``exists(stage_dir)`` is False on object
            # storage however many staged files are under it (AUDIT_BUGS C2),
            # and ``delete_recursive`` is implemented by no backend at all, so
            # on LOCAL — the one place the guard was True — it raised
            # AttributeError (AUDIT_BUGS H7).  ``delete_tree`` covers both.
            removed = self.storage.delete_tree(self.stage_dir)

            # The flat index lives NEXT TO the stage folder
            # ({stage}_files.json under the staging root), not inside it, so
            # the tree wipe above does not reach it.  It is a single exact
            # key; "already gone" is a legitimate outcome here.
            if self.storage.exists(self.files_index_path):
                self.storage.delete(self.files_index_path)

            # Storage is provably gone — only now drop the Redis meta.
            self._assert_stage_lock()
            self.catalog.delete_staging_meta(
                self.organization,
                self.super_name,
                self.staging_name,  # type: ignore[arg-type]
            )
            logger.info(
                f"[staging] deleted {self.staging_name} folder "
                f"({removed} object(s)), index, and redis keys"
            )

        self._with_lock(_op)
