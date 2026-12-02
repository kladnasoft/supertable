# route: supertable.mirroring.mirror_formats

import os
from enum import Enum
from typing import Iterable, List, Dict, Any, Optional

from supertable.config.defaults import logger
from supertable.redis_catalog import RedisCatalog

# Writers are split per-format
from supertable.mirroring.mirror_delta import write_delta_table
from supertable.mirroring.mirror_iceberg import write_iceberg_table
from supertable.mirroring.mirror_parquet import write_parquet_table  # Parquet mirror support
from supertable.mirroring.mirror_live import forget_live_files, live_snapshot
from supertable.mirroring.mirror_common import HANDED


class FormatMirror(str, Enum):
    DELTA = "DELTA"
    ICEBERG = "ICEBERG"
    PARQUET = "PARQUET"

    @staticmethod
    def normalize(values: Iterable[str]) -> List[str]:
        out: List[str] = []
        for v in values or []:
            vu = str(v).upper()
            if vu in ("DELTA", "ICEBERG", "PARQUET"):
                out.append(vu)
        # de-dup, preserve order
        seen = set()
        ordered: List[str] = []
        for v in out:
            if v not in seen:
                seen.add(v)
                ordered.append(v)
        return ordered


class MirrorFormats:
    """
    Redis-backed format mirror configuration and dispatch.

    Storage:
      - Redis key: supertable:{org}:lakes:{super}:meta:mirrors
        value: {"formats": ["DELTA", ...], "ts": <epoch_ms>}
    """

    # ---------- config helpers (public) --------------------------------------
    @staticmethod
    def _catalog(super_table) -> RedisCatalog:
        # keep a short-lived instance; redis-py pools underneath
        return RedisCatalog()

    @staticmethod
    def get_enabled(super_table) -> List[str]:
        c = MirrorFormats._catalog(super_table)
        return c.get_mirrors(super_table.organization, super_table.super_name)

    @staticmethod
    def set_with_lock(super_table, formats: Iterable[str]) -> List[str]:
        """
        Historical API kept for compatibility; now it's a single atomic Redis SET.
        """
        enabled = FormatMirror.normalize(formats)
        c = MirrorFormats._catalog(super_table)
        out = c.set_mirrors(super_table.organization, super_table.super_name, enabled)
        logger.info(f"[mirror] set formats = {out}")
        return out

    @staticmethod
    def enable_with_lock(super_table, fmt: str) -> List[str]:
        c = MirrorFormats._catalog(super_table)
        out = c.enable_mirror(super_table.organization, super_table.super_name, fmt)
        logger.info(f"[mirror] enabled {fmt} -> {out}")
        return out

    @staticmethod
    def disable_with_lock(super_table, fmt: str) -> List[str]:
        c = MirrorFormats._catalog(super_table)
        out = c.disable_mirror(super_table.organization, super_table.super_name, fmt)
        logger.info(f"[mirror] disabled {fmt} -> {out}")
        return out

    #: The folder each format's mirrors are in, under a lake.
    FOLDERS = ("delta", "iceberg", "parquet")

    @staticmethod
    def remove_table(super_table, table_name: str) -> int:
        """Remove the mirrors of *table_name*; how many objects they were.

        For a table that is dropped.  Its mirrors were left where they were:
        the folder of a dropped table still held every row it had, for any
        engine that read the mirror, and a table written to the name later
        mirrored into a folder that had another table's files in it.  Every
        format's folder is removed, enabled now or not: a mirror may have
        been written while its format was.

        Raises what the storage raises; the caller then keeps the table.
        """
        base = os.path.join(super_table.organization, super_table.super_name)
        removed = 0
        for folder in MirrorFormats.FOLDERS:
            count = super_table.storage.delete_tree(os.path.join(base, folder, table_name))
            removed += count if isinstance(count, int) else 0
        return removed

    # ---------- mirroring (internal) ----------------------------------------
    @staticmethod
    def mirror_if_enabled(
        super_table,
        table_name: str,
        simple_snapshot: Dict[str, Any],
        mirrors: Optional[List[str]] = None,
        tidy: bool = False,
        footers: Optional[Dict[str, Any]] = None,
    ) -> None:
        """
        Run immediately after a successful simple snapshot update.
        Caller SHOULD still hold the per-simple lock to avoid concurrent
        writers mirroring the same table.

        *tidy*: when the table is not mirrored, remove what was made for its
        mirrors while it was (``mirror_live``); when it is, remove from the
        Delta and the Iceberg mirror's folders what their newest version
        does not name (left by a write that stopped half-way).  It costs a
        listing, so it is what a compaction asks for and a write does not.

        *footers*: the Parquet footers the caller has of the files it wrote
        (``path -> FileMetaData``).  The Delta and the Iceberg mirror state
        the table's columns, and take those of a file that is new to them
        from here; a file that is not here is read for them.
        """
        enabled = mirrors if mirrors is not None else MirrorFormats.get_enabled(super_table)
        if not enabled:
            if tidy:
                try:
                    forget_live_files(super_table, table_name)
                except Exception as e:
                    logger.warning(f"[mirror] '{table_name}': files made for its mirrors were not removed: {e}")
            return

        base = os.path.join(super_table.organization, super_table.super_name)

        # A mirror is read by engines that know nothing of the table's
        # deletion vector, so it is handed files that hold the live rows
        # only (mirror_live).  A table without a vector is handed its own
        # files, as before.  When the vector or a file it names rows of
        # cannot be read this raises, and no mirror is written: the last one
        # stays, instead of one that shows deleted rows.  With
        # SUPERTABLE_MIRROR_LIVE_ROWS off the mirrors are copies of the
        # table's files as they are, deleted rows and all, as they were.
        from supertable.config.settings import settings
        # The footers of the files the mirrors are handed: the caller's, and
        # those of the files of live rows made below.  Only the formats that
        # state the table's columns look at them.
        known: Optional[Dict[str, Any]] = None
        if "DELTA" in enabled or "ICEBERG" in enabled:
            known = dict(footers) if footers else {}
        if settings.SUPERTABLE_MIRROR_LIVE_ROWS:
            simple_snapshot = live_snapshot(super_table, table_name, simple_snapshot, footers=known)
        elif tidy:
            try:
                forget_live_files(super_table, table_name)
            except Exception as e:
                logger.warning(f"[mirror] '{table_name}': files made for its mirrors were not removed: {e}")

        # Ensure top-level dirs exist (lazy)
        if "DELTA" in enabled:
            super_table.storage.makedirs(os.path.join(base, "delta", table_name, "_delta_log"))
        if "ICEBERG" in enabled:
            super_table.storage.makedirs(os.path.join(base, "iceberg", table_name, "metadata"))
            super_table.storage.makedirs(os.path.join(base, "iceberg", table_name, "manifests"))
            super_table.storage.makedirs(os.path.join(base, "iceberg", table_name, "data"))
        if "PARQUET" in enabled:
            super_table.storage.makedirs(os.path.join(base, "parquet", table_name, "files"))

        # What the write knows beside the snapshot goes with it under a key
        # of its own, in a copy: the snapshot handed in is the table's, and
        # the writers are called with a snapshot and nothing else.
        simple_snapshot = {**simple_snapshot, HANDED: {"footers": known or {}, "tidy": bool(tidy)}}

        # Delegate to per-format writers (latest-only mirror).  Each is
        # written whether or not the one before it could be: a table whose
        # Delta mirror is refused (a file whose columns cannot be read, a
        # copy that failed) still has its Parquet one brought up to date.
        # It used to end at the first that raised.  What failed is raised
        # when all have been tried, so the caller reports it as before.
        failed: Optional[BaseException] = None
        for fmt, write in (("DELTA", write_delta_table), ("ICEBERG", write_iceberg_table),
                           ("PARQUET", write_parquet_table)):
            if fmt not in enabled:
                continue
            try:
                write(super_table, table_name, simple_snapshot)
            except Exception as e:
                logger.warning(f"[mirror] '{table_name}': the {fmt} mirror was not written: {e}")
                failed = failed or e
        if failed is not None:
            raise failed
