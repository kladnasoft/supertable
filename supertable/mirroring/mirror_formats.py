# route: supertable.mirroring.mirror_formats

import os
import uuid
from enum import Enum
from typing import Iterable, List, Dict, Any, Optional

import redis
from polars.exceptions import PanicException

from supertable.config.defaults import logger
from supertable.redis_catalog import RedisCatalog

# Writers are split per-format
from supertable.mirroring.mirror_delta import write_delta_table
from supertable.mirroring.mirror_iceberg import write_iceberg_table
from supertable.mirroring.mirror_parquet import write_parquet_table  # Parquet mirror support
from supertable.mirroring.mirror_live import forget_live_files, has_live_files, live_snapshot
from supertable.mirroring.mirror_common import HANDED
from supertable.mirroring import mirror_manifest
from supertable.simple_table import refuse_a_linked_share
from supertable.storage.storage_interface import ask_before_change, before_change
from supertable.utils.polars_after_fork import refuse_a_pool_without_threads


class FormatMirror(str, Enum):
    DELTA = "DELTA"
    ICEBERG = "ICEBERG"
    PARQUET = "PARQUET"
    PARQUET_MANIFEST = mirror_manifest.FORMAT

    @staticmethod
    def normalize(values: Iterable[str]) -> List[str]:
        out: List[str] = []
        for v in values or []:
            vu = str(getattr(v, "value", v)).upper()
            if vu in FormatMirror._value2member_map_:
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
    FOLDERS = ("delta", "iceberg", "parquet", mirror_manifest.FOLDER)

    @staticmethod
    def remove_table(super_table, table_name: str, *, publication=None) -> int:
        """Remove the mirrors of *table_name*; how many objects they were.

        For a table that is dropped.  Its mirrors were left where they were:
        the folder of a dropped table still held every row it had, for any
        engine that read the mirror, and a table written to the name later
        mirrored into a folder that had another table's files in it.  Every
        format's folder is removed, enabled now or not: a mirror may have
        been written while its format was.

        Full drops pass the holder of the table's lock. Claim the table's
        storage and establish its publication fence before removing any
        mirror objects.  The acknowledgements of the versioned mirror's
        generations go before its folder does: the folder is what names them.
        """
        base = os.path.join(super_table.organization, super_table.super_name)
        versioned = False
        if publication is not None:
            catalog, token = publication
            versioned = catalog.begin_table_deletion(
                super_table.organization, super_table.super_name, table_name, token)
        removed = 0
        for folder in MirrorFormats.FOLDERS:
            if folder == mirror_manifest.FOLDER:
                if publication is None:
                    continue
                if versioned is not False:
                    catalog.retire_parquet_generations(
                        super_table.organization, super_table.super_name, table_name, token,
                        mirror_manifest.published_generations(super_table, table_name))
            count = super_table.storage.delete_tree(os.path.join(base, folder, table_name))
            removed += count if isinstance(count, int) else 0
        return removed

    @staticmethod
    def resolve_parquet_manifest(super_table, table_name: str, role_name: str) -> dict:
        """Return the manifest and base path for an authorized full-table mirror scan."""
        from supertable.rbac.access_control import check_control_access

        check_control_access(super_name=super_table.super_name, organization=super_table.organization,
                             role_name=role_name, table_name=table_name)
        return mirror_manifest.resolve_manifest(super_table, table_name, MirrorFormats._catalog(super_table))

    @staticmethod
    def refresh_parquet_manifest(super_table, table_name: str, role_name: str) -> dict:
        """Seed or refresh a configured versioned mirror from the current snapshot."""
        from supertable.rbac.access_control import check_control_access

        org, sup = super_table.organization, super_table.super_name
        check_control_access(super_name=sup, organization=org, role_name=role_name, table_name=table_name)
        catalog = MirrorFormats._catalog(super_table)
        token = uuid.uuid4().hex
        released = False
        try:
            token = catalog.acquire_simple_lock(org, sup, table_name, timeout_s=10, token=token, for_write=True)
            if not token:
                raise TimeoutError(f"Could not acquire the table lock for {table_name}")
            leaf = catalog.get_own_leaf(org, sup, table_name)
            if not leaf:
                raise FileNotFoundError(f"No native snapshot for {org}/{sup}/{table_name}")
            path = leaf["path"]
            snapshot = super_table.read_simple_table_snapshot(path)
            if snapshot.get("tombstone"):
                # Taking the deleted rows out is what needs Polars' threads.
                refuse_a_pool_without_threads(f"A refresh of the Parquet mirror of table '{table_name}'")
            refuse_a_linked_share(table_name, "mirror it", leaf, leaf.get("payload"), snapshot)
            MirrorFormats.mirror_if_enabled(
                super_table, table_name, snapshot, mirrors=[mirror_manifest.FORMAT],
                publication=(catalog, token, path),
            )
            return mirror_manifest.resolve_manifest(super_table, table_name, catalog)
        finally:
            # An interruption (Ctrl-C) that stops the release before it has run
            # to its end leaves the lock renewed for as long as the process
            # lives.  So the release is sent again, three times at most, until
            # one sending has returned or raised an Exception.  Every ``finally``
            # here begins with ``try``: CPython 3.10 raises a pending interruption
            # at the first instruction of a clause that an exception enters,
            # unless that instruction opens a ``try``.
            try:
                if token:
                    catalog.release_simple_lock(org, sup, table_name, token)
                released = True
            except Exception:
                released = True
                raise
            finally:
                try:
                    if token and not released:
                        catalog.release_simple_lock(org, sup, table_name, token)
                    released = True
                except Exception:
                    released = True
                finally:
                    try:
                        if token and not released:
                            catalog.release_simple_lock(org, sup, table_name, token)
                    except Exception:
                        pass

    # ---------- mirroring (internal) ----------------------------------------
    @staticmethod
    def mirror_if_enabled(
        super_table,
        table_name: str,
        simple_snapshot: Dict[str, Any],
        mirrors: Optional[List[str]] = None,
        tidy: bool = False,
        footers: Optional[Dict[str, Any]] = None,
        publication=None,
    ) -> Dict[str, Any]:
        """
        Run immediately after a successful simple snapshot update.
        Caller SHOULD still hold the per-simple lock to avoid concurrent
        writers mirroring the same table.

        Returns ``{"left_out": {format: {column: why}}}``: the columns of the
        table that are not in the schema of its Delta or Iceberg mirror.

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
        org, sup = super_table.organization, super_table.super_name
        enabled = mirrors
        if enabled is None and publication is not None and tidy:
            # A compaction, under its table lock: the read claims the table's
            # storage for the mirror step where a mirror is on, in the same
            # round trip.  A write has read the formats with its schema.
            catalog, token, _ = publication
            try:
                enabled = catalog.mirrors_for_output(org, sup, table_name, token)
            except redis.RedisError:
                enabled = catalog.mirrors_for_output(org, sup, table_name, token)
        elif enabled is None:
            try:
                enabled = MirrorFormats.get_enabled(super_table)
            except redis.RedisError:
                enabled = MirrorFormats.get_enabled(super_table)
        if not enabled and not tidy:
            return {}

        if publication is None:
            return MirrorFormats._write_mirrors(
                super_table, table_name, simple_snapshot, enabled, tidy, footers, publication)
        if not enabled:
            # Tidying a table that has no mirror removes what was made for
            # one while it had.  Where nothing was, which is every table
            # that never had a mirror, there is nothing to remove and so
            # nothing to claim.  A listing that fails is left to the removal
            # to meet and report.
            try:
                if not has_live_files(super_table, table_name):
                    return {}
            except Exception:   # noqa: BLE001
                pass
        catalog, token, _ = publication
        previous_guard = before_change.get()
        try:
            with catalog.mirror_storage_write(org, sup, table_name, token):
                return MirrorFormats._write_mirrors(
                    super_table, table_name, simple_snapshot, enabled, tidy, footers, publication)
        finally:
            try:
                before_change.set(previous_guard)
            finally:
                before_change.set(previous_guard)

    @staticmethod
    def _write_mirrors(super_table, table_name, simple_snapshot, enabled, tidy, footers, publication) -> Dict[str, Any]:
        ask_before_change()
        if not enabled:
            try:
                forget_live_files(super_table, table_name)
            except Exception as e:
                logger.warning(f"[mirror] '{table_name}': files made for its mirrors were not removed: {e}")
            return {}
        refuse_a_linked_share(table_name, "mirror it", simple_snapshot)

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
        versioned = mirror_manifest.FORMAT in enabled
        native_snapshot = simple_snapshot
        if settings.SUPERTABLE_MIRROR_LIVE_ROWS:
            options = {"verified": True} if versioned else {}
            if footers:
                options["source_footers"] = footers
            simple_snapshot = live_snapshot(super_table, table_name, simple_snapshot, footers=known, **options)
        elif tidy and not versioned:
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
        left_out: Dict[str, Dict[str, str]] = {}
        for fmt, write in (("DELTA", write_delta_table), ("ICEBERG", write_iceberg_table),
                           ("PARQUET", write_parquet_table)):
            if fmt not in enabled:
                continue
            try:
                ask_before_change()
                left = write(super_table, table_name, simple_snapshot)
                if left and isinstance(left, dict):
                    left_out[fmt] = left
            except (Exception, PanicException) as e:   # a panic is no ``Exception``
                logger.warning(f"[mirror] '{table_name}': the {fmt} mirror was not written: {e}")
                failed = failed or e
        if versioned:
            try:
                if publication is None:
                    raise ValueError("A versioned Parquet mirror requires the native publication fence.")
                catalog, token, path = publication
                ask_before_change()
                manifest_snapshot = simple_snapshot if settings.SUPERTABLE_MIRROR_LIVE_ROWS else live_snapshot(
                    super_table, table_name, native_snapshot, footers=known, verified=True,
                    source_footers=footers)
                mirror_manifest.write_parquet_manifest(
                    super_table, table_name, manifest_snapshot, catalog=catalog, token=token, snapshot_path=path)
            except (Exception, PanicException) as e:
                logger.warning(f"[mirror] '{table_name}': the Parquet manifest was not published: {e}")
                failed = failed or e
        if failed is not None:
            raise failed
        return {"left_out": left_out} if left_out else {}
