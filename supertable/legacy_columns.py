"""Physical column names found in files written by older clients."""

from __future__ import annotations

from functools import lru_cache
import re

from supertable.config.defaults import logger
from supertable.utils.helper import fold_column_name


SYSTEM_COLUMNS = frozenset(("__rowid__", "__timestamp__"))
NAMES_CHECKED_KEY = "column_names_checked_at"
UNCHECKED_FILES_KEY = "files_with_unchecked_column_names"
#: In the entry a snapshot has for a data file: how many of its rows have no id.
WITHOUT_ID_KEY = "without_row_id"
_SYSTEM_COLUMN_SUFFIX = re.compile(r"__(?:rowid|timestamp)___[1-9][0-9]*")


class ColumnNamedTwice(ValueError):
    """An older file has multiple physical columns for one identifier."""


def is_suffixed_system_column(name: str) -> bool:
    return _SYSTEM_COLUMN_SUFFIX.fullmatch(fold_column_name(name)) is not None


def names_need_attention(names) -> bool:
    seen = set()
    for name in names:
        folded = fold_column_name(name)
        if folded in seen or (folded in SYSTEM_COLUMNS and name != folded):
            return True
        seen.add(folded)
    return False


def names_checked(snapshot: dict) -> bool:
    version = snapshot.get(NAMES_CHECKED_KEY)
    return type(version) is int and version == snapshot.get("snapshot_version")


def unused_spelling(name: str, taken: set[str]) -> str:
    suffix = 1
    while fold_column_name(f"{name}_{suffix}") in taken:
        suffix += 1
    result = f"{name}_{suffix}"
    taken.add(fold_column_name(result))
    return result


@lru_cache(maxsize=4096)
def warn_legacy_share_columns(lake: str, table: str) -> None:
    logger.warning(f"[share] {lake}.{table} carries a column mask. Route this table only "
                   "to current readers. SuperTable 3.5.9 and older readers can ignore it.")


@lru_cache(maxsize=4096)
def warn_legacy_writer(lake: str, table: str) -> None:
    logger.warning(f"[write] {lake}.{table} changed through a client without current snapshot "
                   "provenance. Upgrade all writers before continuing to write to this lake.")
