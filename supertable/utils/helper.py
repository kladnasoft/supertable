# route: supertable.utils.helper
import hashlib
import secrets

from datetime import datetime, timezone
from typing import Any, Dict, List, Optional


def dict_keys_to_lowercase(dict_to_change: Dict[str, Any]) -> Dict[str, Any]:
    """
    Returns a new dictionary with all top-level keys converted to lowercase.
    Only affects the immediate keys, not nested dictionaries.
    """
    return {key.lower(): value for key, value in dict_to_change.items()}


_ASCII_LOWER = {code: code + 32 for code in range(ord("A"), ord("Z") + 1)}


def fold_column_name(name: str) -> str:
    """*name* as the engine compares column names: the letters A to Z without case.

    A read takes the files of a table by name, and DuckDB takes ``ID`` in one
    file and ``id`` in another for one column; ``É`` and ``é`` stay two.
    Whatever says which column of a file a name means has to say it the same
    way, or a row is one thing to a read and another to a write.
    """
    return name.translate(_ASCII_LOWER)


def columns_read_as_one(names) -> List[List[str]]:
    """The names of *names* that a read takes for one column, as groups of
    two or more, each in the order given (``fold_column_name``); empty when
    every name is a column of its own.

    ``["ID", "v", "id", "Id"]`` gives ``[["ID", "id", "Id"]]``.
    """
    spelled: Dict[str, List[str]] = {}
    for name in names:
        spelled.setdefault(fold_column_name(str(name)), []).append(str(name))
    return [group for group in spelled.values() if len(group) > 1]


def collect_schema(model_df) -> Dict[str, str]:
    """
    Collects the schema (column names and dtypes) of a DataFrame.
    Returns a dictionary mapping column name -> dtype as string.

    Frame-agnostic on purpose: polars and pandas both expose ``.columns`` and a
    per-column ``.dtype``, so this needs no knowledge of which one it has.
    """
    return {col: str(model_df[col].dtype) for col in model_df.columns}


def generate_filename(alias: str, extension: str = "json") -> str:
    """
    Generates a unique filename using current UTC timestamp, a random token, and an alias.
    """
    utc_timestamp = int(datetime.now().timestamp() * 1000)
    random_token = secrets.token_hex(8)
    return f"{utc_timestamp}_{random_token}_{alias}.{extension}"


def hourly_partition_subpath(ts: Optional[datetime] = None) -> str:
    """Hive-style UTC hour partition: ``year=YYYY/month=MM/day=DD/hour=HH``.

    Used to spread immutable metadata artifacts — the tombstone deletion-vector
    and the column-stats parquet — across per-hour subdirectories instead of a
    single flat folder.  Each write emits a NEW versioned artifact (the previous
    one is retained for snapshot/version history), so under heavy write volume a
    flat ``tombstone/`` or ``stats/`` folder would accumulate hundreds of
    thousands of objects — making directory listing and per-file creation slow
    on object stores and real filesystems alike.

    These artifacts are always addressed by the full path stored in the snapshot
    metadata, so the partition is purely organisational: it needs no read-path
    change and no migration (pre-existing flat-layout files keep resolving by
    their stored paths).  The layout mirrors the audit writer's
    ``year=/month=/day=`` convention, extended to the hour.

    *ts* defaults to the current UTC time — the same UTC basis
    :func:`generate_filename` uses for its millisecond token.
    """
    dt = ts or datetime.now(timezone.utc)
    return f"year={dt.year:04d}/month={dt.month:02d}/day={dt.day:02d}/hour={dt.hour:02d}"


def generate_hash_uid(name: str) -> str:
    """
    Returns an MD5 hash of the given name.
    """
    return hashlib.md5(name.encode()).hexdigest()
