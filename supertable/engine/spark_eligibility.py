"""The single Spark Thrift cluster size-window predicate."""

from __future__ import annotations

import math
from typing import Any


def _byte_count(value: Any) -> int:
    """Return a non-negative integer byte count or reject malformed input."""
    if value is None or isinstance(value, bool):
        raise ValueError("boolean/null is not a byte count")
    if isinstance(value, float) and (not math.isfinite(value) or not value.is_integer()):
        raise ValueError("a byte count must be a finite integer")
    result = int(value)
    if result < 0:
        raise ValueError("a byte count cannot be negative")
    return result


def spark_cluster_eligible(cluster: Any, job_bytes: Any) -> bool:
    """Whether an active cluster accepts a job of exactly *job_bytes*.

    Invalid records and thresholds are ineligible, never a reason to discard
    other valid clusters in the fleet.
    """
    if not isinstance(cluster, dict) or cluster.get("status") != "active":
        return False
    try:
        size = _byte_count(job_bytes)
        minimum = _byte_count(cluster.get("min_bytes", 0))
        maximum = _byte_count(cluster.get("max_bytes", 0))
    except (TypeError, ValueError, OverflowError):
        return False
    return minimum <= size and (maximum == 0 or size <= maximum)
