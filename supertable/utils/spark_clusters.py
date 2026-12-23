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


def spark_cluster_accepts(cluster: Any, job_bytes: int) -> bool:
    """Whether an active cluster's configured byte window contains the job.

    Invalid records and thresholds are ineligible; they never prevent another
    valid cluster in the fleet from accepting the query.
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
