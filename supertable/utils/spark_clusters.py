from __future__ import annotations

from typing import Any


def spark_cluster_accepts(cluster: Any, job_bytes: int) -> bool:
    """Whether an active cluster's configured byte window contains the job."""
    if not isinstance(cluster, dict) or cluster.get("status") != "active":
        return False
    try:
        size = int(job_bytes)
        minimum = int(cluster.get("min_bytes", 0))
        maximum = int(cluster.get("max_bytes", 0))
    except (TypeError, ValueError):
        return False
    return size >= minimum and (maximum <= 0 or size <= maximum)
