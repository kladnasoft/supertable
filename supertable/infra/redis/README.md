# Redis — Sentinel HA Cluster

Redis master-replica setup with optional Sentinel for automatic failover, used by Supertable as the catalog store, locking backend, and caching layer.

## Architecture

- **redis-master** — Primary Redis instance, accepts reads and writes
- **redis-replica-1** — Read replica, replicates from master
- **redis-sentinel-1, 2, 3** — Sentinel nodes for automatic failover (profile: `sentinel`), quorum of 2
- **redisinsight** — Web UI for inspecting Redis data (profile: `insights`)

## Quick Start

The Compose file expects the external `supertable-net` network to exist. Create it once if it is not already present:

```bash
docker network create supertable-net
```

```bash
# Redis only (master + replica)
docker compose up -d

# Redis + Sentinel HA
docker compose --profile sentinel up -d

# Redis + RedisInsight UI
docker compose --profile insights up -d

# Redis + Sentinel + RedisInsight
docker compose --profile sentinel --profile insights up -d
```

## Stopping

```bash
docker compose down

# With profiles
docker compose --profile sentinel --profile insights down
```

## Ports

| Port  | Service |
|-------|---------|
| 6379  | Redis master |
| 26379 | Sentinel 1 |
| 26380 | Sentinel 2 |
| 26381 | Sentinel 3 |
| 5540  | RedisInsight Web UI |

## Network

- `supertable-net` — External shared network used by the master, replica, Sentinel nodes, and RedisInsight; other services attached to it can reach those containers by name. There is no separate `redis-net` in this Compose file.

## Persistence

Redis master and replica use Docker named volumes mounted at `/bitnami/redis/data`. The append-only log is on (`REDIS_AOF_ENABLED: "yes"`, synced to disk every second); the image saves no RDB snapshots. Data survives a crash, up to about its last second, and container recreation. The official `redis` image does not keep such a log unless it is told to: do not swap it in without `--appendonly yes`.

SuperTable keeps the catalog in Redis alone, so losing this data loses the lakes. For production, run two or more replicas on machines of their own and add `REDIS_EXTRA_FLAGS: "--min-replicas-to-write 1 --min-replicas-max-lag 10"` to every Redis node, so that a master cut off from its replicas stops accepting writes that a failover would discard. It is not set here: with the one replica of this file, a failover or the loss of the replica would stop all writes. See "What Redis has to keep" in `docs/05_redis_catalog.md`.

To wipe:

```bash
docker compose down -v
```

## Sentinel Failover

When the `sentinel` profile is active, three Sentinel nodes monitor the master. If the master goes down, Sentinels promote the replica to master (quorum: 2 out of 3 must agree). When the old master container restarts, Sentinel automatically reconfigures it as a replica of the new master.

## Environment Variables

| Variable | Default | Description |
|----------|---------|-------------|
| `REDIS_PASSWORD` | `change_me_to_a_strong_password` | Password for Redis and Sentinel authentication |

## Connecting from Other Services

Services on `supertable-net` can connect to `redis-master:6379`. When using Sentinel, connect to sentinels and ask for `mymaster`:

```python
from redis.sentinel import Sentinel

sentinel = Sentinel(
    [("redis-sentinel-1", 26379), ("redis-sentinel-2", 26379), ("redis-sentinel-3", 26379)],
    password="change_me_to_a_strong_password",
    sentinel_kwargs={"password": "change_me_to_a_strong_password"},
)
master = sentinel.master_for("mymaster", db=1)
```

From the host, use `localhost:6379`.

## RedisInsight

When started with `--profile insights`, RedisInsight is available at `http://localhost:5540`. The pre-configured database connection is loaded from `redisinsight_databases.json`.
