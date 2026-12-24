# route: supertable.redis_connector
from __future__ import annotations

import os
import threading
import time
from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional, Tuple
from urllib.parse import unquote, urlparse


import redis
from redis.sentinel import MasterNotFoundError, Sentinel
from supertable.config.defaults import logger
from supertable.config.settings import settings



@dataclass(frozen=True)
class RedisOptions:
    """
    Reads Redis connection options from environment variables.

    Supported:
      - SUPERTABLE_REDIS_HOST (default: localhost)
      - SUPERTABLE_REDIS_PORT (default: 6379)
      - SUPERTABLE_REDIS_DB (default: 0)
      - SUPERTABLE_REDIS_TIMEOUT (default: 5 connect/read seconds)
      - SUPERTABLE_REDIS_USERNAME (ACL user; ignored without a password)
      - SUPERTABLE_REDIS_PASSWORD
      - SUPERTABLE_REDIS_SSL (default: false)
      - SUPERTABLE_REDIS_URL (optional, redis:// or rediss:// for TLS; the
        parts it gives override the settings above, the scheme decides TLS)

    Hardcoded (not configurable):
      - decode_responses is always True (all Redis data is JSON text)
      - sentinel_strict is always True (no silent fallback to standalone Redis)

    Sentinel (optional):
      - SUPERTABLE_REDIS_SENTINEL (true/false)
      - SUPERTABLE_REDIS_SENTINELS="host1:26379,host2:26379"
      - SUPERTABLE_REDIS_SENTINEL_MASTER="mymaster"
      - SUPERTABLE_REDIS_SENTINEL_PASSWORD (optional; defaults to SUPERTABLE_REDIS_PASSWORD; also used as fallback for SUPERTABLE_REDIS_PASSWORD in Sentinel mode)
    """
    host: str = field(init=False)
    port: int = field(init=False)
    db: int = field(init=False)
    timeout: float = field(init=False)
    username: Optional[str] = field(init=False)
    password: Optional[str] = field(init=False)
    use_ssl: bool = field(init=False)
    decode_responses: bool = field(default=False)

    # Sentinel-related
    is_sentinel: bool = field(init=False)
    sentinel_hosts: List[tuple] = field(init=False)
    sentinel_master: str = field(init=False)
    sentinel_password: Optional[str] = field(init=False)
    sentinel_strict: bool = field(init=False)

    def __post_init__(self):
        host = settings.SUPERTABLE_REDIS_HOST
        port = settings.SUPERTABLE_REDIS_PORT
        db = settings.SUPERTABLE_REDIS_DB
        timeout = float(settings.SUPERTABLE_REDIS_TIMEOUT)
        if timeout <= 0:
            raise ValueError("SUPERTABLE_REDIS_TIMEOUT must be greater than zero")
        username = settings.SUPERTABLE_REDIS_USERNAME or None
        password = settings.SUPERTABLE_REDIS_PASSWORD or None
        use_ssl = settings.SUPERTABLE_REDIS_SSL

        # Same reading of the URL as redis_infra, so the catalog and the
        # platform clients reach the same server.
        url = (settings.SUPERTABLE_REDIS_URL or "").strip()
        if url:
            u = urlparse(url)
            if u.scheme not in ("redis", "rediss"):
                raise ValueError(f"Unsupported Redis URL scheme: {u.scheme}")
            host = u.hostname or host
            port = u.port or port
            if u.path.strip("/"):
                try:
                    db = int(u.path.strip("/"))
                except ValueError:
                    pass
            # Percent-encoded: an access key may hold '/', which a URL cannot.
            if u.username:
                username = unquote(u.username)
            if u.password:
                password = unquote(u.password)
            use_ssl = u.scheme == "rediss"

        # All Redis data is JSON text — always decode responses to str.
        decode = True

        # Sentinel mode configuration
        is_sentinel = settings.SUPERTABLE_REDIS_SENTINEL
        sentinel_raw = settings.SUPERTABLE_REDIS_SENTINELS
        sentinels: List[tuple] = []
        if sentinel_raw:
            for part in sentinel_raw.split(","):
                part = part.strip()
                if not part:
                    continue
                try:
                    h, p = part.split(":")
                    sentinels.append((h.strip(), int(p)))
                except ValueError:
                    logger.warning(f"[redis-options] Invalid sentinel spec: {part}")

        sentinel_master = settings.SUPERTABLE_REDIS_SENTINEL_MASTER

        sentinel_password = settings.effective_redis_sentinel_password or None

        # In many deployments the Sentinel and Redis server share the same password.
        # Allow a single-password setup by reusing SUPERTABLE_REDIS_SENTINEL_PASSWORD
        # for Redis auth when SUPERTABLE_REDIS_PASSWORD is not set.
        if is_sentinel and password is None and sentinel_password:
            password = sentinel_password

        # An ACL login needs both; a username alone would fail AUTH.
        if username and not password:
            username = None

        # Never silently fall back to standalone Redis — fail loud in production.
        sentinel_strict = True

        object.__setattr__(self, "host", host)
        object.__setattr__(self, "port", port)
        object.__setattr__(self, "db", db)
        object.__setattr__(self, "timeout", timeout)
        object.__setattr__(self, "username", username)
        object.__setattr__(self, "password", password)
        object.__setattr__(self, "use_ssl", use_ssl)
        object.__setattr__(self, "decode_responses", decode)

        object.__setattr__(self, "is_sentinel", is_sentinel)
        object.__setattr__(self, "sentinel_hosts", sentinels)
        object.__setattr__(self, "sentinel_master", sentinel_master)
        object.__setattr__(self, "sentinel_password", sentinel_password)
        object.__setattr__(self, "sentinel_strict", sentinel_strict)


# Process-level cache: identical RedisOptions → identical client (and pool).
# Multiple writer/catalog instances share one ConnectionPool instead of each
# constructing a new redis.Redis (which would leak its own pool until GC).
_CLIENT_CACHE: Dict[Tuple[Any, ...], redis.Redis] = {}
_CLIENT_CACHE_LOCK = threading.Lock()


def _options_cache_key(opts: RedisOptions) -> Tuple[Any, ...]:
    return (
        opts.host,
        opts.port,
        opts.db,
        opts.timeout,
        opts.username,
        opts.password,
        opts.use_ssl,
        opts.is_sentinel,
        tuple(opts.sentinel_hosts),
        opts.sentinel_master,
        opts.sentinel_password,
        opts.sentinel_strict,
    )


def create_redis_client(options: Optional[RedisOptions] = None) -> redis.Redis:
    opts = options or RedisOptions()
    decode_responses = True

    cache_key = _options_cache_key(opts)
    cached = _CLIENT_CACHE.get(cache_key)
    if cached is not None:
        return cached

    with _CLIENT_CACHE_LOCK:
        cached = _CLIENT_CACHE.get(cache_key)
        if cached is not None:
            return cached
        client = _build_redis_client(opts, decode_responses)
        _CLIENT_CACHE[cache_key] = client
        return client


# What a server that has no password answers to AUTH: Redis 6 and later, and
# before that.
_NO_PASSWORD_SET = (
    "called without any password configured",
    "Client sent AUTH, but no password is set",
)


class _SentinelNode(redis.Redis):
    """The client of one Sentinel, which goes without a password if it has none.

    A Sentinel has no password unless it is given one of its own, and is sent
    the Redis password when no other is configured.  It then refuses the
    login, and with it the question for the master.  One that says so is
    connected to without a password from then on.
    """

    def sentinel_masters(self):
        try:
            return super().sentinel_masters()
        except redis.AuthenticationError as error:
            if not any(said in str(error) for said in _NO_PASSWORD_SET):
                raise
        pool = self.connection_pool
        settings_of_it = {**pool.connection_kwargs, "username": None, "password": None}
        logger.warning(
            f"[redis-connector] The Sentinel at {settings_of_it.get('host')}:{settings_of_it.get('port')} "
            "has no password: connecting to it without one"
        )
        self.connection_pool = redis.ConnectionPool(
            connection_class=pool.connection_class, max_connections=pool.max_connections, **settings_of_it)
        return super().sentinel_masters()


def sentinel_master_client(
        hosts: List[tuple], master: str, *, db: int, timeout: float,
        username: Optional[str], password: Optional[str], sentinel_password: Optional[str],
        use_ssl: bool, decode_responses: bool = True,
) -> redis.Redis:
    """The client of the master that the Sentinels at *hosts* name.

    The one place both client builders (here and in ``redis_infra``) make it.
    Nothing is sent yet: the master is looked up when a connection is made.
    *use_ssl* holds for the Sentinels and for the master, as a direct
    connection has it.  *username* is the user of the Redis servers and is
    not sent to the Sentinels, which have users of their own.
    """
    to_sentinels = {
        "socket_timeout": timeout,
        "socket_connect_timeout": timeout,
        "password": sentinel_password,
        "decode_responses": decode_responses,
        "ssl": use_ssl,
    }
    sentinel = Sentinel(
        hosts,
        sentinel_kwargs=to_sentinels,
        socket_timeout=timeout,
        socket_connect_timeout=timeout,
        password=password,
        decode_responses=decode_responses,
        ssl=use_ssl,
    )
    sentinel.sentinels = [_SentinelNode(host, port, **to_sentinels) for host, port in hosts]
    return sentinel.master_for(
        master,
        db=db,
        username=username,
        password=password,
        decode_responses=decode_responses,
        socket_timeout=timeout,
        socket_connect_timeout=timeout,
        ssl=use_ssl,
    )


def sentinel_tls_hint(use_ssl: bool) -> str:
    """What to look at when Sentinel cannot be reached over TLS."""
    if not use_ssl:
        return ""
    return (
        " (TLS is on, by SUPERTABLE_REDIS_SSL or a rediss:// URL: it is used for the Sentinels "
        "and for the master, so both need a TLS port and a certificate this host trusts)"
    )


def _build_redis_client(opts: RedisOptions, decode_responses: bool) -> redis.Redis:
    # Decide between standard Redis and Sentinel-based Redis
    if opts.is_sentinel and opts.sentinel_hosts:
        logger.debug(
            f"[redis-catalog] Using Redis Sentinel mode. master={opts.sentinel_master}, "
            f"sentinels={opts.sentinel_hosts}"
        )
        sentinel_client = sentinel_master_client(
            opts.sentinel_hosts,
            opts.sentinel_master,
            db=opts.db,
            timeout=opts.timeout,
            username=opts.username,
            password=opts.password,
            sentinel_password=opts.sentinel_password,
            use_ssl=opts.use_ssl,
            decode_responses=decode_responses,
        )

        # Fail-fast probe: in some deployments (e.g. standalone Redis without Sentinel),
        # redis-py will only raise on first command. We probe here so we can provide a
        # clearer error (or fall back to direct Redis if configured to do so).
        sentinel_err: Optional[BaseException] = None
        deadline = time.monotonic() + min(3.0, opts.timeout)
        while True:
            try:
                sentinel_client.ping()
                sentinel_err = None
                break
            except (MasterNotFoundError, redis.RedisError, OSError) as e:
                sentinel_err = e
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    break
                time.sleep(min(0.2, remaining))

        if sentinel_err is None:
            return sentinel_client

        if opts.sentinel_strict:
            logger.error(
                f"[redis-catalog] Sentinel unavailable (strict mode): {sentinel_err}"
                f"{sentinel_tls_hint(opts.use_ssl)}")
            raise sentinel_err

        logger.warning(
            "[redis-catalog] Sentinel unavailable; falling back to standard Redis. "
            f"master={opts.sentinel_master}, sentinels={opts.sentinel_hosts}, "
            f"fallback={opts.host}:{opts.port}/{opts.db}. err={sentinel_err}"
        )
        r = redis.Redis(
            host=opts.host,
            port=opts.port,
            db=opts.db,
            username=opts.username,
            password=opts.password,
            decode_responses=decode_responses,
            ssl=opts.use_ssl,
            socket_timeout=opts.timeout,
            socket_connect_timeout=opts.timeout,
        )
        try:
            r.ping()
        except (redis.RedisError, OSError) as e:
            logger.error(f"[redis-catalog] Standard Redis fallback ping failed: {e}")
            # Both Sentinel and the configured direct Redis fallback are unavailable.
            # Raise a single actionable error that includes both root causes.
            raise redis.ConnectionError(
                "Redis Sentinel is enabled but unavailable, and the configured direct Redis "
                "fallback is also unreachable. "
                f"sentinels={opts.sentinel_hosts}, master={opts.sentinel_master}, "
                f"fallback={opts.host}:{opts.port}/{opts.db}. "
                f"sentinel_err={sentinel_err!r}. fallback_err={e!r}. "
                "If you are running the app in Docker, do not use localhost—use the Redis "
                "service name (e.g. redis-master) or set SUPERTABLE_REDIS_URL accordingly. "
                "Also ensure your Sentinel containers are actually running Redis Sentinel "
                "(Bitnami uses a separate redis-sentinel image)."
            ) from e
        return r

    if opts.is_sentinel and not opts.sentinel_hosts:
        raise redis.ConnectionError(
            "SUPERTABLE_REDIS_SENTINEL=true requires at least one valid "
            "SUPERTABLE_REDIS_SENTINELS host:port entry"
        )
    logger.info(
        f"[redis-catalog] Using standard Redis mode. host={opts.host}, port={opts.port}, db={opts.db}"
    )
    client = redis.Redis(
        host=opts.host,
        port=opts.port,
        db=opts.db,
        username=opts.username,
        password=opts.password,
        decode_responses=decode_responses,
        ssl=opts.use_ssl,
        socket_timeout=opts.timeout,
        socket_connect_timeout=opts.timeout,
    )
    _reject_cluster_mode(client, opts)
    return client


class RedisClusterModeError(RuntimeError):
    """The Redis server runs in cluster mode, which SuperTable cannot use."""


def _reject_cluster_mode(client: redis.Redis, opts: RedisOptions) -> None:
    """Refuse a Redis that has cluster mode on, before anything is written.

    A cluster spreads keys over shards by hash slot. A plain client gets MOVED
    for every key on another shard, and the catalog's atomic updates (Lua
    scripts and MULTI/EXEC over several keys of one supertable) fail with
    CROSSSLOT, so roughly half of all operations would fail at random. Azure
    Managed Redis creates a database with the OSS clustering policy unless
    told otherwise.

    The probe runs on the client's own pool, so its connection is the one the
    first command reuses. If it fails for any other reason, that first
    command reports the problem, as it did before.
    """
    try:
        enabled = client.info("cluster").get("cluster_enabled")
    except Exception:
        return
    if str(enabled) == "1":
        raise RedisClusterModeError(
            f"Redis at {opts.host}:{opts.port} runs in cluster mode. SuperTable needs a "
            "non-clustered Redis: its catalog updates several keys atomically, which a "
            "cluster refuses when they hash to different slots. On Azure Managed Redis, "
            "create the database with --clustering-policy NoCluster (the clustering "
            "policy cannot be changed on an existing database)."
        )


def close_all_redis_clients() -> None:
    """Close every cached Redis client and disconnect its pool.

    Intended for clean process shutdown only.  After this call any subsequent
    create_redis_client() will rebuild fresh clients on demand.
    """
    with _CLIENT_CACHE_LOCK:
        clients = list(_CLIENT_CACHE.values())
        _CLIENT_CACHE.clear()

    for client in clients:
        try:
            pool = getattr(client, "connection_pool", None)
            if pool is not None:
                pool.disconnect()
        except Exception as e:
            logger.debug(f"[redis-connector] pool disconnect failed: {e}")
        try:
            close = getattr(client, "close", None)
            if callable(close):
                close()
        except Exception as e:
            logger.debug(f"[redis-connector] client close failed: {e}")


class RedisConnector:
    """Returns a process-shared Redis client based on RedisOptions.

    The underlying redis.Redis (and its ConnectionPool) is cached by the
    effective options inside create_redis_client, so repeated construction
    of RedisConnector / RedisCatalog / DataWriter / monitoring loggers does
    not allocate new pools or sockets.
    """

    def __init__(self, options: Optional[RedisOptions] = None):
        self.r = create_redis_client(options)
