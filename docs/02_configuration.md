# Configuration

The central configuration is the frozen `settings` instance in [config/settings.py](../supertable/config/settings.py). It is constructed when that module is imported. Set process environment variables before importing SuperTable.

## Load order and conversion

1. Import calls `find_dotenv(usecwd=True)` to discover a `.env` file from the current working-directory context.
2. If that file exists, `load_dotenv(..., override=False)` fills environment variables without replacing variables already present in the process.
3. `_build_settings()` reads the environment and constructs `Settings`.
4. Other modules import that shared instance. Changing the environment afterward does not rebuild it.

`DOTENV_PATH` is itself a setting; the loader does not use it to select the discovered `.env` file. Likewise, `load_defaults_from_env(env_file=None, prefer_system=True)` currently copies values from the existing settings instance: those arguments do not trigger a new file load or change precedence.

String helpers strip surrounding whitespace. Missing or empty values generally select the declared default; a whitespace-only string becomes empty after stripping. Invalid integers/floats fall back to defaults. Boolean values accept `1`, `true`, `yes`, `y`, `on` and `0`, `false`, `no`, `n`, `off`, case-insensitively; invalid values select the default. Numeric helpers do not generally validate positivity or ranges.

`SUPERTABLE_SUPER_META_CACHE_TTL_S` is special: only a positive float is retained; missing, invalid, zero, and negative values become `None`. `NO_COLOR` is true whenever the environment variable exists, including when its value is empty or `0`.

The loader uppercases `STORAGE_TYPE` and `SUPERTABLE_LOG_LEVEL`, and lowercases `SUPERTABLE_AUTH_MODE` and `SUPERTABLE_LOG_FORMAT`. Two aliases are read only when their primary values are empty:

| Primary setting | Alias |
| --- | --- |
| `SUPERTABLE_SUPERUSER_TOKEN` | `SUPERTABLE_SUPERTOKEN` |
| `SUPERTABLE_MCP_TOKEN` | `SUPERTABLE_MCP_AUTH_TOKEN` |

Constructing `Settings()` directly returns dataclass defaults and does not read the environment. The imported `settings` object is the environment-derived instance. One observable difference is `SUPERTABLE_API_HOST`: the dataclass default is empty, while `_build_settings()` supplies `0.0.0.0`.

## Start with local data and a direct Redis connection

```dotenv
SUPERTABLE_HOME=/var/lib/supertable
SUPERTABLE_ORGANIZATION=acme
STORAGE_TYPE=LOCAL
SUPERTABLE_REDIS_HOST=localhost
SUPERTABLE_REDIS_PORT=6379
SUPERTABLE_REDIS_DB=0
```

Local storage still uses Redis for metadata, locks, and access-control records. The organization is also passed explicitly to many library constructors. Authentication and role administration are described in [RBAC](11_rbac.md).

For an S3-compatible backend:

```dotenv
STORAGE_TYPE=S3
STORAGE_BUCKET=analytics
STORAGE_REGION=us-east-1
STORAGE_ENDPOINT_URL=https://objects.example.net
STORAGE_FORCE_PATH_STYLE=true
SUPERTABLE_PREFIX=warehouse
```

For Azure Storage with Azure Managed Redis:

```dotenv
STORAGE_TYPE=AZURE
AZURE_STORAGE_CONNECTION_STRING="DefaultEndpointsProtocol=https;AccountName=acmedata;AccountKey=<key>;EndpointSuffix=core.windows.net"
STORAGE_BUCKET=supertable
SUPERTABLE_REDIS_HOST=acme-redis.westeurope.redis.azure.net
SUPERTABLE_REDIS_PORT=10000
SUPERTABLE_REDIS_SSL=true
SUPERTABLE_REDIS_PASSWORD=<access key>
SUPERTABLE_REDIS_DB=0
```

The container is created on first use if it does not exist. Accounts with a hierarchical namespace (Data Lake Gen2) work as well as flat ones. Azure Managed Redis accepts only TLS, on port 10000, and has only database 0. Its database must use the `NoCluster` clustering policy, which can be chosen only when the database is created; see the Redis section below.

Supply storage credentials through the backend's supported environment settings or provider credential mechanism. These examples select data access; they do not create application users or start servers. Backend-specific construction and credential precedence are in [storage](04_storage.md).

## Application home

[homedir.py](../supertable/config/homedir.py) expands `~`, makes `SUPERTABLE_HOME` absolute, creates the directory, and tests it by creating a temporary file. If it is not writable, it tries `<system-temp>/supertable`. If neither path is writable, it raises `RuntimeError`.

The resolved path is cached. Importing the module changes the process working directory to that path. Relative LOCAL data paths use the configured storage root even after a later directory change. When the configured application home is unavailable, the default LOCAL backend refuses relative mutations. `get_app_home()` returns the cached path. `change_to_app_home(path)` changes the directory and logs a failure.

`SUPERTABLE_PREFIX` is an object-storage base prefix. Slashes around it do not count; one with an empty or `.` part inside is refused (see [storage](04_storage.md#paths-and-physical-layout)). Redis prefixes are fixed constants, independent of this setting.

## Redis settings that the main catalog consumes

[RedisConnector](../supertable/redis_connector.py) uses `SUPERTABLE_REDIS_HOST`, `PORT`, `DB`, `USERNAME`, `PASSWORD`, `SSL`, `URL`, and the Sentinel enablement/hosts/master/password settings. Its `RedisOptions` forces decoded responses and strict Sentinel discovery.

`SUPERTABLE_REDIS_URL` (`redis://` or `rediss://`) overrides the host, port, database, username, and password it contains, and its scheme decides TLS. Percent-encode characters such as `/` in a password, as an Azure access key may contain. A username without a password is dropped. The platform client in [redis_infra](../supertable/redis_infra.py) reads these settings the same way. The main connector does not consume `SUPERTABLE_REFLECTION_REDIS_URL`. It always works in strict mode: no Sentinel, no client. `SUPERTABLE_REDIS_SENTINEL_STRICT` is read by `redis_infra` alone, see below. The settings object's `effective_redis_url` property prefers the reflection URL and then the Redis URL, but that property is not used by this connector.

The direct client refuses a server in cluster mode with `RedisClusterModeError` when it is built. The catalog updates several keys of a supertable atomically, and a cluster refuses that when the keys hash to different slots. Azure Managed Redis creates databases with the OSS clustering policy unless told otherwise; create the database with `--clustering-policy NoCluster` instead.

Sentinel hosts are comma-separated `host:port` entries; malformed entries are skipped. Sentinels are sent `SUPERTABLE_REDIS_SENTINEL_PASSWORD`, or the Redis password when it is empty. A Sentinel that answers that it has no password is connected to without one, with a warning in the log. If Sentinel is enabled and only a Sentinel password is supplied, it is also used for the Redis master. `SUPERTABLE_REDIS_USERNAME` is the user of the Redis servers and is not sent to the Sentinels. Enabling Sentinel without any valid hosts raises `redis.ConnectionError`. `SUPERTABLE_REDIS_TIMEOUT=5` sets both connect and socket-read timeouts in seconds for direct clients, Sentinel discovery, and Sentinel master connections; values must be positive.

TLS (`SUPERTABLE_REDIS_SSL=true` or a `rediss://` URL) holds for every connection: to a direct server, to the Sentinels and to the master they name. With Sentinel, all of them need a TLS port, and the Sentinels must announce the master's TLS port. Up to 3.5.9 the setting was ignored with Sentinel on and everything went in clear; an installation that has it on while its Sentinels listen on plain ports only no longer connects, and has to set `SUPERTABLE_REDIS_SSL=false` (or `redis://`) to stay on plain ports. The servers' certificates are checked against the certificate authorities of the system; for an authority of your own, add it there or name its file in the environment variable `SSL_CERT_FILE`.

When the Sentinels do not answer for about three seconds, the main connector raises. `redis_infra`, which builds the client of the platform layer and the audit log when it is imported, logs an error and keeps its Sentinel client: calls fail until the Sentinels answer and work from then on. With `SUPERTABLE_REDIS_SENTINEL_STRICT=true` the import raises instead. Neither goes to `SUPERTABLE_REDIS_HOST` in place of the master.

`SUPERTABLE_REDIS_WAIT_REPLICAS` makes a write wait until that many replicas have its commit. The default is 0. That setting, and how Redis itself has to be configured in production, are described in [what Redis has to keep](05_redis_catalog.md#what-redis-has-to-keep).

## Runtime overrides

The [engine configuration resolver](../supertable/engine/engine_config.py) resolves stored Redis configuration first, then the current process environment, then built-in defaults. This resolver reads the environment at call time, unlike the central settings instance. It resolves shared routing thresholds plus per-engine DuckDB settings. `resolve_engine_config_provenance()` reports each value's source.

Memory strings support positive decimal values with optional `KB`, `MB`, `GB`, `TB`, or their `iB` forms, case-insensitively. Bare positive numbers are interpreted as GB. Invalid values select the caller's fallback. Nonpositive resolved thread counts and HTTP timeouts become `None`.

`DataWriter.configure_table()` stores positive `max_memory_chunk_size`, `max_overlapping_files`, and `max_tombstone_rows` overrides in Redis. Writer objects cache loaded table settings. The mutable `default` object in [config/defaults.py](../supertable/config/defaults.py) contains the core write thresholds, timing, log level, and storage type. Its `update_default(**kwargs)` updates known attributes and ignores unknown names; it does not update the frozen settings instance. Current writer lock calls use explicit 30-second leases and 60-second acquisition timeouts, independently of changes to the similarly named default fields.

See [writer](06_data_writer.md), [query engines](09_query_engine.md), and [reader](10_data_reader.md) for how these values are applied.

## Complete settings registry

The tables below list every central `Settings` field with its value from `_build_settings()` when no corresponding environment value is supplied. Empty means an empty string; `None` means no optional value. Sizes ending in `_BYTES` and `MAX_MEMORY_CHUNK_SIZE` are bytes; `_SEC`/`_S` and timeout fields use seconds unless the consumer explicitly documents otherwise.

These are declarations, not a guarantee that every field is consumed by every service. Backend and connector behavior above takes precedence over assumptions based on a setting's name. Service-facing fields are included because they are present in the current Python configuration class; server startup and endpoint behavior are outside this registry.

### Application and write defaults

| Setting | Type | Default |
| --- | --- | --- |
| `SUPERTABLE_HOME` | `str` | `~/supertable` |
| `SUPERTABLE_ORGANIZATION` | `str` | `empty` |
| `SUPERTABLE_PREFIX` | `str` | `empty` |
| `DOTENV_PATH` | `str` | `.env` |
| `MAX_MEMORY_CHUNK_SIZE` | `int` | `16777216` |
| `MAX_OVERLAPPING_FILES` | `int` | `100` |
| `MAX_TOMBSTONE_ROWS` | `int` | `1000000` |
| `DEFAULT_TIMEOUT_SEC` | `int` | `60` |
| `DEFAULT_LOCK_DURATION_SEC` | `int` | `30` |
| `IS_SHOW_TIMING` | `bool` | `true` |

### Storage backends

| Setting | Type | Default |
| --- | --- | --- |
| `STORAGE_TYPE` | `str` | `LOCAL` |
| `STORAGE_BUCKET` | `str` | `supertable` |
| `STORAGE_REGION` | `str` | `us-east-1` |
| `STORAGE_ENDPOINT_URL` | `str` | `empty` |
| `STORAGE_ACCESS_KEY` | `str` | `empty` |
| `STORAGE_SECRET_KEY` | `str` | `empty` |
| `STORAGE_SESSION_TOKEN` | `str` | `empty` |
| `STORAGE_FORCE_PATH_STYLE` | `bool` | `true` |
| `STORAGE_USE_SSL` | `bool` | `empty` (as the endpoint says) |
| `AZURE_STORAGE_ACCOUNT` | `str` | `empty` |
| `AZURE_CONTAINER` | `str` | `empty` |
| `AZURE_BLOB_ENDPOINT` | `str` | `empty` |
| `AZURE_STORAGE_CONNECTION_STRING` | `str` | `empty` |
| `AZURE_STORAGE_KEY` | `str` | `empty` |
| `AZURE_SAS_TOKEN` | `str` | `empty` |
| `GCS_BUCKET` | `str` | `empty` |
| `GOOGLE_APPLICATION_CREDENTIALS` | `str` | `empty` |
| `GCP_SA_JSON` | `str` | `empty` |
| `GCP_PROJECT` | `str` | `empty` |

### DuckDB and engine routing

| Setting | Type | Default |
| --- | --- | --- |
| `SUPERTABLE_DUCKDB_MEMORY_LIMIT` | `str` | `1GB` |
| `SUPERTABLE_DUCKDB_THREADS` | `str` | `empty` |
| `SUPERTABLE_DUCKDB_IO_MULTIPLIER` | `int` | `3` |
| `SUPERTABLE_DUCKDB_HTTP_TIMEOUT` | `str` | `empty` |
| `SUPERTABLE_DUCKDB_HTTP_METADATA_CACHE` | `bool` | `true` |
| `SUPERTABLE_DUCKDB_EXTERNAL_CACHE_SIZE` | `str` | `5GB` |
| `SUPERTABLE_DUCKDB_EXTERNAL_CACHE_DIR` | `str` | `empty` |
| `SUPERTABLE_DUCKDB_MATERIALIZE` | `str` | `view` |
| `SUPERTABLE_DUCKDB_PRESIGNED` | `bool` | `false` |
| `SUPERTABLE_DUCKDB_USE_HTTPFS` | `bool` | `false` |
| `SUPERTABLE_DUCKDB_ALLOW_EXTENSION_DOWNLOAD` | `bool` | `false` |
| `SUPERTABLE_DUCKDB_FILE_ACCESS_LOCK` | `bool` | `true` |
| `SUPERTABLE_DUCKDB_FILE_ACCESS_DIRECTORIES` | `str` | `empty` |
| `SUPERTABLE_DUCKDB_WRITE_PROBE` | `bool` | `false` |
| `SUPERTABLE_MIRROR_LIVE_ROWS` | `bool` | `true` |
| `SUPERTABLE_MIRROR_CAST_MAX_BYTES` | `int` | `268435456` |
| `SUPERTABLE_RAISE_ON_OUTPUT_FAILURE` | `bool` | `false` |
| `SUPERTABLE_DUCKDB_TOMBSTONE_CACHE_MAX_PER_TABLE` | `int` | `8` |
| `SUPERTABLE_DUCKDB_TOMBSTONE_CACHE_TTL_SEC` | `int` | `300` |
| `SUPERTABLE_DUCKDB_TOMBSTONE_CACHE_INCREMENTAL` | `bool` | `true` |
| `SUPERTABLE_DUCKDB_VIEW_CACHE_MAX` | `int` | `64` |
| `SUPERTABLE_DUCKDB_VIEW_CACHE_MAX_CHARS` | `int` | `4194304` |
| `SUPERTABLE_DUCKDB_VIEW_CACHE_TTL_SEC` | `int` | `300` |
| `SUPERTABLE_DUCKDB_POOL_ENABLED` | `bool` | `true` |
| `SUPERTABLE_DUCKDB_POOL_MAX` | `int` | `4` |
| `SUPERTABLE_DUCKDB_POOL_TTL_SEC` | `int` | `300` |
| `SUPERTABLE_DUCKDB_ALLOW_CRASHING_CALLS` | `bool` | `false` |
| `SUPERTABLE_DEBUG_TIMINGS` | `bool` | `false` |
| `SUPERTABLE_DUCKDB_CA_CERT_FILE` | `str` | `empty` |
| `SUPERTABLE_DUCKDB_TEXT_COLLATION` | `str` | `nocase` |
| `SUPERTABLE_ENGINE_LITE_MAX_BYTES` | `int` | `104857600` |
| `SUPERTABLE_ENGINE_SPARK_MIN_BYTES` | `int` | `0` |
| `SUPERTABLE_ENGINE_FRESHNESS_SEC` | `int` | `300` |
| `SUPERTABLE_DEFAULT_ENGINE` | `str` | `AUTO` |
| `SUPERTABLE_RBAC_STRICT_FILTERS` | `bool` | `true` |
| `SUPERTABLE_RBAC_REFUSE_HIDDEN_NAMES` | `bool` | `true` |
| `SUPERTABLE_SPARK_QUERY_TIMEOUT` | `int` | `300` |
| `SUPERTABLE_SPARK_STATEMENT_TIMEOUT` | `int` | `120` |
| `SUPERTABLE_SPARK_CONNECT_TIMEOUT` | `int` | `30` |
| `SUPERTABLE_SPARK_PRESIGNED` | `bool` | `false` |
| `SUPERTABLE_SPARK_PROBE_TIMEOUT` | `int` | `5` |
| `SUPERTABLE_SPARK_PROBE_RETRY_SEC` | `int` | `30` |
| `SUPERTABLE_SPARK_SESSION_IDLE_SEC` | `int` | `180` |
| `SUPERTABLE_SPARK_PROVEN_SQL_ONLY` | `bool` | `true` |
| `SUPERTABLE_SPARK_SEND_S3_OPTIONS` | `bool` | `false` |

### Redis

| Setting | Type | Default |
| --- | --- | --- |
| `SUPERTABLE_REDIS_URL` | `str` | `empty` |
| `SUPERTABLE_REDIS_HOST` | `str` | `localhost` |
| `SUPERTABLE_REDIS_PORT` | `int` | `6379` |
| `SUPERTABLE_REDIS_DB` | `int` | `0` |
| `SUPERTABLE_REDIS_TIMEOUT` | `float` | `5.0` |
| `SUPERTABLE_REDIS_PASSWORD` | `str` | `empty` |
| `SUPERTABLE_REDIS_USERNAME` | `str` | `empty` |
| `SUPERTABLE_REDIS_SSL` | `bool` | `false` |
| `SUPERTABLE_REDIS_SENTINEL` | `bool` | `false` |
| `SUPERTABLE_REDIS_SENTINELS` | `str` | `empty` |
| `SUPERTABLE_REDIS_SENTINEL_MASTER` | `str` | `mymaster` |
| `SUPERTABLE_REDIS_SENTINEL_PASSWORD` | `str` | `empty` |
| `SUPERTABLE_REDIS_SENTINEL_STRICT` | `str` | `empty` |
| `SUPERTABLE_REFLECTION_REDIS_URL` | `str` | `empty` |
| `SUPERTABLE_REDIS_WAIT_REPLICAS` | `int` | `0` |
| `SUPERTABLE_REDIS_WAIT_REPLICAS_TIMEOUT_MS` | `int` | `1000` |

### API and authentication

| Setting | Type | Default |
| --- | --- | --- |
| `SUPERTABLE_API_HOST` | `str` | `0.0.0.0` |
| `SUPERTABLE_API_PORT` | `int` | `8051` |
| `UVICORN_RELOAD` | `bool` | `false` |
| `SUPERTABLE_PROXY_TIMEOUT` | `float` | `60.0` |
| `SUPERTABLE_AUTH_MODE` | `str` | `api_key` |
| `SUPERTABLE_AUTH_HEADER_NAME` | `str` | `X-API-Key` |
| `SUPERTABLE_API_KEY` | `str` | `empty` |
| `SUPERTABLE_BEARER_TOKEN` | `str` | `empty` |
| `SUPERTABLE_SUPERUSER_TOKEN` | `str` | `empty` |
| `SUPERTABLE_SESSION_SECRET` | `str` | `empty` |
| `SUPERTABLE_ROLE` | `str` | `empty` |
| `SUPERTABLE_LOGIN_MASK` | `int` | `1` |
| `SECURE_COOKIES` | `bool` | `false` |

### MCP, limits, and test configuration

| Setting | Type | Default |
| --- | --- | --- |
| `SUPERTABLE_MCP_TOKEN` | `str` | `empty` |
| `SUPERTABLE_MCP_PORT` | `int` | `8000` |
| `SUPERTABLE_DEFAULT_LIMIT` | `int` | `200` |
| `SUPERTABLE_MAX_LIMIT` | `int` | `5000` |
| `SUPERTABLE_DEFAULT_QUERY_TIMEOUT_SEC` | `float` | `60.0` |
| `SUPERTABLE_MAX_CONCURRENCY` | `int` | `6` |
| `MCP_SERVER_PATH` | `str` | `mcp_server.py` |
| `MCP_WIRE` | `str` | `ndjson` |
| `SUPERTABLE_ALLOWED_HOSTS` | `str` | `*` |
| `SUPERTABLE_MCP_WEB_HOST` | `str` | `0.0.0.0` |
| `SUPERTABLE_MCP_WEB_PORT` | `int` | `8099` |
| `SUPERTABLE_MCP_WEB_DISABLE_SUBPROCESS` | `bool` | `false` |
| `SUPERTABLE_MCP_HTTP_TOKEN` | `str` | `empty` |
| `FORWARDED_ALLOW_IPS` | `str` | `*` |
| `SUPERTABLE_TEST_ORG` | `str` | `empty` |
| `SUPERTABLE_TEST_SUPER` | `str` | `empty` |
| `SUPERTABLE_TEST_ENGINE` | `str` | `empty` |
| `SUPERTABLE_TEST_TIMEOUT_SEC` | `float` | `0.0` |
| `XDG_CONFIG_HOME` | `str` | `~/.config (expanded home path)` |

### UI and OData

| Setting | Type | Default |
| --- | --- | --- |
| `SUPERTABLE_UI_HOST` | `str` | `0.0.0.0` |
| `SUPERTABLE_UI_PORT` | `int` | `8050` |
| `SUPERTABLE_STATIC_DIR` | `str` | `empty` |
| `SUPERTABLE_ODATA_BASE_URL` | `str` | `/api/v1/reflection` |
| `SUPERTABLE_ODATA_HOST` | `str` | `0.0.0.0` |
| `SUPERTABLE_ODATA_PORT` | `int` | `8052` |
| `SUPERTABLE_ODATA_ALLOW_ROWS_WITHOUT_ID` | `bool` | `false` |
| `SUPERTABLE_REFLECTION_STATE_DIR` | `str` | `/tmp/supertable_reflection` |
| `TEMPLATES_DIR` | `str` | `empty` |

### Logging, monitoring, and service limits

| Setting | Type | Default |
| --- | --- | --- |
| `SUPERTABLE_LOG_LEVEL` | `str` | `INFO` |
| `SUPERTABLE_LOG_FORMAT` | `str` | `json` |
| `SUPERTABLE_LOG_FILE` | `str` | `empty` |
| `SUPERTABLE_LOG_COLOR` | `str` | `empty` |
| `SUPERTABLE_CORRELATION_HEADER` | `str` | `X-Correlation-ID` |
| `NO_COLOR` | `bool` | `false` |
| `SUPERTABLE_MONITORING_ENABLED` | `bool` | `true` |
| `SUPERTABLE_MONITOR_CACHE_MAX` | `int` | `256` |
| `SUPERTABLE_API_RATE_LIMIT_ENABLED` | `bool` | `false` |
| `SUPERTABLE_API_RATE_LIMIT_RPM` | `int` | `300` |
| `SUPERTABLE_NOTEBOOK_PORT` | `int` | `8010` |

### Read caches and streaming

| Setting | Type | Default |
| --- | --- | --- |
| `SUPERTABLE_SUPER_META_CACHE_TTL_S` | `Optional[float]` | `None` |
| `SUPERTABLE_STATS_CACHE_MAX_TABLES` | `int` | `64` |
| `SUPERTABLE_KEY_VALUES_CACHE_MAX_BYTES` | `int` | `33554432` |
| `SUPERTABLE_WRITE_READ_AHEAD_THREADS` | `int` | `0` |
| `SUPERTABLE_REFUSE_UNKNOWN_KEY_COLUMNS` | `bool` | `true` |
| `SUPERTABLE_TOMBSTONE_MAX_PARTS` | `int` | `100` |
| `SUPERTABLE_STREAM_BATCH_ROWS` | `int` | `65536` |
| `SUPERTABLE_STREAM_CHUNK_BYTES` | `int` | `33554432` |
| `SUPERTABLE_STREAM_MAX_AHEAD_CHUNKS` | `int` | `0` |
| `SUPERTABLE_STREAM_MAX_SPILL_BYTES` | `int` | `0` |
| `SUPERTABLE_STREAM_DEADLINE_SEC` | `int` | `3600` |
| `SUPERTABLE_STREAM_JOB_TTL_SEC` | `int` | `3600` |
| `SUPERTABLE_STREAM_MAX_CONCURRENT_JOBS` | `int` | `4` |
| `SUPERTABLE_STREAM_ALLOW_PARTIAL` | `bool` | `false` |
| `SUPERTABLE_TOMBSTONE_CACHE_MAX_TABLES` | `int` | `64` |
| `SUPERTABLE_READ_PRUNING_ENABLED` | `bool` | `true` |
| `SUPERTABLE_READ_PROJECTION_SIZING_ENABLED` | `bool` | `true` |
| `SUPERTABLE_READ_FILE_ORDER_ENABLED` | `bool` | `true` |
| `SUPERTABLE_WRITE_TYPE_CHECK_ENABLED` | `bool` | `true` |

### Audit and sharing

| Setting | Type | Default |
| --- | --- | --- |
| `SUPERTABLE_AUDIT_ENABLED` | `bool` | `false` |
| `SUPERTABLE_AUDIT_RETENTION_DAYS` | `int` | `2555` |
| `SUPERTABLE_AUDIT_BATCH_SIZE` | `int` | `1000` |
| `SUPERTABLE_AUDIT_FLUSH_INTERVAL_SEC` | `int` | `60` |
| `SUPERTABLE_AUDIT_REDIS_STREAM_TTL_HOURS` | `int` | `24` |
| `SUPERTABLE_AUDIT_REDIS_STREAM_MAXLEN` | `int` | `100000` |
| `SUPERTABLE_AUDIT_HASH_CHAIN` | `bool` | `true` |
| `SUPERTABLE_AUDIT_LOG_QUERIES` | `bool` | `true` |
| `SUPERTABLE_AUDIT_LOG_READS` | `bool` | `true` |
| `SUPERTABLE_AUDIT_ALERT_WEBHOOK` | `str` | `empty` |
| `SUPERTABLE_AUDIT_LEGAL_HOLD` | `bool` | `false` |
| `SUPERTABLE_AUDIT_FERNET_KEY` | `str` | `empty` |
| `SUPERTABLE_AUDIT_PROOF_KEY` | `str` | `empty` |
| `SUPERTABLE_AUDIT_SIEM_ENABLED` | `bool` | `true` |
| `SUPERTABLE_AUDIT_SIEM_MAX_CONSUMERS` | `int` | `10` |
| `SUPERTABLE_AUDIT_EXPORT_ALLOW_INCOMPLETE` | `bool` | `false` |
| `SUPERTABLE_SHARE_PRESIGN_TTL` | `int` | `14400` |
| `SUPERTABLE_SHARE_REFRESH_BUFFER` | `int` | `600` |
| `SUPERTABLE_LINKED_SHARE_WRITES` | `bool` | `false` |

## Consumer-specific details

- `STORAGE_USE_SSL` decides only how DuckDB reads an S3 or MinIO store. The storage clients, which write, always go by the endpoint. Leave it unset and DuckDB does the same: an `http://` endpoint is read in clear, an `https://` endpoint, one without a scheme, and AWS (no endpoint) over TLS. A value set here wins, and one that contradicts the endpoint is logged as a warning when a connection is configured. `false` with an https store sends the session token and the data over the network in clear. Up to 3.5.9 that was the default.
- `SUPERTABLE_DUCKDB_CA_CERT_FILE` names a PEM file of the certificate authorities DuckDB trusts when it reads an https store, in place of the system's. A store whose certificate comes from an authority of your own needs it, for DuckDB reads none of the variables the storage clients do. Left empty, it is the file those variables name: `AWS_CA_BUNDLE`, else `REQUESTS_CA_BUNDLE`, with `STORAGE_TYPE=S3`, and `SSL_CERT_FILE` with `MINIO`. A named file that does not exist is an error on the first read.
- Azure's effective container selects `STORAGE_BUCKET` before `AZURE_CONTAINER`. The ordinary loader gives `STORAGE_BUCKET` a nonempty `supertable` default. GCS's effective bucket selects `GCS_BUCKET` first.
- `SUPERTABLE_DUCKDB_ALLOW_EXTENSION_DOWNLOAD=false` prevents the configured HTTPFS loader from installing an extension when loading it fails; it can still load an already installed extension.
- `SUPERTABLE_DUCKDB_FILE_ACCESS_LOCK=true` confines the DuckDB read connection to the application home, its spill directory and the URL schemes storage keys resolve to; [Query engine](09_query_engine.md) lists them. It needs DuckDB 1.2 or later, and a read fails rather than run unlocked when the lock cannot be set. With the lock on, `httpfs` is loaded on a connection's first query when the storage is an object store, because no extension can be loaded afterwards.
- `SUPERTABLE_DUCKDB_FILE_ACCESS_DIRECTORIES` names further directories for the locked connection, separated by `os.pathsep` (`:` on POSIX and `;` on Windows). Use it for additional LOCAL roots and absolute snapshot paths outside `SUPERTABLE_HOME`. A directory named here can be written as well as read by a query that got past the read gate.
- `SUPERTABLE_DUCKDB_VIEW_CACHE_MAX` is how many views over local files a read connection keeps between queries (each database of the read pool has its own connection), `SUPERTABLE_DUCKDB_VIEW_CACHE_MAX_CHARS` how long their SELECT texts may be together, and `SUPERTABLE_DUCKDB_VIEW_CACHE_TTL_SEC` how long a kept view may go unread before it can be dropped; [Query engine](09_query_engine.md) says which views are kept and when one goes. A kept view takes about six times its text in memory, 0.7 KiB for every file it names: the default of 4,194,304 characters is about 24 MiB a connection. With `0` for the count or the time, every query creates its views and drops them when it ends. Views over object-store URLs are never kept.
- `SUPERTABLE_DUCKDB_POOL_ENABLED`, `SUPERTABLE_DUCKDB_POOL_MAX` and `SUPERTABLE_DUCKDB_POOL_TTL_SEC` govern the [read pools](09_query_engine.md#the-pool-of-databases). Ordinary reads, guarded DATE reads and guarded first-rows reads use separate pools. A positive maximum N allows up to N databases **in each pool**. With N set to 1, the pools together can hold three databases. Further reads in a full pool share a database. The default is four databases per pool; zero explicitly leaves a pool uncapped. Idle expiry keeps the first database of each pool. With pooling disabled, databases belong to reader threads.
- `SUPERTABLE_DUCKDB_MEMORY_LIMIT` and `SUPERTABLE_DUCKDB_THREADS` apply per database. Budget for up to 3N sets of these resources with all pools active, plus private databases, such as the one of a query that has to run with a DuckDB optimizer switched off. The pool setting gives no process-wide memory bound.
- `SUPERTABLE_DUCKDB_TEXT_COLLATION` is how DuckDB compares text in queries, `nocase` or `binary`; [Query engine](09_query_engine.md) says what differs. The row filters of roles and shares compare text exactly under both.
- `SUPERTABLE_RBAC_STRICT_FILTERS=false` applies a role's row filter without the parts that are not understood, and `SUPERTABLE_RBAC_REFUSE_HIDDEN_NAMES=false` lets another table answer the bare name of a column the role may not see, both as releases before did; see [Roles](11_rbac.md).
- `SUPERTABLE_DUCKDB_MEMORY_LIMIT` does not count the text and the lists a function makes while a query runs: `repeat('x', 300000000)` over a few rows takes the process past the limit by gigabytes, and nothing in DuckDB stops it. Give a server that runs SQL of people you do not trust a memory limit of its own (a container limit) and a restart policy.
- `SUPERTABLE_DUCKDB_ALLOW_CRASHING_CALLS` admits the calls DuckDB can crash on, which the [read gate](09_query_engine.md) refuses. A crash ends the whole server process, so leave it false where users write their own SQL.
- `SUPERTABLE_DUCKDB_WRITE_PROBE` enables DuckDB pushdown for overwrite/delete candidate matching: it reads key/version/row-ID columns and uses Parquet bounds where the comparison is sound. Its default is false, which selects the projected Polars fallback.
- `SUPERTABLE_MIRROR_LIVE_ROWS` decides what the mirrors of a table with a deletion vector are copied from; see [Mirroring](13_mirroring.md). On, a mirror holds the rows a read of the table returns: every data file a delete or an upsert took rows out of is written once more without them, by that write and under the table's lock, which is what a mirror then costs a table whose rows are replaced. Off, the mirrors are copies of the table's files as they are and show every deleted and replaced row until a compaction drains the vector.
- `SUPERTABLE_WRITE_TYPE_CHECK_ENABLED` compares the columns of a write with the types the table's files hold: a column is stored in the table's type where every value fits it, and a write that would change what stored values are read as, or make the table unreadable, is refused; see [Column types](06_data_writer.md#column-types). `false` takes every frame as it is, as releases before did.
- `SUPERTABLE_MIRROR_CAST_MAX_BYTES` is how many bytes of data files one mirror step may write again to give a column one type in a Delta or an Iceberg mirror; see [the columns of a mirror](13_mirroring.md#the-columns-of-a-delta-or-iceberg-mirror). It is done under the table's lock, once for a file and a mirror. A file counts as at least 1 MiB, for a small one takes nearly as long to write again. A column that would take more is left out of that mirror, and the write's output status names it. `0` switches it off.
- `SUPERTABLE_RAISE_ON_OUTPUT_FAILURE` decides what `write()` and `compact()` do when the rows are committed and the schema record or a mirror could not be brought up to date. Off, they return and `DataWriter.last_output_status` says so. On, they raise `SecondaryOutputError` after the metric, the audit event and the quality trigger. A caller that answers an error by writing again stores the rows twice, so switch it on only where the caller asks `commit_outcome(error)` first.
- `SUPERTABLE_KEY_VALUES_CACHE_MAX_BYTES` bounds the key values of small data files that a writing process keeps so that an upsert or delete need not read a small file holding none of its keys; see [Data writer](06_data_writer.md). The least recently used files are dropped first. `0` keeps nothing and switches the test off.
- `SUPERTABLE_WRITE_READ_AHEAD_THREADS` is how many of the data files an upsert or delete could not rule out are read at a time; see [Data writer](06_data_writer.md). `0` chooses by the storage: 2 on `LOCAL`, and one file after another on an object store. `1` reads one file after another, as releases before it did. Larger values are taken up to 8, the number of reading threads a process keeps. A value that is not a whole number reads one file after another. Whatever the value, a write reads ahead only while no other write of the process is reading its own candidate files. On an object store several files at a time is where the time is, and it is not chosen for you: a write then asks the store for that many files at once, so set it where the store has the room. A candidate file named by the current snapshot that cannot be read aborts the write; it is not treated as empty or absent.
- `SUPERTABLE_REFUSE_UNKNOWN_KEY_COLUMNS` refuses a delete keyed on a column the table does not have, and an upsert whose NULL key in such a column would replace rows it does not name; see [Data writer](06_data_writer.md). It also refuses a delete whose `newer_than` column the table does not have. `false` lets them through: such a key matches no row, and without the version column the rows the keys name are deleted.
- `SUPERTABLE_SUPER_META_CACHE_TTL_S=None` resolves to a one-second metadata cache TTL in `MetaReader`. A cached result is reused only while both its root version matches and its expiry has not passed. The ordinary environment loader maps zero and negative values back to `None`, so those values also select the one-second fallback.
- `SUPERTABLE_STREAM_MAX_AHEAD_CHUNKS=0` and `SUPERTABLE_STREAM_MAX_SPILL_BYTES=0` disable their respective producer limits in the streaming runner. `SUPERTABLE_STREAM_MAX_CONCURRENT_JOBS=4` sets the shared worker count; at most 16 running/queued jobs are admitted, and saturation returns a job in the `failed` state with a capacity error.
- `SUPERTABLE_ODATA_ALLOW_ROWS_WITHOUT_ID=true` keys a table for OData although it has rows without a row ID, as before: its feed is served, and leaves those rows out; see the [Python SDK guide](15_python_sdk.md#inspect-metadata-and-snapshots).
- `SUPERTABLE_STREAM_ALLOW_PARTIAL=true` lets `iter_job_batches` end without an error on a job that was cancelled, expired or lost its record, as it did before; see [ingestion](07_ingestion.md#4-stream-sql-results-through-stored-jobs). By default such a job raises `JobIncomplete`.
- `SUPERTABLE_AUDIT_REDIS_STREAM_TTL_HOURS` controls age-based stream trimming; it is not a Redis key expiry attached to the entire stream. Audit configuration can also be overridden per organization in Redis.
- `SUPERTABLE_LOG_LEVEL` is validated against `DEBUG`, `INFO`, `WARNING`, `ERROR`, and `CRITICAL` when constructing the mutable defaults; invalid values fall back to `INFO`.
- The production JSON formatter, text formatter, and default color formatter apply the central diagnostic redactor to messages and exception text. This covers credential-shaped fields, signatures, bearer tokens, URL userinfo, and bounded diagnostic output; application code should still avoid logging secrets deliberately.

See [audit](12_audit.md), [monitoring](14_monitoring.md), and [Redis layout](16_redis_layout.md) for the persisted runtime settings and state associated with these controls.
