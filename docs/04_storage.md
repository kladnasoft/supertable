# Storage

SuperTable stores Parquet data and JSON snapshots through `StorageInterface`. Redis stores the current table pointers and coordination state. Selecting local storage does not remove the Redis dependency.

Implementation: [storage interface](../supertable/storage/storage_interface.py), [factory](../supertable/storage/storage_factory.py), [table layout](../supertable/simple_table.py). See [configuration](02_configuration.md) for settings and [catalog](05_redis_catalog.md) for publication semantics.

## Choose a backend

```python
from supertable.storage.storage_factory import get_storage

storage = get_storage()
storage.write_json("examples/run.json", {"state": "ready"})
assert storage.read_json("examples/run.json")["state"] == "ready"
```

`get_storage(kind=None, **kwargs)` chooses the explicit `kind`, then `settings.STORAGE_TYPE`. The factory recognizes these names:

| Kind | Implementation | Optional dependency extra | Construction from settings |
| --- | --- | --- | --- |
| `LOCAL` | `LocalStorage` | None specific to this backend | Resolves relative keys under the application home |
| `S3` | `S3Storage` | `supertable[s3]` | Bucket, endpoint, region, access key, secret key, session token, addressing style, prefix |
| `MINIO` | `MinioStorage` | `supertable[minio]` | Bucket, required HTTP(S) endpoint and access/secret keys, region, prefix |
| `AZURE` | `AzureBlobStorage` | `supertable[azure]` | Blob endpoint/account, container, credentials, prefix |
| `GCS` or `GCP` | `GCSStorage` | `supertable[gcp]` | Bucket, service-account credentials or default credentials, project, prefix |

Unknown kinds raise `ValueError`. Missing provider dependencies raise an installation error. With no keyword arguments, the factory caches backend instances using backend and storage settings as the key. `reset_storage_cache()` clears that cache and registered module-level references, including Processing's backend slot; it also runs in forked children, which start with an empty cache. Passing keyword arguments bypasses the cache and calls the backend constructor directly. Keyword arguments are constructor arguments, not environment-variable names.

A storage built before a fork is safe to use in the child, whoever holds it (a `SuperTable`, a `DataWriter`, a `Staging`): on its first use there it connects again, and never sends on the connections of the parent. A backend the library built from the settings gets a new client. A client you built yourself and passed in keeps its settings and gets connection pools of its own; should a later SDK keep its pools where the library does not find them, the first use in the child raises `RuntimeError`, and the client has to be built in the child.

## Paths and physical layout

Table code constructs relative logical paths:

```text
<organization>/<super_name>/
  super/
  tables/<simple_name>/
    data/year=YYYY/month=MM/day=DD/
    snapshots/
    stats/year=YYYY/month=MM/day=DD/hour=HH/
    tombstone/year=YYYY/month=MM/day=DD/hour=HH/
    mirror_live/
    _output_repair.json
  delta/<simple_name>/
  iceberg/<simple_name>/
  parquet/<simple_name>/
  parquet_manifest/<simple_name>/
  staging/
    <staging_name>/
      _uploads/
    <staging_name>_files.json
<organization>/__audit__/
  year=YYYY/month=MM/day=DD/
  _chain/
<organization>/_query_jobs/<job_id>/
```

`data/` contains Parquet resources; `snapshots/` contains JSON versions of a simple table. Statistics and tombstones are separate Parquet resources when produced by writes. The date folders carry the UTC time of the write and only keep a folder from growing too large; a read finds each file by the path in the snapshot, never by its folder. `_output_repair.json` exists while an output of a committed write is behind ([data writer](06_data_writer.md)). `delta/`, `iceberg/`, `parquet/` and `parquet_manifest/` exist for the mirror formats that are or were enabled. `__audit__/` holds the organization's audit archive with its chain proofs ([audit](12_audit.md)), and `_query_jobs/` the chunks of query jobs whose results are kept for later ([ingestion](07_ingestion.md)). `mirror_live/` exists only for a table that is mirrored while it has a deletion vector: the files of live rows its mirrors are copied from ([mirroring](13_mirroring.md)). Staging data and its JSON file index live outside the simple-table directories. The `super/` directory is created for local storage; the super-table root metadata itself lives in Redis.

Object backends prepend `SUPERTABLE_PREFIX`, if set, to the logical path. For example, prefix `warehouse` and path `acme/sales/tables/orders/data/part.parquet` address object key `warehouse/acme/sales/tables/orders/data/part.parquet` in the configured bucket or container. Supply paths without that prefix to ordinary read/write methods: `_with_base()` prepends it and does not detect an already-prefixed key.

Before backend I/O, `_logical_object_key()` rejects NULs, absolute paths, URI/drive-qualified values, and any `..` segment on either separator. The configured base prefix is validated by the same rules, after the slashes around it are taken off (`/warehouse/` is `warehouse`), and `_without_base()` refuses a listed object outside that prefix. A prefix with an empty or `.` part inside, such as `ten//ant` or `./warehouse`, is refused when the backend is built. Releases before 4.0.0 stored under such a name letter by letter; normalized, it names another place, where the lake is not. The error gives the normalized form: set `SUPERTABLE_PREFIX` to that if the objects are stored there, and move them there first if they are not. These are containment checks, not filename normalization performed after access.

LOCAL storage resolves relative paths under the application home regardless of the process working directory. In default application-home mode with no explicit allow-list, absolute caller paths remain accepted for compatibility. `LocalStorage.absolute_path()` otherwise requires the resolved path to remain under the configured root, a root explicitly supplied through `allowed_roots`, or a directory in `SUPERTABLE_DUCKDB_FILE_ACCESS_DIRECTORIES`; this rejects absolute paths outside those locations, traversal, and symlink escapes. Atomic-replace mutations can retain a final symlink's name while containing its parent. Every process that uses a LOCAL lake should configure the same `SUPERTABLE_HOME`. Tools that need a separate root can pass `LocalStorage(root=...)`. If a process falls back to the system temporary directory because its configured home is unwritable, it refuses relative LOCAL mutations. Restore files misplaced by an older process to the relative paths named in its snapshot under the intended root.

## Common operations

| Operation | Behavior |
| --- | --- |
| `read_json(path)`, `write_json(path, data)` | Load/store JSON; absent reads raise `FileNotFoundError`; empty or invalid JSON produces an error. Every backend stores the text of `storage_interface.json_text(data)`: one line, no indentation, text outside ASCII as itself. A reader parses that and an indented document written by an earlier release to the same value |
| `read_bytes`, `write_bytes`, `read_text`, `write_text` | Read/store a complete payload; text defaults to UTF-8 |
| `read_parquet(path, columns=None)` | Return a PyArrow table, with all columns or those named. The object stores also take `size`, the file's size as far as the caller knows it |
| `read_range(path, offset, length)` | Read exactly a bounded byte range; backends without support raise `NotImplementedError` |
| `read_parquet_metadata(path)` | Return a Parquet file's footer. Only the end of the file is read; a backend of your own without `read_range` reads the whole file |
| `write_parquet(table, path)` | Write a PyArrow table using `pyarrow.parquet.write_table` |
| `exists(path)` | Filesystem existence locally; exact object existence remotely |
| `size(path)` | File or object bytes; missing resources raise `FileNotFoundError` |
| `makedirs(path)` | Create local directories; a no-op for every object backend |
| `list_files(path, pattern="*")` | Sorted immediate children matched by a glob pattern; may include child directories/prefixes. A missing directory/prefix has none; one that cannot be read raises |
| `get_directory_structure(path)` | Recursively construct nested dictionaries, with files represented by `None` |
| `copy(src_path, dst_path)` | Copy within the same storage backend |
| `delete(path)` | Delete an exact file/object, or a directory/prefix when no exact object exists |
| `delete_tree(path)` | Walk descendant objects and remove them; also remove an exact root object or remaining local directory; return a removal count |

Projection deliberately intersects requested names with available columns. If that intersection is empty, the implementation reads all columns. Passing `[]` also reads all columns. Callers needing strict schema validation must handle it before this method.

How many requests a remote `read_parquet` sends depends on what is wanted, because each costs a round trip, one after another:

- A file wanted whole is fetched with one GET, and so are some columns of a file whose `size` was given and is at most 2 MiB (`WHOLE_PARQUET_BYTES`). The write path passes the size the snapshot has.
- Some columns of a file of unknown size take a HEAD, and one GET if the file turns out to be that small.
- Some columns of a larger file are read by range through `StorageRangeReader` and the backend's `size()`/`read_range()`: the footer, then the columns, those that lie side by side in one request. The rest of the file is not downloaded.

`size` only decides which of these is used. A wrong one costs a request or a larger download, never a wrong result. `write_parquet` still constructs an in-memory Parquet buffer. Explicit `read_bytes` remains a complete-payload operation.

Remote listings remove the configured base prefix before returning paths. Their results are logical paths and can be passed back to `exists()`, read, write, or delete methods, which apply the prefix themselves. `_without_base()` performs this conversion and refuses an object outside the configured prefix. `get_directory_structure()` leaves out folder markers (empty objects whose key ends in `/`), and shows a name that is both an object and the beginning of others as the folder.

Remote `exists("folder")` can be false while objects exist under `folder/`. No object backend creates directory marker objects in `makedirs()`.

## Local filesystem behavior

[LocalStorage](../supertable/storage/local_storage.py) writes JSON to a temporary file in the destination directory, flushes and synchronizes the file, then replaces the destination with `os.replace()`. It attempts to synchronize the directory afterward. `write_bytes_atomic(path, data)` does the same move for any bytes, from a file with the permissions any new file has (the temporary file of `write_json` is its owner's alone): the mirrors write their commits and metadata with it, which other processes read while they are written, where `write_bytes` creates the file and then fills it. It is a method of this backend alone; a caller that does not find it uses `write_bytes`, since an object store puts an object whole. JSON reads retry empty files, parse failures, and files that disappear during the read up to five attempts with a 20 ms delay.

Parquet, bytes, and text writes write directly to the destination path; they do not use the JSON replacement procedure. Local Parquet reads disable Hive partition inference with `partitioning=None`. A copy is written to a temporary file beside its destination and then takes the destination's name, so no reader sees half of it. `list_files` returns `[]` only for a directory that does not exist (or a path that is a file). One that the process may not read, or may not reach, raises `PermissionError`, and a failing disk its `OSError`, as a failed listing raises on the object stores. `read_json` tells a file that is not there from one behind such a directory in the same way. Names that begin with a dot are left out unless the pattern begins with one.

## S3

[S3Storage](../supertable/storage/s3_storage.py) accepts an injected client or creates a Boto3 S3 client. Without explicit credentials, it leaves credential resolution to Boto3. An endpoint without a scheme is normalized to HTTPS; a bucket prefix in the endpoint hostname is removed before client construction.

`STORAGE_FORCE_PATH_STYLE=true` selects path-style addressing when constructing from settings; otherwise virtual-host addressing is selected. S3 construction does not create the bucket. The implementation probes bucket location when needed and retries supported redirect/region errors once after rebuilding its client. A retried upload rewinds a seekable body; it refuses to retry a non-rewindable body.

Object reads close the response body after reading. Prefix deletion uses batches of at most 1,000 objects and checks the returned per-object errors. Partial deletion raises `OSError`. Copies use S3 `copy_object`.

## MinIO

[MinioStorage](../supertable/storage/minio_storage.py) requires `STORAGE_ENDPOINT_URL`, `STORAGE_ACCESS_KEY`, and `STORAGE_SECRET_KEY` in `from_env()`. The endpoint must start with `http://` or `https://`; its scheme determines transport security. The configured bucket is checked and created if absent. Region-mismatch handling can rebuild the client using credentials retained during environment construction.

An injected-client constructor requires `bucket_name` and `client`; it does not run the environment constructor's bucket creation and endpoint setup. Object reads close and release the connection. Prefix deletion consumes the MinIO removal error iterator and raises if any objects failed. Copies use the MinIO copy API.

## Azure Blob Storage

[AzureBlobStorage](../supertable/storage/azure_storage.py) resolves:

1. Container from `STORAGE_BUCKET`, then `AZURE_CONTAINER`, then `supertable`.
2. Endpoint from `STORAGE_ENDPOINT_URL`, then `AZURE_BLOB_ENDPOINT`; otherwise from `AZURE_STORAGE_ACCOUNT`.
3. Credentials from connection string, then `STORAGE_ACCESS_KEY`/`AZURE_STORAGE_KEY`, then SAS token, then `DefaultAzureCredential`.

The default `STORAGE_BUCKET=supertable` takes precedence over `AZURE_CONTAINER`. Set `STORAGE_BUCKET` explicitly to select an Azure container through the normal settings loader.

The adapter can also parse an `abfss://<container>@<account>.dfs.core.windows.net/<prefix>` value from `SUPERTABLE_HOME` for missing account/endpoint/prefix values. The effective container has already been resolved, so the URI container does not override it. Application-home resolution separately treats `SUPERTABLE_HOME` as a filesystem path; explicit Azure settings keep those two responsibilities clear.

The default-credential branch (managed identity, Entra ID) imports `azure.identity`; the `azure` package extra installs it alongside `azure-storage-blob`. The constructor obtains a container client without network access. `from_env()`, which the storage factory uses, also creates the container if it does not exist, as the MinIO adapter does its bucket. A credential that may not check or create it, such as a container SAS, or an unreachable account, is not an error at that point; the first real operation reports it. Writes overwrite blobs. `copy()` downloads the source bytes and uploads them to the destination.

In an account with a hierarchical namespace (Data Lake Storage Gen2) folders are real: `exists()` answers false for one, and `delete()` and `delete_tree()` of a folder also remove the folders left empty under it. DuckDB reads a private container through signed URLs, which is why `SUPERTABLE_DUCKDB_PRESIGNED` is on by default with `STORAGE_TYPE=AZURE`. `presign()` signs with the account key, or, with Entra ID credentials, with a user-delegation key that is asked for once and used again for up to six hours. A SAS token alone can do neither: the storage works with it, but queries cannot read its files. Give the account key or an identity where tables are queried.

## Google Cloud Storage

[GCSStorage](../supertable/storage/gcp_storage.py) resolves bucket from `GCS_BUCKET`, then `STORAGE_BUCKET`, then `supertable`. `from_env()` uses an existing `GOOGLE_APPLICATION_CREDENTIALS` file first, then inline `GCP_SA_JSON`, then default Google credentials. `GCP_PROJECT` is passed to the client when set.

The constructor obtains a bucket handle and does not create the bucket. Copies use the bucket copy API. `delete_prefix(path)` is an additional GCS method that removes descendants without requiring an exact object to exist.

## Engine paths and signed reads

Object adapters implement `to_duckdb_path(key, prefer_httpfs=None)` and `presign(key, expiry_seconds=3600)`. If `prefer_httpfs` is omitted, `SUPERTABLE_DUCKDB_USE_HTTPFS` selects URI style:

| Backend | Default path | HTTP-style path |
| --- | --- | --- |
| S3 | `s3://<bucket>/<key>` | Configured endpoint with virtual-host or path addressing |
| MinIO | `s3://<bucket>/<key>` | `<endpoint>/<bucket>/<key>` |
| Azure | `azure://<container>/<key>` | Blob-service URL, container, key |
| GCS | `gcs://<bucket>/<key>` | `https://storage.googleapis.com/<bucket>/<key>` |

The configured prefix is included in these paths. HTTP-style paths are ordinary resource URLs, not automatically signed URLs. `presign()` separately creates a read URL using provider credentials: S3 GET signing, MinIO GET signing, Azure read SAS, or GCS V4 GET signing. The provider may reject signing if the credential lacks the required capability.

`LocalStorage.to_duckdb_path()` resolves a key to an allowed absolute filesystem path; it inherits the interface's `NotImplementedError` for `presign()`. A method that formats a cloud URI does not itself install a query-engine extension or configure authentication. See [query engines](09_query_engine.md).

## Deletion and consistency boundaries

`delete_tree()` removes descendants before an exact root object, including the case where both exist. An entry that is already gone is passed over; other errors propagate. The count describes removals reported by this traversal; it is not a remote transaction result.

On the four object stores `delete_tree()` deletes the keys as the store lists them, one DELETE each, folder markers included. It then lists the prefix again, until a listing names nothing new: MinIO does not list `a/b` while `a` is an object too. It raises `OSError` if an object it deleted is still there, or if something goes on writing under the prefix. A backend of your own that does not define `_list_keys()` is walked through `get_directory_structure()`.

`SuperTable.delete()` marks the namespace as being deleted, removes storage, and then asks Redis to delete the namespace, its root and that mark last (see [catalog deletion scope](05_redis_catalog.md#deletion-scope)). `SimpleTable.delete()` acquires the table lock and storage claim, establishes table-deletion intent, removes its mirrors first, then deletes native table storage and its catalog metadata. Neither operation is a transaction across storage and Redis. A storage failure can leave some objects removed while metadata remains. The storage interface provides no distributed transaction, compare-and-swap object write, or automatic rollback.
