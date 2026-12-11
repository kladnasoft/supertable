# Upgrading mixed-version lakes

Upgrade readers first. Retire older writers before writing to the lake with the updated implementation. Inspect and, where needed, reconcile the shared data before resuming writes. Apply the same rules to a rollback.

## Reader and writer compatibility

- SuperTable 3.5.9 can return a scale-zero decimal that exceeds 64-bit range as a rounded float. Upgrade readers of `DECIMAL(38, 0)` and 128-bit whole numbers before writing or querying these values.
- A 3.5.9 writer can coerce columns while merging unlike files and can miss overwrite keys spelled in another ASCII case. A snapshot with `written_by.snapshot_version` different from `snapshot_version` changed through a client without current provenance. Reconcile affected tables against the original data. Values an older process already discarded need a trusted source or backup.
- SuperTable 3.5.9 and readers built from `0f1e362` or `fd51235` can ignore a linked share's `_allowed_columns`. Route those shares exclusively to upgraded readers, including SQL, streaming and metadata services.
- Older Delta or Iceberg writers can leave their mirror's records behind. After upgrading all writers, a new mirrored mutation checks for skipped versions and repairs the mirror from the current snapshot. Read the primary table while repairing a stale mirror.

## Older Parquet layouts

- A legacy file can contain one column under several ASCII case variants. Reads and keyed operations coalesce equal-type spellings whose non-null values occur in different rows. If several spellings contain a value in one row or have different types, a named read or keyed operation reports the ambiguity. Use a full-column read to recover the values under separate names before rewriting.
- A legacy user column such as `__ROWID__` is given a numeric suffix. Only the exact physical `__rowid__` participates in deletion. If an earlier DuckDB write probe ran a delete or upsert against a colliding layout, reconstruct or repeat the intended mutation after checking the data. A stored vector contains row IDs and cannot establish the previous caller's intent.
- Older files can contain times finer than a microsecond. A microsecond-aligned key component matches the time shown by a read. A finer delete component matches exact stored values. Compound keys choose the precision separately for each component. New writes that store values finer than the supported precision are refused.
- Some older Parquet encoders publish finite float bounds for a file that also holds NaN. The updated DuckDB read path decodes affected files before comparing uncertified float values, including in streams and full scans. AUTO selects DuckDB for these queries. An explicit Spark request requires a supported scan, so compact the affected resources or use DuckDB. Re-encoding eligible files with `compact(small_only=False)` restores ordinary predicate scans. For files compaction leaves intact, export the live rows and ingest them into a fresh table.
- A legacy snapshot without a row-ID watermark needs every live file and deletion-vector part before a write can allocate IDs. Restore an unavailable object and retry. A missing part requires a verified backup to recover the deletion state. When only live data objects are missing and the vector is intact, deleting the entire table's contents is available as an explicit data-loss operation.

## Recovering a write

If `write()` or `compact()` raises after attempting publication, use `supertable.commit_outcome(error)`. `PUBLISHED` means the mutation reached the table. `NOT_PUBLISHED` means it can be attempted again. With `UNKNOWN`, reconcile the current snapshot and its ancestry before retrying. An interrupted mutation may leave the primary table current while schema records or mirrors lag.

A recovered ordinary commit refreshes secondary outputs under a new table lock from the then-current snapshot. For retries that must survive a process restart, save a prepared operation ID and submit it with the write or compaction. Lookup and replay use the retained primary result even after another writer publishes. The catalog must retain the receipt through the retry window. See [recoverable operations](06_data_writer.md#recoverable-operations).

For pinned Parquet reads, enable `PARQUET_MANIFEST` with upgraded writers and verify the first generation against the primary table. Move consumers from directory listing to the manifest resolver before retiring the legacy mirror. The reader can keep using its resolved files across successful refreshes. See [versioned Parquet reads](13_mirroring.md#versioned-parquet-reads).

See [data writer](06_data_writer.md), [deletion vectors](03_data_model.md#row-identity-and-deletion), and [format mirroring](13_mirroring.md).
