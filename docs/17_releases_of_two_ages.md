# Upgrading mixed-version lakes

Upgrade readers first. Retire older writers before writing to the lake with the updated implementation. Inspect and, where needed, reconcile the shared data before resuming writes. Apply the same rules to a rollback.

## Reader and writer compatibility

- SuperTable 3.5.9 can promote a scale-zero decimal column to floating point when a value exceeds the signed 64-bit range. Values in the same column can then lose precision if their magnitude exceeds 2^53, even if they fit in 64 bits. Upgrade readers of `DECIMAL(38, 0)` and 128-bit whole numbers before writing or querying these values.
- A 3.5.9 writer can coerce columns while merging unlike files and can miss overwrite keys spelled in another ASCII case. The `written_by.version` field comes from the producer's package, so local builds can report the same version. A snapshot with `written_by.snapshot_version` different from `snapshot_version` changed through a client without current provenance. Reconcile affected tables against the original data. Values an older process already discarded need a trusted source or backup.
- SuperTable 3.5.9 and readers built from `0f1e362` or `fd51235` can ignore a linked share's `_allowed_columns`. Route those shares exclusively to upgraded readers, including SQL, streaming and metadata services.
- Older Delta or Iceberg writers can leave their mirror's records behind. After upgrading all writers, a new mirrored mutation checks for skipped versions and repairs the mirror from the current snapshot. Read the primary table while repairing a stale mirror.

## Older Parquet layouts

- A bare `count(*)` without a row filter skips the legacy decimal footer pass. Star projections and reads that use decimal columns, including row filters on those columns, still plan from the underlying footers when the snapshot statistics lack exact types.
- A legacy file can contain one column under several ASCII case variants. Reads and keyed operations coalesce equal-type spellings whose non-null values occur in different rows. If several spellings contain a value in one row or have different types, a named read or keyed operation reports the ambiguity. Use a full-column read to recover the values under separate names before rewriting.
- A legacy user column such as `__ROWID__` is given a numeric suffix. Same-type spellings with disjoint values share that suffix, including after compaction. Reads by name report overlapping values or different types in one file. `SELECT *` still exposes those distinct columns for recovery. Only the exact physical `__rowid__` participates in deletion. If an earlier DuckDB write probe ran a delete or upsert against a colliding layout, reconstruct or repeat the intended mutation after checking the data. The stored vector records row IDs.
- Older files can contain times finer than a microsecond. A microsecond-aligned key component matches the time shown by a read. A finer delete component matches exact stored values. Compound keys choose the precision separately for each component. New writes that store values finer than the supported precision are refused.
- Older Parquet files can have unsafe float bounds, including files marked `nan_safe_v1`. DuckDB decodes uncertified floats before comparing them, including in streams and full scans. AUTO selects DuckDB and explicit Spark SQL refuses guarded queries. In the 500,000-row `e02b658` benchmark, guarded float filters took roughly eight times as long. A float-keyed write may also have to open each uncertified file once to determine whether its key contains NaN. Re-encoding eligible files with `compact(small_only=False)` restores predicate scans and omits bounds for leaves containing NaN. For files left intact by compaction, export the live rows and ingest them into a fresh table.
- A legacy snapshot without a row-ID watermark needs every live file and deletion-vector part before a write can allocate IDs. Restore an unavailable object and retry. A missing part requires a verified backup to recover the deletion state. When only live data objects are missing and the vector is intact, deleting the entire table's contents is available as an explicit data-loss operation.

## Recovering a write

If `write()` or `compact()` raises after attempting publication, use `supertable.commit_outcome(error)`. `PUBLISHED` means the mutation reached the table. `NOT_PUBLISHED` means it can be attempted again. With `UNKNOWN`, reconcile the current snapshot and its ancestry before retrying. An interrupted mutation may leave the primary table current while schema records or mirrors lag.

A recovered ordinary commit refreshes secondary outputs under a new table lock from the then-current snapshot. For retries that must survive a process restart, save a prepared operation ID and submit it with the write or compaction. Lookup and replay use the retained primary result even after another writer publishes. The catalog must retain the receipt through the retry window. See [recoverable operations](06_data_writer.md#recoverable-operations).

`DeletionInProgressError` indicates an active or interrupted drop. Use `SimpleTable.resume_delete(super_table, simple_name, role_name)` to finish a table drop, even if an older client has removed the catalog entry. The method checks the intent under the table lock. Retry `SuperTable.delete` for a pending lake drop. The catalog keeps the intent until teardown completes because referenced objects may already have been removed.

A current role's exact-identifier marker is tied to the stored policy's content hash. When an older client edits the policy and changes that hash, the upgraded reader resolves padded names using the legacy snapshot rules. A new table policy saved with `RoleManager.update_role` uses exact spellings. See [role policies](11_rbac.md).

For pinned Parquet reads, enable `PARQUET_MANIFEST` with upgraded writers and verify the first generation against the primary table. Move consumers from directory listing to the manifest resolver before retiring the legacy mirror. The reader can keep using its resolved files across successful refreshes. See [versioned Parquet reads](13_mirroring.md#versioned-parquet-reads).

See [data writer](06_data_writer.md), [deletion vectors](03_data_model.md#row-identity-and-deletion), and [format mirroring](13_mirroring.md).
