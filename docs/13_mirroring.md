# Format mirroring

Mirroring publishes alternate representations of a table's Parquet resources. Configuration applies to a whole SuperTable. Available formats are `DELTA`, `ICEBERG`, `PARQUET`, and `PARQUET_MANIFEST`. All are disabled when no Redis mirror configuration exists. A linked share is not mirrored: its files hold the rows and columns the share hides ([RBAC](11_rbac.md)).

Implementation: [mirror_formats.py](../supertable/mirroring/mirror_formats.py), [mirror_delta.py](../supertable/mirroring/mirror_delta.py), [mirror_iceberg.py](../supertable/mirroring/mirror_iceberg.py), [mirror_parquet.py](../supertable/mirroring/mirror_parquet.py), [mirror_live.py](../supertable/mirroring/mirror_live.py), [mirror_common.py](../supertable/mirroring/mirror_common.py), [mirror_schema.py](../supertable/mirroring/mirror_schema.py), [mirror_cast.py](../supertable/mirroring/mirror_cast.py), and [DataWriter](../supertable/data_writer.py).

## 1. Configure a lake

```python
from supertable import SuperTable
from supertable.mirroring.mirror_formats import MirrorFormats

lake = SuperTable(
    super_name="warehouse",
    organization="acme",
    create_if_missing=False,
)
MirrorFormats.set_with_lock(lake, ["PARQUET", "DELTA"])
MirrorFormats.enable_with_lock(lake, "ICEBERG")
print(MirrorFormats.get_enabled(lake))
MirrorFormats.disable_with_lock(lake, "DELTA")
```

`set_with_lock` replaces the complete list, while `enable_with_lock` and `disable_with_lock` modify one format. All return the resulting list. Names are uppercased, duplicates removed, and unknown names ignored. Pass string values, such as `"DELTA"` or `FormatMirror.DELTA.value`. Passing an empty list disables every format.

The catalog stores `{"formats": [...], "ts": <milliseconds>}` at the lake's mirror key. These configuration helpers do not acquire a lake lock or check a role. Enable/disable operations use bounded Redis `WATCH`/`MULTI` compare-and-swap transactions and retry conflicting updates against the latest document. These are trusted Python administration APIs.

Setting a format only changes configuration. It does not copy existing tables immediately, schedule a background job, or remove files belonging to formats that have been disabled.

`SimpleTable.delete` removes the table's mirror trees and the native `tables/<name>` tree under the table lock. It retires the manifest pointer before removing versioned Parquet storage. Deleting the entire SuperTable retires all of its manifest pointers through the namespace deletion intent and removes the enclosing storage tree.

## 2. Publication order

After `DataWriter.write` publishes the native snapshot and catalog pointers, it calls `MirrorFormats.mirror_if_enabled` with the formats it read with the schema and table-name update. It retries an unavailable formats read. On a recovered commit that lost its lock, it acquires a new lock and refreshes outputs from the current snapshot. `DataWriter.compact` mirrors when it publishes a changed snapshot. The primary snapshot remains published if secondary-output synchronization fails, and the call returns its usual result: the rows are in, and must not be written again. `DataWriter.last_output_status` then has `native="published"`, `secondary="failed"`, sanitized errors, and repair-record status, and `_output_repair.json` is stored in the table's storage root. Check the status after a write whose mirror matters. A later successful output sync removes the repair records. [What became of the outputs](06_data_writer.md#what-became-of-the-outputs) lists the fields and the setting that raises instead.

The calls execute synchronously before the table write lock is released. The format writers run in the order Delta, Iceberg, Parquet, and versioned Parquet. Each configured writer is attempted after a format-specific failure, and the first captured error is raised after the remaining formats have been tried. `DataWriter` records that failure and a best-effort repair marker, and supports recovery from the published snapshot. The next viable refresh uses the current native snapshot. Delta and Iceberg write the difference between their records and the snapshot, as described in section 3.

`DataWriter` hands `mirror_if_enabled` the Parquet footers of the files it wrote (`footers`), and `mirror_live` adds those of the files of live rows it makes. The Delta and the Iceberg mirror take a new file's columns from there; a file that comes without a footer (a snapshot handed over by an administrator, a file written by an earlier write that was not mirrored) is read for it. The shared storage footer reader uses bounded ranged reads on S3, MinIO, Azure, and GCS, with a whole-file compatibility fallback for custom backends without `read_range`.

An administrator with a current snapshot dictionary can explicitly rebuild the legacy representations with the following call. Use `refresh_parquet_manifest` for versioned Parquet.

```python
MirrorFormats.mirror_if_enabled(
    super_table=lake,
    table_name="orders",
    simple_snapshot=current_snapshot,
)
```

Here `current_snapshot` must contain the current `resources` obtained from the native table. The optional `mirrors=[...]` argument bypasses reading the configured format list for that call. It does not normalize those supplied names or perform authorization. `tidy=True` also removes from the Delta and the Iceberg mirror's folders what their newest version does not name, puts back a copy it names that is not there, and checks the Delta log for missing commits; it costs a listing of those folders, and `DataWriter.compact` asks for it.

## 3. Storage layout

All paths below are relative to the storage backend root.

| Format | Table location | Published files |
| --- | --- | --- |
| Parquet | `<org>/<super>/parquet/<table>/` | `files/<path-hash>_<source-name>.parquet` |
| Delta | `<org>/<super>/delta/<table>/` | Copied `files/`, `_delta_log/<20-digit-commit>.json` counted by the mirror, from 0 or from the log it replaced, checkpoints beside them, `_mirror_state.json` |
| Iceberg standard writer | `<org>/<super>/iceberg/<table>/` | Copied `data/`; under `metadata/` the newest `v<version>.metadata.json` with its manifest list and manifest, those of the version before it, and `version-hint.text`; `latest.json`; `_mirror_state.json` |
| Iceberg fallback | Same Iceberg location | `manifests/<20-digit-version>.json`, `metadata/<20-digit-version>.json`, `latest.json` |

Data-copy helpers use the backend's `copy()` operation and then byte reads/writes. MinIO copies therefore use `MinioStorage.copy()`, which is server-side and applies the configured base prefix to both logical keys; the mirror helpers no longer call the raw client themselves. Destination names use the first eight hexadecimal characters of an MD5 of the source path plus its basename.

### What a Delta or Iceberg mirror keeps of itself

Both writers used to copy every file of the table into their folder at every write: a table of 300 files of 2,000 rows (25 MB) took 308 copies and 300 ms for each appended file, where the write itself takes 45 ms. Each mirror now keeps a record of what its newest version holds, `_mirror_state.json` in its own folder ([mirror_common.py](../supertable/mirroring/mirror_common.py)): the copies it has by name, each with its size, its row count and its columns. A write is the difference between that record and the files it is handed:

- the files that are new to the mirror are copied, and no other (the same table: one copy, 60 ms with a Delta mirror and about as much with an Iceberg one, measured on a local disk);
- the copies of files the table no longer has are deleted, after the version that does not name them is written;
- the mirror's versions count on from the mirror's own last one, whatever the table's snapshot version is. A write that was not mirrored (mirroring switched off for a while, a mirror step that failed, a write published without the table lock) and a table that was dropped and written again therefore leave no hole and no version out of order;
- when nothing changed, nothing is written.

A file counts as held when the record names it with the size and the row count the snapshot gives; a file handed over again under the same name with another size is copied and named again. The record is written after the version it describes, and the two are checked against each other at every write (one or two existence checks, and one more after files were copied). When they do not agree, the writer says so in the log and works out where the mirror stands (sections 5 and 6); it never writes over a commit or a metadata version that is there, which a reader may have read. A version that appears while a write copies its files (the table lock was lost meanwhile, and another writer mirrored a newer snapshot) fails that mirror for that write, and the next one counts on from what is there. A record that is there and cannot be fetched (a storage fault) fails that mirror for that write; taking it for lost would begin the mirror anew.

A name that begins with `_` is hidden to the readers of both formats. Commits, Iceberg metadata files and `version-hint.text` are written whole: an object store puts an object in one step, and the local backend writes the file beside its place and moves it there (`LocalStorage.write_bytes_atomic`), with the permissions any new file has. `v<version>.metadata.json` used to be written through `write_json`, as a file only its owner could read.

### The columns of a Delta or Iceberg mirror

A Delta or an Iceberg table states its columns and their types once, for all its files. The mirrors used to take them from the snapshot's `schema`, which was then the frame of the last write (it now lists every column the table's files hold, [data model](03_data_model.md#schema-behavior)) and names types as polars does: `float64`, `int16`, `uint32`, `decimal(precision=12, scale=2)` and `list(int64)` went into a Delta `schemaString` as they were, and delta-rs could not open a table with such a column; the Iceberg schema was made from a list of columns where a snapshot's schema is a dict, and had no fields at all.

The schema is now made from what the mirror's files hold, by their own footers ([mirror_schema.py](../supertable/mirroring/mirror_schema.py)):

| The file holds | Delta | Iceberg |
| --- | --- | --- |
| `Boolean` | `boolean` | `boolean` |
| `Int8`, `Int16`, `Int32`, `Int64` | `byte`, `short`, `integer`, `long` | `int`, `int`, `int`, `long` |
| `UInt8`, `UInt16` | `short`, `integer` | `int` |
| `UInt32`, `UInt64` | `long`, `decimal(20,0)` | left out |
| `Float32`, `Float64` | `float`, `double` | `float`, `double` |
| `Decimal(p, s)`, up to 38 digits | `decimal(p,s)` | `decimal(p,s)` |
| `String`, `Categorical`, `Enum` | `string` | `string` |
| `Binary` | `binary` | `binary` |
| `Date` | `date` | `date` |
| `Datetime` in milli- or microseconds, without a zone | `timestamp_ntz` | `timestamp` |
| `Datetime` in milli- or microseconds, with a zone | `timestamp` | `timestamptz` |
| `Datetime` in nanoseconds, `Time`, `Duration` | left out | left out |
| `List`, `Array` | `array` | `list` |
| `Struct` | `struct` | `struct` |

The columns of all the files a mirror names are put together as a read does it: a column stands where the files first have it (a column the mirror already has keeps its place), and a column some files lack is NULL in them. Where files differ in what a column is, only what both formats let a column become is done: whole numbers of different widths are the widest of them, `float` and `double` are `double`, decimals of one scale are the widest precision, and a column that holds nothing but NULL in a file is what the other files say it is. Where the files hold a column in other types that differ, and one type holds every value of all of them, the mirror's copies of the files with the narrower type are written with the wider one:

| The files hold | The mirror has |
| --- | --- |
| whole numbers and `float` or `double` | `double` |
| decimals of several scales, or decimals and whole numbers | a decimal with the largest scale and room for the longest number, up to 38 digits |
| dates and timestamps without a zone | the timestamp in microseconds |
| whole numbers and text | text: the digits, as a read of the table shows them |

Every value is cast there and back, and a file with one that does not come back as it was (a whole number above 2^53 that is no `double`, a decimal too long for 38 digits) is not cast: the column is then left out as below. One write of `7` into a column of doubles used to take that column out of both mirrors for every row. The copy that was cast has a name of its own, and the mirror's record keeps which file it is of: a file is read for this once and not at every write, under the table's lock, and one step writes at most `SUPERTABLE_MIRROR_CAST_MAX_BYTES` of files again (256 MiB; `0` switches it off), where a file counts as at least 1 MiB: 256 small files at most. When the files agree again, the plain copies come back.

A column the files hold as anything else that differs (a `double` and text, a decimal and a `double`, a timestamp with a zone and one without, lists of two types), or that is spelled in two ways (`ID` in one file and `id` in another, which a read takes for one column), is left out of the schema, as is a column that holds only NULL in every file. The same goes for the fields of a struct: a field is left out and the struct stays.

Left out, not approximated: the reader of a mirror is not this library, and each converts a value that does not fit in its own way; one fails, another cuts the value short. A column that is not in the schema is read by none of them, and the rows are still the table's rows. Iceberg has no unsigned type, and a reader that takes the stored bits for the format's signed number reads 4,000,000,000 as a negative one (pyiceberg does not; the format's Java readers were not run), so an unsigned column of 32 or 64 bits is left out there. It is kept in Delta, declared as the next wider signed type, which delta-rs reads back exactly. What is left out is logged once, with its reason, when the set changes (`not in the mirror's schema: ...`), kept in the record under `left_out`, and said by every write to the table: `last_output_status["left_out"]` names the columns, and `secondary` is `partial` instead of `ok` when one of them has values. A table none of whose columns has a type in a format has no mirror in that format.

A timestamp without a zone is a Delta `timestamp_ntz`, a type a table may hold only under reader version 3 and writer version 7 with the `timestampNtz` feature; a mirror takes that protocol at the commit that brings such a column and keeps it. Stored as a `timestamp`, such a column was read as an instant in UTC.

## 4. Parquet behavior

The Parquet writer copies current resources into `files/`. It checks the size of an existing copy before reusing it. LOCAL storage exposes each finished copy atomically, including when a direct copy falls back to writing bytes. If a copy fails, the writer rolls back the newly created destinations and keeps the copies that were already present. The writer removes obsolete files after the copy phase succeeds.

An unavailable directory listing prevents the mirror from being written. The writer retries a failed removal once and reports a mirror error if an obsolete file remains. A successful mirror step leaves the directory at the mirrored snapshot. Read the primary table if the mirror reports a persistent failure.

Dropping a table (`SimpleTable.delete`) removes its mirrors of every format first (`MirrorFormats.remove_table`), enabled now or not; a mirror that cannot be removed fails the drop with the table still in place. The folder of a dropped table used to keep every row the table had.

Directory listings can see copies as they appear during an append. A refresh that replaces files adds the new copies before removing obsolete ones. A listing during that interval can include deleted rows or two copies of rows a rewrite kept. Use a resolved versioned Parquet manifest to pin a complete set of files.

### Versioned Parquet reads

Enable `PARQUET_MANIFEST` alongside `PARQUET` during migration. The versioned format publishes a complete file list under `parquet_manifest/<table>/`. It applies the deletion vector even when `SUPERTABLE_MIRROR_LIVE_ROWS` is disabled.

```python
from posixpath import join

MirrorFormats.enable_with_lock(lake, "PARQUET_MANIFEST")
MirrorFormats.refresh_parquet_manifest(lake, "orders", role_name="superadmin")
manifest = MirrorFormats.resolve_parquet_manifest(lake, "orders", role_name="superadmin")
keys = [join(manifest["base_path"], entry["file"]) for entry in manifest["files"]]
```

Refresh seeds the mirror from the current native snapshot under the table lock. Resolve once per read and scan exactly those keys using the configured storage backend. The manifest contains the schema, live row count, native snapshot path and version, and per-file sizes and SHA-256 checksums. An empty table has an empty list. Both methods require CONTROL for the table. Use `DataReader` for role-specific row and column policies.

A writer verifies the staged objects and manifest before switching the pointer. A failed stage leaves the previous complete generation available. Compare the manifest's native snapshot identity with the table when freshness matters. Readers can finish with an earlier generation after a new publication. Retained generations and failed stages remain in storage until coordinated cleanup or an explicit drop. Drop ends access to those generations. If managed removal fails after retirement, the deletion intent stays in place and a retry finishes the drop.

## 5. Delta behavior

A commit holds what changed since the commit before it: a `remove` for each file that is no longer the table's, an `add` for each file that is new, and, when they changed, the table's columns (`metaData`) and its protocol (`protocol`); the first commit has both. Commits are numbered 0, 1, 2 and so on by the mirror. They used to be named by the native snapshot's `snapshot_version`, so that no log began at 0 (a log without a checkpoint is read from commit 0; delta-rs accepts one that begins higher, and a reader need not), a write that was not mirrored left a hole (which delta-rs refuses), and a table that was dropped and written again began at 1 again beside the commits of the table before it; and every commit added every file of the table again, so that the log grew by the whole file list at every write (10.5 MB after 315 writes to a table of 300 files, 0.19 MB now) and a reader that follows a table by its commits was told at every write that all its rows were new.

Enabling Delta on an existing table writes commit 0 with every file the table has at the first mirrored write. A mirror that replaces an older log goes on above that log instead (below). A write that changes nothing the mirror holds writes no commit.

The protocol declares `minReaderVersion=1` and `minWriterVersion=4`, or reader version 3 and writer version 7 with the features a `timestamp_ntz` column needs (section 3). The metadata contains an unpartitioned schema, a table ID, and configuration strings for change data feed and automatic optimization. Those strings do not cause this writer to run a change-data-feed pipeline or an optimizer. It writes no dedicated change-data-feed files. `add` and `remove` actions carry `dataChange: true`, also for the files a compaction rewrites without changing a row.

An `add` gives the file's size and, as `stats`, its row count (`numRecords`), from the snapshot; a file whose row count the snapshot does not give is added without one. Files absent from the current resource set are physically removed after the commit that removes them is written. This removes data needed by older log versions; historical reads are not preserved. Every tenth commit also writes a Parquet checkpoint under `_delta_log/<20-digit-version>.checkpoint.parquet`, containing the current protocol, metadata, and file additions. Commit history is retained, and historical reads are still unavailable because files removed from the newest version are physically deleted.

When the record and the log do not agree:

| What is found | What the writer does |
| --- | --- |
| The log has a commit after the record's (a write that stopped between its commit and its record) | Works the record out from the log and counts on from the newest; no commit is written again |
| No record, and a log with nothing missing: commits 0 to N, or a checkpoint and the commits after it | The same |
| No record, and commits that do not begin at 0 or have holes above the newest checkpoint (the log of the writer before this one), or a record whose commit is not in the log | Goes on above it: the next number gets a commit and a checkpoint that hold the whole table by themselves, under a new table ID (to a reader that knew the old log this is another table), and then the old log is removed |
| A commit missing above the newest checkpoint of a log whose record fits its newest commit | Not seen by a write, which looks at the newest commit alone; found by a tidying (a compaction), which then goes on above the log in the same way |
| A commit missing below the newest checkpoint | Nothing: readers begin at the checkpoint, and the format lets older commits go |

The old log used to be emptied first and the new one begun at commit 0. A reader found no table between the two, and none for good when a copy or the commit failed; and an old commit that could not be removed was read as the newest of the new log, or left a hole in it. Now a reader finds the old version or the new one at every moment. What cannot be removed of the old log lies below the checkpoint, where no reader looks, and is logged. Copies the old log has of the same files, with the right size, are kept and not made again.

The implementation writes these artifacts directly through the storage interface. It does not use a Delta transaction library. What it writes is read back by delta-rs in the test suite, after appends, upserts, deletes, a compaction and a drop followed by a new first write.

## 6. Iceberg behavior

The standard writer produces Iceberg format-version 2 metadata, a binary Avro manifest, and an Avro manifest list. A version names every file of the table as added by its one snapshot. Versions are counted by the mirror itself, from 1; each has a new random snapshot ID and the next sequence number. They used to be the native `snapshot_version + 1`: a table that was dropped and written again began at 2 again, below the versions of the table before it, and a reader that looks for the newest version found one of those. A write that changes neither the files nor the columns writes no version.

Every field of the schema has a number, and keeps it from one version to the next for as long as it is what it was or something Iceberg lets a column become (`int` to `long`, `float` to `double`, a decimal of more digits); a column that comes back as something else is another column, and is given a number never used before. The schema ID goes up when the fields change. The table's files carry no field numbers, so the table property `schema.name-mapping.default` says which name in a file is which field. It names every column and nested field the files have, also those the schema leaves out (under numbers no field of the schema has): Iceberg lets a mapping pass them over, and pyiceberg refuses a file with a column its mapping does not name.

The table is unpartitioned and has no sort order. Data-file statistics fields are not written. Each metadata file lists one snapshot, with no parent snapshot and an empty metadata history: the copies of the files of a version before it are gone, so none is named as one that can be read. The metadata files, manifest list and manifest of the newest version and of the one before it are kept, for a reader that has just been handed the earlier one; those of older versions are deleted (every write used to leave three files there for good: 946 after 315 writes).

The table's location, its manifests and every data file are named by where they are, in full: `file://` and the whole path on local storage, `s3://<bucket>/<key>` with the storage's base prefix (which was left out) on S3 and MinIO, `gs://<bucket>/<key>` on GCS, and `abfss://<container>@<account>.dfs.core.windows.net/<key>` on Azure when the account's name is known. On local storage and on GCS and Azure they used to be paths relative to the storage root, which only this process understands. The local form is read back by pyiceberg in the test suite; the object-store forms are made from what the storage objects hold and have not been run against those services. A file that cannot be copied into `data/` makes no version (it used to be named where it lies in the table's own folder); the copy of a file the table no longer has is deleted when the version that does not name it is written, so `data/` holds the files the newest version names and no other. There is no catalog registration.

A mirror without a record (one the writer before this one left, or one whose record was lost) is made anew as the same table: its uuid, its sequence numbers and its versions count on, every file is copied again, and what was in `data/` and `metadata/` before is removed. A metadata version that is there above the record's (a write that stopped before its record) is never written over; the next version counts on from it.

If any standard-writing step raises, the public `write_iceberg_table` logs the failure, writes the fallback JSON representation and raises the failure again, so the write's output status is `failed`. This fallback records resource paths in a custom manifest and identifies itself as `iceberg-lite`. It does not provide the standard Avro manifest structure. `version-hint.text` then still names the last standard version, which is unchanged; `latest.json` names the fallback. Inspect `latest.json` and the generated metadata to determine what was published.

What the writer writes is read back by pyiceberg in the test suite, and its metadata, manifest list and manifest are checked field by field against the numbers the specification gives them.

### What readers were found to refuse

- pyiceberg (0.10) converts every column of a file before it reads the table's own: a file with a timestamp in nanoseconds or a duration is refused whether or not the schema has the column, and so is a table in which one file holds a column as a polars `Categorical` and another as a `String`. Both are that reader's; the metadata is the same for every reader.
- An Avro file that does not name its codec is one without compression by Avro's own rule; pyiceberg takes it for gzip. The manifests name theirs (`null`).

## 7. Logical and access-control limits

All mirror writers consume snapshot `resources`. Before they do, `mirror_live.live_snapshot` replaces every data file the table's deletion vector names rows of by a file that holds its live rows only, with its row count and size, and leaves a file with no row left out; so a mirror holds the rows a read of the table returns. A table without a deletion vector is mirrored from its own files, as before. The files made for this are kept beside the table, in `tables/<table>/mirror_live/`, named `<state>_r<rows>_s<bytes>_<data file>` where the state is the data file and how many of its rows the vector names: a later mirror of the same state finds them by a listing and reads nothing (on `LOCAL` storage the size in the name is compared with the file's, and a file whose write was cut off is made again), a file is made again only when more of its rows are deleted, and files of states the table has left are removed. A write that deletes rows of a mirrored table therefore reads and rewrites, for its mirrors, each file it took rows out of, under the table's lock: an upsert that replaces one row in each of eight files of 20,000 rows took 250 ms with a mirror where it takes 75 ms without (measured on a local disk). That is what a mirror of live rows costs a table whose rows are replaced. `SUPERTABLE_MIRROR_LIVE_ROWS=false` turns it off: the mirrors are then copies of the table's files as they are, as they were before, and show every deleted and replaced row until a compaction drains the vector. If the vector or one of those files cannot be read, no mirror is written and the last one stays. A file Arrow refuses (it does not read a fixed-size list holding a NULL that the engine wrote) is read by the engine's own reader, as it is by every read of a whole file the library makes ([data writer](06_data_writer.md)); before the mirror did that, such a table's mirrors stopped following it at its first delete. The Delta and the Iceberg mirror copy a file of live rows when it is new to them and remove its copy when the table has moved on to another (section 3); the Iceberg mirror used to keep every one of them (thirty small upserts turned 6 MB of table into 186 MB of mirror). A compaction of a table that is not mirrored, or of one mirrored with live rows off, removes what is left in `mirror_live/`.

Mirrors used to copy the files as they are: after an upsert a mirror held both the row that was replaced and the one that replaced it, and after a delete the deleted row, with row counts to match, until a compaction happened to drain the vector (by default once it holds a million rows).

Mirror files contain the physical columns, including `__rowid__` and `__timestamp__`. Apply access policy in the service that exposes them. For a legacy or unvouched deletion vector, each ID hides its row in any file, even when the pair names another live file. The set of deleted IDs identifies the cached live copies. Current vouched vectors retain per-file processing.

Delta and Iceberg record the latest native snapshot they processed, including successful no-op mirror steps. A version gap or an older mirror record triggers a log and copy reconciliation on the next mirrored mutation. See [upgrading mixed-version lakes](17_releases_of_two_ages.md).

Mirrors also do not enforce SuperTable RBAC when an external engine reads the files directly. Storage access and external-engine permissions must be configured independently. These representations are derived artifacts; the native snapshot and catalog remain the publication point for SuperTable reads. See [writing and compaction](06_data_writer.md) and [RBAC](11_rbac.md) for those behaviors.
