# Step 569 — I5, second part: Iceberg overwrites

**I5 of [`v0.9-scope.md`](./v0.9-scope.md).** `WithIcebergOverwrite()` makes
`SinkIceberg` replace a table's rows with the query's, as Polars'
`write_iceberg(mode="overwrite")`. Partitioned tables, and overwriting their
partitions, are step 570's.

## The commit

`Commit` keeps a `change`, the files and rows it adds and deletes, which becomes the
snapshot's summary.

**An append** carries the parent snapshot's manifests over, as in step 568.

**An overwrite** carries none over. `deletedManifests` reads each parent manifest's
live entries and writes them again with status DELETED: data files in a data
manifest, delete files in a deletes manifest. Each keeps its own data and file
sequence numbers, or the manifest's where it had none, as the spec asks of a deleted
entry. Their manifest list entries count the files and rows deleted and add nothing.

Iceberg's own writers record an overwrite this way, and expire-snapshots and
incremental readers rely on it. A snapshot that merely left the old manifests out
would read the same, but hide what it removed.

**Re-encoding the records.** Each data_file record is taken from arrow-go's reading
of the manifest:
- `toAvro` turns arrow values back into what hamba/avro writes: a struct a map, a
  list or an int-keyed map a slice, a date its days, a timestamp its ticks.
- `dataFileRecord` keeps the fields `manifestEntrySchema` writes. A missing field is
  null, a v1 file's missing content is 0, and a record without its path, format,
  record count or size is refused.
- A partition value, or a parent manifest of another partition spec, is refused
  until step 570.

**An overwrite of no rows** writes no data file, and still commits the snapshot of
deletions: the table is emptied. **The summary** of an overwrite carries the
deleted-data-files, deleted-records and removed-delete-files counts, and totals of
its own rows alone.

The overwritten files stay on disk for the snapshots before, and time travel still
reads them.

## Tests

- **`TestSinkIcebergOverwrite`**: two appends, then an overwrite, which reads as its
  rows alone. The second snapshot, by ID, still reads the 30 rows it replaced. An
  overwrite of no rows empties the table, and an append after it reads as its rows.
- **In the iceberg-deletes job**, `TestIcebergSinkForSpark` overwrites `eq_v2`, the
  table of equality deletes. Spark and pyiceberg read the new rows alone. pyiceberg
  refuses a live equality delete, so its reading also shows the delete files were
  marked deleted.

Nothing ran on the laptop; CI runs it all.
