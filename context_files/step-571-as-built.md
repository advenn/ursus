# Step 571 — I5, fourth part: an Iceberg table's partitions overwritten alone

**I5 of [`v0.9-scope.md`](./v0.9-scope.md), its last part.** After step 571,
`SinkIceberg` can do three things to a table of a path: append, overwrite it whole,
and replace its partitions. Catalogs and storage are I6.

## The option

`WithIcebergOverwritePartitions()` (New in 0.9.1) works like Spark's
`overwritePartitions()` and pyiceberg's `dynamic_partition_overwrite`. It replaces
the rows of each partition the query writes to and keeps every other partition's.

The edge cases follow Iceberg's Java `ReplacePartitions`:
- **An unpartitioned table** is overwritten whole: its one partition is the table.
- **A file of an earlier spec** is kept. Its partition is not the default spec's.
- **A result of no rows** writes to no partition, so it makes no snapshot.

Given with `WithIcebergOverwrite`, it is refused with an `ErrValue`.

## The commit (`internal/source/iceberg/write.go`)

`Commit` keys each data file it writes by its partition's values (`tupleKey`). These
are the same keys `Partitions` gives rows; a key is now length-prefixed text, so no
two tuples share one.

**`replacedManifests`** replaces step 569's `deletedManifests`. It takes a `drop`
predicate over a partition's values; nil drops everything, which is the full
overwrite. For each manifest of the parent snapshot:
- **No live file** (added and existing counts 0): left out. Its DELETED entries
  belong to its own snapshot.
- **Another spec:** carried over. A full overwrite still refuses it.
- **Of the default spec,** it is read:
  - each live file that `drop` holds becomes a DELETED entry of the new snapshot,
    data and delete files alike;
  - if any file was dropped, its other live files become EXISTING entries (status
    0). Each keeps its snapshot ID, data sequence number and file sequence number,
    with inherited numbers made explicit. That way a delete file kept in a partition
    not replaced still applies to the data files it applied to;
  - if no file was dropped, the manifest is carried over as it is.

Rewritten entries go into two manifests, one for data files and one for delete
files. Each manifest-list entry counts its existing and deleted files and rows. Its
`min_sequence_number` is the minimum over its live files, as Java's `ManifestWriter`
takes it. A higher one would let a reader skip delete files that still apply.

**The snapshot summary** has `operation` overwrite and `replace-partitions` true, as
Java's. Its totals are the parent's plus the added and minus the deleted:
`total-records`, `total-data-files` and `total-delete-files`. Appends now carry
`total-delete-files` too.

## Tests

- **`TestSinkIcebergOverwritePartitions`**, on a path table partitioned by identity(n)
  and month(d) (`specTable`, which `partitionedTable` now uses):
  - The table gets two appends, then the rows of ids 10 to 49 again under new ids.
    Their partitions include null n in January and February.
  - It must read as `replacedRows`: an anti join with nulls equal on the
    partitions' keys, n and year·12 + month. These are ursus expressions that don't
    use the partition code.
  - The snapshot before reads as before. The summary's operation, flag and
    `total-records` are checked against the expected rows.
  - A replacement of no rows makes no v5; both options together are refused; an
    unpartitioned table's replacement reads as an overwrite.
- **In the iceberg-deletes job**, Spark makes `replace_v2` and its twin
  `replace_twin_v2`, both the same: partitioned by kind and months(d),
  merge-on-read.
  - Both get the same DELETE (kind a, ids under 30: position deletes in January to
    March) and UPDATE (null kind, ids over 40: May and June).
  - `TestIcebergDeletesForSpark` reads `replace_v2` first.
  - `TestIcebergSinkForSpark` then replaces its partitions with 30 rows of kinds a,
    c and null, dated January and February. It holds the result to `replacedRows`.
  - `iceberg_check_writes.py` replaces the twin's partitions with the same rows
    through Spark's `overwritePartitions()`. The twin must then hold ursus's
    expected rows, and `replace_v2` must read the same in Spark and pyiceberg.
  - The (a, March) delete file shares a manifest with the dropped (a, January) and
    (a, February) ones. It stays as an existing entry and must still apply.

Nothing ran on the laptop; CI runs it all.
