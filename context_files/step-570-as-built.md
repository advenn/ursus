# Step 570 — I5, third part: partitioned Iceberg tables written

**I5 of [`v0.9-scope.md`](./v0.9-scope.md).** `SinkIceberg` appends to, and
overwrites, a table partitioned by any of Iceberg's transforms. Overwriting only the
partitions written is step 571's.

## Partition values (`internal/source/iceberg/partition.go`)

**`partFields`** takes the table's default spec. For each field it finds:
- its source column, in the table's schema and among the frame's;
- its transform and Iceberg type;
- its Avro type, with the logical types Java's writers use: a date an
  `int`/`date`, a timestamp a `long`/`timestamp-micros` with `adjust-to-utc`.

Writable fields:
- **identity:** int, long, float, double, boolean, string, binary, date and
  timestamp(tz);
- **truncate:** int, long, string and binary;
- **bucket:** those and dates and timestamps;
- **year, month, day:** dates and timestamps;
- **hour:** timestamps;
- **void.**

Anything else is refused, decimals and times among them.

**`Partitions`** computes, for a batch of the written columns:
- each row's partition values, from `rawValues`: typed access per column, not per
  row;
- a key equal for two rows of one partition.

**`transform`** is Iceberg's arithmetic:
- bucket: Murmur3 of an 8-byte long, or of a string's or binary's bytes, which step
  565 held to pyiceberg-core;
- truncate: floored for integers, by code points for strings;
- year, month, day, hour: in UTC, floored before 1970.

**Partition records.** hamba/avro picks a union's branch by the Go value's type, and
a logical branch is named for its logical type (`int.date`). So a date or timestamp
value is written as `map[string]any{"int.date": v}`, which names the branch.

Files go under `data/<field>=<value>/...`, as Iceberg's writers lay them out.

## The write

- **`writePartitioned`** (root) splits each batch's rows by key with `kernel.Take`.
  Each partition streams to a Parquet writer of its own, opened on its first row, to
  a temporary name renamed at the end. Memory is a row group per partition written
  to.
- **`NewFile`** registers each file with its partition's values.
- **`Commit`** writes one manifest of every file: metrics from each footer, and the
  partition record.
- The manifest's partition record and `partition-spec-id`, and the list's
  `partition_spec_id`, are the table's default spec's. The list carries no partition
  summaries (null), which readers take as no manifest pruning.
- **An overwrite of a partitioned table** rewrites the parent's entries as DELETED
  (step 569), its partition records read back from arrow-go and wrapped again by
  `partitionRecord`.

## Tests

- **`TestSinkIcebergPartitioned`**: a path table whose spec has a field of each
  transform on each type it takes (`partitionedTable`).
  - Two appends read back as written.
  - A filter `id == k` finds each of its 60 rows through ursus's own partition
    pruning, which step 565 held to pyiceberg's partitions.
  - A full overwrite reads as its rows, and the snapshot before as the 60.
- **In the iceberg-deletes job**, Spark makes `spark_parts_v2`, partitioned by
  bucket(4, id), truncate(2, s), years(d) and days(ts), and `spark_hours_v2`, by
  months(d), hours(ts) and identity(n). `TestIcebergSinkForSpark` appends 30 rows to
  each. `iceberg_check_writes.py` reads both whole with Spark and pyiceberg. It then
  runs, for every third row, an equality filter on each of id, s, d and ts in both,
  which prune by the partition values ursus wrote: a value written wrong loses its
  row.

Nothing ran on the laptop; CI runs it all.
