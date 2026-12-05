# Step 565 — I3: Iceberg pruning

**I3 of [`v0.9-scope.md`](./v0.9-scope.md).** A filter on a table `ScanIceberg` reads
skips the data files their manifest entries rule out, before any is opened.

## How

**The Parquet source learns file facts.** `parquet.Options.FileFacts(k)` gives file
k's `ColumnFacts` by column name:
- `Lower` and `Upper` bounds: int64 ticks, float64, or bytes;
- `Nulls` and `Rows` counts;
- a `MayEqual` check, for a bucket's hash.

`keepFile`, which already skipped Hive-partitioned files by their keys, now also asks
`factsMayMatch` of each conjunct. That walker sits beside the row-group pruner's
`mayMatch`, models the same expressions, and reuses its leaves: `prunable`,
`colAndLit`, `flipped`, `isInLits` and `boundsAllow`. A skipped file counts in
`FileStats`. The row-group path is unchanged.

**The Iceberg package builds the facts** (`facts.go`; level 47, as it now imports the
Parquet source):

- **Counts and bounds.** `record_count` and `null_value_counts` give the counts.
  `lower_bounds` and `upper_bounds` are decoded from Iceberg's single-value
  serialization by the column's type in the scan's schema. A promoted column's older
  files have 4-byte bounds, which are read. A NaN bound is refused, and so are a
  decimal's and a boolean's bounds. Columns are matched by field ID, so a renamed
  column's facts are its new name's and a dropped column's are not read.
- **Partition values.** Each manifest uses the spec named by the manifest list's
  `partition_spec_id`, or the default spec, or none where that is ambiguous. Each
  field is found by name in the entry's partition record:
  - **identity:** the value is both bounds, with no nulls;
  - **bucket[N]:** an equality's literal must hash to the file's bucket.
    `murmur3` is MurmurHash3 x86 32-bit, over an 8-byte little-endian long for
    integers, dates, times and µs timestamps, or over the bytes of strings and
    binary. Decimals and ns timestamps are not hashed;
  - **truncate[W]:** an integer gives the range [p, p+W−1]. A string or binary value
    gives a prefix, read as [p, successor(p)], or as exactly p where it is shorter
    than W;
  - **year, month, day, hour:** a range of days, or of µs or ns ticks (`timeRange`);
  - **a null partition value:** a column of nulls.

Facts from the manifest's bounds and from the partition values are intersected. A
date or time literal prunes only cast to the column's exact type, as for
`ScanParquet`: the folding from step 142 makes it a literal of the column's ticks.

## Tests

- **`TestIcebergPruningForPyiceberg`** runs in the oracle nested job, on the tables
  `iceberg_tables.py` writes. Two tables are new:
  - `prune_v2`, partitioned by truncate(10, id), truncate(2, s), month(d) and
    day(ts), with appends whose v and n differ;
  - `prunetime_v2`, partitioned by year(d) and hour(ts).

  Each filter's answer must equal the same filter over the whole table, read and then
  filtered: a differential, as step 71's for Parquet. A filter marked *skip* must
  rule out at least one file, so the differential is not of a pruner that prunes
  nothing. The filters cover:
  - every transform and the bounds and null counts;
  - promoted and added columns on `evolve_v2`;
  - is_in, OR, and the float `!=` the pruner must not use;
  - an equality on each of the 80 ids of `parts_v2`, so a bucket hash differing from
    pyiceberg-core's would drop a row.
- **`FuzzTimeRange`** holds `timeRange` to Go's time package: the ends of a range map
  to its ordinal, and the values just outside it to the ordinals beside it.
- **`FuzzSuccessor`**, and **`FuzzBoundOf`** on any bytes.

## Left

- Every data file's footer is still read at plan time, by the Parquet source's
  schema reconciliation, though Iceberg's schema is known. Pruning saves the data
  reads, not the opens.
- Partition fields are found by name, so a name a writer had to sanitise for Avro
  gives no facts.
- Neither case drops a row.

Nothing ran on the laptop; CI runs it all.
