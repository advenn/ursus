# Step 566 — I4: Iceberg deletes

**I4 of [`v0.9-scope.md`](./v0.9-scope.md).** A snapshot with format v2's position
and equality deletes reads without the rows they delete. Format v3's deletion vectors
are refused.

## Reading them

`Table.Files` (manifest.go, formerly `DataFiles`) reads delete manifests, content 1,
as well as data manifests. It returns each file with:
- its URI, as the manifest gives it;
- its data sequence number, inherited from the manifest list's where the entry gives
  none;
- its partition spec's ID and a key of its partition values (`partKey`);
- for an equality delete, its `equality_ids`.

A Puffin delete file is refused. So is a file of the wrong content for its manifest.

`Files.Applied` applies the spec's rules:
- a position delete applies to a data file whose sequence number is not above its
  own, and the scan then matches the path;
- an equality delete applies to a data file whose sequence number is below its own,
  in the same spec and partition, or in any partition where the delete was written
  unpartitioned;
- an equality delete whose partition cannot be told is refused. Applied everywhere it
  would drop rows the table holds; applied nowhere it would keep rows it deleted.

## Applying them

`icebergFrame` (iceberg.go):
- The data files no delete applies to stay one Parquet scan, so a table without
  deletes reads exactly as in step 565.
- **Position deletes.** A file they apply to is scanned alone. `WithRowIndex`
  numbers its rows; it is a predicate-pushdown barrier, so the numbers are the
  rows' positions in the file. The rows are anti-joined on `pos` with its position
  deletes' rows, filtered to its `file_path`, and that filter reaches the delete
  files' statistics. Such a file is read whole, as numbering its rows asks. A file of
  more than 2³² rows is refused, as the index is 32-bit.
- **Equality deletes.** The other files are grouped by the equality deletes that
  apply to them. Each group's scan keeps its file pruning (step 565) and is
  anti-joined with each set of equality columns, `JoinNullsEqual(true)`. The delete
  files are read by field ID, as data files are. An equality delete on a field the
  scan's schema lacks is refused.
- The groups are concatenated.

## Tests

pyiceberg 0.12 writes no merge-on-read deletes and reads no equality deletes. Spark
3.5.5 with Iceberg 1.9.1's runtime therefore writes the tables, in a new oracle job,
`iceberg-deletes` (`bench/scripts/oracle/iceberg_deletes.py`):
- **position deletes** from Spark's merge-on-read DELETE and UPDATE: unpartitioned,
  then in one partition of three, with an append between deletes;
- **equality deletes** committed through Iceberg's Java API (`FileMetadata`,
  `newRowDelta`), their Parquet files written by pyarrow with the table's field IDs:
  on id; on (kind, n) with nulls; and one partition-scoped. An append after them,
  re-inserting a deleted id, must survive;
- **a v3 table's deletion vector**, which must be refused. The case is left out,
  said so in the log, if the runtime writes no v3 table.

Each table's expected rows are its writes less its deletes, worked out by the script,
and Spark's own reading is asserted equal to them first. `TestIcebergDeletesForSpark`
holds ursus's reading of each table to those rows, whole and through a filter and a
projection.

## A Parquet bug the Spark tables found

The first run read none of Spark's data files: "column "id" uses the BIT_PACKED
encoding, which cannot be decoded". parquet-mr, the writer of Spark, Hive and
Iceberg's Java, lists the deprecated BIT_PACKED among a chunk's encodings for a v1
page's levels, even for a column of no level. `checkEncodings` refused it up front,
so every parquet-mr file was refused. BIT_PACKED is now allowed, as RLE is, because a
chunk's list does not say which pages used it for what. arrow-go's level decoder
reads it, step 517's own page reader already did, and a page whose values claimed it
is refused as it is read. The Spark tables are the test; FuzzScanParquet runs over
the change.

Nothing ran on the laptop; CI runs it all.
