# Step 568 — I5, first half: Iceberg appends

**I5 of [`v0.9-scope.md`](./v0.9-scope.md), its first half.** `SinkIceberg(ctx,
location)` appends a query's rows to an Apache Iceberg table of a path, or makes the
table. Overwrites and partitioned tables are step 569's.

## The table of a path

A table of a path is laid out as Hadoop's catalog and Spark's lay one out: its
`metadata/` holds `v<N>.metadata.json` and `version-hint.text`. `pathVersion` takes
the hint's version, or the newest file's where the hint is stale or missing. A
metadata file of another name (`00001-<uuid>.metadata.json`) means a catalog holds
the table's pointer. Such a table is refused, as writing beside the catalog would
fork it. Catalogs are I6.

## A write (`internal/source/iceberg/write.go`)

1. **`PlanWrite`.**
   - **A new table:** each of the frame's columns gets an Iceberg type
     (`icebergType`):
     - integers up to 32 bits become int; Int64 and Uint32 become long;
     - Categorical and Enum become string;
     - a Datetime up to µs becomes timestamp, or timestamptz with a zone. The zone is
       kept as the column's label, since the file holds UTC instants;
     - a Time up to µs becomes time; a Decimal stays a decimal.

     Uint64, ns times and datetimes, nested columns and Null are refused. The table
     is format v2, unpartitioned, its columns optional and numbered from 1.
   - **An existing table:** it must be format v2 and unpartitioned. Each frame column
     must be one of its columns by name, of its type or widened without loss: int to
     long, float to double, or a zoned Datetime of the same unit. Every required
     column must be in the frame.
2. **The data file.** The root's `SinkIceberg` casts the columns and writes one
   Parquet file under `data/` through `SinkParquet` and `WithParquetFieldIDs`.
3. **`Commit`.**
   - `dataMetrics` reads the file's footer: its record count and size, and each
     column's sizes, value and null counts, and bounds in Iceberg's single-value
     serialization. Strings and binary are cut to 16 characters or bytes, the upper
     bound rounded up a code point. Decimals and booleans get no bounds.
   - The manifest, of one ADDED entry with its sequence number inherited, and the
     manifest list are written by hamba/avro's OCF encoder.
   - Its `FullSchemaMarshaler` keeps the schema's `field-id` attributes in the
     header, which Iceberg readers map fields by; the default marshaler drops them.
   - The list carries the parent snapshot's manifests over. Each field is read by its
     v2 name or an older writer's (`added_data_files_count`), and one of neither is
     refused: a count read as 0 would tell a reader to pass the files over.
   - The metadata, decoded with `UseNumber` and its unknown fields kept, gains the
     snapshot, snapshot log, `main` ref, metadata log and sequence number.
4. **The commit.** `v<N+1>.metadata.json` is made by `os.Link` of a temporary file,
   which fails where the name exists. That is another writer's commit: the error
   wraps `ErrCommitConflict` (public as `ErrIcebergCommitConflict`), and the
   manifest, list and data file are removed. Then `version-hint.text` is replaced,
   and a `.version-hint.text.crc` beside it, Hadoop's local file system's checksum,
   removed. The first CI run against Spark found it stale: Hadoop logged a checksum
   error and listed the directory instead, which read the right version anyway.
   A result of no rows makes no snapshot; a new table is still committed.

hamba/avro was in the build through arrow-go's reader. It is imported directly now,
and its OCF package brings golang/snappy, an eleventh module.

## Tests

- **`TestSinkIcebergRoundTrip`**: three appends to a new table, one of no rows,
  read back by `ScanIceberg`. The expected rows are the frames written, cast as
  Iceberg holds them. A table of no rows reads as its columns.
- **`TestSinkIcebergRefusesALateCommit`**: two writes planned on one version. The
  second to commit is refused with the conflict error and its data file removed, and
  the table holds the first alone.
- **`TestSinkIcebergIsRefused`**, each refusal by its kind:
  - a table of format v1, a partitioned table, or a catalog's;
  - a column the table lacks, or one of a narrower type there;
  - a required column missing;
  - a Uint64 or a List column.
- **An independent read, in the oracle's iceberg-deletes job.**
  - `iceberg_deletes.py` has Spark make `spark_made_v2`.
  - `TestIcebergSinkForSpark` appends to it, and makes `ursus_made_v2` in Spark's
    catalog in two appends.
  - `iceberg_check_writes.py` reads both with Spark (Hadoop catalog) and with
    pyiceberg (`StaticTable`, from the newest metadata file), and holds them to the
    rows written.

Nothing ran on the laptop; CI runs it all.
