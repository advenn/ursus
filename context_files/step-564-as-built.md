# Step 564 — I2: an Iceberg table, read

**I2 of [`v0.9-scope.md`](./v0.9-scope.md).** `ScanIceberg(ctx, location, opts...)`
reads an Apache Iceberg table of format v1 or v2 from local files.

## How it reads

`internal/source/iceberg` (level 45):

- **The metadata file** (`Load`). The location is a table's directory or one
  metadata file. In a directory, `metadata/version-hint.text` names the current file,
  as the Hadoop catalog writes it; without one, the metadata file of the highest
  version is current (`00003-<uuid>.metadata.json`, as the SQL, REST and Glue
  catalogs name them). At most 256 MiB is read.
- **The snapshot and its schema** (`Pick`). Current, or by ID
  (`WithIcebergSnapshot`), or as of a time (`WithIcebergAsOf`) from the snapshot log,
  or from the snapshots' own times where a writer keeps no log. A snapshot asked
  for is read in its own schema, as pyiceberg and Spark read it; the current one in
  the table's current schema. A table of no snapshot reads as no rows of its schema.
- **Types** (`Type`). Iceberg's to ursus's: a map as a List of Structs of key and
  value, as step 558 reads a Parquet MAP; uuid and fixed as Binary; time as
  Time(µs); timestamp(tz)(_ns) as Datetime in µs or ns, tz-aware as UTC. Every field
  nested in a struct or map is nullable, as the Parquet source reads every one.
  Nesting is bounded at 1,000. Variant, geometry and the other v3 types are refused.
- **The data files** (`DataFiles`). The manifest list (or v1's `manifests`) and
  each manifest are read through arrow-go's `arrow/avro` (step 563's decision). An
  entry of status 2 (deleted) is passed over. Refused as unsupported: a delete
  manifest or delete file (I4), a data file not in Parquet. A status or content that
  is not an integer is refused rather than read as 0, which would read a deleted
  entry as live or a delete file as data.
- **Storage.** `file:` URIs and plain paths; any other scheme is refused (I6).

The Parquet source then reads the files lazily, as `ScanParquet` reads files, with
filters and projections reaching them. Its `Evolution` gains `ByFieldID`: a file's
top-level column is named by the table's name for its field ID; a column whose ID
the table no longer has is named apart, and `IgnoreExtra` passes it over. With
`InsertMissing`, `UpcastInts` and `UpcastFloats`, a column added later is null in
older files and an int or float promoted is widened. A column of no field ID keeps
its name.

Not matched by field ID: a field nested in a struct, list or map (by name); a
decimal widened in precision is refused.

## Tests

- **pyiceberg's scans, live in CI.** `bench/scripts/oracle/iceberg_tables.py` has
  pyiceberg 0.12.0 write five tables in a SQL catalog, and read each scan to a
  Parquet file. The oracle workflow's nested job runs it, then
  `TestIcebergTablesForPyiceberg` reads each scan with `ScanIceberg` and holds it to
  pyiceberg's, sorted by id. The tables:
  - `evolve_v1` and `evolve_v2`: a rename, an added column, int→long and
    float→double, a column moved first, a dropped column and a new one of its old
    name; read current, at each earlier snapshot by ID, and as of the first;
  - `types_v2`: every type but uuid and v3's, structs, lists and maps among them;
  - `parts_v2`: identity and bucket partitions, rows deleted (copy-on-write);
  - `empty_v2`: never written.
- **Refusals and an empty table** (`iceberg_test.go`): hand-written metadata files,
  each refusal held to its error kind.
- **Fuzzing** (`FuzzMetadata`): any bytes parsed as metadata, its snapshots picked
  and its types mapped, without a panic; a seed nests a list 1,100 deep.

The tables are written fresh in each run, not recorded: pyiceberg's files carry IDs
and times that differ run to run (step 563), and a table is a directory of files.

Nothing ran on the laptop; CI runs it all.
