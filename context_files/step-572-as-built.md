# Step 572 — I6, first part: Iceberg tables read through an `fs.FS`

**I6 of [`v0.9-scope.md`](./v0.9-scope.md).** Storage, through `fs.FS`, as every
other format's `…FS` scan. The REST catalog is step 573.

## The API

`ScanIcebergFS(ctx, fsys, dir, opts...)` (New in 0.9.1) reads a table as
`ScanIceberg` does, with the same options. `dir` is the table's directory, or one
metadata file under its `metadata/`. Every file is read through `fsys`. Data and
delete files go through `fsReaderAt`, as `ScanParquetFS` reads them: `ReadAt` where
the file has it, else read whole.

## Finding files (`internal/source/iceberg/table.go`)

A table's metadata names its files by URIs under its location, as the writer saw
them: `file:/…`, `s3://bucket/…`. In an `fs.FS` there is no such URI. So
**`Table.Name`** reads each file at its path below the location, under the table's
directory in the FS.
- Both URIs are taken as their host and path, with the scheme dropped. So
  `s3:`/`s3a:`, and `file:/`/`file:///`, are one.
- A path below the location that climbs out (`..`), or a file not below the
  location at all, is refused as unsupported.

This is what makes a table relocatable: copied out of S3, embedded, zipped or
mounted, it reads where it lies. An `fs.FS` over an object store, the caller's own,
reads a table in place. ursus still has no object-store client of its own.

**`LoadFS`** finds the current metadata through `fsys`: `version-hint.text`, or the
newest `v<N>`/`<N>-uuid` metadata file, as `Load` does on disk. `currentMetadata`
takes either. `Table` carries `FS` and its root. `Files` carries `FS` to the root
package, whose `icebergOpener` opens a file locally or through the FS. `readAvro`
became a `Table` method; the write side keeps a local wrapper.

## A fix: `file:` URIs taken as written

`LocalPath` used to decode a `file:` URI with `url.Parse`, so its `%XX` escapes were
undone. Iceberg's Java writers (through Hadoop's `Path`, which quotes `%`) and
pyiceberg (`urlparse`, never unquoted) take the path as written. And Iceberg escapes
partition values in directory names: `x/y` becomes `s=x%2Fy`, literally on disk. So
ursus looked for those files under the wrong name. This hit Spark's tables and the
files ursus appended to them (`partitionPath` escapes with `url.PathEscape`).

`splitScheme` now splits a URI by hand. `file:/p`, `file:///p` and `file://host/p`
are each `/p`, as written.

## Tests

- **`TestScanIcebergFS`**: a partitioned table SinkIceberg wrote, appended to twice
  and its partitions replaced, so it has DELETED and EXISTING entries.
  - It is read at its path four ways: whole, filtered on `id` (pruning), at its
    first snapshot, and from `v3.metadata.json` named.
  - It is then copied into an `fstest.MapFS` and its directory moved away. Each read
    through `ScanIcebergFS` must equal its path read.
  - With its location rewritten to `s3://elsewhere/…`, it is refused as
    unsupported; a rooted path is refused as a value error.
- **In the oracle jobs**, every table is read both ways: `TestIcebergDeletesForSpark`
  (Spark's position and equality deletes, partitions, DVs refused) and
  `TestIcebergTablesForPyiceberg` (pyiceberg's tables, snapshots, as-of). Each is
  read through `os.DirFS` of the directory above the table (`icebergFS`).
- **`escaped_v2`**, new in the iceberg-deletes job, is a Spark table partitioned by
  identity(s) over `a b`, `x/y`, `100%`, `ü`, `a+b`, `q=1&r` and `%2F`, with a
  position delete in `x/y`'s partition. It is the fix's oracle.

Nothing ran on the laptop; CI runs it all.
