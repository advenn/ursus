# Step 563 — I1: the Avro spike, and the avroiceberg oracle group

**I1 of [`v0.9-scope.md`](./v0.9-scope.md).** Decision 1 of the scope: read Iceberg's
manifest lists and manifests with arrow-go's `arrow/avro` if it holds on real
manifests and under fuzzing, and with a reader of ursus's own only if it does not.

## The oracle group

`bench/scripts/oracle/avroiceberg.py` records 28 cases.

**The files.** pyiceberg 0.12.0 writes a format v1 table and a format v2 table in a
SQL catalog of its own:
- each partitioned by identity on a string and by bucket(4) on a long;
- appended to three times, a column added after the first append;
- rows deleted after the last.

Every Avro file under their metadata is a case: six manifests and four manifest
lists for each table. Beside them are one manifest and one manifest list of each
version rewritten by fastavro 1.14.0, once with deflate in 64-byte blocks and once
uncompressed in 16-byte blocks.

**The answers.** Each answer is fastavro's reading of the file, typed by its own Avro
schema: a map is a List of Structs of key and value, a union with null its other
branch.

**Made once.** pyiceberg writes snapshot IDs, UUIDs, times and paths that differ from
run to run. The first CI recording therefore never matched the committed one. A
recording now takes the committed JSON's files as they are and only asks fastavro
again. `URSUS_AVRO_REGENERATE=1` makes new files. pyiceberg's bucket transform needs
`pyiceberg-core`, installed with it.

## The spike

**On real manifests.** `oracle_avroiceberg_test.go` reads every case through
arrow-go's OCF reader into `ScanArrowRecords`. All 28 equal fastavro's reading on
CI: records, the manifest entries' nested data_file structs, Iceberg's int-keyed maps
(arrays of key and value records) and null unions.

**Under fuzzing.** `FuzzArrowAvro` (internal/readfuzz), seeded with the 28 files,
reads any bytes through the reader under fuzzcheck's limits: 10 seconds, 64 MiB plus
1 KiB a byte of input, no panic out of the API, no goroutine left running.
- 30 seconds on the PR found nothing;
- a 5-minute dispatched run found nothing, in some 44,000 executions;
- FuzzScanIPCFile made some 70,000 in the same run, so the pace is a fuzzcheck
  target's, not a stall.

**The cost the scope did not foresee.** The scope said arrow-go's reader would cost
Iceberg no new dependency. Importing `arrow/avro` adds ten modules to the build:
- hamba/avro and twmb/avro;
- json-iterator, with modern-go's reflect2 and concurrent;
- tidwall's gjson, sjson, match and pretty;
- go-viper's mapstructure.

The reader also starts two goroutines for each file it reads.

## The decision

The maintainer was asked, with ursus's own decoder recommended against the
dependencies (as step 556 kept pqarrow out). On 2026-12-04 the maintainer chose
arrow-go's `arrow/avro`, as decision 1 reads. I2 reads manifests through it. The
group and the fuzz target stay as its tests, and as the oracle for any later reader.
The ten modules are in `go.mod`, indirect, test-only until I2 imports the reader
outside a test.

Nothing ran on the laptop; CI runs it all.
