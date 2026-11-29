# Step 554 — Parquet write options for each column, and key-value metadata

**P5 of [`v0.9-scope.md`](./v0.9-scope.md), the first of v0.9's Parquet half.** It is
all additions: with no option, the writer writes the same file as v0.8.2.

## The API (all new in 0.9.0)

| Option or function | What it does |
| --- | --- |
| `WithCompressionLevel(n)` | the file's codec's level: gzip's 0 to 9, Brotli's 0 to 11, Zstandard's 1 to 22, as Polars' `compression_level` |
| `WithColumnCompression(name, c)` | one column's codec |
| `WithColumnCompressionLevel(name, n)` | one column's level, within its codec's |
| `WithColumnEncoding(name, e)` | one column's values in `ParquetPlain`, `ParquetDeltaBinaryPacked`, `ParquetDeltaLengthByteArray`, `ParquetDeltaByteArray` or `ParquetByteStreamSplit`, without a dictionary, as pyarrow's `column_encoding` |
| `WithColumnDictionary(name, on)` | one column's dictionary on or off |
| `WithParquetMetadata(kv)` | key-value metadata in the footer, its keys in order, as Polars' `metadata`; each call adds its keys, a later value replacing an earlier |
| `ParquetMetadata(ctx, path)` | a file's key-value metadata, its footer walked as a scan walks it; a key held twice answers its last value |

`ParquetEncoding` is an alias of the internal `parquet.Encoding`, as `CSVCompression`
is of csv's, so the public API names no further arrow-go type.

## How

`internal/source/parquet/writeopts.go` turns the options into arrow-go's writer
properties (`WithCompressionLevel`, `WithCompressionFor`, `WithCompressionLevelFor`,
`WithEncodingFor`, `WithDictionaryFor`), one per leaf of each named top-level column.
A Struct's fields and a List's element are its leaves, found through
`schema.NewSchema` of the root the writer already builds.

Everything is checked in `NewWriter`, after the query compiles and before it runs, so
a refusal writes nothing. arrow-go checks none of it: a level it passes on, an
encoding its encoder panics on, a dictionary encoding it panics on as a fallback.

- **A level** must lie within its codec's. A codec of no levels (uncompressed, Snappy,
  LZ4_RAW) refuses any. Both are `ErrValue`.
- **An encoding** must be one arrow-go v18.9.0's writer writes for each of the column's
  leaves' physical types (`typed_encoder.go`), else `ErrUnsupported`, naming the leaf:
  - PLAIN: every type;
  - DELTA_BINARY_PACKED: INT32 and INT64;
  - DELTA_LENGTH_BYTE_ARRAY and DELTA_BYTE_ARRAY: BYTE_ARRAY;
  - BYTE_STREAM_SPLIT: INT32, INT64, FLOAT, DOUBLE and FIXED_LEN_BYTE_ARRAY.
- **An encoding turns the column's dictionary off**, as pyarrow requires.
  `WithColumnDictionary(name, true)` beside it is an `ErrValue`.
- **A column the frame does not have** is an `ErrSchema`.
- **The metadata key `ARROW:schema`** is an `ErrValue`. The writer writes it itself
  for an Array column (step 341), first, before the caller's keys in order.

`Source.Metadata` (`metadata.go`) opens the first file with `openFile`, so the footer
is walked first and a decoder's panic is the file's corruption, as for a scan.

## Tests

The tests are in `parquetwriteopts_test.go`. Each writes a frame drawn from a seed
(integers of 16, 32 and 64 bits, floats, strings, binary, Booleans, a Date, a
Datetime, a Decimal, a Struct and a List, with nulls) and holds the file to two
oracles: ursus's reading of it, which must be the frame written, and arrow-go's
reading of its footer.

- **Encodings:** every encoding for every column. Taken, the leaves are in it with no
  dictionary page, and the frame reads back. Refused, it is `ErrUnsupported` and no
  file. Each encoding is taken by some column.
- **Codecs:** each codec for a flat column and a Struct: its leaves are written with
  it and the rest with the file's.
- **Levels:** gzip, Brotli and Zstandard at both ends, for the file and for one column.
  Each reads back, and the highest writes no more than the lowest (gzip's 0 stores).
- **Refusals:** thirteen options refused with their kind, and no file written.
- **Defaults restated:** each column's codec the file's, its dictionary on, no
  metadata: each writes the same bytes as no option.
- **Metadata round trip:** generated keys in two overlapping calls read back merged,
  and arrow-go reads the keys in order. A file of none has none.
- **Another writer's file:** a file arrow-go writes with each key twice reads as
  arrow-go reads it, each key's last value.
- **A cut file:** a file cut at each byte of its footer and length is an `ErrIO`.

Nothing ran on the laptop; CI runs them.
