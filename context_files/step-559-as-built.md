# Step 559 — Parquet bloom filters, written and read to skip row groups

**P4 of [`v0.9-scope.md`](./v0.9-scope.md), the first of three steps.** P4 asks for
page indexes and bloom filters, read to skip and written, each guarded with a fuzz
target. It is split by what each part touches:

- **559, bloom filters:** written, and read to skip row groups. A filter answers for
  a whole row group, so it fits the pruner as it is.
- **560, page indexes:** written, decoded and guarded, and read to skip row groups
  whose every page is ruled out.
- **561, pages skipped inside a row group:** the readers learn to skip rows, which
  none can today.

## Writing

`WithColumnBloomFilter(name, fpp)` (`ColumnOptions.BloomFPP`) turns on arrow-go's
bloom filter for each leaf of the column, with a false-positive rate fpp. It also
turns on the adaptive filter, which sizes each row group's filter to the distinct
values it holds, up to arrow-go's 1 MiB. Without that, arrow-go makes every filter
1 MiB, whatever the group holds.

A rate that is not strictly between 0 and 1 (NaN and infinities among them) is
refused as a value error, and a column the frame lacks as a schema error, before the
query runs, as the other column options are.

## Reading

### Where it asks

`mayMatch` asks the bloom filter only where the statistics say maybe:

- an equality `col == lit`, either way round;
- `col.is_in(v1, v2, …)` of literal values. This is now prunable on its own:
  - the statistics rule out a group none of whose values is inside its range;
  - the bloom filter rules out a group none of whose in-range values it may hold;
  - a null among the values matches no row (`nulls_equal=False`), so it is dropped;
  - an is_in of nulls alone is not claimed.

is_in is claimed only on integer, string and binary columns (`exactMembers`). It
decides membership by the encoding group_by uses, where a NaN finds a NaN, and a
float's bounds leave NaN out.

### The filter is read by ursus

`readBloom` reads the filter itself, not through arrow-go's reader:

- `bloom_filter_offset`, and `bloom_filter_length` where the footer has one, must lie
  inside the file;
- the header is walked by `thriftReader`, the footer walk's reader (`bloomHeader`);
- `numBytes` must be a positive multiple of the 32-byte block, at most 128 MiB (the
  spec's limit) and no more than the bytes after the header;
- each union (algorithm, hash, compression) must have exactly one member set, the
  spec's first: SPLIT_BLOCK, XXHASH, UNCOMPRESSED;
- where the footer gives no length (writers before parquet-format 2.10), the header
  is read from at most 64 bytes, then the bitset it sizes.

A filter that fails any of these is no filter: the group is read, as with absent
statistics. Nothing is allocated before the file is known to hold the bytes claimed.
An encrypted chunk's filter is not read.

The file's reader is reached through arrow-go's `GetBloomFilterReader().Input`.
`openFile` calls it once at open, so arrow-go's lazy assignment happens before the
parallel reader shares the file.

### The value hashed is the value stored

`bloomKey` gives the bytes a writer hashed: the value's PLAIN encoding in the
column's physical type, hashed with XXH64 (`cespare/xxhash`, now a direct dependency;
it was already in the build through arrow-go).

- Int8, Int16, Int32, UInt8, UInt16 and UInt32 are INT32's 4 bytes: a UInt32 is the
  INT32 of its bits.
- Int64 and UInt64 are INT64's 8 bytes.
- String and Categorical are BYTE_ARRAY's bytes, from a string literal; Binary from a
  []byte one.

An integer literal of any Go type is taken by value: an int64 5 against an Int8
column is the INT32 5. A literal outside the column type's range, a float, a temporal
value, a column read in another type than the file's (`fileLayout.from`), or a
physical type that is not the one expected, is not asked, and the statistics decide
alone.

## Tests

**`TestBloomAgreesWithArrowGo`** (internal) is the Go oracle:
- files ursus's writer writes, of seven columns of each type above with nulls, at
  three rates;
- for every row group and column, the pruner's own check (`blooms`) answers as
  arrow-go's reader of the same filter (`TypedBloomFilter.Check`);
- it is asked for each value written and for 400 values drawn afresh, mostly
  absent, and each value as a literal of every Go type that holds it;
- a value written is never ruled out, and every chunk but an Int8's rules out some
  absent value, so the filters are read, not passed over.

**`TestBloomRefusesCraftedFilters`** (internal) lists the filters that are not read:
- one placed at byte 0, before the file or at its end;
- a negative length, or one past the file;
- a bitset of 0, 31 or 48 bytes, a negative one, or one past the file or past 128
  MiB;
- an algorithm, hash or compression other than the spec's, a union with no member
  or two, a header missing a field, and bytes that are not a header.

Each case sits beside the same filter well-formed, which is read, with its length and
without.

**`FuzzBloomFilter`** reads any bytes at any offset and length. The result must be a
bitset of whole blocks inside them, or no filter. Its seeds are filters ursus's writer
wrote.

**`TestParquetBloomFilterPruningAgreesWithoutIt`** is a differential, as
`pruning_differential_test.go` is:
- eight row groups, each holding every column's least and greatest value, so its
  statistics rule nothing out, and keys of its own between them;
- equalities at keys held and at keys in no group, and is_in of absent keys and of
  keys in one group and in two, on Int64, Int32 (with Int64 literals too), UInt32
  past 2^31, String and Binary; pairs across columns; and a Float64 column's, which
  is not asked;
- each must answer as the file read whole and filtered in memory, with one thread
  and with four, so the parallel reader's path is run too;
- each class must skip row groups; the same file written without filters must skip
  none, so the skips are the filters'.

**`TestParquetBloomFilterWritten`**: each named column's leaves, a Struct's fields
among them, have a filter in every row group, and no other leaf does. arrow-go reads
each, and the file reads back as written.

**`TestParquetBloomFilterOptionIsRefused`**: the rates and the unknown column
above, with nothing written.

Nothing ran on the laptop; CI runs it all.

## Left

- Page indexes (560), and skipping pages inside a row group (561).
- A temporal column's filter: a time.Time literal carries no ticks for the pruner
  yet, here or in the statistics.
- A float column's filter: -0 equals 0 and hashes otherwise, so it is not asked.
