# Step 561 — Parquet page indexes, written and read to skip row groups

**P4 of [`v0.9-scope.md`](./v0.9-scope.md), the second step** (559 bloom filters,
560 a decimal pruning fix found on the way, 562 pages skipped inside a row group).

## Writing

- `WithPageIndex(true)` (`WriteOptions.PageIndex`) turns on arrow-go's page index.
  The writer writes each column chunk's column index and offset index after the row
  groups. It is off by default, as pyarrow's `write_page_index`, so a file written
  without it is the same as before.
- A page index asked for with `WithStatistics(false)` is refused as a value error.
  The column index is each page's statistics.
- `WithDataPageSize(bytes)` (`WriteOptions.PageSize`) sets arrow-go's data page
  size, as Polars' `data_page_size`.
  - arrow-go checks a page's size every 1024 rows, so a page holds at least that
    many.
  - It also checks the size of the values alone, so rows of nulls amid values join
    the next page.
  - A size of 0 or less is refused.

## Reading

`mayCompare` asks the chunk's column index where its statistics allow a comparison,
an equality, an ordering or an is_in's literal. A group none of whose pages allows
it is skipped. The bloom filter (559) is asked after both.

`boundsAllow`, the comparison of a literal with [lo, hi], is split out of
`compareToStats`. A chunk's bounds and a page's are judged by one rule, the I3 rule
for a float's != among it.

**The column index is ursus's to read** (`readColumnIndex`, `decodeColumnIndex`):
- it must lie inside the file and be at most 64 MiB;
- it is decoded by the footer's `thriftReader`, with new `binary` and `i64`
  readers. Each list's count is bounded by the bytes after its header, and each
  binary by the bytes left;
- null pages, minimums and maximums must be one length, of at least one page, the
  null counts that length where present;
- each list must be of the element type parquet.thrift gives it;
- boundary_order, though unused, is required, as parquet.thrift has it.

Anything else is no index, and the group is read. Nothing is allocated beyond the
index's bytes and a slice header per page.

**A page's bounds** (`pageBounds`) are read by `statBounds`' rules:
- they are trusted only where the chunk's statistics are (`StatsSet`, arrow-go's
  sort order and writer checks);
- an unsigned or a decimal column (560) has none;
- a value of the wrong width, a NaN, or an empty string maximum (a value too long
  for a writer to keep, I4) is none;
- a number's bounds are trusted only from a known writer, as a chunk's are;
- a page of nulls alone allows no comparison.

arrow-go does not truncate page bounds; it drops one too long, which the empty-max
rule covers. Writers that truncate (parquet-mr) round the maximum up, which leaves
it a bound.

## Tests

**`TestColumnIndexAgreesWithArrowGo`** (internal) is the Go oracle:
- files ursus's writer wrote, with a page index, pages of 1024 rows, and a column of
  each of Int64, Int32, UInt32, Float64 and Float32 (NaN, ±0, ±Inf among them),
  String and Binary (with 5000-byte values) and Bool, nulls among them;
- every chunk's index is decoded by ursus as arrow-go's page index reader decodes
  it: pages, null pages, minimums, maximums and null counts;
- some chunk must have a page of nulls alone and some at least three pages.

**`TestColumnIndexRefusesCraftedIndexes`** (internal) lists the indexes that are
not read:
- lists of disagreeing lengths, or of no pages;
- a missing maximum list or boundary order;
- lists of the wrong element type, a struct where a list is due;
- a binary or a list claiming more than its bytes, and bytes that are not Thrift;
- an index placed at byte 0, outside the file, of no or negative length, or past 64
  MiB.

Each sits beside the same index well-formed, which is read.

**`FuzzColumnIndex`** decodes any bytes. The result must have lists of one length,
at least one page, and bounds inside the bytes. Its seeds are indexes ursus's writer
wrote.

**`TestParquetPageIndexPruningAgreesWithoutIt`** is a differential:
- three row groups of 4096 keys in two runs, 0 to 2047 and 5,000,000 to 5,002,047 past
  each group's base (8192 until step 562 cut the test to fit CI's race job);
- the keys as an Int64, an Int32, a Float64 and a zero-padded String;
- equalities in the gap and at held keys, at a page's edges and the runs' ends, every
  ordering at held keys, orderings at gap keys, is_in of gap keys and of a gap key
  and a held one, and pairs across columns;
- each must answer as the file read whole and filtered in memory, with one thread
  and four;
- each class must skip more row groups with the index than the same file without
  it, where statistics allow every gap key.

**`TestParquetPageIndexWritten`**: with the option, every chunk has both indexes,
the column index of more than one page, and arrow-go reads both; without it,
neither. Either file reads back as written.

**`TestParquetPageIndexOptionIsRefused`**: a page size of 0 or less, and a page
index without statistics, with nothing written.

Nothing ran on the laptop; CI runs it all.

## Left

- **Pages skipped inside a row group (562):** the offset index, and readers that
  skip rows.
- A page's null counts are read but not used: IsNull's chunk null count says as
  much for a group.
