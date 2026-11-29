# Step 553 — the two checks step 549 left untested, tested again

**Tests only.** Step 549 took the fuzz seeds out of the repository and, with them,
the only cases of two checks. Each now has a case built in Go, as ursus's own check
of input it did not write.

- **A row group that lists no column chunk** (step 521's `checkRowCounts`), through
  the public API again: `pqForged` gains `noChunk`, a row group listing no column
  chunk for a schema of one column, its pages in the file and named by none.
  `TestARowGroupMissingAColumnChunkIsRefused` (readfuzz) builds it in each kind of
  chunk's file (`pqIndexKinds`), whose honest twin must read. The read on one thread
  and on four and `Count` must each be refused as corrupt, an `ErrIO`, within
  fuzzcheck's bounds. pyarrow 25.0.1 refuses such a file ("The file only has 0
  columns").
- **A record batch's field nodes past their bytes** (step 519's walk):
  `TestForgedMetadataIsRefused` (arrowmeta) gains two cases, the nodes of a record
  batch and of a dictionary batch, each count forged to 2^31−1. The walk must refuse
  each, in a file and in a stream, KindIO, as corrupt.

Nothing ran on the laptop; CI runs both.
