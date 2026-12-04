# Step 560 — Decimals stored as integers lost rows to pruning

**A fix, found while designing page indexes** (P4 of
[`v0.9-scope.md`](./v0.9-scope.md)). Page indexes move to step 561, and skipping
pages inside a row group to 562; step 559's record gives the split.

## The bug

A DECIMAL of up to 18 digits can be stored in an INT32 or an INT64. Spark, DuckDB and
Apache Iceberg's writers store it that way, and ursus reads it as `Decimal(p, s)`
(`types.go`). Its statistics are the unscaled integers: 5.00 in a DECIMAL(10, 2) is
500.

`d == 5` meets 5.00 and 5 at a Decimal (`dtype.Promote`), and is true for 5.00. The
pruner took no account of the scale:
- `statBounds` read the chunk's `Int32Statistics` or `Int64Statistics` as integers;
- `litBound` read the literal 5 as an integer;
- `compareToStats` compared 5 with [500, 700] and skipped the group;
- the group's 5.00 was lost, silently: the Filter above never saw it.

Every comparison with an integer literal could do this: `d > 3`, `d < 600`,
`d != …`. A float literal could not, since `litBound` refuses a float against
integer bounds. A DECIMAL in a FIXED_LEN_BYTE_ARRAY, the form ursus and pyarrow
write, never had bounds (`statBounds`' default arm). It has been there since
row-group pruning (step 71). The pruning differential's fixtures had no decimal.

## The fix

`statBounds` gives no bounds for a column whose logical type, or, in an older file,
converted type alone, is DECIMAL (`isDecimal`), as it gives none for an unsigned
one. Comparisons on such a column read every group. `IsNull` and `IsNotNull` read
null counts, which the scale does not touch, and still prune.

Scaling the literal to the unscaled integers would keep the pruning. It is left: a
literal of more places than the column's, and rounding, need rules of their own, and
none of the Decimal pruning has a test yet.

Step 559's bloom filters never asked about a decimal (`bloomKey`'s default arm), and
its is_in pruning is limited to integers, strings and binary (`exactMembers`).

## Tests

`pruneDecimalFixture` (in `pruning_differential_test.go`) writes three row groups of
an INT64 DECIMAL(10, 2) and an INT32 DECIMAL(7, 3) with arrow-go's writer
(`writeRaw`), the layout Spark writes. `TestParquetPruningAgreesWithoutIt` runs every
comparison against:
- integers on the decimals' values and between them;
- the unscaled values (100, 500, 5000, …);
- floats;
- and is_null and is_not_null.

Each must answer as the file read whole and filtered in memory. The fixture went in
first, alone (PR #115's first commit), and CI ran it on the code before the fix: 49 of
1,147 predicates answered wrongly. Among them:
- `d64 == 5` returned 0 rows, want 1;
- `d64 < 3` returned 2, want 4;
- `d32 == 2` returned 0, want 1.

Nothing ran on the laptop; CI runs it all.
