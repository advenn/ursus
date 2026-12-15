# Step 579 — S4 of v0.10: windows, QUALIFY, set operations

The fourth slice of [`v0.10-scope.md`](./v0.10-scope.md) §7, without the random
emitter, which is now step 580 (v0.10.0's preparation 581): a second qcheck emitter
is a step of its own.

**The parser**: a call may take `OVER ( [PARTITION BY …] [ORDER BY …] )`, a
`Window` on `Func`; a frame (ROWS, RANGE, GROUPS) and a named window are refused.
`Children` of a windowed call holds its partition and order expressions, so
aggregates inside them (`rank() OVER (ORDER BY count(*))`) are the query's. A
`Select` has `Qualify`. A `Query` is a `Body` or a `Set` (`SetOp`: UNION [ALL],
INTERSECT, EXCEPT; INTERSECT binds tighter; ALL only for UNION; BY NAME and a
parenthesized operand refused); ORDER BY and LIMIT belong to the whole. The printer
names a window as DuckDB does: `row_number() OVER (PARTITION BY s ORDER BY id
DESC)`.

**Windows** (`sql_bind_window.go`): `isAggregate` is false for a windowed call.
Each window function is a column computed after grouping and HAVING, before
QUALIFY and the projection. `row_number` is `CumCount` of a row index over the
window's partition and order (keys nulls last unless written); `rank` the least row
number over the partition and the ORDER BY values, nulls peers of each other;
`dense_rank` the running sum of "this row begins a peer group", the window's order
broken by row number. An aggregate over `PARTITION BY` is the aggregate `.Over` the
partition; with ORDER BY (a running aggregate) it is refused, and in a grouped query
too. QUALIFY may name the select list's aliases (`sqlBinder.aliases`).

**Set operations**: each side bound, its columns cast to the two sides' supertype
and named as the left side's; UNION ALL is `Concat`, UNION `Concat` then `Unique`,
INTERSECT and EXCEPT a semi and an anti join of the left side's distinct rows on
every column, nulls equal. ORDER BY and LIMIT over the result bind as over a table
of its columns (a synthetic WITH entry).

**corr**: `Corr` of the pairs where neither side is null, as Float64.

**Tests**: `sqlcorpus` gains 21 cases (windows, QUALIFY, set operations, corr), h2o's
gb8 and gb9, and six refusals; the old `OVER` and `UNION` refusals go.
