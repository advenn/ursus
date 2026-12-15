# Step 576 — S1 of v0.10: SQL over one table

The first slice of [`v0.10-scope.md`](./v0.10-scope.md) §7: the surface, a parser,
a binder for one table, a recorded DuckDB corpus and a fuzz target.

**The surface** (`sql.go`): `NewSQLContext`, `Register` (a name registered again, in
any case, replaces its table: the scope's "refused" was changed, since a service
re-registers a table as its data changes), `Unregister`, `Tables`,
`Execute(ctx, query, args...)`, `LazyFrame.SQL(ctx, query, args...)` over `self`,
and `*SQLError{Line, Column, Err}`. A query binds against a snapshot of the tables;
every argument must be used.

**The parser** (`internal/sql`, level 1): a lexer (comments, quoted names, `''`
escapes, `?` and `$n`), a recursive-descent parser in PostgreSQL's precedence
(`//` at `*`'s level, `**` at `^`'s, `||` below `+`), bounded by length, tokens and
depth, and a printer of DuckDB's result names (`Name`, `Format`). What a later slice
binds is refused at parse time by name: JOIN, WITH, subqueries, LIKE, EXTRACT,
OVER, set operations, INTERVAL.

**The binder** (`sql_bind.go`, `sql_bind_expr.go`): one FROM table; WHERE; a
grouped query's keys and aggregates computed into `__sql_k…` and `__sql_a…` columns
and the select list, HAVING and ORDER BY bound over them by canonical text (a
column resolved, so `t.a` and `a` are one key); ORDER BY's other expressions as
hidden columns dropped after the sort; DISTINCT as `Unique`; LIMIT/OFFSET as
`Slice`. Literals take the type they meet: an integer the integer column's where it
fits, a string the date's or number's; `0.06` is a DECIMAL(3,2); IN and BETWEEN are
written as `=` and `>=`/`<=` so null answers stay three-valued. A type error is
placed at the SQL it came from.

**Tests.** `bench/scripts/oracle/sqlcorpus.py` (DuckDB 1.5.5, `duckdb==1.5.5` in the
oracle's requirements) records the `sqlcorpus` group: 60-odd queries over three
tables, among them the text of PDS-H q1 and q6 and h2o gb1–gb7 and gb10 over tables
of their shape, unaliased expressions whose names DuckDB prints in parentheses, and
21 refusals DuckDB answers and ursus refuses. `oracle_sqlcorpus_test.go` asks each of
`SQLContext.Execute`. `sql_test.go`: a differential against the DSL, the refusals'
kinds and places, and the context under concurrent use. `FuzzSQL`
(`internal/readfuzz`) seeds from the corpus and the bench's SQL.

The corpus's JSON is recorded by CI's oracle job, its first run, and committed.
Nothing ran on the laptop but `go build` and `go vet`.
