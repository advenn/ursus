---
description: >-
  SQL in ursus, the Go dataframe library: queries in DuckDB's dialect bound to a
  LazyFrame, tables registered by name, parameters, result names, what SQL covers,
  where DuckDB's rules hold and where ursus's do, and what is refused.
---

# SQL

A query in DuckDB's dialect binds to a `*LazyFrame`: the same plan the methods
build, so SQL shares the optimizer, the memory budget and the spilling, and its
result takes every method a frame takes. The examples ask of the
[joins chapter](joins.md)'s frames, five orders and four customers:

--8<-- "func.customers.md"

--8<-- "func.orders.md"

## Tables by name

`NewSQLContext()` holds tables by name: `Register(name, lf)` adds or replaces one,
`Unregister` drops it, and `Tables` lists them. `Execute(ctx, query, args...)` binds
a query against the tables registered when it is called, and returns its
`*LazyFrame`; nothing runs until it is collected. Names match whatever their case,
as DuckDB's do.

--8<-- "Example_sqlQuery.md"

A `SQLContext` is safe for concurrent use: a service registers a table again as its
data changes, and a query already bound keeps the table it saw.

## A frame's own SQL

`lf.SQL(ctx, query, args...)` asks a query of one frame, named `self`. `?` and `$1`,
`$2`, … are parameters: Go values bound as values, never spliced into the text, and
typed by where they stand, so a `time.Time` or a string compared with a DATE is a
date.

--8<-- "Example_sqlSelf.md"

`order` is a keyword, so the column is written `"order"`, as in DuckDB.

## Result names

An expression without an alias is named as DuckDB names it, its operators in
parentheses, so a query's columns are the ones DuckDB's would be:

--8<-- "Example_sqlNames.md"

## SQL and methods together

A query's result is a `LazyFrame`, so methods continue where the SQL stops, and
the optimizer plans the two as one query.

--8<-- "Example_sqlAndMethods.md"

## What SQL covers

- **Queries**: `SELECT` with `*`, `t.*`, `EXCLUDE` and `REPLACE`; `WHERE`;
  `GROUP BY`, `ALL` and positions among its forms; `HAVING`; `QUALIFY`; `ORDER BY`
  with `ASC`, `DESC`, `NULLS FIRST` and `LAST`, `ALL` and positions; `LIMIT` and
  `OFFSET`; `DISTINCT`; `WITH`; `UNION`, `INTERSECT` and `EXCEPT`, with `ALL`.
- **Joins**: `JOIN … ON` and `USING`, inner, left, right, full and cross; comma
  joins, ordered by the `WHERE` that links them; subqueries in `FROM` with an alias
  and its column names.
- **Subqueries**: a scalar subquery that is one aggregate; `IN` and `NOT IN`;
  `EXISTS` and `NOT EXISTS`; correlated by equalities, one level deep.
- **Windows**: `row_number`, `rank`, `dense_rank` and the aggregates over
  `PARTITION BY` and `ORDER BY`.
- **Expressions**: arithmetic, `||`, comparisons, `AND`, `OR`, `NOT`, `IS [NOT]
  NULL`, `IS [NOT] DISTINCT FROM`, `BETWEEN`, `IN` lists, `LIKE` and `ILIKE`,
  `CASE`, `CAST`, `TRY_CAST` and `::`, `EXTRACT`, `SUBSTRING(x FROM … FOR …)`,
  date and timestamp literals.
- **Aggregates**: `count` (with `*` and `DISTINCT`), `sum`, `avg`, `min`, `max`,
  `stddev` and `variance` (sample and population), `median`, `quantile_cont`,
  `corr`, each with `FILTER (WHERE …)`.
- **Functions**: `abs`, `floor`, `ceil`, `round`, `sqrt`, `exp`, `ln`, `log`,
  `log10`, `pow`, `sign`, `greatest`, `least`, `coalesce`, `nullif`, `lower`,
  `upper`, `length`, `left`, `right`, `substr`, `concat`, `date_part` and its
  shorthands, `year` to `second`, `quarter`, `dayofyear`, `dayofweek` and `isodow`.

PDS-H's 22 queries and h2o's 15 run as written, and CI checks their answers
against DuckDB's on generated data.

## Whose rules

Inside SQL, DuckDB's rules hold where ursus can keep them cheaply, and every one is
checked against DuckDB 1.5.5's own answers: nulls sort last; `/` of integers is a
float, and `//` and `%` truncate as DuckDB's do; `count` is a BIGINT and an integer
`sum` a HUGEINT; `0.06` is a DECIMAL and an integer literal an INTEGER where it
fits; a DECIMAL's arithmetic has DuckDB's widths; a date less a date is days, and a
date plus an integer a date; `IN` and `NOT IN` are three-valued; an integer is true
where it is not 0.

Where DuckDB's rule would cost every query, ursus's stands, documented: integer
overflow wraps where DuckDB raises an error; NaN follows IEEE, where DuckDB sorts it
last and finds it equal to itself; `sqrt` of a negative number is NaN and `ln` of 0
is -Inf, where DuckDB raises an error; a DECIMAL quotient is the DOUBLE nearest the
exact one, where DuckDB's can differ in the last bit; text cast to a number or a
date reads by ursus's grammar.

## What is refused

SQL outside what ursus answers is refused by name with `ErrUnsupported`, and every
refusal is a `*SQLError` carrying its line and column:

--8<-- "Example_sqlRefused.md"

Among the refusals in 0.10: recursive CTEs, `LATERAL`, `VALUES`, `PIVOT` and
`UNPIVOT`, `GROUPING SETS`, `ROLLUP` and `CUBE`, window frames, an aggregate of a
window in a grouped query, `NATURAL`, `SEMI`, `ANTI`, `ASOF` and `POSITIONAL` joins,
struct and list syntax, collations, `TABLESAMPLE`, `LIMIT … PERCENT`, a correlation
that is not equalities or is two levels deep, `QUALIFY` or `OFFSET` in a correlated
subquery, `%` of a DECIMAL, and duplicate result names. A query that is not SQL is `ErrValue`, and a name that names nothing
`ErrSchema`, with the nearest name as a hint.

SQL reads only the tables registered with it: no file paths, no table functions,
no `ATTACH`, `INSTALL`, `SET` or `PRAGMA`, so a [service](services.md) can run SQL
it did not write. One statement a call; DDL, DML and `EXPLAIN` are refused.
