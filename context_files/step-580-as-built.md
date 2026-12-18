# Step 580 — v0.10's random emitter: qcheck plain

The emitter of [`v0.10-scope.md`](./v0.10-scope.md) §5 item 4, its own step since
579's re-split: qcheck's random queries written as plain DuckDB SQL, answered by
ursus's `SQLContext` and by DuckDB, with qcheck's comparison and shrinker. Nothing
was run on the laptop; CI ran everything.

## What it is

**`qcheck/sqlplain`** writes a core qcheck query (step 512's generator, the base
types) as plain SQL: no macros, no hidden columns, nothing bending DuckDB toward
ursus, the opposite of sqlgen, whose SQL computes ursus's answer. The tree is only
a source of query shapes. Each frame operation is a CTE holding the columns
`ast.Schema` gives it, under their names (WithColumns one CTE a column, as its
expressions read the ones before); GROUP BY by position; a semi join `IN
(subquery)`, an anti join a correlated `NOT EXISTS`; a Head or a Slice orders its
input by the Sort right below it, then by every column, so both engines keep the
same rows whatever order ties take; a root Sort orders the answer so, and it
compares row by row, any other as a multiset. Integer literals are bare (MinInt64
as `-9223372036854775807 - 1`), floats `CAST('text' AS DOUBLE)`, as a bare decimal
is a DECIMAL.

**Rules** (`sqlplain.Rules`), each counted in a run's summary:

| Rule | What |
| --- | --- |
| X-NAN-CMP | a comparison with a float side: NaN equal and greatest in DuckDB, IEEE in ursus (scope §4) |
| X-INT-WRAP | DuckDB raised an overflow, which ursus wraps (scope §4): counted at run time |
| X-ZERO-KEY | a float key in ORDER BY, ON, IN and count(DISTINCT) is `(x + 0.0)`: -0 and +0 one key in ursus, two in DuckDB |
| X-CAST-ROUND | float to integer: DuckDB rounds, ursus's cast is exact or null |
| X-PARSE | text to a number, Boolean or date: DuckDB's grammar is wider |
| X-TEXT | a float or a date to text: DuckDB's digits and years |
| P-NOISY | an expression, key, rename or LIMIT reads a float sum or an average |
| P-SLICE-NEG, P-DATE-LIT, P-DATE-CAST, P-NUL-LIT, P-WIDE | what plain SQL cannot write, or the wide generator's types |
| T-BOOL-SUM | sum of a Boolean is `sum(CAST(x AS INTEGER))` |

The three cast rows (X-CAST-ROUND, X-PARSE, X-TEXT) are differences sqlgen's rules
of the same names show, and the binder maps CAST to ursus's Cast: they are left as
documented differences, not fixed here.

**`compare.CheckPlain` / `RunPlain`**: the SQL in an `SQLContext` over the case's
records under the case's configuration, inside fuzzcheck.Run, and in DuckDB opened
by `duck.OpenPlain` (the SQL oracle's settings, one thread, nothing else) over the
tables as they are (`LoadPlain`: a Date a DATE, no `__rid`). Names, types (each
side's own: DuckDB's Arrow read by `compare.ArrowType`) and values must agree:
noisy floats within `ast.BoundedAll`'s bounds (every float sum or mean, a
MaintainOrder group-by's too), every other float within 4 eps (`Plan.Rel`, new,
used only here; it lets an average of integers, which DuckDB divides as a double,
differ by an ulp or two, and -0 meet +0). Both refusing is agreement; DuckDB's
overflow beside ursus's answer is X-INT-WRAP.

**The shrinker** has `ModePlain` and `FromPlain`: every kind of finding runs as
CheckPlain checks it, and a shrunk case is written as a DuckDB script
(`EmitPlainSQL`: the tables created and filled as they are, the plain query), the
Go test and the Polars snippet being the tree's.

**`qcheck plain`** runs it; ci.yml's qcheck-duckdb job runs `TestPlainSmoke` (400
cases from the smoke seed: no finding, a fifth compared) and then three minutes of
`qcheck plain -shrink`. The pure qcheck job binds every emitted query of 400 cases
in ursus (`TestEmittedSQLBinds`), runs the whole loop against ursus's own
SQLContext at the reference configuration through DuckDB's Arrow types
(`TestRunPlainAgainstUrsus`), and gives it teeth (`TestRunPlainTeeth`: one integer
cell changed is found in every case).

## What it found

FINDINGS_PLACEHOLDER

## Left

- The wide generator's cases (unsigned, Float32, Decimal, temporal types,
  functions): P-WIDE. qcheck-nightly does not run `qcheck plain` yet.
- The three cast differences above, if the binder is to follow DuckDB's casts.
- Golden plans of PDS-H (the release bar's) are 581's.
