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
by `duck.OpenPlain` (the SQL oracle's settings, one thread, and DuckDB's expression
and sum rewriters off, below) over the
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

Each fixed on this branch, with a corpus case recorded by DuckDB where it is the
binder's, so every CI job holds it, not only the qcheck-duckdb job:

1. **Aggregate accounting quadratic in the batches** (the engine's, released
   versions too). implode, First/Last (and Item, MinBy, MaxBy) and mode
   measured every part they kept again on each batch, `Column.NBytes` building a set
   of buffers for each: 4 GiB allocated over 8,193 one-row batches, fuzzcheck's
   bound passed fourfold. Each keeps its parts' bytes as they arrive (mode's reset
   when it spills), the same figure.
2. **`count(DISTINCT x)`** dropped nulls before NUnique, which skips them already;
   the length change sent it through implode's rows. Now `x.NUnique()`.
3. **`//` of floats** truncated; DuckDB's is `/`, but null for a zero divisor where
   `/` is an infinity (`division_float`).
4. **`%` of floats** was x − trunc(x/y)·y, which loses the remainder where x/y is
   large; DuckDB's is C's fmod, NaN for a zero divisor. Now |x| mod |y| under the
   floored Mod, exact (math.Mod's, both signs positive), given x's sign
   (`remainder_float`).
5. **Integer literals' types.** `-2147483648` is a BIGINT in DuckDB, whose parser
   negates the BIGINT 2147483648; the binder typed it an INTEGER, so `127 *
   -2147483648` wrapped. Beside an INTEGER it still takes INTEGER, as any integer
   literal that fits does (`coalesce(-2147483648, i32)`). DuckDB's parser folds a
   chain of minus signs into the literal, so `-(-32768)` is the literal 32768, and
   `coalesce(-2147483648, -(-32768))` two literals, a BIGINT; the binder took one
   sign only. And a CASE's literal results are typed by its other results, as
   coalesce's were already: `THEN -108 ELSE <TINYINT>` is a TINYINT
   (`literal_types`).
6. **An overflow DuckDB rewrites away.** DuckDB's expression rewriter turned
   `(i32a - (-9)) < 59` into `i32a < 50`, and its sum rewriter `sum(i32c +
   (-31141))` into `sum(i32c) + (-31141) * count(i32c)` in HUGEINT, so the overflow
   ursus wraps raised nowhere and the answers differed (the second by 2^32). Plain's
   connection turns both off (`duck.PlainSettings`): DuckDB computes the SQL as
   written, and the overflow is X-INT-WRAP's. Their other rules rewrite without
   changing a value.

The last run: 21,522 cases in three minutes, 14,007 compared, one finding, the
sum rewriter's. The one before the literal fixes: 20,209 cases in three minutes, 13,094 compared, 7,114
excluded (X-PARSE 2,784, P-SLICE-NEG 1,375, X-NAN-CMP 780, P-DATE-CAST 620, P-NOISY
446, X-CAST-ROUND 391, X-INT-WRAP 321, P-DATE-LIT 195, X-TEXT 184, P-NUL-LIT 18);
the noisy allowance fired 1,209 times, -0 against +0 502.

## Left

- The wide generator's cases (unsigned, Float32, Decimal, temporal types,
  functions): P-WIDE. qcheck-nightly does not run `qcheck plain` yet.
- The three cast differences above, if the binder is to follow DuckDB's casts.
- Golden plans of PDS-H (the release bar's) are 581's.
