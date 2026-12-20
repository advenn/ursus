# The v0.10 SQL audit — 2026-12-20, at `86ee35d` (after step 581)

**Sixty-one defects confirmed against DuckDB 1.5.5. At least fifteen are silent
wrong answers, two make binding hang, and one is a panic.** Asked for by the
maintainer before v0.10.0's preparation. Authoritative over the as-builts of steps
576–581 where they disagree.

## 1. Method

Four read-only reviews each took one part of the SQL layer: the parser, names and
entry points; expression semantics; query structure and FROM; subqueries, windows
and set operations. They read the code and ran nothing. Each wrote its suspects as
probes of the recorded corpus (`bench/scripts/oracle/sqlcorpus.py`, the `audit_`
cases), plus two root tests for what a recorded case cannot show
(`sql_audit_test.go`).

The probes were never judged by reading. DuckDB answered each one on CI through the
oracle workflow, and ursus was compared with that answer by name, type and value.
The branch is `audit/sql-0.10`, draft pull request #137, which is not merged. Its
CI run 50612992934 is the evidence below.

The recorder now turns a DuckDB error into a recorded refusal, which ursus must
make too. Before this, one would have ended the whole recording.

**The result:** 59 of the 60 probes failed, and so did both root tests. The one
that passed was `audit_union_literal_branch`. The corpus's own 198 cases had all
passed; they were written alongside the code they test.

The same run's allocation-bound tests (`TestANUniqueOfOneRowBatchesAllocatesLinearly` and
two siblings) failed as well. They were measuring the process while H1's three bindings were still
running on goroutines the test had abandoned. They are not findings, and they are
H1's evidence too.

Two of the reviews found the worst defect (C1) independently.

## 2. Findings

The "Step" column is where each finding is placed in §3.

### C. Correlated subqueries: silent wrong answers

| ID | Probe | ursus | DuckDB | Cause | Step |
| --- | --- | --- | --- | --- | --- |
| C1 | `audit_corr_not_exists_comma`, `audit_corr_exists_comma`, `audit_corr_scalar_comma` | 0, 37, 0 rows | 26, 12, 28 rows | `correlation()` binds the subquery's FROM, and `commaJoin` consumes its equalities as join keys. `exists` and `correlatedScalar` then bind the FROM again with only `corr.plain`, so the comma join loses its keys and becomes a cross join. **PDS-H q2 has this shape:** the minimum is taken over every supplier, and at SF 1 the cross product is about 2×10¹¹ rows. The corpus's q2 passes only because every planted supplier of part 4 is European. | 582 |
| C2 | `audit_exists_qualify` | 0 rows | 14 | An EXISTS body keeps its QUALIFY, but its window runs before the correlation key filters it. | 582 |
| C3 | `audit_corr_coalesce_sum` | 1 row | 27 | The select item's expression is computed inside the group, so a row the LEFT join misses gets NULL, not `coalesce(NULL, 0)`. Only a bare count is coalesced. | 582 |

### G. Query structure: silent wrong answers

| ID | Probe | ursus | DuckDB | Step |
| --- | --- | --- | --- | --- |
| G1 | `audit_comma_star_order` | `*` over a comma join lists the columns in join order (r, n, s) | FROM order (r, s, n) | 583 |
| G2 | `audit_group_by_all_constant` | groups by the literal: 0 rows over no input | a global aggregate: 1 row | 583 |
| G3 | `audit_group_by_all_literal_only` | 1 row | 40 rows; a literal is no key | 583 |
| G4 | `audit_having_no_aggregate` | 40 rows | 1 row; HAVING makes the query an aggregate | 583 |
| G5 | `audit_canon_decimal_double` | `max(i32 * 5e-1)` is deduplicated with `max(i32 * 0.5)`, so a DOUBLE column comes back DECIMAL | DOUBLE | 583 |
| G6 | `audit_internal_name_clash` | a user's column named `__sql_w1` is overwritten by the binder's own window column | the user's column | 583 |
| G7 | `audit_duplicate_names_case` | ~~`id AS a, i32 AS A` answered~~ **withdrawn at step 583:** a frame's names are case-sensitive, so `a` and `A` are two columns, and DuckDB answers with both as ursus does; the probe expected a refusal wrongly, and is now `audit_names_differ_in_case` | — | — |
| G8 | `audit_union_null_branch` | a NULL branch is typed INTEGER first, so BOOLEAN becomes Int32 1/0 and SMALLINT becomes INTEGER | the other branch's type | 585 |
| P1 | `audit_nested_comment` | a block comment ends at the first `*/`, so a different query is answered | comments nest | 583 |

### E. Expressions and types: silent wrong answers

| ID | Probe | ursus | DuckDB | Step |
| --- | --- | --- | --- | --- |
| E1 | `audit_date_diff` | `d - d` is a Duration(s) | BIGINT days | 585 |
| E2 | `audit_int_logic` | NOT, AND and OR of integers are bitwise, Int32 | BOOLEAN | 585 |
| E3 | `audit_try_cast_decimal` | `TRY_CAST(dec AS INTEGER)` and to fewer decimal places give null for every value with a fraction | rounded half away from zero | 585 |
| E4 | `audit_median_decimal` | median and quantile_cont of a DECIMAL are Float64 | DECIMAL(10,2) | 586 |
| E5 | `audit_corr_degenerate` | corr with no pairs, or no spread, is NaN | NULL | 585 |
| E6 | `audit_decimal_add_cap` | `dec * 2 + 1` is DECIMAL(19,2) | DECIMAL(18,2): the width-18 cap applies to + and - as well as * | 586 |
| E7 | `audit_bigint_decimal_width` | `id * 0.5` is DECIMAL(18,1): BIGINT is taken as 18 digits | DECIMAL(21,1) | 586 |
| E8 | `audit_round_decimal` | floor, ceil and round of DECIMAL(10,2) keep (11,2) | (10,0), or (10,1) for round(x, 1) | 586 |
| E9 | `audit_round_integer` | floor and ceil of an integer stay integers | DOUBLE; round keeps the integer | 586 |
| E10 | `audit_float32_literal` | `CAST(f AS FLOAT) * 2` is Float64 | FLOAT | 586 |
| E11 | `audit_cast_float_precision` | `FLOAT(53)` is Float32 | DOUBLE for p > 24 | 586 |
| E12 | `audit_sqrt_negative`, `audit_ln_zero` | NaN, -Inf | an error | X row (§3) |
| E13 | `audit_decimal_quotient` | `dec / 7` differs in the last bit: ursus rounds the exact quotient once | rounds twice | X row (§3) |

### N. Result names

| ID | Probe | ursus | DuckDB |
| --- | --- | --- | --- |
| N1 | `audit_names_not_in` | `(NOT (i32 IN (1, 2)))`, `(NOT (i32 <= 0))` | `(i32 NOT IN (1, 2))`, `(i32 > 0)` |
| N2 | `audit_names_folded_literals` | `-(-1)`, `-0.0`, `5.`, `100000000000000000000.0` | `1`, `0.0`, `5`, `1e+20`, `2.5e-05` |
| N3 | `audit_names_keyword_column` | `-(dec)`, `quarter(d)` | `-("dec")`, `"quarter"(d)`: every grammar keyword is quoted |
| N4 | `audit_names_window_asc` | `ORDER BY id` | `ORDER BY id ASC`, as written |
| N5 | `audit_names_upper_ident` | `-("I32")` | `-(I32)`: capitals are not quoted |

All are placed in step 587.

### H. Hangs and panics

| ID | Test | What | Step |
| --- | --- | --- | --- |
| H1 | `TestAuditChainsBindInTime` | `v % 7 % 7 …` (24 deep), the float form (12), and `CAST(… BETWEEN 0 AND 5 AS BIGINT)` (22) were each still binding after 30 s. Integer `%` names x twice, float `%` four times, and BETWEEN, IN and simple CASE name their operand per use. Every walk of the unshared tree is exponential. | 584 |
| H2 | `TestAuditZeroSQLContext` | `var sc ursus.SQLContext; sc.Register(...)` panics: assignment to entry in nil map | 584 |

### R. SQL DuckDB answers and ursus refuses

These are not wrong answers. Some are promised by the scope, and the rest are
gaps. "Fix" means the cost is small or the scope promises it. "§6" means it is
refused by name and listed there.

| ID | Probe | ursus's refusal | Disposition |
| --- | --- | --- | --- |
| R1 | `audit_corr_count_expr` | a correlated count inside an expression | fix (scope §3 and §8.2 promise it), 582 |
| R2 | `audit_corr_two_levels` | KindSchema "no column is named t.i16" | refuse by name, 582 |
| R3 | `audit_exists_limit` | a correlated EXISTS with LIMIT | fix: a positive LIMIT without OFFSET is dropped, 582 |
| R4 | `audit_group_by_scalar` | a scalar subquery in GROUP BY | fix (§6 allows an uncorrelated scalar aggregate anywhere), 582 |
| R5 | `audit_qualify_alias_grouped` | KindSchema: a grouped QUALIFY cannot see aliases | fix, 583 |
| R6 | `audit_having_alias`, `audit_where_alias` | KindSchema | fix (DuckDB's aliases in WHERE, GROUP BY and HAVING; a column wins over an alias), 583 |
| R7 | `audit_distinct_order_qualified`, `audit_distinct_order_expr` | ORDER BY must name a select column | fix: match by expression, 583 |
| R8 | `audit_limit_huge` | LIMIT over 2³¹−1 | fix, 583 |
| R9 | `audit_union_null_date` | KindType: Date and Int32 | fix with G8, 585 |
| R10 | `audit_win_agg_grouped` | an aggregate over a window in a grouped query | §6 |
| R11 | `audit_values_from` | VALUES in FROM; scope §1 lists it | fix the scope (§6), 589 |
| R12 | `audit_date_plus_int`, `audit_date_vs_timestamp` | KindType | fix: date ± integer, and Date against Timestamp, 585 |
| R13 | `audit_int_condition` | WHERE of an integer | fix with E2 (DuckDB casts to BOOLEAN), 585 |
| R14 | `audit_hugeint_decimal`, `audit_decimal_pow`, `audit_decimal_div_mod` | an Int128 or Decimal operand has no common type, or `//` of a decimal | fix (HUGEINT as DECIMAL(38,0); `^` and `//` of decimals as DOUBLE; `%` of decimals as DuckDB types it), 586; as built, `%` of a DECIMAL is refused by name, `audit_decimal_mod` |
| R15 | `audit_round_negative` | round with negative places | fix, 585 |
| R16 | `audit_distinct_filter` | DISTINCT with FILTER | fix: When(filter).Then(x) before Unique, 585 |
| R17 | `audit_count_no_args` | count() | fix, 585 |
| R18 | `audit_substr_long` | a length over 1000 | fix, 585 |
| R19 | `audit_left_right` | LEFT and RIGHT are reserved words, so left(s, 2) is a syntax error | fix, 587 |
| R20 | `audit_cast_decimal_round` | a strict cast of a fraction to an integer fails at collect | fix with E3: DuckDB rounds, 585 |
| R21 | `audit_param_string_date` | a string parameter against a DATE | fix: cast by the hint, as a string literal is, 585 |
| R22 | `audit_lateral` | ErrValue "expected a table's name" | refuse LATERAL by name (§6 promises it), 587 |
| R23 | `audit_limit_percent` | ErrValue "unexpected end" | refuse PERCENT by name, 587 |

## 3. Placement

**Steps.** Each step carries its probes into master's corpus, with the
recording, as regression cases.

| Step | Theme | Findings |
| --- | --- | --- |
| 582 | Correlation | C1–C3, R1–R4; plant a non-European supplier of part 4 so the corpus's q2 sees C1 |
| 583 | Structure | G1–G7, P1, R5–R8 |
| 584 | Hangs | H1 (bind each operand once, or share it), H2 |
| 585 | Semantics | G8, E1–E3, E5, R9, R12, R13, R15–R18, R20, R21 |
| 586 | DECIMAL and FLOAT typing | E4, E6–E11, R14 |
| 587 | Names and the parser | N1–N5, R19, R22, R23 |
| 589 | v0.10.0 prepared | the scope's §1 and §6 corrected (R10, R11); E12 and E13 as X rows; then the guide, the CHANGELOG and the API list as planned |

**X rows (documented differences).**
- E12: sqrt of a negative number is NaN, and the log of zero is -Inf; DuckDB
  raises an error.
- E13: a DECIMAL divided is rounded once.

## 4. Why the corpus missed them

The corpus was written alongside the code. Each case checks what its step
implemented, over shapes the implementer had in mind.

The audit's probes came from reading for what the code does not handle, and
almost all of them fail:

- C1 needs a comma join inside a correlated subquery.
- G2–G4 need GROUP BY ALL or HAVING without the usual shape.
- H1 needs a nesting the fuzzer's short inputs never reach.

The random emitter (step 580) generates only qcheck's core AST, which has no
correlated subqueries, no comma joins and no HAVING. A later step could extend it
to some of these shapes.
