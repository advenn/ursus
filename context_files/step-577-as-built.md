# Step 577 — S2 of v0.10: joins, derived tables, WITH, LIKE, EXTRACT

The second slice of [`v0.10-scope.md`](./v0.10-scope.md) §7.

**The parser** (`internal/sql`): FROM's items are `FromItem`s, a `TableName`, a
`Subquery` or a `Join` (INNER, LEFT, RIGHT, FULL, CROSS; ON or USING), each with an
alias and a column-alias list; `WITH name [(columns)] AS [NOT] [MATERIALIZED]
(query)`; `Like` (LIKE, ILIKE, NOT; ESCAPE refused) and `Extract` nodes; `SUBSTRING(s
FROM i FOR n)` read as `substring(s, i, n)`. NATURAL, SEMI, ANTI, ASOF and POSITIONAL
joins, `WITH RECURSIVE` and a parenthesized join are refused by name. The printer
names LIKE `~~` (`!~~`, `~~*`), EXTRACT `date_part('field', x)`, and quotes a
function whose name is one of the grammar's keywords (`"substring"`), as DuckDB does.

**FROM** (`sql_bind_from.go`): each item is a `sqlRel`, a frame and its columns.
Where FROM holds more than one table, each table's columns are renamed
`qualifier.column`, so that self-joins and like-named columns never meet; the final
projection gives the result its names. Comma joins start from FROM's first item and
take, each time, the first item that an equality of WHERE ties to those joined, its
keys every such equality; an item none ties is cross-joined, in FROM's order.
WHERE's conjuncts, and each term that every branch of an OR shares, are the
candidate keys; what is not a key filters the join. JOIN … ON splits ON the same way:
equalities of the two sides are keys; for an inner join other terms filter after it;
for a LEFT (RIGHT) join a term of the right (left) side only filters that side before
the join; any other term of an outer join is refused. Keys of different types are
cast to their supertype. USING merges each named column: the left side's for INNER
and LEFT, the right's for RIGHT, a coalesce for FULL; the sides' columns stay
reachable by qualifier, and `SELECT *` gives the merged column once, at the place of
the first side's, as DuckDB's binder does. A subquery's columns may be renamed by its
alias list; WITH's queries bind once each, in order, and shadow registered tables.

**Functions**: `LIKE` is equality, `StartsWith`, `EndsWith` or a literal `Contains`
where the pattern allows, else an anchored `(?s)` regular expression; `ILIKE` is
always the regex, `(?is)`. `EXTRACT`/`date_part`/`year(x)`… are BIGINT; `dow` counts
from Sunday, 0. `substring` takes constant positions from 1.

**Tests**: `sqlcorpus` gains about 35 cases over `t` and a second table `u`, ten
PDS-H queries over small tables of the bench's types (a recording holds only the
tables its query names), h2o's five joins, and refusals. `TestSQLRefusals` gains
join, USING, WITH and LIKE cases. `FuzzSQL` skips running a plan of more than four
joins: t's six rows joined seven ways are a question of capacity.
