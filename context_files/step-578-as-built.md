# Step 578 — S3 of v0.10: subqueries

The third slice of [`v0.10-scope.md`](./v0.10-scope.md) §7.

**The parser**: `(SELECT …)` as a value is a `ScalarSub`, `EXISTS (…)` an `Exists`
(NOT EXISTS a `Unary` NOT of it), `x [NOT] IN (SELECT …)` an `InSubquery`.
`Children` never enters a subquery: aggregates, columns and correlation are each
query's own. `QueryString` prints a subquery for a result's name.

**Correlation** (`sql_bind_sub.go`, `correlation`): a subquery's FROM is bound, and
each conjunct of its WHERE sorted by the columns it names, the subquery's own first,
then the query around it: of its own alone (plain), an equality of an inner side and
an outer one (a key), or another naming an outer column. An outer column named in
the select list, GROUP BY or HAVING is refused; so is a correlation into a grouped
query (HAVING) and one past the query just around it.

**Scalar subqueries** are columns joined into the frame where the expression is
evaluated: in WHERE before filtering; in an aggregate's argument, or anywhere in a
query not grouped, before grouping; elsewhere after grouping. Uncorrelated, the
subquery must be one aggregate without GROUP BY (one row always) and is cross-joined.
Correlated (WHERE only), it is rewritten to `SELECT inner keys, item FROM … WHERE
plain GROUP BY inner keys` and LEFT joined on the keys; a bare `count` is coalesced
to 0, and a count inside an expression is refused.

**EXISTS**: uncorrelated, a count of the subquery's rows cross-joined and tested;
correlated, the subquery projects its keys' inner sides and the inner columns its
other predicates name, and is a semi (anti) join on the keys, or `WhereExists`
(`WhereNotExists`) with the keys' equalities and the other predicates bound over the
pair, the inner columns through `sqlBinder.bound`.

**IN**: uncorrelated only, a semi join of the probe and the subquery's one column,
cast alike. NOT IN is an anti join, then a filter over the subquery's row and null
counts: no row kept where it gave a null, every row (a null probe's too) where it
gave none.

**Tests**: `sqlcorpus` gains 27 subquery cases over `t` and `u`, the other ten PDS-H
queries (q2, q4, q11, q15–q18, q20–q22) over the small tables, whose new columns come
from a second generator and whose planted rows give each filter rows to keep (q2's
tie for the cheapest supplier, q17's small quantities, q18's large order, q20's
Canadian supplier, q21's late suppliers), and six refusals.
