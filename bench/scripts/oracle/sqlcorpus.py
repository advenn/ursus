"""The sqlcorpus group: DuckDB 1.5.5's answers to SQL that ursus's SQLContext binds
(step 576, context_files/v0.10-scope.md §5), recorded as Polars' are.

Each case is a query, params["sql"], over the frames of its inputs, each registered
under its name; DuckDB answers it, and oracle_sqlcorpus_test.go asks ursus the same
query through SQLContext.Execute. The answer's columns are typed by DuckDB's own
result types (a HUGEINT an Int128, a DECIMAL its width and scale), and named as
DuckDB names them, so the names of unaliased expressions, which DuckDB prints from
its parse tree in parentheses, check the parser's precedence too.

A case with a "refuse" phrase is SQL outside what ursus answers in this step:
DuckDB answers it, which the recording proves, and ursus must refuse it with
ErrUnsupported, naming the phrase.

params["args"] are a query's parameters, bound by DuckDB as by ursus.
"""

from __future__ import annotations

import datetime
import decimal
import random

import polars as pl

from . import ROOT, Case

DUCKDB = "1.5.5"

# DuckDB's result types, as Polars types: the recorded answer's.
SIMPLE = {
    "BOOLEAN": pl.Boolean, "TINYINT": pl.Int8, "SMALLINT": pl.Int16, "INTEGER": pl.Int32, "BIGINT": pl.Int64,
    "HUGEINT": pl.Int128, "UTINYINT": pl.UInt8, "USMALLINT": pl.UInt16, "UINTEGER": pl.UInt32,
    "UBIGINT": pl.UInt64, "FLOAT": pl.Float32, "DOUBLE": pl.Float64, "VARCHAR": pl.String, "BLOB": pl.Binary,
    "DATE": pl.Date, "TIMESTAMP": pl.Datetime("us"), "NULL": pl.Null,
}


def polars_type(t: str) -> pl.DataType:
    if t in SIMPLE:
        return SIMPLE[t]
    if t.startswith("DECIMAL("):
        p, s = t[len("DECIMAL("):-1].split(",")
        return pl.Decimal(int(p), int(s))
    raise ValueError(f"DuckDB's type {t} has no Polars type here")


def duck(sql: str, args: list | None = None, refuse: str = ""):
    """A query: DuckDB's answer to sql over the case's frames."""

    def run(**frames: pl.DataFrame) -> pl.DataFrame:
        import duckdb

        if duckdb.__version__ != DUCKDB:
            raise SystemExit(f"duckdb {duckdb.__version__} is installed; the corpus is recorded under {DUCKDB}")
        con = duckdb.connect()
        con.execute("SET threads TO 1")
        for name, df in frames.items():
            con.register(name, df.to_arrow())
        if refuse:
            # DuckDB answers it, each statement; ursus refuses it, naming refuse.
            for stmt in sql.split(";"):
                if stmt.strip():
                    con.execute(stmt)
            raise ValueError(f"DuckDB answers it; ursus refuses it: {refuse}")
        rel = con.sql(sql, params=args or None)
        names, types = rel.columns, [str(t) for t in rel.types]
        rows = rel.fetchall()
        cols = []
        for i, (name, t) in enumerate(zip(names, types, strict=True)):
            vals = [r[i] for r in rows]
            cols.append(pl.Series(name, vals, dtype=polars_type(t), strict=True))
        return pl.DataFrame(cols)

    return run


def table_t() -> pl.DataFrame:
    """t: forty rows of every type the binder types, nulls among them."""
    r = random.Random(5760)
    n = 40
    words = ["apple", "Bob", "cat", "dog", "eel", "a'b", "", "zeta"]

    def maybe(v, p=0.15):
        return None if r.random() < p else v

    return pl.DataFrame({
        "id": pl.Series(list(range(n)), dtype=pl.Int64),
        "i32": pl.Series([maybe(r.randint(-20, 20)) for _ in range(n)], dtype=pl.Int32),
        "i16": pl.Series([r.randint(-300, 300) for _ in range(n)], dtype=pl.Int16),
        "f": pl.Series([maybe(round(r.uniform(-50, 50), 2)) for _ in range(n)], dtype=pl.Float64),
        "s": pl.Series([maybe(r.choice(words)) for _ in range(n)], dtype=pl.String),
        "d": pl.Series([maybe(datetime.date(2020, 1, 1) + datetime.timedelta(days=r.randint(0, 90))) for _ in range(n)],
                       dtype=pl.Date),
        "b": pl.Series([maybe(r.random() < 0.5) for _ in range(n)], dtype=pl.Boolean),
        "dec": pl.Series([maybe(decimal.Decimal(r.randint(-99999, 99999)) / 100) for _ in range(n)],
                         dtype=pl.Decimal(10, 2)),
    })


def table_lineitem() -> pl.DataFrame:
    """lineitem: PDS-H's columns q1 and q6 read, as the bench's DOUBLE money columns."""
    r = random.Random(5761)
    n = 300
    return pl.DataFrame({
        "l_returnflag": [r.choice("ANR") for _ in range(n)],
        "l_linestatus": [r.choice("FO") for _ in range(n)],
        "l_quantity": pl.Series([float(r.randint(1, 50)) for _ in range(n)], dtype=pl.Float64),
        "l_extendedprice": pl.Series([round(r.uniform(900, 100000), 2) for _ in range(n)], dtype=pl.Float64),
        "l_discount": pl.Series([r.randint(0, 10) / 100 for _ in range(n)], dtype=pl.Float64),
        "l_tax": pl.Series([r.randint(0, 8) / 100 for _ in range(n)], dtype=pl.Float64),
        "l_shipdate": pl.Series([datetime.date(1992, 1, 2) + datetime.timedelta(days=r.randint(0, 2525)) for _ in range(n)],
                                dtype=pl.Date),
    })


def table_g1() -> pl.DataFrame:
    """g1: h2o's group-by table, its ids as h2o's generator types them."""
    r = random.Random(5762)
    n = 400
    return pl.DataFrame({
        "id1": [f"id{r.randint(1, 5):03d}" for _ in range(n)],
        "id2": [f"id{r.randint(1, 5):03d}" for _ in range(n)],
        "id3": [f"id{r.randint(1, 40):010d}" for _ in range(n)],
        "id4": pl.Series([r.randint(1, 5) for _ in range(n)], dtype=pl.Int32),
        "id5": pl.Series([r.randint(1, 5) for _ in range(n)], dtype=pl.Int32),
        "id6": pl.Series([r.randint(1, 40) for _ in range(n)], dtype=pl.Int32),
        "v1": pl.Series([r.randint(1, 5) for _ in range(n)], dtype=pl.Int32),
        "v2": pl.Series([r.randint(1, 15) for _ in range(n)], dtype=pl.Int32),
        "v3": pl.Series([round(r.uniform(0, 100), 6) for _ in range(n)], dtype=pl.Float64),
    })


def bench(path: str) -> str:
    return (ROOT / "bench" / "engines" / "sql" / path).read_text()


def cases() -> list[Case]:
    t = {"t": table_t()}
    out: list[Case] = []

    def q(name: str, sql: str, inputs=None, order: str = "rows", float: str = "bits", args=None, note: str = ""):
        params = {"sql": sql}
        if args is not None:
            params["args"] = args
        out.append(Case(name, inputs or t, duck(sql, args), params=params, order=order, float=float, note=note))

    def refused(name: str, sql: str, phrase: str):
        out.append(Case(name, t, duck(sql, refuse=phrase), params={"sql": sql, "refuse": phrase}, contains=phrase))

    # The select list, stars and names.
    q("columns", "SELECT id, i32, s FROM t ORDER BY id")
    q("star", "SELECT * FROM t ORDER BY id")
    q("star_exclude", "SELECT * EXCLUDE (dec, b) FROM t ORDER BY id")
    q("star_replace", "SELECT * REPLACE (i32 * 2 AS i32, upper(s) AS s) FROM t ORDER BY id")
    q("star_qualified", "SELECT t.* FROM t ORDER BY 1")
    q("names_as_written", "SELECT ID, I32 AS Total, t.S FROM t ORDER BY Id")
    q("an_alias", "SELECT x.id AS k FROM t AS x ORDER BY k")
    q("trailing_comma", "SELECT id, s, FROM t ORDER BY id")

    # Unaliased expressions: DuckDB's names, its precedence in them.
    q("names_arithmetic", "SELECT id, i32 + id * 2, (i32 + id) * 2, -i32, i32 - -1, id / 4, i32 // 3, i32 % 3, 2 ^ 3 ^ 2, -2 ^ 2 "
      "FROM t ORDER BY id")
    q("names_logic", "SELECT id, NOT b, i32 IS NULL, s IS NOT NULL, i32 = 3 OR id < 2 AND b, NOT i32 > 0, "
      "i32 <> 1, i32 != 2, i32 == 3 FROM t ORDER BY id")
    q("names_between_in", "SELECT id, f BETWEEN 0 AND 10, id NOT BETWEEN 3 AND 30, i32 IN (1, 2, 3), "
      "i32 NOT IN (4, 5), s || '!' FROM t ORDER BY id")
    q("names_literals", "SELECT id, 1, 2147483648, 0.05, 1.50, 007, 1e3, 'a''b', NULL, true, DATE '2020-01-02' "
      "FROM t ORDER BY id")
    q("names_casts_functions", "SELECT id, CAST(i32 AS BIGINT), i32::DOUBLE, TRY_CAST(s AS INTEGER), abs(i32), "
      "coalesce(i32, 0), CASE WHEN i32 > 0 THEN 'pos' ELSE 'neg' END, CASE i32 WHEN 1 THEN 'one' END FROM t ORDER BY id")
    q("names_distinct_from", "SELECT id, i32 IS DISTINCT FROM 3, i32 IS NOT DISTINCT FROM NULL FROM t ORDER BY id")

    # Literals and their types.
    q("integer_literals_meet_columns", "SELECT id, i16 + 1 AS a, i32 * 2 AS b, id - 3 AS c, 1 + 1 AS d FROM t ORDER BY id")
    q("decimal_literals", "SELECT id, dec + 0.5 AS a, f * 0.5 AS b, 0.06 + 0.01 AS c, dec * 2 AS e FROM t ORDER BY id")

    # WHERE.
    q("where_compare", "SELECT id FROM t WHERE i32 > 5 AND NOT (f < 0) ORDER BY id")
    q("where_null", "SELECT id FROM t WHERE s IS NULL OR i32 IS NULL ORDER BY id")
    q("where_in_null", "SELECT id, i32 FROM t WHERE i32 IN (1, 2, NULL) ORDER BY id")
    q("where_not_in", "SELECT id FROM t WHERE i32 NOT IN (1, 2) ORDER BY id")
    q("where_not_in_null", "SELECT id FROM t WHERE i32 NOT IN (1, NULL) ORDER BY id")
    q("where_date_string", "SELECT id, d FROM t WHERE d >= '2020-03-01' ORDER BY id")
    q("where_between_dates", "SELECT id FROM t WHERE d BETWEEN DATE '2020-01-10' AND CAST('2020-02-10' AS DATE) ORDER BY id")
    q("where_between", "SELECT id FROM t WHERE id BETWEEN 3 AND 9 AND i16 NOT BETWEEN -100 AND 100 ORDER BY id")
    q("where_string", "SELECT id FROM t WHERE s = 'cat' OR s > 'dog' ORDER BY id")
    q("where_number_string", "SELECT id FROM t WHERE i32 = '5' ORDER BY id")

    # Arithmetic and functions.
    q("division", "SELECT id, i32 / 4 AS a, i32 // 4 AS b, i32 % 4 AS c, f / 2 AS d FROM t ORDER BY id")
    q("casts", "SELECT id, CAST(i32 AS DOUBLE) AS a, CAST(id AS VARCHAR) AS b, i32::BIGINT AS c, "
      "TRY_CAST(s AS INTEGER) AS e, CAST('2020-01-01' AS DATE) AS g FROM t ORDER BY id")
    q("case", "SELECT id, CASE WHEN i32 > 0 THEN 'pos' WHEN i32 < 0 THEN 'neg' ELSE 'zero' END AS a, "
      "CASE WHEN b THEN 1 END AS c, CASE s WHEN 'cat' THEN 1 WHEN 'dog' THEN 2 ELSE 0 END AS e FROM t ORDER BY id")
    q("math", "SELECT id, abs(f) AS a, floor(f) AS b, ceil(f) AS c, sqrt(abs(f)) AS e, round(f) AS g, "
      "round(f, 1) AS h, sign(f) AS k, power(i16, 2) AS m FROM t ORDER BY id", float="rel:1e-12")
    q("strings", "SELECT id, lower(s) AS a, upper(s) AS b, length(s) AS c, concat(s, '-', id) AS e, "
      "s || '-' || id AS g, nullif(s, 'cat') AS h FROM t ORDER BY id")

    # Aggregates.
    q("global_aggregates", "SELECT count(*) AS n, count(i32) AS c, count(DISTINCT i32) AS u, sum(i32) AS s, "
      "avg(f) AS a, min(s) AS lo, max(d) AS hi, sum(dec) AS sd FROM t", float="rel:1e-12")
    q("aggregate_filter", "SELECT count(*) FILTER (WHERE b) AS n, sum(i32) FILTER (WHERE f > 0) AS s FROM t")
    q("group_by", "SELECT s, count(*) AS n, sum(i32) AS total FROM t GROUP BY s ORDER BY s")
    q("group_by_all", "SELECT s, b, count(*) AS n FROM t GROUP BY ALL ORDER BY ALL")
    q("group_by_position", "SELECT i32 % 3 AS k, count(*) AS n FROM t GROUP BY 1 HAVING count(*) > 2 ORDER BY 1")
    q("group_by_expression", "SELECT i32 % 3, max(f) AS m FROM t GROUP BY i32 % 3 ORDER BY 1 NULLS FIRST")
    q("group_by_alias", "SELECT upper(s) AS u, count(*) AS n FROM t GROUP BY u ORDER BY u")
    q("order_by_aggregate", "SELECT s FROM t GROUP BY s ORDER BY count(*) DESC, s")
    q("having", "SELECT b, sum(f) AS total FROM t GROUP BY b HAVING sum(f) > 0 OR b IS NULL ORDER BY b",
      float="rel:1e-12")
    q("statistics", "SELECT b, stddev(f) AS sd, variance(f) AS v, stddev_pop(f) AS sp, median(f) AS md, "
      "quantile_cont(f, 0.25) AS q FROM t GROUP BY b ORDER BY b", float="rel:1e-9")
    q("group_by_unordered", "SELECT s, count(*) AS n FROM t GROUP BY s", order="set")
    q("unaliased_aggregates", "SELECT s, count(*), sum(i32), count(DISTINCT b) FROM t GROUP BY s ORDER BY s")

    # DISTINCT, ORDER BY, LIMIT.
    q("distinct", "SELECT DISTINCT s FROM t ORDER BY s")
    q("distinct_expression", "SELECT DISTINCT i32 % 3 AS k FROM t ORDER BY k NULLS FIRST")
    q("order_desc_nulls_first", "SELECT id, i32 FROM t ORDER BY i32 DESC NULLS FIRST, id")
    q("order_hidden", "SELECT id FROM t ORDER BY f * -1, id")
    q("limit_offset", "SELECT id FROM t ORDER BY id LIMIT 5 OFFSET 3")
    q("parameters", "SELECT id FROM t WHERE i32 > $1 AND s <> $2 ORDER BY id LIMIT $3", args=[3, "cat", 4])
    q("unordered", "SELECT id, s FROM t WHERE b", order="set")

    # The bench's own SQL over tables of its shape.
    li = {"lineitem": table_lineitem()}
    g1 = {"g1": table_g1()}
    q("pdsh_q1", bench("pdsh/q1.sql"), inputs=li, float="rel:1e-9")
    q("pdsh_q6", bench("pdsh/q6.sql"), inputs=li, float="rel:1e-9")
    for gb in ["gb1", "gb2", "gb3", "gb4", "gb5", "gb6", "gb7", "gb10"]:
        q(f"h2o_{gb}", bench(f"h2o/{gb}.sql"), inputs=g1, order="set", float="rel:1e-9")

    # Outside what this step answers: DuckDB answers each, ursus refuses it by name.
    refused("refuse_join", "SELECT a.id FROM t a JOIN t b ON a.id = b.id", "JOIN")
    refused("refuse_comma_join", "SELECT * FROM t, t AS u", "a join")
    refused("refuse_like", "SELECT id FROM t WHERE s LIKE 'a%'", "LIKE")
    refused("refuse_window", "SELECT id, row_number() OVER (ORDER BY id) FROM t", "OVER")
    refused("refuse_union", "SELECT id FROM t UNION SELECT id FROM t", "UNION")
    refused("refuse_with", "WITH x AS (SELECT id FROM t) SELECT * FROM x", "WITH")
    refused("refuse_table_function", "SELECT * FROM range(3)", "the table function range")
    refused("refuse_extract", "SELECT extract(year FROM d) FROM t", "EXTRACT")
    refused("refuse_in_subquery", "SELECT id FROM t WHERE id IN (SELECT id FROM t)", "IN (subquery)")
    refused("refuse_exists", "SELECT id FROM t WHERE EXISTS (SELECT 1)", "EXISTS")
    refused("refuse_string_agg", "SELECT string_agg(s, ',') FROM t", "string_agg")
    refused("refuse_duplicate_names", "SELECT id, id FROM t", "two result columns")
    refused("refuse_distinct_on", "SELECT DISTINCT ON (s) s FROM t", "DISTINCT ON")
    refused("refuse_no_from", "SELECT 1", "without FROM")
    refused("refuse_rollup", "SELECT id FROM t GROUP BY ROLLUP (id)", "ROLLUP")
    refused("refuse_list_literal", "SELECT [1, 2] FROM t", "a list literal")
    refused("refuse_interval", "SELECT d + INTERVAL 1 DAY FROM t", "INTERVAL")
    refused("refuse_create", "CREATE TABLE x AS SELECT 1", "only queries")
    refused("refuse_pragma", "PRAGMA version", "only queries")
    refused("refuse_two_statements", "SELECT id FROM t; SELECT s FROM t", "a second statement")
    refused("refuse_unknown_function", "SELECT md5(s) FROM t", "the function md5")
    return out
