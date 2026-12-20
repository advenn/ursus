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
import re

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
        try:
            rel = con.sql(sql, params=args or None)
            names, types = rel.columns, [str(t) for t in rel.types]
            rows = rel.fetchall()
        except duckdb.Error as e:
            # DuckDB refuses it: recorded as a refusal, which ursus must make too.
            raise ValueError(f"DuckDB: {e}") from e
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


def table_u() -> pl.DataFrame:
    """u: a table to join t with: some keys of t's, some not, a null, a repeat."""
    r = random.Random(5770)
    n = 30
    return pl.DataFrame({
        "id": pl.Series([r.randint(-5, 45) if i % 7 else None for i in range(n)], dtype=pl.Int32),
        "s": pl.Series([r.choice(["apple", "cat", "zeta", "new", None]) for _ in range(n)], dtype=pl.String),
        "w": pl.Series([r.randint(0, 9) for _ in range(n)], dtype=pl.Int64),
    })


def tables_pdsh() -> dict[str, pl.DataFrame]:
    """PDS-H's eight tables, small, their values chosen so each query's filters hold
    for some rows: the bench's types, money a DOUBLE."""
    r = random.Random(5771)
    day = lambda: datetime.date(1992, 1, 1) + datetime.timedelta(days=r.randint(0, 2400))
    regions = ["AFRICA", "AMERICA", "ASIA", "EUROPE", "MIDDLE EAST"]
    nations = ["ALGERIA", "ARGENTINA", "BRAZIL", "CANADA", "EGYPT", "ETHIOPIA", "FRANCE", "GERMANY", "INDIA",
               "INDONESIA", "IRAN", "IRAQ", "JAPAN", "JORDAN", "KENYA", "MOROCCO", "MOZAMBIQUE", "PERU", "CHINA",
               "ROMANIA", "SAUDI ARABIA", "VIETNAM", "RUSSIA", "UNITED KINGDOM", "UNITED STATES"]
    nreg = [0, 1, 1, 1, 4, 0, 3, 3, 2, 2, 4, 4, 2, 4, 0, 0, 0, 1, 2, 3, 4, 2, 3, 3, 1]
    # Suppliers and customers in five nations, so that q5's, q7's and q8's
    # nation filters keep rows: BRAZIL, FRANCE, GERMANY, INDIA, JAPAN.
    few = [2, 6, 7, 8, 12]
    words = ["almond", "green", "blue", "forest", "special", "requests", "pending", "ivory", "khaki"]
    region = pl.DataFrame({"r_regionkey": pl.Series(range(5), dtype=pl.Int32), "r_name": regions})
    nation = pl.DataFrame({"n_nationkey": pl.Series(range(25), dtype=pl.Int32), "n_name": nations,
                           "n_regionkey": pl.Series(nreg, dtype=pl.Int32)})
    ns, nc, np_, no, nl = 20, 50, 60, 200, 800
    supplier = pl.DataFrame({"s_suppkey": pl.Series(range(1, ns + 1), dtype=pl.Int64),
                             "s_name": [f"Supplier#{i:09d}" for i in range(1, ns + 1)],
                             "s_nationkey": pl.Series([r.choice(few) for _ in range(ns)], dtype=pl.Int32),
                             "s_acctbal": [round(r.uniform(-999, 9999), 2) for _ in range(ns)]})
    customer = pl.DataFrame({"c_custkey": pl.Series(range(1, nc + 1), dtype=pl.Int64),
                             "c_name": [f"Customer#{i:09d}" for i in range(1, nc + 1)],
                             "c_address": [f"addr {r.randint(0, 999)}" for _ in range(nc)],
                             "c_nationkey": pl.Series([r.choice(few) for _ in range(nc)], dtype=pl.Int32),
                             "c_phone": [f"{r.randint(10, 34)}-{r.randint(100, 999)}" for _ in range(nc)],
                             "c_acctbal": [round(r.uniform(-999, 9999), 2) for _ in range(nc)],
                             "c_mktsegment": [r.choice(["BUILDING", "AUTOMOBILE", "MACHINERY"]) for _ in range(nc)],
                             "c_comment": [" ".join(r.sample(words, 3)) for _ in range(nc)]})
    types = ["ECONOMY ANODIZED STEEL", "PROMO BRUSHED TIN", "STANDARD POLISHED COPPER", "PROMO PLATED STEEL"]
    containers = ["SM CASE", "SM BOX", "MED BAG", "MED PKG", "LG CASE", "LG BOX", "JUMBO JAR"]
    part = pl.DataFrame({"p_partkey": pl.Series(range(1, np_ + 1), dtype=pl.Int64),
                         "p_name": [" ".join(r.sample(words, 3)) for _ in range(np_)],
                         "p_brand": [f"Brand#{r.choice([12, 23, 34, 45])}" for _ in range(np_)],
                         "p_type": [r.choice(types) for _ in range(np_)],
                         "p_size": pl.Series([r.randint(1, 20) for _ in range(np_)], dtype=pl.Int32),
                         "p_container": [r.choice(containers) for _ in range(np_)]})
    pairs = sorted({(r.randint(1, np_), r.randint(1, ns)) for _ in range(240)})
    partsupp = pl.DataFrame({"ps_partkey": pl.Series([p for p, _ in pairs], dtype=pl.Int64),
                             "ps_suppkey": pl.Series([q for _, q in pairs], dtype=pl.Int64),
                             "ps_supplycost": [round(r.uniform(1, 1000), 2) for _ in pairs]})
    orders = pl.DataFrame({"o_orderkey": pl.Series(range(1, no + 1), dtype=pl.Int64),
                           "o_custkey": pl.Series([r.randint(1, nc - 10) for _ in range(no)], dtype=pl.Int64),
                           "o_orderdate": pl.Series([day() for _ in range(no)], dtype=pl.Date),
                           "o_orderpriority": [r.choice(["1-URGENT", "2-HIGH", "3-MEDIUM", "5-LOW"]) for _ in range(no)],
                           "o_shippriority": pl.Series([0] * no, dtype=pl.Int32),
                           "o_comment": [" ".join(r.sample(words, 3)) for _ in range(no)]})
    lines = []
    for _ in range(nl):
        p, q = r.choice(pairs)
        ship = day()
        commit = ship + datetime.timedelta(days=r.randint(-30, 60))
        lines.append((r.randint(1, no), p, q, float(r.randint(1, 50)), round(r.uniform(900, 100000), 2),
                      r.randint(0, 10) / 100, r.randint(0, 8) / 100, r.choice("ANR"), r.choice("FO"), ship, commit,
                      commit + datetime.timedelta(days=r.randint(-20, 40)), r.choice(["MAIL", "SHIP", "AIR", "AIR REG", "RAIL"]),
                      r.choice(["DELIVER IN PERSON", "NONE", "TAKE BACK RETURN"])))
    # Rows chosen so that q8's and q19's filters keep some: the first suppliers in
    # BRAZIL, and lines of three parts each of q19's OR's branches asks for.
    supplier = supplier.with_columns(
        pl.when(pl.col("s_suppkey") <= 4).then(2).otherwise(pl.col("s_nationkey")).cast(pl.Int32).alias("s_nationkey"))
    branches = [("Brand#12", "SM CASE", 3, 5.0), ("Brand#23", "MED BAG", 7, 15.0), ("Brand#34", "LG BOX", 12, 25.0)]
    for i, (brand, container, size, qty) in enumerate(branches):
        part = part.with_columns(
            pl.when(pl.col("p_partkey") == i + 1).then(pl.lit(brand)).otherwise(pl.col("p_brand")).alias("p_brand"),
            pl.when(pl.col("p_partkey") == i + 1).then(pl.lit(container)).otherwise(pl.col("p_container")).alias("p_container"),
            pl.when(pl.col("p_partkey") == i + 1).then(size).otherwise(pl.col("p_size")).cast(pl.Int32).alias("p_size"))
        for j in range(4):
            k = 10 * i + j
            row = list(lines[k])
            row[1], row[3], row[12], row[13] = i + 1, qty, "AIR", "DELIVER IN PERSON"
            lines[k] = tuple(row)
    # Step 578's columns, from a generator of their own so that the others keep
    # their values, and rows its subqueries' filters keep.
    r2 = random.Random(5781)
    supplier = supplier.with_columns(
        pl.Series("s_address", [f"saddr {r2.randint(0, 999)}" for _ in range(ns)]),
        pl.Series("s_phone", [f"{r2.randint(10, 34)}-{r2.randint(100, 999)}" for _ in range(ns)]),
        pl.Series("s_comment", [" ".join(r2.sample(words, 3)) for _ in range(ns)]))
    part = part.with_columns(pl.Series("p_mfgr", [f"Manufacturer#{r2.randint(1, 5)}" for _ in range(np_)]))
    partsupp = partsupp.with_columns(pl.Series("ps_availqty", [r2.randint(1, 9999) for _ in range(len(pairs))],
                                               dtype=pl.Int32))
    orders = orders.with_columns(
        pl.Series("o_totalprice", [round(r2.uniform(1000, 400000), 2) for _ in range(no)]),
        pl.Series("o_orderstatus", [r2.choice("FOP") for _ in range(no)]))
    # Suppliers 5–8 in EUROPE (q2, q11), 9–10 in CANADA (q20), 11–12 in SAUDI
    # ARABIA (q21); 13 and 14 have complaints (q16).
    home = {5: 6, 6: 6, 7: 7, 8: 7, 9: 3, 10: 3, 11: 20, 12: 20}
    supplier = supplier.with_columns(
        pl.col("s_suppkey").replace_strict(home, default=pl.col("s_nationkey")).cast(pl.Int32).alias("s_nationkey"),
        pl.when(pl.col("s_suppkey").is_in([13, 14])).then(pl.lit("Customer slow Complaints"))
        .otherwise(pl.col("s_comment")).alias("s_comment"))
    # Part 4 is q2's brass part of size 15, part 5 q17's, part 6 q20's forest part.
    part = part.with_columns(
        pl.when(pl.col("p_partkey") == 4).then(15).otherwise(pl.col("p_size")).cast(pl.Int32).alias("p_size"),
        pl.when(pl.col("p_partkey") == 4).then(pl.lit("ECONOMY BURNISHED BRASS")).otherwise(pl.col("p_type")).alias("p_type"),
        pl.when(pl.col("p_partkey") == 5).then(pl.lit("Brand#23")).otherwise(pl.col("p_brand")).alias("p_brand"),
        pl.when(pl.col("p_partkey") == 5).then(pl.lit("MED BOX")).otherwise(pl.col("p_container")).alias("p_container"),
        pl.when(pl.col("p_partkey") == 6).then(pl.lit("forest green khaki")).otherwise(pl.col("p_name")).alias("p_name"))
    # q2's cheapest European supplier of part 4 is a tie of two, and a Canadian
    # one is cheaper still, so a subquery that loses its comma join's keys and
    # takes every supplier's minimum answers no row (the v0.10 audit's C1, step
    # 582); q20's part 6 has two Canadian suppliers, one of whom shipped it in 1994.
    planted = pl.DataFrame({"ps_partkey": [4, 4, 4, 4, 6, 6], "ps_suppkey": [5, 7, 8, 9, 9, 10],
                            "ps_supplycost": [100.5, 80.25, 80.25, 50.0, 10.0, 12.0],
                            "ps_availqty": [50, 60, 70, 80, 100, 100]},
                           schema=partsupp.schema)
    partsupp = pl.concat([partsupp.filter(~pl.col("ps_partkey").is_in([4, 6])), planted]).sort("ps_partkey", "ps_suppkey")
    # Orders 196–200 hold only planted lines: q21's 196 (supplier 11 alone late)
    # and 197 (12 late, and 4 too).
    orders = orders.with_columns(
        pl.when(pl.col("o_orderkey").is_in([196, 197])).then(pl.lit("F")).otherwise(pl.col("o_orderstatus"))
        .alias("o_orderstatus"))
    lines = [(((row[0] - 1) % 195) + 1,) + row[1:] if row[0] > 195 else row for row in lines]
    def plant(k: int, **kw):
        names = {"order": 0, "part": 1, "supp": 2, "qty": 3, "ship": 9, "commit": 10, "receipt": 11}
        row = list(lines[k])
        for key, v in kw.items():
            row[names[key]] = v
        lines[k] = tuple(row)
    for j, qty in enumerate([1.0, 2.0, 3.0, 30.0, 40.0, 50.0, 4.0, 45.0]):
        plant(40 + j, part=5, qty=qty)  # q17: below a fifth of part 5's mean, four
    for j in range(4):
        plant(60 + j, part=6, supp=9, qty=10.0, ship=datetime.date(1994, 6, 1))  # q20
    for j in range(15):
        plant(100 + j, order=1, qty=30.0)  # q18: order 1's quantity past 300
    jan = lambda d: datetime.date(1995, 1, d)
    plant(120, order=196, supp=11, commit=jan(10), receipt=jan(20))
    plant(121, order=196, supp=3, commit=jan(10), receipt=jan(5))
    plant(122, order=197, supp=12, commit=jan(10), receipt=jan(20))
    plant(123, order=197, supp=4, commit=jan(10), receipt=jan(20))
    cols = ["l_orderkey", "l_partkey", "l_suppkey", "l_quantity", "l_extendedprice", "l_discount", "l_tax",
            "l_returnflag", "l_linestatus", "l_shipdate", "l_commitdate", "l_receiptdate", "l_shipmode", "l_shipinstruct"]
    lineitem = pl.DataFrame({c: [row[i] for row in lines] for i, c in enumerate(cols)}).with_columns(
        pl.col("l_orderkey", "l_partkey", "l_suppkey").cast(pl.Int64),
        pl.col("l_shipdate", "l_commitdate", "l_receiptdate").cast(pl.Date))
    return {"region": region, "nation": nation, "supplier": supplier, "customer": customer, "part": part,
            "partsupp": partsupp, "orders": orders, "lineitem": lineitem}


def tables_h2o_join() -> dict[str, pl.DataFrame]:
    """h2o's join tables, small: x, and small, medium and big to join it with."""
    r = random.Random(5772)

    def frame(n: int, k: int, cols: list[str], v: str) -> pl.DataFrame:
        ids = {c: [r.randint(1, k) for _ in range(n)] for c in ("id1", "id2", "id3")}
        data = {}
        for c in cols:
            if c in ids:
                data[c] = pl.Series(ids[c], dtype=pl.Int32)
            else:  # id4..id6: an integer key's label
                data[c] = [f"id{x}" for x in ids["id" + str(int(c[2]) - 3)]]
        data[v] = [round(r.uniform(0, 100), 6) for _ in range(n)]
        return pl.DataFrame(data)

    return {"x": frame(200, 30, ["id1", "id2", "id3", "id4", "id5", "id6"], "v1"),
            "small": frame(12, 12, ["id1", "id4"], "v2"),
            "medium": frame(40, 30, ["id1", "id2", "id4", "id5"], "v2"),
            "big": frame(200, 30, ["id1", "id2", "id3", "id4", "id5", "id6"], "v2")}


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
    # Step 580's random SQL: // of floats is DuckDB's /, a zero divisor among them.
    q("division_float", "SELECT id, f // 3.0 AS a, f // CAST(i32 AS DOUBLE) AS b, CAST(i32 AS DOUBLE) // 4 AS c, "
      "f / CAST(i32 AS DOUBLE) AS e FROM t ORDER BY id")
    # % of floats is fmod, the dividend's sign, a zero divisor among the inputs.
    q("remainder_float", "SELECT id, f % 3.0 AS a, f % CAST(i32 AS DOUBLE) AS b, CAST('1e300' AS DOUBLE) % f AS c, "
      "-f % 7.5 AS e FROM t ORDER BY id")
    # An integer literal's type: a BIGINT where its digits do not fit an INTEGER,
    # -2147483648 among them; beside a TINYINT or SMALLINT, in CASE or coalesce, that
    # type where it fits.
    q("literal_types", "SELECT id, -2147483648 AS a, -(-2147483648) AS b, 127 * -2147483648 AS c, "
      "CASE WHEN id > 3 THEN -108 ELSE CAST(NULL AS TINYINT) END AS e, "
      "CASE WHEN id > 3 THEN i16 ELSE 7 END AS g, coalesce(CAST(NULL AS SMALLINT), 7) AS h, "
      "coalesce(-2147483648, i32) AS j FROM t ORDER BY id")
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
    for gb in ["gb1", "gb2", "gb3", "gb4", "gb5", "gb6", "gb7", "gb8", "gb9", "gb10"]:
        q(f"h2o_{gb}", bench(f"h2o/{gb}.sql"), inputs=g1, order="set", float="rel:1e-9")

    # Step 577: joins, subqueries in FROM, WITH, LIKE, EXTRACT, SUBSTRING.
    tu = {"t": table_t(), "u": table_u()}
    q("join_on", "SELECT t.id, u.w FROM t JOIN u ON t.id = u.id ORDER BY t.id, u.w", inputs=tu)
    q("join_left", "SELECT t.id, u.w, u.s FROM t LEFT JOIN u ON t.id = u.id ORDER BY t.id, u.w NULLS FIRST", inputs=tu,
      order="set")
    q("join_right", "SELECT t.id AS tid, u.id AS uid, u.w FROM t RIGHT OUTER JOIN u ON t.id = u.id "
      "ORDER BY uid NULLS FIRST, u.w, tid", inputs=tu)
    q("join_full", "SELECT t.id AS tid, u.id AS uid FROM t FULL JOIN u ON t.id = u.id", inputs=tu, order="set")
    q("join_cross", "SELECT t.id, u.w FROM t CROSS JOIN u WHERE t.id < 3 AND u.w > 7", inputs=tu, order="set")
    q("join_using", "SELECT id, t.s AS ts, u.s AS us FROM t JOIN u USING (id) ORDER BY id, us", inputs=tu)
    q("join_using_two", "SELECT s, id, w FROM t JOIN u USING (id, s) ORDER BY id, w", inputs=tu)
    q("join_using_star", "SELECT * FROM t JOIN u USING (id, s) ORDER BY id, w", inputs=tu)
    q("join_left_using_star", "SELECT * FROM u LEFT JOIN t USING (id, s)", inputs=tu, order="set")
    q("join_full_using", "SELECT id, w, i16 FROM u FULL JOIN t USING (id)", inputs=tu, order="set")
    q("comma_join", "SELECT t.id, u.w FROM t, u WHERE t.id = u.id AND u.w > 2 ORDER BY t.id, u.w", inputs=tu)
    q("comma_join_keys_typed", "SELECT a.id, b.w FROM u AS b, t AS a WHERE b.id = a.id ORDER BY a.id, b.w", inputs=tu)
    q("self_join", "SELECT a.id, b.id AS next FROM t a, t b WHERE a.id + 1 = b.id AND a.i32 > 0 ORDER BY a.id", inputs=tu)
    q("join_on_extra", "SELECT t.id, u.w FROM t JOIN u ON t.id = u.id AND u.w > t.i32 ORDER BY t.id, u.w", inputs=tu)
    q("left_join_right_filter", "SELECT t.id, count(u.w) AS n FROM t LEFT JOIN u ON t.id = u.id AND u.s NOT LIKE '%a%' "
      "GROUP BY t.id ORDER BY t.id", inputs=tu)
    q("join_group", "SELECT u.s, sum(t.f) AS total, count(*) AS n FROM t JOIN u ON t.id = u.id GROUP BY u.s ORDER BY u.s",
      inputs=tu, float="rel:1e-12")
    q("derived", "SELECT k, n FROM (SELECT s AS k, count(*) AS n FROM t GROUP BY s) AS g WHERE n > 1 ORDER BY k")
    q("derived_columns", "SELECT a + b AS c FROM (SELECT id, i32 FROM t) AS x(a, b) ORDER BY c NULLS FIRST")
    q("derived_join", "SELECT g.k, u.w FROM (SELECT id AS k FROM t WHERE b) g JOIN u ON g.k = u.id ORDER BY g.k, u.w",
      inputs=tu)
    q("with_one", "WITH big AS (SELECT id, f FROM t WHERE f > 0) SELECT id FROM big ORDER BY id")
    q("with_two", "WITH a AS (SELECT id, i32 FROM t), b AS (SELECT id FROM a WHERE i32 > 0) "
      "SELECT count(*) AS n FROM b")
    q("with_twice", "WITH a AS (SELECT id, s FROM t WHERE id < 10) SELECT x.id, y.id AS yid FROM a x JOIN a y ON x.s = y.s "
      "ORDER BY x.id, yid")
    q("with_columns", "WITH a (k, v) AS (SELECT s, i32 FROM t) SELECT k, max(v) AS m FROM a GROUP BY k ORDER BY k")
    q("like", "SELECT id, s LIKE 'a%' AS a, s LIKE '%t' AS b, s LIKE '%a%' AS c, s LIKE 'c_t' AS d, s LIKE 'cat' AS e, "
      "s NOT LIKE 'B%' AS g, s ILIKE 'b%' AS h, s LIKE '%''%' AS k FROM t ORDER BY id")
    q("names_like", "SELECT id, s LIKE 'a%', s NOT LIKE '%b', s ILIKE 'A%', s NOT ILIKE 'z%' FROM t ORDER BY id")
    q("extract", "SELECT id, extract(year FROM d) AS y, extract(month FROM d) AS m, extract(day FROM d) AS dd, "
      "extract(quarter FROM d) AS q, extract(dow FROM d) AS w, extract(doy FROM d) AS y2, date_part('isodow', d) AS iw, "
      "year(d) AS y3 FROM t ORDER BY id")
    q("names_extract", "SELECT id, extract(year FROM d), date_part('month', d), year(d) FROM t ORDER BY id")
    q("substring", "SELECT id, substring(s FROM 2 FOR 2) AS a, substring(s, 1, 3) AS b, substr(s, 2) AS c, "
      "substring(s FROM 3) AS e FROM t ORDER BY id")
    q("names_substring", "SELECT id, substring(s FROM 2 FOR 2), substr(s, 2), nullif(s, 'cat') FROM t ORDER BY id")
    q("names_casts_lower", "SELECT id, i32::double, CAST(d AS date), CAST(i32 AS int), i32::hugeint FROM t ORDER BY id")

    def named(tables: dict[str, pl.DataFrame], sql: str) -> dict[str, pl.DataFrame]:
        """The tables sql names: a recording holds only those."""
        return {k: v for k, v in tables.items() if re.search(rf"\b{k}\b", sql)}

    pdsh = tables_pdsh()
    for qn in ["q2", "q3", "q4", "q5", "q7", "q8", "q9", "q10", "q11", "q12", "q13", "q14", "q15", "q16", "q17",
               "q18", "q19", "q20", "q21", "q22"]:
        sql = bench(f"pdsh/{qn}.sql")
        q(f"pdsh_{qn}", sql, inputs=named(pdsh, sql), float="rel:1e-9")
    h2oj = tables_h2o_join()
    for jn in ["j1", "j2", "j3", "j4", "j5"]:
        sql = bench(f"h2o/{jn}.sql")
        q(f"h2o_{jn}", sql, inputs=named(h2oj, sql), order="set", float="rel:1e-9")

    # Step 578: subqueries.
    q("scalar_where", "SELECT id FROM t WHERE i32 > (SELECT avg(i32) FROM t) ORDER BY id")
    q("scalar_select", "SELECT id, i32 - (SELECT min(i32) FROM t) AS d FROM t ORDER BY id")
    q("scalar_having", "SELECT s, count(*) AS n FROM t GROUP BY s HAVING count(*) > (SELECT count(*) FROM t) / 10 "
      "ORDER BY s")
    q("scalar_in_aggregate", "SELECT sum(i32 * (SELECT max(w) FROM u)) AS x, (SELECT count(*) FROM u) AS n FROM t",
      inputs=tu)
    q("scalar_grouped_select", "SELECT s, count(*) * 100.0 / (SELECT count(*) FROM t) AS pct FROM t GROUP BY s ORDER BY s")
    q("scalar_empty", "SELECT id FROM t WHERE i32 > (SELECT max(w) FROM u WHERE w > 100) ORDER BY id", inputs=tu)
    q("names_scalar", "SELECT id, (SELECT max(w) FROM u) FROM t ORDER BY id", inputs=tu)
    q("correlated_avg", "SELECT id, w FROM u WHERE w > (SELECT avg(w) FROM u AS v WHERE v.s = u.s) ORDER BY id, w",
      inputs=tu)
    q("correlated_count", "SELECT id FROM t WHERE (SELECT count(*) FROM u WHERE u.id = t.id) = 0 ORDER BY id", inputs=tu)
    q("correlated_two_keys", "SELECT id, i32 FROM t WHERE i32 < (SELECT max(w) FROM u WHERE u.id = t.id AND u.s = t.s) "
      "ORDER BY id", inputs=tu)
    q("exists", "SELECT id FROM t WHERE EXISTS (SELECT * FROM u WHERE u.id = t.id) ORDER BY id", inputs=tu)
    q("not_exists", "SELECT id FROM t WHERE NOT EXISTS (SELECT * FROM u WHERE u.id = t.id) ORDER BY id", inputs=tu)
    q("exists_other", "SELECT id FROM t WHERE EXISTS (SELECT 1 FROM u WHERE u.id = t.id AND u.w > t.i32) ORDER BY id",
      inputs=tu)
    q("not_exists_other", "SELECT id FROM t WHERE NOT EXISTS (SELECT 1 FROM u WHERE u.id = t.id AND u.w > t.i32 "
      "AND u.w < t.i32 + u.w + 5) ORDER BY id", inputs=tu)
    q("exists_no_key", "SELECT id FROM t WHERE EXISTS (SELECT 1 FROM u WHERE u.w > t.i32 + 20) ORDER BY id", inputs=tu)
    q("exists_uncorrelated", "SELECT count(*) AS n FROM t WHERE EXISTS (SELECT * FROM u WHERE w > 8)", inputs=tu)
    q("not_exists_uncorrelated", "SELECT count(*) AS n FROM t WHERE NOT EXISTS (SELECT * FROM u WHERE w > 100)",
      inputs=tu)
    q("in_subquery", "SELECT id FROM t WHERE id IN (SELECT id FROM u) ORDER BY id", inputs=tu)
    q("not_in_null", "SELECT id FROM t WHERE id NOT IN (SELECT id FROM u)", inputs=tu, order="set")
    q("not_in", "SELECT id FROM t WHERE id NOT IN (SELECT id FROM u WHERE id IS NOT NULL) ORDER BY id", inputs=tu)
    q("not_in_empty", "SELECT i32 FROM t WHERE i32 NOT IN (SELECT id FROM u WHERE w > 100)", inputs=tu, order="set")
    q("not_in_null_probe", "SELECT id, i32 FROM t WHERE i32 NOT IN (SELECT w FROM u) ORDER BY id", inputs=tu)
    q("not_of_in", "SELECT id FROM t WHERE NOT (id IN (SELECT id FROM u WHERE id IS NOT NULL)) ORDER BY id", inputs=tu)
    q("in_grouped", "SELECT id FROM t WHERE s IN (SELECT s FROM t GROUP BY s HAVING count(*) > 4) ORDER BY id")
    q("in_nested", "SELECT id FROM t WHERE id IN (SELECT id FROM u WHERE w > (SELECT avg(w) FROM u)) ORDER BY id",
      inputs=tu)
    q("in_having", "SELECT s, count(*) AS n FROM t GROUP BY s HAVING s IN (SELECT s FROM u) ORDER BY s", inputs=tu)
    q("subquery_in_derived", "SELECT k, count(*) AS n FROM (SELECT s AS k FROM t WHERE EXISTS "
      "(SELECT * FROM u WHERE u.id = t.id)) AS x GROUP BY k ORDER BY k", inputs=tu)

    # Step 579: windows, QUALIFY, set operations, corr.
    q("win_row_number", "SELECT id, s, row_number() OVER (PARTITION BY s ORDER BY id) AS rn FROM t ORDER BY id")
    q("win_row_number_nulls", "SELECT id, row_number() OVER (ORDER BY f DESC NULLS FIRST, id) AS rn, "
      "row_number() OVER (PARTITION BY b ORDER BY f, id DESC) AS rb FROM t ORDER BY id")
    q("win_rank", "SELECT id, rank() OVER (PARTITION BY b ORDER BY i32) AS r, "
      "dense_rank() OVER (PARTITION BY b ORDER BY i32) AS d FROM t ORDER BY id")
    q("win_rank_desc", "SELECT id, rank() OVER (ORDER BY s DESC) AS r, dense_rank() OVER (ORDER BY s) AS d, "
      "rank() OVER (ORDER BY s, i16) AS r2, rank() OVER (PARTITION BY s) AS r3 FROM t ORDER BY id")
    q("win_aggregates", "SELECT id, sum(i32) OVER (PARTITION BY s) AS a, count(*) OVER () AS n, "
      "avg(f) OVER (PARTITION BY b) AS m, max(i16) OVER (PARTITION BY s, b) AS x, count(i32) OVER (PARTITION BY s) AS c "
      "FROM t ORDER BY id", float="rel:1e-12")
    q("win_expression", "SELECT id, i32 - avg(i32) OVER (PARTITION BY s) AS dev, "
      "row_number() OVER (ORDER BY id) * 10 AS ten FROM t ORDER BY id", float="rel:1e-12")
    q("qualify", "SELECT id, s FROM t QUALIFY row_number() OVER (PARTITION BY s ORDER BY id DESC) = 1 "
      "ORDER BY s NULLS FIRST")
    q("qualify_alias", "SELECT id, s, rank() OVER (PARTITION BY s ORDER BY i32) AS r FROM t QUALIFY r <= 2 ORDER BY id")
    q("win_grouped", "SELECT s, count(*) AS n, rank() OVER (ORDER BY count(*) DESC) AS r FROM t GROUP BY s "
      "ORDER BY s NULLS FIRST")
    q("win_derived", "SELECT s, id FROM (SELECT s, id, row_number() OVER (PARTITION BY s ORDER BY f DESC, id) AS k "
      "FROM t WHERE f IS NOT NULL) AS x WHERE k <= 2 ORDER BY s, id")
    q("names_window", "SELECT id, row_number() OVER (PARTITION BY s ORDER BY id DESC), sum(i32) OVER (PARTITION BY s), "
      "rank() OVER (ORDER BY i32 NULLS FIRST), count(*) OVER () FROM t ORDER BY id")
    q("corr", "SELECT s, corr(i32, f) AS r, corr(f, i16) AS r2 FROM t GROUP BY s ORDER BY s NULLS FIRST",
      float="rel:1e-9")
    q("union_all", "SELECT id FROM t WHERE id < 5 UNION ALL SELECT id FROM u ORDER BY id NULLS FIRST", inputs=tu)
    q("union", "SELECT s FROM t UNION SELECT s FROM u", inputs=tu, order="set")
    q("intersect", "SELECT s FROM t INTERSECT SELECT s FROM u ORDER BY s NULLS FIRST", inputs=tu)
    q("except", "SELECT id FROM t EXCEPT SELECT id FROM u ORDER BY id", inputs=tu)
    q("set_precedence", "SELECT id FROM t WHERE id < 10 UNION SELECT id FROM u INTERSECT SELECT id FROM t WHERE id > 5 "
      "ORDER BY 1 NULLS FIRST", inputs=tu)
    q("union_names", "SELECT id AS k, s FROM t WHERE id < 3 UNION ALL SELECT w, s FROM u WHERE w > 8 ORDER BY k, s",
      inputs=tu)
    q("union_limit", "SELECT id FROM t UNION SELECT id FROM u ORDER BY id DESC NULLS LAST LIMIT 3 OFFSET 1", inputs=tu)
    q("union_in_subquery", "SELECT id FROM t WHERE i32 IN (SELECT id FROM u WHERE w > 5 UNION SELECT i32 FROM t "
      "WHERE id > 35) ORDER BY id", inputs=tu)
    q("union_cte", "WITH a AS (SELECT id FROM t UNION ALL SELECT id FROM u) SELECT count(*) AS n, count(id) AS m FROM a",
      inputs=tu)

    # Outside what this step answers: DuckDB answers each, ursus refuses it by name.
    refused("refuse_window_frame", "SELECT sum(i32) OVER (ORDER BY id ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) "
            "AS x FROM t", "a window frame")
    refused("refuse_running_sum", "SELECT sum(i32) OVER (ORDER BY id) AS x FROM t", "a running sum")
    refused("refuse_lag", "SELECT lag(i32) OVER (ORDER BY id) AS x FROM t", "the window function lag")
    refused("refuse_named_window", "SELECT row_number() OVER w AS x FROM t WINDOW w AS (ORDER BY id)", "a named window")
    refused("refuse_intersect_all", "SELECT id FROM t INTERSECT ALL SELECT id FROM t", "INTERSECT ALL")
    refused("refuse_union_by_name", "SELECT id FROM t UNION BY NAME SELECT id FROM t", "UNION BY NAME")
    refused("refuse_correlated_in", "SELECT id FROM t WHERE id IN (SELECT id FROM t AS v WHERE v.i32 = t.i32)",
            "a correlated IN")
    refused("refuse_exists_under_or", "SELECT id FROM t WHERE i32 > 0 OR EXISTS (SELECT * FROM t AS v)",
            "EXISTS is supported only")
    refused("refuse_correlated_select", "SELECT id, (SELECT count(*) FROM t AS v WHERE v.i32 = t.i32) AS n FROM t",
            "a correlated subquery outside WHERE")
    refused("refuse_scalar_rows", "SELECT id FROM t WHERE i32 = (SELECT i32 FROM t AS v WHERE v.id = 1)",
            "a scalar subquery other than")
    refused("refuse_correlated_inequality", "SELECT id FROM t WHERE i32 > (SELECT max(i32) FROM t AS v "
            "WHERE v.id < t.id)", "correlation other than equalities")
    refused("refuse_correlated_having", "SELECT id FROM t WHERE i32 >= (SELECT max(i32) FROM t AS v "
            "WHERE v.s = t.s GROUP BY v.s HAVING count(*) > 1)", "a correlated subquery with GROUP BY or HAVING")
    refused("refuse_table_function", "SELECT * FROM range(3)", "the table function range")
    refused("refuse_natural_join", "SELECT * FROM t NATURAL JOIN t AS v", "NATURAL JOIN")
    refused("refuse_left_join_left_term", "SELECT t.id FROM t LEFT JOIN t AS v ON t.id = v.id AND t.i32 > 0", "LEFT JOIN's ON")
    refused("refuse_full_join_inequality", "SELECT t.id FROM t FULL JOIN t AS v ON t.id < v.id", "FULL JOIN's ON")
    refused("refuse_recursive", "WITH RECURSIVE r AS (SELECT 1 AS n) SELECT * FROM r", "WITH RECURSIVE")
    refused("refuse_like_escape", "SELECT id FROM t WHERE s LIKE 'a!%' ESCAPE '!'", "ESCAPE")
    refused("refuse_join_duplicate_names", "SELECT * FROM t JOIN t AS v ON t.id = v.id", "two result columns")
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

    # The v0.10 audit's correlation probes (context_files/audit-0.10-sql.md, step
    # 582): a comma join inside a correlated subquery keeps its keys; an
    # expression over a correlated aggregate is computed over no rows' aggregates
    # where no group matches; a scalar subquery in GROUP BY.
    q("audit_corr_not_exists_comma", "SELECT id FROM t WHERE NOT EXISTS (SELECT 1 FROM u, t AS v "
      "WHERE u.id = v.id AND v.id = t.id) ORDER BY id", inputs=tu)
    q("audit_corr_exists_comma", "SELECT id FROM t WHERE EXISTS (SELECT 1 FROM u, t AS v "
      "WHERE u.id = v.id AND v.i32 = t.i32 AND u.w > 7) ORDER BY id", inputs=tu)
    q("audit_corr_scalar_comma", "SELECT id FROM t WHERE (SELECT count(*) FROM u, t AS v "
      "WHERE u.id = v.id AND v.s = t.s) BETWEEN 1 AND 29 ORDER BY id", inputs=tu)
    q("audit_corr_coalesce_sum", "SELECT id FROM t WHERE (SELECT coalesce(sum(w), 0) FROM u "
      "WHERE u.id = t.id) = 0 ORDER BY id", inputs=tu)
    q("audit_corr_count_expr", "SELECT id FROM t WHERE (SELECT count(*) + 1 FROM u WHERE u.id = t.id) = 1 "
      "ORDER BY id", inputs=tu)
    q("audit_corr_max_is_null", "SELECT id FROM t WHERE (SELECT max(w) FROM u WHERE u.id = t.id) IS NULL "
      "AND (SELECT count(w) * 2 + count(*) FROM u WHERE u.id = t.id) = 0 ORDER BY id", inputs=tu)
    q("audit_exists_limit", "SELECT id FROM t WHERE EXISTS (SELECT 1 FROM u WHERE u.id = t.id LIMIT 1) "
      "ORDER BY id", inputs=tu)
    q("audit_exists_limit_zero", "SELECT id FROM t WHERE NOT EXISTS (SELECT 1 FROM u WHERE u.id = t.id LIMIT 0) "
      "ORDER BY id", inputs=tu)
    q("audit_exists_aggregate", "SELECT id FROM t WHERE EXISTS (SELECT count(*) FROM u WHERE u.id = t.id) "
      "ORDER BY id", inputs=tu)
    q("audit_group_by_scalar", "SELECT i32 > (SELECT avg(i32) FROM t) AS hi, count(*) AS n FROM t "
      "GROUP BY 1 ORDER BY 1 NULLS FIRST")
    refused("audit_corr_two_levels", "SELECT id FROM t WHERE EXISTS (SELECT 1 FROM t AS u WHERE EXISTS "
            "(SELECT 1 FROM t AS v WHERE v.id = u.id AND v.i16 = t.i16))", "a correlation that deep")
    refused("audit_exists_qualify", "SELECT id FROM t WHERE EXISTS (SELECT 1 FROM t AS u WHERE u.id = t.id "
            "QUALIFY row_number() OVER (ORDER BY u.i16, u.id) = 1)", "a correlated subquery with QUALIFY")

    # The v0.10 audit's structure probes (step 583): a star over a comma join in
    # FROM's order; GROUP BY ALL and HAVING alone; aliases in WHERE, HAVING and a
    # grouped QUALIFY, a column winning over one; DISTINCT sorted by a select
    # item's expression; a LIMIT past any frame; 5e-1 beside 0.5; a column named as
    # the binder names its own; nested comments; two names alike but for case.
    q("audit_comma_star_order", "SELECT * FROM region, supplier, nation WHERE s_nationkey = n_nationkey "
      "AND n_regionkey = r_regionkey ORDER BY s_suppkey",
      inputs={k: pdsh[k] for k in ("region", "supplier", "nation")})
    q("audit_distinct_order_qualified", "SELECT DISTINCT t.s FROM t JOIN u ON t.id = u.id "
      "ORDER BY t.s NULLS FIRST", inputs=tu)
    q("audit_distinct_order_expr", "SELECT DISTINCT upper(s) FROM t ORDER BY upper(s) NULLS FIRST")
    q("audit_having_alias", "SELECT s, count(*) AS n FROM t GROUP BY s HAVING n > 4 ORDER BY s")
    q("audit_where_alias", "SELECT id, i32 * 2 AS x FROM t WHERE x > 10 ORDER BY id")
    q("audit_where_alias_column_wins", "SELECT id, i32 * 100 AS i16 FROM t WHERE i16 > 100 ORDER BY id")
    q("audit_qualify_alias_grouped", "SELECT s, count(*) AS n, rank() OVER (ORDER BY count(*) DESC, s "
      "NULLS FIRST) AS r FROM t GROUP BY s QUALIFY r <= 3 ORDER BY r")
    q("audit_group_by_all_constant", "SELECT 'k' AS tag, count(*) AS n FROM t WHERE id < 0 GROUP BY ALL")
    q("audit_group_by_all_literal_only", "SELECT 'k' AS tag FROM t GROUP BY ALL")
    q("audit_having_no_aggregate", "SELECT 'a' AS c FROM t HAVING 1 = 1")
    q("audit_having_no_aggregate_false", "SELECT 'a' AS c FROM t HAVING 1 = 0")
    q("audit_limit_huge", "SELECT id FROM t ORDER BY id LIMIT 3000000000")
    q("audit_limit_huge_offset", "SELECT id FROM t ORDER BY id LIMIT 3000000000 OFFSET 38")
    q("audit_canon_decimal_double", "SELECT max(i32 * 0.5) AS a, max(i32 * 5e-1) AS b FROM t")
    q("audit_internal_name_clash", "SELECT __sql_w1 AS x, max(i32) OVER (PARTITION BY s) AS y FROM "
      "(SELECT id AS __sql_w1, i32, s FROM t) AS z ORDER BY x")
    q("audit_nested_comment", "SELECT id /* a /* b */ + 1000 -- */\nFROM t ORDER BY id")
    q("audit_names_differ_in_case", "SELECT id AS a, i32 AS A FROM t ORDER BY id")

    # The v0.10 audit's semantics probes (step 585): a set operation's NULL side
    # typed by the other; dates less dates and plus integers, beside timestamps;
    # integers as conditions; decimals cast with rounding; corr of no pairs;
    # DISTINCT with FILTER; count(); a long substr; round to tens; a string
    # argument beside a DATE.
    q("audit_union_null_branch", "SELECT id, b, i16, dec FROM t WHERE id < 4 UNION ALL "
      "SELECT id, NULL AS b, NULL AS i16, NULL AS dec FROM t WHERE id > 36 ORDER BY id")
    q("audit_union_null_date", "SELECT d FROM t WHERE id < 3 UNION ALL SELECT NULL AS d FROM u", inputs=tu)
    q("audit_union_both_null", "SELECT NULL AS x FROM t WHERE id < 2 UNION ALL SELECT NULL FROM t WHERE id = 39")
    q("audit_date_diff", "SELECT id, d - DATE '2020-01-01' AS a, d - d AS b FROM t ORDER BY id")
    q("audit_date_plus_int", "SELECT id, d + 1 AS a, d - 7 AS b, d + i32 AS c, 3 + d AS e FROM t ORDER BY id")
    q("audit_date_vs_timestamp", "SELECT id FROM t WHERE d < TIMESTAMP '2020-02-01 12:00:00' ORDER BY id")
    q("audit_int_logic", "SELECT id, NOT i32 AS a, i32 AND i16 AS c, i32 OR 0 AS e FROM t ORDER BY id")
    q("audit_int_condition", "SELECT id FROM t WHERE i32 ORDER BY id")
    q("audit_try_cast_decimal", "SELECT id, TRY_CAST(dec AS INTEGER) AS a, TRY_CAST(dec AS DECIMAL(10,1)) AS c, "
      "TRY_CAST(-2.5 AS INTEGER) AS e FROM t ORDER BY id")
    q("audit_cast_decimal_round", "SELECT id, CAST(dec AS BIGINT) AS a, CAST(dec AS DECIMAL(9,1)) AS c "
      "FROM t ORDER BY id")
    q("audit_corr_degenerate", "SELECT corr(i32, f) FILTER (WHERE id < 0) AS a, corr(i32, f) FILTER "
      "(WHERE id = 0) AS b, corr(i16, i32) FILTER (WHERE i32 = 9) AS c FROM t", float="rel:1e-9")
    q("audit_distinct_filter", "SELECT s, sum(DISTINCT i32) FILTER (WHERE b) AS a, avg(DISTINCT i16) "
      "FILTER (WHERE i32 > 0) AS c, count(DISTINCT i32) FILTER (WHERE b) AS n FROM t GROUP BY s ORDER BY s",
      float="rel:1e-12")
    q("audit_count_no_args", "SELECT count() AS n FROM t")
    q("audit_substr_long", "SELECT id, substr(s, 1, 2000) AS a FROM t ORDER BY id")
    q("audit_round_negative", "SELECT id, round(f, -1) AS a, round(f, -2) AS b FROM t ORDER BY id",
      float="rel:1e-12")
    q("audit_param_string_date", "SELECT id FROM t WHERE d >= $1 ORDER BY id", args=["2020-03-01"])

    # The v0.10 audit's DECIMAL and FLOAT typing probes (step 586): a HUGEINT
    # beside a DECIMAL; ^, // and sqrt of decimals as DOUBLE; DECIMAL widths of +,
    # - and BIGINT; floor, ceil and round typed as DuckDB types them; a FLOAT beside
    # literals; median of a DECIMAL; FLOAT(p).
    q("audit_hugeint_decimal", "SELECT s, 100.0 * sum(i32) / count(*) AS pct, sum(i16) * 0.5 AS half FROM t "
      "GROUP BY s HAVING sum(i32) > 2.5 ORDER BY s", float="rel:1e-12")
    q("audit_decimal_pow", "SELECT id, abs(f) ^ 0.5 AS a, power(abs(i16), 0.5) AS b, dec ^ 2 AS c, "
      "sqrt(abs(dec)) AS e FROM t ORDER BY id", float="rel:1e-12")
    q("audit_decimal_div", "SELECT id, dec // 2 AS a, i32 // 2.5 AS b FROM t ORDER BY id")
    refused("audit_decimal_mod", "SELECT dec % 3 AS c FROM t", "% of a DECIMAL")
    q("audit_decimal_add_cap", "SELECT id, dec * 2 + 1 AS a, dec * dec - dec AS b FROM t ORDER BY id")
    q("audit_bigint_decimal_width", "SELECT id, id * 0.5 AS a, id * dec AS b FROM t ORDER BY id")
    q("audit_round_decimal", "SELECT id, floor(dec) AS a, ceil(dec) AS b, round(dec) AS c, round(dec, 1) AS e "
      "FROM t ORDER BY id")
    q("audit_round_integer", "SELECT id, floor(i32) AS a, ceil(i16) AS b, round(id) AS c, round(i32, 1) AS e "
      "FROM t ORDER BY id")
    q("audit_float32_literal", "SELECT id, CAST(f AS FLOAT) * 2 AS a, CAST(f AS FLOAT) - 1 AS b, "
      "CAST(f AS FLOAT) * 0.5 AS c, sqrt(abs(CAST(f AS FLOAT))) AS e FROM t ORDER BY id", float="rel:1e-6")
    q("audit_median_decimal", "SELECT b, median(dec) AS m, quantile_cont(dec, 0.25) AS q FROM t "
      "GROUP BY b ORDER BY b")
    q("audit_cast_float_precision", "SELECT id, CAST(f AS FLOAT(53)) AS a, f::FLOAT(10), CAST(i32 AS FLOAT(30)) "
      "FROM t ORDER BY id", float="rel:1e-6")

    # The v0.10 audit's names and parser probes (step 587): NOT folded into IN and
    # comparisons; negated and odd literals; keywords quoted; ASC kept; capitals
    # bare; LEFT and RIGHT as functions; LATERAL and LIMIT % refused by name. Then
    # the names of functions that are, or are not, keywords; doubles about the
    # exponent's thresholds; a window's NULLS.
    q("audit_names_not_in", "SELECT id, NOT i32 IN (1, 2), NOT NOT i32 > 0, NOT (i32 NOT IN (3)) FROM t ORDER BY id")
    q("audit_names_folded_literals", "SELECT id, - -1, -(-2), -0, -0.0, 5., 1e20, 2.5e-5 FROM t ORDER BY id")
    q("audit_names_keyword_column", "SELECT id, -dec, abs(dec), dec IS NULL, quarter(d) FROM t ORDER BY id")
    q("audit_names_window_asc", "SELECT id, row_number() OVER (ORDER BY id ASC), rank() OVER "
      "(PARTITION BY b ORDER BY i32 ASC NULLS FIRST) FROM t ORDER BY id")
    q("audit_names_upper_ident", "SELECT id, -I32, I32 IS NULL, abs(I32) FROM t ORDER BY id")
    q("audit_left_right", "SELECT id, left(s, 2) AS a, right(s, 2) AS b FROM t ORDER BY id")
    refused("audit_lateral", "SELECT t.id, x.n FROM t, LATERAL (SELECT count(*) AS n FROM t AS v "
            "WHERE v.i32 < t.i32) AS x", "LATERAL")
    refused("audit_limit_percent", "SELECT id FROM t LIMIT 10%", "PERCENT")
    q("audit_names_keyword_functions", "SELECT id, greatest(i32, i16), least(i32, i16), nullif(i32, 0), "
      "year(d), month(d), left(s, 1), right(s, 0) FROM t ORDER BY id")
    q("audit_names_double_literals", "SELECT id, 1e3, 1e15, 1e16, 1e-4, 1e-5, -1e20, 1.5e300, 12.5e-1 "
      "FROM t WHERE id < 2 ORDER BY id")
    q("audit_names_window_nulls", "SELECT id, row_number() OVER (ORDER BY i32 DESC NULLS LAST, id) FROM t "
      "ORDER BY id")
    return out
