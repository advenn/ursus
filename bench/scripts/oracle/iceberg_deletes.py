"""Apache Iceberg tables of deletes, as Spark writes them (step 566, I4).

The oracle workflow's iceberg-deletes job runs this, then has ursus read every table
with ScanIceberg (TestIcebergDeletesForSpark, URSUS_ICEBERG_DELETES_DIR). Each table
is held to its rows with the deleted rows removed by hand: the rows it was written
with, less those its deletes name, worked out here from the same writes. Spark's own
reading of the table is held to them first, so the deletes are known to say what the
script meant them to.

    python -m bench.scripts.oracle.iceberg_deletes DIR

Spark 3.5.5 writes the tables, with Iceberg 1.9.1's runtime, in a Hadoop catalog
under DIR. Under DIR it writes, beside the tables, a Parquet file of each table's
rows and DIR/cases.json.

The tables:
  - pos_v2: unpartitioned, merge-on-read. It has appends, then deletes and an update,
    which Spark writes as position deletes. An append between them is reached by no
    earlier delete.
  - pospart_v2: partitioned by identity(kind), with rows deleted and updated in one
    partition.
  - eq_v2: unpartitioned, with equality deletes committed through Iceberg's Java API:
    one on id, and one on (kind, n) whose rows hold nulls, which match nulls. An
    append after them, re-inserting a deleted id, is reached by neither.
  - eqpart_v2: partitioned by identity(kind), with an equality delete on n written in
    one partition, which leaves the other's equal rows.
  - dv_v3: format v3, deleted, so it holds a deletion vector. ursus refuses it.
  - escaped_v2: partitioned by identity(s), of values escaped in its directories
    (step 572).
  - replace_v2: partitioned by kind and months(d), with position deletes, whose
    partitions TestIcebergSinkForSpark replaces after it is read (step 571).
"""

from __future__ import annotations

import datetime as dt
import json
import pathlib
import sys

import pyarrow as pa
import pyarrow.parquet as pq
from pyspark.sql import SparkSession

ICEBERG = "1.9.1"
MOR = ("'format-version'='2', 'write.delete.mode'='merge-on-read', 'write.update.mode'='merge-on-read', "
       "'write.merge.mode'='merge-on-read'")

ARROW = {"bigint": pa.int64(), "string": pa.string(), "int": pa.int32(), "date": pa.date32(),
         "timestamp_ntz": pa.timestamp("us"), "double": pa.float64()}


def session(wh: pathlib.Path) -> SparkSession:
    """A Spark session of Iceberg's runtime and a Hadoop catalog, local, at wh."""
    return (SparkSession.builder.master("local[2]").appName("ursus-iceberg")
             .config("spark.jars.packages", f"org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:{ICEBERG}")
             .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
             .config("spark.sql.catalog.local", "org.apache.iceberg.spark.SparkCatalog")
             .config("spark.sql.catalog.local.type", "hadoop")
             .config("spark.sql.catalog.local.warehouse", str(wh))
             .config("spark.sql.catalog.local.cache-enabled", "false")
             .config("spark.sql.shuffle.partitions", "2")
             .config("spark.ui.enabled", "false")
             .config("spark.sql.session.timeZone", "UTC")
             .getOrCreate())


def main(argv: list[str]) -> int:
    out = pathlib.Path(argv[0]).resolve()
    out.mkdir(parents=True, exist_ok=True)
    wh = out / "warehouse"
    spark = session(wh)
    print(f"iceberg_deletes: Spark {spark.version}, Iceberg {ICEBERG}")
    jvm, gw = spark._jvm, spark.sparkContext._gateway
    cases: list[dict] = []

    def create(table: str, cols: list[tuple[str, str]], props: str, part: str = "") -> None:
        spec = f"PARTITIONED BY ({part})" if part else ""
        spark.sql(f"CREATE TABLE local.db.{table} ({', '.join(f'{n} {t}' for n, t in cols)}) USING iceberg "
                  f"{spec} TBLPROPERTIES ({props})")

    def append(table: str, cols: list[tuple[str, str]], rows: list[tuple]) -> None:
        ddl = ", ".join(f"{n} {t}" for n, t in cols)
        spark.createDataFrame(rows, ddl).coalesce(1).writeTo(f"local.db.{table}").append()

    def done(table: str, cols: list[tuple[str, str]], want: dict[int, tuple], refused: bool = False) -> None:
        rows = sorted(want.values())
        if not refused:
            got = sorted(tuple(r) for r in spark.table(f"local.db.{table}").collect())
            assert got == rows, f"{table}: Spark reads {len(got)} rows, the deletes by hand leave {len(rows)}"
        f = out / f"{table}.want.parquet"
        schema = pa.schema([pa.field(n, ARROW[t]) for n, t in cols])
        pq.write_table(pa.Table.from_pylist([dict(zip([n for n, _ in cols], r)) for r in rows], schema=schema), f)
        cases.append({"name": table, "table": str(wh / "db" / table), "want": str(f), "refused": refused})

    def equality_delete(table: str, cols: list[tuple[str, str]], rows: list[tuple], name: str,
                        partition: str = "") -> None:
        # An equality delete file in Parquet, its columns named and numbered as the
        # table's, committed as a row delta through Iceberg's Java API.
        tbl = jvm.org.apache.iceberg.spark.Spark3Util.loadIcebergTable(spark._jsparkSession, f"local.db.{table}")
        ids = gw.new_array(jvm.int, len(cols))
        fields = []
        for k, (n, t) in enumerate(cols):
            ids[k] = tbl.schema().findField(n).fieldId()
            fields.append(pa.field(n, ARROW[t], metadata={b"PARQUET:field_id": str(ids[k]).encode()}))
        path = wh / "db" / table / "data" / f"{name}.parquet"
        pq.write_table(pa.Table.from_pylist([dict(zip([n for n, _ in cols], r)) for r in rows],
                                            schema=pa.schema(fields)), path)
        b = (jvm.org.apache.iceberg.FileMetadata.deleteFileBuilder(tbl.spec()).ofEqualityDeletes(ids)
             .withPath(str(path)).withFormat(jvm.org.apache.iceberg.FileFormat.PARQUET)
             .withFileSizeInBytes(path.stat().st_size).withRecordCount(len(rows)))
        if partition:
            b = b.withPartitionPath(partition)
        tbl.newRowDelta().addDeletes(b.build()).commit()

    # pos_v2: position deletes, from deletes and an update.
    cols = [("id", "bigint"), ("s", "string")]
    create("pos_v2", cols, MOR)
    want = {i: (i, f"s{i}") for i in range(60)}
    append("pos_v2", cols, list(want.values()))
    spark.sql("DELETE FROM local.db.pos_v2 WHERE id % 7 = 0")
    want = {i: r for i, r in want.items() if i % 7}
    later = {i: (i, f"t{i}") for i in range(60, 80)}
    append("pos_v2", cols, list(later.values()))
    want |= later
    spark.sql("DELETE FROM local.db.pos_v2 WHERE id IN (3, 61)")
    del want[3], want[61]
    spark.sql("UPDATE local.db.pos_v2 SET s = 'u' WHERE id = 50")
    want[50] = (50, "u")
    done("pos_v2", cols, want)

    # pospart_v2: position deletes in one partition of three.
    cols = [("id", "bigint"), ("kind", "string"), ("n", "int")]
    create("pospart_v2", cols, MOR + ", 'write.spark.fanout.enabled'='true'", "kind")
    want = {i: (i, ["a", "b", None][i % 3], i % 10) for i in range(60)}
    append("pospart_v2", cols, list(want.values()))
    spark.sql("DELETE FROM local.db.pospart_v2 WHERE kind = 'a' AND id < 30")
    want = {i: r for i, r in want.items() if not (r[1] == "a" and i < 30)}
    spark.sql("UPDATE local.db.pospart_v2 SET n = -1 WHERE kind IS NULL AND id > 50")
    want = {i: (r[0], r[1], -1) if r[1] is None and i > 50 else r for i, r in want.items()}
    done("pospart_v2", cols, want)

    # eq_v2: equality deletes on id and on (kind, n), nulls matching nulls, and an
    # append after them that they do not reach.
    create("eq_v2", cols, "'format-version'='2'")
    want = {i: (i, ["a", "b", None][i % 3], None if i % 11 == 0 else i % 10) for i in range(60)}
    append("eq_v2", cols, list(want.values()))
    gone = {5, 6, 7, 100}
    equality_delete("eq_v2", [("id", "bigint")], [(i,) for i in sorted(gone)], "eq-delete-id")
    want = {i: r for i, r in want.items() if i not in gone}
    pairs = [("a", 1), (None, 2), ("b", None)]
    equality_delete("eq_v2", [("kind", "string"), ("n", "int")], pairs, "eq-delete-kind-n")
    want = {i: r for i, r in want.items() if (r[1], r[2]) not in pairs}
    later = {i: (i, ["a", "b", None][i % 3], None if i % 11 == 0 else i % 10) for i in range(60, 70)}
    later[5] = (5, "z", 0)
    append("eq_v2", cols, list(later.values()))
    want |= later
    done("eq_v2", cols, want)

    # eqpart_v2: an equality delete in one partition of two.
    create("eqpart_v2", cols, "'format-version'='2', 'write.spark.fanout.enabled'='true'", "kind")
    want = {i: (i, ["a", "b"][i % 2], i % 5) for i in range(30)}
    append("eqpart_v2", cols, list(want.values()))
    equality_delete("eqpart_v2", [("n", "int")], [(2,)], "eq-delete-n-in-b", partition="kind=b")
    want = {i: r for i, r in want.items() if not (r[1] == "b" and r[2] == 2)}
    done("eqpart_v2", cols, want)

    # escaped_v2 (step 572): partitioned by identity(s), of values Iceberg's writers
    # escape in a partition's directory (s=a+b, s=x%2Fy), which its manifests name as
    # written; with a position delete in one of them.
    cols = [("id", "bigint"), ("s", "string")]
    create("escaped_v2", cols, MOR + ", 'write.spark.fanout.enabled'='true'", "s")
    vals = ["a b", "x/y", "100%", "\u00fc", "a+b", "q=1&r", "%2F", None]
    want = {i: (i, vals[i % len(vals)]) for i in range(48)}
    append("escaped_v2", cols, list(want.values()))
    spark.sql("DELETE FROM local.db.escaped_v2 WHERE s = 'x/y' AND id < 20")
    want = {i: r for i, r in want.items() if not (r[1] == "x/y" and i < 20)}
    done("escaped_v2", cols, want)

    # dv_v3: a deletion vector, which ursus refuses.
    cols = [("id", "bigint"), ("s", "string")]
    try:
        create("dv_v3", cols, MOR.replace("'format-version'='2'", "'format-version'='3'"))
        want = {i: (i, f"s{i}") for i in range(10)}
        append("dv_v3", cols, list(want.values()))
        spark.sql("DELETE FROM local.db.dv_v3 WHERE id < 3")
        done("dv_v3", cols, {i: r for i, r in want.items() if i >= 3}, refused=True)
    except Exception as e:  # a runtime that writes no v3 table: the case is left out, said so
        print(f"iceberg_deletes: dv_v3 left out: {e}".splitlines()[0])

    # spark_made_v2 (step 568): a table Spark made, which TestIcebergSinkForSpark
    # appends to, and iceberg_check_writes.py reads again with Spark and pyiceberg.
    cols = [("id", "bigint"), ("s", "string"), ("d", "date"), ("ts", "timestamp_ntz"), ("f", "double"),
            ("n", "int")]
    create("spark_made_v2", cols, "'format-version'='2'")
    want = {i: (i, f"spark {i}", dt.date(2026, 1, 1) + dt.timedelta(days=i),
                dt.datetime(2026, 3, 1) + dt.timedelta(hours=7 * i), i * 0.5, None if i % 4 == 0 else i)
            for i in range(30)}
    append("spark_made_v2", cols, list(want.values()))
    done("spark_made_v2", cols, want)
    spark_made = cases[-1]
    # spark_parts_v2 and spark_hours_v2 (step 570): tables Spark made partitioned by
    # every transform, which TestIcebergSinkForSpark appends to, and whose partition
    # values iceberg_check_writes.py holds by filtered reads.
    partitioned = {}
    for table, part in (("spark_parts_v2", "bucket(4, id), truncate(2, s), years(d), days(ts)"),
                        ("spark_hours_v2", "months(d), hours(ts), n")):
        create(table, cols, "'format-version'='2', 'write.spark.fanout.enabled'='true'", part)
        append(table, cols, list(want.values()))
        done(table, cols, want)
        partitioned[table] = cases[-1]
    # replace_v2 and replace_twin_v2 (step 571): two tables alike, partitioned by kind
    # and months(d), merge-on-read, with position deletes in partitions a replacement
    # of (a, January), (a, February), (null, January) and (null, February) reaches, and
    # in ones it does not. TestIcebergSinkForSpark replaces replace_v2's partitions with
    # SinkIceberg; iceberg_check_writes.py replaces the twin's with the same rows by
    # Spark's overwritePartitions, and holds the two alike. replace_v2 is read first,
    # as every case, by TestIcebergDeletesForSpark.
    cols = [("id", "bigint"), ("kind", "string"), ("d", "date"), ("n", "int")]
    for table in ("replace_v2", "replace_twin_v2"):
        create(table, cols, MOR + ", 'write.spark.fanout.enabled'='true'", "kind, months(d)")
        want = {i: (i, ["a", "b", None][i % 3], dt.date(2026, 1, 1) + dt.timedelta(days=3 * i), i % 10)
                for i in range(60)}
        append(table, cols, list(want.values()))
        spark.sql(f"DELETE FROM local.db.{table} WHERE kind = 'a' AND id < 30")
        want = {i: r for i, r in want.items() if not (r[1] == "a" and i < 30)}
        spark.sql(f"UPDATE local.db.{table} SET n = -1 WHERE kind IS NULL AND id > 40")
        want = {i: (r[0], r[1], r[2], -1) if r[1] is None and i > 40 else r for i, r in want.items()}
        done(table, cols, want)
    cases.pop()  # the twin, read by iceberg_check_writes.py alone
    replace = dict(cases[-1], twin="replace_twin_v2")
    (out / "sink.json").write_text(json.dumps({"db": str(wh / "db"), "spark_made": spark_made,
                                                "partitioned": partitioned, "replace": replace}, indent=1))

    (out / "cases.json").write_text(json.dumps(cases, indent=1))
    print(f"{len(cases)} tables under {out}")
    spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
