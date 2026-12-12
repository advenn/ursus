"""Spark and pyiceberg read the Iceberg tables ursus wrote (step 568, I5).

The oracle workflow's iceberg-deletes job runs this after TestIcebergSinkForSpark,
which appends with SinkIceberg to a table Spark made and makes a table of its own,
and lists each in DIR/sink_cases.json with a Parquet file of the rows it should
hold. A table whose partitions ursus replaced has a twin, whose partitions Spark
replaces with the same rows, and the rows the twin holds then are held to them too. Each table is read by Spark 3.5.5 with Iceberg 1.9.1's runtime, through its
Hadoop catalog, and by pyiceberg 0.12.0 from its newest metadata file, and held to
those rows.

    python -m bench.scripts.oracle.iceberg_check_writes DIR
"""

from __future__ import annotations

import json
import pathlib
import sys

import pyarrow.parquet as pq
from pyiceberg.expressions import EqualTo
from pyiceberg.table import StaticTable
from pyspark.sql import functions as F

from .iceberg_deletes import session


def main(argv: list[str]) -> int:
    out = pathlib.Path(argv[0]).resolve()
    spark = session(out / "warehouse")
    cases = json.loads((out / "sink_cases.json").read_text())
    assert cases, "no table to read"
    for c in cases:
        want_table = pq.read_table(c["want"])
        cols = want_table.column_names
        want = sorted(tuple(r[k] for k in cols) for r in want_table.to_pylist())
        if c.get("twin"):
            # Step 571: Spark replaces the twin's partitions with the rows ursus replaced
            # the table's with, by overwritePartitions, and reads it as ursus's rows.
            spark.read.parquet(c["rows"]).writeTo(f"local.db.{c['twin']}").overwritePartitions()
            got = sorted(tuple(r) for r in spark.table(f"local.db.{c['twin']}").select(*cols).collect())
            assert got == want, f"{c['name']}: Spark's overwritePartitions leaves {len(got)} rows, ursus's {len(want)}"
        got = sorted(tuple(r) for r in spark.table(f"local.db.{c['name']}").select(*cols).collect())
        assert got == want, f"{c['name']}: Spark reads {len(got)} rows, ursus wrote {len(want)}"
        meta = pathlib.Path(c["table"]) / "metadata"
        version = int((meta / "version-hint.text").read_text().strip())
        table = StaticTable.from_metadata(str(meta / f"v{version}.metadata.json"))
        rows = table.scan().to_arrow().select(cols).to_pylist()
        got = sorted(tuple(r[k] for k in cols) for r in rows)
        assert got == want, f"{c['name']}: pyiceberg reads {len(got)} rows, ursus wrote {len(want)}"
        filters = 0
        if c.get("filtered"):
            # Step 570: a filter on a column of the partition spec reads the files its
            # partition values allow, in Spark and pyiceberg; a value written wrong
            # loses the row. Every third row, each of its partitioned columns.
            for row in want[::3]:
                for k in ("id", "s", "d", "ts"):
                    v = row[cols.index(k)]
                    n = sum(1 for r in want if r[cols.index(k)] == v)
                    got_spark = spark.table(f"local.db.{c['name']}").where(F.col(k) == F.lit(v)).count()
                    got_py = table.scan(row_filter=EqualTo(k, v)).to_arrow().num_rows
                    assert got_spark == n and got_py == n, f"{c['name']}: {k} == {v!r}: Spark {got_spark}, pyiceberg {got_py}, wrote {n}"
                    filters += 1
        print(f"{c['name']}: {len(want)} rows, as Spark and pyiceberg read them; {filters} filtered reads")
    spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
