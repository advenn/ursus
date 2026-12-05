"""Spark and pyiceberg read the Iceberg tables ursus wrote (step 568, I5).

The oracle workflow's iceberg-deletes job runs this after TestIcebergSinkForSpark,
which appends with SinkIceberg to a table Spark made and makes a table of its own,
and lists each in DIR/sink_cases.json with a Parquet file of the rows it should
hold. Each table is read by Spark 3.5.5 with Iceberg 1.9.1's runtime, through its
Hadoop catalog, and by pyiceberg 0.12.0 from its newest metadata file, and held to
those rows.

    python -m bench.scripts.oracle.iceberg_check_writes DIR
"""

from __future__ import annotations

import json
import pathlib
import sys

import pyarrow.parquet as pq
from pyiceberg.table import StaticTable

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
        got = sorted(tuple(r) for r in spark.table(f"local.db.{c['name']}").select(*cols).collect())
        assert got == want, f"{c['name']}: Spark reads {len(got)} rows, ursus wrote {len(want)}"
        meta = pathlib.Path(c["table"]) / "metadata"
        version = int((meta / "version-hint.text").read_text().strip())
        table = StaticTable.from_metadata(str(meta / f"v{version}.metadata.json"))
        rows = table.scan().to_arrow().select(cols).to_pylist()
        got = sorted(tuple(r[k] for k in cols) for r in rows)
        assert got == want, f"{c['name']}: pyiceberg reads {len(got)} rows, ursus wrote {len(want)}"
        print(f"{c['name']}: {len(want)} rows, as Spark and pyiceberg read them")
    spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
