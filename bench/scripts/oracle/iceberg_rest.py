"""Apache Iceberg tables of a REST catalog, as pyiceberg writes them (step 573, I6).

The oracle workflow's iceberg-rest job runs Iceberg's REST catalog fixture,
apache/iceberg-rest-fixture 1.9.1, on localhost:8181, its warehouse a local
directory; then this, which writes tables through it with pyiceberg 0.12.0; then has
ursus read each through the catalog with ScanIcebergCatalog
(TestIcebergRESTForPyiceberg, URSUS_ICEBERG_REST_DIR). Each table, and each snapshot
asked for, is held to pyiceberg's reading of it, written here as a Parquet file.

    python -m bench.scripts.oracle.iceberg_rest URI DIR

The tables:
  - db.flat: unpartitioned, appended to twice; read whole and at its first snapshot.
  - db.inner.parts: of a namespace of two levels, partitioned by identity(s) and
    day(d), appended to, then rows deleted.
"""

from __future__ import annotations

import datetime as dt
import json
import pathlib
import sys

import pyarrow as pa
import pyarrow.parquet as pq
from pyiceberg.catalog import load_catalog
from pyiceberg.expressions import LessThan
from pyiceberg.partitioning import PartitionField, PartitionSpec
from pyiceberg.schema import Schema
from pyiceberg.transforms import DayTransform, IdentityTransform
from pyiceberg.types import DateType, LongType, NestedField, StringType


def rows(lo: int, hi: int) -> pa.Table:
    return pa.table({
        "id": pa.array(range(lo, hi), pa.int64()),
        "s": pa.array([f"s{i}" if i % 5 else None for i in range(lo, hi)], pa.string()),
        "d": pa.array([dt.date(2026, 1, 1) + dt.timedelta(days=i % 7) for i in range(lo, hi)], pa.date32()),
    })


def main(argv: list[str]) -> int:
    uri, out = argv[0], pathlib.Path(argv[1]).resolve()
    out.mkdir(parents=True, exist_ok=True)
    cat = load_catalog("rest", type="rest", uri=uri)
    cases: list[dict] = []

    def record(name: str, ident: str, table, snapshot_id: int | None = None) -> None:
        scan = table.scan(snapshot_id=snapshot_id) if snapshot_id is not None else table.scan()
        got = scan.to_arrow()
        f = out / f"{name}.want.parquet"
        pq.write_table(got, f)
        cases.append({"name": name, "table": ident, "snapshot_id": snapshot_id, "want": str(f)})
        print(f"{name}: {got.num_rows} rows")

    schema = Schema(NestedField(1, "id", LongType(), required=False),
                    NestedField(2, "s", StringType(), required=False),
                    NestedField(3, "d", DateType(), required=False))
    cat.create_namespace("db")
    flat = cat.create_table("db.flat", schema=schema)
    flat.append(rows(0, 40))
    first = flat.current_snapshot().snapshot_id
    flat.append(rows(40, 70))
    record("flat", "db.flat", cat.load_table("db.flat"))
    record("flat_first", "db.flat", cat.load_table("db.flat"), first)

    cat.create_namespace(("db", "inner"))
    spec = PartitionSpec(PartitionField(source_id=2, field_id=1000, transform=IdentityTransform(), name="s"),
                         PartitionField(source_id=3, field_id=1001, transform=DayTransform(), name="d_day"))
    parts = cat.create_table(("db", "inner", "parts"), schema=schema, partition_spec=spec)
    parts.append(rows(0, 30))
    parts.delete(LessThan("id", 10))
    record("parts", "db.inner.parts", cat.load_table(("db", "inner", "parts")))

    (out / "cases.json").write_text(json.dumps({"uri": uri, "cases": cases}, indent=1))
    print(f"{len(cases)} cases under {out}")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
