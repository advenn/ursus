"""Apache Iceberg tables pyiceberg writes, and its reading of each (step 564, I2).

The oracle workflow's nested job runs this, then has ursus read every table with
ScanIceberg (TestIcebergTablesForPyiceberg, URSUS_ICEBERG_DIR) and hold each scan to
pyiceberg's. Under DIR it writes a SQL catalog's tables, a Parquet file of each scan's
rows as pyiceberg 0.12.0 reads them, and DIR/cases.json: for each scan its name, the
table's location, the snapshot asked for by ID or time where one is, and its file.

    python -m bench.scripts.oracle.iceberg_tables DIR

The tables:
  - evolve_v1 and evolve_v2: appended to, then a column renamed, one added, an int
    promoted to a long and a float to a double, a column moved first, appended to,
    then a column dropped and another of its old name added, appended to: read
    current, at each earlier snapshot by ID, and as of the first's time;
  - types_v2: a column of each type Iceberg has but uuid and the v3 types;
  - parts_v2: partitioned by identity and bucket, appended to, rows deleted;
  - empty_v2: created, never written;
  - prune_v2 and prunetime_v2 (step 565): partitioned by truncate, month and day, and
    by year and hour, appended to in parts whose bounds and nulls differ, for
    TestIcebergPruningForPyiceberg's filters.
"""

from __future__ import annotations

import datetime as dt
import decimal
import json
import pathlib
import sys

import pyarrow as pa
import pyarrow.parquet as pq
from pyiceberg.catalog.sql import SqlCatalog
from pyiceberg.partitioning import PartitionField, PartitionSpec
from pyiceberg.schema import Schema
from pyiceberg.transforms import (BucketTransform, DayTransform, HourTransform, IdentityTransform, MonthTransform,
                                  TruncateTransform, YearTransform)
from pyiceberg.types import (BinaryType, BooleanType, DateType, DecimalType, DoubleType, FixedType, FloatType,
                             IntegerType, ListType, LongType, MapType, NestedField, StringType, StructType,
                             TimestampType, TimestamptzType, TimeType)


def main(argv: list[str]) -> int:
    out = pathlib.Path(argv[0])
    out.mkdir(parents=True, exist_ok=True)
    cat = SqlCatalog("oracle", uri=f"sqlite:///{out}/catalog.db", warehouse=f"file://{out}/warehouse")
    cat.create_namespace("ns")
    cases: list[dict] = []

    def want(name: str, table, **scan) -> None:
        f = out / f"{name}.want.parquet"
        pq.write_table(table.scan(**scan).to_arrow(), f)
        c = {"name": name, "table": table.location(), "want": str(f)}
        if "snapshot_id" in scan:
            c["snapshot_id"] = scan["snapshot_id"]
        cases.append(c)

    for v in (1, 2):
        t = cat.create_table(f"ns.evolve_v{v}", properties={"format-version": str(v)}, schema=Schema(
            NestedField(1, "id", LongType(), required=False), NestedField(2, "a", IntegerType(), required=False),
            NestedField(3, "s", StringType(), required=False), NestedField(4, "f", FloatType(), required=False)))
        t.append(pa.table({"id": pa.array(range(0, 30), pa.int64()), "a": pa.array(range(100, 130), pa.int32()),
                           "s": [f"s{i}" if i % 4 else None for i in range(30)],
                           "f": pa.array([i / 4 for i in range(30)], pa.float32())}))
        first = t.current_snapshot()
        with t.update_schema() as u:
            u.rename_column("s", "label")
            u.add_column("x", StringType())
            u.update_column("a", LongType())
            u.update_column("f", DoubleType())
            u.move_first("x")
        t = cat.load_table(f"ns.evolve_v{v}")
        t.append(pa.table({"x": [f"x{i}" for i in range(30, 50)], "id": pa.array(range(30, 50), pa.int64()),
                           "a": pa.array([i * 1000 for i in range(30, 50)], pa.int64()),
                           "label": [f"l{i}" for i in range(30, 50)], "f": [i / 8 for i in range(30, 50)]}))
        second = t.current_snapshot()
        with t.update_schema() as u:
            u.delete_column("label")
        with t.update_schema() as u:
            u.add_column("label", IntegerType())
        t = cat.load_table(f"ns.evolve_v{v}")
        t.append(pa.table({"x": ["y"] * 10, "id": pa.array(range(50, 60), pa.int64()),
                           "a": pa.array(range(10), pa.int64()), "f": [0.5] * 10,
                           "label": pa.array(range(10), pa.int32())}))
        want(f"evolve_v{v}_current", t)
        want(f"evolve_v{v}_first", t, snapshot_id=first.snapshot_id)
        want(f"evolve_v{v}_second", t, snapshot_id=second.snapshot_id)
        cases.append({**cases[-2], "name": f"evolve_v{v}_as_of_first", "as_of_ms": first.timestamp_ms})
        del cases[-1]["snapshot_id"]

    types = cat.create_table("ns.types_v2", properties={"format-version": "2"}, schema=Schema(
        NestedField(1, "id", LongType(), required=True), NestedField(2, "b", BooleanType(), required=False),
        NestedField(3, "d9", DecimalType(9, 2), required=False), NestedField(4, "d20", DecimalType(20, 4), required=False),
        NestedField(5, "day", DateType(), required=False), NestedField(6, "t", TimeType(), required=False),
        NestedField(7, "ts", TimestampType(), required=False), NestedField(8, "tz", TimestamptzType(), required=False),
        NestedField(9, "bin", BinaryType(), required=False), NestedField(10, "fx", FixedType(4), required=False),
        NestedField(11, "st", StructType(NestedField(20, "p", IntegerType(), required=False),
                                         NestedField(21, "q", StringType(), required=False)), required=False),
        NestedField(12, "l", ListType(22, IntegerType(), element_required=False), required=False),
        NestedField(13, "m", MapType(23, StringType(), 24, LongType(), value_required=False), required=False)))
    n = 25
    base = dt.datetime(2026, 12, 4, 9, 30)
    types.append(pa.Table.from_pylist([{
        "id": i, "b": i % 2 == 0 if i % 5 else None,
        "d9": decimal.Decimal(i * 37 - 400) / 100 if i % 6 else None,
        "d20": decimal.Decimal(i * 123456789 - 10**9) / 10000,
        "day": dt.date(2026, 1, 1) + dt.timedelta(days=i * 11), "t": dt.time(i % 24, i, i),
        "ts": base + dt.timedelta(minutes=i * 97), "tz": (base + dt.timedelta(hours=i)).replace(tzinfo=dt.timezone.utc),
        "bin": bytes([i, i + 1]) if i % 3 else None, "fx": bytes([i, 0, 255, i]),
        "st": {"p": i, "q": f"q{i}"} if i % 4 else None, "l": [i, None, i * 2] if i % 3 else [],
        "m": [(f"k{i}", i), (f"j{i}", None)] if i % 2 else None,
    } for i in range(n)], schema=types.schema().as_arrow()))
    want("types_v2_current", types)

    parts = cat.create_table("ns.parts_v2", properties={"format-version": "2"}, schema=Schema(
        NestedField(1, "id", LongType(), required=False), NestedField(2, "kind", StringType(), required=False),
        NestedField(3, "n", IntegerType(), required=False)),
        partition_spec=PartitionSpec(PartitionField(2, 1000, IdentityTransform(), "kind"),
                                     PartitionField(1, 1001, BucketTransform(4), "id_bucket")))
    for lo, hi in ((0, 40), (40, 70), (70, 90)):
        parts.append(pa.table({"id": pa.array(range(lo, hi), pa.int64()),
                               "kind": [["a", "b", None][i % 3] for i in range(lo, hi)],
                               "n": pa.array([i * 7 % 50 for i in range(lo, hi)], pa.int32())}))
    parts.delete("id < 10")
    want("parts_v2_current", parts)

    empty = cat.create_table("ns.empty_v2", properties={"format-version": "2"}, schema=Schema(
        NestedField(1, "id", LongType(), required=False), NestedField(2, "s", StringType(), required=False)))
    want("empty_v2_current", empty)

    prune = cat.create_table("ns.prune_v2", properties={"format-version": "2"}, schema=Schema(
        NestedField(1, "id", LongType(), required=False), NestedField(2, "s", StringType(), required=False),
        NestedField(3, "d", DateType(), required=False), NestedField(4, "ts", TimestampType(), required=False),
        NestedField(5, "v", DoubleType(), required=False), NestedField(6, "n", IntegerType(), required=False)),
        partition_spec=PartitionSpec(PartitionField(1, 1000, TruncateTransform(10), "id_trunc"),
                                     PartitionField(2, 1001, TruncateTransform(2), "s_trunc"),
                                     PartitionField(3, 1002, MonthTransform(), "d_month"),
                                     PartitionField(4, 1003, DayTransform(), "ts_day")))
    for j in range(4):
        prune.append(pa.Table.from_pylist([{
            "id": i, "s": chr(97 + (i // 10) % 26) + chr(97 + (i // 5) % 2) + f"{i:03d}",
            "d": dt.date(2026, 1, 1) + dt.timedelta(days=i * 5),
            "ts": dt.datetime(2026, 3, 1) + dt.timedelta(hours=i * 7),
            "v": float(j * 100 + i % 30), "n": None if j == 1 else i,
        } for i in range(30 * j, 30 * j + 30)], schema=prune.schema().as_arrow()))
    want("prune_v2_current", prune)

    ptime = cat.create_table("ns.prunetime_v2", properties={"format-version": "2"}, schema=Schema(
        NestedField(1, "id", LongType(), required=False), NestedField(2, "d", DateType(), required=False),
        NestedField(3, "ts", TimestamptzType(), required=False)),
        partition_spec=PartitionSpec(PartitionField(2, 1000, YearTransform(), "d_year"),
                                     PartitionField(3, 1001, HourTransform(), "ts_hour")))
    for j in range(3):
        ptime.append(pa.Table.from_pylist([{
            "id": i, "d": dt.date(2020, 1, 1) + dt.timedelta(days=i * 45),
            "ts": dt.datetime(2026, 6, 1, tzinfo=dt.timezone.utc) + dt.timedelta(minutes=i * 50),
        } for i in range(20 * j, 20 * j + 20)], schema=ptime.schema().as_arrow()))
    want("prunetime_v2_current", ptime)

    (out / "cases.json").write_text(json.dumps(cases, indent=1))
    print(f"{len(cases)} scans of {len({c['table'] for c in cases})} tables under {out}")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
