"""Apache Iceberg's Avro files, as fastavro reads them (step 563, I1 of v0.9-scope.md).

Iceberg keeps a table's manifest lists and manifests in Avro object-container files.
pyiceberg writes real tables here, in a SQL catalog of its own under a temporary
warehouse: format v1 and v2, partitioned by identity and by bucket, appended to in
several commits, a column added between them, and rows deleted. Every Avro file
under their metadata is a case, beside files fastavro writes of the same records with
the deflate codec and in many small blocks, as Java's Iceberg and other writers do.

The files are made once: pyiceberg writes snapshot IDs, UUIDs, times and paths
that differ from run to run, so a recording takes the files of the committed
testdata/oracle/avroiceberg.json as they are, and only fastavro's reading of them is
asked again. URSUS_AVRO_REGENERATE=1 makes them anew. A case's param avro holds the
file; its answer is fastavro's reading of it, the
records typed by the file's own Avro schema (polars_type): int Int32, long Int64,
float Float32, double Float64, boolean, string, bytes and fixed Binary, a record a
Struct, an array a List, a map a List of Structs of key and value (ursus has no Map
type, and reads a Parquet MAP so too, step 558), a union with null its other branch,
nullable, an enum its symbol, and a date Date.
"""

from __future__ import annotations

import base64
import io
import json
import os
import pathlib
import tempfile

import fastavro
import polars as pl
import pyarrow as pa

from . import ROOT, Case

# The versions the group is recorded under.
FASTAVRO = "1.14.0"
PYICEBERG = "0.12.0"


def polars_type(s) -> pl.DataType:
    """The Polars type of Avro schema s, as the module docstring maps it."""
    if isinstance(s, list):
        rest = [b for b in s if b != "null"]
        if len(rest) != 1:
            raise SystemExit(f"a union of {s} is not one Iceberg writes")
        return polars_type(rest[0])
    if isinstance(s, str):
        return {"int": pl.Int32, "long": pl.Int64, "float": pl.Float32, "double": pl.Float64,
                "boolean": pl.Boolean, "string": pl.String, "bytes": pl.Binary}[s]
    t, lt = s["type"], s.get("logicalType")
    if lt == "date":
        return pl.Date
    if t == "record":
        return pl.Struct({f["name"]: polars_type(f["type"]) for f in s["fields"]})
    if t == "array":
        return pl.List(polars_type(s["items"]))
    if t == "map":
        return pl.List(pl.Struct({"key": pl.String, "value": polars_type(s["values"])}))
    if t == "fixed":
        return pl.Binary
    if t == "enum":
        return pl.String
    return polars_type(t)


def plain(v, s):
    """Record value v of Avro schema s as Polars takes it: a map's entries as a list."""
    if v is None:
        return None
    if isinstance(s, list):
        return plain(v, next(b for b in s if b != "null"))
    if isinstance(s, dict):
        t = s["type"]
        if t == "record":
            return {f["name"]: plain(v.get(f["name"]), f["type"]) for f in s["fields"]}
        if t == "array":
            return [plain(x, s["items"]) for x in v]
        if t == "map":
            return [{"key": k, "value": plain(x, s["values"])} for k, x in v.items()]
        if isinstance(t, (dict, list)):
            return plain(v, t)
    return v


def answer(data: bytes) -> pl.DataFrame:
    """fastavro's reading of an Avro file, typed by its schema."""
    r = fastavro.reader(io.BytesIO(data))
    schema = r.writer_schema
    fields = schema["fields"]
    rows = [plain(rec, schema) for rec in r]
    pschema = {f["name"]: polars_type(f["type"]) for f in fields}
    return pl.DataFrame(rows, schema=pschema, orient="row") if rows else pl.DataFrame(schema=pschema)


def case(name: str, data: bytes, note: str) -> Case:
    df = answer(data)
    return Case(name, {}, lambda: df, params={"avro_b64": base64.b64encode(data).decode("ascii")}, note=note)


def iceberg_files(version: int) -> list[tuple[str, bytes]]:
    """The Avro files of a table pyiceberg writes at format version: three appends to
    a table partitioned by identity and bucket, a column added after the first, and
    a delete after the last."""
    from pyiceberg.catalog.sql import SqlCatalog
    from pyiceberg.partitioning import PartitionField, PartitionSpec
    from pyiceberg.schema import Schema
    from pyiceberg.transforms import BucketTransform, IdentityTransform
    from pyiceberg.types import IntegerType, LongType, NestedField, StringType

    with tempfile.TemporaryDirectory() as wh:
        cat = SqlCatalog("oracle", uri=f"sqlite:///{wh}/catalog.db", warehouse=f"file://{wh}")
        cat.create_namespace("ns")
        schema = Schema(NestedField(1, "id", LongType(), required=False),
                        NestedField(2, "kind", StringType(), required=False),
                        NestedField(3, "n", IntegerType(), required=False))
        spec = PartitionSpec(PartitionField(2, 1000, IdentityTransform(), "kind"),
                             PartitionField(1, 1001, BucketTransform(4), "id_bucket"))
        t = cat.create_table("ns.t", schema=schema, partition_spec=spec,
                             properties={"format-version": str(version)})
        arrow = lambda ids, extra=None: pa.table(
            {"id": pa.array(ids, pa.int64()), "kind": pa.array([["a", "b", None][i % 3] for i in ids]),
             "n": pa.array([i * 7 % 50 if i % 5 else None for i in ids], pa.int32()),
             **({"note": pa.array(extra, pa.string())} if extra is not None else {})})
        t.append(arrow(list(range(0, 40))))
        with t.update_schema() as u:
            u.add_column("note", StringType())
        t = cat.load_table("ns.t")
        t.append(arrow(list(range(40, 70)), [f"x{i}" if i % 4 else None for i in range(40, 70)]))
        t.append(arrow(list(range(70, 90)), [None] * 20))
        t.delete("id < 10")
        meta = pathlib.Path(t.metadata_location.removeprefix("file://")).parent
        return [(p.name, p.read_bytes()) for p in sorted(meta.glob("*.avro"))]


def rewritten(data: bytes, codec: str, sync_interval: int) -> bytes:
    """The records of an Avro file written again by fastavro, with codec, in blocks of
    about sync_interval bytes."""
    r = fastavro.reader(io.BytesIO(data))
    out = io.BytesIO()
    fastavro.writer(out, r.writer_schema, list(r), codec=codec, sync_interval=sync_interval)
    return out.getvalue()


def frozen() -> list[Case] | None:
    """The cases of the committed recording, its files read again by fastavro; None
    where there is none, or URSUS_AVRO_REGENERATE asks for new files."""
    p = ROOT / "testdata" / "oracle" / "avroiceberg.json"
    if os.environ.get("URSUS_AVRO_REGENERATE") or not p.exists():
        return None
    return [case(c["name"], base64.b64decode(c["params"]["avro_b64"]), c["note"])
            for c in json.loads(p.read_text())["cases"]]


def cases() -> list[Case]:
    import pyiceberg
    print(f"avroiceberg: fastavro {fastavro.__version__}, pyiceberg {pyiceberg.__version__}")
    if FASTAVRO and fastavro.__version__ != FASTAVRO:
        raise SystemExit(f"fastavro {fastavro.__version__} is installed; the group is recorded under {FASTAVRO}")
    if PYICEBERG and pyiceberg.__version__ != PYICEBERG:
        raise SystemExit(f"pyiceberg {pyiceberg.__version__} is installed; the group is recorded under {PYICEBERG}")
    if (kept := frozen()) is not None:
        return kept
    out: list[Case] = []
    kinds: dict[str, bytes] = {}
    for version in (1, 2):
        for k, (name, data) in enumerate(iceberg_files(version)):
            kind = "list" if name.startswith("snap-") else "manifest"
            kinds.setdefault(f"v{version}_{kind}", data)
            out.append(case(f"v{version}_{kind}_{k}", data,
                            f"pyiceberg {pyiceberg.__version__}'s {'manifest list' if kind == 'list' else 'manifest'} "
                            f"of a format v{version} table"))
    for which, data in sorted(kinds.items()):
        out.append(case(f"{which}_deflate", rewritten(data, "deflate", 64), "rewritten by fastavro, deflate, 64-byte blocks"))
        out.append(case(f"{which}_null_blocks", rewritten(data, "null", 16), "rewritten by fastavro, no codec, 16-byte blocks"))
    return out
