"""The parquetnested group: nested Parquet columns at any depth (step 556, P1 of
context_files/v0.9-scope.md), each pyarrow 25.0.1's or Polars 2.1.0's reading of a
file one of them wrote.

ursus read a List of a primitive and a Struct of primitive fields, and refused every
other nesting by name; step 556 reads and writes them at any depth. A case's param
parquet_b64 is a file's bytes, written here from a generated frame:

  - polars_*: by Polars' write_parquet, its answer Polars' read_parquet of the bytes;
    polars_*_groups in row groups of 7 rows;
  - pyarrow_*: by pyarrow's write_table, in pages of 256 bytes and row groups of 23
    rows, so that rows straddle both; pyarrow_item_* with use_compliant_nested_type
    off, the element named "item" as older writers name it; pyarrow_v2_* in V2 data
    pages; pyarrow_required, every list, element and field declared non-nullable,
    which the levels then do not count. Each answer is Polars' read_parquet of the
    bytes: pyarrow's own read_table refuses its files of a and b, "Expected all lists
    to be of size=2", where an Array holding a null is written as the empty list it
    is, which Polars and ursus read.

The frames: a and b hold every shape the step reads (a list of lists, of structs, of
Arrays, an Array of lists, a struct of lists and of structs, lists three and eight
deep), over the types a nested leaf holds; empty is a with no rows, nulls a with every
value null. The Go side reads each file with ScanParquetBytes, whole and at batches of
1 and 7 rows, each the same frame (oracle_parquetnested_test.go), and
TestParquetLegacyListLayouts rewrites pyarrow_required's levels under the two-level
layouts Parquet's LogicalTypes.md keeps for old files, each read as the file is.
roundtrip_* asks ursus to write the frame and read it back, its answer Polars' own
round trip; the oracle workflow's nested job has pyarrow and Polars read ursus's file
of each (read_ursus_nested.py).
"""

from __future__ import annotations

import base64
import io

import polars as pl
import pyarrow as pa
import pyarrow.parquet as pq

from . import Case
from .gen import Gen

PYARROW = "25.0.1"
ROWS = 40


def structs(g: Gen, name: str, fields: list[pl.Series], null_rate: float = 0.15) -> pl.Series:
    """A Struct of the fields, row for row, null at the rate."""
    rows = pl.DataFrame(fields).rows(named=True)
    nulls = g.rng.random(len(rows)) < null_rate
    return pl.Series(name, [None if nulls[i] else r for i, r in enumerate(rows)],
                     dtype=pl.Struct({f.name: f.dtype for f in fields}))


def arrays(g: Gen, name: str, elements: pl.Series, width: int, n: int, null_rate: float = 0.15) -> pl.Series:
    """n Arrays of width over the elements given, drawn at random, null at the rate."""
    elems = elements.to_list()
    picks = g.rng.integers(0, len(elems), n * width)
    nulls = g.rng.random(n) < null_rate
    rows = [None if nulls[i] else [elems[int(k)] for k in picks[i * width:(i + 1) * width]] for i in range(n)]
    return pl.Series(name, rows, dtype=pl.Array(elements.dtype, width))


def deep(g: Gen, n: int, depth: int) -> pl.Series:
    """Lists depth deep over small integers, each level some empty and some null."""
    e = g.ints(40, lo=0, hi=9, name="e")
    for k in range(depth):
        e = g.lists(n if k == depth - 1 else 40, e, maxlen=2, name="deep8")
    return e


def frame_a(g: Gen, n: int) -> pl.DataFrame:
    return g.frame(
        pl.Series("i", range(n), dtype=pl.Int64),
        g.lists(n, g.lists(40, g.ints(60, lo=-99, hi=99)), maxlen=3, name="ll"),
        g.lists(n, structs(g, "e", [g.ints(50, pl.Int32, lo=-9, hi=9, name="a"), g.strings(50, name="b")]), name="ls"),
        structs(g, "sl", [g.lists(n, g.floats(40), name="a"),
                          structs(g, "b", [g.bools(n, name="c"), g.lists(n, g.strings(40), name="d")])]),
        g.lists(n, g.lists(30, g.lists(30, g.dates(40), maxlen=2), maxlen=2), maxlen=2, name="lll"),
        structs(g, "sls", [g.lists(n, structs(g, "e", [g.lists(30, g.ints(40), name="y"), g.datetimes(30, name="z")]),
                                   maxlen=3, name="x")]),
        g.lists(n, arrays(g, "e", g.ints(30, lo=-5, hi=5), 2, 40), name="la"),
    )


def frame_b(g: Gen, n: int) -> pl.DataFrame:
    return g.frame(
        pl.Series("i", range(n), dtype=pl.Int64),
        arrays(g, "al", g.lists(30, g.ints(40, pl.Int16)), 2, n),
        deep(g, n, 8),
        g.lists(n, structs(g, "e", [g.decimals(40, name="dec"), g.binary(40, name="bin"), g.times(40, name="t")]),
                name="ld"),
        structs(g, "sss", [structs(g, "a", [structs(g, "b", [g.ints(n, name="c"), g.strings(n, name="s")])])]),
        g.lists(n, g.lists(30, g.bools(40)), name="lb"),
        g.lists(n, g.lists(20, pl.Series("x", [None] * 10, dtype=pl.Null)), name="ln"),
        g.lists(n, structs(g, "e", [g.ints(40, pl.UInt8, name="u8"), g.ints(40, pl.UInt64, name="u64"),
                                    g.floats(40, dtype=pl.Float32, name="f32")]), name="lu"),
    )


def frame_required(g: Gen, n: int) -> pl.DataFrame:
    """No null anywhere, so every list, element and field can be declared non-nullable:
    lists of an Int64, of lists, of structs of two fields and of one, and a struct of
    a list."""
    return g.frame(
        pl.Series("i", range(n), dtype=pl.Int64),
        g.lists(n, g.ints(40, null_rate=0), null_rate=0, name="rl"),
        g.lists(n, g.lists(30, g.ints(40, pl.Int32, null_rate=0), null_rate=0), null_rate=0, name="rll"),
        g.lists(n, structs(g, "e", [g.ints(40, null_rate=0, name="a"), g.strings(40, null_rate=0, name="b")], null_rate=0),
                null_rate=0, name="rls"),
        g.lists(n, structs(g, "e", [g.ints(40, null_rate=0, name="a")], null_rate=0), null_rate=0, name="rl1"),
        structs(g, "rs", [g.lists(n, g.ints(40, null_rate=0), null_rate=0, name="a"), g.ints(n, null_rate=0, name="b")],
                null_rate=0),
    )


def nulls(df: pl.DataFrame) -> pl.DataFrame:
    """df with every value null but i's."""
    return df.select(pl.col("i"), *[pl.lit(None, dtype=df[c].dtype).alias(c) for c in df.columns if c != "i"])


def required(t: pa.DataType) -> pa.DataType:
    """t with every list's element and struct's field non-nullable."""
    if pa.types.is_list(t) or pa.types.is_large_list(t):
        return pa.list_(pa.field("element", required(t.value_type), nullable=False))
    if pa.types.is_struct(t):
        return pa.struct([pa.field(t.field(k).name, required(t.field(k).type), nullable=False)
                          for k in range(t.num_fields)])
    return t


def arrow(df: pl.DataFrame) -> pa.Table:
    return df.to_arrow(compat_level=pl.CompatLevel.oldest())


def polars_bytes(df: pl.DataFrame, **kw) -> bytes:
    b = io.BytesIO()
    df.write_parquet(b, compression="uncompressed", **kw)
    return b.getvalue()


def pyarrow_bytes(t: pa.Table, **kw) -> bytes:
    b = io.BytesIO()
    pq.write_table(t, b, compression="none", data_page_size=256, row_group_size=23, write_batch_size=16, **kw)
    return b.getvalue()


def read_polars(data: bytes):
    return lambda: pl.read_parquet(io.BytesIO(data))


def file_case(name: str, data: bytes, query, note: str) -> Case:
    return Case(name, {}, query, params={"parquet_b64": base64.b64encode(data).decode("ascii")}, note=note)


def parquet_back(df: pl.DataFrame) -> pl.DataFrame:
    b = io.BytesIO()
    df.write_parquet(b)
    return pl.read_parquet(b.getvalue())


def cases() -> list[Case]:
    if pa.__version__ != PYARROW:
        raise SystemExit(f"pyarrow {pa.__version__} is installed; the group is recorded under {PYARROW}")
    g = Gen(5560)
    a, b = frame_a(g, ROWS), frame_b(g, ROWS)
    frames = {"a": a, "b": b, "empty": a.head(0), "nulls": nulls(a)}
    req = frame_required(g, 30)

    out: list[Case] = []
    for k, df in frames.items():
        data = polars_bytes(df)
        out.append(file_case(f"polars_{k}", data, read_polars(data), "written by Polars 2.1.0"))
    for k in ("a", "b"):
        data = polars_bytes(frames[k], row_group_size=7)
        out.append(file_case(f"polars_{k}_groups", data, read_polars(data), "written by Polars 2.1.0, row groups of 7 rows"))
    for k, df in frames.items():
        data = pyarrow_bytes(arrow(df))
        out.append(file_case(f"pyarrow_{k}", data, read_polars(data),
                             "written by pyarrow 25.0.1 in pages of 256 bytes and row groups of 23 rows"))
    for k in ("a", "b"):
        data = pyarrow_bytes(arrow(frames[k]), use_compliant_nested_type=False)
        out.append(file_case(f"pyarrow_item_{k}", data, read_polars(data),
                             "written by pyarrow 25.0.1, each list's element named item"))
        data = pyarrow_bytes(arrow(frames[k]), data_page_version="2.0")
        out.append(file_case(f"pyarrow_v2_{k}", data, read_polars(data), "written by pyarrow 25.0.1 in V2 data pages"))
    t = arrow(req)
    t = t.cast(pa.schema([pa.field(f.name, required(f.type), nullable=False) for f in t.schema]))
    data = pyarrow_bytes(t)
    out.append(file_case("pyarrow_required", data, read_polars(data),
                         "written by pyarrow 25.0.1, every list, element and field non-nullable"))
    for k, df in frames.items():
        out.append(Case(f"roundtrip_{k}", {"df": df}, parquet_back, note="written and read back; Polars' own round trip"))
    return out
