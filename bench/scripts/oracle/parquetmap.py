"""The parquetmap group: Parquet MAP columns (step 558, P2 of
context_files/v0.9-scope.md), each Polars 2.1.0's reading of a file pyarrow 25.0.1
wrote: a List of Structs of the key and the value, which is how ursus reads a MAP,
having no Map type.

ursus refused a MAP by name; step 558 reads one at any depth, and writes a List of
Structs of the fields key and value as a MAP where WithParquetMap names it. A case's
param parquet_b64 is a file's bytes, written here from a generated table:

  - pyarrow_*: by pyarrow's write_table in pages of 256 bytes and row groups of 23
    rows, so rows straddle both; pyarrow_v2_a in V2 data pages; pyarrow_item_a with
    use_compliant_nested_type off, a list's element named "item"; pyarrow_required,
    every map, value, list and element non-nullable, which the levels then do not
    count. Each answer is Polars' read_parquet of the bytes, each map in it the List
    of Structs of its key and value: Polars 2.1.0 reads a map as its Map type,
    Map(String, Int64), where ursus reads it as the List of Structs it holds
    (context_files/feature-gaps.md, "Where ursus answers as 1.44.1 and 2.0 does
    not"). pyarrow_a's note records the type Polars reads a map as.

The table a holds maps of each kind of key a map holds (a string, an integer, a
date) and of value (numbers, text, bytes, a timestamp, a list, a struct, an Array, a
map), a list of maps and a struct holding one; empty is a with no rows, nulls a with
every value null. The Go side reads each file with ScanParquetBytes, whole and at
batches of 1 and 7 rows, each the same frame (oracle_parquetmap_test.go), and
TestParquetLegacyMapLayouts rewrites pyarrow_a's map groups as older writers name
them, each read as the file is.

roundtrip_* asks ursus to write the frame, Polars' reading of a table, with
WithParquetMap for each path its param maps names, every List of Structs that was a
map, and to read it back; the answer is Polars' own round trip of the frame. The Go
side checks each path is a MAP in ursus's file, and the oracle workflow's nested job
has pyarrow and Polars read the file, each named path a map to pyarrow
(read_ursus_maps.py).
"""

from __future__ import annotations

from typing import Any

import io

import numpy as np
import polars as pl
import pyarrow as pa

from . import Case
from .gen import Gen
from .parquetnested import PYARROW, file_case, parquet_back, pyarrow_bytes

ROWS = 40


def has_map(t: pa.DataType) -> bool:
    """Whether t is a map or holds one."""
    if pa.types.is_map(t):
        return True
    if pa.types.is_list(t) or pa.types.is_large_list(t) or pa.types.is_fixed_size_list(t):
        return has_map(t.value_type)
    if pa.types.is_struct(t):
        return any(has_map(t.field(k).type) for k in range(t.num_fields))
    return False


def unmap_type(t: pa.DataType) -> pa.DataType:
    """t with each map, at any depth, the list of structs of its key and value it is."""
    if not has_map(t):
        return t
    if pa.types.is_map(t):
        return pa.list_(pa.struct([pa.field("key", unmap_type(t.key_type)),
                                   pa.field("value", unmap_type(t.item_type))]))
    if pa.types.is_list(t) or pa.types.is_large_list(t):
        f = t.value_field
        make = pa.list_ if pa.types.is_list(t) else pa.large_list
        return make(pa.field(f.name, unmap_type(f.type), f.nullable))
    if pa.types.is_struct(t):
        return pa.struct([pa.field(f.name, unmap_type(f.type), f.nullable) for f in t])
    raise NotImplementedError(f"a map inside {t}")


def unmap(arr: pa.Array) -> pa.Array:
    """arr with each map, at any depth, the list of structs of its key and value it
    holds: the same offsets, entries and nulls."""
    t = arr.type
    if not has_map(t):
        return arr
    mask = arr.is_null() if arr.null_count else None
    if pa.types.is_map(t):
        entries = arr.values  # every entry, the offsets index into it
        to = unmap_type(t)
        kv = pa.StructArray.from_arrays([unmap(entries.field(0)), unmap(entries.field(1))],
                                        fields=list(to.value_type))
        return pa.ListArray.from_arrays(arr.offsets, kv, type=to, mask=mask)
    if pa.types.is_list(t) or pa.types.is_large_list(t):
        make = pa.ListArray if pa.types.is_list(t) else pa.LargeListArray
        return make.from_arrays(arr.offsets, unmap(arr.values), type=unmap_type(t), mask=mask)
    if pa.types.is_struct(t):
        return pa.StructArray.from_arrays([unmap(arr.field(k)) for k in range(t.num_fields)],
                                          fields=list(unmap_type(t)), mask=mask)
    raise NotImplementedError(f"a map inside {t}")


def unmap_table(t: pa.Table) -> pa.Table:
    """t with each map, at any depth, the list of structs of its key and value."""
    return pa.table({name: pa.chunked_array([unmap(c) for c in t[name].chunks], type=unmap_type(t[name].type))
                     for name in t.column_names})


def as_lists(df: pl.DataFrame) -> pl.DataFrame:
    """df with each Map, at any depth, the List of Structs of its key and value it
    holds, as ursus reads a map; df itself where it holds none."""
    t = df.to_arrow(compat_level=pl.CompatLevel.oldest())
    if not any(has_map(f.type) for f in t.schema):
        return df
    return pl.from_arrow(unmap_table(t))


def read_polars(data: bytes):
    """Polars' reading of the file, each map the List of Structs it holds."""
    return lambda: as_lists(pl.read_parquet(io.BytesIO(data)))


def distinct(s: pl.Series) -> list[Any]:
    """s's values but its nulls, each once, in their order: a map's keys."""
    return s.drop_nulls().unique(maintain_order=True).to_list()


def entries(g: Gen, n: int, keys: list[Any], values: list[Any], maxlen: int = 3, null_rate: float = 0.15,
            empty_rate: float = 0.1) -> list[Any]:
    """n maps as pyarrow takes them, a list of (key, value) pairs or None: up to maxlen
    distinct keys of keys each, each value one of values (its Nones null values), some
    maps empty, some null."""
    lens = g.rng.integers(1, maxlen + 1, n)
    rows: list[Any] = []
    for k in lens:
        ks = g.rng.choice(len(keys), size=min(int(k), len(keys)), replace=False)
        vs = g.rng.integers(0, len(values), len(ks))
        rows.append([(keys[int(a)], values[int(b)]) for a, b in zip(ks, vs)])
    for i in np.flatnonzero(g.rng.random(n) < empty_rate):
        rows[i] = []
    for i in np.flatnonzero(g.rng.random(n) < null_rate):
        rows[i] = None
    return rows


def lists_of(g: Gen, n: int, elems: list[Any], maxlen: int = 3, null_rate: float = 0.1,
             empty_rate: float = 0.1) -> list[Any]:
    """n lists over elems, of up to maxlen each, some empty, some null."""
    lens = g.rng.integers(1, maxlen + 1, n)
    rows: list[Any] = [[elems[int(i)] for i in g.rng.integers(0, len(elems), int(k))] for k in lens]
    for i in np.flatnonzero(g.rng.random(n) < empty_rate):
        rows[i] = []
    for i in np.flatnonzero(g.rng.random(n) < null_rate):
        rows[i] = None
    return rows


def struct_rows(g: Gen, n: int, fields: dict[str, list[Any]], null_rate: float = 0.15) -> list[Any]:
    """n structs of the fields' values, row for row, null at the rate."""
    nulls = g.rng.random(n) < null_rate
    return [None if nulls[i] else {k: v[i] for k, v in fields.items()} for i in range(n)]


def table_a(g: Gen, n: int) -> pa.Table:
    skeys = distinct(g.strings(40, null_rate=0, name="k"))
    ikeys = distinct(g.ints(40, pl.Int32, lo=-60, hi=60, null_rate=0))
    lkeys = distinct(g.ints(40, null_rate=0))
    dkeys = distinct(g.dates(40, null_rate=0))
    ints, floats = g.ints(40).to_list(), g.floats(40).to_list()
    pairs = g.ints(80, pl.Int16).to_list()
    arrays = [pairs[2 * i:2 * i + 2] for i in range(40)]  # never null, each element may be
    cols = {
        "i": pa.array(range(n), pa.int64()),
        "ms": pa.array(entries(g, n, skeys, ints), pa.map_(pa.string(), pa.int64())),
        "mi": pa.array(entries(g, n, ikeys, g.strings(40).to_list()), pa.map_(pa.int32(), pa.string())),
        "mf": pa.array(entries(g, n, lkeys, floats), pa.map_(pa.int64(), pa.float64())),
        "mb": pa.array(entries(g, n, skeys, g.bools(40).to_list()), pa.map_(pa.string(), pa.bool_())),
        "md": pa.array(entries(g, n, dkeys, g.datetimes(40).to_list()), pa.map_(pa.date32(), pa.timestamp("us"))),
        "mbin": pa.array(entries(g, n, skeys, g.binary(40).to_list()), pa.map_(pa.string(), pa.binary())),
        "ml": pa.array(entries(g, n, skeys, g.lists(40, g.ints(60, lo=-9, hi=9)).to_list()),
                       pa.map_(pa.string(), pa.list_(pa.int64()))),
        "mst": pa.array(entries(g, n, lkeys, struct_rows(g, 40, {"a": g.ints(40, pl.Int32, lo=-9, hi=9).to_list(),
                                                                 "b": g.strings(40).to_list()})),
                        pa.map_(pa.int64(), pa.struct([("a", pa.int32()), ("b", pa.string())]))),
        "mm": pa.array(entries(g, n, skeys, entries(g, 40, ikeys, floats, maxlen=2)),
                       pa.map_(pa.string(), pa.map_(pa.int32(), pa.float64()))),
        "lm": pa.array(lists_of(g, n, entries(g, 40, skeys, ints)), pa.list_(pa.map_(pa.string(), pa.int64()))),
        "sm": pa.array(struct_rows(g, n, {"x": entries(g, n, skeys, g.bools(40).to_list()),
                                          "y": g.ints(n).to_list()}),
                       pa.struct([("x", pa.map_(pa.string(), pa.bool_())), ("y", pa.int64())])),
        "ma": pa.array(entries(g, n, skeys, arrays), pa.map_(pa.string(), pa.list_(pa.int16(), 2))),
    }
    return pa.table(cols)


def required(t: pa.DataType) -> pa.DataType:
    """t with every map's value, list's element and struct's field non-nullable."""
    if pa.types.is_map(t):
        return pa.map_(t.key_type, pa.field("value", required(t.item_type), nullable=False))
    if pa.types.is_list(t):
        return pa.list_(pa.field("element", required(t.value_type), nullable=False))
    if pa.types.is_struct(t):
        return pa.struct([pa.field(t.field(k).name, required(t.field(k).type), nullable=False)
                          for k in range(t.num_fields)])
    return t


def table_required(g: Gen, n: int) -> pa.Table:
    """No null anywhere, so every map, value, list and element is declared
    non-nullable: a map, a map of maps and a list of maps."""
    skeys = distinct(g.strings(40, null_rate=0, name="k"))
    ikeys = distinct(g.ints(40, pl.Int32, lo=-60, hi=60, null_rate=0))
    ints = g.ints(40, null_rate=0).to_list()
    cols = {
        "i": (pa.int64(), list(range(n))),
        "rm": (pa.map_(pa.string(), pa.int64()), entries(g, n, skeys, ints, null_rate=0)),
        "rmm": (pa.map_(pa.int32(), pa.map_(pa.string(), pa.string())),
                entries(g, n, ikeys, entries(g, 40, skeys, g.strings(40, null_rate=0).to_list(), null_rate=0),
                        null_rate=0)),
        "rlm": (pa.list_(pa.map_(pa.string(), pa.int64())),
                lists_of(g, n, entries(g, 40, skeys, ints, null_rate=0), null_rate=0)),
    }
    fields = [pa.field(k, required(t), nullable=False) for k, (t, _) in cols.items()]
    return pa.Table.from_arrays([pa.array(v, f.type) for f, (_, v) in zip(fields, cols.values())],
                                schema=pa.schema(fields))


def nulls(t: pa.Table) -> pa.Table:
    """t with every value null but i's."""
    return pa.table({c: t[c] if c == "i" else pa.nulls(len(t), t.schema.field(c).type) for c in t.column_names})


def map_paths(schema: pa.Schema) -> list[list[str]]:
    """The path of each map in schema, at any depth, as ursus's WithParquetMap names
    one: a column's name, then a struct field's name, or "element" for a list's
    element or a map's entry, whose fields are key and value."""
    out: list[list[str]] = []

    def walk(t: pa.DataType, path: list[str]) -> None:
        if pa.types.is_map(t):
            out.append(path)
            walk(t.key_type, path + ["element", "key"])
            walk(t.item_type, path + ["element", "value"])
        elif pa.types.is_list(t) or pa.types.is_large_list(t) or pa.types.is_fixed_size_list(t):
            walk(t.value_type, path + ["element"])
        elif pa.types.is_struct(t):
            for k in range(t.num_fields):
                walk(t.field(k).type, path + [t.field(k).name])

    for f in schema:
        walk(f.type, [f.name])
    return out


def cases() -> list[Case]:
    if pa.__version__ != PYARROW:
        raise SystemExit(f"pyarrow {pa.__version__} is installed; the group is recorded under {PYARROW}")
    g = Gen(5580)
    a = table_a(g, ROWS)
    tables = {"a": a, "empty": a.slice(0, 0), "nulls": nulls(a)}
    req = table_required(g, 30)

    out: list[Case] = []
    for k, t in tables.items():
        data = pyarrow_bytes(t)
        note = "written by pyarrow 25.0.1 in pages of 256 bytes and row groups of 23 rows"
        if k == "a":
            note += f"; Polars reads the map ms as {pl.read_parquet(io.BytesIO(data)).schema['ms']}"
        out.append(file_case(f"pyarrow_{k}", data, read_polars(data), note))
    data = pyarrow_bytes(a, data_page_version="2.0")
    out.append(file_case("pyarrow_v2_a", data, read_polars(data), "written by pyarrow 25.0.1 in V2 data pages"))
    data = pyarrow_bytes(a, use_compliant_nested_type=False)
    out.append(file_case("pyarrow_item_a", data, read_polars(data),
                         "written by pyarrow 25.0.1, each list's element named item"))
    data = pyarrow_bytes(req)
    out.append(file_case("pyarrow_required", data, read_polars(data),
                         "written by pyarrow 25.0.1, every map, value, list and element non-nullable"))
    for k, t in {**tables, "required": req}.items():
        out.append(Case(f"roundtrip_{k}", {"df": pl.from_arrow(unmap_table(t))}, parquet_back,
                        params={"maps": map_paths(t.schema)},
                        note="written with each map a Parquet MAP and read back; Polars' own round trip"))
    return out
