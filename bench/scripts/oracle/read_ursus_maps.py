"""Read ursus's Parquet maps with pyarrow 25.0.1 and Polars 2.1.0 (step 558).

The parquetmap group's roundtrip_* cases ask ursus to write each frame, every List of
Structs that was a map named by WithParquetMap, and read it back. This is the other
half: the oracle workflow's nested job has ursus write each frame into a directory
(TestParquetMapsForPyarrow, with URSUS_MAPS_OUT set), and this reads every file
there with Polars' read_parquet and with pyarrow's read_table. Each must be the frame
written, each map read the List of Structs it holds (parquetmap.as_lists), and pyarrow
must read each path the case's param maps names as a map: the file holds a Parquet
MAP there, not a list of structs. From the repository root:

    python -m bench.scripts.oracle.read_ursus_maps DIR
"""

from __future__ import annotations

import pathlib
import sys

import polars as pl
import pyarrow as pa
import pyarrow.parquet as pq
from polars.testing import assert_frame_equal

from .parquetmap import as_lists, cases, unmap_table


def type_at(schema: pa.Schema, path: list[str]) -> pa.DataType | None:
    """The type at path, as WithParquetMap names one: a column, then a struct field's
    name, or "element" for a list's element or a map's entry; None where there is
    none."""
    t: pa.DataType | None = schema.field(path[0]).type if path[0] in schema.names else None
    for seg in path[1:]:
        if t is None:
            return None
        if seg == "element" and pa.types.is_map(t):
            t = pa.struct([t.key_field, t.item_field])
        elif seg == "element" and (pa.types.is_list(t) or pa.types.is_large_list(t)
                                   or pa.types.is_fixed_size_list(t)):
            t = t.value_type
        elif pa.types.is_struct(t) and t.get_field_index(seg) >= 0:
            t = t.field(seg).type
        else:
            return None
    return t


def main(argv: list[str]) -> int:
    if len(argv) != 1:
        print("usage: python -m bench.scripts.oracle.read_ursus_maps DIR", file=sys.stderr)
        return 2
    out = pathlib.Path(argv[0])
    checked = 0
    for c in cases():
        if not c.name.startswith("roundtrip_"):
            continue
        df = c.inputs["df"]
        path = out / f"{c.name}.parquet"
        if not path.exists():
            print(f"{path}: ursus wrote no file for {c.name}", file=sys.stderr)
            return 1
        assert_frame_equal(as_lists(pl.read_parquet(path)), df, check_exact=True)
        t = pq.read_table(path)
        for p in c.params["maps"]:
            got = type_at(t.schema, p)
            if got is None or not pa.types.is_map(got):
                print(f"{c.name}: pyarrow reads {'.'.join(p)} as {got}, not a map", file=sys.stderr)
                return 1
        assert_frame_equal(pl.from_arrow(unmap_table(t)), df, check_exact=True)
        checked += 1
        print(f"{c.name}: pyarrow reads its {len(c.params['maps'])} maps as maps; Polars and pyarrow read "
              f"ursus's file as the frame written")
    if checked == 0:
        print("no roundtrip case to check", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
