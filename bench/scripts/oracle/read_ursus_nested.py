"""Read ursus's nested Parquet files with pyarrow 25.0.1 and Polars 2.1.0 (step 556).

The parquetnested group's roundtrip_* cases ask ursus to write each frame and read it
back. This is the other half: the oracle workflow's nested job has ursus write each
frame into a directory (TestParquetNestedForPyarrow, with URSUS_NESTED_OUT set), and
this reads every file there with pyarrow's read_table and with Polars' read_parquet,
each required to be the frame written. From the repository root:

    python -m bench.scripts.oracle.read_ursus_nested DIR
"""

from __future__ import annotations

import pathlib
import sys

import polars as pl
import pyarrow.parquet as pq
from polars.testing import assert_frame_equal

from .parquetnested import cases


def main(argv: list[str]) -> int:
    if len(argv) != 1:
        print("usage: python -m bench.scripts.oracle.read_ursus_nested DIR", file=sys.stderr)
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
        assert_frame_equal(pl.from_arrow(pq.read_table(path)), df, check_exact=True)
        assert_frame_equal(pl.read_parquet(path), df, check_exact=True)
        checked += 1
        print(f"{c.name}: pyarrow and Polars read ursus's file as the frame written")
    if checked == 0:
        print("no roundtrip case to check", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
