"""Read ursus's nested Parquet files with pyarrow 25.0.1 and Polars 2.1.0 (step 556).

The parquetnested group's roundtrip_* cases ask ursus to write each frame and read it
back. This is the other half: the oracle workflow's nested job has ursus write each
frame into a directory (TestParquetNestedForPyarrow, with URSUS_NESTED_OUT set), and
this reads every file there with Polars' read_parquet and with pyarrow's read_table,
each required to be the frame written.

pyarrow 25.0.1 refuses to read back a Parquet file holding an Array with a null in a
column, its own as well ("Expected all lists to be of size=2"). Where it refuses
ursus's file, it is required to refuse its own of the same frame for the same
reason; anywhere else a refusal fails. From the repository root:

    python -m bench.scripts.oracle.read_ursus_nested DIR
"""

from __future__ import annotations

import io
import pathlib
import sys

import polars as pl
import pyarrow as pa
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
        assert_frame_equal(pl.read_parquet(path), df, check_exact=True)
        try:
            got = pl.from_arrow(pq.read_table(path))
        except pa.ArrowInvalid as e:
            if "Expected all lists to be of size" not in str(e):
                raise
            own = io.BytesIO()
            pq.write_table(df.to_arrow(compat_level=pl.CompatLevel.oldest()), own)
            try:
                pq.read_table(io.BytesIO(own.getvalue()))
            except pa.ArrowInvalid as mine:
                if "Expected all lists to be of size" not in str(mine):
                    raise
                print(f"{c.name}: Polars reads ursus's file as the frame written; pyarrow refuses it as it refuses "
                      f"its own: {e}")
                checked += 1
                continue
            raise
        assert_frame_equal(got, df, check_exact=True)
        checked += 1
        print(f"{c.name}: Polars and pyarrow read ursus's file as the frame written")
    if checked == 0:
        print("no roundtrip case to check", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
