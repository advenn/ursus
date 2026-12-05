# Step 567 — v0.9.0 prepared

v0.9's read half, released: the Parquet half P1 to P6 (steps 554 to 562) and
Apache Iceberg's read half I1 to I4 (steps 563 to 566) of
[`v0.9-scope.md`](./v0.9-scope.md). Writing Iceberg tables (I5), and catalogs and
object storage (I6), are left for 0.9.x.

**The CHANGELOG.** Its Unreleased section is now "v0.9.0 — 2026-12-05", re-dated if
the tag falls on another day. It gains a "What a v0.8.2 user can trip on" list:
- legacy Parquet lists now read as lists of structs;
- a decimal stored as integers no longer prunes comparisons;
- files v0.8.2 refused now read;
- arrow/avro's ten modules.

The parquet-mr entry moves from Added to Fixed. The Iceberg read entry no longer says
a snapshot with deletes is refused, since step 566 applies them.

**The README** names v0.9.0 as the last release.

**`api/v0.9.0.txt`** has 2,520 features: v0.8.2's 2,481, none gone, and 39 new from
steps 554 to 566. It is CI's, not a local build's. CI's build job now lists the
tree's public API as the artifact `api-listing`, on every run, headed
`v0.0.0-next`. The file is that artifact, from this branch's first commit, renamed
in its header. This step changes no public API, so the listing is the merge commit's
too.

The tag is the maintainer's, on this branch's merge commit.

Nothing ran on the laptop; CI runs it all.
