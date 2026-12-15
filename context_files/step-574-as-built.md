# Step 574 — v0.9.1 prepared

v0.9 complete, released: Apache Iceberg's write half I5 (steps 568 to 571) and I6,
tables read through an `fs.FS` and a REST catalog (572, 573), of
[`v0.9-scope.md`](./v0.9-scope.md).

**The CHANGELOG.** Its Unreleased section is now "v0.9.1 — 2026-12-15", re-dated if
the tag falls on another day. It gains a "What a v0.9.0 user can trip on" list:
- a `file:` URI in an Iceberg table taken as written, not percent-decoded;
- hamba/avro imported directly, bringing golang/snappy.

**The README** names v0.9.1 as the last release, v0.9 complete.

**`api/v0.9.1.txt`** has 2,532 features: v0.9.0's 2,520, none gone, and 12 new from
steps 568 to 573. It is CI's `api-listing` artifact from PR #128's last run, renamed
in its header. That run's head, c5e37197, held master's 54b66ace, so its tree is
the merge commit fc5407bb's, which this branch starts from; this step changes no
public API.

The tag is the maintainer's, on this branch's merge commit.

Nothing ran on the laptop; CI runs it all.
