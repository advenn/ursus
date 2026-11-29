# Step 556 — Nested Parquet columns at any depth, read and written

**P1 of [`v0.9-scope.md`](./v0.9-scope.md).** ursus read and wrote a List of a
primitive and a Struct of primitive fields. Every other nesting was named in the
schema and refused by name when read or written. This step reads and writes them at
any depth the footer walk allows (1,000 levels):
- a list of lists, and a list of structs;
- a struct holding a list or a struct;
- an Array inside any of them.

Lists in the two-level layouts of old writers are read as pyarrow reads them. A MAP
is still refused by name; it is P2.

## A departure from the scope

The scope left the read path open: decode nested levels in ursus's own reader, or
take `pqarrow`'s arrays and convert them, measured on a micro-benchmark. `pqarrow`
is not an option for the main module. It imports arrow/flight, which brings in gRPC,
as `internal/source/parquet/types.go` has recorded since the reader was written; only
the bench module uses it. So there was one candidate, ursus's own assembly, and no
benchmark was run: the laptop stays quiet. The shapes that already had a reader keep
it, so their speed is unchanged.

## How it reads

The readers that already existed keep their shapes:
- `listCol` reads a List of a primitive in the standard layout;
- `structCol` reads a Struct of primitive fields;
- the flat readers read a flat column, ursus's own page reader among them.

Every other nested column is read by `deepCol` (`deep.go`) from its leaves' levels
alone, with one rule for every node:
- **A node's values** begin at the levels whose definition level is at least that of
  its innermost repeated ancestor, and whose repetition level is at most that
  ancestor's. The first condition means the enclosing list is not empty or null; the
  second means the level does not repeat something deeper inside the node. That pair
  is the node's *slot*.
- **A value is null** where the definition level is below the node's own: the count
  of non-required nodes from the root down to it.
- **A List's elements** are its element node's values. Its offsets count them
  between one of its own values and the next.

Each node is read from the first leaf under it. A Struct's fields are read from their
own leaves, so after every read the counts each subtree arrives at are checked to
agree. A file whose leaves disagree is refused, not read as rows of different
lengths.

The pieces:
- **`deepShape`** builds the tree once per file from its footer (`shape`), and it is
  never written after, as every reader of the file reads it at once.
- **`deepNode`** is a reader's own state for one batch.
- **Each leaf's values** go through the `listElems` accumulators `listCol` already
  had. They gained INT96 timestamps and fixed-length bytes, as the flat readers read
  them.
- **Levels** are read a block at a time, as `listCol` reads them. A read stops on
  the level that would begin the row past the count asked, so a row straddles
  `ReadBatch` calls and pages freely.
- **A level past the leaf's maximum**, or a row that begins at a repetition level
  above 0, is refused.
- **An Array's value** of another length than its size is refused, as `listCol`
  refuses one.

## The layouts

The rules are those of Parquet's LogicalTypes.md, as pyarrow applies them
(`twoLevel`):
- **The element is the LIST's repeated field itself**, and required, when that field
  is a primitive, a group of other than one field, or a group named `array` or ending
  in `_tuple`.
- **Otherwise it is the standard layout**: the repeated group's one field is the
  element.
- **A repeated field outside any LIST** is a required list of required elements of
  its own type.

`nodeType`, which names a column's type, follows the same rules, and so does
`fieldIDsOf` for the paths of field IDs. Three answers changed with them; each was
wrong before:
- A LIST whose repeated group holds one field and is named `array` read as a list of
  the field's values. It is now a list of structs of that field.
- A repeated group outside a LIST was named the Struct alone, one row for many, and
  its rows could not be read. It is now a list of structs.
- A repeated field at the top was nullable. A list there is never null, so it is not.

## Arrays inside a nested column

Parquet has no fixed-size list. Writers keep an Array's size in the footer's Arrow
schema, and ursus read it only for top-level columns (step 341).
- **`arrowmeta.SchemaFields`** now keeps each field's children. This is only for that
  call: an IPC read walks as before and keeps none.
- **`withHint`** follows the children down a column's type, so `List(Array(Int64,
  2))` and `Array(List(Int16), 2)` read as written.
- **The writer** writes the Arrow schema when an Array is anywhere in the frame.
- **A Categorical inside a nested column** is still written as its text and read as
  String, as before. Recognising it would change how files read today.

## How it writes

`nestedNode` builds a List's or a Struct's element or field through `toNode`, so they
nest at any depth. An unwritable leaf is named by its path. `shred` walks each row
down the column's tree (`shredder`):
- each OPTIONAL node adds one to the definition level where it is present;
- a list's repeated group adds one more where it holds an element, and one to the
  repetition level of every element after its list's first;
- a null or empty value gives each leaf under it one level and no value.

A flat column is shredded as before. The levels of a List of a primitive and of a
Struct of primitive fields are the ones the old code produced, so their files are
the same bytes.

## Tests

**The `parquetnested` oracle group** (`bench/scripts/oracle/parquetnested.py`,
`oracle_parquetnested_test.go`) generates two frames:
- every shape the step reads;
- lists three and eight deep;
- an Array of lists and a list of Arrays;
- leaves of each type a nested column holds.

The frames are also used with no rows, and with every value null. Each case's file
is in the case's own param, as base64. The file sets:
- **Polars 2.1.0's files**: whole, and in row groups of 7 rows;
- **pyarrow 25.0.1's files**: in pages of 256 bytes and row groups of 23 rows;
- **pyarrow, with the element named `item`**;
- **pyarrow, in V2 pages**;
- **pyarrow, every list, element and field non-nullable.**

ursus reads each file whole and in batches of 1 and 7 rows. Each must equal Polars'
reading of it. pyarrow's own reading cannot be the answer: pyarrow 25.0.1 refuses
to read back its files where an Array holding a null sits in a column ("Expected
all lists to be of size=2"). It writes such an Array as the empty list it is, and
Polars and ursus read it. `roundtrip_*` writes each frame with ursus and reads it
back, held to Polars' own round trip.

pyarrow joins the oracle's requirements. The recorded job now also fails on a
recording it made that is not committed, and uploads what it recorded when it fails.
That is how this group's recording reached the repository: nothing ran on the
laptop.

**The legacy layouts** (`TestParquetLegacyListLayouts`): pyarrow's file with every
list, element and field non-nullable is rewritten in three layouts, with its own
levels and values:
- two-level, with an `array` element;
- two-level, with a `_tuple` element;
- the repeated field outside any LIST.

Each rewrite must read as the original file does.

**The oracle workflow's `nested` job**: ursus writes each round-trip frame
(`TestParquetNestedForPyarrow`, when `URSUS_NESTED_OUT` is set), and Polars and
pyarrow read each file back as that frame (`read_ursus_nested.py`). Where pyarrow
refuses ursus's file, it must refuse its own file of the same frame for the same
reason. The workflow now also runs on a change to the Parquet source.

**Existing tests that expected refusals**:
- `TestNestedParquetByHand`'s two refusal controls, `List(List(Int64))` and
  `List(Struct)`, are now round trips.
- `nested_test.go`'s fixture keeps a column that cannot be read: `meta`, a struct of
  a struct, now holds a BSON leaf.

Nothing ran on the laptop; CI runs it all.

## Left

- **P2:** a MAP read as `List(Struct(key, value))`, and written as one on request.
- **A nested Categorical** read back as Categorical.
