# Step 555 — Parquet field IDs, written and read

**P3 of [`v0.9-scope.md`](./v0.9-scope.md).** Apache Iceberg names each column, and
each nested field, by an ID stored in the Parquet schema. A renamed or reordered
column keeps its ID, and Iceberg matches columns by it (I2). This step writes field
IDs and reads them. All of it is new in 0.9.0, and with no ID asked for, the writer
writes the same file as before.

## The API

| Option or function | What it does |
| --- | --- |
| `ParquetFieldID{Path, ID}` | a field ID and its path: a column's name, then a Struct field's name, or `"element"` for a List's or an Array's element |
| `WithParquetFieldIDs(ids...)` | writes each ID on the node its path names, and none on any other |
| `ParquetFieldIDs(ctx, path)` | a file's IDs, each node that has one, in the schema's order, its footer walked as a scan walks it |

## A departure from the scope

The scope put a read file's IDs "in a Field's metadata", passed through on write. A
`dtype.Field` is a name, a type and a nullability, compared with `==` across the
engine. A map in it would make it not comparable, and an ID in it would make a
column read with IDs a different schema from one without: concatenation, the
writer's check of each batch and every equality would see them differ. So the IDs
are a separate list, `ParquetFieldID`. A frame does not carry them:
- to keep a file's IDs, read them with `ParquetFieldIDs` and write them with
  `WithParquetFieldIDs`;
- Iceberg's reader (I2) matches by ID inside the Parquet source, where a file's
  schema and its IDs are at hand.

## How

- **`fieldids.go`.** `writeIDs` checks the IDs against the frame's schema before
  anything is built, refusing:
  - a negative ID (`ErrValue`; -1 is Parquet's none);
  - an ID or a path given twice (`ErrValue`; Iceberg needs each ID once in a schema);
  - a path that names no column or nested field (`ErrSchema`).
- **`toNode` and `nestedNode`** take the path and the IDs, and give each node its
  ID. arrow-go's constructors take it in different places: `NewPrimitiveNode` before
  the type's length, `NewPrimitiveNodeLogical` and the group constructors last. A
  List's repeated group `list` gets none.
- **`fieldIDsOf`** walks a footer's schema. A LIST-annotated group's element is the
  one field of its repeated group in the three-level layout, or the repeated node
  itself in the two-level one, at `"element"`. Every other group's children are at
  their names.
- **`Source.FieldIDs`** opens the file with `openFile`, as `Metadata` does (step 554).

## Tests

The tests are in `parquetfieldids_test.go`.
- **Round trip:** IDs drawn from five seeds, for about two in three of a generated
  frame's paths (columns, a Struct's fields, a List's element), are read back by
  `ParquetFieldIDs` in the schema's order. arrow-go reads every node of the file as
  holding its ID where one was asked and none elsewhere, a List's repeated group
  among the elsewhere. The frame reads back as written.
- **Another writer's file:** a file arrow-go writes reads back as the IDs drawn for
  it. It holds a flat column, a Struct with a field of no ID, a three-level List
  whose repeated group has an ID ursus does not report, a two-level List and a
  column of none.
- **Refusals:** eight, each with its kind and no file.
- **None asked:** a file holds no ID, reads none, and an empty
  `WithParquetFieldIDs` writes the same bytes as no option.

Nothing ran on the laptop; CI runs them.
