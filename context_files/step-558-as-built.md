# Step 558 — Parquet maps, read and written

**P2 of [`v0.9-scope.md`](./v0.9-scope.md).** ursus refused a Parquet MAP by name,
at any depth. This step reads one as a List of Structs of its key and value, ursus
having no Map type, and writes such a List as a MAP where the new option
`WithParquetMap` names it. Apache Iceberg's data files hold maps this way, and Spark
and Hive write and read them so.

## How it reads

A MAP is

    optional group m (MAP) { repeated group key_value { required K key; optional V value } }

which is a list whose repeated group is itself the element: a Struct of the key and
the value, required, as a two-level list's group of several fields is (step 556). So
`deepShape` takes the MAP annotation as it takes a LIST's, with that group as the
element, and `deepCol` reads it with no rule of its own. A map nests anywhere a list
does: a map's value, a list's element, a struct's field.

`nodeType` already named a MAP `List(Struct(key, value))`; only the reader refused it.
The names are the file's.

The layouts older writers used read the same way:
- **parquet-mr's**: the repeated group named `map` and annotated `MAP_KEY_VALUE`;
- **any name** for the repeated group, which LogicalTypes.md tells a reader to accept.

arrow-go gives `MAP_KEY_VALUE` the MAP logical type, on the outer group or the
repeated one, so both reach the same case.

A MAP of keys alone, which LogicalTypes.md allows, is still refused by name. No
writer in the tests writes one, and its List of Structs of one field has no oracle.
The refusal's text was "map columns are not supported" and is now "map columns of this
layout or type are not supported".

**Field IDs** (`fieldIDsOf`, step 555) walk a MAP as a two-level list. A map's
repeated group is at `"element"`, and its key and value are at `"element", "key"` and
`"element", "value"`, as the List of Structs it reads as names them. They were at
`"key_value", "element", "key"`, which named nothing a frame has.

**An Array inside a map**, in the footer's Arrow schema, is followed into the map's
entries (`withHint` takes an Arrow Map as a list of its entries), so
`Map(String, Array(Int16, 2))` reads as written.

## How it writes

`WithParquetMap(path...)` names a column, or a field nested in one, by the path a field
ID's takes. Each call names one path. The checks, in `writeMaps`, run before the query:
- the path must be a List whose element is a Struct of two fields named `key` and
  `value`, which LogicalTypes.md requires of a MAP's fields, so a map read back is the
  List written;
- the key must not be a List, an Array or a Struct;
- no path may be given twice.

A path the frame does not have, or one of another type, is a schema error.

`nestedNode` writes the MAP group, its repeated group `key_value`, a REQUIRED key and
an OPTIONAL value. A field ID asked for the entry, at `"element"`, goes on
`key_value`. `toNode` became `toNodeAs` with a repetition; only a map's key is ever
written REQUIRED.

**The shredder** (`shredder.plan`) marks a map's entry and its key REQUIRED:
- neither adds a definition level;
- a null in either is refused as it is written ("map %q holds a null key, which a
  Parquet MAP cannot hold"), since a MAP has no level for it.

A null value, an empty map and a null map are written as they are.

**The footer's Arrow schema**, written when the frame holds an Array or a Categorical,
describes each map as an Arrow Map (`asMaps`), as pyarrow writes one, so a reader that
restores types from it does not meet a list where the file holds a map.

Without the option, nothing changes: a List of Structs is written as a list of
structs, the same bytes as before.

## Tests

**The `parquetmap` oracle group** (`bench/scripts/oracle/parquetmap.py`,
`oracle_parquetmap_test.go`). pyarrow 25.0.1 writes a table whose maps cover:
- keys: a string, an integer, a date;
- values: numbers, text, bytes, a timestamp, a Boolean, a list, a struct, an Array of
  two, and a map;
- a list of maps, and a struct holding a map.

The table is also used with no rows, and with every value null. The file sets:
- whole, in pages of 256 bytes and row groups of 23 rows;
- in V2 pages;
- with a list's element named `item`;
- every map, value, list and element non-nullable.

ursus reads each file whole and in batches of 1 and 7 rows. Each must equal Polars
2.1.0's reading of it, with every map in Polars' answer turned into the List of
Structs it holds (`as_lists`).

**A departure from the scope:** it says the List of Structs "is Polars' answer too".
It is not. Polars 2.1.0 reads a MAP as its own Map type: the case `pyarrow_a`'s note
records `Map(String, Int64)` for the column `ms`. `feature-gaps.md` already had it
right (step 487), among the answers where ursus keeps 1.44.1's. ursus has no Map
type, and adding one is not this theme (scope §5). So the answer is Polars' reading,
each Map taken as the List of Structs of its key and value that it holds: the same
offsets, entries and nulls under another type's name.

`roundtrip_*` writes each table's frame with `WithParquetMap` for every map's path (the
param `maps`), requires each path to be a MAP in the file (`mapsAreMaps`), and reads it
back. The answer is Polars' own round trip of the frame.

**The legacy layouts** (`TestParquetLegacyMapLayouts`): pyarrow's file of `pyarrow_a`,
its maps' repeated groups renamed `map` with `MAP_KEY_VALUE` or renamed `entries`,
with its own levels, values and Arrow schema, must read as the file does.

**The oracle workflow's `nested` job** now has ursus write each map frame
(`TestParquetMapsForPyarrow`, with `URSUS_MAPS_OUT`). pyarrow must read every named
path as a map, and pyarrow and Polars must read the file as the frame
(`read_ursus_maps.py`).

**Go-built cases** (`parquetmaps_test.go`):
- the round trip with the option and without it, which still writes a LIST;
- the refusals;
- field IDs through a map, drawn from seeds, read back in the schema's order;
- a MAP of keys alone, refused while the file's other column reads.

Nothing ran on the laptop; CI runs it all.

## Left

- **A MAP of keys alone.**
- **Writing a map from a frame that lacks the names:** a List of Structs whose fields
  are named otherwise must be renamed to `key` and `value` first.
