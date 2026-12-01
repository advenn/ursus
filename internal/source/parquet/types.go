// Package parquet reads and writes Apache Parquet files.
//
// # Why the low-level API and not pqarrow
//
// arrow-go ships pqarrow, which converts a Parquet file to arrow Records in one
// call. It is not used here for two reasons.
//
// The dependency: pqarrow imports arrow/flight for a single metadata helper, and
// flight pulls in grpc, protobuf, genproto, x/net and x/text. Measured on this
// tree, parquet/file took go.mod from 7 modules to 14 — thrift and the compression
// codecs, all of which a Parquet reader genuinely needs. pqarrow would add a gRPC
// stack to the dependency graph of a library whose job is to read a file.
//
// The conversion: pqarrow would produce arrow arrays that ursus would immediately
// have to unwrap into its own Columns. Reading straight from the column chunk
// readers into ursus buffers skips a whole materialisation, and it is the same
// code either way — the def-level expansion below is what pqarrow does internally.
//
// # What is supported
//
// FLAT schemas of the primitive types, plus DECIMAL. data.Column has no child
// columns, so a List or a Struct has nowhere to land and pretending otherwise
// would mean silently flattening someone's data.
//
// A nested column is therefore NAMED in the schema — `tags: List(Int64)` — and
// refused when a query asks to read it. It used to abort the whole file, which
// meant a file with twenty flat columns and one struct had no readable columns at
// all. Narrowing the refusal from the file to the column keeps the guarantee that
// mattered (nothing is silently missing: selecting it, or selecting everything,
// still fails) without the collateral damage.
//
// # arrow-go's codec registry
//
// The package's init replaces four codecs of arrow-go's compress registry, which is
// the process's, with its own: Snappy, gzip, Brotli and Zstandard decompress a page
// to no more than the page declares, and refuse more as corrupt before allocating it
// (codecs.go, step 520). So every reader of Parquet through arrow-go in a program
// that imports ursus reads through them, ursus's or not. Each is a strict tightening
// of the codec it replaces, which still encodes, streams and decodes into a nil
// buffer for any caller but arrow-go's page reader, so every file written is as
// before and every page arrow-go read before is read alike; codecs.go says where.
package parquet

import (
	"slices"
	"strings"

	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/schema"

	"github.com/advenn/ursus/dtype"
	"github.com/advenn/ursus/internal/uerr"
)

// toDataType maps a Parquet column to an ursus type.
//
// It switches on the LOGICAL type first and the physical type second, which is
// the whole of the mapping: Parquet stores an Int8 and an Int32 identically and
// only the logical annotation tells them apart.
//
// The deprecated ConvertedType path costs nothing. arrow-go calls ToLogicalType
// when it builds schema nodes from a footer, so a file written in 2016 arrives
// here with a populated LogicalType and this function never has to know.
func toDataType(c *schema.Column) (dtype.DataType, error) {
	if c.MaxRepetitionLevel() > 0 {
		return dtype.Null, unsupportedColumn(c,
			"repeated (list) columns are not supported").
			Hint("a repeated column has no flat representation in ursus")
	}
	// A flat schema puts every column exactly one level below the root, so a
	// definition level above 1 means the column is inside a group.
	if c.MaxDefinitionLevel() > 1 {
		return dtype.Null, unsupportedColumn(c,
			"nested (struct or map) columns are not supported").
			Hint("column path is %q", c.Path())
	}
	return leafType(c)
}

// leafType maps a leaf's physical and logical type, and asks nothing about where
// it sits.
//
// The separation is not cosmetic. toDataType answers two questions at once — what
// type is this, and can ursus read it as a flat column — and inside a nested
// column the second one is meaningless: every leaf under a struct has a
// definition level above 1, and every leaf under a list has a repetition level
// above 0, because that is what being nested MEANS. Asking toDataType for the
// type of `user.city` therefore returned Null, and the schema named it
// `Struct(age: Int64, city: Null)` — the right shape with the inside erased.
func leafType(c *schema.Column) (dtype.DataType, error) {
	p := c.PhysicalType()
	switch lt := c.LogicalType().(type) {
	case schema.StringLogicalType:
		if p != parquet.Types.ByteArray {
			return dtype.Null, unsupportedColumn(c, "STRING on a %s column", p)
		}
		return dtype.String, nil

	case schema.IntLogicalType:
		return intType(c, lt)

	case schema.JSONLogicalType:
		// JSON text, read as the String it is, as Polars reads it (step 173).
		if p != parquet.Types.ByteArray {
			return dtype.Null, unsupportedColumn(c, "JSON on a %s column", p)
		}
		return dtype.String, nil

	case schema.UUIDLogicalType:
		// Sixteen bytes, read as the Binary they are, as Polars reads them (step 173).
		if p != parquet.Types.FixedLenByteArray || c.TypeLength() != 16 {
			return dtype.Null, unsupportedColumn(c, "UUID on a %s column of %d bytes", p, c.TypeLength())
		}
		return dtype.Binary, nil

	case schema.DecimalLogicalType:
		prec, scale := lt.Precision(), lt.Scale()
		// 38 digits is what fits in 128 bits, which is ursus's Decimal storage. A
		// wider decimal is legal Parquet and would silently truncate.
		if prec < 1 || prec > 38 || scale < 0 || int32(scale) > prec {
			return dtype.Null, unsupportedColumn(c,
				"DECIMAL(%d, %d) is outside the range ursus can store", prec, scale).
				Hint("ursus stores decimals in 128 bits, so precision must be 1..38")
		}
		// The STORAGE width matters as much as the precision. A writer may use a
		// wider FIXED_LEN_BYTE_ARRAY than the precision needs, and the reader gets
		// whatever width the schema declares. Refusing here means the file fails
		// when it is opened rather than partway through a query that has already
		// been planned.
		if p == parquet.Types.FixedLenByteArray && c.TypeLength() > 16 {
			return dtype.Null, unsupportedColumn(c,
				"DECIMAL is stored in %d bytes, which does not fit in 128 bits",
				c.TypeLength())
		}
		return dtype.Decimal(uint8(prec), uint8(scale)), nil

	case schema.DateLogicalType:
		return dtype.Date, nil

	case schema.TimeLogicalType:
		u, ok := ursusTimeUnit(lt.TimeUnit())
		if !ok {
			return dtype.Null, unsupportedColumn(c,
				"TIME has an unknown resolution")
		}
		return dtype.Time(u), nil

	case schema.TimestampLogicalType:
		u, ok := ursusTimeUnit(lt.TimeUnit())
		if !ok {
			return dtype.Null, unsupportedColumn(c,
				"TIMESTAMP has an unknown resolution")
		}
		// Parquet stores a BOOLEAN, not a zone name. So an instant written from any
		// named zone reads back labelled UTC — the instant is exact, the label is not
		// recoverable, and there is nowhere in the format to put it.
		if lt.IsAdjustedToUTC() {
			return dtype.Datetime(u, "UTC"), nil
		}
		return dtype.Datetime(u, ""), nil

	case schema.NullLogicalType:
		// A column of nothing but nulls: Polars and PyArrow write their Null type
		// so, and so does ursus since step 108. It was read as its physical type,
		// which turned a Null column into an Int32 one that happened to hold no
		// values.
		return dtype.Null, nil

	case schema.NoLogicalType:
		return physicalOnly(c, p)

	default:
		// BSON, ENUM, INTERVAL, FLOAT16, VARIANT, LIST, MAP.
		return dtype.Null, unsupportedColumn(c,
			"logical type %s is not supported", c.LogicalType())
	}
}

// intType maps an INT annotation, which carries the width and signedness that the
// physical type does not.
func intType(c *schema.Column, lt schema.IntLogicalType) (dtype.DataType, error) {
	signed := lt.IsSigned()
	switch lt.BitWidth() {
	case 8:
		if signed {
			return dtype.Int8, nil
		}
		return dtype.Uint8, nil
	case 16:
		if signed {
			return dtype.Int16, nil
		}
		return dtype.Uint16, nil
	case 32:
		if signed {
			return dtype.Int32, nil
		}
		return dtype.Uint32, nil
	case 64:
		if signed {
			return dtype.Int64, nil
		}
		return dtype.Uint64, nil
	default:
		return dtype.Null, unsupportedColumn(c, "INT(%d) is not a Parquet width", lt.BitWidth())
	}
}

// physicalOnly maps a column with no logical annotation.
func physicalOnly(c *schema.Column, p parquet.Type) (dtype.DataType, error) {
	switch p {
	case parquet.Types.Boolean:
		return dtype.Bool, nil
	case parquet.Types.Int32:
		return dtype.Int32, nil
	case parquet.Types.Int64:
		return dtype.Int64, nil
	case parquet.Types.Float:
		return dtype.Float32, nil
	case parquet.Types.Double:
		return dtype.Float64, nil
	case parquet.Types.ByteArray:
		// An un-annotated BYTE_ARRAY is bytes, not text. Calling it String would
		// hand back invalid UTF-8 as a Go string.
		return dtype.Binary, nil
	case parquet.Types.FixedLenByteArray:
		// Bytes, as an un-annotated BYTE_ARRAY is. The reader reads it through the
		// byte-array path since step 112; before, the schema promised Binary and
		// the reader refused it (audit.md I16).
		return dtype.Binary, nil
	case parquet.Types.Int96:
		// The deprecated nanosecond timestamp Spark still writes by default, read as
		// PyArrow and Polars read it: a naive Datetime(ns). Its bytes carry no zone.
		return dtype.Datetime(dtype.Nano, ""), nil
	default:
		return dtype.Null, unsupportedColumn(c, "physical type %s is not supported", p)
	}
}

func unsupportedColumn(c *schema.Column, format string, args ...any) *uerr.Error {
	return uerr.New(uerr.KindUnsupported, "scan_parquet", format, args...).
		Hint("column %q", c.Name())
}

// --- writing -------------------------------------------------------------------

// toNode maps an ursus field to a Parquet schema node.
//
// Every column is written OPTIONAL, regardless of the field's Nullable flag. A
// column written REQUIRED cannot hold a null ever again, and ursus's nullability
// is a property of the batch in hand rather than a guarantee about the data — a
// filter that happens to remove every null would otherwise write a file that
// rejects the same data tomorrow. A MAP's key is the one exception (mapNode): Parquet
// requires it.
func toNode(f dtype.Field, path []string, o nodeOpts) (schema.Node, error) {
	return toNodeAs(f, parquet.Repetitions.Optional, path, o)
}

// nodeOpts is what toNode writes beyond a field's type: the field IDs (step 555), and
// the Lists written as a MAP (step 558), each by its path.
type nodeOpts struct {
	ids  fieldIDs
	maps mapPaths
}

// toNodeAs is toNode at the repetition rep: REQUIRED for a MAP's key alone, which
// writeMaps holds to a type that is not nested.
func toNodeAs(f dtype.Field, rep parquet.Repetition, path []string, o nodeOpts) (schema.Node, error) {
	name := f.Name
	id := o.ids.of(path) // its field ID, or -1 (step 555)

	// A List, an Array and a Struct, nested at any depth (step 556): a List of a
	// primitive and a Struct of primitive fields since step 81, which were refused
	// before it, so a file ursus read it could not write back.
	switch f.Type.ID() {
	case dtype.TypeList, dtype.TypeArray, dtype.TypeStruct:
		if rep != parquet.Repetitions.Optional {
			return nil, uerr.Internalf("sink_parquet: %q, of type %s, written %v", strings.Join(path, "."), f.Type, rep)
		}
		return nestedNode(f, path, o)
	}

	switch f.Type.ID() {
	case dtype.TypeNull:
		// Parquet's NULL logical type, on INT32 as PyArrow and Polars put it: every
		// row has definition level 0 and there are no values (audit.md I18).
		return schema.NewPrimitiveNodeLogical(name, rep, schema.NullLogicalType{},
			parquet.Types.Int32, -1, id)
	case dtype.TypeBool:
		return schema.NewPrimitiveNode(name, rep, parquet.Types.Boolean, id, -1)
	case dtype.TypeFloat32:
		return schema.NewPrimitiveNode(name, rep, parquet.Types.Float, id, -1)
	case dtype.TypeFloat64:
		return schema.NewPrimitiveNode(name, rep, parquet.Types.Double, id, -1)
	case dtype.TypeString, dtype.TypeCategorical:
		// A Categorical as its text, for now (step 351).
		return schema.NewPrimitiveNodeLogical(name, rep,
			schema.StringLogicalType{}, parquet.Types.ByteArray, -1, id)
	case dtype.TypeBinary:
		return schema.NewPrimitiveNode(name, rep, parquet.Types.ByteArray, id, -1)
	case dtype.TypeDate:
		return schema.NewPrimitiveNodeLogical(name, rep,
			schema.DateLogicalType{}, parquet.Types.Int32, -1, id)

	case dtype.TypeInt8, dtype.TypeInt16, dtype.TypeInt32,
		dtype.TypeUint8, dtype.TypeUint16, dtype.TypeUint32:
		return schema.NewPrimitiveNodeLogical(name, rep,
			schema.NewIntLogicalType(int8(f.Type.BitWidth()), isSigned(f.Type)),
			parquet.Types.Int32, -1, id)

	case dtype.TypeInt64, dtype.TypeUint64:
		return schema.NewPrimitiveNodeLogical(name, rep,
			schema.NewIntLogicalType(64, isSigned(f.Type)),
			parquet.Types.Int64, -1, id)

	case dtype.TypeDecimal:
		// FIXED_LEN_BYTE_ARRAY(16) holds the full 128-bit range for any precision
		// ursus accepts, and avoids having to pick INT32 or INT64 by precision.
		return schema.NewPrimitiveNodeLogical(name, rep,
			schema.NewDecimalLogicalType(int32(f.Type.Precision()), int32(f.Type.Scale())),
			parquet.Types.FixedLenByteArray, 16, id)

	case dtype.TypeInt128:
		// DECIMAL(38, 0) on FLBA(16) — a scale-zero decimal IS an integer, and it is
		// the only 128-bit shape Parquet has. The writer needs nothing new: its FLBA
		// arm reads data.TypedColumn[i128.Int128], which succeeds on an Int128 column
		// exactly as it does on a Decimal one.
		//
		// 38 is the widest precision DECIMAL allows in sixteen bytes, and Int128's
		// range is very slightly wider — ~1.7e38 against 1e38-1. A sum that large is
		// representable in the bytes and over-declared in the schema. Every reader in
		// practice ignores the declared precision; checking it on the hot path would
		// cost more than the case is worth. Read back, the column returns as
		// Decimal(38, 0) rather than Int128, because nothing in the file distinguishes
		// them — an asymmetry that is documented rather than hidden.
		return schema.NewPrimitiveNodeLogical(name, rep,
			schema.NewDecimalLogicalType(38, 0),
			parquet.Types.FixedLenByteArray, 16, id)

	case dtype.TypeDatetime:
		u, ok := parquetTimeUnit(f.Type.TimeUnit())
		if !ok {
			return nil, secondUnitErr(f)
		}
		// isAdjustedToUTC is the ONLY zone information Parquet carries — there is no
		// slot for a zone name. So a named zone survives as its instant and comes back
		// labelled UTC; naive and UTC both round-trip exactly.
		return schema.NewPrimitiveNodeLogical(name, rep,
			schema.NewTimestampLogicalType(f.Type.TimeZone() != "", u),
			parquet.Types.Int64, -1, id)

	case dtype.TypeTime:
		u, ok := parquetTimeUnit(f.Type.TimeUnit())
		if !ok {
			return nil, secondUnitErr(f)
		}
		// Parquet requires TIME(MILLIS) on INT32 and TIME(MICROS|NANOS) on INT64 —
		// the pairing is checked by the library and a mismatch is a construction
		// error, not a silent reinterpretation.
		phys := parquet.Types.Int64
		if u == schema.TimeUnitMillis {
			phys = parquet.Types.Int32
		}
		return schema.NewPrimitiveNodeLogical(name, rep,
			schema.NewTimeLogicalType(false, u), phys, -1, id)

	default:
		// Duration stays refused ON PURPOSE rather than for lack of work: Parquet has
		// no Duration logical type, and its INTERVAL, of months, days and
		// milliseconds, is another type, so there is no faithful route. Enum is simply
		// not written yet.
		return nil, uerr.New(uerr.KindUnsupported, "sink_parquet",
			"cannot write column %q of type %s to Parquet", f.Name, f.Type).
			Hint("supported: Bool, the integer and float types, Int128, Decimal, " +
				"Date, Time, Datetime, String and Binary").
			Hint("Duration has no Parquet logical type; cast it to Int64 to store " +
				"the tick count")
	}
}

// nestedNode is a List or a Struct as a Parquet group.
//
//	optional group l (LIST) { repeated group list { optional T element } }
//	optional group s { optional T1 a; optional T2 b; ... }
//
// The list encoding is the standard one PyArrow and Polars write. An element or a
// field may itself be a List or a Struct, at any depth, since step 556, when the
// reader came to read every nesting back (deepCol); it was refused by name, as the
// reader refused to read it.
//
// A Struct of no fields, at any depth, is refused first, as Polars refuses it (step
// 518): it would be a group of no columns, which Parquet has not, and no leaf would
// carry its rows.
//
// A List that WithParquetMap names is a MAP (step 558):
//
//	optional group m (MAP) { repeated group key_value { required K key; optional V value } }
func nestedNode(f dtype.Field, path []string, o nodeOpts) (schema.Node, error) {
	if holdsEmptyStruct(f.Type) {
		return nil, uerr.New(uerr.KindUnsupported, "sink_parquet",
			"cannot write column %q of type %s to Parquet: a Struct of no fields would be a group of no columns, "+
				"which Parquet has not", f.Name, f.Type).
			Hint("give the struct a field, or drop the column")
	}
	// inner is the node of fd, the element, field, key or value what, at path then
	// segs.
	inner := func(fd dtype.Field, rep parquet.Repetition, what string, segs ...string) (schema.Node, error) {
		n, err := toNodeAs(fd, rep, slices.Concat(path, segs), o)
		// A nested element or field has said which of its own it cannot write, by its
		// path; a primitive one is named here.
		if err != nil && !fd.Type.IsNested() {
			return nil, uerr.New(uerr.KindUnsupported, "sink_parquet",
				"cannot write column %q of type %s to Parquet", strings.Join(path, "."), f.Type).
				Hint("its %s %q: %v", what, fd.Name, err)
		}
		return n, err
	}
	opt := parquet.Repetitions.Optional
	if o.maps.has(path) {
		// writeMaps checked the type: a List of Structs of the fields key and value,
		// the key not nested. The key is REQUIRED, as LogicalTypes.md has it, and the
		// entry, the repeated group, has no null of its own: the shredder refuses a
		// null key or entry as it writes.
		kv := f.Type.Inner().Fields()
		key, err := inner(kv[0], parquet.Repetitions.Required, "key", elementSegment, kv[0].Name)
		if err != nil {
			return nil, err
		}
		value, err := inner(kv[1], opt, "value", elementSegment, kv[1].Name)
		if err != nil {
			return nil, err
		}
		entry, err := schema.NewGroupNode("key_value", parquet.Repetitions.Repeated, schema.FieldList{key, value},
			o.ids.of(slices.Concat(path, []string{elementSegment})))
		if err != nil {
			return nil, uerr.Wrap(err, uerr.KindInternal, "sink_parquet", "building %q", f.Name)
		}
		return schema.NewGroupNodeLogical(f.Name, opt, schema.FieldList{entry}, schema.MapLogicalType{},
			o.ids.of(path))
	}
	// An Array is written as a List is, as Polars writes one, its size in the
	// footer's Arrow schema (step 341).
	if f.Type.IsListLike() {
		el, err := inner(dtype.Field{Name: "element", Type: f.Type.Inner(), Nullable: true}, opt, "element",
			elementSegment)
		if err != nil {
			return nil, err
		}
		list, err := schema.NewGroupNode("list", parquet.Repetitions.Repeated, schema.FieldList{el}, -1)
		if err != nil {
			return nil, uerr.Wrap(err, uerr.KindInternal, "sink_parquet", "building %q", f.Name)
		}
		return schema.NewGroupNodeLogical(f.Name, opt,
			schema.FieldList{list}, schema.ListLogicalType{}, o.ids.of(path))
	}
	fields := make(schema.FieldList, 0, len(f.Type.Fields()))
	for _, fd := range f.Type.Fields() {
		n, err := inner(fd, opt, "field", fd.Name)
		if err != nil {
			return nil, err
		}
		fields = append(fields, n)
	}
	return schema.NewGroupNode(f.Name, opt, fields, o.ids.of(path))
}

// holdsEmptyStruct reports whether dt is a Struct of no fields or holds one, in a
// field or as a list's element.
func holdsEmptyStruct(dt dtype.DataType) bool {
	switch {
	case dt.ID() == dtype.TypeStruct:
		if len(dt.Fields()) == 0 {
			return true
		}
		for _, f := range dt.Fields() {
			if holdsEmptyStruct(f.Type) {
				return true
			}
		}
	case dt.IsListLike():
		return holdsEmptyStruct(dt.Inner())
	}
	return false
}

// parquetTimeUnit maps a ursus TimeUnit onto Parquet's three.
//
// Parquet has no SECOND resolution, and a unit it does not have must not reach the
// schema builder. dtype.Second is ursus's zero value, so `Datetime(Second, "")` is
// trivially constructible. This is the guard; the refusal below it is what the user
// sees instead.
func parquetTimeUnit(u dtype.TimeUnit) (schema.TimeUnitType, bool) {
	switch u {
	case dtype.Milli:
		return schema.TimeUnitMillis, true
	case dtype.Micro:
		return schema.TimeUnitMicros, true
	case dtype.Nano:
		return schema.TimeUnitNanos, true
	default:
		return schema.TimeUnitUnknown, false
	}
}

func secondUnitErr(f dtype.Field) error {
	return uerr.New(uerr.KindUnsupported, "sink_parquet",
		"cannot write column %q of type %s: Parquet has no second resolution",
		f.Name, f.Type).
		Hint("Parquet stores TIME and TIMESTAMP at milli, micro or nanosecond " +
			"resolution only").
		Hint("cast to a finer unit first, e.g. .Cast(ursus.Datetime(ursus.Milli, tz))")
}

func isSigned(d dtype.DataType) bool { return d.IsSignedInteger() }

// ursusTimeUnit is parquetTimeUnit's inverse. Parquet has no second resolution, so
// the mapping is total in this direction for every unit a file can legally carry.
func ursusTimeUnit(u schema.TimeUnitType) (dtype.TimeUnit, bool) {
	switch u {
	case schema.TimeUnitMillis:
		return dtype.Milli, true
	case schema.TimeUnitMicros:
		return dtype.Micro, true
	case schema.TimeUnitNanos:
		return dtype.Nano, true
	default:
		return dtype.Second, false
	}
}

// --- nested schema mapping ------------------------------------------------------

// fieldType maps ONE top-level Parquet field to an ursus type, as the footer's Arrow
// schema h refines it (withHint).
//
// It returns the type it managed to name, the file leaf columns the field is built
// from when it is readable, its shape when deepCol reads it, and — when it is not
// readable — the error explaining why, ready to be returned if a query ever asks for
// it.
//
// The leaves are a SLICE because a struct is the first shape that needs more than
// one: a flat column and a list each consume exactly one leaf, so until now a
// column index and a leaf index were interchangeable. They are not, and the reader
// used to rely on their agreeing.
//
// # Naming a type ursus cannot read is the point
//
// dtype already has List, Array and Struct: they were declared in step 1 and have
// never been produced by anything. Naming a nested column here costs little and
// buys two things. A user sees `tags: List(Int64)` in Schema() instead of an
// opaque refusal, so they know what is in their file. And the mapping is what any
// real nested support has to do first, so this is a down-payment rather than a
// placeholder.
//
// What it does NOT buy is the ability to read one. That is refused in Open, per
// column, and the message is the one toDataType has always produced.
func fieldType(sc *schema.Schema, n schema.Node, h arrowHint) (dtype.DataType, []int, *shape, error) {
	dt := withHint(nodeType(sc, n), h, true)

	// A LIST of a primitive in the standard layout is read by listCol, which owns its
	// level machine, from the ELEMENT's leaf, not the group's.
	if dt.IsListLike() {
		// Readable elements are the fixed-width types plus String and Binary. The
		// gate was IsFixedWidth alone, which excluded String — the most common
		// element type in real Parquet after the integers — because String has no
		// entry in bitWidths.
		//
		// The precise refusal for an element that still cannot be read comes from
		// newListElems, which knows which accumulators exist; this only has to
		// decide whether to hand the column a leaf.
		if leaf, ok := listElementLeaf(sc, n); ok && readableElem(dt.Inner()) {
			return dt, []int{leaf}, nil, nil
		}
	}

	// A STRUCT of flat fields is read by structCol: each field is an ordinary leaf, and
	// the only thing structCol adds is the struct's OWN validity, which none of the leaf
	// readers produce because nothing above them can be null.
	if dt.ID() == dtype.TypeStruct {
		if leaves, ok := structFieldLeaves(sc, n); ok {
			return dt, leaves, nil, nil
		}
	}

	// Any other nesting, at any depth, is read by deepCol (step 556), where its shape
	// is one deepCol reads.
	if dt.IsNested() {
		if sh, leaves, ok := deepShape(sc, n, dt); ok {
			return dt, leaves, sh, nil
		}
		return dt, nil, nil, unsupportedNode(n, refusalFor(n))
	}

	// Otherwise readable means exactly one thing: a primitive, not repeated,
	// sitting directly under the root, whose physical type maps.
	if n.Type() == schema.Primitive && n.RepetitionType() != parquet.Repetitions.Repeated {
		if leaf := sc.ColumnIndexByNode(n); leaf >= 0 {
			c := sc.Column(leaf)
			if _, err := leafType(c); err != nil {
				return dt, nil, nil, err // a physical type ursus has no mapping for
			}
			if c.MaxDefinitionLevel() <= 1 && c.MaxRepetitionLevel() == 0 {
				return dt, []int{leaf}, nil, nil
			}
		}
	}
	return dt, nil, nil, unsupportedNode(n, refusalFor(n))
}

// structFieldLeaves gives the leaf column index of every field of a struct, in
// order, or declines.
//
// It declines for a field that is not a plain primitive — a nested struct, a list, a
// repeated field — because structCol reads its fields through the ordinary leaf
// readers, which have no level machine. Declining here rather than failing later is
// what keeps the refusal a schema-time decision with a message that names the shape.
//
// A leaf's own MaxDefinitionLevel is NOT checked against 1 the way a top-level
// primitive's is: inside an optional group it is legitimately 2, and that extra
// level is precisely what carries the struct's presence.
func structFieldLeaves(sc *schema.Schema, n schema.Node) ([]int, bool) {
	g, ok := n.(*schema.GroupNode)
	if !ok || g.NumFields() == 0 {
		return nil, false
	}
	leaves := make([]int, g.NumFields())
	for i := range g.NumFields() {
		f := g.Field(i)
		if f.Type() != schema.Primitive ||
			f.RepetitionType() == parquet.Repetitions.Repeated {
			return nil, false
		}
		leaf := sc.ColumnIndexByNode(f)
		if leaf < 0 {
			return nil, false
		}
		if _, err := leafType(sc.Column(leaf)); err != nil {
			return nil, false // a physical type ursus has no mapping for
		}
		leaves[i] = leaf
	}
	return leaves, true
}

// readableElem reports whether a List element type has an accumulator.
//
// It mirrors newListElems and must stay in step with it: this decides whether the
// column gets a leaf, and that one decides whether the leaf can be decoded.
func readableElem(elem dtype.DataType) bool {
	switch elem.ID() {
	case dtype.TypeString, dtype.TypeBinary, dtype.TypeNull, dtype.TypeCategorical:
		return true
	}
	return elem.IsFixedWidth()
}

// listElementLeaf finds the leaf column a LIST's elements live in, for listCol.
//
// Only the standard three-level encoding is recognised: list -> repeated group ->
// element, a primitive that is not repeated. Every other layout of a list is read by
// deepCol (step 556).
func listElementLeaf(sc *schema.Schema, n schema.Node) (int, bool) {
	g, ok := n.(*schema.GroupNode)
	if !ok || g.NumFields() != 1 || n.RepetitionType() == parquet.Repetitions.Repeated {
		return -1, false
	}
	if _, list := g.LogicalType().(schema.ListLogicalType); !list {
		return -1, false
	}
	rep, ok := g.Field(0).(*schema.GroupNode)
	if !ok || rep.RepetitionType() != parquet.Repetitions.Repeated || twoLevel(rep) {
		return -1, false
	}
	el := rep.Field(0)
	if el.Type() != schema.Primitive || el.RepetitionType() == parquet.Repetitions.Repeated {
		return -1, false
	}
	leaf := sc.ColumnIndexByNode(el)
	return leaf, leaf >= 0
}

// refusalFor keeps the wording a user sees identical to what toDataType has
// always produced, so the diagnostic did not change — only when it appears.
func refusalFor(n schema.Node) string {
	if n.RepetitionType() == parquet.Repetitions.Repeated {
		return "repeated (list) columns are not supported"
	}
	if g, ok := n.(*schema.GroupNode); ok {
		switch g.LogicalType().(type) {
		case schema.ListLogicalType:
			return "repeated (list) columns are not supported"
		case schema.MapLogicalType:
			// A MAP reads since step 558; this one's layout or a type in it does not.
			return "map columns of this layout or type are not supported"
		}
	}
	return "nested (struct or map) columns are not supported"
}

// nodeType names a node's type and makes no judgement about readability.
//
// Recursive, and total: a shape it cannot name becomes Null rather than an error,
// because failing to name the INSIDE of a column is no reason to hide the column
// itself — the read is refused either way, and a user is better served by
// `Struct(age: Int64, city: Null)` than by nothing at all.
func nodeType(sc *schema.Schema, n schema.Node) dtype.DataType {
	if n.Type() == schema.Primitive {
		leaf := sc.ColumnIndexByNode(n)
		if leaf < 0 {
			return dtype.Null
		}
		dt, err := leafType(sc.Column(leaf))
		if err != nil {
			return dtype.Null
		}
		// A repeated primitive is a list of scalars with no wrapper group — legal
		// Parquet. The test is the node's OWN repetition, not its max repetition
		// level: an element inside a LIST group inherits a level above zero from
		// its parent, and wrapping there would give List(List(T)).
		if n.RepetitionType() == parquet.Repetitions.Repeated {
			return dtype.List(dt)
		}
		return dt
	}

	g, ok := n.(*schema.GroupNode)
	if !ok {
		return dtype.Null
	}
	var dt dtype.DataType
	switch g.LogicalType().(type) {
	case schema.ListLogicalType:
		dt = dtype.List(dtype.Null)
		if el, ok := listElement(sc, g); ok {
			dt = dtype.List(el)
		}
	case schema.MapLogicalType:
		// Arrow represents a MAP as a list of key/value structs, and so does this.
		dt = dtype.List(dtype.Null)
		if kv, ok := mapEntry(sc, g); ok {
			dt = dtype.List(kv)
		}
	default:
		dt = structType(sc, g)
	}
	// A repeated group outside a LIST is a list of its own type, as a repeated
	// primitive is (step 556): it was named the Struct alone, one row for many.
	if g.RepetitionType() == parquet.Repetitions.Repeated {
		return dtype.List(dt)
	}
	return dt
}

// structType maps a group's fields, naming what it can.
//
// An inner field this cannot name becomes Null rather than aborting: failing to
// name the inside of a column is no reason to hide the column, and the read is
// refused either way.
func structType(sc *schema.Schema, g *schema.GroupNode) dtype.DataType {
	fields := make([]dtype.Field, g.NumFields())
	for i := range g.NumFields() {
		f := g.Field(i)
		// Nullable, ALWAYS, whatever the file says. data.NewStruct builds every field
		// nullable — a field of a null struct row has no value either — so a type
		// declaring a REQUIRED field disagreed with every column it described, and
		// reading one raised ErrInternal (audit.md §5, I13). A field that is required
		// in the file simply never holds a null, which a nullable field allows.
		fields[i] = dtype.Field{
			Name:     f.Name(),
			Type:     nodeType(sc, f),
			Nullable: true,
		}
	}
	return dtype.Struct(fields...)
}

// listElement unwraps list -> repeated group -> element, returning the element
// type; or, in a legacy two-level layout (twoLevel), the repeated field itself, a
// primitive or a Struct (step 556). ok is false for any other shape.
func listElement(sc *schema.Schema, g *schema.GroupNode) (dtype.DataType, bool) {
	if g.NumFields() != 1 {
		return dtype.Null, false
	}
	r := g.Field(0)
	if !twoLevel(r) {
		return nodeType(sc, r.(*schema.GroupNode).Field(0)), true
	}
	if rg, ok := r.(*schema.GroupNode); ok {
		return structType(sc, rg), true
	}
	leaf := sc.ColumnIndexByNode(r)
	if leaf < 0 {
		return dtype.Null, true
	}
	dt, err := leafType(sc.Column(leaf))
	if err != nil {
		return dtype.Null, true
	}
	return dt, true
}

// mapEntry unwraps map -> repeated key_value -> {key, value} into a Struct, the
// element of the List a MAP reads as (step 558). A key_value group of the key alone,
// which LogicalTypes.md allows, is not named, and its map not read.
func mapEntry(sc *schema.Schema, g *schema.GroupNode) (dtype.DataType, bool) {
	if g.NumFields() != 1 {
		return dtype.Null, false
	}
	kv, ok := g.Field(0).(*schema.GroupNode)
	if !ok || kv.NumFields() != 2 {
		return dtype.Null, false
	}
	return structType(sc, kv), true
}

// unsupportedNode is unsupportedColumn for a node that may not be a leaf, so it
// cannot take a *schema.Column. The message and hint match what a flat refusal
// has always produced.
func unsupportedNode(n schema.Node, msg string) error {
	return uerr.New(uerr.KindUnsupported, "scan_parquet", "%s", msg).
		Hint("column path is %q", n.Path())
}
