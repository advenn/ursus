package parquet

import (
	"bytes"
	"encoding/base64"
	"slices"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/ipc"
	"github.com/apache/arrow-go/v18/parquet/metadata"

	"github.com/advenn/ursus/dtype"
	"github.com/advenn/ursus/internal/arrowmeta"
	"github.com/advenn/ursus/internal/arrowout"
	"github.com/advenn/ursus/internal/uerr"
)

// An Array in Parquet (step 341).
//
// Parquet has no fixed-size list: Polars and PyArrow write an Array as a LIST, and
// say what it was in the footer, under "ARROW:schema", the Arrow schema of the file
// as an IPC stream of no batch, in base64. They read it back as an Array from there,
// and so does ursus: a top-level LIST that schema calls a FixedSizeList is an Array
// of its size, each of its rows checked to have it as it is read (listCol.closeRow).
// ursus writes the key when a column is an Array, so Polars reads one back as it
// wrote it, and leaves every other file's footer as it was.
//
// The key is read here, not by an IPC reader (step 510). The footer is the file's,
// and a file's to forge, and a flatbuffer's offsets and lengths are its claims, which
// flatbuffers has no verifier in Go to check. So the schema is walked by arrowmeta,
// every offset and length checked against its bytes, and a count they cannot hold
// refused (step 519, which moved step 510's walk there for the IPC readers too), for
// the two facts wanted of each field: a FixedSizeList's size, and whether it is a
// dictionary of text.
//
// A FixedSizeList is seen at any depth since step 556, inside a List or a Struct, as
// nested columns are read at any depth; a dictionary of text only at the top, as
// before: a Categorical inside a nested column is written as its text and read so.

// arrowSchemaKey is the footer key Arrow's writers keep their schema under.
const arrowSchemaKey = "ARROW:schema"

// arrowHint is what the footer's Arrow schema says of one field that its Parquet type
// cannot: size is a FixedSizeList's size, categorical for a dictionary of text, and 0
// for neither; kids are the same of its children, in order (step 556).
type arrowHint struct {
	typ  arrowmeta.Type
	size int
	name string
	kids []arrowHint
}

// arraysOf is the hint of each top-level column of the footer's Arrow schema, by
// name; nil without one. A schema that does not decode is passed over: the Parquet
// types stand.
func arraysOf(kv metadata.KeyValueMetadata) map[string]arrowHint {
	v := kv.FindValue(arrowSchemaKey)
	if v == nil {
		return nil
	}
	raw, err := base64.StdEncoding.DecodeString(*v)
	if err != nil {
		if raw, err = base64.RawStdEncoding.DecodeString(*v); err != nil {
			return nil
		}
	}
	out, _ := hintsOf(raw)
	return out
}

// hintsOf is arraysOf's answer for raw, the Arrow schema's bytes, an IPC stream whose
// first message is the schema: ok is false where arrowmeta refuses them.
func hintsOf(raw []byte) (_ map[string]arrowHint, ok bool) {
	fields, err := arrowmeta.SchemaFields(raw)
	if err != nil {
		return nil, false
	}
	out := make(map[string]arrowHint, len(fields))
	for _, f := range fields {
		out[f.Name] = hintOf(f)
	}
	return out, true
}

func hintOf(f arrowmeta.Field) arrowHint {
	h := arrowHint{typ: f.Type, name: f.Name}
	switch {
	case f.Type == arrowmeta.TypeFixedSizeList:
		h.size = int(f.ListSize)
	case f.Dictionary && (f.Type == arrowmeta.TypeUtf8 || f.Type == arrowmeta.TypeLargeUtf8 ||
		f.Type == arrowmeta.TypeUtf8View):
		h.size = categorical
	}
	if len(f.Children) > 0 {
		h.kids = make([]arrowHint, len(f.Children))
		for i, c := range f.Children {
			h.kids[i] = hintOf(c)
		}
	}
	return h
}

// sizesOf is the size of each top-level column the footer's Arrow schema in raw calls
// a FixedSizeList, by name, and categorical for each it calls a dictionary of text, a
// Categorical (step 352); ok is false where arrowmeta refuses the bytes.
func sizesOf(raw []byte) (_ map[string]int, ok bool) {
	hints, ok := hintsOf(raw)
	if !ok {
		return nil, false
	}
	var out map[string]int
	for name, h := range hints {
		if h.size != 0 {
			if out == nil {
				out = make(map[string]int)
			}
			out[name] = h.size
		}
	}
	return out, true
}

// categorical marks, in an arrowHint, a column the footer calls a dictionary of text.
const categorical = -1

// withHint is dt as the footer's Arrow schema h has it: a List it calls a
// FixedSizeList an Array of its size, at any depth (step 556), and, at the top only, a
// String it calls a dictionary of text a Categorical. A child is followed only where
// the Arrow field is of dt's kind and, in a Struct, of its fields' names: a schema
// that disagrees with the Parquet types is passed over there, and they stand.
func withHint(dt dtype.DataType, h arrowHint, top bool) dtype.DataType {
	switch {
	case dt.ID() == dtype.TypeString && top && h.size == categorical:
		return dtype.Categorical
	case dt.ID() == dtype.TypeList:
		inner := dt.Inner()
		switch h.typ {
		// A Map's one child is its entries, the Struct of its key and value (step 558).
		case arrowmeta.TypeList, arrowmeta.TypeLargeList, arrowmeta.TypeFixedSizeList,
			arrowmeta.TypeListView, arrowmeta.TypeLargeListView, arrowmeta.TypeMap:
			if len(h.kids) == 1 {
				inner = withHint(inner, h.kids[0], false)
			}
		}
		if h.typ == arrowmeta.TypeFixedSizeList && h.size > 0 {
			return dtype.Array(inner, h.size)
		}
		return dtype.List(inner)
	case dt.ID() == dtype.TypeStruct && h.typ == arrowmeta.TypeStruct:
		fs := dt.Fields()
		if len(h.kids) != len(fs) {
			return dt
		}
		out := make([]dtype.Field, len(fs))
		for i, f := range fs {
			if h.kids[i].name != f.Name {
				return dt
			}
			f.Type = withHint(f.Type, h.kids[i], false)
			out[i] = f
		}
		return dtype.Struct(out...)
	}
	return dt
}

// hasArray reports whether s holds an Array at any depth, or a Categorical at its top
// level, which the footer's Arrow schema names. A Categorical inside a nested column
// alone writes none, as before step 556: it is written as its text.
func hasArray(s *dtype.Schema) bool {
	for _, f := range s.All() {
		if f.Type.ID() == dtype.TypeCategorical || holdsArray(f.Type) {
			return true
		}
	}
	return false
}

// holdsArray reports whether dt is an Array or holds one, in a field or as an
// element.
func holdsArray(dt dtype.DataType) bool {
	switch {
	case dt.ID() == dtype.TypeArray:
		return true
	case dt.IsListLike():
		return holdsArray(dt.Inner())
	case dt.ID() == dtype.TypeStruct:
		for _, f := range dt.Fields() {
			if holdsArray(f.Type) {
				return true
			}
		}
	}
	return false
}

// arrowSchemaValue is s's Arrow schema as Arrow's writers keep it in a footer, each
// List that maps names an Arrow Map, as the file holds it (step 558).
func arrowSchemaValue(s *dtype.Schema, maps mapPaths) (string, error) {
	as, err := arrowout.Schema(s)
	if err != nil {
		return "", err
	}
	if len(maps) > 0 {
		fields := as.Fields()
		for i := range fields {
			fields[i].Type = asMaps(fields[i].Type, []string{fields[i].Name}, maps)
		}
		as = arrow.NewSchema(fields, nil)
	}
	var b bytes.Buffer
	w := ipc.NewWriter(&b, ipc.WithSchema(as))
	if err := w.Close(); err != nil {
		return "", uerr.Wrap(err, uerr.KindInternal, "sink_parquet", "writing the Arrow schema")
	}
	return base64.StdEncoding.EncodeToString(b.Bytes()), nil
}

// asMaps is t, the Arrow type arrowout gives the column or field at path, with each
// List that maps names, at any depth, the Arrow Map of its Struct's key and value.
// writeMaps checked each is a List of a Struct of two fields.
func asMaps(t arrow.DataType, path []string, maps mapPaths) arrow.DataType {
	switch t := t.(type) {
	case *arrow.ListType:
		e := t.ElemField()
		e.Type = asMaps(e.Type, slices.Concat(path, []string{elementSegment}), maps)
		if st, ok := e.Type.(*arrow.StructType); ok && maps.has(path) {
			key, value := st.Field(0), st.Field(1)
			key.Nullable = false
			return arrow.MapOfFields(key, value)
		}
		return arrow.ListOfField(e)
	case *arrow.FixedSizeListType:
		e := t.ElemField()
		e.Type = asMaps(e.Type, slices.Concat(path, []string{elementSegment}), maps)
		return arrow.FixedSizeListOfField(t.Len(), e)
	case *arrow.StructType:
		fs := t.Fields()
		for i := range fs {
			fs[i].Type = asMaps(fs[i].Type, slices.Concat(path, []string{fs[i].Name}), maps)
		}
		return arrow.StructOf(fs...)
	}
	return t
}
