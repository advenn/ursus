package parquet

import (
	"slices"
	"strings"

	"github.com/advenn/ursus/dtype"
	"github.com/advenn/ursus/internal/uerr"
)

// Maps (step 558, P2 of context_files/v0.9-scope.md).
//
// ursus has no Map type. A Parquet MAP reads as a List of Structs of its key and its
// value, as Polars reads one (deep.go), and a List of Structs is written as a list of
// structs unless WithParquetMap names it: then it is written as a MAP, the
// annotation Apache Iceberg, Spark and Hive write a map as and read one by. Each is
// read back as the List it was.

// mapPaths is the Lists written as a MAP, by path (pathKey).
type mapPaths map[string]bool

func (m mapPaths) has(path []string) bool { return m[pathKey(path)] }

// writeMaps checks the paths WithParquetMap gave against schema s and indexes them:
// each names a column or a field nested in one, as a field ID's path does, of a List
// whose element is a Struct of two fields named key and value, as LogicalTypes.md
// names a MAP's, the key not nested; and none is given twice.
func writeMaps(s *dtype.Schema, paths [][]string) (mapPaths, error) {
	if len(paths) == 0 {
		return nil, nil
	}
	out := make(mapPaths, len(paths))
	for _, p := range paths {
		name := strings.Join(p, ".")
		t, ok := typeAt(s, p)
		if !ok {
			return nil, uerr.New(uerr.KindSchema, "sink_parquet", "no column or nested field %q to write as a map",
				name).
				Hint("a path is a column's name, then a Struct field's name or \"element\" for a List's element")
		}
		var kv []dtype.Field
		if t.ID() == dtype.TypeList && t.Inner().ID() == dtype.TypeStruct {
			kv = t.Inner().Fields()
		}
		if len(kv) != 2 || kv[0].Name != "key" || kv[1].Name != "value" {
			return nil, uerr.New(uerr.KindSchema, "sink_parquet",
				"cannot write %q, of type %s, as a Parquet map: a map is a List of Structs of the fields key and value",
				name, t).
				Hint("a Parquet MAP names its fields key and value, and a MAP read back is a List of such Structs")
		}
		if kv[0].Type.IsNested() {
			return nil, uerr.New(uerr.KindUnsupported, "sink_parquet",
				"cannot write %q as a Parquet map: its key is of type %s", name, kv[0].Type).
				Hint("a map's key is written as a primitive: a number, a string, a date or another flat type")
		}
		k := pathKey(p)
		if out[k] {
			return nil, uerr.New(uerr.KindValue, "sink_parquet", "%q is named as a map twice", name)
		}
		out[k] = true
	}
	return out, nil
}

// typeAt is the type of the column of s or the field nested in one that path names:
// a column's name, then a Struct field's name or "element" for a List's or an Array's
// element. ok is false where it names none.
func typeAt(s *dtype.Schema, path []string) (dtype.DataType, bool) {
	if len(path) == 0 {
		return dtype.Null, false
	}
	i := s.IndexOf(path[0])
	if i < 0 {
		return dtype.Null, false
	}
	t := s.Field(i).Type
	for _, seg := range path[1:] {
		switch {
		case t.IsListLike() && seg == elementSegment:
			t = t.Inner()
		case t.ID() == dtype.TypeStruct:
			k := slices.IndexFunc(t.Fields(), func(f dtype.Field) bool { return f.Name == seg })
			if k < 0 {
				return dtype.Null, false
			}
			t = t.Fields()[k].Type
		default:
			return dtype.Null, false
		}
	}
	return t, true
}
