package parquet

import (
	"context"
	"slices"
	"strings"

	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/schema"

	"github.com/advenn/ursus/dtype"
	"github.com/advenn/ursus/internal/uerr"
)

// FieldID is a Parquet field ID and the path of the column or nested field it is the
// ID of (step 555): the column's name, then a Struct field's name, or "element" for a
// List's or an Array's element.
type FieldID struct {
	Path []string
	ID   int32
}

// elementSegment is a List's or an Array's element in a FieldID's path.
const elementSegment = "element"

// FieldIDs is the field IDs of the source's first file's schema, each node that has
// one, in the schema's order, read as a scan reads a footer: walked before it is
// decoded, a panic its corruption.
func (s *Source) FieldIDs(ctx context.Context) (ids []FieldID, err error) {
	if len(s.opens) == 0 {
		return nil, uerr.New(uerr.KindIO, "read_parquet_field_ids", "no file to read: %s", s.desc)
	}
	defer func() {
		if v := recover(); v != nil {
			ids, err = nil, corrupt(v, s.partName(0))
		}
	}()
	r, closer, err := s.openFile(ctx, 0, pages)
	if err != nil {
		return nil, err
	}
	defer closer()
	return fieldIDsOf(r.MetaData().Schema.Root()), nil
}

// fieldIDsOf is the field IDs below root. A LIST-annotated group's element is the one
// field of its repeated group, in the standard three-level layout, or the repeated
// node itself in the two-level one (twoLevel); its path segment is "element", and the
// repeated group between holds no ID ursus reports. A repeated group outside a LIST
// is a list of itself, so its fields are its element's (step 556). Any other group's
// children are named by their names.
func fieldIDsOf(root *schema.GroupNode) []FieldID {
	var out []FieldID
	// element is whether n is a list's element, a two-level list's repeated node.
	var walk func(n schema.Node, path []string, element bool)
	walk = func(n schema.Node, path []string, element bool) {
		if id := n.FieldID(); id >= 0 {
			out = append(out, FieldID{Path: path, ID: id})
		}
		g, ok := n.(*schema.GroupNode)
		if !ok {
			return
		}
		if isListGroup(g) && g.NumFields() == 1 {
			el, two := g.Field(0), true
			if rg, ok := el.(*schema.GroupNode); ok && !twoLevel(rg) {
				el, two = rg.Field(0), false
			}
			walk(el, slices.Concat(path, []string{elementSegment}), two)
			return
		}
		if g.RepetitionType() == parquet.Repetitions.Repeated && !element {
			path = slices.Concat(path, []string{elementSegment})
		}
		for i := range g.NumFields() {
			c := g.Field(i)
			walk(c, slices.Concat(path, []string{c.Name()}), false)
		}
	}
	for i := range root.NumFields() {
		c := root.Field(i)
		walk(c, []string{c.Name()}, false)
	}
	return out
}

// isListGroup reports whether g is annotated LIST, by its logical type or its
// converted one.
func isListGroup(g *schema.GroupNode) bool {
	if _, ok := g.LogicalType().(schema.ListLogicalType); ok {
		return true
	}
	return g.ConvertedType() == schema.ConvertedTypes.List
}

// fieldIDs is the IDs to write, by path (pathKey).
type fieldIDs map[string]int32

func pathKey(path []string) string { return strings.Join(path, "\x00") }

// of is the ID of path, or -1, Parquet's none.
func (ids fieldIDs) of(path []string) int32 {
	if id, ok := ids[pathKey(path)]; ok {
		return id
	}
	return -1
}

// writeIDs checks ids against schema s and indexes them: each path names a column
// or a field nested in one, each ID is not negative, and no path and no ID is given
// twice, as Iceberg needs each ID once in a schema.
func writeIDs(s *dtype.Schema, ids []FieldID) (fieldIDs, error) {
	if len(ids) == 0 {
		return nil, nil
	}
	out := make(fieldIDs, len(ids))
	owner := make(map[int32][]string, len(ids))
	for _, f := range ids {
		name := strings.Join(f.Path, ".")
		if f.ID < 0 {
			return nil, uerr.New(uerr.KindValue, "sink_parquet",
				"field ID %d for %q is negative", f.ID, name)
		}
		if !hasPath(s, f.Path) {
			return nil, uerr.New(uerr.KindSchema, "sink_parquet",
				"no column or nested field %q to give field ID %d", name, f.ID).
				Hint("a path is a column's name, then a Struct field's name or \"element\" for a List's element")
		}
		k := pathKey(f.Path)
		if _, dup := out[k]; dup {
			return nil, uerr.New(uerr.KindValue, "sink_parquet", "%q is given two field IDs", name)
		}
		if p, dup := owner[f.ID]; dup {
			return nil, uerr.New(uerr.KindValue, "sink_parquet",
				"field ID %d is given to both %q and %q", f.ID, strings.Join(p, "."), name)
		}
		out[k] = f.ID
		owner[f.ID] = f.Path
	}
	return out, nil
}

// hasPath reports whether path names a column of s or a field nested in one.
func hasPath(s *dtype.Schema, path []string) bool {
	if len(path) == 0 {
		return false
	}
	i := s.IndexOf(path[0])
	if i < 0 {
		return false
	}
	t := s.Field(i).Type
	for _, seg := range path[1:] {
		switch {
		case t.IsListLike() && seg == elementSegment:
			t = t.Inner()
		case t.ID() == dtype.TypeStruct:
			k := slices.IndexFunc(t.Fields(), func(f dtype.Field) bool { return f.Name == seg })
			if k < 0 {
				return false
			}
			t = t.Fields()[k].Type
		default:
			return false
		}
	}
	return true
}
