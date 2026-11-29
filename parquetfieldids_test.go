package ursus_test

// Step 555, P3 of context_files/v0.9-scope.md: Parquet field IDs, written and read.
// IDs drawn from seeds are written for paths of a generated frame and held to
// ursus's reading of them and to arrow-go's reading of every schema node; a file
// arrow-go writes, nested and in both list layouts, is read as it was written.

import (
	"bytes"
	"errors"
	"fmt"
	"math/rand/v2"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	arrowpq "github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/file"
	"github.com/apache/arrow-go/v18/parquet/schema"

	"github.com/advenn/ursus"
	"github.com/advenn/ursus/dtype"
)

// framePaths is every path a field ID can name in s: each column, each field of a
// Struct and the element of a List or an Array, in the schema's order.
func framePaths(s *ursus.Schema) [][]string {
	var out [][]string
	var walk func(t dtype.DataType, path []string)
	walk = func(t dtype.DataType, path []string) {
		out = append(out, path)
		switch {
		case t.IsListLike():
			walk(t.Inner(), slices.Concat(path, []string{"element"}))
		case t.ID() == dtype.TypeStruct:
			for _, f := range t.Fields() {
				walk(f.Type, slices.Concat(path, []string{f.Name}))
			}
		}
	}
	for i := range s.Len() {
		f := s.Field(i)
		walk(f.Type, []string{f.Name})
	}
	return out
}

// nodeIDs is the field ID of every node of the Parquet file at path, as arrow-go
// reads its schema, by its path as ParquetFieldID writes one; a LIST's repeated group
// is its list's path and "list", so an ID on it is seen too.
func nodeIDs(t *testing.T, path string) map[string]int32 {
	t.Helper()
	ids := map[string]int32{}
	var walk func(n schema.Node, p []string)
	walk = func(n schema.Node, p []string) {
		ids[strings.Join(p, ".")] = n.FieldID()
		g, ok := n.(*schema.GroupNode)
		if !ok {
			return
		}
		if _, list := g.LogicalType().(schema.ListLogicalType); list {
			rep := g.Field(0)
			ids[strings.Join(slices.Concat(p, []string{"list"}), ".")] = rep.FieldID()
			if rg, ok := rep.(*schema.GroupNode); ok {
				walk(rg.Field(0), slices.Concat(p, []string{"element"}))
			}
			return
		}
		for i := range g.NumFields() {
			walk(g.Field(i), slices.Concat(p, []string{g.Field(i).Name()}))
		}
	}
	root := footerOf(t, path).Schema.Root()
	for i := range root.NumFields() {
		walk(root.Field(i), []string{root.Field(i).Name()})
	}
	return ids
}

// idsOf is a field ID drawn from seed for about two paths in three of paths, each
// ID distinct.
func idsOf(seed uint64, paths [][]string) []ursus.ParquetFieldID {
	r := rand.New(rand.NewPCG(seed, seed^0x555))
	used := map[int32]bool{}
	var out []ursus.ParquetFieldID
	for _, p := range paths {
		if r.IntN(3) == 0 {
			continue
		}
		id := r.Int32N(1 << 20)
		for used[id] {
			id = r.Int32N(1 << 20)
		}
		used[id] = true
		out = append(out, ursus.ParquetFieldID{Path: p, ID: id})
	}
	return out
}

// TestParquetFieldIDsRoundTrip: field IDs drawn from seeds for paths of a generated
// frame, columns, a Struct's fields and a List's element among them, are written
// where asked and nowhere else, as arrow-go reads every node of the file; ursus
// reads them back in the schema's order, and the frame reads back as written.
func TestParquetFieldIDsRoundTrip(t *testing.T) {
	ctx := t.Context()
	lf := writeOptsFrame(555, 1_000)
	want, err := lf.Collect(ctx)
	if err != nil {
		t.Fatal(err)
	}
	paths := framePaths(want.Schema())
	for seed := range uint64(5) {
		ids := idsOf(seed, paths)
		path := filepath.Join(t.TempDir(), "ids.parquet")
		if err := lf.SinkParquet(ctx, path, ursus.WithParquetFieldIDs(ids...)); err != nil {
			t.Fatalf("seed %d: %v", seed, err)
		}
		readBack(t, path, want, fmt.Sprint("seed ", seed))

		got, err := ursus.ParquetFieldIDs(ctx, path)
		if err != nil {
			t.Fatal(err)
		}
		if !slices.EqualFunc(got, ids, func(a, b ursus.ParquetFieldID) bool {
			return a.ID == b.ID && slices.Equal(a.Path, b.Path)
		}) {
			t.Errorf("seed %d: read back %v, written %v", seed, got, ids)
		}

		asked := map[string]int32{}
		for _, id := range ids {
			asked[strings.Join(id.Path, ".")] = id.ID
		}
		// A node asked for holds its ID; any other holds none, a negative one.
		for p, id := range nodeIDs(t, path) {
			if expect, ok := asked[p]; ok && id != expect || !ok && id >= 0 {
				t.Errorf("seed %d: arrow-go reads node %s's field ID as %d", seed, p, id)
			}
		}
	}
}

// TestParquetFieldIDsOfAnotherWritersFile: a file arrow-go writes, of a flat column,
// a Struct, a List in the standard three-level layout and a List in the two-level
// one, with field IDs drawn from a seed on some nodes, the repeated group of the
// three-level List among them, is read as those IDs in the schema's order, a List's
// element at "element" and its repeated group's not reported.
func TestParquetFieldIDsOfAnotherWritersFile(t *testing.T) {
	ctx := t.Context()
	r := rand.New(rand.NewPCG(5551, 5551^0x555))
	var expect []ursus.ParquetFieldID
	id := func(path ...string) int32 {
		v := r.Int32N(1<<16) + int32(len(expect))<<16 // distinct
		if path != nil {
			expect = append(expect, ursus.ParquetFieldID{Path: path, ID: v})
		}
		return v
	}
	must := func(n schema.Node, err error) schema.Node {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
		return n
	}
	opt := arrowpq.Repetitions.Optional
	a := must(schema.NewPrimitiveNode("a", opt, arrowpq.Types.Int64, id("a"), -1))
	sid := id("s")
	x := must(schema.NewPrimitiveNode("x", opt, arrowpq.Types.Int32, id("s", "x"), -1))
	y := must(schema.NewPrimitiveNode("y", opt, arrowpq.Types.ByteArray, -1, -1))
	s := must(schema.NewGroupNode("s", opt, schema.FieldList{x, y}, sid))
	lid := id("l")
	el := must(schema.NewPrimitiveNode("element", opt, arrowpq.Types.Int64, id("l", "element"), -1))
	rep := must(schema.NewGroupNode("list", arrowpq.Repetitions.Repeated, schema.FieldList{el}, id()))
	l := must(schema.NewGroupNodeLogical("l", opt, schema.FieldList{rep}, schema.ListLogicalType{}, lid))
	oid := id("old")
	arr := must(schema.NewPrimitiveNode("array", arrowpq.Repetitions.Repeated, arrowpq.Types.Int32,
		id("old", "element"), -1))
	old := must(schema.NewGroupNodeLogical("old", opt, schema.FieldList{arr}, schema.ListLogicalType{}, oid))
	b := must(schema.NewPrimitiveNode("b", opt, arrowpq.Types.Boolean, -1, -1))
	root, err := schema.NewGroupNode("schema", arrowpq.Repetitions.Required, schema.FieldList{a, s, l, old, b}, -1)
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "arrowgo.parquet")
	f, err := os.Create(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := file.NewParquetWriter(f, root).Close(); err != nil {
		t.Fatal(err)
	}
	got, err := ursus.ParquetFieldIDs(ctx, path)
	if err != nil {
		t.Fatal(err)
	}
	if !slices.EqualFunc(got, expect, func(a, b ursus.ParquetFieldID) bool {
		return a.ID == b.ID && slices.Equal(a.Path, b.Path)
	}) {
		t.Errorf("read %v, written %v", got, expect)
	}
}

// TestParquetFieldIDsAreRefused: an ID that is negative, given twice, or for a path
// given twice; and a path the frame does not have: an unknown column or Struct field,
// "element" of a column that is not a List, a path past a leaf, an empty path. Each
// is refused before the query runs, and nothing is written.
func TestParquetFieldIDsAreRefused(t *testing.T) {
	ctx := t.Context()
	lf := writeOptsFrame(5552, 100)
	type fid = ursus.ParquetFieldID
	for _, c := range []struct {
		what string
		is   error
		ids  []fid
	}{
		{"a negative ID", ursus.ErrValue, []fid{{Path: []string{"i64"}, ID: -2}}},
		{"an ID given twice", ursus.ErrValue, []fid{{Path: []string{"i64"}, ID: 4}, {Path: []string{"s"}, ID: 4}}},
		{"a path given twice", ursus.ErrValue, []fid{{Path: []string{"s"}, ID: 4}, {Path: []string{"s"}, ID: 5}}},
		{"an unknown column", ursus.ErrSchema, []fid{{Path: []string{"nope"}, ID: 1}}},
		{"an unknown Struct field", ursus.ErrSchema, []fid{{Path: []string{"st", "z"}, ID: 1}}},
		{"the element of a String", ursus.ErrSchema, []fid{{Path: []string{"s", "element"}, ID: 1}}},
		{"a path past a leaf", ursus.ErrSchema, []fid{{Path: []string{"lst", "element", "x"}, ID: 1}}},
		{"an empty path", ursus.ErrSchema, []fid{{ID: 1}}},
	} {
		path := filepath.Join(t.TempDir(), "refused.parquet")
		err := lf.SinkParquet(ctx, path, ursus.WithParquetFieldIDs(c.ids...))
		if !errors.Is(err, c.is) {
			t.Errorf("%s: %v, not a refusal of the kind %v", c.what, err, c.is)
		}
		if _, statErr := os.Stat(path); !errors.Is(statErr, os.ErrNotExist) {
			t.Errorf("%s: refused, and a file written: %v", c.what, statErr)
		}
	}
}

// TestParquetFieldIDsNoneAskedWritesNone: with no ID asked for, the file holds none,
// ParquetFieldIDs reads none, and an empty WithParquetFieldIDs writes the same bytes
// as no option.
func TestParquetFieldIDsNoneAskedWritesNone(t *testing.T) {
	ctx := t.Context()
	lf := writeOptsFrame(5553, 500)
	dir := t.TempDir()
	plain, empty := filepath.Join(dir, "plain.parquet"), filepath.Join(dir, "empty.parquet")
	if err := lf.SinkParquet(ctx, plain); err != nil {
		t.Fatal(err)
	}
	if err := lf.SinkParquet(ctx, empty, ursus.WithParquetFieldIDs()); err != nil {
		t.Fatal(err)
	}
	a, err := os.ReadFile(plain)
	if err != nil {
		t.Fatal(err)
	}
	b, err := os.ReadFile(empty)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(a, b) {
		t.Error("an empty WithParquetFieldIDs wrote another file than no option")
	}
	if got, err := ursus.ParquetFieldIDs(ctx, plain); err != nil || len(got) != 0 {
		t.Errorf("a file of no IDs: %v, %v", got, err)
	}
	for p, id := range nodeIDs(t, plain) {
		if id >= 0 {
			t.Errorf("node %s holds field ID %d", p, id)
		}
	}
}
