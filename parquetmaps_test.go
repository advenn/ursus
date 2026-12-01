package ursus_test

// Step 558, P2 of context_files/v0.9-scope.md: Parquet maps, written with
// WithParquetMap and read back, from frames built here; the parquetmap oracle group
// holds the maps pyarrow writes and Polars reads (oracle_parquetmap_test.go).

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"testing"

	arrowpq "github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/file"
	"github.com/apache/arrow-go/v18/parquet/schema"

	"github.com/advenn/ursus"
	"github.com/advenn/ursus/dtype"
	"github.com/advenn/ursus/internal/bitmap"
	"github.com/advenn/ursus/internal/data"
	"github.com/advenn/ursus/ursustest"
)

// mapColumn is a List of Structs of a String key and an Int64 value, the fields named
// keyName and valueName, in four rows: two entries, the second's value null; none; a
// null map; one entry. keyOK and entryOK are the validity of the three entries' keys
// and of the entries themselves.
func mapColumn(name, keyName, valueName string, keyOK, entryOK bitmap.View) *ursus.Column {
	keys := data.NewString(keyName, []string{"a", "b", "c"}, keyOK)
	vals := data.NewFixed(valueName, dtype.Int64, []int64{1, 0, 3}, validity(true, false, true))
	entries := data.NewStruct("element", []*ursus.Column{keys, vals}, entryOK)
	return data.NewList(name, []int32{0, 2, 2, 2, 3}, entries, validity(true, true, false, true))
}

// mapsFrame is a map, a List of maps and a Struct holding a map, four rows each, and
// the paths WithParquetMap names them by.
func mapsFrame() (*ursus.LazyFrame, [][]string) {
	ok := validity(true, true, true)
	m := mapColumn("m", "key", "value", ok, ok)
	// Four maps, the shape of mapColumn's rows, in lists of two, none, null and two.
	inner := data.NewList("element", []int32{0, 2, 2, 2, 3}, data.NewStruct("element", []*ursus.Column{
		data.NewString("key", []string{"x", "y", "z"}, ok),
		data.NewFixed("value", dtype.Int64, []int64{7, 8, 9}, validity(false, true, true)),
	}, ok), validity(true, true, false, true))
	lm := data.NewList("lm", []int32{0, 2, 2, 2, 4}, inner, validity(true, true, false, true))
	sm := data.NewStruct("sm", []*ursus.Column{
		mapColumn("x", "key", "value", ok, ok),
		data.NewFixed("y", dtype.Int32, []int32{1, 2, 3, 4}, bitmap.AllSet(4)),
	}, bitmap.AllSet(4))
	return ursus.Frame(m, lm, sm), [][]string{{"m"}, {"lm", "element"}, {"sm", "x"}}
}

// TestParquetMapRoundTrip: a map, a List of maps and a Struct holding a map, with a
// null value, an empty map and a null one, written with WithParquetMap for each, are
// MAPs in the file; written without it the same columns are LISTs, as before; either
// file reads back as the frame written.
func TestParquetMapRoundTrip(t *testing.T) {
	ctx := t.Context()
	lf, paths := mapsFrame()
	want, err := lf.Collect(ctx)
	if err != nil {
		t.Fatal(err)
	}
	for _, asMaps := range []bool{false, true} {
		var opts []ursus.ParquetSinkOption
		if asMaps {
			opts = mapOptions(paths)
		}
		var b bytes.Buffer
		if err := lf.WriteParquet(ctx, &b, opts...); err != nil {
			t.Fatalf("maps %v: %v", asMaps, err)
		}
		if asMaps {
			mapsAreMaps(t, b.Bytes(), paths)
		} else {
			r, err := file.NewParquetReader(bytes.NewReader(b.Bytes()))
			if err != nil {
				t.Fatal(err)
			}
			for _, p := range paths {
				g, ok := parquetNodeAt(r.MetaData().Schema.Root(), p).(*schema.GroupNode)
				if !ok {
					t.Errorf("%v, written without WithParquetMap, is not a group", p)
					continue
				}
				if _, isList := g.LogicalType().(schema.ListLogicalType); !isList {
					t.Errorf("%v, written without WithParquetMap, is %s, not a LIST", p, g.LogicalType())
				}
			}
			r.Close()
		}
		got, err := ursus.ScanParquetBytes(b.Bytes(), "maps.parquet").Collect(ctx)
		if err != nil {
			t.Fatalf("maps %v: reading it back: %v", asMaps, err)
		}
		ursustest.AssertFrameEqual(t, got, want)
	}
}

// TestParquetMapsAreRefused: a map holding a null key or a null entry, which a MAP
// cannot hold; a List of Structs of fields not named key and value; a path that is not
// a List of Structs, that the frame does not have, or that is empty; a nested key; and
// a path given twice. Each is refused, and nothing is written.
func TestParquetMapsAreRefused(t *testing.T) {
	ctx := t.Context()
	ok := validity(true, true, true)
	i := data.NewFixed("i", dtype.Int64, []int64{1, 2, 3, 4}, bitmap.AllSet(4))
	frame := func(m *ursus.Column) *ursus.LazyFrame { return ursus.Frame(i, m) }
	good := frame(mapColumn("m", "key", "value", ok, ok))
	nestedKey := frame(data.NewList("m", []int32{0, 2, 2, 2, 3}, data.NewStruct("element", []*ursus.Column{
		data.NewList("key", []int32{0, 1, 1, 2}, data.NewFixed("element", dtype.Int64, []int64{5, 6},
			bitmap.AllSet(2)), ok),
		data.NewFixed("value", dtype.Int64, []int64{1, 2, 3}, ok),
	}, ok), validity(true, true, false, true)))
	for _, c := range []struct {
		what  string
		is    error
		lf    *ursus.LazyFrame
		paths [][]string
	}{
		{"a null key", ursus.ErrValue, frame(mapColumn("m", "key", "value", validity(true, false, true), ok)),
			[][]string{{"m"}}},
		{"a null entry", ursus.ErrValue, frame(mapColumn("m", "key", "value", ok, validity(true, true, false))),
			[][]string{{"m"}}},
		{"fields not named key and value", ursus.ErrSchema, frame(mapColumn("m", "k", "v", ok, ok)),
			[][]string{{"m"}}},
		{"a column that is not a List", ursus.ErrSchema, good, [][]string{{"i"}}},
		{"a map's entry", ursus.ErrSchema, good, [][]string{{"m", "element"}}},
		{"an unknown column", ursus.ErrSchema, good, [][]string{{"nope"}}},
		{"an empty path", ursus.ErrSchema, good, [][]string{{}}},
		{"a nested key", ursus.ErrUnsupported, nestedKey, [][]string{{"m"}}},
		{"a path given twice", ursus.ErrValue, good, [][]string{{"m"}, {"m"}}},
	} {
		path := filepath.Join(t.TempDir(), "refused.parquet")
		err := c.lf.SinkParquet(ctx, path, mapOptions(c.paths)...)
		if !errors.Is(err, c.is) {
			t.Errorf("%s: %v, not a refusal of the kind %v", c.what, err, c.is)
		}
		if _, statErr := os.Stat(path); !errors.Is(statErr, os.ErrNotExist) {
			t.Errorf("%s: refused, and a file written: %v", c.what, statErr)
		}
	}
}

// TestParquetMapFieldIDs: field IDs drawn from seeds for the paths of mapsFrame, a
// map's entry, key and value among them, written with each map a MAP, are read back
// in the schema's order, a map's entry at "element" and its key and value under it,
// as the List of Structs it reads as names them; the frame reads back as written.
func TestParquetMapFieldIDs(t *testing.T) {
	ctx := t.Context()
	lf, maps := mapsFrame()
	want, err := lf.Collect(ctx)
	if err != nil {
		t.Fatal(err)
	}
	paths := framePaths(want.Schema())
	for seed := range uint64(5) {
		ids := idsOf(5580+seed, paths)
		path := filepath.Join(t.TempDir(), "ids.parquet")
		opts := append(mapOptions(maps), ursus.WithParquetFieldIDs(ids...))
		if err := lf.SinkParquet(ctx, path, opts...); err != nil {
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
	}
}

// TestParquetKeyOnlyMapIsRefused: a MAP whose key_value group holds a key and no
// value, which LogicalTypes.md allows, is not read: a query reading it is refused by
// name as unsupported, and one reading the file's other column is answered.
func TestParquetKeyOnlyMapIsRefused(t *testing.T) {
	ctx := t.Context()
	must := func(n schema.Node, err error) schema.Node {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
		return n
	}
	a := must(schema.NewPrimitiveNode("a", arrowpq.Repetitions.Optional, arrowpq.Types.Int64, -1, -1))
	key := must(schema.NewPrimitiveNodeLogical("key", arrowpq.Repetitions.Required, schema.StringLogicalType{},
		arrowpq.Types.ByteArray, -1, -1))
	kv := must(schema.NewGroupNode("key_value", arrowpq.Repetitions.Repeated, schema.FieldList{key}, -1))
	m := must(schema.NewGroupNodeLogical("m", arrowpq.Repetitions.Optional, schema.FieldList{kv},
		schema.MapLogicalType{}, -1))
	root, err := schema.NewGroupNode("schema", arrowpq.Repetitions.Required, schema.FieldList{a, m}, -1)
	if err != nil {
		t.Fatal(err)
	}
	var b bytes.Buffer
	if err := file.NewParquetWriter(&b, root).Close(); err != nil {
		t.Fatal(err)
	}
	lf := ursus.ScanParquetBytes(b.Bytes(), "keys.parquet")
	if _, err := lf.Collect(ctx); !errors.Is(err, ursus.ErrUnsupported) {
		t.Errorf("reading a map of keys alone: %v, not a refusal as unsupported", err)
	}
	if _, err := lf.Select(ursus.Col("a")).Collect(ctx); err != nil {
		t.Errorf("reading the file's other column: %v", err)
	}
}
