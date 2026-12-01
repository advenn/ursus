package ursus_test

// The parquetmap group (step 558, P2 of context_files/v0.9-scope.md): Parquet MAP
// columns, in files pyarrow 25.0.1 wrote, each recorded as Polars 2.1.0 reads it, a
// List of Structs of the key and the value. A case's param parquet holds the file;
// ScanParquetBytes reads it whole and at batches of 1 and 7 rows, each the same frame.
// roundtrip_* writes the input frame with WithParquetMap for each path its param maps
// names, requires each to be a MAP in the file, and reads it back.
// TestParquetLegacyMapLayouts holds the map groups older writers name otherwise to the
// file as written, and TestParquetMapsForPyarrow writes ursus's files for pyarrow and
// Polars to read on CI.

import (
	"bytes"
	"encoding/base64"
	"os"
	"path/filepath"
	"strings"
	"testing"

	arrowpq "github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/file"
	"github.com/apache/arrow-go/v18/parquet/schema"

	"github.com/advenn/ursus"
	"github.com/advenn/ursus/ursustest"
)

func init() {
	back := func(in oracleInputs) *ursus.LazyFrame {
		paths := mapPathsOf(in.t, in.params["maps"])
		var b bytes.Buffer
		if err := in.df().WriteParquet(in.t.Context(), &b, mapOptions(paths)...); err != nil {
			*in.failed = err
			return nil
		}
		mapsAreMaps(in.t, b.Bytes(), paths)
		return ursus.ScanParquetBytes(b.Bytes(), "t.parquet")
	}
	reg := map[string]oracleQuery{
		"pyarrow_v2_a": readParquetParam, "pyarrow_item_a": readParquetParam, "pyarrow_required": readParquetParam,
		"roundtrip_required": back,
	}
	for _, k := range []string{"a", "empty", "nulls"} {
		reg["pyarrow_"+k], reg["roundtrip_"+k] = readParquetParam, back
	}
	oracleGroups["parquetmap"] = reg
}

// mapPathsOf is a case's param maps, a list of paths, each a list of names.
func mapPathsOf(t *testing.T, param any) [][]string {
	t.Helper()
	list, ok := param.([]any)
	if !ok {
		t.Fatalf("the param maps is %T, not a list", param)
	}
	out := make([][]string, len(list))
	for i, p := range list {
		segs, ok := p.([]any)
		if !ok {
			t.Fatalf("the param maps[%d] is %T, not a list", i, p)
		}
		for _, s := range segs {
			name, ok := s.(string)
			if !ok {
				t.Fatalf("the param maps[%d] holds %T, not a name", i, s)
			}
			out[i] = append(out[i], name)
		}
	}
	return out
}

// mapOptions is WithParquetMap for each of paths.
func mapOptions(paths [][]string) []ursus.ParquetSinkOption {
	opts := make([]ursus.ParquetSinkOption, len(paths))
	for i, p := range paths {
		opts[i] = ursus.WithParquetMap(p...)
	}
	return opts
}

// mapsAreMaps requires each of paths to be a MAP in the Parquet file b, as arrow-go
// reads its schema: a group annotated MAP of one repeated group, key_value, of a
// REQUIRED key and a value, as LogicalTypes.md has a MAP.
func mapsAreMaps(t *testing.T, b []byte, paths [][]string) {
	t.Helper()
	r, err := file.NewParquetReader(bytes.NewReader(b))
	if err != nil {
		t.Fatalf("arrow-go cannot open the file: %v", err)
	}
	defer r.Close()
	root := r.MetaData().Schema.Root()
	for _, p := range paths {
		name := strings.Join(p, ".")
		g, ok := parquetNodeAt(root, p).(*schema.GroupNode)
		if !ok {
			t.Errorf("%s: no group in the file", name)
			continue
		}
		if _, isMap := g.LogicalType().(schema.MapLogicalType); !isMap || g.NumFields() != 1 {
			t.Errorf("%s is written as %s, not a MAP", name, g.LogicalType())
			continue
		}
		kv, ok := g.Field(0).(*schema.GroupNode)
		if !ok || kv.Name() != "key_value" || kv.RepetitionType() != arrowpq.Repetitions.Repeated ||
			kv.NumFields() != 2 || kv.Field(0).Name() != "key" || kv.Field(1).Name() != "value" ||
			kv.Field(0).RepetitionType() != arrowpq.Repetitions.Required {
			t.Errorf("%s: its entries are not a repeated key_value of a required key and a value", name)
		}
	}
}

// parquetNodeAt is the node of the Parquet schema under root that path names, as a
// field ID's path does: a column, then a group's field by its name, or "element" for
// a LIST's element, in either layout, or a MAP's entry, its repeated group; nil where
// there is none.
func parquetNodeAt(root *schema.GroupNode, path []string) schema.Node {
	var n schema.Node = root
	for _, seg := range path {
		g, ok := n.(*schema.GroupNode)
		if !ok {
			return nil
		}
		if seg == "element" && g.NumFields() == 1 {
			switch g.LogicalType().(type) {
			case schema.MapLogicalType:
				n = g.Field(0)
				continue
			case schema.ListLogicalType:
				n = g.Field(0)
				if r, ok := n.(*schema.GroupNode); ok && r.NumFields() == 1 {
					n = r.Field(0)
				}
				continue
			}
		}
		i := g.FieldIndexByName(seg)
		if i < 0 {
			return nil
		}
		n = g.Field(i)
	}
	return n
}

// mapCaseFile is the file in the param parquet of the parquetmap group's case name.
func mapCaseFile(t *testing.T, name string) []byte {
	t.Helper()
	for _, c := range readOracleGroup(t, "testdata/oracle/parquetmap.json").Cases {
		if c.Name == name {
			b, err := base64.StdEncoding.DecodeString(c.Params["parquet_b64"].(string))
			if err != nil {
				t.Fatal(err)
			}
			return b
		}
	}
	t.Fatalf("the parquetmap group has no case %s", name)
	return nil
}

// TestParquetLegacyMapLayouts: pyarrow's file of pyarrow_a, each map's repeated group
// named and annotated as other writers have written it, with the file's own levels,
// values and Arrow schema, reads as the file does:
//   - "map": named map and annotated MAP_KEY_VALUE, as parquet-mr wrote one before
//     LogicalTypes.md named it key_value;
//   - "entries": named otherwise, and not annotated, which LogicalTypes.md tells a
//     reader to accept.
func TestParquetLegacyMapLayouts(t *testing.T) {
	ctx := t.Context()
	src := mapCaseFile(t, "pyarrow_a")
	want, err := ursus.ScanParquetBytes(src, "standard.parquet").Collect(ctx)
	if err != nil {
		t.Fatal(err)
	}
	r, err := file.NewParquetReader(bytes.NewReader(src))
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	for _, style := range []string{"map", "entries"} {
		t.Run(style, func(t *testing.T) {
			rw := &legacyMapRewrite{style: style}
			root, err := rw.group(r.MetaData().Schema.Root())
			if err != nil {
				t.Fatal(err)
			}
			if rw.rewritten == 0 {
				t.Fatal("no map was rewritten: the layout is not tested")
			}
			b := relayout(t, r, root, file.WithWriteMetadata(r.MetaData().KeyValueMetadata()))
			got, err := ursus.ScanParquetBytes(b, style+".parquet").Collect(ctx)
			if err != nil {
				t.Fatalf("%d maps in the %s layout: %v", rw.rewritten, style, err)
			}
			ursustest.AssertFrameEqual(t, got, want)
		})
	}
}

// legacyMapRewrite rebuilds a schema with each MAP's repeated group in style's naming.
type legacyMapRewrite struct {
	style     string
	rewritten int
}

func (rw *legacyMapRewrite) node(n schema.Node) (schema.Node, error) {
	if g, ok := n.(*schema.GroupNode); ok {
		return rw.group(g)
	}
	p := n.(*schema.PrimitiveNode)
	return schema.NewPrimitiveNodeLogical(p.Name(), p.RepetitionType(), p.LogicalType(), p.PhysicalType(),
		p.TypeLength(), p.FieldID())
}

func (rw *legacyMapRewrite) fields(g *schema.GroupNode) (schema.FieldList, error) {
	out := make(schema.FieldList, g.NumFields())
	for i := range g.NumFields() {
		n, err := rw.node(g.Field(i))
		if err != nil {
			return nil, err
		}
		out[i] = n
	}
	return out, nil
}

func (rw *legacyMapRewrite) group(g *schema.GroupNode) (*schema.GroupNode, error) {
	lt := g.LogicalType()
	if _, isMap := lt.(schema.MapLogicalType); isMap && g.NumFields() == 1 {
		if kv, ok := g.Field(0).(*schema.GroupNode); ok {
			kids, err := rw.fields(kv)
			if err != nil {
				return nil, err
			}
			var entry *schema.GroupNode
			if rw.style == "map" {
				entry, err = schema.NewGroupNodeConverted("map", kv.RepetitionType(), kids,
					schema.ConvertedTypes.MapKeyValue, kv.FieldID())
			} else {
				entry, err = schema.NewGroupNode("entries", kv.RepetitionType(), kids, kv.FieldID())
			}
			if err != nil {
				return nil, err
			}
			rw.rewritten++
			return schema.NewGroupNodeLogical(g.Name(), g.RepetitionType(), schema.FieldList{entry}, lt, g.FieldID())
		}
	}
	fields, err := rw.fields(g)
	if err != nil {
		return nil, err
	}
	// arrow-go takes a logical type on a group only where it is a nested one.
	if lt != nil && lt.IsNested() {
		return schema.NewGroupNodeLogical(g.Name(), g.RepetitionType(), fields, lt, g.FieldID())
	}
	return schema.NewGroupNode(g.Name(), g.RepetitionType(), fields, g.FieldID())
}

// TestParquetMapsForPyarrow writes, where URSUS_MAPS_OUT names a directory, each
// roundtrip_* frame of the parquetmap group as ursus writes it, each path its param
// maps names a MAP, for the oracle workflow's nested job to read with pyarrow and
// Polars (read_ursus_maps.py). Without it nothing is written: TestOracle reads each
// frame back through ursus.
func TestParquetMapsForPyarrow(t *testing.T) {
	dir := os.Getenv("URSUS_MAPS_OUT")
	if dir == "" {
		t.Skip("URSUS_MAPS_OUT names no directory; the oracle workflow's nested job sets it")
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	n := 0
	for _, c := range readOracleGroup(t, "testdata/oracle/parquetmap.json").Cases {
		if !strings.HasPrefix(c.Name, "roundtrip_") {
			continue
		}
		lf := oracleBuild(t, c.Inputs["df"].Columns)
		opts := mapOptions(mapPathsOf(t, c.Params["maps"]))
		if err := lf.SinkParquet(t.Context(), filepath.Join(dir, c.Name+".parquet"), opts...); err != nil {
			t.Fatalf("%s: %v", c.Name, err)
		}
		n++
	}
	if n == 0 {
		t.Fatal("the parquetmap group has no roundtrip case")
	}
}
