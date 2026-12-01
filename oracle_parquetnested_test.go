package ursus_test

// The parquetnested group (step 556, P1 of context_files/v0.9-scope.md): nested
// Parquet columns at any depth, in files pyarrow 25.0.1 and Polars 2.1.0 wrote, each
// recorded as its writer reads it. A case's param parquet holds the file;
// ScanParquetBytes reads it, whole and at batches of 1 and 7 rows, each the same
// frame. roundtrip_* writes the input frame with WriteParquet and reads it back.
// TestParquetLegacyListLayouts holds the two-level layouts of old files to the
// standard one, and TestParquetNestedForPyarrow writes ursus's files for pyarrow and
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

// readParquetParam is the file in the case's param parquet; its batches of 1 and of
// 7 rows are the frame it reads whole, so a row straddles every read and every page.
func readParquetParam(in oracleInputs) *ursus.LazyFrame {
	lf := ursus.ScanParquetBytes(in.bytes("parquet"), "t.parquet")
	whole, err := lf.Collect(in.t.Context())
	if err != nil {
		return lf
	}
	for _, n := range []int{1, 7} {
		got, err := lf.Collect(in.t.Context(), ursus.WithBatchSize(n))
		if err != nil {
			in.t.Fatalf("read in batches of %d: %v", n, err)
		}
		ursustest.AssertFrameEqual(in.t, got, whole)
	}
	return lf
}

func init() {
	read := readParquetParam
	back := func(in oracleInputs) *ursus.LazyFrame {
		var b bytes.Buffer
		if err := in.df().WriteParquet(in.t.Context(), &b); err != nil {
			*in.failed = err
			return nil
		}
		return ursus.ScanParquetBytes(b.Bytes(), "t.parquet")
	}
	reg := map[string]oracleQuery{"pyarrow_required": read}
	for _, k := range []string{"a", "b", "empty", "nulls"} {
		reg["polars_"+k], reg["pyarrow_"+k], reg["roundtrip_"+k] = read, read, back
	}
	for _, k := range []string{"a", "b"} {
		reg["polars_"+k+"_groups"], reg["pyarrow_item_"+k], reg["pyarrow_v2_"+k] = read, read, read
	}
	oracleGroups["parquetnested"] = reg
}

// nestedCase is the parquetnested group's case named name.
func nestedCase(t *testing.T, name string) oracleCase {
	t.Helper()
	for _, c := range readOracleGroup(t, "testdata/oracle/parquetnested.json").Cases {
		if c.Name == name {
			return c
		}
	}
	t.Fatalf("the parquetnested group has no case %s", name)
	return oracleCase{}
}

// TestParquetLegacyListLayouts: pyarrow's file of pyarrow_required, every list,
// element and field non-nullable, rewritten under each layout of a list Parquet's
// LogicalTypes.md keeps for old files, with the file's own levels and values, reads as
// the file does:
//   - the repeated field of a LIST is the element: a primitive, a group of several
//     fields, or a group of one named "array";
//   - the same, a group of one named for its list with "_tuple";
//   - a repeated field outside any LIST, a list of its own type.
//
// A list whose element is a list keeps the standard layout around it, which no rule
// tells apart from a struct, as pyarrow reads it; its element is rewritten.
func TestParquetLegacyListLayouts(t *testing.T) {
	ctx := t.Context()
	c := nestedCase(t, "pyarrow_required")
	src, err := base64.StdEncoding.DecodeString(c.Params["parquet_b64"].(string))
	if err != nil {
		t.Fatal(err)
	}
	want, err := ursus.ScanParquetBytes(src, "standard.parquet").Collect(ctx)
	if err != nil {
		t.Fatal(err)
	}
	r, err := file.NewParquetReader(bytes.NewReader(src))
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	for _, style := range []string{"array", "tuple", "outside"} {
		t.Run(style, func(t *testing.T) {
			rw := &legacyRewrite{style: style}
			root, err := rw.group(r.MetaData().Schema.Root())
			if err != nil {
				t.Fatal(err)
			}
			if rw.rewritten == 0 {
				t.Fatal("no list was rewritten: the layout is not tested")
			}
			b := relayout(t, r, root)
			got, err := ursus.ScanParquetBytes(b, style+".parquet").Collect(ctx)
			if err != nil {
				t.Fatalf("%d lists in the %s layout: %v", rw.rewritten, style, err)
			}
			ursustest.AssertFrameEqual(t, got, want)
		})
	}
}

// legacyRewrite rebuilds a schema with each LIST in the standard layout in style's.
type legacyRewrite struct {
	style     string
	rewritten int
}

func (rw *legacyRewrite) node(n schema.Node) (schema.Node, error) {
	if g, ok := n.(*schema.GroupNode); ok {
		return rw.group(g)
	}
	p := n.(*schema.PrimitiveNode)
	return schema.NewPrimitiveNodeLogical(p.Name(), p.RepetitionType(), p.LogicalType(), p.PhysicalType(),
		p.TypeLength(), p.FieldID())
}

// renamed is n rebuilt as a repeated node named name.
func (rw *legacyRewrite) renamed(n schema.Node, name string) (schema.Node, error) {
	if g, ok := n.(*schema.GroupNode); ok {
		fields, err := rw.fields(g)
		if err != nil {
			return nil, err
		}
		return schema.NewGroupNode(name, arrowpq.Repetitions.Repeated, fields, g.FieldID())
	}
	p := n.(*schema.PrimitiveNode)
	return schema.NewPrimitiveNodeLogical(name, arrowpq.Repetitions.Repeated, p.LogicalType(), p.PhysicalType(),
		p.TypeLength(), p.FieldID())
}

func (rw *legacyRewrite) fields(g *schema.GroupNode) (schema.FieldList, error) {
	out := make(schema.FieldList, g.NumFields())
	for i := range g.NumFields() {
		f := g.Field(i)
		if lg, ok := f.(*schema.GroupNode); ok && rw.style == "outside" && rw.standard(lg) {
			// The LIST group and its repeated group give way to the element, repeated,
			// named for the list: the levels lose a required node and keep a repeated
			// one.
			rw.rewritten++
			el := lg.Field(0).(*schema.GroupNode).Field(0)
			n, err := rw.renamed(el, lg.Name())
			if err != nil {
				return nil, err
			}
			out[i] = n
			continue
		}
		n, err := rw.node(f)
		if err != nil {
			return nil, err
		}
		out[i] = n
	}
	return out, nil
}

// standard reports whether g is a required LIST in the standard layout whose element
// is required and not itself a list, which every style can rewrite.
func (rw *legacyRewrite) standard(g *schema.GroupNode) bool {
	if _, ok := g.LogicalType().(schema.ListLogicalType); !ok || g.NumFields() != 1 ||
		g.RepetitionType() != arrowpq.Repetitions.Required {
		return false
	}
	r, ok := g.Field(0).(*schema.GroupNode)
	if !ok || r.NumFields() != 1 || r.RepetitionType() != arrowpq.Repetitions.Repeated {
		return false
	}
	el := r.Field(0)
	if el.RepetitionType() != arrowpq.Repetitions.Required {
		return false
	}
	if eg, ok := el.(*schema.GroupNode); ok {
		_, list := eg.LogicalType().(schema.ListLogicalType)
		return !list
	}
	return true
}

func (rw *legacyRewrite) group(g *schema.GroupNode) (*schema.GroupNode, error) {
	if rw.style != "outside" && rw.standard(g) {
		// The repeated group gives way to the element, repeated: a primitive named
		// "array", a group of several fields as it is, and a group of one named
		// "array" or for its list with "_tuple".
		rw.rewritten++
		el := g.Field(0).(*schema.GroupNode).Field(0)
		name := "array"
		if eg, ok := el.(*schema.GroupNode); ok && eg.NumFields() > 1 {
			name = el.Name()
		} else if ok && rw.style == "tuple" {
			name = g.Name() + "_tuple"
		}
		n, err := rw.renamed(el, name)
		if err != nil {
			return nil, err
		}
		return schema.NewGroupNodeLogical(g.Name(), g.RepetitionType(), schema.FieldList{n}, g.LogicalType(), g.FieldID())
	}
	fields, err := rw.fields(g)
	if err != nil {
		return nil, err
	}
	// arrow-go takes a logical type on a group only where it is a nested one.
	if lt := g.LogicalType(); lt != nil && lt.IsNested() {
		return schema.NewGroupNodeLogical(g.Name(), g.RepetitionType(), fields, lt, g.FieldID())
	}
	return schema.NewGroupNode(g.Name(), g.RepetitionType(), fields, g.FieldID())
}

// relayout is the file r reads, its leaves' levels and values written again under
// root, a schema of the same leaves at the same levels, with opts.
func relayout(t *testing.T, r *file.Reader, root *schema.GroupNode, opts ...file.WriteOption) []byte {
	t.Helper()
	var out bytes.Buffer
	w := file.NewParquetWriter(&out, root, opts...)
	for g := range r.NumRowGroups() {
		rg := r.RowGroup(g)
		rgw := w.AppendRowGroup()
		for c := range rg.NumColumns() {
			cr, err := rg.Column(c)
			if err != nil {
				t.Fatal(err)
			}
			cw, err := rgw.NextColumn()
			if err != nil {
				t.Fatal(err)
			}
			switch cr := cr.(type) {
			case *file.Int64ColumnChunkReader:
				copyLevels[int64](t, cr, cw.(*file.Int64ColumnChunkWriter))
			case *file.Int32ColumnChunkReader:
				copyLevels[int32](t, cr, cw.(*file.Int32ColumnChunkWriter))
			case *file.ByteArrayColumnChunkReader:
				copyLevels[arrowpq.ByteArray](t, cr, cw.(*file.ByteArrayColumnChunkWriter))
			case *file.BooleanColumnChunkReader:
				copyLevels[bool](t, cr, cw.(*file.BooleanColumnChunkWriter))
			case *file.Float64ColumnChunkReader:
				copyLevels[float64](t, cr, cw.(*file.Float64ColumnChunkWriter))
			case *file.Float32ColumnChunkReader:
				copyLevels[float32](t, cr, cw.(*file.Float32ColumnChunkWriter))
			default:
				t.Fatalf("leaf %d: no copy of a %T", c, cr)
			}
			if err := cw.Close(); err != nil {
				t.Fatal(err)
			}
		}
		if err := rgw.Close(); err != nil {
			t.Fatal(err)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	return out.Bytes()
}

// copyLevels writes each batch r reads to w as it is read: a value read may point into
// a buffer the next read reuses.
func copyLevels[T any](t *testing.T, r interface {
	ReadBatch(int64, []T, []int16, []int16) (int64, int, error)
}, w interface {
	WriteBatch([]T, []int16, []int16) (int64, error)
}) {
	t.Helper()
	const block = 64
	vals, defs, reps := make([]T, block), make([]int16, block), make([]int16, block)
	for {
		levels, values, err := r.ReadBatch(block, vals, defs, reps)
		if err != nil {
			t.Fatal(err)
		}
		if levels == 0 {
			return
		}
		if _, err := w.WriteBatch(vals[:values], defs[:levels], reps[:levels]); err != nil {
			t.Fatal(err)
		}
	}
}

// TestParquetNestedForPyarrow writes, where URSUS_NESTED_OUT names a directory, each
// roundtrip_* frame of the parquetnested group as ursus writes it, for the oracle
// workflow's nested job to read with pyarrow and Polars (read_ursus_nested.py).
// Without it nothing is written: TestOracle reads each frame back through ursus.
func TestParquetNestedForPyarrow(t *testing.T) {
	dir := os.Getenv("URSUS_NESTED_OUT")
	if dir == "" {
		t.Skip("URSUS_NESTED_OUT names no directory; the oracle workflow's nested job sets it")
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	n := 0
	for _, c := range readOracleGroup(t, "testdata/oracle/parquetnested.json").Cases {
		if !strings.HasPrefix(c.Name, "roundtrip_") {
			continue
		}
		lf := oracleBuild(t, c.Inputs["df"].Columns)
		if err := lf.SinkParquet(t.Context(), filepath.Join(dir, c.Name+".parquet")); err != nil {
			t.Fatalf("%s: %v", c.Name, err)
		}
		n++
	}
	if n == 0 {
		t.Fatal("the parquetnested group has no roundtrip case")
	}
}
