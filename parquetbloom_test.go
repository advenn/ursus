package ursus_test

// Step 559, P4 of context_files/v0.9-scope.md: Parquet bloom filters, written with
// WithColumnBloomFilter and read to skip row groups. The pruned answer of each
// generated equality and IsIn is held to the file read whole and filtered in memory,
// as the pruning differential holds statistics (pruning_differential_test.go); the
// filters' own reading is held to arrow-go's in the package's internal tests.

import (
	"bytes"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"testing"

	"github.com/apache/arrow-go/v18/parquet/file"

	"github.com/advenn/ursus"
	"github.com/advenn/ursus/internal/source/parquet"
	"github.com/advenn/ursus/ursustest"
)

const bloomGroups, bloomRows = 8, 64

// bloomKeyAt is the key row j of group g holds, between the two first rows'
// least and greatest values: groups hold keys of their own.
func bloomKeyAt(g, j int) int64 { return int64(g*1000 + 7*j) }

// bloomStr, bloomI32 and bloomU32 are what the String, Int32 and UInt32 columns hold
// for key k.
func bloomStr(k int64) string { return fmt.Sprintf("k%06d", k) }
func bloomI32(k int64) int32  { return int32(k - 4000) }
func bloomU32(k int64) uint32 { return uint32(3_000_000_000 + k) }

// bloomFrame is bloomGroups row groups of bloomRows rows. Each group's first two rows
// hold every column's least and greatest value, so each group's statistics span the
// column's whole range and rule out no value between; its other rows hold keys of
// its own (bloomKeyAt), so a key is in one group at most, and only a bloom filter
// rules the others out. A row in nine is null, its key in no group. present are the
// keys held, by group.
func bloomFrame() (lf *ursus.LazyFrame, present [][]int64) {
	n := bloomGroups * bloomRows
	ids := make([]int64, n)
	i64 := make([]int64, n)
	i32 := make([]int32, n)
	u32 := make([]uint32, n)
	s := make([]string, n)
	b := make([][]byte, n)
	f := make([]float64, n)
	valid := make([]bool, n)
	present = make([][]int64, bloomGroups)
	for g := range bloomGroups {
		for j := range bloomRows {
			r := g*bloomRows + j
			ids[r] = int64(r)
			valid[r] = j < 2 || r%9 != 4
			switch j {
			case 0:
				i64[r], i32[r], u32[r], s[r], f[r] = -1, math.MinInt32, 0, "a", -1e9
			case 1:
				i64[r], i32[r], u32[r], s[r], f[r] = 1_000_000, math.MaxInt32, math.MaxUint32, "z", 1e9
			default:
				k := bloomKeyAt(g, j-2)
				i64[r], i32[r], u32[r], s[r], f[r] = k, bloomI32(k), bloomU32(k), bloomStr(k), float64(k)
				if j%5 == 0 {
					f[r] = math.NaN()
				}
				if valid[r] {
					present[g] = append(present[g], k)
				}
			}
			b[r] = []byte(s[r])
		}
	}
	return ursus.Frame(
		ursus.Values("id", ids),
		ursus.ValuesNullable("i", i64, valid),
		ursus.ValuesNullable("i32", i32, valid),
		ursus.ValuesNullable("u", u32, valid),
		ursus.ValuesNullable("s", s, valid),
		ursus.ValuesNullable("b", b, valid),
		ursus.ValuesNullable("f", f, valid),
	), present
}

// bloomOptions writes bloomFrame in its row groups, a bloom filter on each column
// but id where blooms.
func bloomOptions(blooms bool) []ursus.ParquetSinkOption {
	opts := []ursus.ParquetSinkOption{ursus.WithRowGroupRows(bloomRows)}
	if blooms {
		for _, c := range []string{"i", "i32", "u", "s", "b", "f"} {
			opts = append(opts, ursus.WithColumnBloomFilter(c, 0.01))
		}
	}
	return opts
}

// bloomPreds are the generated predicates: each class's equalities at keys held, at
// keys in no group, at the least and greatest values every group holds, and flipped;
// IsIn of keys absent and of keys in one group and in two; pairs across columns; and
// a Float64's, whose filter the pruner does not ask (class "").
func bloomPreds(present [][]int64) []prunePred {
	c := ursus.Col
	var held, absent []int64
	for g, ks := range present {
		for i, k := range ks {
			if i%8 == g%8 {
				held = append(held, k)
			}
		}
		for j := 0; j < bloomRows-2; j += 12 {
			absent = append(absent, bloomKeyAt(g, j)+3)
		}
	}
	type column struct {
		name, class string
		lit         func(int64) ursus.Expr
		low, high   ursus.Expr
	}
	cols := []column{
		{"i", "int64", func(k int64) ursus.Expr { return ursus.Lit(k) }, ursus.Lit(int64(-1)), ursus.Lit(int64(1_000_000))},
		{"i32", "int32", func(k int64) ursus.Expr {
			if k%2 == 0 {
				return ursus.Lit(int64(bloomI32(k))) // an Int64 literal, widened to compare
			}
			return ursus.Lit(bloomI32(k))
		}, ursus.Lit(int32(math.MinInt32)), ursus.Lit(int32(math.MaxInt32))},
		{"u", "uint32", func(k int64) ursus.Expr {
			if k%2 == 0 {
				return ursus.Lit(int64(bloomU32(k)))
			}
			return ursus.Lit(bloomU32(k))
		}, ursus.Lit(uint32(0)), ursus.Lit(uint32(math.MaxUint32))},
		{"s", "string", func(k int64) ursus.Expr { return ursus.Lit(bloomStr(k)) }, ursus.Lit("a"), ursus.Lit("z")},
		{"b", "binary", func(k int64) ursus.Expr { return ursus.Lit([]byte(bloomStr(k))) },
			ursus.Lit([]byte("a")), ursus.Lit([]byte("z"))},
	}
	var out []prunePred
	for _, col := range cols {
		for _, k := range append(append([]int64(nil), held...), absent...) {
			out = append(out, prunePred{name: fmt.Sprintf("%s == %d", col.name, k),
				pred: c(col.name).Eq(col.lit(k)), skips: col.class})
		}
		out = append(out,
			prunePred{name: col.name + " == least", pred: c(col.name).Eq(col.low), skips: col.class},
			prunePred{name: col.name + " == greatest", pred: c(col.name).Eq(col.high), skips: col.class},
			prunePred{name: col.name + " flipped, held", pred: col.lit(held[0]).Eq(c(col.name)), skips: col.class},
			prunePred{name: col.name + " flipped, absent", pred: col.lit(absent[0]).Eq(c(col.name)), skips: col.class})
	}
	// IsIn, of the Go values each column's literals are.
	isIn := func(name string, ks ...int64) ursus.Expr {
		switch name {
		case "i":
			return c(name).IsIn(ks...)
		case "i32":
			vs := make([]int32, len(ks))
			for i, k := range ks {
				vs[i] = bloomI32(k)
			}
			return c(name).IsIn(vs...)
		case "u":
			vs := make([]uint32, len(ks))
			for i, k := range ks {
				vs[i] = bloomU32(k)
			}
			return c(name).IsIn(vs...)
		}
		vs := make([]string, len(ks))
		for i, k := range ks {
			vs[i] = bloomStr(k)
		}
		return c(name).IsIn(vs...)
	}
	for _, name := range []string{"i", "i32", "u", "s"} {
		for i := 0; i+2 < len(absent); i += 5 {
			out = append(out, prunePred{name: fmt.Sprintf("%s is_in absent %d", name, i),
				pred: isIn(name, absent[i], absent[i+1], absent[i+2]), skips: "is_in"})
		}
		for g := range bloomGroups {
			out = append(out,
				prunePred{name: fmt.Sprintf("%s is_in absent, group %d's", name, g),
					pred: isIn(name, absent[g], present[g][1]), skips: "is_in"},
				prunePred{name: fmt.Sprintf("%s is_in groups %d's and %d's", name, g, (g+3)%bloomGroups),
					pred: isIn(name, present[g][2], present[(g+3)%bloomGroups][0]), skips: "is_in"})
		}
	}
	out = append(out,
		prunePred{name: "i == held and s == its", skips: "int64",
			pred: c("i").Eq(held[3]).And(c("s").Eq(ursus.Lit(bloomStr(held[3]))))},
		prunePred{name: "i == held and s == another's", skips: "int64",
			pred: c("i").Eq(held[3]).And(c("s").Eq(ursus.Lit(bloomStr(held[9]))))},
		prunePred{name: "i == absent or s == held", skips: "string",
			pred: c("i").Eq(absent[4]).Or(c("s").Eq(ursus.Lit(bloomStr(held[5]))))},
		prunePred{name: "u == absent or i32 is_in absent", skips: "is_in",
			pred: c("u").Eq(bloomU32(absent[6])).Or(c("i32").IsIn(bloomI32(absent[7]), bloomI32(absent[8])))},
		prunePred{name: "f == held", pred: c("f").Eq(float64(held[2]))},
		prunePred{name: "f == NaN", pred: c("f").Eq(math.NaN())},
		prunePred{name: "f is_in NaN", pred: c("f").IsIn(math.NaN())},
		prunePred{name: "f is_in held and NaN", pred: c("f").IsIn(float64(held[2]), math.NaN())},
	)
	return out
}

// TestParquetBloomFilterPruningAgreesWithoutIt: every generated equality and IsIn
// over bloomFrame, written with a bloom filter on each column, answers as the file
// read whole and filtered in memory does, with one thread and with four; each class
// is seen skipping row groups; and the same file written without the filters, whose
// statistics rule out nothing the predicates ask, skips none: the skipping is the
// filters'.
func TestParquetBloomFilterPruningAgreesWithoutIt(t *testing.T) {
	lf, present := bloomFrame()
	dir := t.TempDir()
	preds := bloomPreds(present)
	for _, blooms := range []bool{true, false} {
		path := sinkParquet(t, dir, fmt.Sprintf("bloom-%v.parquet", blooms), lf, bloomOptions(blooms)...)
		whole, err := ursus.ScanParquet(path, ursus.WithPruning(false)).
			Collect(t.Context(), ursus.WithOptFlags(ursus.NoOptFlags()))
		if err != nil {
			t.Fatal(err)
		}
		skipped := map[string]int{}
		for i, p := range preds {
			src := parquet.New([]parquet.Opener{fileOpener(t, path)}, path, parquet.DefaultOptions())
			threads := 1 + 3*(i%2)
			on, errOn := ursus.Scan(src).Filter(p.pred).
				Collect(t.Context(), ursus.WithVerify(), ursus.WithThreads(threads))
			off, errOff := whole.Filter(t.Context(), p.pred)
			switch {
			case errOn != nil || errOff != nil:
				if (errOn == nil) != (errOff == nil) || kindOf(errOn) != kindOf(errOff) {
					t.Errorf("blooms %v, %s: errors differ: %v vs %v", blooms, p.name, errOn, errOff)
				}
			default:
				if diff := framesDiffer(t, on, off, ursustest.CheckNullability()); diff != "" {
					t.Errorf("blooms %v, %s (%d threads): %s", blooms, p.name, threads, firstLine(diff))
				}
			}
			if _, s := src.RowGroupStats(); p.skips != "" {
				skipped[p.skips] += s
			}
		}
		for _, class := range []string{"int64", "int32", "uint32", "string", "binary", "is_in"} {
			switch {
			case blooms && skipped[class] == 0:
				t.Errorf("no %s predicate skipped a row group by its bloom filters", class)
			case !blooms && skipped[class] != 0:
				t.Errorf("without bloom filters, %s predicates skipped %d row groups: the statistics "+
					"were meant to rule nothing out, so the skips above are not the filters'", class, skipped[class])
			}
		}
		t.Logf("blooms %v: %d predicates, row groups skipped by class %v", blooms, len(preds), skipped)
	}
}

// TestParquetBloomFilterWritten: WithColumnBloomFilter writes a filter in every row
// group for each leaf of the columns it names, a Struct's fields among them, and for
// no other; arrow-go reads each; the file reads back as the frame written.
func TestParquetBloomFilterWritten(t *testing.T) {
	ctx := t.Context()
	lf, _ := bloomFrame()
	lf = lf.WithColumns(ursus.Struct(ursus.Col("i"), ursus.Col("s")).Alias("st"))
	want, err := lf.Collect(ctx)
	if err != nil {
		t.Fatal(err)
	}
	named := map[string]bool{"i": true, "st": true}
	opts := []ursus.ParquetSinkOption{ursus.WithRowGroupRows(bloomRows)}
	for name := range named {
		opts = append(opts, ursus.WithColumnBloomFilter(name, 0.05))
	}
	var b bytes.Buffer
	if err := lf.WriteParquet(ctx, &b, opts...); err != nil {
		t.Fatal(err)
	}
	r, err := file.NewParquetReader(bytes.NewReader(b.Bytes()))
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	if r.NumRowGroups() < 2 {
		t.Fatalf("%d row groups", r.NumRowGroups())
	}
	for g := range r.NumRowGroups() {
		rg := r.MetaData().RowGroup(g)
		blooms, err := r.GetBloomFilterReader().RowGroup(g)
		if err != nil {
			t.Fatal(err)
		}
		for c := range rg.NumColumns() {
			path := r.MetaData().Schema.Column(c).ColumnPath()
			cc, err := rg.ColumnChunk(c)
			if err != nil {
				t.Fatal(err)
			}
			if has := cc.BloomFilterOffset() > 0; has != named[path[0]] {
				t.Errorf("group %d, %s: a bloom filter %v, named %v", g, path, has, named[path[0]])
				continue
			}
			bf, err := blooms.GetColumnBloomFilter(c)
			if err != nil || (bf != nil) != named[path[0]] {
				t.Errorf("group %d, %s: arrow-go reads %v, %v", g, path, bf != nil, err)
			}
		}
	}
	got, err := ursus.ScanParquetBytes(b.Bytes(), "blooms.parquet").Collect(ctx)
	if err != nil {
		t.Fatal(err)
	}
	ursustest.AssertFrameEqual(t, got, want)
}

// TestParquetBloomFilterOptionIsRefused: a false-positive rate not between 0 and 1,
// or a column the frame does not have, is refused before anything is written.
func TestParquetBloomFilterOptionIsRefused(t *testing.T) {
	ctx := t.Context()
	lf, _ := bloomFrame()
	for _, c := range []struct {
		what string
		is   error
		opt  ursus.ParquetSinkOption
	}{
		{"a rate of 0", ursus.ErrValue, ursus.WithColumnBloomFilter("i", 0)},
		{"a rate of 1", ursus.ErrValue, ursus.WithColumnBloomFilter("i", 1)},
		{"a negative rate", ursus.ErrValue, ursus.WithColumnBloomFilter("i", -0.01)},
		{"a rate past 1", ursus.ErrValue, ursus.WithColumnBloomFilter("i", 1.5)},
		{"a NaN rate", ursus.ErrValue, ursus.WithColumnBloomFilter("i", math.NaN())},
		{"an infinite rate", ursus.ErrValue, ursus.WithColumnBloomFilter("i", math.Inf(1))},
		{"an unknown column", ursus.ErrSchema, ursus.WithColumnBloomFilter("nope", 0.01)},
	} {
		path := filepath.Join(t.TempDir(), "refused.parquet")
		err := lf.SinkParquet(ctx, path, c.opt)
		if !errors.Is(err, c.is) {
			t.Errorf("%s: %v, not a refusal of the kind %v", c.what, err, c.is)
		}
		if _, statErr := os.Stat(path); !errors.Is(statErr, os.ErrNotExist) {
			t.Errorf("%s: refused, and a file written: %v", c.what, statErr)
		}
	}
}
