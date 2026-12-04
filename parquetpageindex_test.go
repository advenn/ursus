package ursus_test

// Step 561, P4 of context_files/v0.9-scope.md: Parquet page indexes, written with
// WithPageIndex and read to skip row groups no page of which can match. The pruned
// answer of each generated comparison is held to the file read whole and filtered
// in memory; the column indexes' own decoding is held to arrow-go's in the
// package's internal tests.

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/apache/arrow-go/v18/parquet/file"

	"github.com/advenn/ursus"
	"github.com/advenn/ursus/internal/source/parquet"
	"github.com/advenn/ursus/ursustest"
)

const pageGroups, pageRows = 3, 4096

// pageKey is row j of group g's key: the group's first half ascending from g·10^7,
// its second half from g·10^7 + 5·10^6. Its statistics span both halves and the gap
// between them, which no page of 1024 rows holds a value of.
func pageKey(g, j int) int64 {
	base := int64(g) * 10_000_000
	if j < pageRows/2 {
		return base + int64(j)
	}
	return base + 5_000_000 + int64(j-pageRows/2)
}

func pageStr(k int64) string { return fmt.Sprintf("k%09d", k) }

// pageFrame is pageGroups row groups of pageRows keys (pageKey), as an Int64, an
// Int32, a Float64 and a String, a row in thirteen null.
func pageFrame() *ursus.LazyFrame {
	n := pageGroups * pageRows
	i := make([]int64, n)
	i32 := make([]int32, n)
	f := make([]float64, n)
	s := make([]string, n)
	valid := make([]bool, n)
	for g := range pageGroups {
		for j := range pageRows {
			r, k := g*pageRows+j, pageKey(g, j)
			i[r], i32[r], f[r], s[r], valid[r] = k, int32(k), float64(k), pageStr(k), r%13 != 5
		}
	}
	return ursus.Frame(
		ursus.ValuesNullable("i", i, valid),
		ursus.ValuesNullable("i32", i32, valid),
		ursus.ValuesNullable("f", f, valid),
		ursus.ValuesNullable("s", s, valid),
	)
}

// pageOptions writes pageFrame in its row groups, pages closed every 1024 rows, a
// page index where index.
func pageOptions(index bool) []ursus.ParquetSinkOption {
	return []ursus.ParquetSinkOption{ursus.WithRowGroupRows(pageRows), ursus.WithDataPageSize(1),
		ursus.WithPageIndex(index)}
}

// pagePreds are, for each column and group, comparisons at keys in the gap no page
// holds, and at keys held, at a page's first and last, and at the halves' ends, every
// comparison in the middle group and equality in the others; and
// is_in of keys in the gap, and of one there and one held.
func pagePreds() []prunePred {
	c := ursus.Col
	type column struct {
		name, class string
		lit         func(int64) ursus.Expr
	}
	cols := []column{
		{"i", "int64", func(k int64) ursus.Expr { return ursus.Lit(k) }},
		{"i32", "int32", func(k int64) ursus.Expr { return ursus.Lit(int32(k)) }},
		{"f", "float64", func(k int64) ursus.Expr { return ursus.Lit(float64(k)) }},
		{"s", "string", func(k int64) ursus.Expr { return ursus.Lit(pageStr(k)) }},
	}
	var out []prunePred
	for _, col := range cols {
		for g := range pageGroups {
			base := pageKey(g, 0)
			gap := []int64{base + 1_000_000, base + 2_500_000, base + 4_999_999, base + pageRows/2}
			held := []int64{base, base + 100, base + 1023, base + 1024, base + pageRows/2 - 1,
				pageKey(g, pageRows/2), pageKey(g, pageRows-1)}
			for _, k := range gap {
				out = append(out,
					prunePred{name: fmt.Sprintf("%s == gap %d", col.name, k), pred: c(col.name).Eq(col.lit(k)), skips: col.class},
					prunePred{name: fmt.Sprintf("%s < gap %d", col.name, k), pred: c(col.name).Lt(col.lit(k))},
					prunePred{name: fmt.Sprintf("%s > gap %d", col.name, k), pred: c(col.name).Gt(col.lit(k))})
			}
			for _, k := range held {
				// Every comparison in the middle group, equality in the others: the
				// differential ran some 1,300 scans, and past the race job's 40
				// minutes (step 562).
				for _, op := range cmpOps {
					if g == 1 || op.name == "==" {
						out = append(out, prunePred{name: fmt.Sprintf("%s %s %d", col.name, op.name, k),
							pred: op.of(c(col.name), col.lit(k))})
					}
				}
			}
			out = append(out, prunePred{name: fmt.Sprintf("%s flipped, gap of group %d", col.name, g),
				pred: col.lit(gap[0]).Eq(c(col.name)), skips: col.class})
		}
	}
	for g := range pageGroups {
		base := pageKey(g, 0)
		out = append(out,
			prunePred{name: fmt.Sprintf("i is_in gap, group %d", g), skips: "is_in",
				pred: c("i").IsIn(base+1_000_000, base+3_000_000)},
			prunePred{name: fmt.Sprintf("s is_in gap, group %d", g), skips: "is_in",
				pred: c("s").IsIn(pageStr(base+1_000_000), pageStr(base+3_000_000))},
			prunePred{name: fmt.Sprintf("i is_in gap and held, group %d", g),
				pred: c("i").IsIn(base+1_000_000, base+200)},
			prunePred{name: fmt.Sprintf("i == gap and s == held, group %d", g), skips: "int64",
				pred: c("i").Eq(base + 2_000_000).And(c("s").Eq(ursus.Lit(pageStr(base))))},
			prunePred{name: fmt.Sprintf("i == gap or i32 == gap, group %d", g), skips: "int64",
				pred: c("i").Eq(base + 2_000_000).Or(c("i32").Eq(int32(base + 3_000_000)))},
		)
	}
	return out
}

// TestParquetPageIndexPruningAgreesWithoutIt: every generated comparison and is_in
// over pageFrame, written with a page index, answers as the file read whole and
// filtered in memory does, with one thread and with four; and each class skips more
// row groups than the same file written without the index, whose statistics allow
// every key in a group's gap: the skips beyond are the column indexes'.
func TestParquetPageIndexPruningAgreesWithoutIt(t *testing.T) {
	lf := pageFrame()
	dir := t.TempDir()
	preds := pagePreds()
	skipped := map[bool]map[string]int{}
	for _, index := range []bool{true, false} {
		path := sinkParquet(t, dir, fmt.Sprintf("pages-%v.parquet", index), lf, pageOptions(index)...)
		whole, err := ursus.ScanParquet(path, ursus.WithPruning(false)).
			Collect(t.Context(), ursus.WithOptFlags(ursus.NoOptFlags()))
		if err != nil {
			t.Fatal(err)
		}
		skipped[index] = map[string]int{}
		for k, p := range preds {
			src := parquet.New([]parquet.Opener{fileOpener(t, path)}, path, parquet.DefaultOptions())
			threads := 1 + 3*(k%2)
			on, errOn := ursus.Scan(src).Filter(p.pred).
				Collect(t.Context(), ursus.WithVerify(), ursus.WithThreads(threads))
			off, errOff := whole.Filter(t.Context(), p.pred)
			switch {
			case errOn != nil || errOff != nil:
				if (errOn == nil) != (errOff == nil) || kindOf(errOn) != kindOf(errOff) {
					t.Errorf("index %v, %s: errors differ: %v vs %v", index, p.name, errOn, errOff)
				}
			default:
				if diff := framesDiffer(t, on, off, ursustest.CheckNullability()); diff != "" {
					t.Errorf("index %v, %s (%d threads): %s", index, p.name, threads, firstLine(diff))
				}
			}
			if _, s := src.RowGroupStats(); p.skips != "" {
				skipped[index][p.skips] += s
			}
		}
	}
	for _, class := range []string{"int64", "int32", "float64", "string", "is_in"} {
		if skipped[true][class] <= skipped[false][class] {
			t.Errorf("%s: %d row groups skipped with a page index, %d without: the index ruled out none",
				class, skipped[true][class], skipped[false][class])
		}
	}
	t.Logf("%d predicates; skipped with the index %v, without %v", len(preds), skipped[true], skipped[false])
}

// TestParquetPageIndexWritten: WithPageIndex writes a column index and an offset
// index of every column chunk, each of more than one page where pages close every
// 1024 rows, and arrow-go reads both; without it, none is written; either file reads
// back as the frame written.
func TestParquetPageIndexWritten(t *testing.T) {
	ctx := t.Context()
	lf := pageFrame()
	want, err := lf.Collect(ctx)
	if err != nil {
		t.Fatal(err)
	}
	for _, index := range []bool{true, false} {
		var b bytes.Buffer
		if err := lf.WriteParquet(ctx, &b, pageOptions(index)...); err != nil {
			t.Fatal(err)
		}
		r, err := file.NewParquetReader(bytes.NewReader(b.Bytes()))
		if err != nil {
			t.Fatal(err)
		}
		for g := range r.NumRowGroups() {
			rg := r.MetaData().RowGroup(g)
			pages, err := r.GetPageIndexReader().RowGroup(g)
			if err != nil {
				t.Fatal(err)
			}
			for c := range rg.NumColumns() {
				cc, err := rg.ColumnChunk(c)
				if err != nil {
					t.Fatal(err)
				}
				hasCI, hasOI := cc.GetColumnIndexLocation() != nil, cc.GetOffsetIndexLocation() != nil
				if hasCI != index || hasOI != index {
					t.Errorf("index %v, group %d, column %d: column index %v, offset index %v", index, g, c, hasCI, hasOI)
					continue
				}
				if !index {
					continue
				}
				ci, err := pages.GetColumnIndex(c)
				if err != nil || ci == nil || len(ci.GetNullPages()) < 2 {
					t.Errorf("group %d, column %d: arrow-go reads a column index %v of %v pages, %v",
						g, c, ci != nil, ci != nil && len(ci.GetNullPages()) >= 2, err)
				}
				if oi, err := pages.GetOffsetIndex(c); err != nil || oi == nil {
					t.Errorf("group %d, column %d: arrow-go reads no offset index: %v", g, c, err)
				}
			}
		}
		r.Close()
		got, err := ursus.ScanParquetBytes(b.Bytes(), "pages.parquet").Collect(ctx)
		if err != nil {
			t.Fatal(err)
		}
		ursustest.AssertFrameEqual(t, got, want)
	}
}

// TestParquetPageIndexOptionIsRefused: a data page size of 0 or less, and a page
// index asked for with the statistics off, are refused before anything is written.
func TestParquetPageIndexOptionIsRefused(t *testing.T) {
	ctx := t.Context()
	lf := pageFrame()
	for _, c := range []struct {
		what string
		opts []ursus.ParquetSinkOption
	}{
		{"a page size of 0", []ursus.ParquetSinkOption{ursus.WithDataPageSize(0)}},
		{"a negative page size", []ursus.ParquetSinkOption{ursus.WithDataPageSize(-5)}},
		{"a page index without statistics", []ursus.ParquetSinkOption{ursus.WithPageIndex(true), ursus.WithStatistics(false)}},
	} {
		path := filepath.Join(t.TempDir(), "refused.parquet")
		err := lf.SinkParquet(ctx, path, c.opts...)
		if !errors.Is(err, ursus.ErrValue) {
			t.Errorf("%s: %v, not a value error", c.what, err)
		}
		if _, statErr := os.Stat(path); !errors.Is(statErr, os.ErrNotExist) {
			t.Errorf("%s: refused, and a file written: %v", c.what, statErr)
		}
	}
}
