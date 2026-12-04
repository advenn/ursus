package ursus_test

// Step 562, P6 of context_files/v0.9-scope.md: an engine's Parquet footer cache.
// Every query answers on an engine with the cache as on one without, run after run;
// the cache is seen to answer; a file rewritten is read anew; and queries share it
// from many goroutines.

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/advenn/ursus"
)

// footerFiles writes n files of frames that differ, in their row groups of 50 rows,
// into a directory of their own, and returns it.
func footerFiles(t *testing.T, n int) string {
	t.Helper()
	dir := t.TempDir()
	for k := range n {
		footerFile(t, filepath.Join(dir, fmt.Sprintf("part-%d.parquet", k)), k, 200)
	}
	return dir
}

// footerFile writes the k'th frame of rows rows to path.
func footerFile(t *testing.T, path string, k, rows int) {
	t.Helper()
	ids, s := make([]int64, rows), make([]string, rows)
	for j := range ids {
		ids[j] = int64(k*1000 + j)
		s[j] = fmt.Sprintf("v%d-%d", k, j%7)
	}
	lf := ursus.Frame(ursus.Values("id", ids), ursus.Values("s", s))
	if err := lf.SinkParquet(t.Context(), path, ursus.WithRowGroupRows(50)); err != nil {
		t.Fatal(err)
	}
}

// footerQueries are queries over dir: whole, projected, filtered so row groups are
// skipped, aggregated, and of no columns.
func footerQueries(dir string) map[string]func() *ursus.LazyFrame {
	scan := func() *ursus.LazyFrame { return ursus.ScanParquet(dir) }
	return map[string]func() *ursus.LazyFrame{
		"whole":     scan,
		"projected": func() *ursus.LazyFrame { return scan().Select(ursus.Col("s")) },
		"filtered":  func() *ursus.LazyFrame { return scan().Filter(ursus.Col("id").Gt(int64(1120))) },
		"grouped": func() *ursus.LazyFrame {
			return scan().GroupBy(ursus.Col("s")).Agg(ursus.Col("id").Sum()).Sort(ursus.Asc(ursus.Col("s")))
		},
		"counted": func() *ursus.LazyFrame { return scan().Select(ursus.Len()) },
	}
}

// TestEngineFooterCacheAnswersAsWithout: every footerQueries query, with one thread
// and four, three times over on an engine with a footer cache, answers as on an
// engine without; after the first round the cache answers, and keeps a footer of
// each file.
func TestEngineFooterCacheAnswersAsWithout(t *testing.T) {
	ctx := t.Context()
	const files = 3
	dir := footerFiles(t, files)
	cached, plain := ursus.NewEngine(ursus.WithEngineFooterCache(1<<20)), ursus.NewEngine()
	for round := range 3 {
		for name, q := range footerQueries(dir) {
			for _, threads := range []int{1, 4} {
				got, err := q().Collect(ctx, ursus.WithEngine(cached), ursus.WithThreads(threads))
				if err != nil {
					t.Fatalf("round %d, %s, %d threads, cached: %v", round, name, threads, err)
				}
				want, err := q().Collect(ctx, ursus.WithEngine(plain), ursus.WithThreads(threads))
				if err != nil {
					t.Fatal(err)
				}
				if diff := framesDiffer(t, got, want); diff != "" {
					t.Errorf("round %d, %s, %d threads: %s", round, name, threads, firstLine(diff))
				}
			}
		}
		if s := cached.Stats(); round > 0 && s.FooterCacheHits == 0 {
			t.Errorf("round %d: no footer from the cache (%+v)", round, s)
		}
	}
	if s := cached.Stats(); s.FooterCacheFooters != files || s.FooterCacheBytes <= 0 {
		t.Errorf("the cache keeps %d footers of %d bytes, of %d files", s.FooterCacheFooters, s.FooterCacheBytes, files)
	}
	if s := plain.Stats(); s.FooterCacheHits+s.FooterCacheMisses != 0 || s.FooterCacheFooters != 0 {
		t.Errorf("an engine without a cache counts %+v", s)
	}
}

// TestEngineFooterCacheReadsARewrittenFile: a file rewritten with other rows, then
// with the same bytes and a later modification time, is read anew each time, as an
// engine without the cache reads it, never from the footer kept for its old bytes.
func TestEngineFooterCacheReadsARewrittenFile(t *testing.T) {
	ctx := t.Context()
	dir := footerFiles(t, 2)
	path := filepath.Join(dir, "part-1.parquet")
	cached, plain := ursus.NewEngine(ursus.WithEngineFooterCache(1<<20)), ursus.NewEngine()
	check := func(what string) {
		t.Helper()
		got, err := ursus.ScanParquet(dir).Collect(ctx, ursus.WithEngine(cached))
		if err != nil {
			t.Fatalf("%s: %v", what, err)
		}
		want, err := ursus.ScanParquet(dir).Collect(ctx, ursus.WithEngine(plain))
		if err != nil {
			t.Fatal(err)
		}
		if diff := framesDiffer(t, got, want); diff != "" {
			t.Errorf("%s: %s", what, firstLine(diff))
		}
	}
	check("first read")
	check("second read")
	misses := cached.Stats().FooterCacheMisses
	footerFile(t, path, 7, 310) // other rows, another size
	later := time.Now().Add(time.Hour)
	if err := os.Chtimes(path, later, later); err != nil {
		t.Fatal(err)
	}
	check("rewritten")
	if cached.Stats().FooterCacheMisses == misses {
		t.Error("a rewritten file's footer was not read anew")
	}
	misses = cached.Stats().FooterCacheMisses
	later = later.Add(time.Hour)
	if err := os.Chtimes(path, later, later); err != nil {
		t.Fatal(err)
	}
	check("touched")
	if cached.Stats().FooterCacheMisses == misses {
		t.Error("a file of a later modification time was taken for the old")
	}
}

// TestEngineFooterCacheKeysParquetFiles: ScanParquetFrom's files with a Key are kept
// and answered from the cache, as an engine without one answers; without a Key they
// are not looked up at all.
func TestEngineFooterCacheKeysParquetFiles(t *testing.T) {
	ctx := t.Context()
	dir := footerFiles(t, 2)
	files := func(keyed bool) []ursus.ParquetFile {
		var out []ursus.ParquetFile
		for k := range 2 {
			b, err := os.ReadFile(filepath.Join(dir, fmt.Sprintf("part-%d.parquet", k)))
			if err != nil {
				t.Fatal(err)
			}
			f := ursus.ParquetFile{Name: fmt.Sprintf("part-%d", k),
				Open: func(context.Context) (io.ReaderAt, int64, error) { return bytes.NewReader(b), int64(len(b)), nil }}
			if keyed {
				f.Key = fmt.Sprintf("bucket/part-%d@v1", k)
			}
			out = append(out, f)
		}
		return out
	}
	for _, keyed := range []bool{true, false} {
		cached, plain := ursus.NewEngine(ursus.WithEngineFooterCache(1<<20)), ursus.NewEngine()
		for range 2 {
			got, err := ursus.ScanParquetFrom(files(keyed)).Collect(ctx, ursus.WithEngine(cached))
			if err != nil {
				t.Fatal(err)
			}
			want, err := ursus.ScanParquetFrom(files(keyed)).Collect(ctx, ursus.WithEngine(plain))
			if err != nil {
				t.Fatal(err)
			}
			if diff := framesDiffer(t, got, want); diff != "" {
				t.Errorf("keyed %v: %s", keyed, firstLine(diff))
			}
		}
		s := cached.Stats()
		if keyed && (s.FooterCacheHits == 0 || s.FooterCacheFooters != 2) {
			t.Errorf("keyed files: %+v", s)
		}
		if !keyed && s.FooterCacheHits+s.FooterCacheMisses+int64(s.FooterCacheFooters) != 0 {
			t.Errorf("files of no key were looked up or kept: %+v", s)
		}
	}
}

// TestEngineFooterCacheSharedAndTiny: queries on many goroutines share one cache and
// answer as without it; a cache too small for any footer keeps none and answers too.
func TestEngineFooterCacheSharedAndTiny(t *testing.T) {
	ctx := t.Context()
	dir := footerFiles(t, 4)
	want, err := footerQueries(dir)["grouped"]().Collect(ctx, ursus.WithEngine(ursus.NewEngine()))
	if err != nil {
		t.Fatal(err)
	}
	for _, budget := range []int64{1 << 20, 1} {
		e := ursus.NewEngine(ursus.WithEngineFooterCache(budget))
		var wg sync.WaitGroup
		errs := make(chan string, 16)
		for g := range 8 {
			wg.Go(func() {
				for range 3 {
					got, err := footerQueries(dir)["grouped"]().Collect(ctx, ursus.WithEngine(e),
						ursus.WithThreads(1+g%3))
					if err != nil {
						errs <- err.Error()
						return
					}
					if diff := framesDiffer(t, got, want); diff != "" {
						errs <- firstLine(diff)
						return
					}
				}
			})
		}
		wg.Wait()
		close(errs)
		for msg := range errs {
			t.Errorf("budget %d: %s", budget, msg)
		}
		if s := e.Stats(); budget == 1 && s.FooterCacheFooters != 0 {
			t.Errorf("a cache of one byte keeps %d footers", s.FooterCacheFooters)
		}
	}
}
