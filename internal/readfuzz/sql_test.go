package readfuzz_test

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/advenn/ursus"
	"github.com/advenn/ursus/internal/fuzzcheck"
)

// sqlFuzzRow is a row of the table FuzzSQL's queries name, t.
type sqlFuzzRow struct {
	ID  int64     `ursus:"id"`
	I32 *int32    `ursus:"i32"`
	F   *float64  `ursus:"f"`
	S   *string   `ursus:"s"`
	B   *bool     `ursus:"b"`
	D   time.Time `ursus:"d"`
}

// sqlFuzzContext is a SQLContext of t: six rows, a null in each nullable column.
func sqlFuzzContext(t testing.TB) *ursus.SQLContext {
	i32 := func(v int32) *int32 { return &v }
	f64 := func(v float64) *float64 { return &v }
	str := func(v string) *string { return &v }
	bl := func(v bool) *bool { return &v }
	day := func(d int) time.Time { return time.Date(2020, 1, d, 0, 0, 0, 0, time.UTC) }
	rows := []sqlFuzzRow{
		{1, i32(3), f64(1.5), str("a"), bl(true), day(1)},
		{2, nil, f64(-2), str("bb"), bl(false), day(2)},
		{3, i32(-7), nil, str(""), nil, day(3)},
		{4, i32(3), f64(0), nil, bl(true), day(4)},
		{5, i32(2147483647), f64(1e300), str("a'b"), bl(false), day(5)},
		{6, i32(0), f64(-0.25), str("zz"), bl(true), day(6)},
	}
	sc := ursus.NewSQLContext()
	lf := ursus.FromRows(rows).WithColumns(ursus.Col("d").Cast(ursus.Date))
	if err := sc.Register("t", lf); err != nil {
		t.Fatal(err)
	}
	return sc
}

// sqlSeeds are FuzzSQL's seeds: every query of the recorded SQL corpus
// (testdata/oracle/sqlcorpus.json) and the bench's PDS-H and h2o SQL.
func sqlSeeds(f *testing.F) []string {
	var out []string
	if b, err := os.ReadFile("../../testdata/oracle/sqlcorpus.json"); err == nil {
		var doc struct {
			Cases []struct {
				Params struct {
					SQL string `json:"sql"`
				} `json:"params"`
			} `json:"cases"`
		}
		if err := json.Unmarshal(b, &doc); err != nil {
			f.Fatal(err)
		}
		for _, c := range doc.Cases {
			out = append(out, c.Params.SQL)
		}
	}
	paths, err := filepath.Glob("../../bench/engines/sql/*/*.sql")
	if err != nil {
		f.Fatal(err)
	}
	for _, p := range paths {
		b, err := os.ReadFile(p)
		if err != nil {
			f.Fatal(err)
		}
		out = append(out, string(b))
	}
	return append(out, "SELECT id, i32 + 1, f / 2, s || 'x', d FROM t WHERE b ORDER BY id DESC NULLS FIRST LIMIT 3")
}

// FuzzSQL (step 576): a query the fuzzer makes, parsed and bound over t, and run
// where it binds, inside fuzzcheck.Run: no panic, no hang, no internal error, no
// goroutine left behind, memory bounded by the query's size.
func FuzzSQL(f *testing.F) {
	for _, s := range sqlSeeds(f) {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, query string) {
		sc := sqlFuzzContext(t)
		ctx := t.Context()
		var lf *ursus.LazyFrame
		fuzzcheck.Run(t, limits(len(query)), func() error {
			var err error
			lf, err = sc.Execute(ctx, query)
			return err
		})
		if lf == nil {
			return
		}
		// A join of many tables is a question of capacity, not a bug: t's six rows
		// joined seven ways are 279,936.
		if plan, err := lf.Explain(ctx); err == nil && strings.Count(strings.ToLower(plan), "join") > 4 {
			return
		}
		fuzzcheck.Run(t, limits(len(query)), func() error {
			_, err := lf.Collect(ctx)
			return err
		})
	})
}
