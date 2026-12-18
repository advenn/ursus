//go:build duckdb

package duck

import (
	"slices"
	"testing"

	"github.com/advenn/ursus/qcheck/compare"
	"github.com/advenn/ursus/qcheck/shrink"
)

// TestPlainSmoke checks a fixed stretch of core cases in plain SQL (step 580):
// each query written by package sqlplain, answered by ursus's SQLContext and by
// DuckDB as the SQL oracle runs it. It must find nothing, and compare a fifth of
// the cases at least: the rest are excluded by sqlplain's rules, or DuckDB raised
// an overflow ursus wraps.
func TestPlainSmoke(t *testing.T) {
	if !Supported {
		t.Skip("DuckDB is not in this build")
	}
	d, err := OpenPlain()
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	rep := compare.RunPlain(compare.PlainOptions{Seed: smokeSeed, Cases: smokeCases, Engine: d})
	t.Logf("\n%s", rep.Summary())
	for _, f := range rep.Findings {
		t.Errorf("%s", f)
	}
	if rep.Compared < rep.Cases/5 {
		t.Errorf("%d of %d cases compared", rep.Compared, rep.Cases)
	}
}

// TestPlainSettingsAreEmitted: the settings an emitted plain script sets are the
// ones OpenPlain sets.
func TestPlainSettingsAreEmitted(t *testing.T) {
	if !slices.Equal(shrink.PlainSettings, PlainSettings) {
		t.Fatalf("shrink.PlainSettings %q, duck.PlainSettings %q", shrink.PlainSettings, PlainSettings)
	}
}
