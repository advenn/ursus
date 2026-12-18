package sqlplain_test

import (
	"context"
	"errors"
	"slices"
	"testing"

	"github.com/advenn/ursus"
	"github.com/advenn/ursus/qcheck/ast"
	"github.com/advenn/ursus/qcheck/gen"
	"github.com/advenn/ursus/qcheck/sqlplain"
)

// bindSeed and bindCases are the stretch of core cases TestEmittedSQLBinds writes.
const (
	bindSeed  = 20261218
	bindCases = 400
)

// TestEmittedSQLBinds writes a stretch of core cases as plain SQL and binds each in
// ursus's SQLContext, without running it: every query written must bind, its
// columns the tree's, a Count's one column n. A fifth of the cases at least must be
// written, and every rule fired must be listed. The answers are checked against
// DuckDB by package duck's TestPlainSmoke and qcheck plain.
func TestEmittedSQLBinds(t *testing.T) {
	ctx := context.Background()
	excluded := map[string]int{}
	fired := map[string]int{}
	written := 0
	for i := range bindCases {
		c := gen.NewCoreCase(bindSeed + uint64(i))
		tables := c.TableMap()
		bq, _ := ast.BoundedAll(c.Query)
		s, err := sqlplain.Emit(bq, tables)
		var ex *sqlplain.Excluded
		switch {
		case errors.As(err, &ex):
			excluded[ex.Rule]++
			continue
		case err != nil:
			t.Fatalf("seed %d: %v", c.Seed, err)
		}
		written++
		for id, n := range s.Fired {
			fired[id] += n
		}
		sc := ursus.NewSQLContext()
		for _, tb := range c.Tables {
			if err := sc.Register(tb.Name, ursus.ScanArrowRecords(tb.Rec)); err != nil {
				t.Fatal(err)
			}
		}
		lf, err := sc.Execute(ctx, s.Text)
		if err != nil {
			t.Errorf("seed %d: ursus refused to bind:\n%v\n%s", c.Seed, err, s.Text)
			continue
		}
		schema, err := lf.CollectSchema(ctx)
		if err != nil {
			t.Errorf("seed %d: %v\n%s", c.Seed, err, s.Text)
			continue
		}
		got, want := schema.Names(), []string(nil)
		if c.Query.Count {
			want = []string{"n"}
		} else {
			info, err := ast.Schema(bq.Root, tables)
			if err != nil {
				t.Fatal(err)
			}
			for _, col := range info.Cols {
				want = append(want, col.Name)
			}
		}
		if !slices.Equal(got, want) {
			t.Errorf("seed %d: columns %v, the tree's %v\n%s", c.Seed, got, want, s.Text)
		}
	}
	t.Logf("%d of %d written; excluded %v; fired %v", written, bindCases, excluded, fired)
	if written < bindCases/5 {
		t.Errorf("%d of %d cases written", written, bindCases)
	}
	listed := map[string]bool{}
	for _, r := range sqlplain.Rules {
		listed[r.ID] = true
	}
	for id := range excluded {
		if !listed[id] {
			t.Errorf("rule %s excluded a query and is not listed", id)
		}
	}
	for id := range fired {
		if !listed[id] {
			t.Errorf("rule %s fired and is not listed", id)
		}
	}
}
