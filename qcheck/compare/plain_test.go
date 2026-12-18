package compare

import (
	"context"
	"fmt"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"

	"github.com/advenn/ursus"
	"github.com/advenn/ursus/qcheck/ast"
	"github.com/advenn/ursus/qcheck/build"
	"github.com/advenn/ursus/qcheck/model"
)

// ursusPlain is plain SQL's stand-in for DuckDB (step 580), which only CI links:
// it answers the SQL in ursus's own SQLContext at the reference configuration, one
// record a table, and hands the answer over through Arrow in DuckDB's types, so
// RunPlain, FromArrow and the comparator run as they do against DuckDB. corrupt,
// when set, changes its answer once read.
type ursusPlain struct {
	tables  []*model.Table
	corrupt func(a *Answer)
}

func (e *ursusPlain) LoadPlain(tables []*model.Table) error { e.tables = tables; return nil }

func (e *ursusPlain) Query(ctx context.Context, text string) (*arrow.Schema, []arrow.RecordBatch, error) {
	sc := ursus.NewSQLContext()
	for _, t := range e.tables {
		if err := sc.Register(t.Name, ursus.ScanArrowRecords(t.Rec)); err != nil {
			return nil, nil, err
		}
	}
	lf, err := sc.Execute(ctx, text)
	if err != nil {
		return nil, nil, err
	}
	df, err := lf.Collect(ctx, build.Options(model.Reference())...)
	if err != nil {
		return nil, nil, err
	}
	names := df.Columns()
	cols := make([]ast.Column, len(names))
	for j, name := range names {
		cols[j] = ast.Column{Name: name, Type: build.TypeOf(df.ColumnAt(j).DType())}
		if cols[j].Type == model.Invalid {
			return nil, nil, fmt.Errorf("column %q of %s", name, df.ColumnAt(j).DType())
		}
	}
	a, err := FromUrsus(df, cols)
	if err != nil {
		return nil, nil, err
	}
	if e.corrupt != nil {
		e.corrupt(a)
	}
	return toArrowAs(a, plainType)
}

// TestRunPlainAgainstUrsus runs plain SQL's whole loop, sqlplain's SQL, ursus's
// SQLContext under fuzzcheck in the case's configuration, FromArrow and the
// comparator, against ursus's SQLContext at the reference through DuckDB's Arrow
// types: it must find nothing, so a finding against DuckDB is never the loop's
// own, and compare a fifth of the cases at least.
func TestRunPlainAgainstUrsus(t *testing.T) {
	rep := RunPlain(PlainOptions{Seed: teethSeed, Cases: 400, Engine: &ursusPlain{}})
	t.Logf("\n%s", rep.Summary())
	for _, f := range rep.Findings {
		t.Error(f)
	}
	if rep.Compared < rep.Cases/5 {
		t.Errorf("only %d of %d cases compared", rep.Compared, rep.Cases)
	}
}

// TestRunPlainTeeth: an engine answer with one integer cell changed, a 0 to 1 and
// any other to 0, which every integer type holds, is found in every case it is
// applied to.
func TestRunPlainTeeth(t *testing.T) {
	applied := 0
	moved := func(a *Answer) {
		for j, typ := range a.Types {
			if !typ.IsInt() {
				continue
			}
			for r, c := range a.Cells[j] {
				if c == "" {
					continue
				}
				a.Cells[j][r] = "v0"
				if c == "v0" {
					a.Cells[j][r] = "v1"
				}
				applied++
				return
			}
		}
	}
	rep := RunPlain(PlainOptions{Seed: teethSeed, Cases: 120, Engine: &ursusPlain{corrupt: moved}})
	found := 0
	for _, f := range rep.Findings {
		if f.Kind == KindMismatch {
			found++
		}
	}
	t.Logf("applied in %d cases; found %d", applied, found)
	if applied == 0 || found != applied {
		t.Errorf("applied in %d cases, found %d", applied, found)
	}
}
