package ursus_test

// The sqlcorpus group (step 576, v0.10-scope.md §5): DuckDB 1.5.5's answers to SQL,
// recorded by bench/scripts/oracle/sqlcorpus.py. Every case is one query,
// params["sql"], asked of SQLContext.Execute over the case's inputs, each registered
// under its name, with params["args"] its parameters. A case whose params name a
// refusal is SQL DuckDB answers and ursus refuses: ErrUnsupported, naming it.

import (
	"encoding/json"
	"errors"
	"os"
	"testing"

	"github.com/advenn/ursus"
)

func init() {
	b, err := os.ReadFile("testdata/oracle/sqlcorpus.json")
	if err != nil {
		return // not recorded yet: TestOracle finds no group to ask
	}
	var f struct {
		Cases []struct {
			Name string `json:"name"`
		} `json:"cases"`
	}
	if err := json.Unmarshal(b, &f); err != nil {
		return // TestOracle reports the file
	}
	reg := map[string]oracleQuery{}
	for _, c := range f.Cases {
		reg[c.Name] = sqlCorpusQuery
	}
	oracleGroups["sqlcorpus"] = reg
}

// sqlCorpusQuery asks ursus a sqlcorpus case's query.
func sqlCorpusQuery(in oracleInputs) *ursus.LazyFrame {
	t := in.t
	query, ok := in.params["sql"].(string)
	if !ok {
		t.Fatalf("the case holds no sql: %v", in.params)
	}
	sc := ursus.NewSQLContext()
	for name, lf := range in.frames {
		if err := sc.Register(name, lf); err != nil {
			t.Fatal(err)
		}
	}
	lf, err := sc.Execute(t.Context(), query, sqlArgs(t, in.params["args"])...)
	if refuse, ok := in.params["refuse"].(string); ok {
		if err == nil {
			t.Fatalf("answered, where ursus refuses %s", refuse)
		}
		if !errors.Is(err, ursus.ErrUnsupported) {
			t.Fatalf("refused as other than unsupported: %v", err)
		}
	}
	if err != nil {
		*in.failed = err
		return nil
	}
	return lf
}

// sqlArgs is a case's parameters as Go values: a JSON integer an int64, another
// number a float64.
func sqlArgs(t *testing.T, v any) []any {
	t.Helper()
	list, _ := v.([]any)
	out := make([]any, len(list))
	for i, a := range list {
		if n, ok := a.(json.Number); ok {
			if k, err := n.Int64(); err == nil {
				out[i] = k
				continue
			}
			x, err := n.Float64()
			if err != nil {
				t.Fatalf("argument %d: %v", i, err)
			}
			out[i] = x
			continue
		}
		out[i] = a
	}
	return out
}
