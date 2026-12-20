package ursus_test

import (
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/advenn/ursus"
	"github.com/advenn/ursus/internal/fuzzcheck"
	"github.com/advenn/ursus/ursustest"
)

// sqlRow is a row of the frame the SQL tests query.
type sqlRow struct {
	ID int64   `ursus:"id"`
	K  *string `ursus:"k"`
	V  *int64  `ursus:"v"`
}

func sqlFrame() *ursus.LazyFrame {
	str := func(s string) *string { return &s }
	num := func(n int64) *int64 { return &n }
	return ursus.FromRows([]sqlRow{
		{ID: 1, K: str("a"), V: num(4)}, {ID: 2, K: str("b"), V: nil}, {ID: 3, K: nil, V: num(-2)},
		{ID: 4, K: str("a"), V: num(9)}, {ID: 5, K: str("b"), V: num(0)},
	})
}

// TestSQLMatchesTheDSL (step 576): a SQL query over LazyFrame.SQL's self answers as
// the DSL query it names, a differential: grouped, filtered, ordered with nulls
// last, and its parameters bound as literals.
func TestSQLMatchesTheDSL(t *testing.T) {
	ctx := t.Context()
	lf := sqlFrame()
	c := ursus.Col
	got, err := lf.SQL(ctx, `SELECT k, sum(v) AS total, count(*) AS n FROM self WHERE id > $1 GROUP BY k ORDER BY k`, 1)
	if err != nil {
		t.Fatal(err)
	}
	want := lf.Filter(c("id").Gt(1)).GroupBy(c("k")).
		Agg(c("v").Sum().Alias("total"), ursus.Len().Cast(ursus.Int64).Alias("n")).
		Sort(ursus.Asc(c("k")).NullsLast())
	g, err := got.Collect(ctx)
	if err != nil {
		t.Fatal(err)
	}
	w, err := want.Collect(ctx)
	if err != nil {
		t.Fatal(err)
	}
	ursustest.AssertFrameEqual(t, g, w)
}

// TestSQLRefusals (step 576): what a query cannot be is refused with its kind, at
// the place the query names it: the column each case's mark begins at.
func TestSQLRefusals(t *testing.T) {
	sc := ursus.NewSQLContext()
	if err := sc.Register("Things", sqlFrame()); err != nil {
		t.Fatal(err)
	}
	cases := []struct {
		query string
		kind  error
		mark  string // the text the refusal points at
	}{
		{"SELECT nope FROM things", ursus.ErrSchema, "nope"},
		{"SELECT id FROM thing", ursus.ErrSchema, "thing"},
		{"SELECT id FROM things WHERE", ursus.ErrValue, ""},
		{"SELECT id,\n  sum(v) FROM things", ursus.ErrValue, "id"},
		{"SELECT id FROM things WHERE sum(v) > 1", ursus.ErrValue, "sum"},
		{"SELECT id FROM things WHERE k", ursus.ErrType, "k"},
		{"SELECT id FROM things ORDER BY 7", ursus.ErrValue, "7"},
		{"SELECT id FROM things WHERE id = 'x' || 1", ursus.ErrType, "="},
		{"SELECT id FROM things LIMIT $1", ursus.ErrValue, "$1"},
		{"SELECT id FROM things WHERE id > ? AND id < $2", ursus.ErrValue, "$2"},
		{"SELECT id FROM things /* open", ursus.ErrValue, "/*"},
		{"SELECT 'open FROM things", ursus.ErrValue, "'open"},
		{"SELECT id FROM things ORDER BY id NULLS MIDDLE", ursus.ErrValue, "MIDDLE"},
		{"SELECT CAST(id AS DECIMAL(40, 2)) FROM things", ursus.ErrValue, "DECIMAL"},
		{"SELECT id FROM things JOIN things USING (id)", ursus.ErrValue, "things USING"},
		{"SELECT id FROM things a JOIN things b ON a.id = b.id", ursus.ErrSchema, "id"},
		{"SELECT a.id FROM things a NATURAL JOIN things b", ursus.ErrUnsupported, "NATURAL"},
		{"SELECT a.id FROM things a FULL JOIN things b ON a.id < b.id", ursus.ErrUnsupported, "<"},
		{"SELECT a.id FROM things a LEFT JOIN things b ON a.id = b.id AND a.v > 0", ursus.ErrUnsupported, "> 0"},
		{"SELECT a.id FROM things a JOIN things b USING (nope)", ursus.ErrSchema, "nope"},
		{"WITH x AS (SELECT id FROM things), x AS (SELECT id FROM things) SELECT id FROM x", ursus.ErrValue, "x AS (SELECT id FROM things) SELECT"},
		{"SELECT k FROM (SELECT id FROM things) AS s (k, l)", ursus.ErrValue, "(SELECT"},
		{"SELECT id FROM things WHERE k LIKE v", ursus.ErrUnsupported, "v"},
		{"COPY things TO 'x.csv'", ursus.ErrUnsupported, "COPY"},
		{"SELECT * FROM 'x.parquet'", ursus.ErrUnsupported, "'x.parquet'"},
		{"SELECT getenv('HOME') FROM things", ursus.ErrUnsupported, "getenv"},
		// QUALIFY's alias for a select item that names no column, and a chain of
		// aliases: refused where the select item is, not bound for ever (step 581).
		{"SELECT r FROM things QUALIFY r = 2 ORDER BY R", ursus.ErrSchema, "r FROM"},
		{"SELECT r FROM things QUALIFY zz", ursus.ErrSchema, "zz"},
		{"SELECT id AS a, a AS b FROM things QUALIFY b > 1", ursus.ErrSchema, "a AS b"},
		{"SELECT " + strings.Repeat("(", 300) + "1" + strings.Repeat(")", 300), ursus.ErrValue, ""},
	}
	for _, tc := range cases {
		t.Run(tc.query[:min(len(tc.query), 40)], func(t *testing.T) {
			_, err := sc.Execute(t.Context(), tc.query)
			if !errors.Is(err, tc.kind) {
				t.Fatalf("refused with %v, not as %v", err, tc.kind)
			}
			var se *ursus.SQLError
			if !errors.As(err, &se) {
				t.Fatalf("%v is no *ursus.SQLError", err)
			}
			if tc.mark == "" {
				return
			}
			line, col := placeOf(tc.query, tc.mark)
			if se.Line != line || se.Column != col {
				t.Fatalf("refused at %d:%d, not at %q's place %d:%d: %v", se.Line, se.Column, tc.mark, line, col, err)
			}
			var pub *ursus.Error
			if !errors.As(err, &pub) || !strings.Contains(err.Error(), fmt.Sprintf("line %d, column %d", line, col)) {
				t.Fatalf("%v names no place, or is no *ursus.Error", err)
			}
		})
	}
}

// placeOf is the line and column, from 1, at which mark first begins in q.
func placeOf(q, mark string) (int, int) {
	i := strings.Index(q, mark)
	before := q[:i]
	line := strings.Count(before, "\n") + 1
	return line, len([]rune(before[strings.LastIndex(before, "\n")+1:])) + 1
}

// TestSQLContextTables (step 576): a name registered twice, whatever its case, is
// one table; Unregister removes it; a query binds against the tables registered when
// it began, while others register and unregister around it.
func TestSQLContextTables(t *testing.T) {
	ctx := t.Context()
	sc := ursus.NewSQLContext()
	lf := sqlFrame()
	for _, name := range []string{"things", "THINGS", "other"} {
		if err := sc.Register(name, lf); err != nil {
			t.Fatal(err)
		}
	}
	if tables := sc.Tables(); len(tables) != 2 || tables[0] != "THINGS" {
		t.Fatalf("tables %v: a name registered again, in another case, replaces the first", tables)
	}
	if !sc.Unregister("Other") || sc.Unregister("other") {
		t.Fatal("Unregister removes a table once, whatever its name's case")
	}
	if err := sc.Register("x", nil); !errors.Is(err, ursus.ErrValue) {
		t.Fatalf("a nil frame: %v", err)
	}
	want, err := lf.Collect(ctx)
	if err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	for i := range 8 {
		wg.Go(func() {
			name := fmt.Sprintf("t%d", i)
			if err := sc.Register(name, lf); err != nil {
				t.Error(err)
			}
			q, err := sc.Execute(ctx, "SELECT * FROM things ORDER BY id")
			if err != nil {
				t.Error(err)
				return
			}
			got, err := q.Collect(ctx)
			if err != nil {
				t.Error(err)
				return
			}
			ursustest.AssertFrameEqual(t, got, want)
			sc.Unregister(name)
		})
	}
	wg.Wait()
}

// TestSQLChainsBindInTime (step 584, the v0.10 audit's H1): a chain of the
// constructs that name an operand more than once binds in time, answered or
// refused as too large, never bound for minutes. Integer % is x - (x // y) * y,
// float % names x four times; BETWEEN, an IN list and a simple CASE bind their
// operand once now.
func TestSQLChainsBindInTime(t *testing.T) {
	between, in, kase := "v", "v", "v"
	for range 22 {
		between = "CAST(" + between + " BETWEEN 0 AND 5 AS BIGINT)"
		in = "CAST(" + in + " IN (0, 1, 2) AS BIGINT)"
		kase = "CASE " + kase + " WHEN 0 THEN 1 WHEN 1 THEN 0 ELSE 2 END"
	}
	queries := []string{
		"SELECT v" + strings.Repeat(" % 7", 24) + " AS x FROM self",
		"SELECT CAST(v AS DOUBLE)" + strings.Repeat(" % 7", 12) + " AS x FROM self",
		"SELECT " + between + " AS x FROM self",
		"SELECT " + in + " AS x FROM self",
		"SELECT " + kase + " AS x FROM self",
		"SELECT v" + strings.Repeat(" % 7", 6) + " AS x FROM self",
	}
	for i, q := range queries {
		fuzzcheck.Run(t, fuzzcheck.Limits{Wall: 20 * time.Second, Alloc: 1 << 30, API: true}, func() error {
			lf, err := sqlFrame().SQL(t.Context(), q)
			if err == nil {
				_, err = lf.Collect(t.Context())
			}
			if err != nil && !errors.Is(err, ursus.ErrUnsupported) {
				t.Errorf("query %d: %v", i, err)
			}
			if i == len(queries)-1 && err != nil {
				t.Errorf("a chain of six %% is refused: %v", err)
			}
			return nil
		})
	}
}

// TestSQLZeroContext (step 584, the v0.10 audit's H2): the zero SQLContext is an
// empty one; Register on it does not panic.
func TestSQLZeroContext(t *testing.T) {
	var sc ursus.SQLContext
	if err := sc.Register("t", sqlFrame()); err != nil {
		t.Fatal(err)
	}
	lf, err := sc.Execute(t.Context(), "SELECT count(*) AS n FROM t")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := lf.Collect(t.Context()); err != nil {
		t.Fatal(err)
	}
}
