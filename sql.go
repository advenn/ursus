package ursus

import (
	"context"
	"errors"
	"maps"
	"slices"
	"strconv"
	"strings"
	"sync"

	"github.com/advenn/ursus/internal/sql"
	"github.com/advenn/ursus/internal/uerr"
)

// SQL in DuckDB's dialect (step 576, context_files/v0.10-scope.md). A query is
// parsed by internal/sql and bound here, through the same LazyFrame and Expr API a
// caller writes, so a SQL query is the DSL query it names: it shares the optimizer,
// the memory budget and the spilling, and Explain shows its plan.
//
// The dialect is DuckDB's, the subset ursus's operations answer: what lies outside
// it is refused with ErrUnsupported, naming it. Inside SQL, DuckDB's semantics hold
// where ursus can give them cheaply (nulls sort last, an integer's / is a float,
// names match whatever their case, count is an Int64); feature-gaps.md §9 lists
// where ursus answers otherwise.

// SQLContext holds the tables a SQL query may name: LazyFrames, each registered
// under a name. Names are matched as DuckDB matches them, whatever their case. A
// SQLContext is safe for concurrent use: a query binds against the tables
// registered when it began.
//
// SQL reads only the tables registered: no file, no table function, nothing of the
// process's environment. A service may run SQL it did not write.
type SQLContext struct {
	mu     sync.RWMutex
	tables map[string]sqlTable // by the name folded to lower case
}

type sqlTable struct {
	name string
	lf   *LazyFrame
}

// NewSQLContext is a SQLContext of no tables.
func NewSQLContext() *SQLContext { return &SQLContext{tables: map[string]sqlTable{}} }

// Register makes lf the table name, in place of a table registered before under the
// name, whatever its case. A DataFrame registers as df.Lazy().
func (c *SQLContext) Register(name string, lf *LazyFrame) error {
	if name == "" {
		return uerr.New(uerr.KindValue, "sql", "a table's name is empty")
	}
	if lf == nil {
		return uerr.New(uerr.KindValue, "sql", "the table %q is a nil LazyFrame", name)
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.tables == nil {
		// The zero SQLContext is an empty one (the v0.10 audit's H2, step 584).
		c.tables = map[string]sqlTable{}
	}
	c.tables[foldName(name)] = sqlTable{name: name, lf: lf}
	return nil
}

// Unregister removes the table name, whatever its case, and reports whether there
// was one.
func (c *SQLContext) Unregister(name string) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	k := foldName(name)
	_, ok := c.tables[k]
	delete(c.tables, k)
	return ok
}

// Tables is the names of the tables registered, as registered, in order.
func (c *SQLContext) Tables() []string {
	c.mu.RLock()
	defer c.mu.RUnlock()
	out := make([]string, 0, len(c.tables))
	for _, t := range c.tables {
		out = append(out, t.name)
	}
	slices.Sort(out)
	return out
}

// Execute binds query, one SQL query in DuckDB's dialect, over the tables
// registered, and returns it as a LazyFrame: collect it, or go on with it as with
// any other. Binding reads the schemas of the tables the query names, which may be
// I/O, under ctx; nothing else runs until the result is collected.
//
// args are the values of the query's parameters, ? in order or $1, $2, …: each is
// bound as a literal, never as text, typed by where it stands where its own type
// leaves a choice (a time.Time compared with a DATE is a date). A value is of a kind
// Lit takes, or nil for a null.
//
// A refusal is a *SQLError where it has a place in the query: errors.Is matches its
// kind, ErrUnsupported for what lies outside the SQL ursus answers.
func (c *SQLContext) Execute(ctx context.Context, query string, args ...any) (*LazyFrame, error) {
	c.mu.RLock()
	snap := maps.Clone(c.tables)
	c.mu.RUnlock()
	return runSQL(ctx, query, args, func(name string) (sqlTable, bool) {
		t, ok := snap[foldName(name)]
		return t, ok
	}, func() []string {
		out := make([]string, 0, len(snap))
		for _, t := range snap {
			out = append(out, t.name)
		}
		return out
	})
}

// SQL binds query over lf, the table it names self, as SQLContext.Execute binds a
// query over its tables.
func (lf *LazyFrame) SQL(ctx context.Context, query string, args ...any) (*LazyFrame, error) {
	return runSQL(ctx, query, args, func(name string) (sqlTable, bool) {
		if foldName(name) == "self" && lf != nil {
			return sqlTable{name: "self", lf: lf}, true
		}
		return sqlTable{}, false
	}, func() []string { return []string{"self"} })
}

// SQLError is a SQL query's refusal at a place in it: its line and column, from 1,
// the column in characters. Err says what and why; errors.Is matches its kind
// through it, ErrValue for a query that is not SQL, ErrSchema for a name that names
// nothing, ErrUnsupported for SQL outside what ursus answers.
type SQLError struct {
	Line, Column int
	Err          error
}

func (e *SQLError) Error() string { return e.Err.Error() }

// Unwrap returns Err.
func (e *SQLError) Unwrap() error { return e.Err }

// bindPrefix is the prefix of the binder's own columns for query: __sql_, or
// __sql1_, __sql2_ … where the query's text holds it, as an alias may.
func bindPrefix(query string) string {
	text := strings.ToLower(query)
	prefix := "__sql_"
	for i := 1; strings.Contains(text, prefix); i++ {
		prefix = "__sql" + strconv.Itoa(i) + "_"
	}
	return prefix
}

func runSQL(ctx context.Context, query string, args []any, lookup func(string) (sqlTable, bool),
	names func() []string) (*LazyFrame, error) {
	if ctx == nil {
		return nil, uerr.New(uerr.KindValue, "sql", "the context is nil")
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	q, err := sql.Parse(query)
	if err != nil {
		return nil, sqlError(err)
	}
	b := &sqlBinder{ctx: ctx, lookup: lookup, names: names, args: args, used: make([]bool, len(args)), prefix: bindPrefix(query),
		subField: map[*sql.ScalarSub]string{}, bound: map[*sql.ColumnRef]sqlCol{}, winField: map[*sql.Func]string{}}
	lf, err := b.query(q)
	if err != nil {
		return nil, sqlError(err)
	}
	for i, u := range b.used {
		if !u {
			return nil, uerr.New(uerr.KindValue, "sql", "%d arguments are given, and the query has no parameter $%d", len(args), i+1)
		}
	}
	return lf, nil
}

// sqlError is err as a caller reads it: a *SQLError where it has a place.
func sqlError(err error) error {
	var e *sql.Error
	if errors.As(err, &e) {
		return &SQLError{Line: e.Pos.Line, Column: e.Pos.Col, Err: e.Err}
	}
	return err
}

// foldName is a name as DuckDB compares it: its ASCII letters in lower case.
func foldName(s string) string {
	for i := 0; i < len(s); i++ {
		if c := s[i]; c >= 'A' && c <= 'Z' {
			return strings.Map(func(r rune) rune {
				if r >= 'A' && r <= 'Z' {
					return r + 'a' - 'A'
				}
				return r
			}, s)
		}
	}
	return s
}
