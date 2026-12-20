package ursus

import (
	"context"
	"fmt"
	"math"
	"strconv"
	"strings"

	"github.com/advenn/ursus/dtype"
	"github.com/advenn/ursus/internal/sql"
	"github.com/advenn/ursus/internal/uerr"
)

// The binder (v0.10-scope.md §3): a parsed query to a LazyFrame, through the public
// API. Columns are named in the plan by their frame's names; the columns the binder
// makes itself, a group's keys and aggregates and ORDER BY's hidden keys, are named
// __sql_…, and a final projection gives the result its names.

type sqlBinder struct {
	ctx    context.Context
	lookup func(string) (sqlTable, bool)
	names  func() []string
	args   []any
	used   []bool
	ctes   []map[string]*sqlCTE // WITH's queries, by folded name, the innermost last
	seq    int                  // numbers the columns the binder names
	// subField is the column a scalar subquery was joined in as.
	subField map[*sql.ScalarSub]string
	// aliases are the select list's expressions by their names, while QUALIFY binds.
	aliases map[string]sql.Expr
	// winField is the column a window function was computed as.
	winField map[*sql.Func]string
	// bound is a column a correlated predicate names inside its subquery: the
	// column of the subquery's frame it is.
	bound map[*sql.ColumnRef]sqlCol
	// outer are the scopes of the queries around the subquery being bound, the
	// innermost last: a name only one further out holds is a correlation two
	// levels deep (step 582).
	outer []*sqlScope
	// shared is an operand bound once that its construct names again, BETWEEN's,
	// an IN list's or a simple CASE's, with the scope it was bound in: the second
	// binding is the first's (the v0.10 audit's H1, step 584).
	shared map[sql.Expr]sharedExpr
	// branch is whether the query bound next is a set operation's side: its bare
	// NULL columns keep no type, for the other side's to type (the v0.10 audit's
	// G8, step 585).
	branch bool
	// prefix begins the names of the columns the binder adds: one the query's
	// text does not hold, so a user's column is never one (the v0.10 audit's G6,
	// step 583).
	prefix string
}

type sharedExpr struct {
	sc *sqlScope
	x  Expr
}

// share binds e in sc once, a literal aside, so that each binding of e in sc until
// the returned function is called is that one; a construct that names its
// operand several times binds it so, in time linear in its nesting.
func (b *sqlBinder) share(e sql.Expr, sc *sqlScope) (func(), error) {
	if isLiteral(e) {
		return func() {}, nil
	}
	if _, ok := b.shared[e]; ok {
		return func() {}, nil
	}
	x, err := b.expr(e, sc)
	if err != nil {
		return nil, err
	}
	if b.shared == nil {
		b.shared = map[sql.Expr]sharedExpr{}
	}
	b.shared[e] = sharedExpr{sc: sc, x: x}
	return func() { delete(b.shared, e) }, nil
}

// typeNulls is lf with each column of no type an INTEGER, DuckDB's type for a
// NULL alone: a set operation's whose sides were both NULLs.
func typeNulls(ctx context.Context, lf *LazyFrame, at0 sql.Node) (*LazyFrame, error) {
	schema, err := lf.CollectSchema(ctx)
	if err != nil {
		return nil, at(at0, err)
	}
	var exprs []Expr
	cast := false
	for _, f := range schema.All() {
		if f.Type.ID() == dtype.TypeNull {
			exprs, cast = append(exprs, Col(f.Name).Cast(dtype.Int32).Alias(f.Name)), true
		} else {
			exprs = append(exprs, Col(f.Name))
		}
	}
	if !cast {
		return lf, nil
	}
	return lf.Select(exprs...), nil
}

// enter notes sc as the scope around the subqueries bound until the returned
// function is called.
func (b *sqlBinder) enter(sc *sqlScope) func() {
	b.outer = append(b.outer, sc)
	return func() { b.outer = b.outer[:len(b.outer)-1] }
}

// sqlCol is a column a name in the query may refer to.
type sqlCol struct {
	table string // the folded name of the table, or its alias, that qualifies it
	name  string // its name, as its frame has it
	key   string // its name, folded
	field string // the column of the plan it is
	// qualOnly is a column only its qualifier names: a side's of USING, whose
	// name alone names the column USING merged.
	qualOnly bool
	// using marks a side's column of USING: an unqualified * gives, at the
	// first of them, the column USING merged, as DuckDB's does.
	using bool
	// merged is the column USING merged: an unqualified * gives it at its sides'
	// place, not at its own.
	merged bool
}

// sqlScope is what an expression is bound in: the columns its names refer to, and
// the schema of the frame it is computed over. Where groups is set, the expression
// is computed after a GROUP BY: a group's key or aggregate is its column, and a name
// that is neither is refused.
type sqlScope struct {
	cols   []sqlCol
	schema *dtype.Schema
	groups *sqlGroups
}

// sqlGroups are a grouped query's keys and aggregates, each by its canonical text
// (canon), to the column the grouping computed it into.
type sqlGroups struct {
	keys map[string]string
	aggs map[string]string
	in   *sqlScope // the scope before grouping, the canonical text's
}

// sqlOut is an item of the select list, a star expanded.
type sqlOut struct {
	expr sql.Expr
	name string
	pos  sql.Pos
}

func (b *sqlBinder) query(q *sql.Query) (*LazyFrame, error) {
	branch := b.branch
	b.branch = false // a query inside this one is no side of its set operation
	if len(q.With) > 0 {
		// WITH's queries, each bound once, in order: one may name those before it.
		scope := map[string]*sqlCTE{}
		b.ctes = append(b.ctes, scope)
		defer func() { b.ctes = b.ctes[:len(b.ctes)-1] }()
		for _, c := range q.With {
			k := foldName(c.Name.Name)
			if _, dup := scope[k]; dup {
				return nil, sql.Errorf(c.P, uerr.KindValue, "WITH names two queries %q", c.Name.Name)
			}
			lf, err := b.query(c.Query)
			if err != nil {
				return nil, err
			}
			var names []string
			for _, id := range c.Columns {
				names = append(names, id.Name)
			}
			scope[k] = &sqlCTE{lf: lf, names: names}
		}
	}
	if q.Set != nil {
		lf, err := b.setQuery(q, branch)
		if err != nil || branch {
			return lf, err
		}
		return typeNulls(b.ctx, lf, q)
	}
	s := q.Body
	if len(s.From) == 0 {
		return nil, sql.Errorf(s.P, uerr.KindUnsupported, "a SELECT without FROM is not supported yet")
	}
	// The select list's aliases are in force in WHERE, HAVING and QUALIFY where no
	// column is so named, as DuckDB has them (the v0.10 audit's R5 and R6, step
	// 583); WHERE sees the explicit ones, the others are not bound yet. A query
	// bound inside this one has its own.
	saved := b.aliases
	defer func() { b.aliases = saved }()
	b.aliases = map[string]sql.Expr{}
	for _, it := range s.Items {
		if it.Alias != nil && it.Expr != nil {
			b.aliases[foldName(it.Alias.Name)] = it.Expr
		}
	}
	lf, in, err := b.from(s)
	b.aliases = nil
	if err != nil {
		return nil, err
	}

	outs, err := b.expand(s.Items, in)
	if err != nil {
		return nil, err
	}

	// ORDER BY: an item that is a position or an output's name sorts by that
	// output; any other is an expression of its own, a hidden column.
	type orderKey struct {
		item   *sql.OrderItem
		out    int // the output it sorts by, or -1
		hidden sql.Expr
	}
	var order []orderKey
	if q.OrderAll != nil {
		for i := range outs {
			order = append(order, orderKey{item: q.OrderAll, out: i})
		}
	}
	for _, it := range q.OrderBy {
		k := orderKey{item: it, out: -1}
		switch e := it.Expr.(type) {
		case *sql.IntLit:
			n, err := strconv.Atoi(e.Text)
			if err != nil || n < 1 || n > len(outs) {
				return nil, sql.Errorf(e.P, uerr.KindValue, "ORDER BY %s: the select list has %d items", e.Text, len(outs))
			}
			k.out = n - 1
		case *sql.ColumnRef:
			if len(e.Parts) == 1 {
				for i, o := range outs {
					if foldName(o.name) == foldName(e.Parts[0].Name) {
						k.out = i
						break
					}
				}
			}
		}
		if k.out < 0 {
			// An expression a select item computes sorts by that item, so DISTINCT
			// may sort by it (the v0.10 audit's R7, step 583).
			c := b.canon(it.Expr, in)
			for i, o := range outs {
				if b.canon(o.expr, in) == c {
					k.out = i
					break
				}
			}
		}
		if k.out < 0 {
			k.hidden = it.Expr
		}
		order = append(order, k)
	}

	// Grouping.
	// GROUP BY ALL groups by the items that name a column outside an aggregate,
	// not by a constant; with none it groups nothing, and the query is grouped
	// only if it aggregates (the v0.10 audit's G2 and G3, step 583).
	var allKeys []sql.Expr
	if s.GroupByAll {
		for _, o := range outs {
			if firstAggregate(o.expr) == nil && namesColumn(o.expr) {
				allKeys = append(allKeys, o.expr)
			}
		}
	}
	grouped := len(s.GroupBy) > 0 || len(allKeys) > 0 || s.Having != nil
	for _, o := range outs {
		grouped = grouped || firstAggregate(o.expr) != nil
	}
	for _, k := range order {
		grouped = grouped || (k.hidden != nil && firstAggregate(k.hidden) != nil)
	}
	// Scalar subqueries, each a column joined in where it is evaluated: in an
	// aggregate's argument, or anywhere in a query not grouped, before grouping;
	// elsewhere after it.
	var later []sql.Expr // the expressions bound after grouping
	for _, o := range outs {
		later = append(later, o.expr)
	}
	for _, k := range order {
		if k.hidden != nil {
			later = append(later, k.hidden)
		}
	}
	if s.Having != nil {
		later = append(later, s.Having)
	}
	for _, e := range later {
		if lf, in, err = b.attachScalars(lf, in, e, func(inAgg bool) bool { return inAgg || !grouped }, false); err != nil {
			return nil, err
		}
	}
	sc := in
	if grouped {
		keys := allKeys
		for _, g := range s.GroupBy {
			k, err := b.groupKey(g, outs, in)
			if err != nil {
				return nil, err
			}
			keys = append(keys, k)
		}
		var aggs []*sql.Func
		collect := func(e sql.Expr) error {
			return collectAggregates(e, &aggs)
		}
		for _, o := range outs {
			if err := collect(o.expr); err != nil {
				return nil, err
			}
		}
		if s.Having != nil {
			if err := collect(s.Having); err != nil {
				return nil, err
			}
		}
		for _, k := range order {
			if k.hidden != nil {
				if err := collect(k.hidden); err != nil {
					return nil, err
				}
			}
		}
		// A scalar subquery in a key is joined in before grouping, where the key is
		// computed (the v0.10 audit's R4, step 582).
		for _, k := range keys {
			if lf, in, err = b.attachScalars(lf, in, k, func(bool) bool { return true }, false); err != nil {
				return nil, err
			}
		}
		g := &sqlGroups{keys: map[string]string{}, aggs: map[string]string{}, in: in}
		var keyExprs, aggExprs []Expr
		for _, k := range keys {
			c := b.canon(k, in)
			if _, dup := g.keys[c]; dup {
				continue
			}
			e, err := b.expr(k, in)
			if err != nil {
				return nil, err
			}
			name := fmt.Sprintf(b.prefix+"k%d", len(keyExprs))
			g.keys[c] = name
			keyExprs = append(keyExprs, e.Alias(name))
		}
		for _, f := range aggs {
			c := b.canon(f, in)
			if _, dup := g.aggs[c]; dup {
				continue
			}
			e, err := b.aggregate(f, in)
			if err != nil {
				return nil, err
			}
			name := fmt.Sprintf(b.prefix+"a%d", len(aggExprs))
			g.aggs[c] = name
			aggExprs = append(aggExprs, e.Alias(name))
		}
		switch {
		case len(keyExprs) == 0 && len(aggExprs) == 0:
			// HAVING alone makes one group of every row, which aggregates to one
			// row (the v0.10 audit's G4, step 583).
			lf = lf.Select(Len().Alias(b.prefix + "n"))
		case len(keyExprs) == 0:
			lf = lf.Select(aggExprs...)
		case len(aggExprs) == 0:
			lf = lf.Select(keyExprs...).Unique()
		default:
			lf = lf.GroupBy(keyExprs...).Agg(aggExprs...)
		}
		schema, err := lf.CollectSchema(b.ctx)
		if err != nil {
			return nil, at(s, err)
		}
		sc = &sqlScope{schema: schema, groups: g}
		for _, e := range later {
			if e == s.Having {
				continue // its terms are WHERE-like, bound below
			}
			if lf, sc, err = b.attachScalars(lf, sc, e, func(inAgg bool) bool { return !inAgg }, false); err != nil {
				return nil, err
			}
		}
		if s.Having != nil {
			b.aliases = outAliases(outs)
			lf, sc, err = b.where(lf, sc, b.conjuncts(s.Having), "HAVING")
			b.aliases = nil
			if err != nil {
				return nil, err
			}
		}
	}

	// Windows, each a column computed after grouping, and QUALIFY over them.
	wins := append([]sql.Expr(nil), later...)
	if s.Qualify != nil {
		wins = append(wins, s.Qualify)
	}
	if lf, sc, err = b.attachWindows(lf, sc, wins, grouped); err != nil {
		return nil, err
	}
	if s.Qualify != nil {
		if hasSubquery(s.Qualify) {
			return nil, sql.Errorf(s.Qualify.At(), uerr.KindUnsupported, "a subquery in QUALIFY is not supported")
		}
		b.aliases = outAliases(outs)
		e, err := b.boolean(s.Qualify, sc, "QUALIFY")
		b.aliases = nil
		if err != nil {
			return nil, err
		}
		lf = lf.Filter(e)
	}

	// The select list, and ORDER BY's hidden keys beside it.
	exprs := make([]Expr, 0, len(outs)+len(order))
	seen := map[string]sql.Pos{}
	for _, o := range outs {
		if p, dup := seen[o.name]; dup {
			return nil, sql.Errorf(o.pos, uerr.KindUnsupported, "two result columns are named %q, at %d:%d and here", o.name, p.Line, p.Col).
				Hint("give one an alias, AS another name; a join's key shared by both sides is one column with USING")
		}
		seen[o.name] = o.pos
		e, err := b.expr(o.expr, sc)
		if err != nil {
			return nil, err
		}
		// A result of no type, a NULL alone, is DuckDB's INTEGER; a set
		// operation's side leaves it for the other side to type.
		if dt, err := typeOf(e, sc, o.expr); err == nil && dt.ID() == dtype.TypeNull && !branch {
			e = e.Cast(dtype.Int32)
		}
		exprs = append(exprs, e.Alias(o.name))
	}
	var hidden []string
	for i := range order {
		if order[i].hidden == nil {
			continue
		}
		if s.Distinct {
			return nil, sql.Errorf(order[i].item.P, uerr.KindValue, "with SELECT DISTINCT, ORDER BY sorts by the select list's columns only").
				Hint("name the column, or its position, of the select list")
		}
		e, err := b.expr(order[i].hidden, sc)
		if err != nil {
			return nil, err
		}
		name := fmt.Sprintf(b.prefix+"o%d", len(hidden))
		hidden = append(hidden, name)
		exprs = append(exprs, e.Alias(name))
		order[i].out = -1 - len(hidden) // -2 is hidden[0], -3 hidden[1], …
	}
	lf = lf.Select(exprs...)
	if s.Distinct {
		lf = lf.Unique()
	}
	if len(order) > 0 {
		keys := make([]SortKey, len(order))
		for i, k := range order {
			col := ""
			if k.out >= 0 {
				col = outs[k.out].name
			} else {
				col = hidden[-k.out-2]
			}
			var key SortKey
			if k.item.Desc {
				key = Desc(Col(col))
			} else {
				key = Asc(Col(col))
			}
			if k.item.NullsFirst != nil && *k.item.NullsFirst {
				key = key.NullsFirst()
			} else {
				key = key.NullsLast()
			}
			keys[i] = key
		}
		lf = lf.Sort(keys...)
		if len(hidden) > 0 {
			lf = lf.Drop(hidden...)
		}
	}
	if q.Limit != nil || q.Offset != nil {
		off, n := 0, math.MaxInt
		if q.Offset != nil {
			v, err := b.count(q.Offset, "OFFSET")
			if err != nil {
				return nil, err
			}
			off = v
		}
		if q.Limit != nil {
			v, err := b.count(q.Limit, "LIMIT")
			if err != nil {
				return nil, err
			}
			n = v
		}
		lf = lf.Slice(off, n)
	}
	return lf, nil
}

func quoteList(names []string) string {
	out := ""
	for i, n := range names {
		if i > 0 {
			out += ", "
		}
		out += strconv.Quote(n)
	}
	return out
}

// resolve is the column ref names in sc.
func (b *sqlBinder) resolve(ref *sql.ColumnRef, sc *sqlScope) (sqlCol, error) {
	if c, ok := b.bound[ref]; ok {
		return c, nil
	}
	var qual, name string
	if len(ref.Parts) == 2 {
		qual, name = foldName(ref.Parts[0].Name), ref.Parts[1].Name
	} else {
		name = ref.Parts[0].Name
	}
	key := foldName(name)
	var found []sqlCol
	for _, c := range sc.cols {
		if c.key == key && (qual == "" && !c.qualOnly || qual != "" && c.table == qual) {
			found = append(found, c)
		}
	}
	switch len(found) {
	case 1:
		return found[0], nil
	case 0:
		e := sql.Errorf(ref.P, uerr.KindSchema, "no column is named %s", sql.String(ref))
		var names []string
		for _, c := range sc.cols {
			names = append(names, c.name)
		}
		if near := uerr.NearMatches(name, names, 3); len(near) > 0 {
			e = e.Hint("did you mean %s?", quoteList(near))
		}
		return sqlCol{}, e
	}
	return sqlCol{}, sql.Errorf(ref.P, uerr.KindSchema, "%s is ambiguous: %d columns are named so", sql.String(ref), len(found)).
		Hint("qualify it with its table's name, or rename a column")
}

// expand is the select list, each star a column a column.
func (b *sqlBinder) expand(items []*sql.SelectItem, sc *sqlScope) ([]sqlOut, error) {
	var outs []sqlOut
	for _, it := range items {
		if it.Star == nil {
			o := sqlOut{expr: it.Expr, pos: it.P}
			switch ref, isRef := it.Expr.(*sql.ColumnRef); {
			case it.Alias != nil:
				o.name = it.Alias.Name
			case isRef:
				// A column is named as its table names it, not as the query
				// writes it.
				o.name = sql.Name(it.Expr)
				if c, err := b.resolve(ref, sc); err == nil {
					o.name = c.name
				}
			default:
				o.name = sql.Name(it.Expr)
			}
			outs = append(outs, o)
			continue
		}
		st := it.Star
		qual := ""
		if st.Table != nil {
			qual = foldName(st.Table.Name)
		}
		excluded := map[string]bool{}
		for _, x := range st.Exclude {
			k := foldName(x.Name)
			hit := false
			for _, c := range sc.cols {
				if c.key == k && (qual == "" || c.table == qual) {
					hit = true
				}
			}
			if !hit {
				return nil, sql.Errorf(x.P, uerr.KindSchema, "EXCLUDE names %q, which * does not hold", x.Name)
			}
			excluded[k] = true
		}
		replaced := map[string]*sql.SelectItem{}
		for _, r := range st.Replace {
			replaced[foldName(r.Alias.Name)] = r
		}
		n := 0
		usingDone := map[string]bool{}
		for _, c := range sc.cols {
			if qual != "" && c.table != qual {
				continue
			}
			ref := &sql.ColumnRef{P: st.P, Parts: []*sql.Ident{{P: st.P, Name: c.table}, {P: st.P, Name: c.name}}}
			if qual == "" {
				switch {
				case c.merged && !c.qualOnly:
					continue // given at its sides' place
				case c.using:
					if usingDone[c.key] {
						continue
					}
					usingDone[c.key] = true
					ref.Parts = ref.Parts[1:] // the column USING merged, named alone
				case c.qualOnly:
					continue
				}
			}
			n++
			if excluded[c.key] {
				continue
			}
			o := sqlOut{expr: ref, name: c.name, pos: st.P}
			if r, ok := replaced[c.key]; ok {
				o.expr = r.Expr
				delete(replaced, c.key)
			}
			outs = append(outs, o)
		}
		if qual != "" && n == 0 {
			return nil, sql.Errorf(st.P, uerr.KindSchema, "no table is named %q", st.Table.Name)
		}
		for _, r := range replaced {
			return nil, sql.Errorf(r.P, uerr.KindSchema, "REPLACE names %q, which * does not hold", r.Alias.Name)
		}
	}
	return outs, nil
}

// groupKey is a GROUP BY item: a position or an output's alias names the output's
// expression; a column of the table comes before an alias of the same name.
func (b *sqlBinder) groupKey(g sql.Expr, outs []sqlOut, in *sqlScope) (sql.Expr, error) {
	switch e := g.(type) {
	case *sql.IntLit:
		n, err := strconv.Atoi(e.Text)
		if err != nil || n < 1 || n > len(outs) {
			return nil, sql.Errorf(e.P, uerr.KindValue, "GROUP BY %s: the select list has %d items", e.Text, len(outs))
		}
		g = outs[n-1].expr
	case *sql.ColumnRef:
		if len(e.Parts) == 1 {
			if _, err := b.resolve(e, in); err != nil {
				for _, o := range outs {
					if foldName(o.name) == foldName(e.Parts[0].Name) {
						g = o.expr
						break
					}
				}
			}
		}
	}
	if f := firstAggregate(g); f != nil {
		return nil, sql.Errorf(f.P, uerr.KindValue, "an aggregate, %s, in GROUP BY", f.Name)
	}
	return g, nil
}

// canon is e's canonical text in sc: its columns resolved, so t.a and a are one.
func (b *sqlBinder) canon(e sql.Expr, sc *sqlScope) string {
	return sql.Format(e, func(ref *sql.ColumnRef) string {
		c, err := b.resolve(ref, sc)
		if err != nil {
			return "\x00?" + sql.String(ref)
		}
		return "\x00" + c.field
	}) + exponents(e)
}

// exponents is the text of each number e writes with an exponent: such a number
// is a DOUBLE where the same value written without one is a DECIMAL, and both
// print alike, so 5e-1 and 0.5 are told apart (the v0.10 audit's G5, step 583).
func exponents(e sql.Expr) string {
	var out string
	if n, ok := e.(*sql.NumLit); ok && strings.ContainsAny(n.Text, "eE") {
		out = "\x00" + n.Text
	}
	for _, c := range sql.Children(e) {
		out += exponents(c)
	}
	return out
}

// namesColumn reports whether e names a column, outside any subquery.
func namesColumn(e sql.Expr) bool {
	if _, ok := e.(*sql.ColumnRef); ok {
		return true
	}
	for _, c := range sql.Children(e) {
		if namesColumn(c) {
			return true
		}
	}
	return false
}

// outAliases are the select list's expressions by their folded names.
func outAliases(outs []sqlOut) map[string]sql.Expr {
	m := map[string]sql.Expr{}
	for _, o := range outs {
		m[foldName(o.name)] = o.expr
	}
	return m
}

// count is LIMIT's or OFFSET's value: a non-negative integer, a literal or a
// parameter.
func (b *sqlBinder) count(e sql.Expr, what string) (int, error) {
	switch n := e.(type) {
	case *sql.IntLit:
		v, err := strconv.ParseInt(n.Text, 10, 64)
		if err != nil {
			return 0, sql.Errorf(n.P, uerr.KindValue, "%s %s is too large", what, n.Text)
		}
		return clampCount(v), nil
	case *sql.Param:
		v, err := b.arg(n)
		if err != nil {
			return 0, err
		}
		switch x := v.(type) {
		case int:
			if x >= 0 {
				return clampCount(int64(x)), nil
			}
		case int64:
			if x >= 0 {
				return clampCount(x), nil
			}
		case int32:
			if x >= 0 {
				return int(x), nil
			}
		}
		return 0, sql.Errorf(n.P, uerr.KindValue, "%s's argument is %v, not a non-negative int", what, v)
	}
	return 0, sql.Errorf(e.At(), uerr.KindUnsupported, "%s of an expression is not supported", what).
		Hint("give a number, or a parameter")
}

// maxCount is the most rows a LIMIT or OFFSET counts: more than any frame holds,
// and two of them add without overflow. A LIMIT past it is every row, as DuckDB
// answers LIMIT 3000000000 (the v0.10 audit's R8, step 583).
const maxCount = math.MaxInt64 / 4

// clampCount is v, at most maxCount.
func clampCount(v int64) int { return int(min(v, maxCount)) }

// arg is the value of a parameter.
func (b *sqlBinder) arg(p *sql.Param) (any, error) {
	if p.Index >= len(b.args) {
		return nil, sql.Errorf(p.P, uerr.KindValue, "the query's parameter $%d has no argument: %d are given", p.Index+1, len(b.args))
	}
	b.used[p.Index] = true
	return b.args[p.Index], nil
}
