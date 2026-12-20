package ursus

import (
	"fmt"

	"github.com/advenn/ursus/dtype"
	"github.com/advenn/ursus/internal/sql"
	"github.com/advenn/ursus/internal/uerr"
)

// Subqueries (step 578, v0.10-scope.md §3). A scalar subquery is a column joined
// into the frame where it is evaluated: an uncorrelated one, an aggregate without
// GROUP BY and so one row, cross-joined; a correlated one grouped by its
// correlation's inner sides and LEFT joined on them, in WHERE only. EXISTS and IN
// are terms of WHERE's or HAVING's AND: EXISTS a semi join (NOT EXISTS an anti
// join) on its correlation's equalities, its other correlated predicates tested
// pair by pair (WhereExists); an uncorrelated EXISTS a count. IN is a semi join
// on the probe; NOT IN an anti join and SQL's whole null rule.

// sqlCorr is a subquery's correlation with the query around it: its WHERE's
// conjuncts of its own columns alone, its equalities of an inner side and an outer
// one, and its other conjuncts that name an outer column.
type sqlCorr struct {
	plain []sql.Expr
	keys  []sqlCorrKey
	other []sql.Expr
	refs  []*sql.ColumnRef // the inner columns other names, each once
	all   []*sql.ColumnRef // every naming of them
}

type sqlCorrKey struct {
	at           sql.Expr
	inner, outer sql.Expr
}

// hasSubquery reports whether e holds a subquery, outside any subquery of its own.
func hasSubquery(e sql.Expr) bool {
	switch e.(type) {
	case *sql.ScalarSub, *sql.Exists, *sql.InSubquery:
		return true
	}
	for _, c := range sql.Children(e) {
		if hasSubquery(c) {
			return true
		}
	}
	return false
}

// where filters lf by terms, WHERE's or HAVING's conjuncts: those without a
// subquery first, then each subquery's.
func (b *sqlBinder) where(lf *LazyFrame, sc *sqlScope, terms []sql.Expr, clause string) (*LazyFrame, *sqlScope, error) {
	var subs []sql.Expr
	for _, c := range terms {
		if hasSubquery(c) {
			subs = append(subs, c)
			continue
		}
		e, err := b.boolean(c, sc, clause)
		if err != nil {
			return nil, nil, err
		}
		lf = lf.Filter(e)
	}
	for _, c := range subs {
		x, not := c, false
		if u, ok := c.(*sql.Unary); ok && u.Op == "NOT" {
			switch u.X.(type) {
			case *sql.Exists, *sql.InSubquery:
				x, not = u.X, true
			}
		}
		var err error
		switch n := x.(type) {
		case *sql.Exists:
			lf, err = b.exists(lf, sc, n, not)
		case *sql.InSubquery:
			lf, err = b.in(lf, sc, n, not != n.Not)
		default:
			// An aggregate's argument in HAVING was joined in before grouping.
			if lf, sc, err = b.attachScalars(lf, sc, c, func(inAgg bool) bool { return !inAgg }, clause == "WHERE"); err != nil {
				return nil, nil, err
			}
			var e Expr
			if e, err = b.boolean(c, sc, clause); err == nil {
				lf = lf.Filter(e)
			}
		}
		if err != nil {
			return nil, nil, err
		}
	}
	return lf, sc, nil
}

// attachScalars joins into lf each scalar subquery of e that pick takes (it is
// told whether the subquery is inside an aggregate's argument), and widens sc by
// their columns. A correlated one is refused unless correlated is true.
func (b *sqlBinder) attachScalars(lf *LazyFrame, sc *sqlScope, e sql.Expr, pick func(inAgg bool) bool, correlated bool) (*LazyFrame, *sqlScope, error) {
	var walk func(e sql.Expr, inAgg bool) error
	walk = func(e sql.Expr, inAgg bool) error {
		if n, ok := e.(*sql.ScalarSub); ok {
			// Bound again where its query is bound again (a subquery's FROM is
			// bound once to find its correlation), it is joined in again.
			if !pick(inAgg) {
				return nil
			}
			var err error
			lf, sc, err = b.scalar(lf, sc, n, correlated)
			return err
		}
		if f, ok := e.(*sql.Func); ok && isAggregate(f) {
			inAgg = true
		}
		for _, c := range sql.Children(e) {
			if err := walk(c, inAgg); err != nil {
				return err
			}
		}
		return nil
	}
	err := walk(e, false)
	return lf, sc, err
}

// widen is sc with the columns of schema it lacks: a subquery's, joined in.
func widen(sc *sqlScope, schema *dtype.Schema) *sqlScope {
	return &sqlScope{cols: sc.cols, schema: schema, groups: sc.groups}
}

// oneAggregate reports whether q gives one row of one column: one aggregate's
// expression, without GROUP BY, HAVING, LIMIT or OFFSET.
func oneAggregate(q *sql.Query) bool {
	s := q.Body
	if s == nil {
		return false
	}
	return len(s.GroupBy) == 0 && !s.GroupByAll && s.Having == nil && q.Limit == nil && q.Offset == nil &&
		len(s.Items) == 1 && s.Items[0].Star == nil && firstAggregate(s.Items[0].Expr) != nil
}

// scalar joins the scalar subquery n into lf as a column of its own.
func (b *sqlBinder) scalar(lf *LazyFrame, sc *sqlScope, n *sql.ScalarSub, correlated bool) (*LazyFrame, *sqlScope, error) {
	defer b.enter(sc)()
	corr, err := b.correlation(n.Query, sc)
	if err != nil {
		return nil, nil, err
	}
	b.seq++
	field := fmt.Sprintf(b.prefix+"q%d", b.seq)
	if corr != nil {
		if !correlated {
			return nil, nil, sql.Errorf(n.P, uerr.KindUnsupported, "a correlated subquery outside WHERE is not supported").
				Hint("join the subquery's grouped result in FROM instead")
		}
		return b.correlatedScalar(lf, sc, n, corr, field)
	}
	if !oneAggregate(n.Query) {
		return nil, nil, sql.Errorf(n.P, uerr.KindUnsupported, "a scalar subquery other than one aggregate without GROUP BY is not supported").
			Hint("an aggregate gives one row always; another query may give none, or many")
	}
	sub, err := b.query(n.Query)
	if err != nil {
		return nil, nil, err
	}
	ss, err := sub.CollectSchema(b.ctx)
	if err != nil {
		return nil, nil, at(n, err)
	}
	lf = lf.Join(sub.Select(Col(ss.Field(0).Name).Alias(field)), JoinHow(JoinCross))
	schema, err := lf.CollectSchema(b.ctx)
	if err != nil {
		return nil, nil, at(n, err)
	}
	b.subField[n] = field
	return lf, widen(sc, schema), nil
}

// correlatedScalar is a scalar aggregate correlated by equalities: the subquery
// grouped by their inner sides, LEFT joined on them; a count where no group
// matches is 0.
func (b *sqlBinder) correlatedScalar(lf *LazyFrame, sc *sqlScope, n *sql.ScalarSub, corr *sqlCorr, field string) (*LazyFrame, *sqlScope, error) {
	q := n.Query
	switch {
	case len(corr.other) > 0:
		return nil, nil, sql.Errorf(corr.other[0].At(), uerr.KindUnsupported, "a scalar subquery's correlation other than equalities is not supported")
	case len(q.Body.GroupBy) > 0 || q.Body.GroupByAll || q.Body.Having != nil:
		return nil, nil, sql.Errorf(n.P, uerr.KindUnsupported, "a correlated subquery with GROUP BY or HAVING is not supported")
	case !oneAggregate(q):
		return nil, nil, sql.Errorf(n.P, uerr.KindUnsupported, "a scalar subquery other than one aggregate without GROUP BY is not supported")
	case q.Body.Qualify != nil:
		return nil, nil, sql.Errorf(n.P, uerr.KindUnsupported, "a correlated subquery with QUALIFY is not supported")
	}
	// Each aggregate of the item is a column of the subquery, grouped by the
	// correlation's inner sides and LEFT joined on them; the item is computed
	// outside, over those columns. A row no group matches computes it over the
	// aggregates of no rows, a count 0 and any other null, as DuckDB does:
	// coalesce(sum(w), 0) is 0 there and count(*) + 1 is 1 (the v0.10 audit's C3
	// and R1, step 582).
	item := q.Body.Items[0].Expr
	var aggs []*sql.Func
	if err := collectAggregates(item, &aggs); err != nil {
		return nil, nil, err
	}
	body := *q.Body
	body.Where = andOf(corr.plain)
	body.Items = nil
	body.GroupBy = nil
	body.Distinct = false
	var rk []string
	for i, k := range corr.keys {
		name := fmt.Sprintf("%s_k%d", field, i)
		rk = append(rk, name)
		body.Items = append(body.Items, &sql.SelectItem{P: k.at.At(), Expr: k.inner, Alias: &sql.Ident{Name: name}})
		body.GroupBy = append(body.GroupBy, k.inner)
	}
	// The aggregates by their canonical text over no columns, as the item's
	// binding below looks them up.
	g := &sqlGroups{keys: map[string]string{}, aggs: map[string]string{}, in: &sqlScope{}}
	var counts []string
	for _, f := range aggs {
		c := b.canon(f, g.in)
		if _, dup := g.aggs[c]; dup {
			continue
		}
		name := fmt.Sprintf("%s_a%d", field, len(g.aggs))
		g.aggs[c] = name
		body.Items = append(body.Items, &sql.SelectItem{P: f.P, Expr: f, Alias: &sql.Ident{Name: name}})
		if f.Name == "count" {
			counts = append(counts, name)
		}
	}
	right, err := b.query(&sql.Query{P: q.P, Body: &body})
	if err != nil {
		return nil, nil, err
	}
	lk, rkx, err := b.correlationKeys(sc, right, corr, rk)
	if err != nil {
		return nil, nil, err
	}
	lf = lf.Join(right, JoinHow(JoinLeft), JoinLeftOn(lk...), JoinRightOn(rkx...), JoinCoalesce(false))
	var fill []Expr
	for _, name := range counts {
		fill = append(fill, Coalesce(Col(name), Lit(int64(0))).Alias(name))
	}
	if len(fill) > 0 {
		lf = lf.WithColumns(fill...)
	}
	joined, err := lf.CollectSchema(b.ctx)
	if err != nil {
		return nil, nil, at(n, err)
	}
	v, err := b.expr(item, &sqlScope{cols: sc.cols, schema: joined, groups: g})
	if err != nil {
		return nil, nil, err
	}
	lf = lf.WithColumns(v.Alias(field))
	schema, err := lf.CollectSchema(b.ctx)
	if err != nil {
		return nil, nil, at(n, err)
	}
	b.subField[n] = field
	return lf, widen(sc, schema), nil
}

// andOf is the terms AND-ed, or nil for none.
func andOf(terms []sql.Expr) sql.Expr {
	var out sql.Expr
	for _, t := range terms {
		if out == nil {
			out = t
		} else {
			out = &sql.Binary{P: t.At(), Op: "AND", L: out, R: t}
		}
	}
	return out
}

// correlationKeys is each correlation equality's outer side, bound in sc, and the
// column of right named in rk its inner side became, cast alike.
func (b *sqlBinder) correlationKeys(sc *sqlScope, right *LazyFrame, corr *sqlCorr, rk []string) ([]Expr, []Expr, error) {
	rs, err := right.CollectSchema(b.ctx)
	if err != nil {
		return nil, nil, err
	}
	rsc := &sqlScope{schema: rs}
	var lk, rkx []Expr
	for i, k := range corr.keys {
		x, err := b.expr(k.outer, sc)
		if err != nil {
			return nil, nil, err
		}
		x, y, err := b.alike(x, sc, Col(rk[i]), rsc, k.at)
		if err != nil {
			return nil, nil, err
		}
		lk, rkx = append(lk, x), append(rkx, y)
	}
	return lk, rkx, nil
}

// alike is x and y cast to their supertype where their types differ.
func (b *sqlBinder) alike(x Expr, xs *sqlScope, y Expr, ys *sqlScope, at sql.Node) (Expr, Expr, error) {
	xt, err := typeOf(x, xs, at)
	if err != nil {
		return Expr{}, Expr{}, err
	}
	yt, err := typeOf(y, ys, at)
	if err != nil {
		return Expr{}, Expr{}, err
	}
	if xt.String() == yt.String() {
		return x, y, nil
	}
	st, ok := dtype.Supertype(xt, yt)
	if !ok {
		return Expr{}, Expr{}, sql.Errorf(at.At(), uerr.KindType, "a comparison of a %s with a %s", xt, yt)
	}
	return x.Cast(st), y.Cast(st), nil
}

// exists filters lf by [NOT] EXISTS (q).
func (b *sqlBinder) exists(lf *LazyFrame, sc *sqlScope, n *sql.Exists, not bool) (*LazyFrame, error) {
	defer b.enter(sc)()
	q := n.Query
	corr, err := b.correlation(q, sc)
	if err != nil {
		return nil, err
	}
	b.seq++
	field := fmt.Sprintf(b.prefix+"e%d", b.seq)
	if corr == nil {
		// Uncorrelated, it is one answer for every row: whether q gives a row.
		sub, err := b.query(q)
		if err != nil {
			return nil, err
		}
		lf = lf.Join(sub.Select(Len().Alias(field)), JoinHow(JoinCross))
		if not {
			return lf.Filter(Col(field).Eq(Lit(0))), nil
		}
		return lf.Filter(Col(field).Gt(Lit(0))), nil
	}
	s := q.Body
	switch {
	case len(s.GroupBy) > 0 || s.GroupByAll || s.Having != nil:
		return nil, sql.Errorf(n.P, uerr.KindUnsupported, "a correlated subquery with GROUP BY or HAVING is not supported")
	case s.Qualify != nil:
		// Its windows would run before the correlation filters their rows (the
		// v0.10 audit's C2, step 582).
		return nil, sql.Errorf(n.P, uerr.KindUnsupported, "a correlated subquery with QUALIFY is not supported")
	case q.Offset != nil:
		return nil, sql.Errorf(n.P, uerr.KindUnsupported, "a correlated EXISTS with OFFSET is not supported")
	}
	none := false // whether q gives no row for any outer row
	if q.Limit != nil {
		// A LIMIT but 0 keeps a row where there is one (the audit's R3).
		k, err := b.count(q.Limit, "LIMIT")
		if err != nil {
			return nil, err
		}
		none = k == 0
	}
	if !none && firstAggregateOf(s.Items) != nil {
		// An aggregate without GROUP BY gives one row, whatever it reads.
		if not {
			return lf.Filter(Lit(false)), nil
		}
		return lf, nil
	}
	if none {
		if not {
			return lf, nil
		}
		return lf.Filter(Lit(false)), nil
	}
	body := *s
	body.Where = andOf(corr.plain)
	body.Items = nil
	body.Distinct = false
	var rk []string
	for i, k := range corr.keys {
		name := fmt.Sprintf("%s_k%d", field, i)
		rk = append(rk, name)
		body.Items = append(body.Items, &sql.SelectItem{P: k.at.At(), Expr: k.inner, Alias: &sql.Ident{Name: name}})
	}
	refCol := map[string]string{} // an inner column's text, its column in right
	for i, ref := range corr.refs {
		name := fmt.Sprintf("%s_c%d", field, i)
		refCol[sql.String(ref)] = name
		body.Items = append(body.Items, &sql.SelectItem{P: ref.P, Expr: ref, Alias: &sql.Ident{Name: name}})
	}
	if len(body.Items) == 0 {
		body.Items = []*sql.SelectItem{{P: n.P, Expr: &sql.IntLit{P: n.P, Text: "1"}, Alias: &sql.Ident{Name: field + "_one"}}}
	}
	right, err := b.query(&sql.Query{P: q.P, Body: &body})
	if err != nil {
		return nil, err
	}
	lk, rkx, err := b.correlationKeys(sc, right, corr, rk)
	if err != nil {
		return nil, err
	}
	if len(corr.other) == 0 {
		how := JoinSemi
		if not {
			how = JoinAnti
		}
		return lf.Join(right, JoinHow(how), JoinLeftOn(lk...), JoinRightOn(rkx...)), nil
	}
	// The other predicates are tested pair by pair: the outer row's columns by
	// their names in lf, the inner ones by the columns right gave them.
	rs, err := right.CollectSchema(b.ctx)
	if err != nil {
		return nil, err
	}
	pair, err := dtype.NewSchema(append(sc.schema.FieldSlice(), rs.FieldSlice()...)...)
	if err != nil {
		return nil, at(n, err)
	}
	psc := &sqlScope{cols: sc.cols, schema: pair}
	for _, ref := range corr.all {
		name := refCol[sql.String(ref)]
		b.bound[ref] = sqlCol{name: name, key: foldName(name), field: name}
	}
	defer func() {
		for _, ref := range corr.all {
			delete(b.bound, ref)
		}
	}()
	var preds []Expr
	for i := range lk {
		preds = append(preds, lk[i].Eq(rkx[i]))
	}
	for _, c := range corr.other {
		e, err := b.boolean(c, psc, "WHERE")
		if err != nil {
			return nil, err
		}
		preds = append(preds, e)
	}
	if not {
		return lf.WhereNotExists(right, preds...), nil
	}
	return lf.WhereExists(right, preds...), nil
}

// firstAggregateOf is the first aggregate of a select list.
func firstAggregateOf(items []*sql.SelectItem) *sql.Func {
	for _, it := range items {
		if it.Expr != nil {
			if f := firstAggregate(it.Expr); f != nil {
				return f
			}
		}
	}
	return nil
}

// in filters lf by x [NOT] IN (q): a semi join; NOT IN an anti join, and where q
// gives a null no row, and where q gives no row every row, a null x's too.
func (b *sqlBinder) in(lf *LazyFrame, sc *sqlScope, n *sql.InSubquery, not bool) (*LazyFrame, error) {
	defer b.enter(sc)()
	corr, err := b.correlation(n.Query, sc)
	if err != nil {
		return nil, err
	}
	if corr != nil {
		return nil, sql.Errorf(n.P, uerr.KindUnsupported, "a correlated IN (subquery) is not supported").
			Hint("EXISTS with the equality, x = the subquery's column, in its WHERE says the same")
	}
	sub, err := b.query(n.Query)
	if err != nil {
		return nil, err
	}
	ss, err := sub.CollectSchema(b.ctx)
	if err != nil {
		return nil, at(n, err)
	}
	if ss.Len() != 1 {
		return nil, sql.Errorf(n.P, uerr.KindValue, "IN's subquery gives %d columns; it must give one", ss.Len())
	}
	b.seq++
	field := fmt.Sprintf(b.prefix+"i%d", b.seq)
	right := sub.Select(Col(ss.Field(0).Name).Alias(field))
	rs, err := right.CollectSchema(b.ctx)
	if err != nil {
		return nil, at(n, err)
	}
	x, err := b.expr(n.X, sc)
	if err != nil {
		return nil, err
	}
	x, y, err := b.alike(x, sc, Col(field), &sqlScope{schema: rs}, n)
	if err != nil {
		return nil, err
	}
	if !not {
		return lf.Join(right, JoinHow(JoinSemi), JoinLeftOn(x), JoinRightOn(y)), nil
	}
	rows, nulls := field+"_n", field+"_nulls"
	stats := right.Select(Len().Alias(rows), Col(field).NullCount().Alias(nulls))
	lf = lf.Join(right, JoinHow(JoinAnti), JoinLeftOn(x), JoinRightOn(y)).Join(stats, JoinHow(JoinCross))
	return lf.Filter(Col(rows).Eq(Lit(0)).Or(Col(nulls).Eq(Lit(0)).And(x.IsNotNull()))), nil
}

// correlation is q's correlation with outer, the scope of the query around it, or
// nil where q names none of outer's columns. A correlation is a conjunct of q's
// WHERE; q naming an outer column elsewhere is refused.
func (b *sqlBinder) correlation(q *sql.Query, outer *sqlScope) (*sqlCorr, error) {
	if q.Set != nil || len(q.With) > 0 || len(q.Body.From) == 0 {
		return nil, nil
	}
	grouped := outer.groups != nil
	osc := outer
	if grouped {
		osc = outer.groups.in
	}
	r, rest, err := b.fromRel(q.Body)
	if err != nil {
		return nil, err
	}
	isc, err := r.scope()
	if err != nil {
		return nil, at(q, err)
	}
	// side walks e's columns: whether it names q's own, and the outer query's.
	var side func(e sql.Expr, refs *[]*sql.ColumnRef) (in, out bool, err error)
	side = func(e sql.Expr, refs *[]*sql.ColumnRef) (bool, bool, error) {
		if ref, ok := e.(*sql.ColumnRef); ok {
			switch {
			case b.holds(ref, isc):
				if refs != nil {
					*refs = append(*refs, ref)
				}
				return true, false, nil
			case b.holds(ref, osc):
				return false, true, nil
			}
			for _, o := range b.outer {
				if o.groups != nil {
					o = o.groups.in
				}
				if o != osc && b.holds(ref, o) {
					return false, false, sql.Errorf(ref.P, uerr.KindUnsupported, "a subquery names %s, a column of a query two or more levels around it; a correlation that deep is not supported", sql.String(ref)).
						Hint("join the outer query's table into the middle subquery, or rewrite the inner subquery as a join")
				}
			}
			_, err := b.resolve(ref, isc)
			return false, false, err
		}
		in, out := false, false
		for _, c := range sql.Children(e) {
			i, o, err := side(c, refs)
			if err != nil {
				return false, false, err
			}
			in, out = in || i, out || o
		}
		return in, out, nil
	}
	// q's other clauses may not name the outer query.
	var others []sql.Expr
	for _, it := range q.Body.Items {
		if it.Expr != nil {
			others = append(others, it.Expr)
		}
	}
	others = append(others, q.Body.GroupBy...)
	if q.Body.Having != nil {
		others = append(others, q.Body.Having)
	}
	for _, e := range others {
		if ref := b.outerRef(e, isc, osc); ref != nil {
			return nil, sql.Errorf(ref.P, uerr.KindUnsupported, "a subquery names %s, a column of the query around it, outside its WHERE; that is not supported", sql.String(ref))
		}
	}
	corr := &sqlCorr{}
	seen := map[string]bool{}
	// The conjuncts FROM took as a comma join's keys are plain too: the subquery
	// is bound again from plain, and its comma join needs them again, or it is a
	// cross join (the v0.10 audit's C1, step 582).
	left := map[sql.Expr]bool{}
	for _, c := range rest {
		left[c] = true
	}
	var conj []sql.Expr
	if q.Body.Where != nil {
		conj = b.conjuncts(q.Body.Where)
	}
	for _, c := range conj {
		if !left[c] {
			corr.plain = append(corr.plain, c)
		}
	}
	for _, c := range rest {
		_, out, err := side(c, nil)
		if err != nil {
			return nil, err
		}
		if !out {
			corr.plain = append(corr.plain, c)
			continue
		}
		if grouped {
			return nil, sql.Errorf(c.At(), uerr.KindUnsupported, "a correlated subquery in HAVING is not supported")
		}
		if x, ok := c.(*sql.Binary); ok && x.Op == "=" {
			li, lo, _ := side(x.L, nil)
			ri, ro, _ := side(x.R, nil)
			switch {
			case li && !lo && ro && !ri:
				corr.keys = append(corr.keys, sqlCorrKey{at: c, inner: x.L, outer: x.R})
				continue
			case ri && !ro && lo && !li:
				corr.keys = append(corr.keys, sqlCorrKey{at: c, inner: x.R, outer: x.L})
				continue
			}
		}
		var refs []*sql.ColumnRef
		if _, _, err := side(c, &refs); err != nil {
			return nil, err
		}
		for _, ref := range refs {
			// One column of the subquery for each column named, however often.
			if k := sql.String(ref); !seen[k] {
				seen[k] = true
				corr.refs = append(corr.refs, ref)
			}
		}
		corr.all = append(corr.all, refs...)
		corr.other = append(corr.other, c)
	}
	if len(corr.keys) == 0 && len(corr.other) == 0 {
		return nil, nil
	}
	return corr, nil
}

// outerRef is the first column e names that only the outer scope holds.
func (b *sqlBinder) outerRef(e sql.Expr, isc, osc *sqlScope) *sql.ColumnRef {
	if ref, ok := e.(*sql.ColumnRef); ok {
		if !b.holds(ref, isc) && b.holds(ref, osc) {
			return ref
		}
		return nil
	}
	for _, c := range sql.Children(e) {
		if r := b.outerRef(c, isc, osc); r != nil {
			return r
		}
	}
	return nil
}

// holds reports whether sc has a column ref names.
func (b *sqlBinder) holds(ref *sql.ColumnRef, sc *sqlScope) bool {
	if _, ok := b.bound[ref]; ok {
		return true
	}
	var qual string
	if len(ref.Parts) == 2 {
		qual = foldName(ref.Parts[0].Name)
	}
	key := foldName(ref.Parts[len(ref.Parts)-1].Name)
	for _, c := range sc.cols {
		if c.key == key && (qual == "" && !c.qualOnly || qual != "" && c.table == qual) {
			return true
		}
	}
	return false
}
