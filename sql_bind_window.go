package ursus

import (
	"fmt"

	"github.com/advenn/ursus/dtype"
	"github.com/advenn/ursus/internal/sql"
	"github.com/advenn/ursus/internal/uerr"
)

// Windows and set operations (step 579, v0.10-scope.md §3).
//
// A window function is a column computed after WHERE, GROUP BY and HAVING, as
// DuckDB computes it. row_number numbers each partition's rows in the window's
// order (CumCount of a row index, never null); rank is the least row number among a
// row's peers, the rows its ORDER BY values tie; dense_rank counts the peer groups
// so far. An aggregate over a window without ORDER BY is the aggregate over the
// partition; with ORDER BY it is a running aggregate, which ursus does not compute,
// and is refused, as is any frame.

// sqlRanking are the window functions of ranks.
var sqlRanking = map[string]bool{"row_number": true, "rank": true, "dense_rank": true}

// attachWindows computes each window function of exprs as a column of lf, and
// widens sc by them.
func (b *sqlBinder) attachWindows(lf *LazyFrame, sc *sqlScope, exprs []sql.Expr, grouped bool) (*LazyFrame, *sqlScope, error) {
	var wins []*sql.Func
	var walk func(e sql.Expr, in *sql.Func) error
	walk = func(e sql.Expr, in *sql.Func) error {
		if f, ok := e.(*sql.Func); ok && f.Over != nil {
			if in != nil {
				return sql.Errorf(f.P, uerr.KindValue, "a window function, %s, inside another, %s", f.Name, in.Name)
			}
			wins = append(wins, f)
			in = f
		}
		for _, c := range sql.Children(e) {
			if err := walk(c, in); err != nil {
				return err
			}
		}
		return nil
	}
	for _, e := range exprs {
		if err := walk(e, nil); err != nil {
			return nil, nil, err
		}
	}
	if len(wins) == 0 {
		return lf, sc, nil
	}
	rid := ""
	for _, f := range wins {
		if sqlRanking[f.Name] && rid == "" {
			b.seq++
			rid = fmt.Sprintf(b.prefix+"rid%d", b.seq)
			lf = lf.WithRowIndex(rid, 0)
		}
	}
	if rid != "" {
		schema, err := lf.CollectSchema(b.ctx)
		if err != nil {
			return nil, nil, err
		}
		sc = widen(sc, schema)
	}
	for _, f := range wins {
		var err error
		if lf, err = b.window(lf, sc, f, rid, grouped); err != nil {
			return nil, nil, err
		}
		schema, err := lf.CollectSchema(b.ctx)
		if err != nil {
			return nil, nil, at(f, err)
		}
		sc = widen(sc, schema)
	}
	return lf, sc, nil
}

// window computes f, a window function, as a column of lf.
func (b *sqlBinder) window(lf *LazyFrame, sc *sqlScope, f *sql.Func, rid string, grouped bool) (*LazyFrame, error) {
	w := f.Over
	var parts, orderExprs []Expr
	for _, p := range w.Partition {
		e, err := b.expr(p, sc)
		if err != nil {
			return nil, err
		}
		parts = append(parts, e)
	}
	var keys []SortKey
	for _, o := range w.Order {
		e, err := b.expr(o.Expr, sc)
		if err != nil {
			return nil, err
		}
		orderExprs = append(orderExprs, e)
		k := Asc(e)
		if o.Desc {
			k = Desc(e)
		}
		if o.NullsFirst != nil && *o.NullsFirst {
			k = k.NullsFirst()
		} else {
			k = k.NullsLast()
		}
		keys = append(keys, k)
	}
	b.seq++
	field := fmt.Sprintf(b.prefix+"w%d", b.seq)
	b.winField[f] = field
	switch {
	case sqlRanking[f.Name]:
		if len(f.Args) > 0 || f.Star || f.Distinct || f.Filter != nil {
			return nil, sql.Errorf(f.P, uerr.KindValue, "%s takes no arguments", f.Name)
		}
		rn := field + "_rn"
		lf = lf.WithColumns(Col(rid).CumCount(false).OverWith(WindowSpec{PartitionBy: parts, OrderBy: keys}).
			Cast(dtype.Int64).Alias(rn))
		switch f.Name {
		case "row_number":
			return lf.WithColumns(Col(rn).Alias(field)), nil
		case "rank":
			return lf.WithColumns(b.rank(rn, parts, orderExprs).Alias(field)), nil
		}
		// dense_rank: the peer groups begun so far, the first row of each, the one
		// whose row number is its rank, beginning one.
		rank := field + "_rank"
		lf = lf.WithColumns(b.rank(rn, parts, orderExprs).Alias(rank))
		first := Col(rn).Eq(Col(rank)).Cast(dtype.Int64)
		spec := WindowSpec{PartitionBy: parts, OrderBy: append(append([]SortKey(nil), keys...), Asc(Col(rn)))}
		return lf.WithColumns(first.CumSum(false).OverWith(spec).Cast(dtype.Int64).Alias(field)), nil
	case sqlAggregates[f.Name]:
		if len(w.Order) > 0 {
			return nil, sql.Errorf(f.P, uerr.KindUnsupported, "an aggregate over a window with ORDER BY, a running %s, is not supported", f.Name).
				Hint("without ORDER BY in OVER, %s is over the whole partition", f.Name)
		}
		if grouped {
			return nil, sql.Errorf(f.P, uerr.KindUnsupported, "an aggregate over a window in a grouped query is not supported")
		}
		plain := *f
		plain.Over = nil
		e, err := b.aggregate(&plain, sc)
		if err != nil {
			return nil, err
		}
		return lf.WithColumns(e.Over(parts...).Alias(field)), nil
	}
	return nil, sql.Errorf(f.P, uerr.KindUnsupported, "the window function %s is not supported", f.Name)
}

// rank is the least row number among a row's peers: its partition's rows whose
// ORDER BY values are its own, nulls each other's peers.
func (b *sqlBinder) rank(rn string, parts, order []Expr) Expr {
	over := append(append([]Expr(nil), parts...), order...)
	return Col(rn).Min().Over(over...).Cast(dtype.Int64)
}

// setQuery is a set operation, then its ORDER BY and LIMIT over the result, bound
// as over a table of its columns.
func (b *sqlBinder) setQuery(q *sql.Query, branch bool) (*LazyFrame, error) {
	lf, err := b.setOp(q.Set)
	if err != nil {
		return nil, err
	}
	if len(q.OrderBy) == 0 && q.OrderAll == nil && q.Limit == nil && q.Offset == nil {
		return lf, nil
	}
	b.seq++
	name := fmt.Sprintf(b.prefix+"set%d", b.seq)
	b.ctes = append(b.ctes, map[string]*sqlCTE{name: {lf: lf}})
	defer func() { b.ctes = b.ctes[:len(b.ctes)-1] }()
	p := q.P
	outer := &sql.Query{P: p, OrderBy: q.OrderBy, OrderAll: q.OrderAll, Limit: q.Limit, Offset: q.Offset,
		Body: &sql.Select{P: p,
			Items: []*sql.SelectItem{{P: p, Star: &sql.Star{P: p}}},
			From:  []sql.FromItem{&sql.TableName{P: p, Name: &sql.Ident{P: p, Name: name}}}}}
	b.branch = branch
	return b.query(outer)
}

// setOp is UNION [ALL], INTERSECT or EXCEPT: the left side's names, each column of
// the two sides' supertype; INTERSECT and EXCEPT distinct, nulls equal.
func (b *sqlBinder) setOp(op *sql.SetOp) (*LazyFrame, error) {
	b.branch = true
	l, err := b.query(op.Left)
	if err != nil {
		return nil, err
	}
	b.branch = true
	r, err := b.query(op.Right)
	if err != nil {
		return nil, err
	}
	ls, err := l.CollectSchema(b.ctx)
	if err != nil {
		return nil, at(op, err)
	}
	rs, err := r.CollectSchema(b.ctx)
	if err != nil {
		return nil, at(op, err)
	}
	if ls.Len() != rs.Len() {
		return nil, sql.Errorf(op.P, uerr.KindValue, "%s's sides give %d and %d columns", op.Op, ls.Len(), rs.Len())
	}
	lx := make([]Expr, ls.Len())
	rx := make([]Expr, ls.Len())
	on := make([]Expr, ls.Len())
	for i := range ls.Len() {
		lf, rf := ls.Field(i), rs.Field(i)
		x, y := Col(lf.Name), Col(rf.Name)
		switch {
		case lf.Type.String() == rf.Type.String():
		case lf.Type.ID() == dtype.TypeNull:
			// A side's bare NULL takes the other side's type, as DuckDB types it
			// (the v0.10 audit's G8 and R9, step 585).
			x = x.Cast(rf.Type)
		case rf.Type.ID() == dtype.TypeNull:
			y = y.Cast(lf.Type)
		default:
			st, ok := dtype.Supertype(lf.Type, rf.Type)
			if !ok {
				return nil, sql.Errorf(op.P, uerr.KindType, "%s's column %d is a %s on one side and a %s on the other", op.Op, i+1, lf.Type, rf.Type)
			}
			x, y = x.Cast(st), y.Cast(st)
		}
		lx[i], rx[i], on[i] = x.Alias(lf.Name), y.Alias(lf.Name), Col(lf.Name)
	}
	l, r = l.Select(lx...), r.Select(rx...)
	switch op.Op {
	case "UNION":
		out := Concat([]*LazyFrame{l, r})
		if !op.All {
			out = out.Unique()
		}
		return out, nil
	case "INTERSECT":
		return l.Unique().Join(r, JoinHow(JoinSemi), JoinOn(on...), JoinNullsEqual(true)), nil
	case "EXCEPT":
		return l.Unique().Join(r, JoinHow(JoinAnti), JoinOn(on...), JoinNullsEqual(true)), nil
	}
	return nil, sql.Errorf(op.P, uerr.KindInternal, "the set operation %s", op.Op)
}
