package ursus

import (
	"fmt"
	"slices"
	"strings"

	"github.com/advenn/ursus/dtype"
	"github.com/advenn/ursus/internal/sql"
	"github.com/advenn/ursus/internal/uerr"
)

// FROM (step 577, v0.10-scope.md §3): tables, subqueries and WITH's queries, joined
// by JOIN … ON or USING and by commas. Where FROM holds more than one table, each
// table's columns are renamed qualifier.column in the plan, so that a self-join's
// columns, and a join's like-named ones, never meet; a final projection gives the
// result its names. Comma joins are ordered by WHERE's equalities, each table
// joining the tables before it through the equalities between them, so that a
// comma join is a cross product only where the query asks for one.

// sqlRel is a FROM item bound: its frame, the columns its names refer to, and the
// frame's fields.
type sqlRel struct {
	lf     *LazyFrame
	cols   []sqlCol
	fields []dtype.Field
}

// sqlCTE is a query of WITH, bound: its frame and its columns' names.
type sqlCTE struct {
	lf    *LazyFrame
	names []string
}

// scope is the scope of rel's columns.
func (r *sqlRel) scope() (*sqlScope, error) {
	schema, err := dtype.NewSchema(r.fields...)
	if err != nil {
		return nil, err
	}
	return &sqlScope{cols: r.cols, schema: schema}, nil
}

// from binds FROM and WHERE: the frame of FROM's items joined and filtered.
func (b *sqlBinder) from(s *sql.Select) (*LazyFrame, *sqlScope, error) {
	r, rest, err := b.fromRel(s)
	if err != nil {
		return nil, nil, err
	}
	sc, err := r.scope()
	if err != nil {
		return nil, nil, at(s, err)
	}
	return b.where(r.lf, sc, rest, "WHERE")
}

// fromRel is FROM's items joined, and the conjuncts of WHERE its joins' keys do not
// use.
func (b *sqlBinder) fromRel(s *sql.Select) (*sqlRel, []sql.Expr, error) {
	if s.Where != nil {
		if f := firstAggregate(s.Where); f != nil {
			return nil, nil, sql.Errorf(f.P, uerr.KindValue, "an aggregate, %s, in WHERE", f.Name).
				Hint("WHERE filters rows before they are grouped; HAVING filters the groups")
		}
	}
	multi := len(s.From) > 1
	if _, isJoin := s.From[0].(*sql.Join); isJoin {
		multi = true
	}
	if err := uniqueQualifiers(s.From); err != nil {
		return nil, nil, err
	}
	rels := make([]*sqlRel, len(s.From))
	for i, it := range s.From {
		r, err := b.rel(it, multi)
		if err != nil {
			return nil, nil, err
		}
		rels[i] = r
	}
	var conj []sql.Expr
	if s.Where != nil {
		conj = b.conjuncts(s.Where)
	}
	return b.commaJoin(rels, conj)
}

// uniqueQualifiers refuses a FROM that names two of its tables alike.
func uniqueQualifiers(items []sql.FromItem) error {
	seen := map[string]bool{}
	var walk func(it sql.FromItem) error
	walk = func(it sql.FromItem) error {
		var q *sql.Ident
		switch n := it.(type) {
		case *sql.Join:
			if err := walk(n.Left); err != nil {
				return err
			}
			return walk(n.Right)
		case *sql.TableName:
			q = n.Name
			if n.Alias != nil {
				q = n.Alias
			}
		case *sql.Subquery:
			q = n.Alias
		}
		if q == nil {
			return nil
		}
		k := foldName(q.Name)
		if seen[k] {
			return sql.Errorf(q.P, uerr.KindValue, "FROM names two tables %q", q.Name).
				Hint("give one an alias: FROM t, t AS t2")
		}
		seen[k] = true
		return nil
	}
	for _, it := range items {
		if err := walk(it); err != nil {
			return err
		}
	}
	return nil
}

// rel binds a FROM item. Where multi, its columns are renamed qualifier.column.
func (b *sqlBinder) rel(it sql.FromItem, multi bool) (*sqlRel, error) {
	switch n := it.(type) {
	case *sql.Join:
		return b.join(n)
	case *sql.TableName:
		lf, names, err := b.namedTable(n)
		if err != nil {
			return nil, err
		}
		qual := n.Name.Name
		if n.Alias != nil {
			qual = n.Alias.Name
		}
		return b.relOf(lf, n, qual, names, n.Columns, multi)
	case *sql.Subquery:
		lf, err := b.query(n.Query)
		if err != nil {
			return nil, err
		}
		var qual string
		if n.Alias != nil {
			qual = n.Alias.Name
		} else {
			b.seq++ // two unnamed subqueries' columns must not meet
			qual = fmt.Sprintf("unnamed_subquery%d", b.seq)
		}
		return b.relOf(lf, n, qual, nil, n.Columns, multi)
	}
	return nil, sql.Errorf(it.At(), uerr.KindInternal, "%T is no FROM item", it)
}

// namedTable is the frame a name of FROM names: WITH's query of the name, the
// innermost first, or the table registered under it; and its columns' names where
// WITH gave them.
func (b *sqlBinder) namedTable(n *sql.TableName) (*LazyFrame, []string, error) {
	k := foldName(n.Name.Name)
	for i := len(b.ctes) - 1; i >= 0; i-- {
		if c, ok := b.ctes[i][k]; ok {
			return c.lf, c.names, nil
		}
	}
	t, ok := b.lookup(n.Name.Name)
	if !ok {
		e := sql.Errorf(n.P, uerr.KindSchema, "no table is named %q", n.Name.Name)
		if near := uerr.NearMatches(n.Name.Name, b.names(), 3); len(near) > 0 {
			e = e.Hint("did you mean %s?", quoteList(near))
		}
		return nil, nil, e
	}
	return t.lf, nil, nil
}

// relOf is lf as a FROM item qualified qual: its columns named, where given, by
// names and then by aliases, and renamed qualifier.column where multi.
func (b *sqlBinder) relOf(lf *LazyFrame, at0 sql.Node, qual string, names []string, aliases []*sql.Ident, multi bool) (*sqlRel, error) {
	schema, err := lf.CollectSchema(b.ctx)
	if err != nil {
		return nil, at(at0, err)
	}
	if len(names)+len(aliases) > 0 && max(len(names), len(aliases)) > schema.Len() {
		return nil, sql.Errorf(at0.At(), uerr.KindValue, "%d names are given to the %d columns of %s",
			max(len(names), len(aliases)), schema.Len(), qual)
	}
	for _, f := range schema.All() {
		if strings.HasPrefix(strings.ToLower(f.Name), b.prefix) {
			return nil, sql.Errorf(at0.At(), uerr.KindUnsupported, "the column %q of %s begins with %q, as the columns the binder adds do", f.Name, qual, b.prefix).
				Hint("rename the column")
		}
	}
	r := &sqlRel{lf: lf}
	var proj []Expr
	for i, f := range schema.All() {
		name := f.Name
		if i < len(names) {
			name = names[i]
		}
		if i < len(aliases) {
			name = aliases[i].Name
		}
		field := f.Name
		if multi {
			field = qual + "." + name
			proj = append(proj, Col(f.Name).Alias(field))
		} else if name != f.Name {
			field = name
			proj = append(proj, Col(f.Name).Alias(field))
		} else {
			proj = append(proj, Col(f.Name))
		}
		r.cols = append(r.cols, sqlCol{table: foldName(qual), name: name, key: foldName(name), field: field})
		nf := f
		nf.Name = field
		r.fields = append(r.fields, nf)
	}
	if multi || len(names)+len(aliases) > 0 {
		r.lf = lf.Select(proj...)
	} else {
		r.lf = lf
	}
	return r, nil
}

// conjuncts is the terms of e's top-level AND; a term each branch of an OR shares
// is a term too (q19's join keys), the OR kept.
func (b *sqlBinder) conjuncts(e sql.Expr) []sql.Expr {
	var out []sql.Expr
	var split func(e sql.Expr) []sql.Expr
	split = func(e sql.Expr) []sql.Expr {
		if x, ok := e.(*sql.Binary); ok && x.Op == "AND" {
			return append(split(x.L), split(x.R)...)
		}
		return []sql.Expr{e}
	}
	for _, c := range split(e) {
		out = append(out, c)
		x, ok := c.(*sql.Binary)
		if !ok || x.Op != "OR" {
			continue
		}
		var branches [][]sql.Expr
		var or func(e sql.Expr)
		or = func(e sql.Expr) {
			if y, ok := e.(*sql.Binary); ok && y.Op == "OR" {
				or(y.L)
				or(y.R)
				return
			}
			branches = append(branches, split(e))
		}
		or(x)
		for _, t := range branches[0] {
			text := sql.String(t)
			shared := true
			for _, br := range branches[1:] {
				if !slices.ContainsFunc(br, func(u sql.Expr) bool { return sql.String(u) == text }) {
					shared = false
					break
				}
			}
			if shared {
				out = append(out, t)
			}
		}
	}
	return out
}

// owners is the set of rels whose columns e names, by index; -1 for a name none
// holds.
func (b *sqlBinder) owners(e sql.Expr, rels []*sqlRel) map[int]bool {
	all := &sqlScope{}
	byField := map[string]int{}
	for i, r := range rels {
		all.cols = append(all.cols, r.cols...)
		for _, f := range r.fields {
			byField[f.Name] = i
		}
	}
	out := map[int]bool{}
	var walk func(e sql.Expr)
	walk = func(e sql.Expr) {
		if ref, ok := e.(*sql.ColumnRef); ok {
			c, err := b.resolve(ref, all)
			if err != nil {
				out[-1] = true
				return
			}
			out[byField[c.field]] = true
			return
		}
		for _, x := range sql.Children(e) {
			walk(x)
		}
	}
	walk(e)
	return out
}

// only is the one index of set, or -1.
func only(set map[int]bool) int {
	if len(set) != 1 {
		return -1
	}
	for k := range set {
		return k
	}
	return -1
}

// commaJoin joins FROM's comma-separated items in the order WHERE's equalities
// give: from the first, each next the first item joined to those before it by an
// equality, its keys every equality between them; an item no equality reaches is
// cross-joined, in FROM's order. It returns the conjuncts not used as keys.
func (b *sqlBinder) commaJoin(rels []*sqlRel, conj []sql.Expr) (*sqlRel, []sql.Expr, error) {
	if len(rels) == 1 {
		return rels[0], conj, nil
	}
	type edge struct {
		key  sqlKey
		a, b int // the items its left and right sides name
	}
	var edges []edge
	for _, c := range conj {
		x, ok := c.(*sql.Binary)
		if !ok || x.Op != "=" {
			continue
		}
		lo, ro := only(b.owners(x.L, rels)), only(b.owners(x.R, rels))
		if lo >= 0 && ro >= 0 && lo != ro {
			edges = append(edges, edge{key: sqlKey{at: c, l: x.L, r: x.R}, a: lo, b: ro})
		}
	}
	joined := map[int]bool{0: true}
	cur := rels[0]
	used := map[sql.Expr]bool{}
	for len(joined) < len(rels) {
		next := -1
		for i := range rels {
			if joined[i] {
				continue
			}
			for _, e := range edges {
				if (e.a == i && joined[e.b]) || (e.b == i && joined[e.a]) {
					next = i
					break
				}
			}
			if next >= 0 {
				break
			}
		}
		var keys []sqlKey
		if next < 0 {
			for i := range rels {
				if !joined[i] {
					next = i
					break
				}
			}
		} else {
			for _, e := range edges {
				switch {
				case e.a == next && joined[e.b]:
					keys = append(keys, sqlKey{at: e.key.at, l: e.key.r, r: e.key.l})
				case e.b == next && joined[e.a]:
					keys = append(keys, e.key)
				}
			}
		}
		var err error
		if cur, err = b.joinRels(cur, rels[next], "INNER", keys, nil, nil); err != nil {
			return nil, nil, err
		}
		for _, k := range keys {
			used[k.at.(sql.Expr)] = true
		}
		joined[next] = true
	}
	var rest []sql.Expr
	for _, c := range conj {
		if !used[c] {
			rest = append(rest, c)
		}
	}
	// The columns in FROM's order, as a star lists them, whatever order the joins
	// took (the v0.10 audit's G1, step 583).
	from := map[string]int{}
	for i, r := range rels {
		for _, c := range r.cols {
			from[c.field] = i
		}
	}
	idx := make([]int, len(cur.cols))
	for i := range idx {
		idx[i] = i
	}
	slices.SortStableFunc(idx, func(x, y int) int { return from[cur.cols[x].field] - from[cur.cols[y].field] })
	out := &sqlRel{lf: cur.lf}
	for _, i := range idx {
		out.cols = append(out.cols, cur.cols[i])
		out.fields = append(out.fields, cur.fields[i])
	}
	return out, rest, nil
}

// sqlKey is a join's key: an expression of its left side and one of its right, as
// SQL, or bound already (bl, br).
type sqlKey struct {
	at     sql.Node
	l, r   sql.Expr
	bl, br *Expr
}

// joinRels joins l and r: kind's join on keys, lf and rf filtering each side first.
func (b *sqlBinder) joinRels(l, r *sqlRel, kind string, keys []sqlKey, lf, rf []sql.Expr) (*sqlRel, error) {
	ls, err := l.scope()
	if err != nil {
		return nil, err
	}
	rs, err := r.scope()
	if err != nil {
		return nil, err
	}
	left, right := l.lf, r.lf
	for _, c := range lf {
		e, err := b.boolean(c, ls, "ON")
		if err != nil {
			return nil, err
		}
		left = left.Filter(e)
	}
	for _, c := range rf {
		e, err := b.boolean(c, rs, "ON")
		if err != nil {
			return nil, err
		}
		right = right.Filter(e)
	}
	out := &sqlRel{cols: append(slices.Clone(l.cols), r.cols...), fields: append(slices.Clone(l.fields), r.fields...)}
	if len(keys) == 0 {
		if kind != "INNER" && kind != "CROSS" {
			return nil, sql.Errorf(sql.Pos{Line: 1, Col: 1}, uerr.KindUnsupported, "a %s JOIN on no equality is not supported", kind)
		}
		out.lf = left.Join(right, JoinHow(JoinCross))
		return out, nil
	}
	var lk, rk []Expr
	for _, k := range keys {
		var x, y Expr
		if k.bl != nil {
			x, y = *k.bl, *k.br
		} else {
			if x, err = b.expr(k.l, ls); err != nil {
				return nil, err
			}
			if y, err = b.expr(k.r, rs); err != nil {
				return nil, err
			}
		}
		xt, err := typeOf(x, ls, k.at)
		if err != nil {
			return nil, err
		}
		yt, err := typeOf(y, rs, k.at)
		if err != nil {
			return nil, err
		}
		if xt.String() != yt.String() {
			st, ok := dtype.Supertype(xt, yt)
			if !ok {
				return nil, sql.Errorf(k.at.At(), uerr.KindType, "a join's key compares a %s with a %s", xt, yt)
			}
			x, y = x.Cast(st), y.Cast(st)
		}
		lk, rk = append(lk, x), append(rk, y)
	}
	how := map[string]JoinKind{"INNER": JoinInner, "LEFT": JoinLeft, "RIGHT": JoinRight, "FULL": JoinFull}[kind]
	out.lf = left.Join(right, JoinHow(how), JoinLeftOn(lk...), JoinRightOn(rk...), JoinCoalesce(false))
	return out, nil
}

// join binds JOIN … ON or USING.
func (b *sqlBinder) join(j *sql.Join) (*sqlRel, error) {
	l, err := b.rel(j.Left, true)
	if err != nil {
		return nil, err
	}
	r, err := b.rel(j.Right, true)
	if err != nil {
		return nil, err
	}
	if j.Kind == "CROSS" {
		return b.joinRels(l, r, "CROSS", nil, nil, nil)
	}
	if j.Using != nil {
		return b.joinUsing(j, l, r)
	}
	var keys []sqlKey
	var lf, rf, after []sql.Expr
	both := []*sqlRel{l, r}
	for _, c := range b.conjuncts(j.On) {
		if f := firstAggregate(c); f != nil {
			return nil, sql.Errorf(f.P, uerr.KindValue, "an aggregate, %s, in ON", f.Name)
		}
		if x, ok := c.(*sql.Binary); ok && x.Op == "=" {
			lo, ro := only(b.owners(x.L, both)), only(b.owners(x.R, both))
			switch {
			case lo == 0 && ro == 1:
				keys = append(keys, sqlKey{at: c, l: x.L, r: x.R})
				continue
			case lo == 1 && ro == 0:
				keys = append(keys, sqlKey{at: c, l: x.R, r: x.L})
				continue
			}
		}
		side := b.owners(c, both)
		switch {
		case side[-1]:
			// A name neither side holds: bound below, to be refused with its place.
			after = append(after, c)
		case j.Kind == "INNER":
			after = append(after, c)
		case j.Kind == "LEFT" && !side[0]:
			rf = append(rf, c)
		case j.Kind == "RIGHT" && !side[1]:
			lf = append(lf, c)
		default:
			where := map[string]string{"LEFT": "on its left side", "RIGHT": "on its right side",
				"FULL": "other than an equality of its two sides"}[j.Kind]
			return nil, sql.Errorf(c.At(), uerr.KindUnsupported, "a %s JOIN's ON condition %s is not supported", j.Kind, where).
				Hint("a CASE in the select list can say what such a condition means for the outer side's rows")
		}
	}
	if len(keys) == 0 && j.Kind != "INNER" {
		return nil, sql.Errorf(j.P, uerr.KindUnsupported, "a %s JOIN on no equality of its two sides is not supported", j.Kind)
	}
	out, err := b.joinRels(l, r, j.Kind, keys, lf, rf)
	if err != nil {
		return nil, err
	}
	if len(after) > 0 {
		sc, err := out.scope()
		if err != nil {
			return nil, err
		}
		for _, c := range after {
			e, err := b.boolean(c, sc, "ON")
			if err != nil {
				return nil, err
			}
			out.lf = out.lf.Filter(e)
		}
	}
	return out, nil
}

// joinUsing binds JOIN … USING (columns): each column of either side named, and one
// column of the name, unqualified: the left side's, the right's for a RIGHT JOIN,
// either's for a FULL JOIN.
func (b *sqlBinder) joinUsing(j *sql.Join, l, r *sqlRel) (*sqlRel, error) {
	find := func(rel *sqlRel, id *sql.Ident) (int, error) {
		k := foldName(id.Name)
		hit := -1
		for i, c := range rel.cols {
			if c.key == k && !c.qualOnly {
				if hit >= 0 {
					return 0, sql.Errorf(id.P, uerr.KindSchema, "USING names %q, which one side holds twice", id.Name)
				}
				hit = i
			}
		}
		if hit < 0 {
			return 0, sql.Errorf(id.P, uerr.KindSchema, "USING names %q, which a side does not hold", id.Name)
		}
		return hit, nil
	}
	var keys []sqlKey
	var merged []sqlCol
	lcols, rcols := slices.Clone(l.cols), slices.Clone(r.cols)
	var coalesce []Expr
	for _, id := range j.Using {
		li, err := find(l, id)
		if err != nil {
			return nil, err
		}
		ri, err := find(r, id)
		if err != nil {
			return nil, err
		}
		lc, rc := lcols[li], rcols[ri]
		x, y := Col(lc.field), Col(rc.field)
		keys = append(keys, sqlKey{at: id, bl: &x, br: &y})
		m := sqlCol{name: lc.name, key: lc.key, field: lc.field}
		switch j.Kind {
		case "RIGHT":
			m.name, m.field = rc.name, rc.field
		case "FULL":
			b.seq++
			m.field = fmt.Sprintf("using%d.%s", b.seq, lc.name)
			coalesce = append(coalesce, Coalesce(Col(lc.field), Col(rc.field)).Alias(m.field))
		}
		m.merged = true
		merged = append(merged, m)
		lcols[li].qualOnly, rcols[ri].qualOnly = true, true
		lcols[li].using, rcols[ri].using = true, true
	}
	lq, rq := &sqlRel{lf: l.lf, cols: lcols, fields: l.fields}, &sqlRel{lf: r.lf, cols: rcols, fields: r.fields}
	out, err := b.joinRels(lq, rq, j.Kind, keys, nil, nil)
	if err != nil {
		return nil, err
	}
	if len(coalesce) > 0 {
		out.lf = out.lf.WithColumns(coalesce...)
		sc, err := out.scope()
		if err != nil {
			return nil, err
		}
		for i, m := range merged {
			if j.Kind == "FULL" {
				dt, err := typeOf(coalesce[i], sc, j)
				if err != nil {
					return nil, err
				}
				out.fields = append(out.fields, dtype.Field{Name: m.field, Type: dt, Nullable: true})
			}
		}
	}
	out.cols = append(merged, out.cols...)
	return out, nil
}
