package sql

import (
	"strconv"
	"strings"

	"github.com/advenn/ursus/internal/uerr"
)

// Parse parses one query. Comments and trailing semicolons are allowed; a second
// statement, and every statement that is not a query, are refused by name.
func Parse(src string) (*Query, error) {
	toks, err := lex(src)
	if err != nil {
		return nil, err
	}
	p := &parser{toks: toks}
	for p.peek().op(";") {
		p.next()
	}
	if p.peek().kind == tEOF {
		return nil, Errorf(p.peek().pos, uerr.KindValue, "the query is empty")
	}
	q, err := p.query()
	if err != nil {
		return nil, err
	}
	for p.peek().op(";") {
		p.next()
	}
	if t := p.peek(); t.kind != tEOF {
		if statementWord(t) != "" {
			return nil, Errorf(t.pos, uerr.KindUnsupported, "a second statement: a call runs one query").
				Hint("run each statement by a call of its own")
		}
		return nil, p.unexpected(t)
	}
	return q, nil
}

type parser struct {
	toks   []token
	i      int
	depth  int
	params int  // the ? seen so far
	dollar bool // a $n seen
	sets   int  // the set operations seen so far
}

func (p *parser) peek() token { return p.toks[p.i] }

func (p *parser) peekAt(k int) token {
	if p.i+k < len(p.toks) {
		return p.toks[p.i+k]
	}
	return p.toks[len(p.toks)-1]
}

func (p *parser) next() token {
	t := p.toks[p.i]
	if t.kind != tEOF {
		p.i++
	}
	return t
}

// accept consumes the keyword kw if it is next.
func (p *parser) accept(kw string) bool {
	if p.peek().is(kw) {
		p.next()
		return true
	}
	return false
}

// acceptOp consumes the operator s if it is next.
func (p *parser) acceptOp(s string) bool {
	if p.peek().op(s) {
		p.next()
		return true
	}
	return false
}

func (p *parser) expect(kw string) error {
	if !p.accept(kw) {
		return p.expected(kw)
	}
	return nil
}

func (p *parser) expectOp(s string) error {
	if !p.acceptOp(s) {
		return p.expected(strconv.Quote(s))
	}
	return nil
}

func (p *parser) expected(what string) error {
	t := p.peek()
	return Errorf(t.pos, uerr.KindValue, "expected %s, found %s", what, describe(t))
}

func (p *parser) unexpected(t token) error {
	return Errorf(t.pos, uerr.KindValue, "unexpected %s", describe(t))
}

func (p *parser) enter() error {
	p.depth++
	if p.depth > MaxDepth {
		return Errorf(p.peek().pos, uerr.KindValue, "the query nests deeper than %d", MaxDepth)
	}
	return nil
}

func (p *parser) leave() { p.depth-- }

func describe(t token) string {
	switch t.kind {
	case tEOF:
		return "the end of the query"
	case tString:
		return "the string " + quoteString(t.text)
	case tQIdent:
		return strconv.Quote(t.text)
	case tIdent:
		if reserved[strings.ToUpper(t.text)] {
			return strings.ToUpper(t.text)
		}
		return strconv.Quote(t.text)
	}
	return strconv.Quote(t.text)
}

func unsupported(p Pos, what string) *Error {
	return Errorf(p, uerr.KindUnsupported, "%s is not supported", what)
}

// reserved are the words no bare identifier may be: they end an expression, or begin
// a clause.
var reserved = map[string]bool{}

func init() {
	for _, w := range strings.Fields(`SELECT FROM WHERE GROUP HAVING ORDER LIMIT OFFSET UNION INTERSECT
		EXCEPT JOIN INNER LEFT RIGHT FULL OUTER CROSS NATURAL ON USING AND OR NOT AS IS IN BETWEEN
		LIKE ILIKE GLOB SIMILAR CASE WHEN THEN ELSE END WITH WINDOW QUALIFY DISTINCT ALL ASC DESC
		NULL TRUE FALSE CAST TRY_CAST EXISTS ANY SOME LATERAL PIVOT UNPIVOT SEMI ANTI ASOF POSITIONAL
		OVER TABLESAMPLE USING SAMPLE COLLATE ESCAPE`) {
		reserved[w] = true
	}
}

// statementWord is the word a statement other than a query begins with, or "".
func statementWord(t token) string {
	if t.kind != tIdent {
		return ""
	}
	switch w := strings.ToUpper(t.text); w {
	case "SELECT", "WITH", "FROM", "VALUES", "CREATE", "INSERT", "UPDATE", "DELETE", "DROP", "ALTER",
		"COPY", "ATTACH", "DETACH", "PRAGMA", "SET", "RESET", "INSTALL", "LOAD", "EXPLAIN", "DESCRIBE",
		"SHOW", "SUMMARIZE", "CALL", "EXPORT", "IMPORT", "VACUUM", "CHECKPOINT", "USE", "BEGIN",
		"COMMIT", "ROLLBACK", "TRUNCATE", "MERGE", "PREPARE", "EXECUTE", "DEALLOCATE", "ANALYZE":
		return w
	}
	return ""
}

func (p *parser) query() (*Query, error) {
	t := p.peek()
	var with []*CTE
	if t.is("WITH") {
		p.next()
		if u := p.peek(); u.is("RECURSIVE") {
			return nil, unsupported(u.pos, "WITH RECURSIVE")
		}
		for {
			c, err := p.cte()
			if err != nil {
				return nil, err
			}
			with = append(with, c)
			if !p.acceptOp(",") {
				break
			}
		}
		t = p.peek()
		if !t.is("SELECT") {
			return nil, p.expected("SELECT after WITH")
		}
	}
	switch w := statementWord(t); w {
	case "SELECT":
	case "FROM":
		return nil, unsupported(t.pos, "a query beginning with FROM").Hint("begin it with SELECT")
	case "VALUES":
		return nil, unsupported(t.pos, "VALUES")
	case "":
		if t.op("(") {
			return nil, unsupported(t.pos, "a parenthesized query")
		}
		return nil, p.expected("SELECT")
	default:
		return nil, Errorf(t.pos, uerr.KindUnsupported, "%s: only queries are run, not other statements", w).
			Hint("a query is a SELECT; tables are the frames registered with the SQLContext")
	}
	q, err := p.setExpr()
	if err != nil {
		return nil, err
	}
	q.P, q.With = t.pos, with
	if p.peek().is("ORDER") {
		p.next()
		if err := p.expect("BY"); err != nil {
			return nil, err
		}
		if a := p.peek(); a.is("ALL") {
			p.next()
			it := &OrderItem{P: a.pos}
			if err := p.orderDirection(it); err != nil {
				return nil, err
			}
			q.OrderAll = it
		} else {
			for {
				it, err := p.orderItem()
				if err != nil {
					return nil, err
				}
				q.OrderBy = append(q.OrderBy, it)
				if !p.acceptOp(",") {
					break
				}
			}
		}
	}
	for {
		switch {
		case p.peek().is("LIMIT") && q.Limit == nil:
			p.next()
			// LIMIT 10% is a share of the rows; ursus refuses it by name, where
			// parsing 10 % as a remainder found no operand (the v0.10 audit's R23).
			if t, u := p.peek(), p.peekAt(1); (t.kind == tInt || t.kind == tNum) && (u.op("%") || u.is("PERCENT")) {
				return nil, unsupported(u.pos, "LIMIT … PERCENT")
			}
			e, err := p.expr()
			if err != nil {
				return nil, err
			}
			if p.peek().op("%") || p.peek().is("PERCENT") {
				return nil, unsupported(p.peek().pos, "LIMIT … PERCENT")
			}
			q.Limit = e
		case p.peek().is("OFFSET") && q.Offset == nil:
			p.next()
			e, err := p.expr()
			if err != nil {
				return nil, err
			}
			q.Offset = e
		default:
			return q, nil
		}
	}
}

// setExpr is SELECTs joined by UNION and EXCEPT, of INTERSECTs, left to right:
// INTERSECT binds the tighter, as in PostgreSQL's grammar.
func (p *parser) setExpr() (*Query, error) {
	l, err := p.intersectTerm()
	if err != nil {
		return nil, err
	}
	for u := p.peek(); u.is("UNION") || u.is("EXCEPT"); u = p.peek() {
		op, err := p.setOp()
		if err != nil {
			return nil, err
		}
		r, err := p.intersectTerm()
		if err != nil {
			return nil, err
		}
		op.Left, op.Right = l, r
		l = &Query{P: op.P, Set: op}
	}
	return l, nil
}

func (p *parser) intersectTerm() (*Query, error) {
	l, err := p.selectTerm()
	if err != nil {
		return nil, err
	}
	for p.peek().is("INTERSECT") {
		op, err := p.setOp()
		if err != nil {
			return nil, err
		}
		r, err := p.selectTerm()
		if err != nil {
			return nil, err
		}
		op.Left, op.Right = l, r
		l = &Query{P: op.P, Set: op}
	}
	return l, nil
}

// setOp is UNION, INTERSECT or EXCEPT, and ALL or DISTINCT.
func (p *parser) setOp() (*SetOp, error) {
	t := p.next()
	op := &SetOp{P: t.pos, Op: strings.ToUpper(t.text)}
	switch u := p.peek(); {
	case u.is("ALL"):
		p.next()
		op.All = true
		if op.Op != "UNION" {
			return nil, unsupported(u.pos, op.Op+" ALL")
		}
	case u.is("DISTINCT"):
		p.next()
	case u.is("BY"):
		return nil, unsupported(u.pos, op.Op+" BY NAME")
	}
	// Each set operation nests the query below it once more.
	if p.sets++; p.sets > MaxDepth {
		return nil, Errorf(t.pos, uerr.KindValue, "more than %d set operations", MaxDepth)
	}
	return op, nil
}

// selectTerm is one SELECT of a set operation.
func (p *parser) selectTerm() (*Query, error) {
	t := p.peek()
	switch {
	case t.op("("):
		return nil, unsupported(t.pos, "a parenthesized query")
	case !t.is("SELECT"):
		if w := statementWord(t); w == "VALUES" || w == "FROM" {
			return nil, unsupported(t.pos, w+" in a set operation")
		}
		return nil, p.expected("SELECT")
	}
	body, err := p.selectCore()
	if err != nil {
		return nil, err
	}
	return &Query{P: t.pos, Body: body}, nil
}

// cte is one name [(columns)] AS (query) of WITH.
func (p *parser) cte() (*CTE, error) {
	t := p.peek()
	if t.kind != tQIdent && (t.kind != tIdent || reserved[strings.ToUpper(t.text)]) {
		return nil, p.expected("a name for WITH's query")
	}
	c := &CTE{P: t.pos, Name: p.ident()}
	if p.peek().op("(") {
		cols, err := p.identList()
		if err != nil {
			return nil, err
		}
		c.Columns = cols
	}
	if err := p.expect("AS"); err != nil {
		return nil, err
	}
	if p.accept("NOT") {
		if err := p.expect("MATERIALIZED"); err != nil {
			return nil, err
		}
	} else {
		p.accept("MATERIALIZED")
	}
	q, err := p.subquery()
	if err != nil {
		return nil, err
	}
	c.Query = q
	return c, nil
}

// subquery is ( query ).
func (p *parser) subquery() (*Query, error) {
	if err := p.expectOp("("); err != nil {
		return nil, err
	}
	if err := p.enter(); err != nil {
		return nil, err
	}
	defer p.leave()
	q, err := p.query()
	if err != nil {
		return nil, err
	}
	return q, p.expectOp(")")
}

// identList is ( name, name, … ).
func (p *parser) identList() ([]*Ident, error) {
	var out []*Ident
	_, err := p.parenList(func() error {
		t := p.peek()
		if t.kind != tIdent && t.kind != tQIdent {
			return p.expected("a name")
		}
		out = append(out, p.ident())
		return nil
	})
	return out, err
}

func (p *parser) orderItem() (*OrderItem, error) {
	t := p.peek()
	e, err := p.expr()
	if err != nil {
		return nil, err
	}
	it := &OrderItem{P: t.pos, Expr: e}
	return it, p.orderDirection(it)
}

func (p *parser) orderDirection(it *OrderItem) error {
	if p.accept("DESC") {
		it.Desc = true
	} else {
		it.Asc = p.accept("ASC")
	}
	if p.peek().is("COLLATE") {
		return unsupported(p.peek().pos, "COLLATE")
	}
	if p.accept("NULLS") {
		switch {
		case p.accept("FIRST"):
			b := true
			it.NullsFirst = &b
		case p.accept("LAST"):
			b := false
			it.NullsFirst = &b
		default:
			return p.expected("FIRST or LAST")
		}
	}
	return nil
}

// clauseEnd reports whether t ends the select list: a clause, the query's end.
func clauseEnd(t token) bool {
	if t.kind == tEOF || t.op(";") || t.op(")") {
		return true
	}
	if t.kind != tIdent {
		return false
	}
	switch strings.ToUpper(t.text) {
	case "FROM", "WHERE", "GROUP", "HAVING", "ORDER", "LIMIT", "OFFSET", "UNION", "INTERSECT", "EXCEPT",
		"QUALIFY", "WINDOW":
		return true
	}
	return false
}

func (p *parser) selectCore() (*Select, error) {
	t := p.next() // SELECT
	s := &Select{P: t.pos}
	if p.accept("DISTINCT") {
		if p.peek().is("ON") {
			return nil, unsupported(p.peek().pos, "DISTINCT ON")
		}
		s.Distinct = true
	} else {
		p.accept("ALL")
	}
	for {
		it, err := p.selectItem()
		if err != nil {
			return nil, err
		}
		s.Items = append(s.Items, it)
		if !p.acceptOp(",") {
			break
		}
		if clauseEnd(p.peek()) { // a trailing comma
			break
		}
	}
	if p.accept("FROM") {
		for {
			it, err := p.fromItem()
			if err != nil {
				return nil, err
			}
			s.From = append(s.From, it)
			if !p.acceptOp(",") {
				break
			}
		}
	}
	if p.accept("WHERE") {
		e, err := p.expr()
		if err != nil {
			return nil, err
		}
		s.Where = e
	}
	if p.accept("GROUP") {
		if err := p.expect("BY"); err != nil {
			return nil, err
		}
		if p.accept("ALL") {
			s.GroupByAll = true
		} else {
			if u := p.peek(); u.is("GROUPING") || u.is("ROLLUP") || u.is("CUBE") {
				return nil, unsupported(u.pos, strings.ToUpper(u.text))
			}
			for {
				e, err := p.expr()
				if err != nil {
					return nil, err
				}
				s.GroupBy = append(s.GroupBy, e)
				if !p.acceptOp(",") {
					break
				}
			}
		}
	}
	if p.accept("HAVING") {
		e, err := p.expr()
		if err != nil {
			return nil, err
		}
		s.Having = e
	}
	if u := p.peek(); u.is("WINDOW") {
		return nil, unsupported(u.pos, "WINDOW")
	}
	if p.accept("QUALIFY") {
		e, err := p.expr()
		if err != nil {
			return nil, err
		}
		s.Qualify = e
	}
	return s, nil
}

func (p *parser) selectItem() (*SelectItem, error) {
	t := p.peek()
	// * or t.*
	if t.op("*") {
		p.next()
		st, err := p.starModifiers(&Star{P: t.pos})
		return &SelectItem{P: t.pos, Star: st}, err
	}
	if (t.kind == tIdent || t.kind == tQIdent) && p.peekAt(1).op(".") && p.peekAt(2).op("*") {
		id := p.ident()
		p.next()
		p.next()
		st, err := p.starModifiers(&Star{P: t.pos, Table: id})
		return &SelectItem{P: t.pos, Star: st}, err
	}
	if t.is("COLUMNS") && p.peekAt(1).op("(") {
		return nil, unsupported(t.pos, "COLUMNS(…)")
	}
	e, err := p.expr()
	if err != nil {
		return nil, err
	}
	it := &SelectItem{P: t.pos, Expr: e}
	alias, err := p.alias()
	it.Alias = alias
	return it, err
}

// alias is an expression's or a table's alias, [AS] name, or nil.
func (p *parser) alias() (*Ident, error) {
	if p.accept("AS") {
		t := p.peek()
		if t.kind != tIdent && t.kind != tQIdent {
			return nil, p.expected("an alias")
		}
		if t.kind == tIdent && reserved[strings.ToUpper(t.text)] {
			return nil, Errorf(t.pos, uerr.KindValue, "%s is a reserved word", strings.ToUpper(t.text)).
				Hint("quote it to use it as a name: \"%s\"", t.text)
		}
		return p.ident(), nil
	}
	t := p.peek()
	if t.kind == tQIdent || (t.kind == tIdent && !reserved[strings.ToUpper(t.text)]) {
		return p.ident(), nil
	}
	return nil, nil
}

func (p *parser) ident() *Ident {
	t := p.next()
	return &Ident{P: t.pos, Name: t.text, Quoted: t.kind == tQIdent}
}

func (p *parser) starModifiers(st *Star) (*Star, error) {
	if p.accept("EXCLUDE") {
		_, err := p.parenList(func() error {
			t := p.peek()
			if t.kind != tIdent && t.kind != tQIdent {
				return p.expected("a column's name")
			}
			id := p.ident()
			if p.peek().op(".") {
				return unsupported(p.peek().pos, "a qualified name in EXCLUDE")
			}
			st.Exclude = append(st.Exclude, id)
			return nil
		})
		if err != nil {
			return nil, err
		}
	}
	if p.accept("REPLACE") {
		_, err := p.parenList(func() error {
			t := p.peek()
			e, err := p.expr()
			if err != nil {
				return err
			}
			if err := p.expect("AS"); err != nil {
				return err
			}
			u := p.peek()
			if u.kind != tIdent && u.kind != tQIdent {
				return p.expected("the name of the column replaced")
			}
			st.Replace = append(st.Replace, &SelectItem{P: t.pos, Expr: e, Alias: p.ident()})
			return nil
		})
		if err != nil {
			return nil, err
		}
	}
	if u := p.peek(); u.is("RENAME") || u.is("LIKE") || u.is("SIMILAR") {
		return nil, unsupported(u.pos, "* "+strings.ToUpper(u.text))
	}
	return st, nil
}

// parenList parses ( item, item, … ), or one item without parentheses.
func (p *parser) parenList(item func() error) (int, error) {
	if !p.acceptOp("(") {
		return 1, item()
	}
	n := 0
	for {
		if err := item(); err != nil {
			return n, err
		}
		n++
		if !p.acceptOp(",") {
			break
		}
	}
	return n, p.expectOp(")")
}

// fromItem is an item of FROM and the joins that follow it.
func (p *parser) fromItem() (FromItem, error) {
	left, err := p.fromPrimary()
	if err != nil {
		return nil, err
	}
	for {
		t := p.peek()
		kind := ""
		switch {
		case t.is("JOIN"):
			p.next()
			kind = "INNER"
		case t.is("INNER"):
			p.next()
			kind = "INNER"
			if err := p.expect("JOIN"); err != nil {
				return nil, err
			}
		case t.is("LEFT") || t.is("RIGHT") || t.is("FULL"):
			p.next()
			kind = strings.ToUpper(t.text)
			if u := p.peek(); u.is("SEMI") || u.is("ANTI") || u.is("ASOF") {
				return nil, unsupported(u.pos, strings.ToUpper(u.text)+" JOIN")
			}
			p.accept("OUTER")
			if err := p.expect("JOIN"); err != nil {
				return nil, err
			}
		case t.is("CROSS"):
			p.next()
			kind = "CROSS"
			if err := p.expect("JOIN"); err != nil {
				return nil, err
			}
		case t.is("NATURAL") || t.is("SEMI") || t.is("ANTI") || t.is("ASOF") || t.is("POSITIONAL"):
			return nil, unsupported(t.pos, strings.ToUpper(t.text)+" JOIN")
		default:
			return left, nil
		}
		if err := p.enter(); err != nil {
			return nil, err
		}
		right, err := p.fromPrimary()
		p.leave()
		if err != nil {
			return nil, err
		}
		j := &Join{P: t.pos, Kind: kind, Left: left, Right: right}
		if kind != "CROSS" {
			switch {
			case p.accept("ON"):
				e, err := p.expr()
				if err != nil {
					return nil, err
				}
				j.On = e
			case p.accept("USING"):
				cols, err := p.identList()
				if err != nil {
					return nil, err
				}
				j.Using = cols
			default:
				return nil, p.expected("ON or USING")
			}
		}
		left = j
	}
}

// fromPrimary is a table or a subquery, with its alias.
func (p *parser) fromPrimary() (FromItem, error) {
	t := p.peek()
	if t.is("LATERAL") {
		// Refused by name, where it was no table's name (the v0.10 audit's R22).
		return nil, unsupported(t.pos, "LATERAL").
			Hint("a correlated subquery in SELECT or WHERE asks the same of each row")
	}
	if t.op("(") {
		if u := p.peekAt(1); !(u.is("SELECT") || u.is("WITH")) {
			return nil, unsupported(t.pos, "a parenthesized join or a VALUES list in FROM")
		}
		q, err := p.subquery()
		if err != nil {
			return nil, err
		}
		sq := &Subquery{P: t.pos, Query: q}
		alias, err := p.alias()
		if err != nil {
			return nil, err
		}
		sq.Alias = alias
		if alias != nil && p.peek().op("(") {
			if sq.Columns, err = p.identList(); err != nil {
				return nil, err
			}
		}
		return sq, nil
	}
	return p.tableRef()
}

func (p *parser) tableRef() (*TableName, error) {
	t := p.peek()
	switch {
	case t.kind == tString:
		return nil, Errorf(t.pos, uerr.KindUnsupported, "reading a file from SQL is not supported").
			Hint("register the file's frame with the SQLContext and name it")
	case t.kind == tIdent && reserved[strings.ToUpper(t.text)]:
		return nil, p.expected("a table's name")
	case t.kind != tIdent && t.kind != tQIdent:
		return nil, p.expected("a table's name")
	}
	name := p.ident()
	if p.peek().op(".") {
		return nil, unsupported(p.peek().pos, "a table of a schema or catalog").
			Hint("tables are the frames registered with the SQLContext, named alone")
	}
	if p.peek().op("(") {
		return nil, Errorf(t.pos, uerr.KindUnsupported, "the table function %s is not supported", name.Name).
			Hint("tables are the frames registered with the SQLContext")
	}
	tn := &TableName{P: t.pos, Name: name}
	alias, err := p.alias()
	if err != nil {
		return nil, err
	}
	tn.Alias = alias
	if alias != nil && p.peek().op("(") {
		if tn.Columns, err = p.identList(); err != nil {
			return nil, err
		}
	}
	if u := p.peek(); u.is("TABLESAMPLE") || u.is("USING") && p.peekAt(1).is("SAMPLE") {
		return nil, unsupported(u.pos, "TABLESAMPLE")
	}
	return tn, nil
}

// --- expressions ---------------------------------------------------------------

func (p *parser) expr() (Expr, error) {
	if err := p.enter(); err != nil {
		return nil, err
	}
	defer p.leave()
	return p.or()
}

func (p *parser) or() (Expr, error) {
	l, err := p.and()
	if err != nil {
		return nil, err
	}
	for p.peek().is("OR") {
		t := p.next()
		r, err := p.and()
		if err != nil {
			return nil, err
		}
		l = &Binary{P: t.pos, Op: "OR", L: l, R: r}
	}
	return l, nil
}

func (p *parser) and() (Expr, error) {
	l, err := p.not()
	if err != nil {
		return nil, err
	}
	for p.peek().is("AND") {
		t := p.next()
		r, err := p.not()
		if err != nil {
			return nil, err
		}
		l = &Binary{P: t.pos, Op: "AND", L: l, R: r}
	}
	return l, nil
}

func (p *parser) not() (Expr, error) {
	if t := p.peek(); t.is("NOT") {
		p.next()
		if err := p.enter(); err != nil {
			return nil, err
		}
		defer p.leave()
		x, err := p.not()
		if err != nil {
			return nil, err
		}
		return &Unary{P: t.pos, Op: "NOT", X: x}, nil
	}
	return p.is()
}

func (p *parser) is() (Expr, error) {
	l, err := p.cmp()
	if err != nil {
		return nil, err
	}
	for {
		t := p.peek()
		switch {
		case t.is("ISNULL"):
			p.next()
			l = &IsNull{P: t.pos, X: l}
		case t.is("NOTNULL"):
			p.next()
			l = &IsNull{P: t.pos, X: l, Not: true}
		case t.is("IS"):
			p.next()
			not := p.accept("NOT")
			switch u := p.peek(); {
			case u.is("NULL"):
				p.next()
				l = &IsNull{P: t.pos, X: l, Not: not}
			case u.is("DISTINCT"):
				p.next()
				if err := p.expect("FROM"); err != nil {
					return nil, err
				}
				r, err := p.cmp()
				if err != nil {
					return nil, err
				}
				l = &IsDistinct{P: t.pos, L: l, R: r, Not: not}
			case u.is("TRUE") || u.is("FALSE") || u.is("UNKNOWN"):
				return nil, unsupported(u.pos, "IS "+strings.ToUpper(u.text))
			default:
				return nil, p.expected("NULL or DISTINCT FROM")
			}
		default:
			return l, nil
		}
	}
}

var cmpOps = map[string]string{"=": "=", "==": "=", "<>": "!=", "!=": "!=", "<": "<", "<=": "<=", ">": ">", ">=": ">="}

func (p *parser) cmp() (Expr, error) {
	l, err := p.in()
	if err != nil {
		return nil, err
	}
	for {
		t := p.peek()
		op, ok := cmpOps[t.text]
		if t.kind != tOp || !ok {
			return l, nil
		}
		p.next()
		if u := p.peek(); u.is("ANY") || u.is("ALL") || u.is("SOME") {
			return nil, unsupported(u.pos, strings.ToUpper(u.text)+" (…)")
		}
		r, err := p.in()
		if err != nil {
			return nil, err
		}
		l = &Binary{P: t.pos, Op: op, L: l, R: r}
	}
}

// in is the level of BETWEEN, IN and LIKE.
func (p *parser) in() (Expr, error) {
	l, err := p.other()
	if err != nil {
		return nil, err
	}
	for {
		t := p.peek()
		not := false
		if t.is("NOT") {
			u := p.peekAt(1)
			if !(u.is("BETWEEN") || u.is("IN") || u.is("LIKE") || u.is("ILIKE") || u.is("GLOB") || u.is("SIMILAR")) {
				return l, nil
			}
			p.next()
			not = true
			t = p.peek()
		}
		switch {
		case t.is("BETWEEN"):
			p.next()
			if p.accept("SYMMETRIC") {
				return nil, unsupported(t.pos, "BETWEEN SYMMETRIC")
			}
			lo, err := p.other()
			if err != nil {
				return nil, err
			}
			if err := p.expect("AND"); err != nil {
				return nil, err
			}
			hi, err := p.other()
			if err != nil {
				return nil, err
			}
			l = &Between{P: t.pos, X: l, Lo: lo, Hi: hi, Not: not}
		case t.is("IN"):
			p.next()
			if !p.peek().op("(") {
				return nil, p.expected("(")
			}
			if u := p.peekAt(1); u.is("SELECT") || u.is("WITH") {
				q, err := p.subquery()
				if err != nil {
					return nil, err
				}
				l = &InSubquery{P: t.pos, X: l, Query: q, Not: not}
				continue
			} else if u.is("FROM") || u.is("VALUES") {
				return nil, unsupported(u.pos, "IN ("+strings.ToUpper(u.text)+" …)")
			}
			p.next()
			var list []Expr
			for {
				e, err := p.expr()
				if err != nil {
					return nil, err
				}
				list = append(list, e)
				if !p.acceptOp(",") {
					break
				}
			}
			if err := p.expectOp(")"); err != nil {
				return nil, err
			}
			l = &InList{P: t.pos, X: l, List: list, Not: not}
		case t.is("LIKE") || t.is("ILIKE"):
			p.next()
			pat, err := p.other()
			if err != nil {
				return nil, err
			}
			if u := p.peek(); u.is("ESCAPE") {
				return nil, unsupported(u.pos, "LIKE … ESCAPE")
			}
			l = &Like{P: t.pos, X: l, Pattern: pat, Not: not, ILike: t.is("ILIKE")}
		case t.is("GLOB") || t.is("SIMILAR"):
			return nil, unsupported(t.pos, strings.ToUpper(t.text))
		default:
			if not {
				return nil, p.unexpected(t)
			}
			return l, nil
		}
	}
}

// other is the level of the operators PostgreSQL's grammar names Op: ||.
func (p *parser) other() (Expr, error) {
	l, err := p.add()
	if err != nil {
		return nil, err
	}
	for p.peek().op("||") {
		t := p.next()
		r, err := p.add()
		if err != nil {
			return nil, err
		}
		l = &Binary{P: t.pos, Op: "||", L: l, R: r}
	}
	return l, nil
}

func (p *parser) add() (Expr, error) {
	l, err := p.mul()
	if err != nil {
		return nil, err
	}
	for t := p.peek(); t.op("+") || t.op("-"); t = p.peek() {
		p.next()
		r, err := p.mul()
		if err != nil {
			return nil, err
		}
		l = &Binary{P: t.pos, Op: t.text, L: l, R: r}
	}
	return l, nil
}

func (p *parser) mul() (Expr, error) {
	l, err := p.pow()
	if err != nil {
		return nil, err
	}
	for t := p.peek(); t.op("*") || t.op("/") || t.op("//") || t.op("%"); t = p.peek() {
		p.next()
		r, err := p.pow()
		if err != nil {
			return nil, err
		}
		l = &Binary{P: t.pos, Op: t.text, L: l, R: r}
	}
	return l, nil
}

func (p *parser) pow() (Expr, error) {
	l, err := p.unary()
	if err != nil {
		return nil, err
	}
	for t := p.peek(); t.op("^") || t.op("**"); t = p.peek() {
		p.next()
		r, err := p.unary()
		if err != nil {
			return nil, err
		}
		l = &Binary{P: t.pos, Op: "^", L: l, R: r}
	}
	return l, nil
}

func (p *parser) unary() (Expr, error) {
	if t := p.peek(); t.op("-") || t.op("+") {
		p.next()
		if err := p.enter(); err != nil {
			return nil, err
		}
		defer p.leave()
		x, err := p.unary()
		if err != nil {
			return nil, err
		}
		return &Unary{P: t.pos, Op: t.text, X: x}, nil
	}
	return p.cast()
}

func (p *parser) cast() (Expr, error) {
	x, err := p.primary()
	if err != nil {
		return nil, err
	}
	for {
		t := p.peek()
		switch {
		case t.op("::"):
			p.next()
			ty, err := p.typeName()
			if err != nil {
				return nil, err
			}
			x = &Cast{P: t.pos, X: x, Type: ty}
		case t.op("["):
			return nil, unsupported(t.pos, "a subscript")
		case t.is("COLLATE"):
			return nil, unsupported(t.pos, "COLLATE")
		default:
			return x, nil
		}
	}
}

func (p *parser) primary() (Expr, error) {
	t := p.peek()
	switch t.kind {
	case tInt:
		p.next()
		return &IntLit{P: t.pos, Text: t.text}, nil
	case tNum:
		p.next()
		return &NumLit{P: t.pos, Text: t.text}, nil
	case tString:
		p.next()
		return &StringLit{P: t.pos, Value: t.text}, nil
	case tParam:
		p.next()
		if t.text == "?" {
			if p.dollar {
				return nil, Errorf(t.pos, uerr.KindValue, "? and $n parameters are mixed").Hint("number them all, $1, $2, …, or none")
			}
			p.params++
			return &Param{P: t.pos, Index: p.params - 1}, nil
		}
		if p.params > 0 {
			return nil, Errorf(t.pos, uerr.KindValue, "? and $n parameters are mixed").Hint("number them all, $1, $2, …, or none")
		}
		n, err := strconv.Atoi(t.text[1:])
		if err != nil || n < 1 || n > MaxTokens {
			return nil, Errorf(t.pos, uerr.KindValue, "%s is no parameter: they count from $1", t.text)
		}
		p.dollar = true
		return &Param{P: t.pos, Index: n - 1}, nil
	case tOp:
		if t.op("(") {
			if u := p.peekAt(1); u.is("SELECT") || u.is("WITH") {
				q, err := p.subquery()
				if err != nil {
					return nil, err
				}
				return &ScalarSub{P: t.pos, Query: q}, nil
			} else if u.is("FROM") || u.is("VALUES") {
				return nil, unsupported(u.pos, "a subquery beginning with "+strings.ToUpper(u.text))
			}
			p.next()
			e, err := p.expr()
			if err != nil {
				return nil, err
			}
			if p.peek().op(",") {
				return nil, unsupported(p.peek().pos, "a row value")
			}
			return e, p.expectOp(")")
		}
		if t.op("[") {
			return nil, unsupported(t.pos, "a list literal")
		}
		if t.op("{") {
			return nil, unsupported(t.pos, "a struct literal")
		}
		return nil, p.unexpected(t)
	case tQIdent:
		return p.nameOrCall()
	case tIdent:
	default:
		return nil, p.unexpected(t)
	}
	switch w := strings.ToUpper(t.text); w {
	case "NULL":
		p.next()
		return &NullLit{P: t.pos}, nil
	case "TRUE", "FALSE":
		p.next()
		return &BoolLit{P: t.pos, Value: w == "TRUE"}, nil
	case "CASE":
		return p.caseExpr()
	case "CAST", "TRY_CAST":
		p.next()
		if err := p.expectOp("("); err != nil {
			return nil, err
		}
		x, err := p.expr()
		if err != nil {
			return nil, err
		}
		if err := p.expect("AS"); err != nil {
			return nil, err
		}
		ty, err := p.typeName()
		if err != nil {
			return nil, err
		}
		return &Cast{P: t.pos, X: x, Type: ty, Try: w == "TRY_CAST"}, p.expectOp(")")
	case "EXISTS":
		p.next()
		if !p.peek().op("(") {
			return nil, p.expected("( after EXISTS")
		}
		if u := p.peekAt(1); !(u.is("SELECT") || u.is("WITH")) {
			return nil, p.expected("a query after EXISTS (")
		}
		q, err := p.subquery()
		if err != nil {
			return nil, err
		}
		return &Exists{P: t.pos, Query: q}, nil
	case "INTERVAL":
		return nil, unsupported(t.pos, "INTERVAL")
	case "DATE", "TIMESTAMP", "TIME", "TIMESTAMPTZ":
		if u := p.peekAt(1); u.kind == tString {
			p.next()
			ty := &TypeName{P: t.pos, Name: w, Written: t.text, Builtin: builtinTypes[w]}
			if w == "TIMESTAMPTZ" {
				ty.Name = "TIMESTAMP WITH TIME ZONE"
			}
			p.next()
			return &TypedLit{P: t.pos, Type: ty, Value: u.text}, nil
		}
	}
	if w := strings.ToUpper(t.text); reserved[w] && !((w == "LEFT" || w == "RIGHT") && p.peekAt(1).op("(")) {
		// LEFT and RIGHT begin joins, and name functions too (the v0.10 audit's
		// R19).
		return nil, p.unexpected(t)
	}
	return p.nameOrCall()
}

// nameOrCall is a column, a.b, or a function's call.
func (p *parser) nameOrCall() (Expr, error) {
	first := p.ident()
	if p.peek().op("(") {
		return p.call(first)
	}
	ref := &ColumnRef{P: first.P, Parts: []*Ident{first}}
	for p.peek().op(".") {
		p.next()
		t := p.peek()
		if t.kind != tIdent && t.kind != tQIdent {
			return nil, p.expected("a name after .")
		}
		id := p.ident()
		if p.peek().op("(") {
			return nil, unsupported(id.P, "a method call, x.f()")
		}
		ref.Parts = append(ref.Parts, id)
	}
	if len(ref.Parts) > 2 {
		return nil, unsupported(ref.P, "a name of more than two parts")
	}
	return ref, nil
}

func (p *parser) call(name *Ident) (Expr, error) {
	p.next() // (
	f := &Func{P: name.P, Name: strings.ToLower(name.Name)}
	if err := p.enter(); err != nil {
		return nil, err
	}
	defer p.leave()
	switch f.Name {
	case "extract":
		// EXTRACT(field FROM x), the field a name or a string.
		t := p.next()
		if t.kind != tIdent && t.kind != tString && t.kind != tQIdent {
			return nil, Errorf(t.pos, uerr.KindValue, "expected EXTRACT's field, found %s", describe(t))
		}
		if err := p.expect("FROM"); err != nil {
			return nil, err
		}
		x, err := p.expr()
		if err != nil {
			return nil, err
		}
		return &Extract{P: name.P, Field: strings.ToLower(t.text), X: x}, p.expectOp(")")
	case "position", "trim", "overlay":
		return nil, unsupported(name.P, strings.ToUpper(f.Name))
	}
	switch {
	case p.peek().op("*"):
		p.next()
		f.Star = true
	case p.peek().op(")"):
	default:
		if p.accept("DISTINCT") {
			f.Distinct = true
		} else {
			p.accept("ALL")
		}
		for {
			e, err := p.expr()
			if err != nil {
				return nil, err
			}
			if p.peek().op(":=") || p.peek().op(":") {
				return nil, unsupported(p.peek().pos, "a named argument")
			}
			f.Args = append(f.Args, e)
			if f.Name == "substring" && len(f.Args) == 1 && p.peek().is("FROM") {
				// SUBSTRING(s FROM start [FOR length]): substring(s, start, length).
				p.next()
				start, err := p.expr()
				if err != nil {
					return nil, err
				}
				f.Args = append(f.Args, start)
				if p.accept("FOR") {
					n, err := p.expr()
					if err != nil {
						return nil, err
					}
					f.Args = append(f.Args, n)
				}
				break
			}
			if !p.acceptOp(",") {
				break
			}
		}
		if p.peek().is("ORDER") {
			return nil, unsupported(p.peek().pos, "ORDER BY in a function's arguments")
		}
	}
	if err := p.expectOp(")"); err != nil {
		return nil, err
	}
	if u := p.peek(); u.is("FILTER") && p.peekAt(1).op("(") {
		p.next()
		p.next()
		if err := p.expect("WHERE"); err != nil {
			return nil, err
		}
		e, err := p.expr()
		if err != nil {
			return nil, err
		}
		f.Filter = e
		if err := p.expectOp(")"); err != nil {
			return nil, err
		}
	}
	if u := p.peek(); u.is("OVER") {
		p.next()
		w, err := p.window(u.pos)
		if err != nil {
			return nil, err
		}
		f.Over = w
	}
	if u := p.peek(); u.is("WITHIN") || u.is("RESPECT") || u.is("IGNORE") {
		return nil, unsupported(u.pos, strings.ToUpper(u.text))
	}
	return f, nil
}

// window is OVER's ( [PARTITION BY …] [ORDER BY …] ); a frame, or a named window,
// is refused.
func (p *parser) window(at Pos) (*Window, error) {
	if t := p.peek(); t.kind == tIdent || t.kind == tQIdent {
		return nil, unsupported(t.pos, "a named window")
	}
	if err := p.expectOp("("); err != nil {
		return nil, err
	}
	w := &Window{P: at}
	if p.accept("PARTITION") {
		if err := p.expect("BY"); err != nil {
			return nil, err
		}
		for {
			e, err := p.expr()
			if err != nil {
				return nil, err
			}
			w.Partition = append(w.Partition, e)
			if !p.acceptOp(",") {
				break
			}
		}
	}
	if p.accept("ORDER") {
		if err := p.expect("BY"); err != nil {
			return nil, err
		}
		for {
			it, err := p.orderItem()
			if err != nil {
				return nil, err
			}
			w.Order = append(w.Order, it)
			if !p.acceptOp(",") {
				break
			}
		}
	}
	if u := p.peek(); u.is("ROWS") || u.is("RANGE") || u.is("GROUPS") {
		return nil, unsupported(u.pos, "a window frame, "+strings.ToUpper(u.text))
	}
	return w, p.expectOp(")")
}

func (p *parser) caseExpr() (Expr, error) {
	t := p.next() // CASE
	if err := p.enter(); err != nil {
		return nil, err
	}
	defer p.leave()
	c := &Case{P: t.pos}
	if !p.peek().is("WHEN") {
		op, err := p.expr()
		if err != nil {
			return nil, err
		}
		c.Operand = op
	}
	for p.accept("WHEN") {
		cond, err := p.expr()
		if err != nil {
			return nil, err
		}
		if err := p.expect("THEN"); err != nil {
			return nil, err
		}
		then, err := p.expr()
		if err != nil {
			return nil, err
		}
		c.Whens = append(c.Whens, &When{Cond: cond, Then: then})
	}
	if len(c.Whens) == 0 {
		return nil, p.expected("WHEN")
	}
	if p.accept("ELSE") {
		e, err := p.expr()
		if err != nil {
			return nil, err
		}
		c.Else = e
	}
	return c, p.expect("END")
}

// typeNames are the type names DuckDB knows, as DuckDB prints them.
var typeNames = map[string]string{
	"BOOLEAN": "BOOLEAN", "BOOL": "BOOLEAN", "LOGICAL": "BOOLEAN",
	"TINYINT": "TINYINT", "INT1": "TINYINT",
	"SMALLINT": "SMALLINT", "INT2": "SMALLINT", "SHORT": "SMALLINT",
	"INTEGER": "INTEGER", "INT": "INTEGER", "INT4": "INTEGER", "SIGNED": "INTEGER",
	"BIGINT": "BIGINT", "INT8": "BIGINT", "LONG": "BIGINT",
	"HUGEINT": "HUGEINT", "INT128": "HUGEINT",
	"UTINYINT": "UTINYINT", "USMALLINT": "USMALLINT", "UINTEGER": "UINTEGER", "UBIGINT": "UBIGINT",
	"REAL": "FLOAT", "FLOAT": "FLOAT", "FLOAT4": "FLOAT",
	"DOUBLE": "DOUBLE", "FLOAT8": "DOUBLE",
	"DECIMAL": "DECIMAL", "NUMERIC": "DECIMAL",
	"VARCHAR": "VARCHAR", "TEXT": "VARCHAR", "STRING": "VARCHAR", "CHAR": "VARCHAR", "BPCHAR": "VARCHAR",
	"BLOB": "BLOB", "BYTEA": "BLOB", "BINARY": "BLOB", "VARBINARY": "BLOB",
	"DATE": "DATE", "TIME": "TIME",
	"TIMESTAMP": "TIMESTAMP", "DATETIME": "TIMESTAMP",
	"TIMESTAMPTZ": "TIMESTAMP WITH TIME ZONE",
}

// builtinTypes are the type names PostgreSQL's grammar knows as types of its own.
var builtinTypes = map[string]bool{
	"INT": true, "INTEGER": true, "SMALLINT": true, "BIGINT": true, "REAL": true, "FLOAT": true,
	"DECIMAL": true, "NUMERIC": true, "BOOLEAN": true, "VARCHAR": true, "CHAR": true, "CHARACTER": true,
	"TIMESTAMP": true, "TIME": true,
}

func (p *parser) typeName() (*TypeName, error) {
	t := p.peek()
	if t.kind != tIdent && t.kind != tQIdent {
		return nil, p.expected("a type")
	}
	p.next()
	w := strings.ToUpper(t.text)
	switch {
	case w == "DOUBLE" && p.peek().is("PRECISION"):
		p.next()
		ty, err := p.typeParams(&TypeName{P: t.pos, Name: "DOUBLE", Written: "DOUBLE PRECISION", Builtin: true})
		return ty, err
	case w == "CHARACTER" && p.peek().is("VARYING"):
		p.next()
		w = "VARCHAR"
	case w == "CHARACTER":
		w = "VARCHAR"
	case w == "TIMESTAMP" && p.peek().is("WITH"):
		p.next()
		for _, kw := range []string{"TIME", "ZONE"} {
			if err := p.expect(kw); err != nil {
				return nil, err
			}
		}
		w = "TIMESTAMPTZ"
	case w == "TIMESTAMP" && p.peek().is("WITHOUT"):
		p.next()
		for _, kw := range []string{"TIME", "ZONE"} {
			if err := p.expect(kw); err != nil {
				return nil, err
			}
		}
	}
	name, ok := typeNames[w]
	if !ok {
		return nil, Errorf(t.pos, uerr.KindUnsupported, "the type %s is not supported", t.text)
	}
	ty := &TypeName{P: t.pos, Name: name, Written: t.text, Builtin: builtinTypes[w]}
	if w == "TIMESTAMPTZ" && !strings.EqualFold(t.text, "TIMESTAMPTZ") {
		ty.Builtin = true // TIMESTAMP WITH TIME ZONE
	}
	return p.typeParams(ty)
}

// typeParams parses a type's parameters, (15, 2), and what may follow its name.
func (p *parser) typeParams(ty *TypeName) (*TypeName, error) {
	name := ty.Name
	if p.acceptOp("(") {
		for {
			u := p.peek()
			if u.kind != tInt {
				return nil, p.expected("a type's parameter, an integer")
			}
			p.next()
			n, err := strconv.Atoi(u.text)
			if err != nil || n > 1000 {
				return nil, Errorf(u.pos, uerr.KindValue, "%s is no type's parameter", u.text)
			}
			ty.Params = append(ty.Params, n)
			if !p.acceptOp(",") {
				break
			}
		}
		if err := p.expectOp(")"); err != nil {
			return nil, err
		}
	}
	if name == "VARCHAR" || name == "BLOB" {
		ty.Params = nil // VARCHAR(n): DuckDB keeps no length
	}
	if name == "DECIMAL" && len(ty.Params) == 0 {
		ty.Params = []int{18, 3}
	}
	if name == "DECIMAL" && len(ty.Params) == 1 {
		ty.Params = append(ty.Params, 0)
	}
	if p.peek().op("[") {
		return nil, unsupported(p.peek().pos, "a list type")
	}
	return ty, nil
}
