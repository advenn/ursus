// Package sqlplain writes a qcheck query as plain DuckDB SQL (step 580, v0.10
// scope §5 item 4): no macros, no hidden columns, nothing that bends DuckDB toward
// ursus. Where sqlgen's SQL computes ursus's answer in DuckDB, this SQL is a
// question both engines answer by DuckDB's rules: ursus through its SQLContext,
// DuckDB as itself. The tree is only a source of random query shapes; its own
// semantics do not matter here.
//
// Each frame operation is a CTE holding the columns ast.Schema gives it, under
// their names, so later expressions read them by name and an answer's columns are
// the tree's. A Head or a Slice orders its input by the Sort right below it, if
// any, then by every column, so the rows it keeps are the same in both engines
// whatever order ties take. A root Sort orders the answer the same way, and the
// answer then compares row by row; any other compares as a multiset.
//
// Some queries are excluded (Rules): where ursus's SQL answers by a documented
// rule of its own (the v0.10 scope's X rows), where the cast is one whose answers
// sqlgen's rules show differ, or where a value is noisy, a float sum or an
// average whose last bits depend on the order of the additions, and an
// expression, a key or a LIMIT would read it.
package sqlplain

import (
	"fmt"
	"math"
	"strconv"
	"strings"
	"time"

	"github.com/advenn/ursus/qcheck/ast"
	"github.com/advenn/ursus/qcheck/model"
)

// Rule is an exclusion, or a translation that departs from the tree.
type Rule struct {
	ID  string
	Why string
}

// The rules. The X rules are the scope's documented differences, or casts whose
// answers differ by sqlgen's rules of the same name; the P rules are this
// emitter's own limits; the T rules are translations.
const (
	XNaNCmp    = "X-NAN-CMP"
	XIntWrap   = "X-INT-WRAP"
	XZeroKey   = "X-ZERO-KEY"
	XCastRound = "X-CAST-ROUND"
	XParse     = "X-PARSE"
	XText      = "X-TEXT"
	PNoisy     = "P-NOISY"
	PSliceNeg  = "P-SLICE-NEG"
	PDateLit   = "P-DATE-LIT"
	PDateCast  = "P-DATE-CAST"
	PNulLit    = "P-NUL-LIT"
	PWide      = "P-WIDE"
	TBoolSum   = "T-BOOL-SUM"
)

// Rules are every rule.
var Rules = []Rule{
	{XNaNCmp, "a comparison with a float side: NaN equals NaN and is greatest in DuckDB, IEEE in ursus (scope §4)"},
	{XIntWrap, "DuckDB raised an overflow, which ursus's integers wrap (scope §4): counted when the engines run, not emitted"},
	{XZeroKey, "a float key, in ORDER BY, ON, IN and count(DISTINCT), is (x + 0.0): -0 and +0 are one key in ursus, two in DuckDB (sqlgen's T-KEY-ZERO)"},
	{XCastRound, "a float cast to an integer: DuckDB rounds, ursus's cast is exact or null (sqlgen's T-CAST-EXACT)"},
	{XParse, "text cast to a number, a Boolean or a date: DuckDB's grammar is wider (sqlgen's T-PARSE-*)"},
	{XText, "a float or a date cast to text: DuckDB's digits and years are its own (sqlgen's T-FLOAT-TEXT, T-DATE-TEXT)"},
	{PNoisy, "an expression, a key, a rename or a LIMIT reads a float sum or an average, whose last bits depend on the order of the additions"},
	{PSliceNeg, "a slice from the end: SQL's OFFSET counts from the start"},
	{PDateLit, "a date literal outside years 1 to 9999, which DATE '…' cannot write"},
	{PDateCast, "a cast between a date and a number, which DuckDB has no cast for"},
	{PNulLit, "a text literal holding a NUL, which SQL text cannot carry"},
	{PWide, "a type or function of the wide generator's, not yet emitted"},
	{TBoolSum, "sum of a Boolean is sum(CAST(x AS INTEGER)), as DuckDB has no sum of BOOLEAN"},
}

// Excluded is the error of a query the emitter does not write.
type Excluded struct {
	Rule string
	Why  string
}

func (e *Excluded) Error() string { return e.Rule + ": " + e.Why }

// SQL is a query's plain SQL.
type SQL struct {
	Text string
	// Ordered is whether the answer's order is total and promised: a root Sort's,
	// over no noisy column.
	Ordered bool
	Fired   map[string]int // the T and X-ZERO-KEY rules each translation fired
}

// Type is a base type's SQL name.
func Type(t model.Type) (string, bool) {
	switch t {
	case model.Bool:
		return "BOOLEAN", true
	case model.Int8:
		return "TINYINT", true
	case model.Int16:
		return "SMALLINT", true
	case model.Int32:
		return "INTEGER", true
	case model.Int64:
		return "BIGINT", true
	case model.Int128:
		return "HUGEINT", true
	case model.Uint64:
		return "UBIGINT", true
	case model.Float64:
		return "DOUBLE", true
	case model.String:
		return "VARCHAR", true
	case model.Date:
		return "DATE", true
	}
	return "", false
}

// Quote is name as a quoted identifier.
func Quote(name string) string { return `"` + strings.ReplaceAll(name, `"`, `""`) + `"` }

// Emit writes q, a bounded query (ast.BoundedAll), over tables as plain SQL, or
// returns an *Excluded naming the rule that keeps it out.
func Emit(q *ast.Query, tables map[string]*model.Table) (s *SQL, err error) {
	e := &emitter{tables: tables, fired: map[string]int{}}
	defer func() {
		if v := recover(); v != nil {
			ex, ok := v.(*Excluded)
			if !ok {
				panic(v)
			}
			s, err = nil, ex
		}
	}()
	r := e.frame(q.Root)
	out := &SQL{Fired: e.fired}
	var b strings.Builder
	b.WriteString("WITH ")
	b.WriteString(strings.Join(e.ctes, ",\n     "))
	switch {
	case q.Count:
		fmt.Fprintf(&b, "\nSELECT count(*) AS %s FROM %s", Quote("n"), r.name)
	default:
		fmt.Fprintf(&b, "\nSELECT * FROM %s", r.name)
		if _, ok := q.Root.(*ast.Sort); ok && len(r.noisy) == 0 {
			fmt.Fprintf(&b, " ORDER BY %s", strings.Join(e.total(r, r.order), ", "))
			out.Ordered = true
		}
	}
	out.Text = b.String()
	return out, nil
}

// rel is a frame written as a CTE.
type rel struct {
	name  string // the CTE's name
	info  *ast.Info
	noisy map[string]bool // its noisy columns
	order []string        // a Sort's ORDER BY terms, for a Head or a Slice right above it
}

type emitter struct {
	tables map[string]*model.Table
	ctes   []string
	fired  map[string]int
}

func exclude(rule, why string, a ...any) { panic(&Excluded{Rule: rule, Why: fmt.Sprintf(why, a...)}) }

func (e *emitter) fire(id string) { e.fired[id]++ }

// cte adds a CTE whose body is body, holding f's columns.
func (e *emitter) cte(f ast.Frame, body string, noisy map[string]bool) *rel {
	info, err := ast.Schema(f, e.tables)
	if err != nil {
		panic(fmt.Sprintf("sqlplain: an ill-formed frame: %v", err))
	}
	for _, c := range info.Cols {
		if _, ok := Type(c.Type); !ok {
			exclude(PWide, "column %q is a %s", c.Name, c.Type)
		}
	}
	name := fmt.Sprintf("f%d", len(e.ctes)+1)
	e.ctes = append(e.ctes, name+" AS ("+body+")")
	return &rel{name: name, info: info, noisy: noisy}
}

func (e *emitter) frame(f ast.Frame) *rel {
	switch f := f.(type) {
	case *ast.Scan:
		return e.cte(f, "SELECT * FROM "+Quote(f.Table), nil)
	case *ast.Filter:
		in := e.frame(f.In)
		return e.cte(f, fmt.Sprintf("SELECT * FROM %s WHERE %s", in.name, e.expr(f.Pred, in)), in.noisy)
	case *ast.Select:
		in := e.frame(f.In)
		items := make([]string, len(f.Cols))
		noisy := map[string]bool{}
		for i, n := range f.Cols {
			items[i] = e.named(n, in, noisy)
		}
		return e.cte(f, fmt.Sprintf("SELECT %s FROM %s", strings.Join(items, ", "), in.name), noisy)
	case *ast.WithColumns:
		return e.withColumns(f)
	case *ast.GroupBy:
		return e.groupBy(f)
	case *ast.Sort:
		in := e.frame(f.In)
		terms := e.sortTerms(f, in)
		r := e.cte(f, fmt.Sprintf("SELECT * FROM %s ORDER BY %s", in.name, strings.Join(terms, ", ")), in.noisy)
		r.order = terms
		return r
	case *ast.Head:
		in := e.frame(f.In)
		return e.cte(f, fmt.Sprintf("SELECT * FROM %s ORDER BY %s LIMIT %d", in.name,
			strings.Join(e.total(in, in.order), ", "), f.N), in.noisy)
	case *ast.Slice:
		in := e.frame(f.In)
		if f.Offset < 0 {
			exclude(PSliceNeg, "Slice(%d, %d)", f.Offset, f.Len)
		}
		window := fmt.Sprintf("OFFSET %d", f.Offset)
		if f.Len >= 0 {
			window = fmt.Sprintf("LIMIT %d OFFSET %d", f.Len, f.Offset)
		}
		return e.cte(f, fmt.Sprintf("SELECT * FROM %s ORDER BY %s %s", in.name,
			strings.Join(e.total(in, in.order), ", "), window), in.noisy)
	case *ast.Join:
		return e.join(f)
	}
	panic(fmt.Sprintf("sqlplain: unknown frame %T", f))
}

// named is a select item: a column passed through under its name, or an
// expression aliased. A noisy column passes through only under its own name, the
// one its bounds are kept under.
func (e *emitter) named(n ast.Named, in *rel, noisy map[string]bool) string {
	if c, ok := n.E.(*ast.Col); ok && in.noisy[c.Name] {
		if c.Name != n.Name {
			exclude(PNoisy, "%q renamed %q", c.Name, n.Name)
		}
		noisy[n.Name] = true
		return Quote(n.Name)
	}
	x := e.expr(n.E, in)
	if c, ok := n.E.(*ast.Col); ok && c.Name == n.Name {
		return x
	}
	return x + " AS " + Quote(n.Name)
}

// withColumns is one CTE a column, each reading the columns the ones before it
// left, as WithColumns' expressions do.
func (e *emitter) withColumns(f *ast.WithColumns) *rel {
	in := e.frame(f.In)
	for i, n := range f.Cols {
		step := &ast.WithColumns{In: f.In, Cols: f.Cols[:i+1]}
		noisy := map[string]bool{}
		for k, v := range in.noisy {
			noisy[k] = v
		}
		delete(noisy, n.Name)
		x := e.namedValue(n, in, noisy)
		body := fmt.Sprintf("SELECT *, %s AS %s FROM %s", x, Quote(n.Name), in.name)
		if in.info.Col(n.Name) != nil {
			body = fmt.Sprintf("SELECT * REPLACE (%s AS %s) FROM %s", x, Quote(n.Name), in.name)
		}
		in = e.cte(step, body, noisy)
	}
	return in
}

// namedValue is n's expression, a noisy column read only as itself under its name.
func (e *emitter) namedValue(n ast.Named, in *rel, noisy map[string]bool) string {
	if c, ok := n.E.(*ast.Col); ok && in.noisy[c.Name] {
		if c.Name != n.Name {
			exclude(PNoisy, "%q renamed %q", c.Name, n.Name)
		}
		noisy[n.Name] = true
		return Quote(c.Name)
	}
	return e.expr(n.E, in)
}

func (e *emitter) groupBy(f *ast.GroupBy) *rel {
	in := e.frame(f.In)
	var items, by []string
	for i, k := range f.Keys {
		items = append(items, e.named(k, in, map[string]bool{}))
		by = append(by, strconv.Itoa(i+1))
	}
	noisy := map[string]bool{}
	for _, n := range f.Aggs {
		a := n.E.(*ast.Agg)
		items = append(items, e.agg(a, in)+" AS "+Quote(n.Name))
		if a.Op == ast.Mean || a.Op == ast.Sum && a.X != nil && a.X.Type() == model.Float64 {
			noisy[n.Name] = true
		}
	}
	if len(items) == 0 {
		exclude(PWide, "a group-by of no columns")
	}
	body := fmt.Sprintf("SELECT %s FROM %s", strings.Join(items, ", "), in.name)
	if len(by) > 0 {
		body += " GROUP BY " + strings.Join(by, ", ")
	}
	return e.cte(f, body, noisy)
}

func (e *emitter) agg(a *ast.Agg, in *rel) string {
	if a.Op == ast.Len {
		return "count(*)"
	}
	x := e.expr(a.X, in)
	t := a.X.Type()
	switch a.Op {
	case ast.Sum:
		if t == model.Bool {
			e.fire(TBoolSum)
			return "sum(CAST(" + x + " AS INTEGER))"
		}
		return "sum(" + x + ")"
	case ast.Mean:
		return "avg(" + x + ")"
	case ast.Min:
		return "min(" + x + ")"
	case ast.Max:
		return "max(" + x + ")"
	case ast.Count:
		return "count(" + x + ")"
	case ast.NUnique:
		return "count(DISTINCT " + e.key(x, t) + ")"
	}
	panic(fmt.Sprintf("sqlplain: unknown aggregate %v", a.Op))
}

// key is x as a key: a float's -0 made +0 (X-ZERO-KEY).
func (e *emitter) key(x string, t model.Type) string {
	if t == model.Float64 {
		e.fire(XZeroKey)
		return "(" + x + " + 0.0)"
	}
	return x
}

// sortTerms are a Sort's ORDER BY terms.
func (e *emitter) sortTerms(f *ast.Sort, in *rel) []string {
	terms := make([]string, len(f.Keys))
	for i, k := range f.Keys {
		if in.noisy[k.Col] {
			exclude(PNoisy, "a sort by %q", k.Col)
		}
		c := in.info.Col(k.Col)
		t := e.key(Quote(k.Col), c.Type)
		dir, nulls := " ASC", " NULLS FIRST"
		if k.Desc {
			dir = " DESC"
		}
		if k.NullsLast {
			nulls = " NULLS LAST"
		}
		terms[i] = t + dir + nulls
	}
	return terms
}

// total is first, then every column of in, ascending: an order in which rows tie
// only where they are alike. No noisy column may decide it.
func (e *emitter) total(in *rel, first []string) []string {
	if len(in.noisy) > 0 {
		exclude(PNoisy, "a LIMIT or an order over noisy columns")
	}
	terms := append([]string(nil), first...)
	for _, c := range in.info.Cols {
		terms = append(terms, e.key(Quote(c.Name), c.Type)+" ASC NULLS FIRST")
	}
	return terms
}

func (e *emitter) join(f *ast.Join) *rel {
	l, r := e.frame(f.L), e.frame(f.R)
	if l.noisy[f.LeftOn] || r.noisy[f.RightOn] {
		exclude(PNoisy, "a join on %q = %q", f.LeftOn, f.RightOn)
	}
	lt, rt := l.info.Col(f.LeftOn).Type, r.info.Col(f.RightOn).Type
	lk := func(q string) string { return e.key(q+Quote(f.LeftOn), lt) }
	rk := func(q string) string { return e.key(q+Quote(f.RightOn), rt) }
	switch f.How {
	case ast.Semi:
		return e.cte(f, fmt.Sprintf("SELECT * FROM %s WHERE %s IN (SELECT %s FROM %s)", l.name, lk(""), rk(""), r.name), l.noisy)
	case ast.Anti:
		return e.cte(f, fmt.Sprintf("SELECT * FROM %s AS l WHERE NOT EXISTS (SELECT * FROM %s AS r WHERE %s = %s)",
			l.name, r.name, rk("r."), lk("l.")), l.noisy)
	}
	coalesce := f.LeftOn == f.RightOn
	var items []string
	for _, c := range l.info.Cols {
		items = append(items, "l."+Quote(c.Name))
	}
	for _, c := range r.info.Cols {
		if coalesce && c.Name == f.RightOn {
			continue
		}
		item := "r." + Quote(c.Name)
		if l.info.Col(c.Name) != nil {
			item += " AS " + Quote(c.Name+"_right")
		}
		items = append(items, item)
	}
	kind := "JOIN"
	if f.How == ast.Left {
		kind = "LEFT JOIN"
	}
	return e.cte(f, fmt.Sprintf("SELECT %s FROM %s AS l %s %s AS r ON %s = %s", strings.Join(items, ", "),
		l.name, kind, r.name, lk("l."), rk("r.")), l.noisy)
}

// expr is x as SQL, every operator parenthesized.
func (e *emitter) expr(x ast.Expr, in *rel) string {
	switch x := x.(type) {
	case *ast.Col:
		if in.noisy[x.Name] {
			exclude(PNoisy, "an expression reads %q", x.Name)
		}
		return Quote(x.Name)
	case *ast.Lit:
		return lit(x)
	case *ast.Bin:
		if x.Op.IsCompare() && (x.L.Type() == model.Float64 || x.R.Type() == model.Float64) {
			exclude(XNaNCmp, "%v of %s and %s", x.Op, x.L.Type(), x.R.Type())
		}
		return "(" + e.expr(x.L, in) + " " + binOps[x.Op] + " " + e.expr(x.R, in) + ")"
	case *ast.Un:
		y := e.expr(x.X, in)
		switch x.Op {
		case ast.Not:
			return "(NOT " + y + ")"
		case ast.Neg:
			return "(-" + y + ")"
		case ast.Abs:
			return "abs(" + y + ")"
		case ast.IsNull:
			return "(" + y + " IS NULL)"
		case ast.IsNotNull:
			return "(" + y + " IS NOT NULL)"
		}
	case *ast.When:
		return "CASE WHEN " + e.expr(x.Cond, in) + " THEN " + e.expr(x.Then, in) + " ELSE " + e.expr(x.Else, in) + " END"
	case *ast.FillNull:
		// Both sides as FillNull's type, as sqlgen has it: coalesce takes their
		// supertype, DOUBLE for a BIGINT column and a DOUBLE fill, where the
		// model's FillNull keeps the column's, and a Sum of it the model holds
		// exact is a float sum, summed in each engine's order (step 581).
		return "coalesce(" + e.as(x.X, x.T, in) + ", " + e.as(x.With, x.T, in) + ")"
	case *ast.Cast:
		return e.cast(x, in)
	}
	exclude(PWide, "the expression %T", x)
	return ""
}

var binOps = map[ast.BinOp]string{ast.Add: "+", ast.Sub: "-", ast.Mul: "*", ast.Div: "/", ast.FloorDiv: "//",
	ast.Mod: "%", ast.Eq: "=", ast.Ne: "<>", ast.Lt: "<", ast.Le: "<=", ast.Gt: ">", ast.Ge: ">=",
	ast.And: "AND", ast.Or: "OR"}

// as is x as type t: x where it is a t, else a cast, under cast's exclusions.
func (e *emitter) as(x ast.Expr, t model.Type, in *rel) string {
	if x.Type() == t {
		return e.expr(x, in)
	}
	return e.cast(&ast.Cast{X: x, To: t}, in)
}

func (e *emitter) cast(x *ast.Cast, in *rel) string {
	from, to := x.X.Type(), x.To
	switch {
	case from == model.Float64 && to.IsInt():
		exclude(XCastRound, "%s to %s", from, to)
	case from == model.String && to != model.String:
		exclude(XParse, "%s to %s", from, to)
	case (from == model.Float64 || from == model.Date) && to == model.String:
		exclude(XText, "%s to %s", from, to)
	case (from == model.Date) != (to == model.Date):
		exclude(PDateCast, "%s to %s", from, to)
	}
	t, ok := Type(to)
	if !ok {
		exclude(PWide, "a cast to %s", to)
	}
	fn := "CAST("
	if x.Lossy {
		fn = "TRY_CAST("
	}
	return fn + e.expr(x.X, in) + " AS " + t + ")"
}

// lit is a literal: an integer bare, as SQL types it, but MinInt64, which is no
// literal; a float from its shortest text, cast, as a bare decimal is a DECIMAL.
func lit(l *ast.Lit) string {
	t, ok := Type(l.T)
	if !ok {
		exclude(PWide, "a %s literal", l.T)
	}
	if l.Null {
		return "CAST(NULL AS " + t + ")"
	}
	switch {
	case l.T.IsSignedInt() && l.T != model.Int128:
		v := l.V.(int64)
		switch {
		case v == math.MinInt64:
			return "(-9223372036854775807 - 1)"
		case v < 0:
			return "(" + strconv.FormatInt(v, 10) + ")"
		}
		return strconv.FormatInt(v, 10)
	case l.T == model.Float64:
		f := l.V.(float64)
		text := strconv.FormatFloat(f, 'g', -1, 64)
		switch {
		case math.IsNaN(f):
			text = "nan"
		case math.IsInf(f, 1):
			text = "inf"
		case math.IsInf(f, -1):
			text = "-inf"
		}
		return "CAST('" + text + "' AS DOUBLE)"
	case l.T == model.String:
		s := l.V.(string)
		if strings.ContainsRune(s, 0) {
			exclude(PNulLit, "%q", s)
		}
		return "'" + strings.ReplaceAll(s, "'", "''") + "'"
	case l.T == model.Bool:
		if l.V.(bool) {
			return "TRUE"
		}
		return "FALSE"
	case l.T == model.Date:
		d := time.Unix(0, 0).UTC().AddDate(0, 0, int(l.V.(int32)))
		if d.Year() < 1 || d.Year() > 9999 {
			exclude(PDateLit, "the day %d", l.V.(int32))
		}
		return "DATE '" + d.Format("2006-01-02") + "'"
	}
	exclude(PWide, "a %s literal", l.T)
	return ""
}
