package ursus

import (
	"errors"
	"fmt"
	"math"
	"math/big"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/advenn/ursus/dtype"
	"github.com/advenn/ursus/internal/expr"
	"github.com/advenn/ursus/internal/sql"
	"github.com/advenn/ursus/internal/uerr"
)

// Expressions (v0.10-scope.md §3–§4): each node to the Expr a caller would write,
// with DuckDB's semantics where they differ from ursus's: an integer literal typed
// by the column it meets, a string literal compared with a date a date, IN and
// BETWEEN in three-valued logic, / of integers a float, % and // truncating.

// sqlAggregates are the aggregate functions ursus binds.
var sqlAggregates = map[string]bool{
	"count": true, "sum": true, "avg": true, "mean": true, "min": true, "max": true,
	"stddev": true, "stddev_samp": true, "stddev_pop": true, "variance": true, "var_samp": true, "var_pop": true,
	"median": true, "quantile_cont": true, "corr": true,
}

// sqlAggregateNames are DuckDB's aggregate functions ursus does not bind yet,
// refused as aggregates rather than as unknown functions.
var sqlAggregateNames = map[string]bool{
	"string_agg": true, "list": true, "array_agg": true, "first": true, "last": true, "any_value": true,
	"arg_min": true, "arg_max": true, "bool_and": true, "bool_or": true, "covar_pop": true,
	"covar_samp": true, "quantile_disc": true, "mode": true, "product": true, "approx_count_distinct": true,
	"bit_and": true, "bit_or": true, "group_concat": true, "listagg": true, "count_if": true, "entropy": true,
	"kurtosis": true, "skewness": true, "regr_slope": true, "histogram": true, "fsum": true, "favg": true,
}

// isAggregate reports whether f aggregates rows into one; over a window it does
// not.
func isAggregate(f *sql.Func) bool {
	return f.Over == nil && (sqlAggregates[f.Name] || sqlAggregateNames[f.Name])
}

// firstAggregate is the first aggregate call in e, or nil.
func firstAggregate(e sql.Expr) *sql.Func {
	if f, ok := e.(*sql.Func); ok && isAggregate(f) {
		return f
	}
	for _, c := range sql.Children(e) {
		if f := firstAggregate(c); f != nil {
			return f
		}
	}
	return nil
}

// collectAggregates appends the aggregate calls of e; one inside another is refused.
func collectAggregates(e sql.Expr, out *[]*sql.Func) error {
	if f, ok := e.(*sql.Func); ok && isAggregate(f) {
		for _, c := range sql.Children(f) {
			if g := firstAggregate(c); g != nil {
				return sql.Errorf(g.P, uerr.KindValue, "an aggregate, %s, inside another, %s", g.Name, f.Name)
			}
		}
		*out = append(*out, f)
		return nil
	}
	for _, c := range sql.Children(e) {
		if err := collectAggregates(c, out); err != nil {
			return err
		}
	}
	return nil
}

// typeOf is e's type over sc's schema; a refusal is placed at n, the SQL e binds.
func typeOf(e Expr, sc *sqlScope, n sql.Node) (dtype.DataType, error) {
	if treeSize(e.node(), map[expr.Node]int{}) > maxExprNodes {
		return dtype.DataType{}, at(n, uerr.New(uerr.KindUnsupported, "sql", "the expression is too large: written out it has more than %d terms", maxExprNodes).
			Hint("%% names its operand more than once; nest fewer of them, or compute the inner part as a column of a subquery"))
	}
	ns, err := expr.Expand(e.node(), sc.schema)
	if err != nil {
		return dtype.DataType{}, at(n, err)
	}
	if len(ns) != 1 {
		return dtype.DataType{}, at(n, uerr.New(uerr.KindValue, "sql", "an expression of %d columns where one is wanted", len(ns)))
	}
	f, err := expr.Resolve(ns[0], sc.schema)
	if err != nil {
		return dtype.DataType{}, at(n, err)
	}
	return f.Type, nil
}

// maxExprNodes is the most terms a bound expression may have, counted as a tree.
// The binder names some operands more than once (x % y is x - (x // y) * y), and
// every walk of an expression visits a shared term once for each naming, so a
// chain of them grows as a power of its length: v % 7 % 7 … 24 deep is 2^24
// terms, which bound for minutes (the v0.10 audit's H1, step 584).
const maxExprNodes = 1 << 16

// treeSize is n's terms counted as a tree, past maxExprNodes counted no further.
func treeSize(n expr.Node, memo map[expr.Node]int) int {
	if v, ok := memo[n]; ok {
		return v
	}
	s := 1
	for _, c := range n.Children() {
		if s += treeSize(c, memo); s > maxExprNodes {
			break
		}
	}
	memo[n] = s
	return s
}

// at is err placed at n, where it has no place of its own: the same refusal, its
// message beginning with n's line and column.
func at(n sql.Node, err error) error {
	var se *sql.Error
	var ue *uerr.Error
	if err == nil || n == nil || errors.As(err, &se) || !errors.As(err, &ue) || ue.Kind == uerr.KindInternal {
		return err
	}
	p := n.At()
	placed := &uerr.Error{Kind: ue.Kind, Op: "sql", Msg: fmt.Sprintf("line %d, column %d: %s", p.Line, p.Col, ue.Msg),
		Hints: ue.Hints, Err: ue.Err}
	return &sql.Error{Pos: p, Err: placed}
}

// boolean is a WHERE's or HAVING's condition, which is a Bool.
func (b *sqlBinder) boolean(e sql.Expr, sc *sqlScope, clause string) (Expr, error) {
	x, err := b.expr(e, sc)
	if err != nil {
		return Expr{}, err
	}
	x = b.truth(x, sc, e)
	dt, err := typeOf(x, sc, e)
	if err != nil {
		return Expr{}, err
	}
	if dt.ID() != dtype.TypeBool && dt.ID() != dtype.TypeNull {
		return Expr{}, sql.Errorf(e.At(), uerr.KindType, "%s's condition is a %s, not a boolean", clause, dt)
	}
	return x, nil
}

// isLiteral reports whether e's type is the context's to choose: a literal or a
// parameter, or one negated.
func isLiteral(e sql.Expr) bool {
	switch n := e.(type) {
	case *sql.IntLit, *sql.NumLit, *sql.StringLit, *sql.NullLit, *sql.Param:
		return true
	case *sql.Unary:
		_, _, ok := negatedNumber(n)
		return ok
	}
	return false
}

// negatedNumber is e, one or more minus signs before a number, as that number and
// whether the signs negate it: DuckDB's parser folds them into one literal, so
// -(-32768) is the literal 32768 (step 580).
func negatedNumber(e sql.Expr) (lit sql.Expr, neg, ok bool) {
	for {
		u, isUnary := e.(*sql.Unary)
		if !isUnary {
			return e, neg, isNumberLit(e) && neg
		}
		if u.Op != "-" {
			return nil, false, false
		}
		neg = !neg
		e = u.X
		if isNumberLit(e) {
			return e, neg, true
		}
	}
}

func isNumberLit(e sql.Expr) bool {
	switch e.(type) {
	case *sql.IntLit, *sql.NumLit:
		return true
	}
	return false
}

// pair binds two operands, a literal among them typed by the other.
func (b *sqlBinder) pair(l, r sql.Expr, sc *sqlScope) (Expr, Expr, error) {
	switch {
	case isLiteral(l) && !isLiteral(r):
		y, err := b.expr(r, sc)
		if err != nil {
			return Expr{}, Expr{}, err
		}
		x, err := b.hinted(l, y, sc)
		return x, y, err
	case isLiteral(r) && !isLiteral(l):
		x, err := b.expr(l, sc)
		if err != nil {
			return Expr{}, Expr{}, err
		}
		y, err := b.hinted(r, x, sc)
		return x, y, err
	}
	x, err := b.expr(l, sc)
	if err != nil {
		return Expr{}, Expr{}, err
	}
	y, err := b.expr(r, sc)
	return x, y, err
}

// hinted binds e, a literal, typed by other where its own type leaves a choice.
func (b *sqlBinder) hinted(e sql.Expr, other Expr, sc *sqlScope) (Expr, error) {
	dt, err := typeOf(other, sc, e)
	if err != nil {
		return Expr{}, err
	}
	return b.literal(e, &dt)
}

// alias binds ref as the select item it names, where aliases are in force (WHERE,
// HAVING, QUALIFY) and no column of sc is so named; ok is whether it is one. The
// item's expression binds as the select list binds it, over the columns alone:
// SELECT r ... QUALIFY r, where no column is r, named itself for ever and
// overflowed the stack (step 581), and a chain of aliases is refused by the
// select list anyway.
func (b *sqlBinder) alias(ref *sql.ColumnRef, sc *sqlScope) (Expr, bool, error) {
	if len(ref.Parts) != 1 || b.holds(ref, sc) {
		return Expr{}, false, nil
	}
	a, ok := b.aliases[foldName(ref.Parts[0].Name)]
	if !ok {
		return Expr{}, false, nil
	}
	aliases := b.aliases
	b.aliases = nil
	x, err := b.expr(a, sc)
	b.aliases = aliases
	return x, true, err
}

func (b *sqlBinder) expr(e sql.Expr, sc *sqlScope) (Expr, error) {
	if s, ok := b.shared[e]; ok && s.sc == sc {
		return s.x, nil
	}
	if g := sc.groups; g != nil {
		c := b.canon(e, g.in)
		if name, ok := g.keys[c]; ok {
			return Col(name), nil
		}
		if f, ok := e.(*sql.Func); ok && isAggregate(f) {
			return Col(g.aggs[c]), nil
		}
		if ref, ok := e.(*sql.ColumnRef); ok {
			if _, err := b.resolve(ref, g.in); err != nil {
				if x, ok, err := b.alias(ref, sc); ok {
					return x, err
				}
				return Expr{}, err
			}
			return Expr{}, sql.Errorf(ref.P, uerr.KindValue, "%s is neither grouped by nor in an aggregate", sql.String(ref)).
				Hint("add it to GROUP BY, or aggregate it: any_value is not supported yet, min(%s) gives one of its values", sql.String(ref))
		}
	}
	switch n := e.(type) {
	case *sql.ColumnRef:
		c, err := b.resolve(n, sc)
		if err != nil {
			if x, ok, err := b.alias(n, sc); ok {
				return x, err
			}
			return Expr{}, err
		}
		return Col(c.field), nil
	case *sql.IntLit, *sql.NumLit, *sql.StringLit, *sql.NullLit, *sql.BoolLit, *sql.TypedLit, *sql.Param:
		return b.literal(e, nil)
	case *sql.Unary:
		if isLiteral(n) {
			return b.literal(e, nil)
		}
		x, err := b.expr(n.X, sc)
		if err != nil {
			return Expr{}, err
		}
		switch n.Op {
		case "NOT":
			return b.truth(x, sc, n.X).Not(), nil
		case "-":
			return x.Neg(), nil
		}
		return x, nil
	case *sql.Binary:
		return b.binary(n, sc)
	case *sql.IsNull:
		x, err := b.expr(n.X, sc)
		if err != nil {
			return Expr{}, err
		}
		if n.Not {
			return x.IsNotNull(), nil
		}
		return x.IsNull(), nil
	case *sql.IsDistinct:
		x, y, err := b.pair(n.L, n.R, sc)
		if err != nil {
			return Expr{}, err
		}
		if n.Not {
			return x.EqMissing(y), nil
		}
		return x.NeMissing(y), nil
	case *sql.Between:
		done, err := b.share(n.X, sc)
		if err != nil {
			return Expr{}, err
		}
		defer done()
		lo, err := b.expr(&sql.Binary{P: n.P, Op: ">=", L: n.X, R: n.Lo}, sc)
		if err != nil {
			return Expr{}, err
		}
		hi, err := b.expr(&sql.Binary{P: n.P, Op: "<=", L: n.X, R: n.Hi}, sc)
		if err != nil {
			return Expr{}, err
		}
		x := lo.And(hi)
		if n.Not {
			x = x.Not()
		}
		return x, nil
	case *sql.InList:
		// x IN (a, b) is x = a OR x = b: a null in the list, or a null x, makes a
		// row's answer null where no item equals it, as SQL's three-valued logic has.
		done, err := b.share(n.X, sc)
		if err != nil {
			return Expr{}, err
		}
		defer done()
		var x Expr
		for i, item := range n.List {
			eq, err := b.expr(&sql.Binary{P: n.P, Op: "=", L: n.X, R: item}, sc)
			if err != nil {
				return Expr{}, err
			}
			if i == 0 {
				x = eq
			} else {
				x = x.Or(eq)
			}
		}
		if n.Not {
			x = x.Not()
		}
		return x, nil
	case *sql.Case:
		return b.caseExpr(n, sc)
	case *sql.Like:
		return b.like(n, sc)
	case *sql.ScalarSub:
		if f, ok := b.subField[n]; ok {
			return Col(f), nil
		}
		return Expr{}, sql.Errorf(n.P, uerr.KindUnsupported, "a subquery here is not supported")
	case *sql.Exists:
		return Expr{}, sql.Errorf(n.P, uerr.KindUnsupported, "EXISTS is supported only as a term of WHERE's or HAVING's AND, or NOT of one")
	case *sql.InSubquery:
		return Expr{}, sql.Errorf(n.P, uerr.KindUnsupported, "IN (subquery) is supported only as a term of WHERE's or HAVING's AND, or NOT of one")
	case *sql.Extract:
		x, err := b.expr(n.X, sc)
		if err != nil {
			return Expr{}, err
		}
		return b.datePart(n.P, n.Field, x)
	case *sql.Cast:
		dt, err := sqlType(n.Type)
		if err != nil {
			return Expr{}, err
		}
		var x Expr
		if isLiteral(n.X) && !isDecimalText(n.X) {
			x, err = b.literal(n.X, &dt)
		} else {
			x, err = b.expr(n.X, sc)
		}
		if err != nil {
			return Expr{}, err
		}
		// A DECIMAL cast to an integer, or to fewer places, is rounded half away
		// from zero first, as DuckDB rounds it, where ursus's cast of a fraction
		// fails, or is null when lossy (the v0.10 audit's E3 and R20, step 585).
		if xt, err := typeOf(x, sc, n.X); err == nil && xt.ID() == dtype.TypeDecimal {
			switch {
			case dt.IsInteger():
				x = x.Round(0, RoundHalfAwayFromZero)
			case dt.ID() == dtype.TypeDecimal && dt.Scale() < xt.Scale():
				x = x.Round(int(dt.Scale()), RoundHalfAwayFromZero)
			}
		}
		if n.Try {
			return x.CastLossy(dt), nil
		}
		return x.Cast(dt), nil
	case *sql.Func:
		if n.Over != nil {
			if f, ok := b.winField[n]; ok {
				return Col(f), nil
			}
			return Expr{}, sql.Errorf(n.P, uerr.KindValue, "a window function, %s, where none may be", n.Name).
				Hint("windows are computed after WHERE, GROUP BY and HAVING; QUALIFY filters by one")
		}
		if isAggregate(n) {
			return Expr{}, sql.Errorf(n.P, uerr.KindValue, "an aggregate, %s, where no aggregate may be", n.Name)
		}
		return b.function(n, sc)
	}
	return Expr{}, sql.Errorf(e.At(), uerr.KindUnsupported, "%T is not supported", e)
}

// truth is x as a condition: an integer is true where it is not 0, as DuckDB casts
// one to BOOLEAN for NOT, AND, OR and WHERE (the v0.10 audit's E2 and R13, step
// 585), where ursus's Not, And and Or of integers are bitwise.
func (b *sqlBinder) truth(x Expr, sc *sqlScope, n sql.Node) Expr {
	if dt, err := typeOf(x, sc, n); err == nil && dt.IsInteger() {
		return x.Cast(dtype.Bool)
	}
	return x
}

// isDecimal reports whether x is a DECIMAL.
func (b *sqlBinder) isDecimal(x Expr, sc *sqlScope, n sql.Node) bool {
	dt, err := typeOf(x, sc, n)
	return err == nil && dt.ID() == dtype.TypeDecimal
}

// isFloat reports whether x is a FLOAT or a DOUBLE.
func (b *sqlBinder) isFloat(x Expr, sc *sqlScope, n sql.Node) bool {
	dt, err := typeOf(x, sc, n)
	return err == nil && dt.IsFloat()
}

// decimalQuantile is q, a DOUBLE quantile of a DECIMAL of type dt, as DuckDB gives
// it, in dt: DuckDB interpolates the scaled integers, lo + ⌊(hi − lo)·d⌋, the
// floor of the exact quantile in units of the last place, where q is that quantile
// to a double's precision. A float a hair below an exact unit is taken as the unit
// before the floor (the v0.10 audit's E4, step 586).
func decimalQuantile(q Expr, dt dtype.DataType) Expr {
	unit := Lit(math.Pow10(int(dt.Scale())))
	scaled := q.Mul(unit)
	near := scaled.Round(0, RoundHalfAwayFromZero)
	tol := Lit(1e-9).Mul(MaxHorizontal(scaled.Abs(), Lit(1.0)))
	snapped := When(scaled.Sub(near).Abs().Le(tol)).Then(near).Otherwise(scaled)
	return snapped.Floor().Div(unit).Cast(dt)
}

// hugeDecimal is x and y with a HUGEINT beside a DECIMAL a DECIMAL(38,0), as DuckDB
// takes it, where ursus counts an Int128's 39 digits past any Decimal's: sum of an
// INTEGER times 0.5, or compared with 2.5 (the v0.10 audit's R14, step 586). A
// comparison casts both to the DECIMAL's scale at width 38.
func (b *sqlBinder) hugeDecimal(x, y Expr, sc *sqlScope, n *sql.Binary, compare bool) (Expr, Expr) {
	xt, err := typeOf(x, sc, n.L)
	if err != nil {
		return x, y
	}
	yt, err := typeOf(y, sc, n.R)
	if err != nil {
		return x, y
	}
	huge, dec := func(t dtype.DataType) bool { return t.ID() == dtype.TypeInt128 }, func(t dtype.DataType) bool { return t.ID() == dtype.TypeDecimal }
	switch {
	case huge(xt) && dec(yt) && compare:
		t := dtype.Decimal(dtype.MaxDecimalPrecision, yt.Scale())
		return x.Cast(t), y.Cast(t)
	case dec(xt) && huge(yt) && compare:
		t := dtype.Decimal(dtype.MaxDecimalPrecision, xt.Scale())
		return x.Cast(t), y.Cast(t)
	case huge(xt) && dec(yt):
		return x.Cast(dtype.Decimal(dtype.MaxDecimalPrecision, 0)), y
	case dec(xt) && huge(yt):
		return x, y.Cast(dtype.Decimal(dtype.MaxDecimalPrecision, 0))
	}
	return x, y
}

// floats is x and y as DOUBLEs where either is a DECIMAL or a float: ^ and // of
// them are DuckDB's DOUBLE operations (the v0.10 audit's R14, step 586).
func (b *sqlBinder) floats(x, y Expr, sc *sqlScope, n *sql.Binary) (Expr, Expr) {
	xt, err := typeOf(x, sc, n.L)
	if err != nil {
		return x, y
	}
	yt, err := typeOf(y, sc, n.R)
	if err != nil {
		return x, y
	}
	if xt.ID() == dtype.TypeDecimal || yt.ID() == dtype.TypeDecimal || xt.IsFloat() || yt.IsFloat() {
		return x.Cast(dtype.Float64), y.Cast(dtype.Float64)
	}
	return x, y
}

// dateTime is x and y to compare, a DATE beside a TIMESTAMP cast to it, as DuckDB
// compares them (the audit's R12).
func (b *sqlBinder) dateTime(x, y Expr, sc *sqlScope, n *sql.Binary) (Expr, Expr) {
	xt, err := typeOf(x, sc, n.L)
	if err != nil {
		return x, y
	}
	yt, err := typeOf(y, sc, n.R)
	if err != nil {
		return x, y
	}
	switch {
	case xt.ID() == dtype.TypeDate && yt.ID() == dtype.TypeDatetime:
		return x.Cast(yt), y
	case xt.ID() == dtype.TypeDatetime && yt.ID() == dtype.TypeDate:
		return x, y.Cast(xt)
	}
	return x, y
}

// dateArith is DuckDB's arithmetic of dates: a DATE less a DATE is the days
// between, a BIGINT, and a DATE plus or less an integer is the DATE that many days
// on (the audit's E1 and R12, step 585); ok is false for other operands.
func (b *sqlBinder) dateArith(op string, x, y Expr, sc *sqlScope, n *sql.Binary) (Expr, bool) {
	xt, err := typeOf(x, sc, n.L)
	if err != nil {
		return Expr{}, false
	}
	yt, err := typeOf(y, sc, n.R)
	if err != nil {
		return Expr{}, false
	}
	days := func(d Expr) Expr { return d.Cast(dtype.Int32).Cast(dtype.Int64) }
	date := func(v Expr) Expr { return v.Cast(dtype.Int32).Cast(dtype.Date) }
	isDate := func(t dtype.DataType) bool { return t.ID() == dtype.TypeDate }
	switch {
	case op == "-" && isDate(xt) && isDate(yt):
		return days(x).Sub(days(y)), true
	case op == "+" && isDate(xt) && yt.IsInteger():
		return date(days(x).Add(y.Cast(dtype.Int64))), true
	case op == "-" && isDate(xt) && yt.IsInteger():
		return date(days(x).Sub(y.Cast(dtype.Int64))), true
	case op == "+" && xt.IsInteger() && isDate(yt):
		return date(days(y).Add(x.Cast(dtype.Int64))), true
	}
	return Expr{}, false
}

func (b *sqlBinder) binary(n *sql.Binary, sc *sqlScope) (Expr, error) {
	switch n.Op {
	case "AND", "OR":
		x, err := b.expr(n.L, sc)
		if err != nil {
			return Expr{}, err
		}
		y, err := b.expr(n.R, sc)
		if err != nil {
			return Expr{}, err
		}
		x, y = b.truth(x, sc, n.L), b.truth(y, sc, n.R)
		if n.Op == "AND" {
			return x.And(y), nil
		}
		return x.Or(y), nil
	}
	x, y, err := b.pair(n.L, n.R, sc)
	if err != nil {
		return Expr{}, err
	}
	switch n.Op {
	case "=", "!=", "<", "<=", ">", ">=":
		x, y = b.dateTime(x, y, sc, n)
		x, y = b.hugeDecimal(x, y, sc, n, true)
	case "+", "-", "*", "/":
		x, y = b.hugeDecimal(x, y, sc, n, false)
	case "^", "//":
		x, y = b.floats(x, y, sc, n)
	case "%":
		// Beside a DOUBLE a DECIMAL is a DOUBLE, and % is fmod; of DECIMALs and
		// integers alone it is refused.
		if (b.isDecimal(x, sc, n.L) || b.isDecimal(y, sc, n.R)) && !b.isFloat(x, sc, n.L) && !b.isFloat(y, sc, n.R) {
			return Expr{}, sql.Errorf(n.P, uerr.KindUnsupported, "%s of a DECIMAL is not supported", "%").
				Hint("cast it to DOUBLE, or to an integer")
		}
	}
	switch n.Op {
	case "+", "-":
		if v, ok := b.dateArith(n.Op, x, y, sc, n); ok {
			return v, nil
		}
		if n.Op == "+" {
			return b.capDecimal(x.Add(y), x, y, sc, n)
		}
		return b.capDecimal(x.Sub(y), x, y, sc, n)
	case "*":
		return b.mul(x, y, sc, n)
	case "/":
		return x.Div(y), nil
	case "//":
		// DuckDB's // divides integers and truncates; of floats it is /, but null for
		// a zero divisor, where / is an infinity (step 580, the corpus's
		// division_float).
		if dt, err := typeOf(x.TruncDiv(y), sc, n); err == nil && dt.IsFloat() {
			return When(y.Eq(Lit(0.0))).Then(Null(dt)).Otherwise(x.Div(y)), nil
		}
		return x.TruncDiv(y), nil
	case "%":
		// DuckDB's remainder takes the dividend's sign, as C's does. Of floats it is
		// fmod, exact, NaN for a zero divisor where // is null (step 580, the
		// corpus's remainder_float): |x| mod |y| under ursus's floored Mod is
		// math.Mod's, both signs positive, then given x's sign.
		if dt, err := typeOf(x.TruncDiv(y), sc, n); err == nil && dt.IsFloat() {
			xf, yf := x.Cast(dt), y.Cast(dt)
			r := xf.Abs().Mod(yf.Abs())
			// x's sign even where the remainder is zero: -0 % 1 is -0, which
			// x < 0 misses and 1/x, -Inf, finds (qcheck plain, step 581).
			neg := xf.Lt(Lit(0.0)).Or(Lit(1.0).Div(xf).Lt(Lit(0.0)))
			return When(neg).Then(r.Neg()).Otherwise(r), nil
		}
		return x.Sub(x.TruncDiv(y).Mul(y)), nil
	case "^":
		return x.Pow(y), nil
	case "||":
		return ConcatStr("", b.text(x, sc), b.text(y, sc)), nil
	case "=":
		return x.Eq(y), nil
	case "!=":
		return x.Ne(y), nil
	case "<":
		return x.Lt(y), nil
	case "<=":
		return x.Le(y), nil
	case ">":
		return x.Gt(y), nil
	case ">=":
		return x.Ge(y), nil
	}
	return Expr{}, sql.Errorf(n.P, uerr.KindUnsupported, "the operator %s is not supported", n.Op)
}

// mul is x*y, a product of decimals typed as DuckDB types it: its width the sum of
// its operands', an integer's that of the DECIMAL DuckDB casts it to, and capped at
// 18 where both operands fit in 18 digits (DuckDB multiplies them as int64s,
// checking for overflow).
func (b *sqlBinder) mul(x, y Expr, sc *sqlScope, n sql.Node) (Expr, error) {
	return b.capDecimal(x.Mul(y), x, y, sc, n)
}

// capDecimal is p, x's and y's DECIMAL product, sum or difference, at width 18
// where both operands fit 18 digits and p would not: DuckDB's binding, which keeps
// such a result in an int64 (for + and -, the v0.10 audit's E6, step 586).
func (b *sqlBinder) capDecimal(p, x, y Expr, sc *sqlScope, n sql.Node) (Expr, error) {
	dt, err := typeOf(p, sc, n)
	if err != nil || dt.ID() != dtype.TypeDecimal {
		return p, nil
	}
	xt, err1 := typeOf(x, sc, n)
	yt, err2 := typeOf(y, sc, n)
	if err1 != nil || err2 != nil {
		return p, nil
	}
	xw, yw := decimalWidth(xt), decimalWidth(yt)
	if xw > 0 && yw > 0 && int(dt.Precision()) > 18 && max(xw, yw) <= 18 && dt.Scale() < 18 {
		return p.Cast(dtype.Decimal(18, dt.Scale())), nil
	}
	return p, nil
}

// decimalWidth is the width of the DECIMAL DuckDB casts a value of dt to, or 0.
func decimalWidth(dt dtype.DataType) int {
	switch dt.ID() {
	case dtype.TypeDecimal:
		return int(dt.Precision())
	case dtype.TypeInt8, dtype.TypeUint8:
		return 3
	case dtype.TypeInt16, dtype.TypeUint16:
		return 5
	case dtype.TypeInt32, dtype.TypeUint32:
		return 10
	case dtype.TypeInt64:
		return 19 // DuckDB's BIGINT is a DECIMAL(19,0) (the v0.10 audit's E7)
	case dtype.TypeUint64:
		return 20
	case dtype.TypeInt128:
		return 38
	}
	return 0
}

// text is x as a String, as || casts its operands.
func (b *sqlBinder) text(x Expr, sc *sqlScope) Expr {
	if dt, err := typeOf(x, sc, nil); err == nil && dt.ID() == dtype.TypeString {
		return x
	}
	return x.Cast(dtype.String)
}

func (b *sqlBinder) caseExpr(n *sql.Case, sc *sqlScope) (Expr, error) {
	// The results are bound as a list, a literal among them typed by the others,
	// as DuckDB types an integer literal beside a TINYINT branch a TINYINT (step
	// 580).
	results := make([]sql.Expr, 0, len(n.Whens)+1)
	for _, arm := range n.Whens {
		results = append(results, arm.Then)
	}
	if n.Else != nil {
		results = append(results, n.Else)
	}
	vals, err := b.list(results, sc)
	if err != nil {
		return Expr{}, err
	}
	if n.Operand != nil {
		done, err := b.share(n.Operand, sc)
		if err != nil {
			return Expr{}, err
		}
		defer done()
	}
	var w WhenBuilder
	var t ThenBuilder
	for i, arm := range n.Whens {
		cond := arm.Cond
		if n.Operand != nil {
			cond = &sql.Binary{P: n.P, Op: "=", L: n.Operand, R: arm.Cond}
		}
		c, err := b.boolean(cond, sc, "WHEN")
		if err != nil {
			return Expr{}, err
		}
		v := vals[i]
		if i == 0 {
			w = When(c)
		} else {
			w = t.When(c)
		}
		t = w.Then(v)
	}
	if n.Else == nil {
		return t.Otherwise(Null(dtype.Null)), nil
	}
	return t.Otherwise(vals[len(n.Whens)]), nil
}

// literal binds a literal or a parameter, typed by hint where its own type leaves a
// choice: an integer as the integer column it meets, where it fits; a string as the
// date, time or number it is compared with.
func (b *sqlBinder) literal(e sql.Expr, hint *dtype.DataType) (Expr, error) {
	switch n := e.(type) {
	case *sql.IntLit:
		return intLiteral(n.P, n.Text, false, hint)
	case *sql.NumLit:
		return float32Hinted(numLiteral(n.P, n.Text, false))(hint)
	case *sql.Unary:
		lit, neg, _ := negatedNumber(n)
		switch x := lit.(type) {
		case *sql.IntLit:
			return intLiteral(n.P, x.Text, neg, hint)
		case *sql.NumLit:
			return float32Hinted(numLiteral(n.P, x.Text, neg))(hint)
		}
	case *sql.StringLit:
		if hint != nil {
			switch hint.ID() {
			case dtype.TypeDate, dtype.TypeDatetime, dtype.TypeTime, dtype.TypeBool, dtype.TypeDecimal,
				dtype.TypeInt8, dtype.TypeInt16, dtype.TypeInt32, dtype.TypeInt64, dtype.TypeInt128,
				dtype.TypeUint8, dtype.TypeUint16, dtype.TypeUint32, dtype.TypeUint64, dtype.TypeFloat32, dtype.TypeFloat64:
				return Lit(n.Value).Cast(*hint), nil
			}
		}
		return Lit(n.Value), nil
	case *sql.BoolLit:
		return Lit(n.Value), nil
	case *sql.NullLit:
		if hint != nil {
			return Null(*hint), nil
		}
		return Null(dtype.Null), nil
	case *sql.TypedLit:
		dt, err := sqlType(n.Type)
		if err != nil {
			return Expr{}, err
		}
		return Lit(n.Value).Cast(dt), nil
	case *sql.Param:
		v, err := b.arg(n)
		if err != nil {
			return Expr{}, err
		}
		return paramLiteral(n, v, hint)
	}
	return Expr{}, sql.Errorf(e.At(), uerr.KindInternal, "%T is no literal", e)
}

// intLiteral is an integer literal: DuckDB's INTEGER where it fits, else BIGINT; of
// the integer type it meets where it fits that.
func intLiteral(p sql.Pos, text string, neg bool, hint *dtype.DataType) (Expr, error) {
	if neg {
		text = "-" + text
	}
	v, err := strconv.ParseInt(text, 10, 64)
	if err != nil {
		bi, ok := new(big.Int).SetString(text, 10)
		if !ok || bi.BitLen() > 127 {
			return Expr{}, sql.Errorf(p, uerr.KindValue, "the integer %s is too large", text)
		}
		return Lit(text).Cast(dtype.Int128), nil
	}
	if hint != nil {
		switch hint.ID() {
		case dtype.TypeInt8:
			if v >= math.MinInt8 && v <= math.MaxInt8 {
				return Lit(int8(v)), nil
			}
		case dtype.TypeInt16:
			if v >= math.MinInt16 && v <= math.MaxInt16 {
				return Lit(int16(v)), nil
			}
		case dtype.TypeInt32:
			if v >= math.MinInt32 && v <= math.MaxInt32 {
				return Lit(int32(v)), nil
			}
		case dtype.TypeInt64:
			return Lit(v), nil
		case dtype.TypeFloat32:
			// Beside a FLOAT, a FLOAT where it is exact (the v0.10 audit's E10).
			if v >= -1<<24 && v <= 1<<24 {
				return Lit(float32(v)), nil
			}
		case dtype.TypeUint8:
			if v >= 0 && v <= math.MaxUint8 {
				return Lit(uint8(v)), nil
			}
		case dtype.TypeUint16:
			if v >= 0 && v <= math.MaxUint16 {
				return Lit(uint16(v)), nil
			}
		case dtype.TypeUint32:
			if v >= 0 && v <= math.MaxUint32 {
				return Lit(uint32(v)), nil
			}
		case dtype.TypeUint64:
			if v >= 0 {
				return Lit(uint64(v)), nil
			}
		}
	}
	// DuckDB's INTEGER where the digits fit one before the sign: its parser
	// negates the BIGINT 2147483648, so -2147483648 is a BIGINT (step 580).
	if v > math.MinInt32 && v <= math.MaxInt32 {
		return Lit(int32(v)), nil
	}
	return Lit(v), nil
}

// numLiteral is a literal with a point, DuckDB's DECIMAL of its digits, or with an
// exponent, a DOUBLE.
// float32Hinted is a number literal beside a FLOAT: a FLOAT, as DuckDB types a
// DECIMAL or an integer literal there (the v0.10 audit's E10, step 586).
func float32Hinted(x Expr, err error) func(*dtype.DataType) (Expr, error) {
	return func(hint *dtype.DataType) (Expr, error) {
		if err != nil || hint == nil || hint.ID() != dtype.TypeFloat32 {
			return x, err
		}
		return x.Cast(dtype.Float32), nil
	}
}

func numLiteral(p sql.Pos, text string, neg bool) (Expr, error) {
	if strings.ContainsAny(text, "eE") {
		f, err := strconv.ParseFloat(text, 64)
		if err != nil {
			return Expr{}, sql.Errorf(p, uerr.KindValue, "%s is no number", text)
		}
		if neg {
			f = -f
		}
		return Lit(f), nil
	}
	// DuckDB's width is every digit as written, leading zeros among them, and its
	// scale the digits after the point: 0.06 is a DECIMAL(3,2), .5 a DECIMAL(1,1).
	ip, fp, _ := strings.Cut(text, ".")
	width, scale := len(ip)+len(fp), len(fp)
	if width == 0 {
		width = 1
	}
	if width > dtype.MaxDecimalPrecision {
		f, err := strconv.ParseFloat(text, 64)
		if err != nil {
			return Expr{}, sql.Errorf(p, uerr.KindValue, "%s is no number", text)
		}
		if neg {
			f = -f
		}
		return Lit(f), nil
	}
	if ip == "" {
		ip = "0"
	}
	s := ip + "." + fp
	if neg {
		s = "-" + s
	}
	return Lit(s).Cast(dtype.Decimal(uint8(width), uint8(scale))), nil
}

// paramLiteral is a parameter's value, a time.Time a date where it meets one, nil a
// null of the type it meets.
func paramLiteral(p *sql.Param, v any, hint *dtype.DataType) (Expr, error) {
	if v == nil {
		if hint != nil {
			return Null(*hint), nil
		}
		return Null(dtype.Null), nil
	}
	if s, ok := v.(string); ok && hint != nil {
		// A string argument beside a DATE, a TIMESTAMP or a TIME is cast to it, as
		// a string literal is (the v0.10 audit's R21, step 585).
		switch hint.ID() {
		case dtype.TypeDate, dtype.TypeDatetime, dtype.TypeTime:
			return Lit(s).Cast(*hint), nil
		}
	}
	if t, ok := v.(time.Time); ok && hint != nil {
		switch hint.ID() {
		case dtype.TypeDate:
			return Lit(t).Cast(dtype.Date), nil
		case dtype.TypeDatetime:
			return Lit(t).Cast(*hint), nil
		}
	}
	n, err := paramNode(v)
	if err != nil {
		return Expr{}, sql.Errorf(p.P, uerr.KindValue, "the argument of $%d is a %T, which is no literal", p.Index+1, v).
			Hint("an argument is a bool, an integer, a float, a string, a []byte, a time.Time, a time.Duration, or nil")
	}
	return wrap(n), nil
}

// paramNode is a Go value as a literal, or an error for a value Lit does not take.
func paramNode(v any) (n expr.Node, err error) {
	switch v.(type) {
	case bool, int, int8, int16, int32, int64, uint, uint8, uint16, uint32, uint64, float32, float64,
		string, []byte, time.Time, time.Duration:
		return litNode(v), nil
	}
	return nil, uerr.New(uerr.KindValue, "sql", "%T is no literal", v)
}

// sqlType is a DuckDB type's ursus type.
func sqlType(t *sql.TypeName) (dtype.DataType, error) {
	switch t.Name {
	case "BOOLEAN":
		return dtype.Bool, nil
	case "TINYINT":
		return dtype.Int8, nil
	case "SMALLINT":
		return dtype.Int16, nil
	case "INTEGER":
		return dtype.Int32, nil
	case "BIGINT":
		return dtype.Int64, nil
	case "HUGEINT":
		return dtype.Int128, nil
	case "UTINYINT":
		return dtype.Uint8, nil
	case "USMALLINT":
		return dtype.Uint16, nil
	case "UINTEGER":
		return dtype.Uint32, nil
	case "UBIGINT":
		return dtype.Uint64, nil
	case "FLOAT":
		// FLOAT(p) is a DOUBLE past 24 bits, PostgreSQL's rule, which DuckDB keeps
		// (the v0.10 audit's E11, step 586).
		if len(t.Params) == 1 && t.Params[0] > 24 {
			return dtype.Float64, nil
		}
		return dtype.Float32, nil
	case "DOUBLE":
		return dtype.Float64, nil
	case "VARCHAR":
		return dtype.String, nil
	case "BLOB":
		return dtype.Binary, nil
	case "DATE":
		return dtype.Date, nil
	case "TIME":
		return dtype.Time(dtype.Micro), nil
	case "TIMESTAMP":
		return dtype.Datetime(dtype.Micro, ""), nil
	case "TIMESTAMP WITH TIME ZONE":
		return dtype.Datetime(dtype.Micro, "UTC"), nil
	case "DECIMAL":
		p, s := t.Params[0], t.Params[1]
		if p < 1 || p > dtype.MaxDecimalPrecision || s > p {
			return dtype.DataType{}, sql.Errorf(t.P, uerr.KindValue, "DECIMAL(%d,%d) is no type: its width is 1 to %d, its scale at most its width",
				p, s, dtype.MaxDecimalPrecision)
		}
		return dtype.Decimal(uint8(p), uint8(s)), nil
	}
	return dtype.DataType{}, sql.Errorf(t.P, uerr.KindUnsupported, "the type %s is not supported", t.Name)
}

// aggregate is an aggregate call bound over the rows before grouping.
func (b *sqlBinder) aggregate(f *sql.Func, in *sqlScope) (Expr, error) {
	if !sqlAggregates[f.Name] {
		return Expr{}, sql.Errorf(f.P, uerr.KindUnsupported, "the aggregate %s is not supported", f.Name)
	}
	var filter *Expr
	if f.Filter != nil {
		c, err := b.boolean(f.Filter, in, "FILTER")
		if err != nil {
			return Expr{}, err
		}
		filter = &c
	}
	if f.Name == "count" && len(f.Args) == 0 && !f.Distinct {
		// count() is count(*), as DuckDB has it (the audit's R17).
		f = &sql.Func{P: f.P, Name: f.Name, Star: true, Filter: f.Filter}
	}
	if f.Name == "count" && f.Star {
		if filter != nil {
			return filter.Filter(*filter).Len().Cast(dtype.Int64), nil
		}
		return Len().Cast(dtype.Int64), nil
	}
	if f.Star {
		return Expr{}, sql.Errorf(f.P, uerr.KindValue, "%s(*): only count takes *", f.Name)
	}
	want := 1
	if f.Name == "quantile_cont" || f.Name == "corr" {
		want = 2
	}
	if len(f.Args) != want {
		return Expr{}, sql.Errorf(f.P, uerr.KindValue, "%s takes %d arguments, not %d", f.Name, want, len(f.Args))
	}
	x, err := b.expr(f.Args[0], in)
	if err != nil {
		return Expr{}, err
	}
	if f.Name == "corr" {
		// Pairs of which either is null are left out, as DuckDB leaves them; where
		// no pair is left ursus's Corr is NaN and DuckDB's NULL.
		if f.Distinct {
			return Expr{}, sql.Errorf(f.P, uerr.KindUnsupported, "corr(DISTINCT …) is not supported")
		}
		y, err := b.expr(f.Args[1], in)
		if err != nil {
			return Expr{}, err
		}
		// Corr reads the rows where both are non-null; a FILTER nulls the others.
		x, y = x.Cast(dtype.Float64), y.Cast(dtype.Float64)
		if filter != nil {
			x = When(*filter).Then(x).Otherwise(Null(dtype.Float64))
			y = When(*filter).Then(y).Otherwise(Null(dtype.Float64))
		}
		// No pair is DuckDB's NULL, where ursus's Corr is NaN; one pair is NaN in
		// both (the v0.10 audit's E5, step 585).
		pairs := x.IsNotNull().And(y.IsNotNull()).Sum()
		return When(pairs.Eq(Lit(0))).Then(Null(dtype.Float64)).Otherwise(Corr(x, y)), nil
	}
	if filter != nil && f.Distinct {
		// The rows FILTER leaves out are nulls, which DISTINCT's aggregates skip;
		// a filter under Unique is refused (the v0.10 audit's R16, step 585).
		dt, err := typeOf(x, in, f.Args[0])
		if err != nil {
			return Expr{}, err
		}
		x = When(*filter).Then(x).Otherwise(Null(dt))
	} else if filter != nil {
		x = x.Filter(*filter)
	}
	if f.Distinct {
		switch f.Name {
		case "count":
			// NUnique skips nulls, as count(DISTINCT …) does. Dropping them first
			// changed the input's length, which sent the aggregate through implode's
			// rows (step 580).
			return x.NUnique().Cast(dtype.Int64), nil
		case "min", "max":
		case "sum", "avg", "mean":
			x = x.Unique()
		default:
			return Expr{}, sql.Errorf(f.P, uerr.KindUnsupported, "%s(DISTINCT …) is not supported", f.Name)
		}
	}
	switch f.Name {
	case "count":
		return x.Count().Cast(dtype.Int64), nil
	case "sum":
		return x.Sum(), nil
	case "avg", "mean":
		return x.Mean(), nil
	case "min":
		return x.Min(), nil
	case "max":
		return x.Max(), nil
	case "stddev", "stddev_samp":
		return x.Std(1), nil
	case "stddev_pop":
		return x.Std(0), nil
	case "variance", "var_samp":
		return x.Var(1), nil
	case "var_pop":
		return x.Var(0), nil
	case "median":
		// Of a DECIMAL, a DECIMAL of its type, as DuckDB has it (the v0.10 audit's
		// E4, step 586).
		if dt, err := typeOf(x, in, f.Args[0]); err == nil && dt.ID() == dtype.TypeDecimal {
			return decimalQuantile(x.Median(), dt), nil
		}
		return x.Median(), nil
	case "quantile_cont":
		q, err := constFloat(f.Args[1])
		if err != nil || q < 0 || q > 1 {
			return Expr{}, sql.Errorf(f.Args[1].At(), uerr.KindValue, "quantile_cont's quantile is a number from 0 to 1")
		}
		if dt, err := typeOf(x, in, f.Args[0]); err == nil && dt.ID() == dtype.TypeDecimal {
			return decimalQuantile(x.Quantile(q, InterpLinear), dt), nil
		}
		return x.Quantile(q, InterpLinear), nil
	}
	return Expr{}, sql.Errorf(f.P, uerr.KindUnsupported, "the aggregate %s is not supported", f.Name)
}

// isDecimalText reports whether e is a number written with a fraction or an
// exponent, perhaps negated: a DECIMAL or a DOUBLE, whatever type a cast gives it.
func isDecimalText(e sql.Expr) bool {
	if lit, _, ok := negatedNumber(e); ok {
		e = lit
	}
	_, ok := e.(*sql.NumLit)
	return ok
}

// constFloat is a numeric literal's value.
func constFloat(e sql.Expr) (float64, error) {
	neg := false
	if u, ok := e.(*sql.Unary); ok && u.Op == "-" {
		neg, e = true, u.X
	}
	var text string
	switch n := e.(type) {
	case *sql.IntLit:
		text = n.Text
	case *sql.NumLit:
		text = n.Text
	default:
		return 0, uerr.New(uerr.KindValue, "sql", "not a number")
	}
	f, err := strconv.ParseFloat(text, 64)
	if neg {
		f = -f
	}
	return f, err
}

// constInt is an integer literal's value.
func constInt(e sql.Expr) (int, bool) {
	neg := false
	if u, ok := e.(*sql.Unary); ok && u.Op == "-" {
		neg, e = true, u.X
	}
	n, ok := e.(*sql.IntLit)
	if !ok {
		return 0, false
	}
	v, err := strconv.Atoi(n.Text)
	if err != nil || v > math.MaxInt32 {
		return 0, false
	}
	if neg {
		v = -v
	}
	return v, true
}

// function is a scalar function's call.
func (b *sqlBinder) function(f *sql.Func, sc *sqlScope) (Expr, error) {
	if f.Star || f.Distinct || f.Filter != nil {
		return Expr{}, sql.Errorf(f.P, uerr.KindValue, "%s is no aggregate: it takes no *, DISTINCT or FILTER", f.Name)
	}
	args := func(n ...int) error {
		for _, k := range n {
			if len(f.Args) == k {
				return nil
			}
		}
		return sql.Errorf(f.P, uerr.KindValue, "%s takes %v arguments, not %d", f.Name, n, len(f.Args))
	}
	one := func() (Expr, error) {
		if err := args(1); err != nil {
			return Expr{}, err
		}
		return b.expr(f.Args[0], sc)
	}
	// double is the one argument as DuckDB's DOUBLE functions take it: a DECIMAL
	// or a FLOAT cast to DOUBLE, as sqrt, exp and the logarithms answer (the v0.10
	// audit's R14 and E10, step 586).
	double := func(x Expr, err error) (Expr, error) {
		if err != nil {
			return x, err
		}
		if dt, err := typeOf(x, sc, f); err == nil && (dt.ID() == dtype.TypeDecimal || dt.ID() == dtype.TypeFloat32) {
			return x.Cast(dtype.Float64), nil
		}
		return x, nil
	}
	// rounded is floor's, ceil's or round's answer r of x, typed as DuckDB types
	// it: of a DECIMAL(p,s) a DECIMAL(p,places) (the audit's E8).
	rounded := func(x, r Expr, places int) Expr {
		if dt, err := typeOf(x, sc, f); err == nil && dt.ID() == dtype.TypeDecimal && places < int(dt.Scale()) {
			return r.Cast(dtype.Decimal(dt.Precision(), uint8(places)))
		}
		return r
	}
	// integerToDouble is x, an integer cast to DOUBLE, as DuckDB's floor and ceil
	// take one (the audit's E9).
	integerToDouble := func(x Expr) Expr {
		if dt, err := typeOf(x, sc, f); err == nil && dt.IsInteger() {
			return x.Cast(dtype.Float64)
		}
		return x
	}
	switch f.Name {
	case "abs":
		x, err := one()
		return x.Abs(), err
	case "floor":
		x, err := one()
		x = integerToDouble(x)
		return rounded(x, x.Floor(), 0), err
	case "ceil", "ceiling":
		x, err := one()
		x = integerToDouble(x)
		return rounded(x, x.Ceil(), 0), err
	case "sqrt":
		x, err := double(one())
		return x.Sqrt(), err
	case "exp":
		x, err := double(one())
		return x.Exp(), err
	case "ln":
		x, err := double(one())
		return x.Ln(), err
	case "log10":
		x, err := double(one())
		return x.Log10(), err
	case "sign":
		// DuckDB's sign is a TINYINT, whatever its argument.
		x, err := one()
		return x.Sign().Cast(dtype.Int8), err
	case "log":
		// DuckDB's log of one argument is base 10; of two, log(b, x).
		if err := args(1, 2); err != nil {
			return Expr{}, err
		}
		if len(f.Args) == 1 {
			x, err := double(b.expr(f.Args[0], sc))
			return x.Log10(), err
		}
		base, err := constFloat(f.Args[0])
		if err != nil {
			return Expr{}, sql.Errorf(f.Args[0].At(), uerr.KindUnsupported, "log's base is a number")
		}
		x, err := double(b.expr(f.Args[1], sc))
		return x.Log(base), err
	case "pow", "power":
		if err := args(2); err != nil {
			return Expr{}, err
		}
		x, y, err := b.pair(f.Args[0], f.Args[1], sc)
		if err != nil {
			return Expr{}, err
		}
		x, y = b.floats(x, y, sc, &sql.Binary{P: f.P, Op: "^", L: f.Args[0], R: f.Args[1]})
		return x.Pow(y), nil
	case "round":
		if err := args(1, 2); err != nil {
			return Expr{}, err
		}
		digits := 0
		if len(f.Args) == 2 {
			d, ok := constInt(f.Args[1])
			if !ok || d > 1000 {
				return Expr{}, sql.Errorf(f.Args[1].At(), uerr.KindUnsupported, "round's digits are an integer")
			}
			digits = d
		}
		x, err := b.expr(f.Args[0], sc)
		if err != nil || digits >= 0 {
			return rounded(x, x.Round(max(digits, 0), RoundHalfAwayFromZero), digits), err
		}
		// Negative digits round to tens, hundreds…: x / 10^-d rounded, times 10^-d,
		// as DuckDB computes it in a DOUBLE (the audit's R15, step 585).
		dt, err := typeOf(x, sc, f.Args[0])
		if err != nil {
			return Expr{}, err
		}
		if !dt.IsFloat() {
			return Expr{}, sql.Errorf(f.Args[1].At(), uerr.KindUnsupported, "round of a %s to negative digits is not supported", dt).
				Hint("cast it to DOUBLE first")
		}
		p := Lit(math.Pow10(-digits))
		return x.Div(p).Round(0, RoundHalfAwayFromZero).Mul(p), nil
	case "coalesce":
		if len(f.Args) == 0 {
			return Expr{}, sql.Errorf(f.P, uerr.KindValue, "coalesce takes an argument at least")
		}
		xs, err := b.list(f.Args, sc)
		return Coalesce(xs...), err
	case "greatest", "least":
		// Nulls are skipped, null where every value is, NaN the largest: DuckDB's
		// rules and MaxHorizontal's (step 587).
		if len(f.Args) == 0 {
			return Expr{}, sql.Errorf(f.P, uerr.KindValue, "%s takes an argument at least", f.Name)
		}
		xs, err := b.list(f.Args, sc)
		if f.Name == "greatest" {
			return MaxHorizontal(xs...), err
		}
		return MinHorizontal(xs...), err
	case "nullif":
		if err := args(2); err != nil {
			return Expr{}, err
		}
		x, y, err := b.pair(f.Args[0], f.Args[1], sc)
		if err != nil {
			return Expr{}, err
		}
		dt, err := typeOf(x, sc, f.Args[0])
		if err != nil {
			return Expr{}, err
		}
		return When(x.Eq(y)).Then(Null(dt)).Otherwise(x), nil
	case "lower", "lcase":
		x, err := one()
		return x.Str().ToLower(), err
	case "upper", "ucase":
		x, err := one()
		return x.Str().ToUpper(), err
	case "length", "len", "char_length", "character_length":
		x, err := one()
		return x.Str().LenChars().Cast(dtype.Int64), err
	case "left", "right":
		// The first or last n characters; a negative n, all but the last or first
		// -n, is refused (the v0.10 audit's R19, step 587).
		if err := args(2); err != nil {
			return Expr{}, err
		}
		k, ok := constInt(f.Args[1])
		if !ok || k < 0 {
			return Expr{}, sql.Errorf(f.Args[1].At(), uerr.KindUnsupported, "%s's length other than a non-negative integer is not supported", f.Name)
		}
		x, err := b.expr(f.Args[0], sc)
		if f.Name == "left" {
			return x.Str().Head(k), err
		}
		return x.Str().Tail(k), err
	case "substring", "substr":
		// DuckDB counts characters from 1; a start before 1 is refused, its
		// arithmetic not ursus's Slice's.
		if err := args(2, 3); err != nil {
			return Expr{}, err
		}
		start, ok := constInt(f.Args[1])
		if !ok || start < 1 {
			return Expr{}, sql.Errorf(f.Args[1].At(), uerr.KindUnsupported, "%s's start other than an integer from 1 is not supported", f.Name)
		}
		n := math.MaxInt32
		if len(f.Args) == 3 {
			k, ok := constInt(f.Args[2])
			if !ok || k < 0 {
				return Expr{}, sql.Errorf(f.Args[2].At(), uerr.KindUnsupported, "%s's length other than a non-negative integer is not supported", f.Name)
			}
			n = k
		}
		x, err := b.expr(f.Args[0], sc)
		return x.Str().Slice(start-1, n), err
	case "date_part", "datepart":
		if err := args(2); err != nil {
			return Expr{}, err
		}
		field, ok := f.Args[0].(*sql.StringLit)
		if !ok {
			return Expr{}, sql.Errorf(f.Args[0].At(), uerr.KindUnsupported, "date_part's field other than a string is not supported")
		}
		x, err := b.expr(f.Args[1], sc)
		if err != nil {
			return Expr{}, err
		}
		return b.datePart(f.P, strings.ToLower(field.Value), x)
	case "year", "month", "day", "quarter", "hour", "minute", "second", "dayofyear", "isodow", "dayofweek":
		x, err := one()
		if err != nil {
			return Expr{}, err
		}
		return b.datePart(f.P, f.Name, x)
	case "concat":
		xs, err := b.list(f.Args, sc)
		if err != nil {
			return Expr{}, err
		}
		for i := range xs {
			xs[i] = b.text(xs[i], sc)
		}
		return ConcatStrIgnoreNulls("", xs...), nil
	}
	return Expr{}, sql.Errorf(f.P, uerr.KindUnsupported, "the function %s is not supported", f.Name)
}

// datePart is EXTRACT(field FROM x): a BIGINT, as DuckDB's.
func (b *sqlBinder) datePart(p sql.Pos, field string, x Expr) (Expr, error) {
	dt := x.Dt()
	var e Expr
	switch field {
	case "year", "years", "y", "yr", "yrs":
		e = dt.Year()
	case "month", "months", "mon", "mons":
		e = dt.Month()
	case "day", "days", "d", "dayofmonth":
		e = dt.Day()
	case "quarter", "quarters":
		e = dt.Quarter()
	case "hour", "hours", "h", "hr", "hrs":
		e = dt.Hour()
	case "minute", "minutes", "m", "min", "mins":
		e = dt.Minute()
	case "second", "seconds", "s", "sec", "secs":
		e = dt.Second()
	case "doy", "dayofyear":
		e = dt.OrdinalDay()
	case "isodow":
		e = dt.Weekday()
	case "dow", "dayofweek":
		// DuckDB's day of the week counts from Sunday, 0; ISO's from Monday, 1.
		e = dt.Weekday().Mod(7)
	default:
		return Expr{}, sql.Errorf(p, uerr.KindUnsupported, "the date part %q is not supported", field)
	}
	return e.Cast(dtype.Int64), nil
}

// like is x LIKE pattern: equality, a prefix, a suffix or a substring where the
// pattern is one, else an anchored regular expression in which % is any run and _
// any one character, a newline among them.
func (b *sqlBinder) like(n *sql.Like, sc *sqlScope) (Expr, error) {
	var pat string
	switch p := n.Pattern.(type) {
	case *sql.StringLit:
		pat = p.Value
	case *sql.Param:
		v, err := b.arg(p)
		if err != nil {
			return Expr{}, err
		}
		s, ok := v.(string)
		if !ok {
			return Expr{}, sql.Errorf(p.P, uerr.KindValue, "LIKE's pattern, $%d, is a %T, not a string", p.Index+1, v)
		}
		pat = s
	default:
		return Expr{}, sql.Errorf(n.Pattern.At(), uerr.KindUnsupported, "LIKE's pattern other than a string literal or a parameter is not supported")
	}
	x, err := b.expr(n.X, sc)
	if err != nil {
		return Expr{}, err
	}
	var e Expr
	inner := strings.Trim(pat, "%")
	plain := !strings.ContainsAny(inner, "%_")
	switch {
	case n.ILike:
		e = x.Str().Contains("(?is)"+likeRegexp(pat), false)
	case !strings.ContainsAny(pat, "%_"):
		e = x.Eq(Lit(pat))
	case plain && strings.HasSuffix(pat, "%") && !strings.HasPrefix(pat, "%"):
		e = x.Str().StartsWith(inner)
	case plain && strings.HasPrefix(pat, "%") && !strings.HasSuffix(pat, "%"):
		e = x.Str().EndsWith(inner)
	case plain && strings.HasPrefix(pat, "%") && strings.HasSuffix(pat, "%"):
		e = x.Str().Contains(inner, true)
	default:
		e = x.Str().Contains("(?s)"+likeRegexp(pat), false)
	}
	if n.Not {
		e = e.Not()
	}
	return e, nil
}

// likeRegexp is a LIKE pattern as an anchored regular expression.
func likeRegexp(pat string) string {
	var sb strings.Builder
	sb.WriteString("^")
	for _, r := range pat {
		switch r {
		case '%':
			sb.WriteString(".*")
		case '_':
			sb.WriteString(".")
		default:
			sb.WriteString(regexp.QuoteMeta(string(r)))
		}
	}
	sb.WriteString("$")
	return sb.String()
}

// list binds a function's arguments, its literals typed by its first other.
func (b *sqlBinder) list(args []sql.Expr, sc *sqlScope) ([]Expr, error) {
	out := make([]Expr, len(args))
	var hint *dtype.DataType
	for i, a := range args {
		if isLiteral(a) {
			continue
		}
		x, err := b.expr(a, sc)
		if err != nil {
			return nil, err
		}
		out[i] = x
		if hint == nil {
			dt, err := typeOf(x, sc, a)
			if err != nil {
				return nil, err
			}
			hint = &dt
		}
	}
	for i, a := range args {
		if !isLiteral(a) {
			continue
		}
		x, err := b.literal(a, hint)
		if err != nil {
			return nil, err
		}
		out[i] = x
	}
	return out, nil
}
