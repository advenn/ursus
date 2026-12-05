package parquet

import (
	"math"

	"github.com/advenn/ursus/dtype"
	"github.com/advenn/ursus/internal/expr"
)

// ColumnFacts is what is known of one column of a file before the file is opened,
// from outside it: an Apache Iceberg manifest entry's bounds and null count, and its
// partition values (step 565). A file whose facts rule out a conjunct of the filter
// is not opened (Options.FileFacts). Each fact need only hold, not be tight: a bound
// below the least value, or above the greatest, rules out less and nothing wrongly.
type ColumnFacts struct {
	// Lower and Upper bound the column's values that are not null: an int64 for an
	// integer or temporal column, in the column's own ticks; a float64 for a float;
	// a []byte for a string or binary column. Both or neither: a bound alone is not
	// read. A float's bounds leave NaN out, as Iceberg's and Parquet's do.
	Lower, Upper any
	// Nulls is how many of the file's rows are null in the column, and Rows how many
	// rows the file has; each -1 where unknown.
	Nulls, Rows int64
	// MayEqual, where not nil, reports whether a row may equal lit: false only where
	// none can, as a bucket's hash rules a value out.
	MayEqual func(lit *expr.Lit) bool
}

// factsMayMatch reports whether a row of a file of facts could satisfy e, a
// conjunct over the scan's schema s. True means maybe; only false is a claim. It
// models what the row-group pruner models (mayMatch), of a conjunct prunable allows,
// on facts in place of statistics.
func factsMayMatch(e expr.Node, s *dtype.Schema, facts map[string]ColumnFacts) bool {
	if !prunable(e, s) {
		return true
	}
	return factsMay(e, facts)
}

func factsMay(e expr.Node, facts map[string]ColumnFacts) bool {
	switch t := e.(type) {
	case *expr.Binary:
		switch t.Op {
		case expr.OpAnd:
			return factsMay(t.L, facts) && factsMay(t.R, facts)
		case expr.OpOr:
			return factsMay(t.L, facts) || factsMay(t.R, facts)
		case expr.OpEq, expr.OpNe, expr.OpLt, expr.OpLe, expr.OpGt, expr.OpGe:
			name, lit, ok := colAndLit(t)
			if !ok {
				return true
			}
			f, ok := facts[name]
			if !ok {
				return true
			}
			op := t.Op
			if _, isCol := t.L.(*expr.Col); !isCol {
				op = flipped(op)
			}
			return f.mayCompare(op, lit)
		}
	case *expr.Call:
		name, lits, ok := isInLits(t)
		if !ok {
			return true
		}
		f, ok := facts[name]
		if !ok {
			return true
		}
		for _, l := range lits {
			if f.mayCompare(expr.OpEq, l) {
				return true
			}
		}
		return false
	case *expr.Unary:
		c, ok := t.Child.(*expr.Col)
		if !ok {
			return true
		}
		f, ok := facts[c.Name]
		if !ok {
			return true
		}
		switch t.Op {
		case expr.OpIsNull:
			return f.Nulls != 0 // unknown (-1) is maybe
		case expr.OpIsNotNull:
			return !f.allNull()
		}
	}
	return true
}

// allNull reports whether every row of a file of rows is known to be null.
func (f ColumnFacts) allNull() bool {
	return f.Nulls >= 0 && f.Rows > 0 && f.Nulls == f.Rows
}

// mayCompare reports whether `column op lit` could hold for a row: never where every
// row is null; not for == where MayEqual rules lit out; and otherwise as the bounds
// allow, as boundsAllow judges a row group's.
func (f ColumnFacts) mayCompare(op expr.BinaryOp, lit *expr.Lit) bool {
	if f.allNull() {
		return false
	}
	if op == expr.OpEq && f.MayEqual != nil && !f.MayEqual(lit) {
		return false
	}
	lo, hi, ok := factBounds(f.Lower, f.Upper)
	if !ok {
		return true
	}
	return boundsAllow(lo, hi, op, lit)
}

// factBounds is lower and upper as bounds of one kind; ok is false where either is
// missing, they differ in kind, or a float is NaN.
func factBounds(lower, upper any) (lo, hi bound, ok bool) {
	switch l := lower.(type) {
	case int64:
		if u, isInt := upper.(int64); isInt {
			return bound{kind: boundInt, i: l}, bound{kind: boundInt, i: u}, true
		}
	case float64:
		if u, isFloat := upper.(float64); isFloat && !math.IsNaN(l) && !math.IsNaN(u) {
			return bound{kind: boundFloat, f: l}, bound{kind: boundFloat, f: u}, true
		}
	case []byte:
		if u, isBytes := upper.([]byte); isBytes {
			return bound{kind: boundBytes, b: l}, bound{kind: boundBytes, b: u}, true
		}
	}
	return bound{}, bound{}, false
}
