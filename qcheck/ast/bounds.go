package ast

import (
	"fmt"

	"github.com/advenn/ursus/qcheck/model"
)

// Bound names the columns that bound a noisy column's rounding: the sum of its
// values' magnitudes, and how many there were.
type Bound struct {
	Op  AggOp  // Sum or Mean
	Abs string // Σ|x| of the group, a Float64
	N   string // the count of x, a Uint64
}

// Companion suffixes. No generated name holds "__".
const (
	AbsSuffix = "__abs"
	NSuffix   = "__n"
)

// Bounded is q with a noisy column's bounds beside it: every float Sum or Mean of
// a group-by that runs on every thread gains x.Abs().Sum() and x.Count() in its
// Agg, and every Select that passes it through passes them too. Its result is
// compared under the error model of the critic's correction to 437, |Δ| ≤
// 2·n·eps·Σ|x| for a Sum, for each noisy column, and exactly for every other.
// Step 513 compares a float aggregate against DuckDB by the same bounds.
func Bounded(q *Query) (*Query, map[string]Bound) {
	bounds := map[string]Bound{}
	root := (&bounder{bounds: bounds}).bound(q.Root)
	return &Query{Root: root, Count: q.Count}, bounds
}

// BoundedAll is Bounded with every float Sum or Mean bounded, a group-by's with
// MaintainOrder too: in SQL no group-by keeps an order, and two engines add a
// group's values in orders of their own (step 580).
func BoundedAll(q *Query) (*Query, map[string]Bound) {
	bounds := map[string]Bound{}
	root := (&bounder{bounds: bounds, all: true}).bound(q.Root)
	return &Query{Root: root, Count: q.Count}, bounds
}

type bounder struct {
	bounds map[string]Bound
	all    bool // a MaintainOrder group-by's too
}

func (bd *bounder) bound(f Frame) Frame {
	bounds := bd.bounds
	switch f := f.(type) {
	case *Scan:
		return f
	case *Filter:
		return &Filter{In: bd.bound(f.In), Pred: f.Pred}
	case *WithColumns:
		return &WithColumns{In: bd.bound(f.In), Cols: f.Cols}
	case *Sort:
		return &Sort{In: bd.bound(f.In), Keys: f.Keys}
	case *Head:
		return &Head{In: bd.bound(f.In), N: f.N}
	case *Slice:
		return &Slice{In: bd.bound(f.In), Offset: f.Offset, Len: f.Len}
	case *Join:
		return &Join{L: bd.bound(f.L), R: bd.bound(f.R), How: f.How, LeftOn: f.LeftOn,
			RightOn: f.RightOn, MaintainOrder: f.MaintainOrder}
	case *Select:
		in := bd.bound(f.In) // first: it names the bounds below it
		cols := append([]Named(nil), f.Cols...)
		for _, n := range f.Cols {
			c, ok := n.E.(*Col)
			if !ok || c.Name != n.Name {
				continue
			}
			if b, ok := bounds[c.Name]; ok {
				cols = append(cols,
					Named{Name: b.Abs, E: &Col{Name: b.Abs, T: model.Float64}},
					Named{Name: b.N, E: &Col{Name: b.N, T: model.Uint64}})
			}
		}
		return &Select{In: in, Cols: cols}
	case *GroupBy:
		out := &GroupBy{In: bd.bound(f.In), Keys: f.Keys, MaintainOrder: f.MaintainOrder}
		out.Aggs = append([]Named(nil), f.Aggs...)
		for _, n := range f.Aggs {
			a := n.E.(*Agg)
			if f.MaintainOrder && !bd.all || (a.Op != Sum && a.Op != Mean) || a.X == nil || a.X.Type() != model.Float64 {
				continue
			}
			abs, err := NewUn(Abs, a.X)
			must(err)
			sumAbs, err := NewAgg(Sum, abs)
			must(err)
			count, err := NewAgg(Count, a.X)
			must(err)
			b := Bound{Op: a.Op, Abs: n.Name + AbsSuffix, N: n.Name + NSuffix}
			bounds[n.Name] = b
			out.Aggs = append(out.Aggs, Named{Name: b.Abs, E: sumAbs}, Named{Name: b.N, E: count})
		}
		return out
	}
	panic(fmt.Sprintf("ast: Bounded: unknown frame %T", f))
}

func must(err error) {
	if err != nil {
		panic("ast: " + err.Error())
	}
}
