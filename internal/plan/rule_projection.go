package plan

import (
	"github.com/advenn/ursus/dtype"
	"github.com/advenn/ursus/internal/expr"
	"github.com/advenn/ursus/internal/uerr"
	"slices"
	"strings"
)

// projectionPushdown narrows every Scan to the columns actually used above it.
//
// This is the rule that justifies the whole lazy architecture. Without it,
// `ScanX(...).Select(Col("a"))` over a 41-column source reads 41 columns and
// throws 40 away, which is exactly what an eager library does — and at that point
// there is no reason for the plan IR to exist. With it, the scan reads one.
//
// # The algorithm
//
// One top-down sweep carrying a set of REQUIRED column names.
//
//	root      → require everything the root produces
//	Project   → require exactly the columns its expressions read; whatever the
//	            parent wanted is satisfied by the projection itself, so the
//	            requirement set is REPLACED rather than extended
//	Filter    → require the parent's set PLUS the columns its predicates read
//	Limit     → pass the parent's set through unchanged
//	Scan      → set the projection to the required set, in source order
//
// # The conservative default
//
// An unrecognised node type requires ALL of its input's columns. New node types
// are therefore correct-but-unoptimized the day they are added, rather than
// silently pruning columns they needed. A rule that fails open on unknown input is
// the only kind safe to have in a codebase that is still growing node types.
type projectionPushdown struct{}

func (projectionPushdown) Name() string { return "projection_pushdown" }

func (p projectionPushdown) Apply(n Node, _ Flags) (Node, bool, error) {
	root, err := n.Schema()
	if err != nil {
		return nil, false, err
	}
	// The root must produce everything it currently produces.
	required := make(map[string]struct{}, root.Len())
	for _, name := range root.Names() {
		required[name] = struct{}{}
	}

	// A Cache's subtree must come out the same at every site, so each site gives it
	// the union of what every site of its ID requires (step 143). The union is known
	// only once every site has been reached, so the sweep runs again while any union
	// grew: once for a plan with no Cache, and once more per level of nesting
	// otherwise. Every sweep starts from n, so the last one is the answer.
	ps := &pushState{unions: map[int]map[string]struct{}{}}
	for range maxIterations {
		ps.grew = false
		out, changed, err := ps.pushdown(n, cloneSet(required))
		if err != nil {
			return nil, false, err
		}
		if !ps.grew {
			return out, changed, nil
		}
	}
	return nil, false, uerr.Internalf(
		"projection pushdown: the columns a Cache's sites require did not settle in %d sweeps",
		maxIterations)
}

// pushState is what one Apply carries through its sweeps: per Cache ID, the union
// of what its sites have required so far, and whether a sweep made one grow.
type pushState struct {
	unions map[int]map[string]struct{}
	grew   bool
}

// cacheNeeds adds a site's requirement to its Cache's union and returns the union.
func (ps *pushState) cacheNeeds(id int, required map[string]struct{}) map[string]struct{} {
	u := ps.unions[id]
	if u == nil {
		u = map[string]struct{}{}
		ps.unions[id] = u
	}
	for name := range required {
		if _, ok := u[name]; !ok {
			u[name] = struct{}{}
			ps.grew = true
		}
	}
	return u
}

func (ps *pushState) pushdown(n Node, required map[string]struct{}) (Node, bool, error) {
	switch t := n.(type) {
	case *Scan:
		return ps.pushdownScan(t, required)

	case *Project:
		// A projection defines its own inputs: what its expressions read is
		// exactly what the child must supply, regardless of what the parent asked
		// for. This is where the set shrinks. A projection of columns alone drops
		// the ones the parent does not require first, so a rename of every column,
		// as SQL's binder writes over each table, prunes the scan below it (step
		// 588).
		exprs := t.Exprs
		if kept, ok := columnsRequired(t.Exprs, required); ok {
			exprs = kept
		}
		need := map[string]struct{}{}
		for _, e := range exprs {
			for _, name := range expr.RootNames(e) {
				need[name] = struct{}{}
			}
		}
		child, changed, err := ps.pushdown(t.Input, need)
		if err != nil {
			return nil, false, err
		}
		if !changed && len(exprs) == len(t.Exprs) {
			return t, false, nil
		}
		return &Project{Input: child, Exprs: exprs}, true, nil

	case *Filter:
		// A filter consumes columns without producing them, so its predicates'
		// columns must be added to whatever the parent needs.
		need := cloneSet(required)
		for _, e := range t.Preds {
			for _, name := range expr.RootNames(e) {
				need[name] = struct{}{}
			}
		}
		child, changed, err := ps.pushdown(t.Input, need)
		if err != nil {
			return nil, false, err
		}
		if !changed {
			return t, false, nil
		}
		return t.WithChildren([]Node{child}), true, nil

	case *Limit, *Slice, *Tail, *Reverse:
		// Pure pass-through: the output schema is the input's and the node reads no
		// column of its own, so it needs exactly what the parent asked for. Grouped
		// because writing them apart would be four copies of one rule.
		child, changed, err := ps.pushdown(t.Children()[0], required)
		if err != nil {
			return nil, false, err
		}
		if !changed {
			return t, false, nil
		}
		return t.WithChildren([]Node{child}), true, nil

	case *RowIndex:
		// It PREPENDS a column and reads none, so it needs what the parent wants
		// minus the one it invents. Pruning can only remove a name collision, never
		// create one, so Schema cannot start failing because of this.
		need := make(map[string]struct{}, len(required))
		for name := range required {
			if name != t.Name {
				need[name] = struct{}{}
			}
		}
		child, changed, err := ps.pushdown(t.Input, need)
		if err != nil {
			return nil, false, err
		}
		if !changed {
			return t, false, nil
		}
		return t.WithChildren([]Node{child}), true, nil

	case *Aggregate:
		// The required set is REPLACED, not extended, and that is the whole subtlety
		// of this arm. An Aggregate's output is Keys ++ Aggs and nothing of the input
		// passes through, so what the parent wants is satisfied by this node's own
		// output; what it needs from BELOW is only what its own expressions read.
		//
		// The reflex from *Filter — "a node that consumes columns adds to what the
		// parent wants" — is exactly backwards here. Getting it wrong the other way
		// merely loses the win; getting it wrong this way would keep every column.
		//
		// RootNames sees through *Agg, so `Col("x").Sum()` names x, and `Len()`,
		// `lit(1).len()`, names none: a count of a scan reads no column.
		need := requiredOf(append(append([]expr.Node(nil), t.Keys...), t.Aggs...))
		child, changed, err := ps.pushdown(t.Input, need)
		if err != nil {
			return nil, false, err
		}
		if !changed {
			return t, false, nil
		}
		return t.WithChildren([]Node{child}), true, nil

	case *TemporalGroup:
		// Same shape as Aggregate, plus the INDEX — the column the windows are cut
		// from, which appears in no key and no aggregate and without which the
		// operator cannot run.
		es := append([]expr.Node{t.Index}, t.Keys...)
		need := requiredOf(append(es, t.Aggs...))
		child, changed, err := ps.pushdown(t.Input, need)
		if err != nil {
			return nil, false, err
		}
		if !changed {
			return t, false, nil
		}
		return t.WithChildren([]Node{child}), true, nil

	case *WithColumns:
		// Walked BACKWARDS, and it has to be.
		//
		// WithColumns resolves each expression against the schema the previous ones
		// produced, so `WithColumns(a.Alias("x"), Col("x").Mul(2))` is legal. A
		// forward pass that unioned every read and subtracted every definition would
		// ask the child for x, which the child does not have. Going backwards, each
		// expression removes the name it defines from the requirement and adds the
		// names it reads — which is the same order the running schema was built in,
		// reversed.
		//
		// Replace-in-place makes subtract-then-union mandatory rather than stylistic:
		// `Col("x").Mul(2).Alias("x")` both defines and reads x.
		in, err := t.Input.Schema()
		if err != nil {
			return nil, false, err
		}
		defs, err := withColumnsDefs(in, t.Exprs)
		if err != nil {
			return nil, false, err
		}
		need := make(map[string]struct{}, len(required))
		for name := range required {
			need[name] = struct{}{}
		}
		for i := len(t.Exprs) - 1; i >= 0; i-- {
			// A name that redefines an input column the parent wants stays required,
			// although its old values are never read: the input column is what puts
			// the redefinition in place. Dropped, the redefinition was appended at
			// the end — {x, w, y} came out {x, y, w}, where CollectSchema promised
			// the first — in 132 shapes of step 70's differential (P1).
			_, wanted := required[defs[i]]
			if !wanted || in.IndexOf(defs[i]) < 0 {
				delete(need, defs[i])
			}
			for _, name := range expr.RootNames(t.Exprs[i]) {
				need[name] = struct{}{}
			}
		}
		// The output is a superset of the input, so the parent may name a column the
		// child cannot supply. The Window arm below filters for the same reason.
		for name := range need {
			if in.IndexOf(name) < 0 {
				delete(need, name)
			}
		}
		child, changed, err := ps.pushdown(t.Input, need)
		if err != nil {
			return nil, false, err
		}
		if !changed {
			return t, false, nil
		}
		return t.WithChildren([]Node{child}), true, nil

	case *Distinct:
		// With a SUBSET, pruning is safe: distinctOp compares only the subset and
		// keeps the first row per key, so removing a non-subset column cannot change
		// which rows survive.
		//
		// WITHOUT one it is not, and this is the one arm in the rule whose careless
		// version returns wrong ROWS rather than a failed plan. Whole-row distinct
		// dedups on every column, so dropping one collapses rows that were distinct —
		// fewer rows out, no schema change, nothing to resolve against, and
		// TestPushdownSoundness would not catch it because Expressions(*Distinct)
		// returns an empty slice in exactly this case.
		if t.Subset == nil {
			// Require EVERYTHING, and descend anyway so a Project further down still
			// prunes. This is the conservative default's behaviour, written out here
			// rather than reached by falling through, because "the safe answer is
			// also the correct one" is worth being explicit about.
			in, err := t.Input.Schema()
			if err != nil {
				return nil, false, err
			}
			all := make(map[string]struct{}, in.Len())
			for _, name := range in.Names() {
				all[name] = struct{}{}
			}
			child, changed, err := ps.pushdown(t.Input, all)
			if err != nil {
				return nil, false, err
			}
			if !changed {
				return t, false, nil
			}
			return t.WithChildren([]Node{child}), true, nil
		}
		need := make(map[string]struct{}, len(required)+len(t.Subset))
		for name := range required {
			need[name] = struct{}{}
		}
		for _, name := range t.Subset {
			need[name] = struct{}{}
		}
		child, changed, err := ps.pushdown(t.Input, need)
		if err != nil {
			return nil, false, err
		}
		if !changed {
			return t, false, nil
		}
		return t.WithChildren([]Node{child}), true, nil

	case *Union:
		return ps.pushdownUnion(t, required)

	case *Sort:
		// Sort preserves its input's schema exactly, so it needs what the parent
		// needs plus whatever its KEYS read — the keys are consumed for comparison
		// and then discarded, so they do not appear above.
		//
		// Without this arm Sort falls to the conservative default and requires every
		// column, which means any query containing a sort reads the whole table.
		// That defeats the top-k the limit-pushdown rule sets up: bounding the sort
		// to ten rows is worth much less if all forty columns were decoded to get
		// there.
		need := make(map[string]struct{}, len(required))
		for name := range required {
			need[name] = struct{}{}
		}
		for _, k := range t.Keys {
			for _, name := range expr.RootNames(k.Expr) {
				need[name] = struct{}{}
			}
		}
		child, changed, err := ps.pushdown(t.Input, need)
		if err != nil {
			return nil, false, err
		}
		if !changed {
			return t, false, nil
		}
		return t.WithChildren([]Node{child}), true, nil

	case *Join:
		return ps.pushdownJoin(t, required)

	case *Window:
		// A Window publishes its input's columns plus one temporary per window, so
		// what it needs from below is: whatever the parent still wants that the
		// input can supply, plus every column the windows themselves read.
		//
		// RootNames supplies the second half, and it works because a window's
		// operands are ordinary children — the aggregated value, the partition keys
		// and the order keys all appear. Without this arm the default below keeps
		// EVERY input column, so any query containing a window reads the whole
		// table.
		need := make(map[string]struct{}, len(required))
		in, err := t.Input.Schema()
		if err != nil {
			return nil, false, err
		}
		for name := range required {
			if in.IndexOf(name) >= 0 {
				need[name] = struct{}{}
			}
		}
		for _, e := range t.Exprs {
			for _, name := range expr.RootNames(e) {
				need[name] = struct{}{}
			}
		}
		child, changed, err := ps.pushdown(t.Input, need)
		if err != nil {
			return nil, false, err
		}
		if !changed {
			return t, false, nil
		}
		return t.WithChildren([]Node{child}), true, nil

	case *Explode:
		// The output names are the input's, one for one — Explode retypes in place
		// — so the parent's set passes straight through. The exploded columns are
		// added unconditionally: they set the row count, so they are read whether or
		// not anyone selects them.
		need := cloneSet(required)
		for _, name := range t.Columns {
			need[name] = struct{}{}
		}
		child, changed, err := ps.pushdown(t.Input, need)
		if err != nil {
			return nil, false, err
		}
		if !changed {
			return t, false, nil
		}
		return t.WithChildren([]Node{child}), true, nil

	case *Unnest:
		// The parent asks for FIELD names, which exist in no input schema — Unnest
		// splices a struct's fields in place of the struct. So required is filtered
		// against the input, exactly as the Window arm filters its own invented
		// temporaries, and the unnested structs are added back unconditionally.
		//
		// The aggressive version — drop a struct whose fields nobody reads — needs a
		// field-to-struct owner map, and is not worth it: the struct is named in the
		// query, so the caller has already said they want it.
		in, err := t.Input.Schema()
		if err != nil {
			return nil, false, err
		}
		need := make(map[string]struct{}, len(required))
		for name := range required {
			if in.IndexOf(name) >= 0 {
				need[name] = struct{}{}
			}
		}
		for _, name := range t.Columns {
			need[name] = struct{}{}
		}
		child, changed, err := ps.pushdown(t.Input, need)
		if err != nil {
			return nil, false, err
		}
		if !changed {
			return t, false, nil
		}
		return t.WithChildren([]Node{child}), true, nil

	case *Unpivot:
		return ps.pushdownUnpivot(t, required)

	case *AsOfJoin:
		return ps.pushdownAsOfJoin(t, required)

	case *MergeSorted:
		return ps.pushdownMergeSorted(t, required)

	case *HStack:
		return ps.pushdownHStack(t, required)

	case *Cache:
		// Every site gives the subtree the union of what every site needs, so the
		// copies Resolve made stay one subtree. Each site's parent is given more than
		// it asked for, which every node above already allows.
		child, changed, err := ps.pushdown(t.Input, cloneSet(ps.cacheNeeds(t.ID, required)))
		if err != nil {
			return nil, false, err
		}
		if !changed {
			return t, false, nil
		}
		return t.WithChildren([]Node{child}), true, nil

	default:
		// Conservative: require everything this node's children can produce, and
		// keep descending so that a Scan further down still gets *some* pruning
		// from a Project below an unknown node.
		kids := n.Children()
		if len(kids) == 0 {
			return n, false, nil
		}
		newKids := make([]Node, len(kids))
		anyChanged := false
		for i, c := range kids {
			cs, err := c.Schema()
			if err != nil {
				return nil, false, err
			}
			all := make(map[string]struct{}, cs.Len())
			for _, name := range cs.Names() {
				all[name] = struct{}{}
			}
			nk, changed, err := ps.pushdown(c, all)
			if err != nil {
				return nil, false, err
			}
			newKids[i] = nk
			anyChanged = anyChanged || changed
		}
		if !anyChanged {
			return n, false, nil
		}
		return n.WithChildren(newKids), true, nil
	}
}

func (ps *pushState) pushdownScan(s *Scan, required map[string]struct{}) (Node, bool, error) {
	// Emit in the SOURCE's column order, not the required set's iteration order,
	// so the plan is deterministic. Golden Explain files depend on it, and a
	// non-deterministic projection would also defeat plan caching later.
	//
	// Nothing required is a scan of no columns, an empty projection, not a nil one,
	// which is every column: a count reads none (step 370), and each source answers
	// it with batches of rows and no columns.
	cols := []string{}
	for _, name := range s.Full.Names() {
		if _, want := required[name]; want {
			cols = append(cols, name)
		}
	}

	if sameProjection(s.Projection, cols) {
		return s, false, nil
	}
	return s.WithProjection(cols), true, nil
}

func sameProjection(a, b []string) bool {
	if a == nil {
		return false // nil means "everything"; b is always an explicit list
	}
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

func cloneSet(s map[string]struct{}) map[string]struct{} {
	out := make(map[string]struct{}, len(s))
	for k := range s {
		out[k] = struct{}{}
	}
	return out
}

// pushdownJoin narrows each side of a join to the columns it actually supplies,
// plus its own key columns.
//
// # Why this rule is safe to ship where the predicate rule is not
//
// It cannot change rows — only which columns a scan decodes — and when it is
// wrong the plan above stops resolving, which Verify and every collecting test
// catch immediately. A wrongly-pushed PREDICATE returns different rows silently.
//
// The win is concentrated and real: a SEMI or ANTI join emits no right column at
// all, so the right side needs only the key columns. A semi join against a
// forty-column dimension table reads one.
//
// # The naming-stability clause, without which this is a P2 repeat
//
// A right column's output name is a function of the LEFT side's name set — it is
// suffixed only if the left has that name. So narrowing the left can silently
// RENAME an output column:
//
//	left {a, b} ⋈ right {b, c}   ->   a, b, b_right, c
//	Select(a, b_right)  =>  left needs {a}, right needs {b}
//	                    =>  left no longer has "b"
//	                    =>  right's "b" is no longer suffixed
//	                    =>  the output column is now "b", and Select(b_right) fails
//
// Resolution succeeds and then the schema does not — exactly defect P2's
// signature. So a left column that CAUSES a suffix is kept alive even when nothing
// reads it. In the common no-collision case the set is empty and costs nothing.
// pushdownUnpivot narrows the input of a melt.
//
// On is always required in full and is never prunable: it sets the row count — k
// output rows per input row — and the value column's type is the promotion of every
// On field, so dropping one changes both the height and the schema.
//
// # The explicit and implicit Index cases are not the same, and the join's shape is
// WRONG for the first
//
// pushdownJoin iterates the layout and keeps what `required` asks for. Doing that
// here with an explicit Index prunes an index column nobody selected — and then
// Schema() fails with `unknown index column`, because IndexColumns returns the named
// list verbatim without consulting the input. Resolution succeeds and then the
// schema does not, which is defect P2's signature one node over. So an explicit
// Index is required in full: the node NAMES those columns, therefore it reads them.
//
// # Why the implicit case is safe, which is a proof rather than a hope
//
// With no Index the index columns are computed from the input schema, so narrowing
// the input narrows the output. That is sound because every one of Schema()'s
// failure modes is MONOTONE under pruning:
//
//	unknown index column   vacuous — the list IS the surviving columns
//	unknown On column      On is kept in full, so unchanged
//	both melted and kept   `seen` shrinks, so it fires strictly less often
//	no common value type   On is kept in full, so unchanged
//	duplicate output name  pruning removes names; a collision can only disappear
//
// The last line is the argument the RowIndex arm above already makes. And the
// columns that disappear are exactly the ones `required` did not name, so nobody
// can observe the difference — Apply seeds the root with "everything it currently
// produces", which is what stops this narrowing the user's own output.
//
// The residual, stated because it is contractual rather than structural: everywhere
// else in this rule an under-stated `required` fails loudly at a Scan. Here it would
// fail at the Unpivot's own Schema().
func (ps *pushState) pushdownUnpivot(u *Unpivot, required map[string]struct{}) (Node, bool, error) {
	in, err := u.Input.Schema()
	if err != nil {
		return nil, false, err
	}

	need := make(map[string]struct{}, len(required))
	for _, name := range u.On {
		need[name] = struct{}{}
	}
	if len(u.Index) > 0 {
		for _, name := range u.Index {
			need[name] = struct{}{}
		}
	} else {
		for _, name := range u.IndexColumns(in) {
			if _, want := required[name]; want {
				need[name] = struct{}{}
			}
		}
	}

	child, changed, err := ps.pushdown(u.Input, need)
	if err != nil {
		return nil, false, err
	}
	if !changed {
		return u, false, nil
	}
	return u.WithChildren([]Node{child}), true, nil
}

func (ps *pushState) pushdownJoin(j *Join, required map[string]struct{}) (Node, bool, error) {
	leftNeed, rightNeed, ok, err := joinNeeds(j, required)
	if err != nil {
		return nil, false, err
	}
	if !ok {
		return j, false, nil
	}
	return ps.pushIntoPair(j, leftNeed, rightNeed)
}

// joinNeeds splits a required set into the two sides of a join.
//
// It is separate from pushdownJoin for one reason, and it is not tidiness: an
// AsOfJoin can borrow this whole computation through asJoin(), but pushdownJoin
// itself ends in j.WithChildren, which returns a *Join. Calling it on a synthesised
// join would replace the AsOfJoin with an equi-join — nearest-match semantics gone,
// SCHEMA IDENTICAL, and not one existing test would notice. Splitting the analysis
// from the rebuild is what makes the reuse safe.
//
// ok == false means "cannot prune"; the caller returns the node untouched.
func joinNeeds(j *Join, required map[string]struct{}) (
	leftNeed, rightNeed map[string]struct{}, ok bool, err error,
) {
	layout, err := j.Layout()
	if err != nil {
		return nil, nil, false, err
	}
	ls, err := j.Left.Schema()
	if err != nil {
		return nil, nil, false, err
	}
	rs, err := j.Right.Schema()
	if err != nil {
		return nil, nil, false, err
	}

	leftNeed = map[string]struct{}{}
	rightNeed = map[string]struct{}{}

	// Iterate the LAYOUT and test membership in required — never iterate required
	// and look it up — so a stray name is ignored rather than an error. pushdownScan
	// already has this shape.
	for i, jc := range layout.Columns {
		if _, want := required[layout.Schema.Field(i).Name]; !want {
			continue
		}
		switch jc.Side {
		case FromRight:
			rightNeed[rs.Field(jc.Index).Name] = struct{}{}
		default:
			leftNeed[ls.Field(jc.Index).Name] = struct{}{}
			if jc.CoalesceWith >= 0 {
				// A merged key reads BOTH sides: Right takes its value from the
				// right column, and every kind needs it for the comparison.
				rightNeed[rs.Field(jc.CoalesceWith).Name] = struct{}{}
			}
		}
	}

	// Keys are read even when they are not emitted — which is the whole of what a
	// semi join needs from its right side. Left keys name left columns and right
	// keys name right columns, so they are routed separately; unioning
	// Expressions(*Join) here would ask each side for the other's columns.
	for _, e := range j.LeftOn {
		for _, n := range expr.RootNames(e) {
			leftNeed[n] = struct{}{}
		}
	}
	for _, e := range j.RightOn {
		for _, n := range expr.RootNames(e) {
			rightNeed[n] = struct{}{}
		}
	}

	// The residual reads columns from BOTH sides, and it is the one place the
	// paragraph above about semi joins stops being true: "a SEMI or ANTI join emits
	// no right column at all, so the right side needs only the key columns" is
	// exactly the optimisation that would DELETE what the residual reads.
	//
	// Its names are in the PAIR namespace, so a right column may carry the suffix
	// and must be translated back before it means anything to the right input. The
	// pair layout is the only thing that knows which — the same argument
	// rewriteForSide makes for predicate pushdown.
	if j.HasResidual() {
		pair, err := j.PairLayout()
		if err != nil {
			return nil, nil, false, err
		}
		for _, e := range j.Residual {
			for _, n := range expr.RootNames(e) {
				i := pair.Schema.IndexOf(n)
				if i < 0 {
					// Not a pair column. Nothing can prune what it does not
					// recognise, so keep both sides whole rather than guess.
					return nil, nil, false, nil
				}
				if jc := pair.Columns[i]; jc.Side == FromRight {
					rightNeed[rs.Field(jc.Index).Name] = struct{}{}
				} else {
					leftNeed[ls.Field(jc.Index).Name] = struct{}{}
				}
			}
		}
	}

	// The naming-stability clause.
	for n := range rightNeed {
		if ls.Has(n) {
			leftNeed[n] = struct{}{}
		}
	}
	return leftNeed, rightNeed, true, nil
}

// pushIntoPair descends into a two-child node and rebuilds it through its OWN
// WithChildren, so the node type survives the rewrite.
func (ps *pushState) pushIntoPair(n Node, leftNeed, rightNeed map[string]struct{}) (Node, bool, error) {
	kids := n.Children()
	left, lc, err := ps.pushdown(kids[0], leftNeed)
	if err != nil {
		return nil, false, err
	}
	right, rc, err := ps.pushdown(kids[1], rightNeed)
	if err != nil {
		return nil, false, err
	}
	if !lc && !rc {
		return n, false, nil
	}
	return n.WithChildren([]Node{left, right}), true, nil
}

// requiredOf is the set of input columns a list of expressions reads.
//
// RootNames walks with expr.Walk and collects every *Col, so it sees through Agg,
// Window and Call alike — which is what lets one helper serve the three arms whose
// required set is "exactly what my own expressions read".
func requiredOf(es []expr.Node) map[string]struct{} {
	out := make(map[string]struct{}, len(es))
	for _, e := range es {
		for _, name := range expr.RootNames(e) {
			out[name] = struct{}{}
		}
	}
	return out
}

// withColumnsDefs is the output name each WithColumns expression defines.
//
// Through WalkWithColumns rather than by re-deriving names, because that function is
// already the single definition of the running-schema walk and its own doc records
// that the walk had been written four times with two copies diverged.
func withColumnsDefs(in *dtype.Schema, es []expr.Node) ([]string, error) {
	out := make([]string, 0, len(es))
	_, err := WalkWithColumns(in, es, func(_ expr.Node, f dtype.Field, _ int, _ *dtype.Schema) error {
		out = append(out, f.Name)
		return nil
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

// pushdownAsOfJoin borrows the equi-join's analysis through asJoin().
//
// Every part of joinNeeds is correct for an as-of join, and two of them are worth
// naming rather than trusting. The residual block is DEAD: AsOfJoin has no residual
// and asJoin leaves it nil, so HasResidual is false. And the key loop is what keeps
// the ordering key and the `by` keys alive when nobody selects them — asJoin packs
// them as LeftOn = [LeftOn] ++ LeftBy and the mirror on the right, so they route to
// the correct sides. Without it an as-of join would prune away its own `on` column.
//
// The rebuild goes through AsOfJoin's own WithChildren. Calling pushdownJoin here
// would hand back a *Join with an identical schema and no nearest-match semantics.
func (ps *pushState) pushdownAsOfJoin(a *AsOfJoin, required map[string]struct{}) (Node, bool, error) {
	leftNeed, rightNeed, ok, err := joinNeeds(a.asJoin(), required)
	if err != nil {
		return nil, false, err
	}
	if !ok {
		return a, false, nil
	}
	return ps.pushIntoPair(a, leftNeed, rightNeed)
}

// pushdownMergeSorted prunes both sides, and then CHECKS ITSELF.
//
// MergeSorted.Schema requires its two inputs to be Equal exactly — it interleaves
// rows, so a column present on one side and not the other has no meaning. That makes
// this the one arm where pruning can break a query that worked: push the same set
// into both children and one may prune while the other cannot, because its subtree
// contains a node whose own arm must keep everything. The result is [k,v] against
// [k,v,x], resolution having already succeeded — defect P2's signature.
//
// So the arm re-derives both children's schemas and falls back to the conservative
// descent unless they still agree. Falling back rather than returning the node
// untouched keeps whatever pruning a Project deeper in either subtree had earned.
//
// It validates ITSELF rather than leaning on Optimizer.Verify. Verify was off in the
// golden inventory and in Explain when this was written, so a broken plan would
// have rendered a clean golden file; it is on in both since step 70, but it is still
// off in a plain Collect, where the failure would surface as a KindSchema "the two
// frames have different schemas" — the optimizer desynchronising the user's
// matching frames and then blaming the user.
// pushdownUnion asks every child for the same columns, and makes sure they answer
// with the same columns.
//
// Asking is not enough, and that was O2 (audit.md §3). A child keeps what IT
// needs, not only what it was asked for: a Filter keeps the column its predicate
// reads, and resolveUnion's adaptation Project keeps every expression it has. So
// `l.Concat(l.Filter(v > 15)).Select(k)` narrowed one child to [k] and the other to
// [k, v], and the strict union refused the user's own matching frames — "frame 1
// has 2 columns, frame 0 has 1 … use the diagonal mode". Under the diagonal mode
// it was worse: the union reconciled the mismatch by taking the union of the
// columns, and the physical union raised ErrInternal.
//
// So the target is fixed first, from the union's own schema, and every child whose
// columns come back different is wrapped in a Project selecting exactly the target.
// Only when they disagree: a union whose children already agree — frames with
// identical shapes, the common case — gains no node, and every plan that worked
// before renders as it did. Wrapping rather than falling back to the conservative
// descent keeps each child's own pruning.
//
// An EMPTY target — a parent that reads no column, like GroupBy().Agg(Len()) — asks
// each child for no column, and a scan reads none (step 370), where it asked for the
// first column, since a scan asked for nothing read every one.
func (ps *pushState) pushdownUnion(u *Union, required map[string]struct{}) (Node, bool, error) {
	out, err := u.Schema()
	if err != nil {
		return nil, false, err
	}
	var target []string
	need := make(map[string]struct{}, len(required))
	for _, f := range out.FieldSlice() {
		if _, ok := required[f.Name]; ok {
			target = append(target, f.Name)
			need[f.Name] = struct{}{}
		}
	}
	kids := make([]Node, len(u.Inputs))
	names := make([][]string, len(u.Inputs))
	changed, agree := false, true
	for i, c := range u.Inputs {
		nk, ch, err := ps.pushdown(c, need)
		if err != nil {
			return nil, false, err
		}
		ks, err := nk.Schema()
		if err != nil {
			return nil, false, err
		}
		kids[i], names[i] = nk, ks.Names()
		changed = changed || ch
		agree = agree && slices.Equal(names[i], names[0])
	}
	if !agree {
		for i, k := range kids {
			if slices.Equal(names[i], target) {
				continue
			}
			cols := make([]expr.Node, len(target))
			for j, name := range target {
				cols[j] = &expr.Col{Name: name}
			}
			kids[i] = &Project{Input: k, Exprs: cols}
		}
		changed = true
	}
	if !changed {
		return u, false, nil
	}
	return u.WithChildren(kids), true, nil
}

func (ps *pushState) pushdownMergeSorted(m *MergeSorted, required map[string]struct{}) (Node, bool, error) {
	// The key is read by Schema() whether or not anyone selected it.
	need := make(map[string]struct{}, len(required)+1)
	for n := range required {
		need[n] = struct{}{}
	}
	need[m.Key] = struct{}{}

	out, changed, err := ps.pushIntoPair(m, need, need)
	if err != nil {
		return nil, false, err
	}
	if !changed {
		return m, false, nil
	}

	kids := out.Children()
	ls, lerr := kids[0].Schema()
	rs, rerr := kids[1].Schema()
	if lerr != nil || rerr != nil || !ls.Equal(rs) {
		// Asymmetric. Hand back the ORIGINAL node and let the conservative default
		// descend instead, so a Project below either side still prunes.
		return ps.pushdownConservative(m)
	}
	return out, true, nil
}

// pushdownHStack splits the required set per child by name.
//
// The children own disjoint name sets — HStack.Schema refuses a collision — so the
// split is by membership in each child's schema, the shape pushdownUnnest uses.
// Pruning is sound for the RowIndex argument verbatim: it only REMOVES names, and a
// duplicate-name refusal can only become less likely.
//
// The one subtlety is the height. HStack pairs rows POSITIONALLY, and hstackOp
// derives the output height from its children and errors when they disagree — so a
// child must be read even when no column of it survives. A child of no column
// survives as its rows: a scan of no columns still has its height (step 370), where
// it took its first column for it.
func (ps *pushState) pushdownHStack(h *HStack, required map[string]struct{}) (Node, bool, error) {
	kids := h.Children()
	needs := make([]map[string]struct{}, len(kids))
	for i, c := range kids {
		cs, err := c.Schema()
		if err != nil {
			return nil, false, err
		}
		need := map[string]struct{}{}
		for _, name := range cs.Names() {
			if _, want := required[name]; want {
				need[name] = struct{}{}
			}
		}
		needs[i] = need
	}

	newKids := make([]Node, len(kids))
	anyChanged := false
	for i, c := range kids {
		nk, changed, err := ps.pushdown(c, needs[i])
		if err != nil {
			return nil, false, err
		}
		newKids[i] = nk
		anyChanged = anyChanged || changed
	}
	if !anyChanged {
		return h, false, nil
	}
	return h.WithChildren(newKids), true, nil
}

// pushdownConservative is the default arm's behaviour, callable by name.
//
// pushdownMergeSorted needs it as a fallback, and a second copy of "require
// everything the children can produce, then keep descending" would be a second thing
// to keep in step.
func (ps *pushState) pushdownConservative(n Node) (Node, bool, error) {
	kids := n.Children()
	if len(kids) == 0 {
		return n, false, nil
	}
	newKids := make([]Node, len(kids))
	anyChanged := false
	for i, c := range kids {
		cs, err := c.Schema()
		if err != nil {
			return nil, false, err
		}
		all := make(map[string]struct{}, cs.Len())
		for _, name := range cs.Names() {
			all[name] = struct{}{}
		}
		nk, changed, err := ps.pushdown(c, all)
		if err != nil {
			return nil, false, err
		}
		newKids[i] = nk
		anyChanged = anyChanged || changed
	}
	if !anyChanged {
		return n, false, nil
	}
	return n.WithChildren(newKids), true, nil
}

// columnsRequired is exprs less the columns required does not name, where every
// expression is a column, renamed or not; ok is false where one computes. Such a
// projection has its input's rows whatever it keeps, and raises no error, so
// dropping a column changes nothing but the columns; one is kept where none is
// required, so the rows are still counted. A computed expression may be an
// aggregate, whose presence sets the row count, or may fail, so a projection that
// holds one keeps every expression.
func columnsRequired(exprs []expr.Node, required map[string]struct{}) ([]expr.Node, bool) {
	for _, e := range exprs {
		if a, ok := e.(*expr.Alias); ok {
			e = a.Child
		}
		c, ok := e.(*expr.Col)
		if !ok || c.Name == "*" || strings.HasPrefix(c.Name, "^") && strings.HasSuffix(c.Name, "$") {
			return nil, false
		}
	}
	kept := make([]expr.Node, 0, len(exprs))
	for _, e := range exprs {
		if _, ok := required[expr.OutputName(e)]; ok {
			kept = append(kept, e)
		}
	}
	if len(kept) == 0 && len(exprs) > 0 {
		kept = append(kept, exprs[0])
	}
	return kept, true
}
