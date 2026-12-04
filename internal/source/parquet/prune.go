package parquet

import (
	"strings"

	"github.com/apache/arrow-go/v18/parquet/metadata"

	"github.com/advenn/ursus/dtype"
	"github.com/advenn/ursus/internal/expr"
	"github.com/advenn/ursus/internal/uerr"
)

// Row-group pruning: the one part of this package that can change which rows come
// back, and therefore the one that is written to be conservative in a single
// direction.
//
// # The rule
//
// Every function here answers "could this row group contain a matching row?" and
// is allowed to answer YES when the truth is no. It is never allowed to answer NO
// when the truth is yes. A wrong YES costs a wasted read; a wrong NO silently
// deletes data.
//
// That asymmetry is why every unknown — a missing statistic, an unfamiliar
// expression node, a type the comparison does not handle — returns "maybe".
//
// # Three ways a file's statistics will mislead a naive pruner
//
// All three are reachable with files ursus itself writes.
//
//  1. Statistics().NumValues() is the NON-NULL count, not the row count
//     (metadata/column_chunk.go computes nvalues = NumValues - NullCount). So the
//     obvious "the group is all nulls if NullCount == NumValues" is ALWAYS FALSE,
//     and it would silently never prune. The correct comparison is against the
//     column chunk's NumValues, which is the row count.
//
//  2. HasMinMax() is an OR over two independently-droppable fields.
//     ApplyStatSizeLimits clears Max on its own when it exceeds MaxStatsSize
//     (4096 by default), and the read path sets hasMinMax = IsSetMax() ||
//     IsSetMin(). A column with one 5 KB string therefore reads back as
//     HasMinMax() == true with Max == "". A pruner that trusts that would decide
//     `col > "z"` cannot match and skip a group that is full of matches.
//
//     This comment used to say the defence was the min > max check below. It is
//     not, whenever the min is ALSO "": "" > "" is false, so a group holding ""
//     and one long string read as a range holding only "" (audit.md §5, I4). The
//     defence is statBounds: an empty string max is no bound at all.
//
//  3. Statistics are optional. A file written without them has no min or max at
//     all, and every group must be read.
//
// # And two ways the values themselves mislead it
//
//  4. NaN is left out of a float's min and max, and NaN != v is true, so a
//     group can hold a row matching != that its bounds say it cannot. See the Ne
//     arm below (I3).
//
//  5. A NESTED column has no statistics of its own, only its leaves' — a
//     struct's fields, a list's elements — and none of them states whether the
//     column itself is null. Nested columns are never pruned (I5).
//
// # And two that only some writers' files reach (step 179, audit row I23)
//
//  6. HasNullCount() is true for every statistic read from a file, and an absent
//     null_count reads as 0, so a file written without one reads as having no
//     nulls, and IsNull would skip groups that hold them.
//  7. A one-sided integer or float min or max reads its absent side as 0.
//
// Nothing in the statistics as read tells either from the real thing. So the pruner
// trusts a null count, and a number's bounds, only in a file whose writer always
// writes them (knownWriter, from the footer's created_by). A file from any other
// writer is read whole wherever either would decide.

// knownWriters are the writers whose statistics always carry a null count and, when
// they carry bounds, both: Arrow's C++, Go and Rust writers, pyarrow among them;
// parquet-mr, which Spark and Hive write with; DuckDB; and Polars. The three the
// bench's environment can run were read back with pyarrow (step 179), and so are
// ursus's own files, written by arrow-go as "parquet-go version …".
var knownWriters = []string{"parquet-cpp", "parquet-go", "parquet-mr", "parquet-rs", "duckdb", "polars"}

// knownWriter reports whether a footer's created_by names one of knownWriters.
func knownWriter(createdBy string) bool {
	s := strings.ToLower(strings.TrimSpace(createdBy))
	for _, w := range knownWriters {
		if strings.HasPrefix(s, w) {
			return true
		}
	}
	return false
}

// prunable reports whether the pruner understands this conjunct at all. It runs at
// PLAN time, to decide what to classify Inexact, and must agree with what
// evalPredicate actually does — a conjunct claimed and then ignored is only a
// wasted Filter, but a conjunct ignored here and used there would be a lie.
//
// Only FLAT columns are prunable. A struct or a list has no statistics of its
// own, only its leaves', and no leaf says whether the column itself is null: a
// struct's first field can be null in every row of a group of present structs,
// and a list's element leaf counts an empty list as a null. Both pruned IsNotNull
// groups that held matches (audit.md §5, I5).
func prunable(e expr.Node, s *dtype.Schema) bool {
	switch t := e.(type) {
	case *expr.Binary:
		switch t.Op {
		case expr.OpAnd, expr.OpOr:
			return prunable(t.L, s) && prunable(t.R, s)
		case expr.OpEq, expr.OpNe, expr.OpLt, expr.OpLe, expr.OpGt, expr.OpGe:
			name, lit, ok := colAndLit(t)
			return ok && flat(s, name) && sameTicks(s, name, lit)
		}
	case *expr.Unary:
		if t.Op == expr.OpIsNull || t.Op == expr.OpIsNotNull {
			c, ok := t.Child.(*expr.Col)
			return ok && flat(s, c.Name)
		}
	case *expr.Call:
		name, lits, ok := isInLits(t)
		if !ok || !flat(s, name) || !exactMembers(s.Field(s.IndexOf(name)).Type) {
			return false
		}
		for _, l := range lits {
			if !sameTicks(s, name, l) {
				return false
			}
		}
		return true
	}
	return false
}

// exactMembers reports whether is_in on a column of type dt matches exactly the
// values == matches, so a group's bounds rule out its values as they rule out an
// equality's: integers, strings and binary. is_in decides membership by the encoding
// group_by uses, where a NaN finds a NaN, which a float's bounds, NaN left out of
// them, cannot show; a temporal literal carries no ticks litBound reads.
func exactMembers(dt dtype.DataType) bool {
	switch dt.ID() {
	case dtype.TypeInt8, dtype.TypeInt16, dtype.TypeInt32, dtype.TypeInt64,
		dtype.TypeUint8, dtype.TypeUint16, dtype.TypeUint32, dtype.TypeUint64,
		dtype.TypeString, dtype.TypeCategorical, dtype.TypeBinary:
		return true
	}
	return false
}

// isInLits matches `col.is_in(v1, v2, ...)` of literal values (step 559), returning
// the column's name and the values that are not null: a null among them matches no
// row, as is_in compares with nulls_equal=False. ok is false for any other call, for
// a List among the values, and where every value is null.
func isInLits(c *expr.Call) (name string, lits []*expr.Lit, ok bool) {
	if c.Fn != expr.FnIsIn || len(c.Args) < 2 {
		return "", nil, false
	}
	col, isCol := c.Args[0].(*expr.Col)
	if !isCol {
		return "", nil, false
	}
	for _, a := range c.Args[1:] {
		l, isLit := a.(*expr.Lit)
		if !isLit || l.DT.IsNested() {
			return "", nil, false
		}
		if l.Value != nil {
			lits = append(lits, l)
		}
	}
	return col.Name, lits, len(lits) > 0
}

// sameTicks reports whether a temporal literal's ticks can be compared with the
// column's statistics as they are: only when its dtype is the column's, unit and
// zone included. A Datetime in microseconds against one in milliseconds holds a
// thousand times the column's ticks. The evaluator casts one side to the other;
// the pruner compares raw numbers, and would skip groups that match (step 142).
// A literal that is not temporal, against a column that is not, is unchanged.
func sameTicks(s *dtype.Schema, name string, lit *expr.Lit) bool {
	col := s.Field(s.IndexOf(name)).Type
	if !lit.DT.IsTemporal() && !col.IsTemporal() {
		return true
	}
	return lit.DT == col
}

// flat reports whether name is a column of s that is not nested.
func flat(s *dtype.Schema, name string) bool {
	i := s.IndexOf(name)
	return i >= 0 && !s.Field(i).Type.IsNested()
}

// leafOf resolves a column NAME to the index of its one leaf in the file being
// read, or reports that it has no single leaf whose statistics describe it.
//
// By name, and per file, because a column's leaf index is neither its position in
// the schema nor the same in every file. A struct or list before it adds leaves:
// in {st: struct<a, b>, c}, c is field 1 and leaf 2, and reading leaf 1 took st.b's
// statistics for c (audit.md §5, I2).
type leafOf func(name string) (leaf int, ok bool)

// colAndLit matches `col OP literal` or `literal OP col`, returning the column's
// name and the literal.
func colAndLit(b *expr.Binary) (name string, lit *expr.Lit, ok bool) {
	if c, isCol := b.L.(*expr.Col); isCol {
		if l, isLit := b.R.(*expr.Lit); isLit {
			return c.Name, l, true
		}
	}
	if c, isCol := b.R.(*expr.Col); isCol {
		if l, isLit := b.L.(*expr.Lit); isLit {
			return c.Name, l, true
		}
	}
	return "", nil, false
}

// flipped returns the operator with its operands swapped, so `5 < col` can be
// evaluated as `col > 5`.
func flipped(op expr.BinaryOp) expr.BinaryOp {
	switch op {
	case expr.OpLt:
		return expr.OpGt
	case expr.OpLe:
		return expr.OpGe
	case expr.OpGt:
		return expr.OpLt
	case expr.OpGe:
		return expr.OpLe
	default:
		return op // Eq and Ne are symmetric
	}
}

// groupChecks are what a row group holds beside its statistics: its bloom filters
// (step 559) and its column indexes (step 561), each nil where not asked.
type groupChecks struct {
	bloom bloomCheck
	pages pageCheck
}

// canSkipRowGroup reports whether every row of the group provably fails at least
// one conjunct.
func canSkipRowGroup(rg *metadata.RowGroupMetaData, leaf leafOf, preds []expr.Node, full bool,
	chk groupChecks) (bool, error) {
	for _, p := range preds {
		may, err := mayMatch(rg, leaf, p, full, chk)
		if err != nil {
			return false, err
		}
		if !may {
			// Conjuncts are ANDed, so one impossible conjunct rules out the group.
			return true, nil
		}
	}
	return false, nil
}

// mayMatch reports whether any row of the group could satisfy e. "true" means
// maybe; only "false" is a claim, and it must be provable.
func mayMatch(rg *metadata.RowGroupMetaData, leaf leafOf, e expr.Node, full bool, chk groupChecks) (bool, error) {
	switch t := e.(type) {
	case *expr.Binary:
		switch t.Op {
		case expr.OpAnd:
			l, err := mayMatch(rg, leaf, t.L, full, chk)
			if err != nil || !l {
				return false, err
			}
			return mayMatch(rg, leaf, t.R, full, chk)

		case expr.OpOr:
			l, err := mayMatch(rg, leaf, t.L, full, chk)
			if err != nil {
				return false, err
			}
			if l {
				return true, nil
			}
			return mayMatch(rg, leaf, t.R, full, chk)

		case expr.OpEq, expr.OpNe, expr.OpLt, expr.OpLe, expr.OpGt, expr.OpGe:
			name, lit, ok := colAndLit(t)
			if !ok {
				return true, nil
			}
			col, ok := leaf(name)
			if !ok {
				return true, nil
			}
			op := t.Op
			if _, isCol := t.L.(*expr.Col); !isCol {
				op = flipped(op)
			}
			may, err := mayCompare(rg, col, op, lit, full, chk)
			if err != nil || !may || op != expr.OpEq || chk.bloom == nil {
				return may, err
			}
			// Inside the statistics' range: the bloom filter may still rule it out.
			return chk.bloom(name, col, []*expr.Lit{lit})
		}

	case *expr.Call:
		// is_in matches where == matches one of its values (step 559): the group may
		// hold a match where the statistics, and then the bloom filter, allow one.
		name, lits, ok := isInLits(t)
		if !ok {
			return true, nil
		}
		col, ok := leaf(name)
		if !ok {
			return true, nil
		}
		var inRange []*expr.Lit
		for _, l := range lits {
			may, err := mayCompare(rg, col, expr.OpEq, l, full, chk)
			if err != nil {
				return false, err
			}
			if may {
				inRange = append(inRange, l)
			}
		}
		if len(inRange) == 0 {
			return false, nil
		}
		if chk.bloom == nil {
			return true, nil
		}
		return chk.bloom(name, col, inRange)

	case *expr.Unary:
		c, ok := t.Child.(*expr.Col)
		if !ok {
			return true, nil
		}
		col, ok := leaf(c.Name)
		if !ok {
			return true, nil
		}
		switch t.Op {
		case expr.OpIsNull:
			return mayHaveNull(rg, col, full)
		case expr.OpIsNotNull:
			return mayHaveValue(rg, col)
		}
	}
	// An expression this pruner does not model. Read the group.
	return true, nil
}

// mayCompare reports whether `column op lit` could hold for a row of the chunk at
// col: by its statistics, and where they allow it, by its pages' (step 561).
func mayCompare(rg *metadata.RowGroupMetaData, col int, op expr.BinaryOp, lit *expr.Lit, full bool,
	chk groupChecks) (bool, error) {
	may, err := compareToStats(rg, col, op, lit, full)
	if err != nil || !may || chk.pages == nil {
		return may, err
	}
	return chk.pages(col, op, lit)
}

// statsFor returns the statistics for a column chunk, or nil if there are none to
// trust.
func statsFor(rg *metadata.RowGroupMetaData, col int) (metadata.TypedStatistics, *metadata.ColumnChunkMetaData, error) {
	// An index past the last column has no chunk to ask ColumnChunk for, and a pruner
	// with a wrong mapping would ask. No statistics is the safe answer.
	if col < 0 || col >= rg.NumColumns() {
		return nil, nil, nil
	}
	cc, err := rg.ColumnChunk(col)
	if err != nil {
		return nil, nil, uerr.Wrap(err, uerr.KindIO, "scan_parquet",
			"reading column chunk metadata")
	}
	set, err := cc.StatsSet()
	if err != nil || !set {
		return nil, cc, nil
	}
	st, err := cc.Statistics()
	if err != nil {
		return nil, cc, nil // unreadable statistics are absent statistics
	}
	return st, cc, nil
}

// mayHaveNull reports whether the group could contain a null in this column.
//
// Only a known writer's null count is read: another's may be absent, and so 0.
func mayHaveNull(rg *metadata.RowGroupMetaData, col int, full bool) (bool, error) {
	st, _, err := statsFor(rg, col)
	if err != nil {
		return false, err
	}
	if st == nil || !st.HasNullCount() || !full {
		return true, nil
	}
	return st.NullCount() > 0, nil
}

// mayHaveValue reports whether the group could contain a non-null in this column.
//
// Note what is NOT written here: `st.NullCount() == st.NumValues()`. Statistics'
// NumValues is the NON-NULL count, so that comparison is true only when both are
// zero and would never prune anything. The row count lives on the column chunk.
func mayHaveValue(rg *metadata.RowGroupMetaData, col int) (bool, error) {
	st, cc, err := statsFor(rg, col)
	if err != nil {
		return false, err
	}
	if st == nil || !st.HasNullCount() || cc == nil {
		return true, nil
	}
	return st.NullCount() < cc.NumValues(), nil
}

// compareToStats decides whether `column op literal` could hold for some row.
//
// A null never satisfies a comparison, so a group whose column is entirely null
// can be skipped regardless of the bounds — which is worth doing separately
// because such a group typically has no min or max at all.
func compareToStats(rg *metadata.RowGroupMetaData, col int, op expr.BinaryOp, lit *expr.Lit, full bool) (bool, error) {
	st, cc, err := statsFor(rg, col)
	if err != nil {
		return false, err
	}
	if st == nil {
		return true, nil
	}
	if cc != nil && st.HasNullCount() && st.NullCount() == cc.NumValues() && cc.NumValues() > 0 {
		return false, nil // every row is null; no comparison can be true
	}
	if !st.HasMinMax() {
		return true, nil
	}

	lo, hi, ok := statBounds(st)
	if !ok {
		return true, nil // a type this pruner does not compare
	}
	// Another writer's number may have one bound, the other read as 0.
	if !full && (lo.kind == boundInt || lo.kind == boundUint || lo.kind == boundFloat) {
		return true, nil
	}
	return boundsAllow(lo, hi, op, lit), nil
}

// boundsAllow reports whether `column op lit` could hold for some value in [lo, hi],
// a chunk's bounds or a page's (step 561).
func boundsAllow(lo, hi bound, op expr.BinaryOp, lit *expr.Lit) bool {
	// The sanity check for statistics with one bound dropped and HasMinMax still true.
	// If min > max the pair is not a range, so it tells us nothing.
	if lo.cmp(hi) > 0 {
		return true
	}

	v, ok := litBound(lit, lo.kind)
	if !ok {
		return true
	}

	switch op {
	case expr.OpEq:
		return lo.cmp(v) <= 0 && v.cmp(hi) <= 0
	case expr.OpNe:
		// Only prunable when every value is the same one the predicate excludes —
		// which a float's statistics cannot show. Writers leave NaN out of min and
		// max, and NaN != v is TRUE, so a group of 1s and NaNs reads as [1, 1] and
		// still holds rows that match (audit.md §5, I3). Ne is the only arm NaN can
		// defeat: it makes every other comparison false, so their pruning is sound.
		if lo.kind == boundFloat {
			return true
		}
		return !(lo.cmp(hi) == 0 && lo.cmp(v) == 0)
	case expr.OpLt:
		return lo.cmp(v) < 0
	case expr.OpLe:
		return lo.cmp(v) <= 0
	case expr.OpGt:
		return hi.cmp(v) > 0
	case expr.OpGe:
		return hi.cmp(v) >= 0
	}
	return true
}
