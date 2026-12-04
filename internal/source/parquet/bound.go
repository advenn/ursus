package parquet

import (
	"bytes"
	"cmp"
	"encoding/binary"
	"math"

	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/metadata"
	"github.com/apache/arrow-go/v18/parquet/schema"

	"github.com/advenn/ursus/internal/expr"
)

// bound is one endpoint of a column's statistics, or a literal converted to the
// same representation so the two can be compared.
//
// A tagged struct rather than an `any`: comparing two `any` values means a type
// assertion per comparison and an easy way to compare an int64 with a float64 by
// accident, which in a pruner means skipping a row group that matches.
type bound struct {
	kind boundKind
	i    int64
	u    uint64
	f    float64
	b    []byte
}

type boundKind uint8

const (
	boundInt boundKind = iota
	boundUint
	boundFloat
	boundBytes
)

func (a bound) cmp(b bound) int {
	if a.kind != b.kind {
		// Never reached: litBound is asked for a specific kind. Returning "equal"
		// would make everything look like a match, which is the safe direction.
		return 0
	}
	switch a.kind {
	case boundInt:
		return cmp.Compare(a.i, b.i)
	case boundUint:
		return cmp.Compare(a.u, b.u)
	case boundFloat:
		return cmp.Compare(a.f, b.f)
	default:
		return bytes.Compare(a.b, b.b)
	}
}

// statBounds extracts (min, max) from a statistics block.
//
// # Decimals are refused, not compared raw
//
// A DECIMAL of up to 18 digits is stored in an INT32 or an INT64, as Spark, DuckDB and
// Apache Iceberg's writers store one, and its statistics are its unscaled integers:
// 5.00 in a DECIMAL(10, 2) is 500. `d == 5` compares 5.00 with 5, the two meeting at
// a Decimal, and is true; the bounds read as Int32Statistics were [500, 700], 5 was
// outside them, and the group holding 5.00 was skipped (step 560). The literal is not
// scaled to them here: a decimal column has no bounds, as an unsigned one has none.
// A DECIMAL in a FIXED_LEN_BYTE_ARRAY never had any (the default arm below).
//
// # Unsigned columns are refused, not reinterpreted
//
// Parquet stores a UINT_64 in an INT64, and arrow-go hands back Min and Max as
// int64. Reinterpreting them as uint64 is only correct if the writer used unsigned
// sort order, which older writers did not — and a wrong guess makes a range like
// [2^63, 2^63+10] look like [-2^63, -2^63+10], which prunes groups that match.
// Returning "no bounds" costs a read; guessing costs data.
func statBounds(st metadata.TypedStatistics) (lo, hi bound, ok bool) {
	if isUnsigned(st.Descr()) || isDecimal(st.Descr()) {
		return bound{}, bound{}, false
	}

	switch s := st.(type) {
	case *metadata.Int32Statistics:
		return bound{kind: boundInt, i: int64(s.Min())}, bound{kind: boundInt, i: int64(s.Max())}, true
	case *metadata.Int64Statistics:
		return bound{kind: boundInt, i: s.Min()}, bound{kind: boundInt, i: s.Max()}, true
	case *metadata.Float32Statistics:
		lo, hi := float64(s.Min()), float64(s.Max())
		if math.IsNaN(lo) || math.IsNaN(hi) {
			return bound{}, bound{}, false // NaN bounds are not an ordering
		}
		return bound{kind: boundFloat, f: lo}, bound{kind: boundFloat, f: hi}, true
	case *metadata.Float64Statistics:
		if math.IsNaN(s.Min()) || math.IsNaN(s.Max()) {
			return bound{}, bound{}, false
		}
		return bound{kind: boundFloat, f: s.Min()}, bound{kind: boundFloat, f: s.Max()}, true
	case *metadata.ByteArrayStatistics:
		// An EMPTY max is no bound at all. A writer drops a max too long to keep —
		// 4096 bytes by default — and an absent max and a real "" max read back
		// identically, as nil. So a group holding "" and one long string reads
		// back as [min "", max ""], a range that holds only "", and every comparison
		// that excludes "" pruned it (audit.md §5, I4). The min > max check below
		// cannot catch it: "" > "" is false.
		//
		// An empty MIN needs nothing: "" is the least string, so it is a true lower
		// bound whether it was written or dropped. The cost is that a group holding
		// only "" is never pruned.
		if len(s.Max()) == 0 {
			return bound{}, bound{}, false
		}
		return bound{kind: boundBytes, b: s.Min()}, bound{kind: boundBytes, b: s.Max()}, true
	default:
		// Boolean, Int96, FixedLenByteArray (decimals), Float16. Comparing a decimal
		// through its raw big-endian bytes would be wrong for negatives, and the
		// others have no useful literal to compare against yet.
		return bound{}, bound{}, false
	}
}

// pageBounds is a page's (min, max) from its column index (step 561): each the
// PLAIN encoding of a value of the column's physical type, read by statBounds'
// rules: no bounds for an unsigned or a decimal column, a value of the wrong width,
// a NaN, or an empty string maximum.
func pageBounds(min, max []byte, c *schema.Column) (lo, hi bound, ok bool) {
	if c == nil || isUnsigned(c) || isDecimal(c) {
		return bound{}, bound{}, false
	}
	switch c.PhysicalType() {
	case parquet.Types.Int32:
		if len(min) != 4 || len(max) != 4 {
			return bound{}, bound{}, false
		}
		return bound{kind: boundInt, i: int64(int32(binary.LittleEndian.Uint32(min)))},
			bound{kind: boundInt, i: int64(int32(binary.LittleEndian.Uint32(max)))}, true
	case parquet.Types.Int64:
		if len(min) != 8 || len(max) != 8 {
			return bound{}, bound{}, false
		}
		return bound{kind: boundInt, i: int64(binary.LittleEndian.Uint64(min))},
			bound{kind: boundInt, i: int64(binary.LittleEndian.Uint64(max))}, true
	case parquet.Types.Float:
		if len(min) != 4 || len(max) != 4 {
			return bound{}, bound{}, false
		}
		lo := float64(math.Float32frombits(binary.LittleEndian.Uint32(min)))
		hi := float64(math.Float32frombits(binary.LittleEndian.Uint32(max)))
		if math.IsNaN(lo) || math.IsNaN(hi) {
			return bound{}, bound{}, false
		}
		return bound{kind: boundFloat, f: lo}, bound{kind: boundFloat, f: hi}, true
	case parquet.Types.Double:
		if len(min) != 8 || len(max) != 8 {
			return bound{}, bound{}, false
		}
		lo := math.Float64frombits(binary.LittleEndian.Uint64(min))
		hi := math.Float64frombits(binary.LittleEndian.Uint64(max))
		if math.IsNaN(lo) || math.IsNaN(hi) {
			return bound{}, bound{}, false
		}
		return bound{kind: boundFloat, f: lo}, bound{kind: boundFloat, f: hi}, true
	case parquet.Types.ByteArray:
		if len(max) == 0 {
			return bound{}, bound{}, false // as statBounds: an empty maximum is none
		}
		return bound{kind: boundBytes, b: min}, bound{kind: boundBytes, b: max}, true
	}
	return bound{}, bound{}, false
}

// isDecimal reports whether c holds a DECIMAL, by its logical type or, in a file
// older writers wrote, its converted type alone.
func isDecimal(c *schema.Column) bool {
	if c == nil {
		return false
	}
	if _, ok := c.LogicalType().(schema.DecimalLogicalType); ok {
		return true
	}
	return c.ConvertedType() == schema.ConvertedTypes.Decimal
}

func isUnsigned(c *schema.Column) bool {
	if c == nil {
		return false
	}
	lt, ok := c.LogicalType().(schema.IntLogicalType)
	return ok && !lt.IsSigned()
}

// litBound converts a literal to the given representation, reporting false if it
// cannot be compared to bounds of that kind.
//
// Cross-kind comparisons are refused rather than converted. `float_col > 5` puts an
// int literal against float bounds, and converting 5 to 5.0 is exact — but the
// reverse, an int column against a float literal, is not always, and one rule that
// refuses both is easier to be sure of than two rules where one is subtly wrong.
// The cost is a read of a row group the engine's own Filter then handles correctly.
func litBound(l *expr.Lit, kind boundKind) (bound, bool) {
	if l.Value == nil {
		return bound{}, false // a null literal never matches a comparison anyway
	}
	switch v := l.Value.(type) {
	case int64:
		return intLit(v, kind)
	case int32:
		return intLit(int64(v), kind)
	case int16:
		return intLit(int64(v), kind)
	case int8:
		return intLit(int64(v), kind)
	case int:
		return intLit(int64(v), kind)
	case uint64:
		if kind == boundUint {
			return bound{kind: boundUint, u: v}, true
		}
		if kind == boundInt && v <= math.MaxInt64 {
			return bound{kind: boundInt, i: int64(v)}, true
		}
		return bound{}, false
	case float64:
		if kind == boundFloat {
			return bound{kind: boundFloat, f: v}, true
		}
		return bound{}, false
	case float32:
		if kind == boundFloat {
			return bound{kind: boundFloat, f: float64(v)}, true
		}
		return bound{}, false
	case string:
		if kind == boundBytes {
			return bound{kind: boundBytes, b: []byte(v)}, true
		}
		return bound{}, false
	case []byte:
		if kind == boundBytes {
			return bound{kind: boundBytes, b: v}, true
		}
		return bound{}, false
	default:
		return bound{}, false
	}
}

func intLit(v int64, kind boundKind) (bound, bool) {
	switch kind {
	case boundInt:
		return bound{kind: boundInt, i: v}, true
	case boundUint:
		if v < 0 {
			return bound{}, false
		}
		return bound{kind: boundUint, u: uint64(v)}, true
	case boundFloat:
		// Exact for every int64 a float64 can represent; refuse the rest rather
		// than compare a rounded value against a real bound.
		if v > 1<<53 || v < -(1<<53) {
			return bound{}, false
		}
		return bound{kind: boundFloat, f: float64(v)}, true
	default:
		return bound{}, false
	}
}
