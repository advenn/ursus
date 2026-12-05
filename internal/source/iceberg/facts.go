package iceberg

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"math"
	"math/bits"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"

	"github.com/advenn/ursus/internal/expr"
	"github.com/advenn/ursus/internal/source/parquet"
)

// What a data file's manifest entry says of its columns, before the file is opened
// (step 565, I3 of v0.9-scope.md), as parquet.ColumnFacts:
//
//   - its record count, and each column's null count, from null_value_counts;
//   - each column's bounds, from lower_bounds and upper_bounds, in Iceberg's
//     single-value serialization (the spec's appendix D): little-endian integers and
//     floats, a promoted column's older files in the narrower width; strings and
//     binary as bytes, an upper bound truncated upward by its writer. A decimal's and
//     a boolean's bounds are not read;
//   - its partition values, under the transforms of the spec its manifest was written
//     under: identity, a value every row holds; bucket[N], a hash a value must have;
//     truncate[W], a range or a prefix; year, month, day and hour, a range of days or
//     ticks. A null partition value is a column of nulls. A partition field found by
//     no name in the manifest's partition record gives nothing.
//
// The columns are the top-level columns of the schema the scan reads, by field ID, so
// a renamed column's facts are its new name's and a dropped one's are not read; a
// column the file lacks has none, and is read.

// tableCol is a top-level column of the scan's schema.
type tableCol struct {
	name string
	prim string // its Iceberg primitive type; "" for a struct, list or map
}

// columnsOf is schema s's top-level columns by field ID.
func columnsOf(s *Schema) map[int32]tableCol {
	out := make(map[int32]tableCol, len(s.Fields))
	for _, f := range s.Fields {
		var prim string
		if json.Unmarshal(f.Type, &prim) != nil {
			prim = ""
		}
		out[f.ID] = tableCol{name: f.Name, prim: prim}
	}
	return out
}

// factsOf is the facts of data file i of a manifest, df its data_file column.
func factsOf(df *array.Struct, i int, cols map[int32]tableCol, spec []PartitionField) map[string]parquet.ColumnFacts {
	rows := int64(-1)
	if v, ok := ordinal(field(df, "record_count"), i); ok && v >= 0 {
		rows = v
	}
	nulls := intMap(field(df, "null_value_counts"), i)
	lower, upper := bytesMap(field(df, "lower_bounds"), i), bytesMap(field(df, "upper_bounds"), i)
	facts := make(map[string]parquet.ColumnFacts, len(cols))
	for id, c := range cols {
		if c.prim == "" {
			continue
		}
		f := parquet.ColumnFacts{Nulls: -1, Rows: rows}
		if n, ok := nulls[id]; ok && n >= 0 && (rows < 0 || n <= rows) {
			f.Nulls = n
		}
		if lo, ok := boundOf(c.prim, lower[id]); ok {
			if hi, ok := boundOf(c.prim, upper[id]); ok {
				f.Lower, f.Upper = lo, hi
			}
		}
		facts[c.name] = f
	}
	part, _ := field(df, "partition").(*array.Struct)
	if part == nil {
		return facts
	}
	for _, pf := range spec {
		c, ok := cols[pf.SourceID]
		if !ok || c.prim == "" {
			continue
		}
		if a := field(part, pf.Name); a != nil {
			facts[c.name] = partitionFacts(facts[c.name], c.prim, pf.Transform, a, i)
		}
	}
	return facts
}

// boundOf is b, a bound in Iceberg's single-value serialization, as a value of
// ColumnFacts for a column of Iceberg type prim; ok is false for no bound, a width
// the type has not, a NaN, and a type whose bounds are not read.
func boundOf(prim string, b []byte) (any, bool) {
	if b == nil {
		return nil, false
	}
	switch prim {
	case "int", "date":
		if len(b) == 4 {
			return int64(int32(binary.LittleEndian.Uint32(b))), true
		}
	case "long":
		switch len(b) {
		case 8:
			return int64(binary.LittleEndian.Uint64(b)), true
		case 4: // a file written before the column was promoted from int
			return int64(int32(binary.LittleEndian.Uint32(b))), true
		}
	case "time", "timestamp", "timestamptz", "timestamp_ns", "timestamptz_ns":
		if len(b) == 8 {
			return int64(binary.LittleEndian.Uint64(b)), true
		}
	case "float", "double":
		var f float64
		switch {
		case len(b) == 4:
			f = float64(math.Float32frombits(binary.LittleEndian.Uint32(b)))
		case len(b) == 8 && prim == "double":
			f = math.Float64frombits(binary.LittleEndian.Uint64(b))
		default:
			return nil, false
		}
		if math.IsNaN(f) {
			return nil, false
		}
		return f, true
	case "string", "binary", "uuid":
		return bytes.Clone(b), true
	default:
		if strings.HasPrefix(prim, "fixed[") {
			return bytes.Clone(b), true
		}
	}
	return nil, false
}

// partitionFacts is f narrowed by row i of a, a file's partition value of a field of
// the given transform of a column of Iceberg type prim.
func partitionFacts(f parquet.ColumnFacts, prim, transform string, a arrow.Array, i int) parquet.ColumnFacts {
	kind, n := parseTransform(transform)
	if kind == "" {
		return f // void, or a transform not read
	}
	if a.IsNull(i) {
		// Each transform read is null where its source is, and only there.
		if f.Rows >= 0 {
			f.Nulls = f.Rows
		}
		return f
	}
	switch kind {
	case "identity":
		v, ok := scalar(a, i, prim)
		if !ok {
			return f
		}
		f.Nulls = 0
		f.Lower, f.Upper = v, v
	case "bucket":
		b, ok := ordinal(a, i)
		if !ok || n <= 0 {
			return f
		}
		f.Nulls = 0
		prev := f.MayEqual
		f.MayEqual = func(lit *expr.Lit) bool {
			if prev != nil && !prev(lit) {
				return false
			}
			h, ok := hashLit(prim, lit)
			return !ok || int64((h&math.MaxInt32)%uint32(n)) == b
		}
	case "truncate":
		v, ok := scalar(a, i, prim)
		if !ok || n <= 0 {
			return f
		}
		f.Nulls = 0
		switch p := v.(type) {
		case int64:
			if p <= math.MaxInt64-int64(n)+1 {
				f = narrow(f, p, p+int64(n)-1)
			}
		case []byte:
			// A value shorter than the width is its own truncation; a longer one has
			// the partition value as its prefix, and is below the prefix's successor.
			short := len(p) < n
			if prim == "string" {
				short = utf8.RuneCount(p) < n
			}
			if short {
				f = narrow(f, p, p)
			} else if hi, ok := successor(p); ok {
				f = narrow(f, p, hi)
			}
		}
	case "year", "month", "day", "hour":
		o, ok := ordinal(a, i)
		if !ok {
			return f
		}
		if lo, hi, ok := timeRange(kind, o, prim); ok {
			f.Nulls = 0
			f = narrow(f, lo, hi)
		}
	}
	return f
}

// parseTransform is a transform's name and its parameter: "bucket[16]" is bucket
// and 16. kind is "" for void and for a transform not read.
func parseTransform(t string) (kind string, n int) {
	for _, k := range []string{"bucket", "truncate"} {
		if strings.HasPrefix(t, k+"[") && strings.HasSuffix(t, "]") {
			v, err := strconv.Atoi(t[len(k)+1 : len(t)-1])
			if err != nil || v <= 0 {
				return "", 0
			}
			return k, v
		}
	}
	switch t {
	case "identity", "year", "month", "day", "hour":
		return t, 0
	}
	return "", 0
}

// timeRange is the range, in the ticks of a column of Iceberg type prim, of the
// values whose transform kind is ordinal o: years, months, days or hours from the
// Unix epoch. ok is false where prim is not temporal, the transform does not apply
// to it, or the range overflows its ticks.
func timeRange(kind string, o int64, prim string) (lo, hi int64, ok bool) {
	if o < -1_000_000 || o > 1_000_000*24 {
		return 0, 0, false // beyond any year a tick holds
	}
	var start, end time.Time
	switch kind {
	case "year":
		start = time.Date(1970+int(o), 1, 1, 0, 0, 0, 0, time.UTC)
		end = start.AddDate(1, 0, 0)
	case "month":
		start = time.Date(1970, time.Month(1+o), 1, 0, 0, 0, 0, time.UTC)
		end = start.AddDate(0, 1, 0)
	case "day":
		start = time.Unix(o*86_400, 0).UTC()
		end = start.AddDate(0, 0, 1)
	case "hour":
		if prim == "date" {
			return 0, 0, false
		}
		start = time.Unix(o*3_600, 0).UTC()
		end = start.Add(time.Hour)
	}
	var per int64 // ticks a second
	switch prim {
	case "date":
		return start.Unix() / 86_400, end.Unix()/86_400 - 1, true
	case "timestamp", "timestamptz":
		per = 1_000_000
	case "timestamp_ns", "timestamptz_ns":
		per = 1_000_000_000
	default:
		return 0, 0, false
	}
	s, e := start.Unix(), end.Unix()
	if s < math.MinInt64/per || e > math.MaxInt64/per {
		return 0, 0, false
	}
	return s * per, e*per - 1, true
}

// narrow is f with bounds lo and hi, intersected with those it has where they are of
// one kind: each holds of every value, so the tighter of each does.
func narrow(f parquet.ColumnFacts, lo, hi any) parquet.ColumnFacts {
	switch l := lo.(type) {
	case int64:
		h := hi.(int64)
		if fl, ok := f.Lower.(int64); ok {
			if fh, ok := f.Upper.(int64); ok {
				l, h = max(l, fl), min(h, fh)
			}
		}
		f.Lower, f.Upper = l, h
	case []byte:
		h := hi.([]byte)
		if fl, ok := f.Lower.([]byte); ok {
			if fh, ok := f.Upper.([]byte); ok {
				if bytes.Compare(fl, l) > 0 {
					l = fl
				}
				if bytes.Compare(fh, h) < 0 {
					h = fh
				}
			}
		}
		f.Lower, f.Upper = l, h
	}
	return f
}

// successor is the least byte string above every string with prefix p; ok is false
// where p is empty or all 0xFF bytes, which none is above.
func successor(p []byte) ([]byte, bool) {
	for i := len(p) - 1; i >= 0; i-- {
		if p[i] < 0xFF {
			out := bytes.Clone(p[:i+1])
			out[i]++
			return out, true
		}
	}
	return nil, false
}

// scalar is row i of a, a partition value, as a value of ColumnFacts for a column of
// Iceberg type prim; ok is false for a type it does not read, a timestamp of another
// unit than the column's, and a NaN.
func scalar(a arrow.Array, i int, prim string) (any, bool) {
	switch c := a.(type) {
	case *array.Int32:
		if prim == "int" || prim == "long" || prim == "date" {
			return int64(c.Value(i)), true
		}
	case *array.Int64:
		switch prim {
		case "long", "time", "timestamp", "timestamptz", "timestamp_ns", "timestamptz_ns":
			return c.Value(i), true
		}
	case *array.Date32:
		if prim == "date" {
			return int64(c.Value(i)), true
		}
	case *array.Time64:
		if prim == "time" && c.DataType().(*arrow.Time64Type).Unit == arrow.Microsecond {
			return int64(c.Value(i)), true
		}
	case *array.Timestamp:
		u := c.DataType().(*arrow.TimestampType).Unit
		micros := prim == "timestamp" || prim == "timestamptz"
		nanos := prim == "timestamp_ns" || prim == "timestamptz_ns"
		if (micros && u == arrow.Microsecond) || (nanos && u == arrow.Nanosecond) {
			return int64(c.Value(i)), true
		}
	case *array.Float32:
		if f := float64(c.Value(i)); (prim == "float" || prim == "double") && !math.IsNaN(f) {
			return f, true
		}
	case *array.Float64:
		if f := c.Value(i); prim == "double" && !math.IsNaN(f) {
			return f, true
		}
	case *array.String:
		if prim == "string" {
			return []byte(c.Value(i)), true
		}
	case *array.LargeString:
		if prim == "string" {
			return []byte(c.Value(i)), true
		}
	case *array.Binary:
		if prim == "binary" || prim == "uuid" || strings.HasPrefix(prim, "fixed[") {
			return bytes.Clone(c.Value(i)), true
		}
	case *array.FixedSizeBinary:
		if prim == "binary" || prim == "uuid" || strings.HasPrefix(prim, "fixed[") {
			return bytes.Clone(c.Value(i)), true
		}
	}
	return nil, false
}

// ordinal is row i of an integer or date column, ok false where it is absent, null
// or of another type.
func ordinal(a arrow.Array, i int) (int64, bool) {
	if a == nil || a.IsNull(i) {
		return 0, false
	}
	switch c := a.(type) {
	case *array.Int32:
		return int64(c.Value(i)), true
	case *array.Int64:
		return c.Value(i), true
	case *array.Date32:
		return int64(c.Value(i)), true
	}
	return 0, false
}

// listLike is a list or a map, as arrow-go reads Iceberg's int-keyed maps: arrays of
// key and value records.
type listLike interface {
	arrow.Array
	ListValues() arrow.Array
	ValueOffsets(i int) (start, end int64)
}

// entries is row i of a, a map of int keys, as its keys and values; ok is false
// where it is not one.
func entries(a arrow.Array, i int) (keys, vals arrow.Array, start, end int64, ok bool) {
	l, isList := a.(listLike)
	if !isList || l.IsNull(i) {
		return nil, nil, 0, 0, false
	}
	st, isStruct := l.ListValues().(*array.Struct)
	if !isStruct {
		return nil, nil, 0, 0, false
	}
	keys, vals = field(st, "key"), field(st, "value")
	if keys == nil || vals == nil {
		return nil, nil, 0, 0, false
	}
	start, end = l.ValueOffsets(i)
	if start < 0 || end < start || end > int64(st.Len()) {
		return nil, nil, 0, 0, false
	}
	return keys, vals, start, end, true
}

// intMap is row i of a map of int keys to long counts.
func intMap(a arrow.Array, i int) map[int32]int64 {
	keys, vals, start, end, ok := entries(a, i)
	if !ok {
		return nil
	}
	out := make(map[int32]int64, end-start)
	for j := int(start); j < int(end); j++ {
		k, okk := ordinal(keys, j)
		v, okv := ordinal(vals, j)
		if okk && okv && k >= math.MinInt32 && k <= math.MaxInt32 {
			out[int32(k)] = v
		}
	}
	return out
}

// bytesMap is row i of a map of int keys to binary bounds.
func bytesMap(a arrow.Array, i int) map[int32][]byte {
	keys, vals, start, end, ok := entries(a, i)
	if !ok {
		return nil
	}
	bin, isBin := vals.(*array.Binary)
	if !isBin {
		return nil
	}
	out := make(map[int32][]byte, end-start)
	for j := int(start); j < int(end); j++ {
		k, okk := ordinal(keys, j)
		if okk && !bin.IsNull(j) && k >= math.MinInt32 && k <= math.MaxInt32 {
			out[int32(k)] = bin.Value(j) // boundOf copies what it keeps
		}
	}
	return out
}

// hashLit is Iceberg's bucket hash (the spec's appendix B) of lit, a value of a
// column of Iceberg type prim: Murmur3's x86 32-bit hash of an integer, date, time
// or microsecond timestamp as an 8-byte little-endian long, of a string's UTF-8
// bytes, of binary's bytes. ok is false for a literal of another kind, and for the
// types whose hash is not computed (decimal, nanosecond timestamps): their buckets
// rule nothing out.
func hashLit(prim string, lit *expr.Lit) (uint32, bool) {
	switch prim {
	case "int", "long", "date", "time", "timestamp", "timestamptz":
		v, ok := litInt(lit.Value)
		if !ok {
			return 0, false
		}
		var b [8]byte
		binary.LittleEndian.PutUint64(b[:], uint64(v))
		return murmur3(b[:]), true
	case "string":
		if s, ok := lit.Value.(string); ok {
			return murmur3([]byte(s)), true
		}
	case "binary", "uuid":
		if b, ok := lit.Value.([]byte); ok {
			return murmur3(b), true
		}
	default:
		if b, ok := lit.Value.([]byte); ok && strings.HasPrefix(prim, "fixed[") {
			return murmur3(b), true
		}
	}
	return 0, false
}

// litInt is an integer literal's value; ok is false for any other, and for a
// uint64 past int64.
func litInt(v any) (int64, bool) {
	switch x := v.(type) {
	case int64:
		return x, true
	case int32:
		return int64(x), true
	case int16:
		return int64(x), true
	case int8:
		return int64(x), true
	case int:
		return int64(x), true
	case uint8:
		return int64(x), true
	case uint16:
		return int64(x), true
	case uint32:
		return int64(x), true
	case uint64:
		if x <= math.MaxInt64 {
			return int64(x), true
		}
	}
	return 0, false
}

// murmur3 is MurmurHash3's x86 32-bit hash of b, seed 0, as Iceberg's buckets use it.
func murmur3(b []byte) uint32 {
	const c1, c2 = 0xcc9e2d51, 0x1b873593
	var h uint32
	n := len(b)
	for len(b) >= 4 {
		k := binary.LittleEndian.Uint32(b)
		k *= c1
		k = bits.RotateLeft32(k, 15)
		k *= c2
		h ^= k
		h = bits.RotateLeft32(h, 13)
		h = h*5 + 0xe6546b64
		b = b[4:]
	}
	var k uint32
	switch len(b) {
	case 3:
		k ^= uint32(b[2]) << 16
		fallthrough
	case 2:
		k ^= uint32(b[1]) << 8
		fallthrough
	case 1:
		k ^= uint32(b[0])
		k *= c1
		k = bits.RotateLeft32(k, 15)
		k *= c2
		h ^= k
	}
	h ^= uint32(n)
	h ^= h >> 16
	h *= 0x85ebca6b
	h ^= h >> 13
	h *= 0xc2b2ae35
	h ^= h >> 16
	return h
}
