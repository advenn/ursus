package parquet

// Step 559, P4 of context_files/v0.9-scope.md: bloom filters as the pruner reads
// them. TestBloomAgreesWithArrowGo holds ursus's reading of each filter of a file its
// writer wrote, a value asked as a literal of each Go type that holds it, to
// arrow-go's own reading of the same filter, a Go oracle; TestBloomRefusesCrafted
// Filters holds the filters ursus does not read; FuzzBloomFilter reads any bytes.

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"math"
	"math/rand/v2"
	"testing"

	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/compress"
	"github.com/apache/arrow-go/v18/parquet/file"
	"github.com/apache/arrow-go/v18/parquet/metadata"
	"github.com/cespare/xxhash/v2"

	"github.com/advenn/ursus/dtype"
	"github.com/advenn/ursus/internal/bitmap"
	"github.com/advenn/ursus/internal/data"
	"github.com/advenn/ursus/internal/expr"
)

// bloomColumns are the columns bloomFile writes a filter of, by type.
var bloomColumns = []struct {
	name string
	dt   dtype.DataType
}{
	{"i64", dtype.Int64}, {"i32", dtype.Int32}, {"i8", dtype.Int8}, {"u32", dtype.Uint32},
	{"u64", dtype.Uint64}, {"s", dtype.String}, {"b", dtype.Binary},
}

// bloomValue is row j's value of a column of type dt, drawn from rng: integers over
// their type's whole range and a narrow band of it, so a filter holds both, and
// strings and binary of up to 12 bytes.
func bloomValue(rng *rand.Rand, dt dtype.DataType) any {
	band := rng.IntN(2) == 0
	switch dt.ID() {
	case dtype.TypeInt64:
		if band {
			return int64(rng.IntN(4000) - 2000)
		}
		return int64(rng.Uint64())
	case dtype.TypeInt32:
		if band {
			return int32(rng.IntN(4000) - 2000)
		}
		return int32(rng.Uint32())
	case dtype.TypeInt8:
		return int8(rng.Uint32())
	case dtype.TypeUint32:
		if band {
			return uint32(rng.IntN(4000))
		}
		return rng.Uint32()
	case dtype.TypeUint64:
		if band {
			return uint64(rng.IntN(4000))
		}
		return rng.Uint64()
	}
	b := make([]byte, rng.IntN(13))
	for i := range b {
		b[i] = byte('a' + rng.IntN(26))
	}
	if dt.ID() == dtype.TypeString {
		return string(b)
	}
	return b
}

// bloomColumn is a column of rows values, one in nine null.
func bloomColumn(name string, dt dtype.DataType, vals []any, rng *rand.Rand) *data.Column {
	valid := bitmap.NewBuilder(len(vals))
	for range vals {
		valid.Append(rng.IntN(9) != 0)
	}
	v := valid.Finish()
	switch dt.ID() {
	case dtype.TypeInt64:
		return data.NewFixed(name, dt, anyAs[int64](vals), v)
	case dtype.TypeInt32:
		return data.NewFixed(name, dt, anyAs[int32](vals), v)
	case dtype.TypeInt8:
		return data.NewFixed(name, dt, anyAs[int8](vals), v)
	case dtype.TypeUint32:
		return data.NewFixed(name, dt, anyAs[uint32](vals), v)
	case dtype.TypeUint64:
		return data.NewFixed(name, dt, anyAs[uint64](vals), v)
	case dtype.TypeString:
		return data.NewString(name, anyAs[string](vals), v)
	}
	s := make([]string, len(vals))
	for i, x := range vals {
		s[i] = string(x.([]byte))
	}
	return data.NewString(name, s, v).WithDType(dtype.Binary)
}

func anyAs[T any](vals []any) []T {
	out := make([]T, len(vals))
	for i, v := range vals {
		out[i] = v.(T)
	}
	return out
}

// bloomFile is a file ursus's writer writes of groups row groups of rows rows, each
// of bloomColumns filtered at fpp, and the values written, by column then row group.
func bloomFile(t testing.TB, seed uint64, groups, rows int, fpp float64) ([]byte, *dtype.Schema, [][][]any) {
	t.Helper()
	rng := rand.New(rand.NewPCG(seed, 559))
	fields := make([]dtype.Field, len(bloomColumns))
	opts := WriteOptions{Compression: compress.Codecs.Snappy, RowGroupRows: rows, Stats: true,
		Columns: map[string]ColumnOptions{}}
	for i, c := range bloomColumns {
		fields[i] = dtype.Of(c.name, c.dt)
		opts.Columns[c.name] = ColumnOptions{BloomFPP: &fpp}
	}
	s := dtype.MustSchema(fields...)
	var buf bytes.Buffer
	w, err := NewWriter(&buf, s, opts)
	if err != nil {
		t.Fatal(err)
	}
	vals := make([][][]any, len(bloomColumns))
	for g := range groups {
		cols := make([]*data.Column, len(bloomColumns))
		for i, c := range bloomColumns {
			vs := make([]any, rows)
			for j := range vs {
				vs[j] = bloomValue(rng, c.dt)
			}
			cols[i] = bloomColumn(c.name, c.dt, vs, rng)
			// What the group holds: its non-null values.
			var held []any
			for j, v := range vs {
				if cols[i].Validity().Get(j) {
					held = append(held, v)
				}
			}
			vals[i] = append(vals[i], held)
		}
		b, err := data.NewBatch(s, cols)
		if err != nil {
			t.Fatal(err)
		}
		if err := w.WriteBatch(b); err != nil {
			t.Fatal(err)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes(), s, vals
}

// litsOf is v as a literal of each Go type that holds its value, the column's own
// first: an Int8 column is asked with an int8, an int16, an int32, an int64 and a
// uint64 alike.
func litsOf(v any) []*expr.Lit {
	switch x := v.(type) {
	case string:
		return []*expr.Lit{{Value: x, DT: dtype.String}}
	case []byte:
		return []*expr.Lit{{Value: x, DT: dtype.Binary}}
	}
	n, _ := litInt(v)
	out := []*expr.Lit{{Value: v}}
	if !n.neg && n.mag <= math.MaxInt64 || n.neg {
		i := int64(n.mag)
		out = append(out, &expr.Lit{Value: i, DT: dtype.Int64})
		if i >= math.MinInt8 && i <= math.MaxInt8 {
			out = append(out, &expr.Lit{Value: int8(i), DT: dtype.Int8})
		}
		if i >= math.MinInt16 && i <= math.MaxInt16 {
			out = append(out, &expr.Lit{Value: int16(i), DT: dtype.Int16})
		}
		if i >= math.MinInt32 && i <= math.MaxInt32 {
			out = append(out, &expr.Lit{Value: int32(i), DT: dtype.Int32})
		}
	}
	if !n.neg {
		out = append(out, &expr.Lit{Value: n.mag, DT: dtype.Uint64})
		if n.mag <= math.MaxUint32 {
			out = append(out, &expr.Lit{Value: uint32(n.mag), DT: dtype.Uint32})
		}
	}
	return out
}

// arrowHas is arrow-go's answer to whether filter bf may hold v, a value of a
// column of type dt, hashed as arrow-go's writer hashed it: v as the physical value
// the column stores.
func arrowHas(bf metadata.BloomFilter, dt dtype.DataType, v any) bool {
	switch x := v.(type) {
	case int64:
		return (&metadata.TypedBloomFilter[int64]{BloomFilter: bf}).Check(x)
	case int32:
		return (&metadata.TypedBloomFilter[int32]{BloomFilter: bf}).Check(x)
	case int8:
		return (&metadata.TypedBloomFilter[int32]{BloomFilter: bf}).Check(int32(x))
	case uint32:
		return (&metadata.TypedBloomFilter[int32]{BloomFilter: bf}).Check(int32(x))
	case uint64:
		return (&metadata.TypedBloomFilter[int64]{BloomFilter: bf}).Check(int64(x))
	case string:
		return (&metadata.TypedBloomFilter[parquet.ByteArray]{BloomFilter: bf}).Check(parquet.ByteArray(x))
	case []byte:
		return (&metadata.TypedBloomFilter[parquet.ByteArray]{BloomFilter: bf}).Check(parquet.ByteArray(x))
	}
	panic(fmt.Sprintf("arrowHas: %T for %s", v, dt))
}

// TestBloomAgreesWithArrowGo: for every row group and column of files ursus's
// writer writes with a bloom filter on each, ursus's pruner (blooms) answers whether
// the chunk may hold a value as arrow-go's reader of the same filter answers, for
// each value written and for values drawn afresh, mostly absent; a value asked as a
// literal of another Go type that holds it gets the same answer. A value written is
// always held, and some absent value is ruled out in every chunk: the filters are
// read, not passed over.
func TestBloomAgreesWithArrowGo(t *testing.T) {
	for seed := range uint64(3) {
		b, s, written := bloomFile(t, 5590+seed, 4, 300, []float64{0.01, 0.05, 0.2}[seed])
		pf, err := file.NewParquetReader(bytes.NewReader(b))
		if err != nil {
			t.Fatal(err)
		}
		probe := rand.New(rand.NewPCG(seed, 5591))
		for g := range pf.NumRowGroups() {
			rg := pf.MetaData().RowGroup(g)
			check := blooms(pf, rg, s, fileLayout{})
			arrowRG, err := pf.GetBloomFilterReader().RowGroup(g)
			if err != nil {
				t.Fatal(err)
			}
			for c, col := range bloomColumns {
				bf, err := arrowRG.GetColumnBloomFilter(c)
				if err != nil || bf == nil {
					t.Fatalf("seed %d, group %d, %s: arrow-go reads no filter: %v", seed, g, col.name, err)
				}
				asked := append([]any(nil), written[c][g]...)
				for range 400 {
					asked = append(asked, bloomValue(probe, col.dt))
				}
				ruledOut := 0
				for k, v := range asked {
					want := arrowHas(bf, col.dt, v)
					if k < len(written[c][g]) && !want {
						t.Fatalf("seed %d, group %d, %s: arrow-go rules out %v, a value written", seed, g, col.name, v)
					}
					if !want {
						ruledOut++
					}
					for _, l := range litsOf(v) {
						got, err := check(col.name, c, []*expr.Lit{l})
						if err != nil {
							t.Fatal(err)
						}
						if got != want {
							t.Errorf("seed %d, group %d, %s: %v as %T: ursus %v, arrow-go %v",
								seed, g, col.name, v, l.Value, got, want)
						}
					}
				}
				if ruledOut == 0 && col.dt.ID() != dtype.TypeInt8 {
					// An Int8 group of 300 rows holds most of its 256 values.
					t.Errorf("seed %d, group %d, %s: no value of %d ruled out", seed, g, col.name, len(asked))
				}
			}
		}
		pf.Close()
	}
}

// bloomHeaderBytes is a BloomFilterHeader in Thrift's compact protocol: numBytes, and
// the member of each union set, by field id, its algorithm's, hash's and
// compression's; a member id of 0 sets none, and of -1 sets both 1 and 2. A field
// id of 0 in drop leaves that field out.
func bloomHeaderBytes(numBytes int32, algo, hash, comp int16, drop int16) []byte {
	var b []byte
	last := int16(0)
	field := func(id int16, typ byte) {
		b = append(b, byte(id-last)<<4|typ)
		last = id
	}
	if drop != 1 {
		field(1, thriftI32)
		b = binary.AppendUvarint(b, uint64(uint32(numBytes<<1)^uint32(numBytes>>31)))
	}
	for _, f := range []struct{ id, member int16 }{{2, algo}, {3, hash}, {4, comp}} {
		if drop == f.id {
			continue
		}
		field(f.id, thriftStruct)
		switch f.member {
		case 0:
		case -1:
			b = append(b, 1<<4|thriftStruct, 0, 1<<4|thriftStruct, 0)
		default:
			b = append(b, byte(f.member)<<4|thriftStruct, 0)
		}
		b = append(b, 0) // the union's STOP
	}
	return append(b, 0)
}

// TestBloomRefusesCraftedFilters: a filter placed outside the file, sized past it or
// past maxBloomBytes, of a bitset no multiple of 32 bytes, or of an algorithm, hash or
// compression other than the spec's, or a header that is not one, is no filter: the
// pruner reads the group. Each is beside the same filter well-formed, which is read.
func TestBloomRefusesCraftedFilters(t *testing.T) {
	file := func(header []byte, bits int) ([]byte, int64, int64) {
		b := append([]byte("PAR1"), header...)
		b = append(b, make([]byte, bits)...)
		for i := 4 + len(header); i < len(b); i++ {
			b[i] = 0xff
		}
		return append(b, "trailer!"...), 4, int64(len(header) + bits)
	}
	good := bloomHeaderBytes(64, 1, 1, 1, 0)
	read := func(b []byte, off, length int64) bool {
		_, ok, err := readBloom(bytes.NewReader(b), int64(len(b)), off, length)
		if err != nil {
			t.Fatal(err)
		}
		return ok
	}
	b, off, length := file(good, 64)
	for _, l := range []int64{length, 0} {
		if !read(b, off, l) {
			t.Fatalf("the well-formed filter, length %d, is not read", l)
		}
	}
	for _, c := range []struct {
		what        string
		header      []byte
		bits        int
		off, length int64 // relative: added to the well-formed file's
	}{
		{"at byte 0", good, 64, -4, 0},
		{"before the file", good, 64, -10, 0},
		{"at the file's end", good, 64, 200, 0},
		{"a negative length", good, 64, 0, -1000},
		{"a length past the file's end", good, 64, 0, 1000},
		{"a bitset of 0 bytes", bloomHeaderBytes(0, 1, 1, 1, 0), 64, 0, 0},
		{"a bitset of 31 bytes", bloomHeaderBytes(31, 1, 1, 1, 0), 64, 0, 0},
		{"a bitset of 48 bytes", bloomHeaderBytes(48, 1, 1, 1, 0), 64, 0, 0},
		{"a negative bitset", bloomHeaderBytes(-64, 1, 1, 1, 0), 64, 0, 0},
		{"a bitset past the file", bloomHeaderBytes(1<<12, 1, 1, 1, 0), 64, 0, 0},
		{"a bitset past maxBloomBytes", bloomHeaderBytes(math.MaxInt32&^31, 1, 1, 1, 0), 64, 0, 0},
		{"another algorithm", bloomHeaderBytes(64, 2, 1, 1, 0), 64, 0, 0},
		{"another hash", bloomHeaderBytes(64, 1, 2, 1, 0), 64, 0, 0},
		{"another compression", bloomHeaderBytes(64, 1, 1, 2, 0), 64, 0, 0},
		{"no algorithm member", bloomHeaderBytes(64, 0, 1, 1, 0), 64, 0, 0},
		{"two hash members", bloomHeaderBytes(64, 1, -1, 1, 0), 64, 0, 0},
		{"no numBytes", bloomHeaderBytes(64, 1, 1, 1, 1), 64, 0, 0},
		{"no compression", bloomHeaderBytes(64, 1, 1, 1, 4), 64, 0, 0},
		{"no header", []byte{0xff, 0xff, 0xff}, 64, 0, 0},
	} {
		b, off, length := file(c.header, c.bits)
		at := off + c.off
		for _, l := range []int64{0, length + c.length} {
			if c.length != 0 && l == 0 {
				continue // a length case is about the length given
			}
			if read(b, at, l) {
				t.Errorf("%s (length %d): read as a filter", c.what, l)
			}
		}
	}
}

// FuzzBloomFilter: any bytes, read as a filter at any offset and of any length, are a
// bitset of whole blocks inside them, or no filter; neither a panic nor a size the
// bytes do not hold. The seeds are filters ursus's writer wrote.
func FuzzBloomFilter(f *testing.F) {
	b, _, _ := bloomFile(f, 5592, 2, 50, 0.05)
	pf, err := file.NewParquetReader(bytes.NewReader(b))
	if err != nil {
		f.Fatal(err)
	}
	for g := range pf.NumRowGroups() {
		for c := range pf.MetaData().RowGroup(g).NumColumns() {
			cc, err := pf.MetaData().RowGroup(g).ColumnChunk(c)
			if err != nil {
				f.Fatal(err)
			}
			f.Add(b, cc.BloomFilterOffset(), int64(cc.BloomFilterLength()))
			f.Add(b, cc.BloomFilterOffset(), int64(0))
		}
	}
	pf.Close()
	f.Add(bloomHeaderBytes(32, 1, 1, 1, 0), int64(1), int64(0))
	f.Fuzz(func(t *testing.T, data []byte, off, length int64) {
		bf, ok, err := readBloom(bytes.NewReader(data), int64(len(data)), off, length)
		if err != nil {
			t.Fatalf("a bytes.Reader fails: %v", err)
		}
		if !ok {
			if bf != nil {
				t.Fatalf("no filter, and a bitset of %d bytes", len(bf))
			}
			return
		}
		if len(bf) < 32 || len(bf)%32 != 0 || len(bf) > len(data) || len(bf) > maxBloomBytes {
			t.Fatalf("a bitset of %d bytes from %d", len(bf), len(data))
		}
		for _, h := range []uint64{0, 1, math.MaxUint64, xxhash.Sum64(data)} {
			bf.has(h)
		}
	})
}
