package parquet

// Step 561, P4 of context_files/v0.9-scope.md: column indexes as the pruner reads
// them. TestColumnIndexAgreesWithArrowGo holds ursus's decoding of each column index
// of files its writer wrote to arrow-go's own decoding of it, a Go oracle;
// TestColumnIndexRefusesCraftedIndexes holds the indexes ursus does not read;
// FuzzColumnIndex decodes any bytes.

import (
	"bytes"
	"encoding/binary"
	"math"
	"math/rand/v2"
	"slices"
	"strings"
	"testing"

	"github.com/apache/arrow-go/v18/parquet/compress"
	"github.com/apache/arrow-go/v18/parquet/file"

	"github.com/advenn/ursus/dtype"
	"github.com/advenn/ursus/internal/bitmap"
	"github.com/advenn/ursus/internal/data"
)

// indexTypes are the columns indexFile writes, one of each.
var indexTypes = []dtype.DataType{dtype.Int64, dtype.Int32, dtype.Uint32, dtype.Float64, dtype.Float32,
	dtype.String, dtype.Binary, dtype.Bool}

// indexColumn is rows values of type dt drawn from rng, one in nine null and, where
// nullRun, the last 1028 rows null too: a page of nulls alone. A page closes once its
// values pass the page size, checked every 1024 rows, so nulls amid values join the
// next page; at the chunk's end they are its last page. Floats
// hold NaN, ±0 and ±Inf among them, strings now and then one of 5000 bytes, whose
// page maximum a writer drops.
func indexColumn(name string, dt dtype.DataType, rows int, nullRun bool, rng *rand.Rand) *data.Column {
	valid := bitmap.NewBuilder(rows)
	for j := range rows {
		valid.Append(rng.IntN(9) != 0 && !(nullRun && j >= rows-1028))
	}
	v := valid.Finish()
	float := func() float64 {
		switch rng.IntN(20) {
		case 0:
			return math.NaN()
		case 1:
			return math.Copysign(0, -1)
		case 2:
			return math.Inf(1 - 2*rng.IntN(2))
		}
		return rng.NormFloat64() * 1000
	}
	switch dt.ID() {
	case dtype.TypeInt64:
		vals := make([]int64, rows)
		for j := range vals {
			vals[j] = int64(rng.Uint64())
		}
		return data.NewFixed(name, dt, vals, v)
	case dtype.TypeInt32:
		vals := make([]int32, rows)
		for j := range vals {
			vals[j] = int32(rng.IntN(1 << 20))
		}
		return data.NewFixed(name, dt, vals, v)
	case dtype.TypeUint32:
		vals := make([]uint32, rows)
		for j := range vals {
			vals[j] = rng.Uint32()
		}
		return data.NewFixed(name, dt, vals, v)
	case dtype.TypeFloat64:
		vals := make([]float64, rows)
		for j := range vals {
			vals[j] = float()
		}
		return data.NewFixed(name, dt, vals, v)
	case dtype.TypeFloat32:
		vals := make([]float32, rows)
		for j := range vals {
			vals[j] = float32(float())
		}
		return data.NewFixed(name, dt, vals, v)
	case dtype.TypeBool:
		bits := bitmap.NewBuilder(rows)
		for range rows {
			bits.Append(rng.IntN(2) == 0)
		}
		return data.NewBool(name, bits.Finish(), v)
	}
	vals := make([]string, rows)
	for j := range vals {
		n := rng.IntN(16)
		if rng.IntN(500) == 0 {
			n = 5000
		}
		vals[j] = strings.Repeat(string(rune('a'+rng.IntN(26))), n)
	}
	c := data.NewString(name, vals, v)
	if dt.ID() == dtype.TypeBinary {
		c = c.WithDType(dtype.Binary)
	}
	return c
}

// indexFile is a file ursus's writer writes of groups row groups of rows rows, a
// page index on and pages closed every 1024 values, of a column of each of
// indexTypes; the second group's columns each have a page of nulls alone.
func indexFile(t testing.TB, seed uint64, groups, rows int) []byte {
	t.Helper()
	rng := rand.New(rand.NewPCG(seed, 561))
	fields := make([]dtype.Field, len(indexTypes))
	for i, dt := range indexTypes {
		fields[i] = dtype.Of(dt.String(), dt)
	}
	s := dtype.MustSchema(fields...)
	one := 1
	var buf bytes.Buffer
	w, err := NewWriter(&buf, s, WriteOptions{Compression: compress.Codecs.Snappy, RowGroupRows: rows, Stats: true,
		PageIndex: true, PageSize: &one})
	if err != nil {
		t.Fatal(err)
	}
	for g := range groups {
		cols := make([]*data.Column, len(indexTypes))
		for i, dt := range indexTypes {
			cols[i] = indexColumn(fields[i].Name, dt, rows, g == 1, rng)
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
	return buf.Bytes()
}

// TestColumnIndexAgreesWithArrowGo: every column index of files ursus's writer
// writes with a page index, of every type indexTypes holds, reads with ursus's
// decoder (readColumnIndex) as arrow-go's page index reader reads it: the same
// pages, null pages, minimums, maximums and null counts, and an index where arrow-go
// reads one. Some chunk has a page of nulls alone and some many pages, so neither is
// passed over.
func TestColumnIndexAgreesWithArrowGo(t *testing.T) {
	for seed := range uint64(2) {
		b := indexFile(t, 5610+seed, 3, 4100)
		pf, err := file.NewParquetReader(bytes.NewReader(b))
		if err != nil {
			t.Fatal(err)
		}
		nullPage, pages := false, 0
		for g := range pf.NumRowGroups() {
			rg := pf.MetaData().RowGroup(g)
			arrowRG, err := pf.GetPageIndexReader().RowGroup(g)
			if err != nil {
				t.Fatal(err)
			}
			for c := range rg.NumColumns() {
				name := pf.MetaData().Schema.Column(c).Name()
				want, err := arrowRG.GetColumnIndex(c)
				if err != nil {
					t.Fatalf("seed %d, group %d, %s: arrow-go: %v", seed, g, name, err)
				}
				cc, err := rg.ColumnChunk(c)
				if err != nil {
					t.Fatal(err)
				}
				var got columnIndex
				ok := false
				if loc := cc.GetColumnIndexLocation(); loc != nil {
					got, ok, err = readColumnIndex(bytes.NewReader(b), int64(len(b)), loc.Offset, int64(loc.Length))
					if err != nil {
						t.Fatal(err)
					}
				}
				if ok != (want != nil) {
					t.Errorf("seed %d, group %d, %s: ursus reads an index %v, arrow-go %v", seed, g, name, ok, want != nil)
					continue
				}
				if !ok {
					continue
				}
				if !slices.Equal(got.nullPages, want.GetNullPages()) ||
					!slices.EqualFunc(got.mins, want.GetMinValues(), bytes.Equal) ||
					!slices.EqualFunc(got.maxs, want.GetMaxValues(), bytes.Equal) {
					t.Errorf("seed %d, group %d, %s: pages, minimums or maximums differ from arrow-go's", seed, g, name)
				}
				if (got.nullCounts != nil) != want.IsSetNullCounts() ||
					(want.IsSetNullCounts() && !slices.Equal(got.nullCounts, want.GetNullCounts())) {
					t.Errorf("seed %d, group %d, %s: null counts %v, arrow-go %v", seed, g, name,
						got.nullCounts, want.GetNullCounts())
				}
				nullPage = nullPage || slices.Contains(got.nullPages, true)
				pages = max(pages, len(got.nullPages))
			}
		}
		pf.Close()
		if !nullPage || pages < 3 {
			t.Errorf("seed %d: a page of nulls alone %v, at most %d pages to a chunk: the files test too little",
				seed, nullPage, pages)
		}
	}
}

// ciField is one field of a crafted ColumnIndex, its compact-protocol bytes after the
// header ursus's walk reads it by.
type ciField struct {
	id  int16
	typ byte
	b   []byte
}

// ciList is a list's header and elements.
func ciList(et byte, n int, elems ...[]byte) []byte {
	var b []byte
	if n < 15 {
		b = append(b, byte(n)<<4|et)
	} else {
		b = append(b, 0xf0|et)
		b = binary.AppendUvarint(b, uint64(n))
	}
	for _, e := range elems {
		b = append(b, e...)
	}
	return b
}

func ciBinary(v []byte) []byte { return append(binary.AppendUvarint(nil, uint64(len(v))), v...) }
func ciZigzag(v int64) []byte  { return binary.AppendUvarint(nil, uint64(v<<1)^uint64(v>>63)) }

// ciBytes is a ColumnIndex of fields, in their order.
func ciBytes(fields ...ciField) []byte {
	var b []byte
	last := int16(0)
	for _, f := range fields {
		if d := f.id - last; d > 0 && d <= 15 {
			b = append(b, byte(d)<<4|f.typ)
		} else {
			b = append(b, f.typ)
			b = append(b, ciZigzag(int64(f.id))...)
		}
		last = f.id
		b = append(b, f.b...)
	}
	return append(b, 0)
}

// The fields of a well-formed ColumnIndex of two pages, the second of nulls alone.
var (
	ciNulls    = ciField{1, thriftList, ciList(thriftTrue, 2, []byte{thriftFalse}, []byte{thriftTrue})}
	ciMins     = ciField{2, thriftList, ciList(thriftBinary, 2, ciBinary([]byte("a")), ciBinary(nil))}
	ciMaxs     = ciField{3, thriftList, ciList(thriftBinary, 2, ciBinary([]byte("z")), ciBinary(nil))}
	ciOrder    = ciField{4, thriftI32, ciZigzag(0)}
	ciCounts   = ciField{5, thriftList, ciList(thriftI64, 2, ciZigzag(3), ciZigzag(9))}
	ciWellMade = ciBytes(ciNulls, ciMins, ciMaxs, ciOrder, ciCounts)
)

// TestColumnIndexRefusesCraftedIndexes: a column index whose lists disagree in
// length, or hold no page, or are of another element type than parquet.thrift's, or
// claim more than their bytes, or that lacks a required field, or is not Thrift, is
// no index; nor is one placed outside the file or past maxIndexBytes. Each is beside
// the same index well-formed, which is read.
func TestColumnIndexRefusesCraftedIndexes(t *testing.T) {
	if _, ok := decodeColumnIndex(ciWellMade); !ok {
		t.Fatal("the well-formed index is not read")
	}
	if _, ok := decodeColumnIndex(ciBytes(ciNulls, ciMins, ciMaxs, ciOrder)); !ok {
		t.Fatal("the well-formed index without null counts is not read")
	}
	three := ciField{2, thriftList, ciList(thriftBinary, 3, ciBinary(nil), ciBinary(nil), ciBinary(nil))}
	for _, c := range []struct {
		what string
		b    []byte
	}{
		{"three minimums to two pages", ciBytes(ciNulls, three, ciMaxs, ciOrder)},
		{"three null counts to two pages", ciBytes(ciNulls, ciMins, ciMaxs, ciOrder,
			ciField{5, thriftList, ciList(thriftI64, 3, ciZigzag(0), ciZigzag(0), ciZigzag(0))})},
		{"no pages", ciBytes(ciField{1, thriftList, ciList(thriftTrue, 0)}, ciField{2, thriftList, ciList(thriftBinary, 0)},
			ciField{3, thriftList, ciList(thriftBinary, 0)}, ciOrder)},
		{"no maximums", ciBytes(ciNulls, ciMins, ciOrder)},
		{"no boundary order", ciBytes(ciNulls, ciMins, ciMaxs)},
		{"null pages of binaries", ciBytes(ciField{1, thriftList, ciList(thriftBinary, 2, ciBinary(nil), ciBinary(nil))},
			ciMins, ciMaxs, ciOrder)},
		{"minimums of i32s", ciBytes(ciNulls, ciField{2, thriftList, ciList(thriftI32, 2, ciZigzag(1), ciZigzag(2))},
			ciMaxs, ciOrder)},
		{"a minimum past the end", ciBytes(ciNulls, ciField{2, thriftList, ciList(thriftBinary, 2, ciBinary(nil),
			binary.AppendUvarint(nil, 1<<20))}, ciMaxs, ciOrder)},
		{"a list past the end", ciBytes(ciNulls, ciField{2, thriftList, ciList(thriftBinary, 1<<20)})},
		{"the minimums a struct", ciBytes(ciNulls, ciField{2, thriftStruct, []byte{0}}, ciMaxs, ciOrder)},
		{"no Thrift", []byte{0xff, 0xff, 0xff}},
	} {
		if _, ok := decodeColumnIndex(c.b); ok {
			t.Errorf("%s: read as an index", c.what)
		}
	}
	fb := append(append([]byte("PAR1"), ciWellMade...), "trailer!"...)
	at, n := int64(4), int64(len(ciWellMade))
	read := func(off, length int64) bool {
		_, ok, err := readColumnIndex(bytes.NewReader(fb), int64(len(fb)), off, length)
		if err != nil {
			t.Fatal(err)
		}
		return ok
	}
	if !read(at, n) {
		t.Fatal("the well-formed index in a file is not read")
	}
	for _, c := range []struct {
		what        string
		off, length int64
	}{
		{"at byte 0", 0, n}, {"before the file", -3, n}, {"at its end", int64(len(fb)), n},
		{"of no length", at, 0}, {"of a negative length", at, -n}, {"past its end", at, int64(len(fb))},
		{"past maxIndexBytes", at, maxIndexBytes + 1},
	} {
		if read(c.off, c.length) {
			t.Errorf("an index %s: read", c.what)
		}
	}
}

// FuzzColumnIndex: any bytes decode to a column index of one or more pages, its
// lists of one length and its bounds inside the bytes, or to none; never a panic.
// The seeds are column indexes ursus's writer wrote, and the crafted ones above.
func FuzzColumnIndex(f *testing.F) {
	b := indexFile(f, 5612, 2, 2100)
	pf, err := file.NewParquetReader(bytes.NewReader(b))
	if err != nil {
		f.Fatal(err)
	}
	for g := range pf.NumRowGroups() {
		rg := pf.MetaData().RowGroup(g)
		for c := range rg.NumColumns() {
			cc, err := rg.ColumnChunk(c)
			if err != nil {
				f.Fatal(err)
			}
			if loc := cc.GetColumnIndexLocation(); loc != nil {
				f.Add(b[loc.Offset : loc.Offset+int64(loc.Length)])
			}
		}
	}
	pf.Close()
	f.Add(ciWellMade)
	f.Fuzz(func(t *testing.T, data []byte) {
		ci, ok := decodeColumnIndex(data)
		if !ok {
			return
		}
		n := len(ci.nullPages)
		if n == 0 || len(ci.mins) != n || len(ci.maxs) != n || (ci.nullCounts != nil && len(ci.nullCounts) != n) {
			t.Fatalf("lists of %d, %d, %d and %d", n, len(ci.mins), len(ci.maxs), len(ci.nullCounts))
		}
		total := 0
		for i := range n {
			total += len(ci.mins[i]) + len(ci.maxs[i])
		}
		if total > len(data) || n > len(data) {
			t.Fatalf("%d pages and %d bytes of bounds from %d bytes", n, total, len(data))
		}
	})
}
