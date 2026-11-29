package ursus_test

// Step 554, P5 of context_files/v0.9-scope.md: Parquet's write options for each
// column, a compression level, and key-value metadata written and read. Each test
// writes a generated frame and holds the file to two oracles: the frame ursus reads
// back, which must be the one written, and arrow-go's reading of the footer, which
// must say what the options asked for.

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"maps"
	"math/rand/v2"
	"os"
	"path/filepath"
	"slices"
	"testing"

	arrowpq "github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/compress"
	"github.com/apache/arrow-go/v18/parquet/file"
	"github.com/apache/arrow-go/v18/parquet/metadata"
	"github.com/apache/arrow-go/v18/parquet/schema"

	"github.com/advenn/ursus"
	"github.com/advenn/ursus/dtype"
	"github.com/advenn/ursus/ursustest"
)

// writeOptsFrame is rows rows drawn from seed: integers of 16, 32 and 64 bits,
// floats of 32 and 64, strings and binary from a small alphabet, so a dictionary
// pays, Booleans, a Date, a Datetime, a Decimal, a Struct of an integer and a string,
// and a List of integers; i64 and s hold nulls.
func writeOptsFrame(seed uint64, rows int) *ursus.LazyFrame {
	r := rand.New(rand.NewPCG(seed, seed^0x554))
	i32 := make([]int32, rows)
	i64 := make([]int64, rows)
	u16 := make([]uint16, rows)
	f32 := make([]float32, rows)
	f64 := make([]float64, rows)
	s := make([]string, rows)
	bin := make([][]byte, rows)
	b := make([]bool, rows)
	ok64 := make([]bool, rows)
	okS := make([]bool, rows)
	word := func() string {
		w := make([]byte, r.IntN(12))
		for i := range w {
			w[i] = "abcde"[r.IntN(5)]
		}
		return string(w)
	}
	for i := range rows {
		i32[i] = r.Int32N(200) - 100
		i64[i] = r.Int64N(1<<40) - 1<<39
		u16[i] = uint16(r.IntN(1 << 16))
		f32[i] = float32(r.NormFloat64())
		f64[i] = r.NormFloat64() * 1e6
		s[i] = word()
		bin[i] = []byte(word())
		b[i] = r.IntN(2) == 0
		ok64[i] = r.IntN(10) != 0
		okS[i] = r.IntN(8) != 0
	}
	c := ursus.Col
	return ursus.Frame(
		ursus.Values("i32", i32),
		ursus.ValuesNullable("i64", i64, ok64),
		ursus.Values("u16", u16),
		ursus.Values("f32", f32),
		ursus.Values("f64", f64),
		ursus.ValuesNullable("s", s, okS),
		ursus.Values("bin", bin),
		ursus.Values("b", b),
	).WithColumns(
		c("i32").Cast(dtype.Date).Alias("d"),
		c("i64").Cast(dtype.Datetime(dtype.Micro, "")).Alias("ts"),
		c("i32").Cast(dtype.Decimal(12, 2)).Alias("dec"),
		ursus.Struct(c("i64").Alias("x"), c("s").Alias("y")).Alias("st"),
		ursus.ConcatList(c("i64"), c("i32").Cast(dtype.Int64)).Alias("lst"),
	)
}

// parquetEncodings are the encodings WithColumnEncoding takes.
var parquetEncodings = []ursus.ParquetEncoding{ursus.ParquetPlain, ursus.ParquetDeltaBinaryPacked,
	ursus.ParquetDeltaLengthByteArray, ursus.ParquetDeltaByteArray, ursus.ParquetByteStreamSplit}

// footerOf is the footer of the Parquet file at path, as arrow-go reads it.
func footerOf(t *testing.T, path string) *metadata.FileMetaData {
	t.Helper()
	r, err := file.OpenParquetFile(path, false)
	if err != nil {
		t.Fatalf("arrow-go cannot open %s: %v", path, err)
	}
	t.Cleanup(func() { r.Close() })
	return r.MetaData()
}

// chunksOf calls fn with each column chunk of every row group of md, and its
// top-level column's name.
func chunksOf(t *testing.T, md *metadata.FileMetaData, fn func(top string, cc *metadata.ColumnChunkMetaData)) {
	t.Helper()
	for g := range md.NumRowGroups() {
		rg := md.RowGroup(g)
		for i := range rg.NumColumns() {
			cc, err := rg.ColumnChunk(i)
			if err != nil {
				t.Fatal(err)
			}
			fn(cc.PathInSchema()[0], cc)
		}
	}
}

// readBack is the frame ursus reads from path, which must equal want.
func readBack(t *testing.T, path string, want *ursus.DataFrame, what string) {
	t.Helper()
	got, err := ursus.ScanParquet(path).Collect(t.Context())
	if err != nil {
		t.Fatalf("%s: reading it back: %v", what, err)
	}
	ursustest.AssertFrameEqual(t, got, want)
}

// TestParquetColumnEncodingRoundTrips: each encoding asked for each column. A column
// whose every leaf the encoding can hold is written in it without a dictionary, as
// arrow-go reads the footer, and reads back as written; any other is refused as
// unsupported, nothing written. Every encoding is taken by some column.
func TestParquetColumnEncodingRoundTrips(t *testing.T) {
	ctx := t.Context()
	lf := writeOptsFrame(554, 3_000)
	want, err := lf.Collect(ctx)
	if err != nil {
		t.Fatal(err)
	}
	taken := map[ursus.ParquetEncoding]int{}
	for _, e := range parquetEncodings {
		for _, name := range want.Columns() {
			what := fmt.Sprintf("%s for %s", e, name)
			path := filepath.Join(t.TempDir(), "enc.parquet")
			if err := lf.SinkParquet(ctx, path, ursus.WithColumnEncoding(name, e)); err != nil {
				if !errors.Is(err, ursus.ErrUnsupported) {
					t.Errorf("%s: %v, not a refusal as unsupported", what, err)
				}
				if _, statErr := os.Stat(path); !errors.Is(statErr, os.ErrNotExist) {
					t.Errorf("%s: refused, and a file written: %v", what, statErr)
				}
				continue
			}
			taken[e]++
			readBack(t, path, want, what)
			chunksOf(t, footerOf(t, path), func(top string, cc *metadata.ColumnChunkMetaData) {
				if top != name {
					return
				}
				has := slices.ContainsFunc(cc.Encodings(), func(x arrowpq.Encoding) bool { return x.String() == e.String() })
				if !has || cc.HasDictionaryPage() {
					t.Errorf("%s: leaf %s written in %v, a dictionary page %v", what, cc.PathInSchema(),
						cc.Encodings(), cc.HasDictionaryPage())
				}
			})
		}
	}
	for _, e := range parquetEncodings {
		if taken[e] == 0 {
			t.Errorf("no column took %s", e)
		}
	}
}

// TestParquetColumnCompressionIsThatColumns: each codec asked for a flat column and a
// Struct's. Its leaves are written with it and every other column with the file's,
// as arrow-go reads the footer, and the file reads back as written.
func TestParquetColumnCompressionIsThatColumns(t *testing.T) {
	ctx := t.Context()
	lf := writeOptsFrame(5541, 2_000)
	want, err := lf.Collect(ctx)
	if err != nil {
		t.Fatal(err)
	}
	fileCodec := compress.Codecs.Snappy
	for _, c := range []compress.Compression{compress.Codecs.Uncompressed, compress.Codecs.Snappy,
		compress.Codecs.Gzip, compress.Codecs.Brotli, compress.Codecs.Zstd, compress.Codecs.Lz4Raw} {
		for _, name := range []string{"s", "st"} {
			what := fmt.Sprintf("%s for %s", c, name)
			path := filepath.Join(t.TempDir(), "codec.parquet")
			if err := lf.SinkParquet(ctx, path, ursus.WithCompression(fileCodec),
				ursus.WithColumnCompression(name, c)); err != nil {
				t.Fatalf("%s: %v", what, err)
			}
			readBack(t, path, want, what)
			chunksOf(t, footerOf(t, path), func(top string, cc *metadata.ColumnChunkMetaData) {
				expect := fileCodec
				if top == name {
					expect = c
				}
				if cc.Compression() != expect {
					t.Errorf("%s: leaf %s written with %s", what, cc.PathInSchema(), cc.Compression())
				}
			})
		}
	}
}

// TestParquetCompressionLevelsAreTheCodecs: gzip, Brotli and Zstandard at each end of
// their levels, the file's and one column's. Each file reads back as written, and
// the highest level writes no more bytes than the lowest, gzip's 0 storing.
func TestParquetCompressionLevelsAreTheCodecs(t *testing.T) {
	ctx := t.Context()
	lf := writeOptsFrame(5542, 20_000)
	want, err := lf.Collect(ctx)
	if err != nil {
		t.Fatal(err)
	}
	size := func(what string, opts ...ursus.ParquetSinkOption) int64 {
		path := filepath.Join(t.TempDir(), "level.parquet")
		if err := lf.SinkParquet(ctx, path, opts...); err != nil {
			t.Fatalf("%s: %v", what, err)
		}
		readBack(t, path, want, what)
		st, err := os.Stat(path)
		if err != nil {
			t.Fatal(err)
		}
		return st.Size()
	}
	for _, lv := range []struct {
		codec  compress.Compression
		lo, hi int
	}{{compress.Codecs.Gzip, 0, 9}, {compress.Codecs.Brotli, 0, 11}, {compress.Codecs.Zstd, 1, 22}} {
		lo := size(fmt.Sprint(lv.codec, " at ", lv.lo), ursus.WithCompression(lv.codec), ursus.WithCompressionLevel(lv.lo))
		hi := size(fmt.Sprint(lv.codec, " at ", lv.hi), ursus.WithCompression(lv.codec), ursus.WithCompressionLevel(lv.hi))
		if hi > lo || lv.codec == compress.Codecs.Gzip && hi >= lo {
			t.Errorf("%s: level %d wrote %d bytes, level %d %d", lv.codec, lv.lo, lo, lv.hi, hi)
		}
		size(fmt.Sprint(lv.codec, " at ", lv.hi, " for s alone"), ursus.WithColumnCompression("s", lv.codec),
			ursus.WithColumnCompressionLevel("s", lv.hi))
	}
}

// TestParquetWriteOptionsAreRefused: an option the frame or its codec cannot take is
// refused before the query runs, and nothing is written: a level outside its codec's,
// or any for a codec of none, the file's and a column's; an encoding and a dictionary
// both asked for; a column the frame does not have; and the Arrow schema's metadata
// key.
func TestParquetWriteOptionsAreRefused(t *testing.T) {
	ctx := t.Context()
	lf := writeOptsFrame(5543, 100)
	for _, c := range []struct {
		what string
		is   error
		opts []ursus.ParquetSinkOption
	}{
		{"a level for Snappy", ursus.ErrValue, []ursus.ParquetSinkOption{ursus.WithCompressionLevel(3)}},
		{"a level for LZ4_RAW", ursus.ErrValue, []ursus.ParquetSinkOption{
			ursus.WithCompression(compress.Codecs.Lz4Raw), ursus.WithCompressionLevel(1)}},
		{"gzip at 10", ursus.ErrValue, []ursus.ParquetSinkOption{
			ursus.WithCompression(compress.Codecs.Gzip), ursus.WithCompressionLevel(10)}},
		{"gzip at -1", ursus.ErrValue, []ursus.ParquetSinkOption{
			ursus.WithCompression(compress.Codecs.Gzip), ursus.WithCompressionLevel(-1)}},
		{"Brotli at 12", ursus.ErrValue, []ursus.ParquetSinkOption{
			ursus.WithCompression(compress.Codecs.Brotli), ursus.WithCompressionLevel(12)}},
		{"Zstandard at 0", ursus.ErrValue, []ursus.ParquetSinkOption{
			ursus.WithCompression(compress.Codecs.Zstd), ursus.WithCompressionLevel(0)}},
		{"Zstandard at 23", ursus.ErrValue, []ursus.ParquetSinkOption{
			ursus.WithCompression(compress.Codecs.Zstd), ursus.WithCompressionLevel(23)}},
		{"a column's level for the file's Snappy", ursus.ErrValue, []ursus.ParquetSinkOption{
			ursus.WithColumnCompressionLevel("s", 5)}},
		{"a column's Zstandard at 30", ursus.ErrValue, []ursus.ParquetSinkOption{
			ursus.WithColumnCompression("s", compress.Codecs.Zstd), ursus.WithColumnCompressionLevel("s", 30)}},
		{"a column's LZ4 of Hadoop's framing", ursus.ErrUnsupported, []ursus.ParquetSinkOption{
			ursus.WithColumnCompression("s", compress.Codecs.Lz4)}},
		{"an encoding and a dictionary", ursus.ErrValue, []ursus.ParquetSinkOption{
			ursus.WithColumnEncoding("i64", ursus.ParquetDeltaBinaryPacked), ursus.WithColumnDictionary("i64", true)}},
		{"a column the frame does not have", ursus.ErrSchema, []ursus.ParquetSinkOption{
			ursus.WithColumnDictionary("nope", false)}},
		{"the Arrow schema's key", ursus.ErrValue, []ursus.ParquetSinkOption{
			ursus.WithParquetMetadata(map[string]string{"ARROW:schema": "x"})}},
	} {
		path := filepath.Join(t.TempDir(), "refused.parquet")
		err := lf.SinkParquet(ctx, path, c.opts...)
		if !errors.Is(err, c.is) {
			t.Errorf("%s: %v, not a refusal of the kind %v", c.what, err, c.is)
		}
		if _, statErr := os.Stat(path); !errors.Is(statErr, os.ErrNotExist) {
			t.Errorf("%s: refused, and a file written: %v", c.what, statErr)
		}
	}
}

// TestParquetWriteOptionsAtTheirDefaultsWriteTheSameFile: options that restate what
// the writer does with none (a column's codec the file's, its dictionary on, no
// metadata) write the same bytes as no option, so an option touches only what it
// names.
func TestParquetWriteOptionsAtTheirDefaultsWriteTheSameFile(t *testing.T) {
	ctx := t.Context()
	lf := writeOptsFrame(5544, 2_000)
	write := func(opts ...ursus.ParquetSinkOption) []byte {
		path := filepath.Join(t.TempDir(), "same.parquet")
		if err := lf.SinkParquet(ctx, path, opts...); err != nil {
			t.Fatal(err)
		}
		b, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		return b
	}
	plain := write()
	for name, opts := range map[string][]ursus.ParquetSinkOption{
		"each column's codec the file's": {ursus.WithColumnCompression("s", compress.Codecs.Snappy),
			ursus.WithColumnCompression("st", compress.Codecs.Snappy)},
		"each column's dictionary on": {ursus.WithColumnDictionary("i64", true), ursus.WithColumnDictionary("s", true),
			ursus.WithColumnDictionary("lst", true)},
		"no metadata": {ursus.WithParquetMetadata(nil)},
	} {
		if !bytes.Equal(write(opts...), plain) {
			t.Errorf("%s: a file other than the one written with no option", name)
		}
	}
}

// metadataOf is n keys and values drawn from seed, some empty, some not ASCII.
func metadataOf(seed uint64, n int) map[string]string {
	r := rand.New(rand.NewPCG(seed, seed^0x554e))
	runes := []rune("az09 _:.éü日本")
	text := func() string {
		w := make([]rune, r.IntN(20))
		for i := range w {
			w[i] = runes[r.IntN(len(runes))]
		}
		return string(w)
	}
	m := make(map[string]string, n)
	for len(m) < n {
		m["k"+text()] = text()
	}
	return m
}

// TestParquetMetadataRoundTrips: key-value metadata drawn from seeds, written in two
// calls whose keys overlap, is read back by ParquetMetadata as the two merged, the
// second's values winning, and by arrow-go as the same keys in order. A file written
// with none has none.
func TestParquetMetadataRoundTrips(t *testing.T) {
	ctx := t.Context()
	lf := writeOptsFrame(5545, 500)
	for seed := range uint64(6) {
		first, second := metadataOf(seed, 1+int(seed)*7), metadataOf(seed+100, int(seed)*3)
		for k := range first {
			if len(second)%2 == 0 {
				second[k] = first[k] + "!" // a key both calls write, the second's value winning
			}
			break
		}
		merged := maps.Clone(first)
		maps.Copy(merged, second)

		path := filepath.Join(t.TempDir(), "meta.parquet")
		if err := lf.SinkParquet(ctx, path, ursus.WithParquetMetadata(first), ursus.WithParquetMetadata(second)); err != nil {
			t.Fatal(err)
		}
		got, err := ursus.ParquetMetadata(ctx, path)
		if err != nil {
			t.Fatal(err)
		}
		if !maps.Equal(got, merged) {
			t.Errorf("seed %d: read back %v, written %v", seed, got, merged)
		}
		kv := footerOf(t, path).KeyValueMetadata()
		if !slices.Equal(kv.Keys(), slices.Sorted(maps.Keys(merged))) {
			t.Errorf("seed %d: arrow-go reads the keys %q", seed, kv.Keys())
		}
	}
	path := filepath.Join(t.TempDir(), "none.parquet")
	if err := lf.SinkParquet(ctx, path); err != nil {
		t.Fatal(err)
	}
	if got, err := ursus.ParquetMetadata(ctx, path); err != nil || len(got) != 0 {
		t.Errorf("a file of no metadata: %v, %v", got, err)
	}
}

// TestParquetMetadataReadsAnotherWritersFile: a file arrow-go writes, its metadata
// drawn from a seed with a key written twice, reads as arrow-go's own reading of its
// footer, each key's last value.
func TestParquetMetadataReadsAnotherWritersFile(t *testing.T) {
	ctx := t.Context()
	m := metadataOf(5546, 12)
	keys := slices.Sorted(maps.Keys(m))
	kv := metadata.NewKeyValueMetadata()
	for _, k := range keys {
		if err := kv.Append(k, m[k]+"?"); err != nil { // overwritten below
			t.Fatal(err)
		}
	}
	for _, k := range keys {
		if err := kv.Append(k, m[k]); err != nil {
			t.Fatal(err)
		}
	}
	root, err := schema.NewGroupNode("schema", arrowpq.Repetitions.Required,
		schema.FieldList{schema.NewInt64Node("v", arrowpq.Repetitions.Required, -1)}, -1)
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "arrowgo.parquet")
	f, err := os.Create(path)
	if err != nil {
		t.Fatal(err)
	}
	w := file.NewParquetWriter(f, root, file.WithWriteMetadata(kv))
	rg := w.AppendRowGroup()
	cw, err := rg.NextColumn()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := cw.(*file.Int64ColumnChunkWriter).WriteBatch([]int64{int64(len(keys))}, nil, nil); err != nil {
		t.Fatal(err)
	}
	if err := cw.Close(); err != nil {
		t.Fatal(err)
	}
	if err := rg.Close(); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	got, err := ursus.ParquetMetadata(ctx, path)
	if err != nil {
		t.Fatal(err)
	}
	oracle := map[string]string{}
	read := footerOf(t, path).KeyValueMetadata()
	for i, k := range read.Keys() {
		oracle[k] = read.Values()[i]
	}
	if !maps.Equal(got, oracle) || !maps.Equal(got, m) {
		t.Errorf("read %v; arrow-go reads %v; written last %v", got, oracle, m)
	}
}

// TestParquetMetadataOfACutFileIsRefused: a file cut short at every byte of its
// footer and length is refused as an I/O error, never a panic.
func TestParquetMetadataOfACutFileIsRefused(t *testing.T) {
	ctx := t.Context()
	dir := t.TempDir()
	path := filepath.Join(dir, "whole.parquet")
	if err := writeOptsFrame(5547, 50).SinkParquet(ctx, path, ursus.WithParquetMetadata(metadataOf(5547, 5))); err != nil {
		t.Fatal(err)
	}
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	footer := int(binary.LittleEndian.Uint32(b[len(b)-8:]))
	cut := filepath.Join(dir, "cut.parquet")
	for n := len(b) - footer - 8; n < len(b); n++ {
		if err := os.WriteFile(cut, b[:n], 0o644); err != nil {
			t.Fatal(err)
		}
		if _, err := ursus.ParquetMetadata(ctx, cut); !errors.Is(err, ursus.ErrIO) || errors.Is(err, ursus.ErrInternal) {
			t.Fatalf("cut to %d of %d bytes: %v, not an I/O error", n, len(b), err)
		}
	}
}
