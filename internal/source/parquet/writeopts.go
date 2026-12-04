package parquet

import (
	"maps"
	"slices"

	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/compress"
	"github.com/apache/arrow-go/v18/parquet/metadata"
	"github.com/apache/arrow-go/v18/parquet/schema"

	"github.com/advenn/ursus/internal/uerr"
)

// Encoding is an encoding a column's values are written in without a dictionary
// (step 554). Its zero is none: the writer's own choice, a dictionary and PLAIN after
// it.
type Encoding int

const (
	EncodingPlain Encoding = iota + 1
	EncodingDeltaBinaryPacked
	EncodingDeltaLengthByteArray
	EncodingDeltaByteArray
	EncodingByteStreamSplit
)

func (e Encoding) String() string {
	switch e {
	case EncodingPlain:
		return "PLAIN"
	case EncodingDeltaBinaryPacked:
		return "DELTA_BINARY_PACKED"
	case EncodingDeltaLengthByteArray:
		return "DELTA_LENGTH_BYTE_ARRAY"
	case EncodingDeltaByteArray:
		return "DELTA_BYTE_ARRAY"
	case EncodingByteStreamSplit:
		return "BYTE_STREAM_SPLIT"
	}
	return "an unknown encoding"
}

// arrow is e as arrow-go names it, and the physical types its writer writes e for.
func (e Encoding) arrow() (parquet.Encoding, []parquet.Type, bool) {
	t := parquet.Types
	switch e {
	case EncodingPlain:
		return parquet.Encodings.Plain, []parquet.Type{t.Boolean, t.Int32, t.Int64, t.Int96, t.Float, t.Double,
			t.ByteArray, t.FixedLenByteArray}, true
	case EncodingDeltaBinaryPacked:
		return parquet.Encodings.DeltaBinaryPacked, []parquet.Type{t.Int32, t.Int64}, true
	case EncodingDeltaLengthByteArray:
		return parquet.Encodings.DeltaLengthByteArray, []parquet.Type{t.ByteArray}, true
	case EncodingDeltaByteArray:
		return parquet.Encodings.DeltaByteArray, []parquet.Type{t.ByteArray}, true
	case EncodingByteStreamSplit:
		return parquet.Encodings.ByteStreamSplit, []parquet.Type{t.Int32, t.Int64, t.Float, t.Double,
			t.FixedLenByteArray}, true
	}
	return 0, nil, false
}

// ColumnOptions are one column's write options, each nil where the file's hold
// (step 554). They apply to every leaf of the column: a Struct's fields, a List's
// elements.
type ColumnOptions struct {
	Compression *compress.Compression
	Level       *int
	Encoding    Encoding // zero for none
	Dictionary  *bool

	// BloomFPP writes a split-block bloom filter of each leaf's values in each row
	// group, for a false-positive rate of *BloomFPP, sized to the values (step 559).
	BloomFPP *float64
}

// codecLevels is the compression levels codec c takes, as Polars'
// compression_level has them: gzip's 0 to 9, Brotli's 0 to 11 and Zstandard's 1 to
// 22. A codec of no levels, uncompressed, Snappy or LZ4_RAW, takes none.
func codecLevels(c compress.Compression) (lo, hi int, ok bool) {
	switch c {
	case compress.Codecs.Gzip:
		return 0, 9, true
	case compress.Codecs.Brotli:
		return 0, 11, true
	case compress.Codecs.Zstd:
		return 1, 22, true
	}
	return 0, 0, false
}

// checkCodec refuses a codec arrow-go declares and cannot write. It is first used as
// the first row group starts, after the whole query has run, so it is asked here.
func checkCodec(c compress.Compression, column string) error {
	if _, err := compress.GetCodec(c); err != nil {
		where := ""
		if column != "" {
			where = " for column " + quote(column)
		}
		return uerr.Wrap(err, uerr.KindUnsupported, "sink_parquet",
			"cannot write %s compression%s", c, where).
			Hint("for LZ4, use compress.Codecs.Lz4Raw, the framing the Parquet spec now names; " +
				"Snappy, Gzip, Brotli and Zstd are supported too")
	}
	return nil
}

// checkLevel refuses a level codec c does not take.
func checkLevel(c compress.Compression, level int, column string) error {
	where := ""
	if column != "" {
		where = " for column " + quote(column)
	}
	lo, hi, ok := codecLevels(c)
	if !ok {
		return uerr.New(uerr.KindValue, "sink_parquet",
			"compression level %d%s: %s has no levels", level, where, c).
			Hint("levels are gzip's 0 to 9, Brotli's 0 to 11 and Zstandard's 1 to 22")
	}
	if level < lo || level > hi {
		return uerr.New(uerr.KindValue, "sink_parquet",
			"compression level %d%s is outside %s's %d to %d", level, where, c, lo, hi)
	}
	return nil
}

func quote(s string) string { return `"` + s + `"` }

// props is the writer properties of o for the file whose schema root is root, and
// its key-value metadata. Every option is checked against the schema first: a column
// it names, an encoding its leaves' types take, a level its codec takes. With no
// option set they are what the writer always wrote: the codec and statistics alone.
func (o WriteOptions) props(root *schema.GroupNode) ([]parquet.WriterProperty, error) {
	if err := checkCodec(o.Compression, ""); err != nil {
		return nil, err
	}
	props := []parquet.WriterProperty{
		parquet.WithCompression(o.Compression),
		parquet.WithStats(o.Stats),
	}
	if o.Level != nil {
		if err := checkLevel(o.Compression, *o.Level, ""); err != nil {
			return nil, err
		}
		props = append(props, parquet.WithCompressionLevel(*o.Level))
	}
	if o.PageSize != nil {
		if *o.PageSize <= 0 {
			return nil, uerr.New(uerr.KindValue, "sink_parquet", "a data page size of %d bytes", *o.PageSize).
				Hint("a page closes once its values pass the size; 1 MiB is the default")
		}
		props = append(props, parquet.WithDataPageSize(int64(*o.PageSize)))
	}
	if o.PageIndex {
		if !o.Stats {
			return nil, uerr.New(uerr.KindValue, "sink_parquet",
				"a page index asked for with statistics off: it is each page's statistics").
				Hint("leave WithStatistics on, or the page index off")
		}
		props = append(props, parquet.WithPageIndexEnabled(true))
	}
	if len(o.Columns) == 0 {
		return props, nil
	}

	// The leaves of each top-level column, in the schema's order.
	sch := schema.NewSchema(root)
	leaves := map[string][]*schema.Column{}
	for i := range sch.NumColumns() {
		c := sch.Column(i)
		top := c.ColumnPath()[0]
		leaves[top] = append(leaves[top], c)
	}
	names := slices.Sorted(maps.Keys(o.Columns))
	for _, name := range names {
		co := o.Columns[name]
		cols, ok := leaves[name]
		if !ok {
			return nil, uerr.New(uerr.KindSchema, "sink_parquet",
				"no column %q to write options for", name)
		}
		codec := o.Compression
		if co.Compression != nil {
			codec = *co.Compression
			if err := checkCodec(codec, name); err != nil {
				return nil, err
			}
		}
		if co.Level != nil {
			if err := checkLevel(codec, *co.Level, name); err != nil {
				return nil, err
			}
		}
		if co.BloomFPP != nil && !(*co.BloomFPP > 0 && *co.BloomFPP < 1) {
			return nil, uerr.New(uerr.KindValue, "sink_parquet",
				"column %q: a bloom filter's false-positive rate is %v, not between 0 and 1", name, *co.BloomFPP).
				Hint("0.01, one lookup in a hundred of a value not there reading its row group, is the usual rate")
		}
		var enc parquet.Encoding
		if co.Encoding != 0 {
			e, types, ok := co.Encoding.arrow()
			if !ok {
				return nil, uerr.New(uerr.KindValue, "sink_parquet",
					"column %q: encoding %d is not one ursus writes", name, int(co.Encoding))
			}
			if co.Dictionary != nil && *co.Dictionary {
				return nil, uerr.New(uerr.KindValue, "sink_parquet",
					"column %q: a dictionary and %s both asked for", name, co.Encoding).
					Hint("an encoding is the column's without a dictionary; ask for one or the other")
			}
			for _, c := range cols {
				if !slices.Contains(types, c.PhysicalType()) {
					return nil, uerr.New(uerr.KindUnsupported, "sink_parquet",
						"column %q: %s cannot hold %s values (leaf %s)", name, co.Encoding,
						c.PhysicalType(), c.ColumnPath())
				}
			}
			enc = e
		}
		for _, c := range cols {
			path := c.ColumnPath().String()
			if co.Compression != nil {
				props = append(props, parquet.WithCompressionFor(path, codec))
			}
			if co.Level != nil {
				props = append(props, parquet.WithCompressionLevelFor(path, *co.Level))
			}
			if co.Encoding != 0 {
				props = append(props, parquet.WithEncodingFor(path, enc), parquet.WithDictionaryFor(path, false))
			}
			if co.Dictionary != nil {
				props = append(props, parquet.WithDictionaryFor(path, *co.Dictionary))
			}
			if co.BloomFPP != nil {
				// Adaptive: sized to the distinct values each row group holds, up to
				// arrow-go's 1 MiB, rather than 1 MiB for every chunk.
				props = append(props, parquet.WithBloomFilterEnabledFor(path, true),
					parquet.WithBloomFilterFPPFor(path, *co.BloomFPP),
					parquet.WithAdaptiveBloomFilterEnabledFor(path, true))
			}
		}
	}
	return props, nil
}

// keyValues is the file's key-value metadata: the Arrow schema's, where arrow holds
// it, then o.Metadata's keys in order. Nil where both are empty, as before step 554.
func (o WriteOptions) keyValues(arrow *string) (metadata.KeyValueMetadata, error) {
	if arrow == nil && len(o.Metadata) == 0 {
		return nil, nil
	}
	meta := make(metadata.KeyValueMetadata, 0, len(o.Metadata)+1)
	if arrow != nil {
		if err := meta.Append(arrowSchemaKey, *arrow); err != nil {
			return nil, uerr.Wrap(err, uerr.KindInternal, "sink_parquet", "writing the Arrow schema")
		}
	}
	for _, k := range slices.Sorted(maps.Keys(o.Metadata)) {
		if k == arrowSchemaKey {
			return nil, uerr.New(uerr.KindValue, "sink_parquet",
				"metadata key %q is the Arrow schema's, which the writer writes itself", k)
		}
		if err := meta.Append(k, o.Metadata[k]); err != nil {
			return nil, uerr.Wrap(err, uerr.KindValue, "sink_parquet", "metadata key %q", k)
		}
	}
	return meta, nil
}
