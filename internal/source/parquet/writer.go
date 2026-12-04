package parquet

import (
	"io"
	"slices"
	"strings"
	"unicode/utf8"

	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/compress"
	"github.com/apache/arrow-go/v18/parquet/file"
	"github.com/apache/arrow-go/v18/parquet/schema"

	"github.com/advenn/ursus/dtype"
	"github.com/advenn/ursus/i128"
	"github.com/advenn/ursus/internal/data"
	"github.com/advenn/ursus/internal/uerr"
)

// WriteOptions configures a Parquet writer.
type WriteOptions struct {
	// Compression applied to every column. Snappy is the default because it is
	// what every reader supports and it costs almost nothing to decompress.
	Compression compress.Compression

	// RowGroupRows is the target row-group size. It is the unit of BOTH pruning
	// granularity and writer memory: a row group is buffered before it is flushed,
	// so a bigger number prunes better and costs more memory.
	RowGroupRows int

	// Stats writes column statistics. On by default — without them a reader cannot
	// prune anything, which throws away the main reason to use Parquet.
	Stats bool

	// Level is every column's compression level, or nil for the codec's own
	// (step 554).
	Level *int

	// Columns are options for a top-level column's leaves, by its name (step 554).
	Columns map[string]ColumnOptions

	// Metadata is key-value metadata written in the footer (step 554).
	Metadata map[string]string

	// FieldIDs are the field IDs of columns and nested fields (step 555).
	FieldIDs []FieldID

	// Maps are the paths of the Lists written as a MAP, as a field ID's path names a
	// column or a nested field (step 558).
	Maps [][]string

	// PageIndex writes a column index and an offset index of every column chunk
	// (step 561); PageSize, where set, is the bytes a data page closes past.
	PageIndex bool
	PageSize  *int
}

// DefaultWriteOptions returns Snappy, 128k-row groups, statistics on.
func DefaultWriteOptions() WriteOptions {
	return WriteOptions{
		Compression:  compress.Codecs.Snappy,
		RowGroupRows: 128 * 1024,
		Stats:        true,
	}
}

func (o WriteOptions) normalise() WriteOptions {
	if o.RowGroupRows <= 0 {
		o.RowGroupRows = 128 * 1024
	}
	return o
}

// Writer writes batches as Parquet.
//
// Memory is one ROW GROUP, not the whole result: arrow-go buffers a row group
// before flushing it, and this closes the group once RowGroupRows is reached. A
// query producing more data than fits in memory therefore writes correctly, which
// is the half of "larger than RAM" that Collect cannot give.
type Writer struct {
	w      *file.Writer
	closer io.Closer
	opts   WriteOptions
	schema *dtype.Schema

	rg   file.BufferedRowGroupWriter
	rows int

	maps mapPaths // the Lists written as a MAP (step 558)

	defs []int16 // reused per column
}

// NewWriter builds a writer for the given schema.
func NewWriter(w io.Writer, s *dtype.Schema, o WriteOptions) (*Writer, error) {
	o = o.normalise()

	ids, err := writeIDs(s, o.FieldIDs)
	if err != nil {
		return nil, err
	}
	maps, err := writeMaps(s, o.Maps)
	if err != nil {
		return nil, err
	}
	nodes := make(schema.FieldList, s.Len())
	for i, f := range s.All() {
		n, err := toNode(f, []string{f.Name}, nodeOpts{ids: ids, maps: maps})
		if err != nil {
			return nil, err
		}
		nodes[i] = n
	}
	root, err := schema.NewGroupNode("schema", parquet.Repetitions.Required, nodes, -1)
	if err != nil {
		return nil, uerr.Wrap(err, uerr.KindInternal, "sink_parquet", "building the schema")
	}

	// Every option is checked here, against the schema, before any work: a codec
	// arrow-go declares and cannot write (LZ4's Hadoop framing, LZO) is first used as
	// the first row group starts, after the whole query has run.
	wprops, err := o.props(root)
	if err != nil {
		return nil, err
	}
	props := parquet.NewWriterProperties(wprops...)
	// writeOnly, not w: arrow-go's file.Writer.Close type-asserts its destination to
	// io.Closer and closes it. That would close a caller's os.Stdout, and it makes
	// an outer `defer f.Close()` fail with "file already closed" — which is how this
	// was found. Hiding every method but Write keeps the close where it belongs.
	opts := []file.WriteOption{file.WithWriterProps(props)}
	var arrow *string
	if hasArray(s) {
		// An Array's size, in the footer, as Arrow's writers keep it (arrowschema.go).
		v, err := arrowSchemaValue(s, maps)
		if err != nil {
			return nil, err
		}
		arrow = &v
	}
	meta, err := o.keyValues(arrow)
	if err != nil {
		return nil, err
	}
	if meta != nil {
		opts = append(opts, file.WithWriteMetadata(meta))
	}
	pw, err := file.NewParquetWriterWithError(writeOnly{w}, root, opts...)
	if err != nil {
		return nil, uerr.Wrap(err, uerr.KindIO, "sink_parquet", "starting the file")
	}
	return &Writer{w: pw, opts: o, schema: s, maps: maps}, nil
}

// writeOnly hides everything but Write, so a destination that happens to be an
// io.Closer is not closed by the library that was only asked to write to it.
type writeOnly struct{ w io.Writer }

func (o writeOnly) Write(p []byte) (int, error) { return o.w.Write(p) }

// WriteBatch appends a batch, flushing a row group when the target is reached.
func (w *Writer) WriteBatch(b *data.Batch) error {
	if !w.schema.Equal(b.Schema()) {
		return uerr.Internalf("sink_parquet: batch schema %s does not match %s",
			b.Schema(), w.schema)
	}
	if b.Rows() == 0 {
		return nil
	}
	// A row with no cells has no column chunk to hold it, and the file came back as
	// no rows at all: (3, 0) written, (0, 0) read. The CSV writer refuses the same.
	if b.NumCols() == 0 {
		return uerr.New(uerr.KindValue, "sink_parquet",
			"a frame with no columns cannot be written to Parquet: its %d rows have no cells", b.Rows()).
			Hint("select at least one column before writing")
	}

	// A batch is SPLIT at row-group boundaries rather than appended whole.
	//
	// Appending whole means RowGroupRows is only honoured where a batch happens to
	// end: one 500-row batch with a 50-row target produced a single 500-row group,
	// and the option silently did nothing. Row-group size is the granularity of
	// pruning, so a writer that ignores it hands the reader a file it cannot skip
	// anything in — which is most of the reason to use Parquet at all.
	for off := 0; off < b.Rows(); {
		if w.rg == nil {
			// The Checked form, which returns an error.
			rg, err := w.w.AppendBufferedRowGroupChecked()
			if err != nil {
				return uerr.Wrap(err, uerr.KindIO, "sink_parquet", "starting a row group")
			}
			w.rg, w.rows = rg, 0
		}
		n := min(b.Rows()-off, w.opts.RowGroupRows-w.rows)
		if err := w.appendRows(b.Slice(off, n)); err != nil {
			return err
		}
		off += n
		w.rows += n
		if w.rows >= w.opts.RowGroupRows {
			if err := w.flush(); err != nil {
				return err
			}
		}
	}
	return nil
}

func (w *Writer) appendRows(b *data.Batch) error {
	// rg.Column counts LEAVES, not columns: a struct has one per field.
	leaf := 0
	for _, c := range b.Columns() {
		leaves, err := shred(c, w.maps)
		if err != nil {
			return err
		}
		for _, l := range leaves {
			cw, err := w.rg.Column(leaf)
			if err != nil {
				return uerr.Wrap(err, uerr.KindIO, "sink_parquet",
					"opening column %q", c.Name())
			}
			leaf++
			if err := writeColumn(cw, l); err != nil {
				return err
			}
		}
	}
	return nil
}

// leafData is one Parquet leaf column's contents for a batch: the column its values
// come from, the indices of its PRESENT values in order, and its levels.
type leafData struct {
	col  *data.Column
	rows []int
	defs []int16
	reps []int16 // nil for a leaf with no repeated ancestor
}

// shred splits a top-level column into its Parquet leaves, with the definition and
// repetition levels of the schema toNode built for it (Dremel's encoding):
//
//	flat leaf        def 1 present, 0 null
//	struct field     def 2 present, 1 a null field, 0 a null struct
//	list element     def 3 present, 2 a null element, 1 an empty list, 0 a null list;
//	                 rep 0 for a row's first level, 1 for the elements after it
//
// A null or empty list still contributes one level and no value: the levels say
// what is absent, and the values hold only what is present, which is how the
// reader's level machine — listCol's four states — reads them back.
//
// Nested deeper, the same holds at every node (step 556): each OPTIONAL node adds one
// to the definition level where it is present, a list's repeated group one more where
// it holds an element, and that group one to the repetition level of every element
// after its list's first. shredder walks a row down the column's tree.
//
// A List that maps names is a MAP (step 558): its entry is the repeated group itself
// and its key REQUIRED, so neither adds a definition level, and a null entry or key,
// which a MAP cannot hold, is refused.
func shred(c *data.Column, maps mapPaths) ([]leafData, error) {
	n := c.Len()
	if c.DType().IsNested() {
		s := &shredder{maps: maps}
		root := s.plan(c, []string{c.Name()}, false)
		for row := range n {
			s.value(root, row, 0, 0, 0)
			if s.err != nil {
				return nil, s.err
			}
		}
		out := make([]leafData, len(s.leaves))
		for i, l := range s.leaves {
			out[i] = *l
		}
		return out, nil
	}

	l := leafData{col: c, defs: make([]int16, n)}
	for row := range n {
		if c.IsValid(row) {
			l.defs[row] = 1
			l.rows = append(l.rows, row)
		}
	}
	return []leafData{l}, nil
}

// shredNode is a node of a nested column as shredder walks it: a Struct's fields, a
// List's or an Array's element, or a leaf.
type shredNode struct {
	col   *data.Column
	lists data.ListAccessor // a List's or an Array's
	list  bool
	kids  []*shredNode
	leaf  *leafData
	// repeated is whether a leaf is under a list, and has repetition levels.
	repeated bool
	// required is a node written REQUIRED, a MAP's entry and its key: it adds no
	// definition level, and a null in it is refused, the map and what it is named.
	required      bool
	mapName, what string
}

type shredder struct {
	leaves []*leafData
	maps   mapPaths
	err    error // the first null a REQUIRED node holds
}

// plan is the tree of c, at path, its leaves in the order toNode writes them.
func (s *shredder) plan(c *data.Column, path []string, repeated bool) *shredNode {
	n := &shredNode{col: c, repeated: repeated}
	switch dt := c.DType(); {
	case dt.ID() == dtype.TypeStruct:
		for i, f := range c.Fields() {
			n.kids = append(n.kids, s.plan(f, slices.Concat(path, []string{dt.Fields()[i].Name}), repeated))
		}
	case dt.IsListLike():
		n.list, n.lists = true, c.Lists()
		e := s.plan(n.lists.Child(), slices.Concat(path, []string{elementSegment}), true)
		n.kids = []*shredNode{e}
		if s.maps.has(path) {
			// A MAP's entry is its repeated group, and its key REQUIRED (nestedNode).
			name := strings.Join(path, ".")
			e.required, e.mapName, e.what = true, name, "entry"
			k := e.kids[0]
			k.required, k.mapName, k.what = true, name, "key"
		}
	default:
		n.leaf = &leafData{col: c}
		s.leaves = append(s.leaves, n.leaf)
	}
	return n
}

// value shreds row i of n, whose parent is present at the definition level def, the
// first level it gives at the repetition level rep, under rl lists.
func (s *shredder) value(n *shredNode, i int, def, rep, rl int16) {
	if s.err != nil {
		return
	}
	if !n.col.IsValid(i) {
		if n.required {
			s.err = uerr.New(uerr.KindValue, "sink_parquet",
				"map %q holds a null %s, which a Parquet MAP cannot hold", n.mapName, n.what).
				Hint("drop the null %ss first, or write the column without WithParquetMap, as a list of structs",
					n.what)
			return
		}
		s.absent(n, def, rep)
		return
	}
	if !n.required {
		def++ // n itself, OPTIONAL
	}
	switch {
	case n.leaf != nil:
		n.emit(def, rep)
		n.leaf.rows = append(n.leaf.rows, i)
	case n.list:
		start, end, _ := n.lists.Get(i)
		if start == end {
			s.absent(n.kids[0], def, rep)
			return
		}
		for k := start; k < end; k++ {
			r := rl + 1
			if k == start {
				r = rep
			}
			// def+1: the repeated group, which holds an element.
			s.value(n.kids[0], int(k), def+1, r, rl+1)
		}
	default:
		for _, k := range n.kids {
			s.value(k, i, def, rep, rl)
		}
	}
}

// absent gives every leaf under n the one level of a value that stops above it.
func (s *shredder) absent(n *shredNode, def, rep int16) {
	if n.leaf != nil {
		n.emit(def, rep)
		return
	}
	for _, k := range n.kids {
		s.absent(k, def, rep)
	}
}

func (n *shredNode) emit(def, rep int16) {
	n.leaf.defs = append(n.leaf.defs, def)
	if n.repeated {
		n.leaf.reps = append(n.leaf.reps, rep)
	}
}

func (w *Writer) flush() error {
	if w.rg == nil {
		return nil
	}
	if err := w.rg.Close(); err != nil {
		return uerr.Wrap(err, uerr.KindIO, "sink_parquet", "closing a row group")
	}
	w.rg = nil
	w.rows = 0
	return nil
}

// Close flushes the final row group and writes the footer. Without the footer the
// file is not a Parquet file at all, so this is not optional.
func (w *Writer) Close() error {
	if err := w.flush(); err != nil {
		w.w.Close()
		return err
	}
	if err := w.w.Close(); err != nil {
		return uerr.Wrap(err, uerr.KindIO, "sink_parquet", "writing the footer")
	}
	return nil
}

func writeColumn(cw file.ColumnChunkWriter, l leafData) error {
	c := l.col

	switch t := cw.(type) {
	case *file.BooleanColumnChunkWriter:
		s, err := data.TypedColumn[bool](c)
		if err != nil {
			return err
		}
		return writeVals(t, l, func(row int) bool { v, _ := s.Get(row); return v })

	case *file.Int32ColumnChunkWriter:
		return writeInt32(t, l)

	case *file.Int64ColumnChunkWriter:
		return writeInt64(t, l)

	case *file.Float32ColumnChunkWriter:
		s, err := data.TypedColumn[float32](c)
		if err != nil {
			return err
		}
		return writeVals(t, l, func(row int) float32 { v, _ := s.Get(row); return v })

	case *file.Float64ColumnChunkWriter:
		s, err := data.TypedColumn[float64](c)
		if err != nil {
			return err
		}
		return writeVals(t, l, func(row int) float64 { v, _ := s.Get(row); return v })

	case *file.ByteArrayColumnChunkWriter:
		s, err := data.TypedColumn[string](c)
		if err != nil {
			return err
		}
		// A Parquet STRING is UTF-8 by the spec, and Polars and DuckDB refuse a file
		// whose STRING is not (audit.md I20). A String column can hold any bytes —
		// a CSV field, a Go string — so it is checked here, where the promise is
		// made; a Binary column is the way to write bytes as they are.
		if id := c.DType().ID(); id == dtype.TypeString || id == dtype.TypeCategorical {
			for _, row := range l.rows {
				if v, _ := s.Get(row); !utf8.ValidString(v) {
					return uerr.New(uerr.KindValue, "sink_parquet",
						"column %q holds a value that is not UTF-8, %q, and a Parquet "+
							"STRING must be", c.Name(), v).
						Hint("to write its bytes as they are, cast it first: .Cast(ursus.Binary)")
				}
			}
		}
		return writeVals(t, l, func(row int) parquet.ByteArray {
			v, _ := s.Get(row)
			return parquet.ByteArray(v)
		})

	case *file.FixedLenByteArrayColumnChunkWriter:
		s, err := data.TypedColumn[i128.Int128](c)
		if err != nil {
			return err
		}
		// Two's-complement big-endian, which is what Parquet's DECIMAL wants. Note
		// this is NOT i128.AppendBigEndian, which flips the sign bit so that byte
		// order matches value order — right for a sort key, wrong for a file format.
		return writeVals(t, l, func(row int) parquet.FixedLenByteArray {
			v, _ := s.Get(row)
			var buf [16]byte
			putI128BE(buf[:], v)
			return buf[:]
		})

	default:
		return uerr.New(uerr.KindUnsupported, "sink_parquet",
			"no writer for column %q of type %s", c.Name(), c.DType())
	}
}

// batchWriter is the WriteBatch shape shared by every typed column chunk writer.
type batchWriter[T any] interface {
	WriteBatch(values []T, defLevels, repLevels []int16) (int64, error)
}

// writeVals writes only the NON-NULL values, which is what a Parquet column chunk
// contains. The definition levels carry the nulls; the values array has no gaps.
//
// Writing a placeholder for a null would shift every value after it on read, since
// the reader maps the i'th value to the i'th SET definition level. It is the same
// packing trap as on the read side, in the other direction.
func writeVals[T any](cw batchWriter[T], l leafData, get func(int) T) error {
	vals := make([]T, 0, len(l.rows))
	for _, row := range l.rows {
		vals = append(vals, get(row))
	}
	if _, err := cw.WriteBatch(vals, l.defs, l.reps); err != nil {
		return uerr.Wrap(err, uerr.KindIO, "sink_parquet", "writing column %q", l.col.Name())
	}
	return nil
}

// writeInt32 narrows the small integer types, which Parquet stores as INT32 and
// distinguishes only by the logical annotation toNode attached.
func writeInt32(cw *file.Int32ColumnChunkWriter, l leafData) error {
	c := l.col
	switch c.DType().ID() {
	case dtype.TypeNull:
		// Only levels: shred found no valid row, so there is no value to write.
		return writeVals(cw, l, func(int) int32 { return 0 })
	case dtype.TypeInt8:
		return narrow[int8](cw, l)
	case dtype.TypeInt16:
		return narrow[int16](cw, l)
	case dtype.TypeInt32, dtype.TypeDate:
		return narrow[int32](cw, l)
	case dtype.TypeUint8:
		return narrow[uint8](cw, l)
	case dtype.TypeUint16:
		return narrow[uint16](cw, l)
	case dtype.TypeUint32:
		return narrow[uint32](cw, l)
	case dtype.TypeTime:
		// TIME(MILLIS) is the one temporal type Parquet puts on INT32, and ursus
		// stores every Time as int64 ticks — so this narrows where Date, whose ursus
		// storage is already 32 bits, does not. narrow[int32] cannot do it: Values
		// checks the column's PHYSICAL id, which is Int64 here.
		//
		// The bare `int32(v)` this used to be is the construct step 49 replaced in
		// rescaleTemporal, where it was "a silently wrapped date". Here it also wrote
		// an out-of-spec TIME(MILLIS): Parquet's range is 0..86_399_999 and nothing
		// bounded the tick.
		//
		// Step 57 makes the value always fit, by wrapping at both producers, so this
		// guard is a PROOF rather than a repair — and that is the right order. It is
		// reachable only through a Time column that never went near a cast or the
		// arithmetic kernel, which is exactly the case a future source could produce.
		perDay, ok := dtype.TicksPerDay(c.DType())
		if !ok {
			return uerr.Internalf("sink_parquet: %s has no tick length", c.DType())
		}
		s, err := data.TypedColumn[int64](c)
		if err != nil {
			return err
		}
		for row := range c.Len() {
			v, valid := s.Get(row)
			if valid && (v < 0 || v >= perDay) {
				return uerr.New(uerr.KindValue, "sink_parquet",
					"time %s at row %d is outside [0, 24h) and cannot be written as "+
						"TIME(MILLIS)", dtype.FormatTemporal(c.DType(), v), row).
					Hint("a Time is a time of day; this column holds tick %d", v)
			}
		}
		return writeVals(cw, l, func(row int) int32 {
			v, _ := s.Get(row)
			return int32(v)
		})
	default:
		return uerr.Internalf("sink_parquet: %s mapped to INT32", c.DType())
	}
}

func writeInt64(cw *file.Int64ColumnChunkWriter, l leafData) error {
	c := l.col
	switch c.DType().ID() {
	case dtype.TypeInt64, dtype.TypeDatetime, dtype.TypeDuration:
		// The three temporal types are int64 tick counts at 64 bits, and their
		// Physical() is Int64, so narrow[int64] reads them unchanged — the logical
		// type in the schema is what tells a reader what the ticks mean. Duration
		// never reaches here today because toNode refuses it; it is listed so that
		// enabling it is a one-line change in one place rather than two.
		return narrow[int64](cw, l)
	case dtype.TypeTime:
		return narrow[int64](cw, l)
	case dtype.TypeUint64:
		s, err := data.TypedColumn[uint64](c)
		if err != nil {
			return err
		}
		// A uint64 above 2^63 wraps to a negative int64. That is exactly how Parquet
		// stores UINT_64, and the UINT_64 annotation is what tells a reader to
		// reinterpret it.
		return writeVals(cw, l, func(row int) int64 { v, _ := s.Get(row); return int64(v) })
	default:
		return uerr.Internalf("sink_parquet: %s mapped to INT64", c.DType())
	}
}

type pqInt interface {
	~int8 | ~int16 | ~int32 | ~int64 | ~uint8 | ~uint16 | ~uint32
}

func narrow[T interface {
	data.Fixed
	pqInt
}, W int32 | int64](cw batchWriter[W], l leafData) error {
	s, err := data.TypedColumn[T](l.col)
	if err != nil {
		return err
	}
	return writeVals(cw, l, func(row int) W { v, _ := s.Get(row); return W(v) })
}

// putI128BE writes a 16-byte big-endian two's-complement encoding.
func putI128BE(b []byte, v i128.Int128) {
	hi, lo := uint64(v.Hi), v.Lo
	for i := range 8 {
		b[i] = byte(hi >> (56 - 8*i))
		b[8+i] = byte(lo >> (56 - 8*i))
	}
}
