package iceberg

import (
	"context"
	"io/fs"
	"strings"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/avro"

	"github.com/advenn/ursus/internal/source/parquet"
	"github.com/advenn/ursus/internal/uerr"
)

// A snapshot's files, from its manifest list and manifests: Avro files, read through
// arrow-go's arrow/avro, as the maintainer chose after step 563's spike.
//
// A manifest list names the snapshot's manifests, each of data files (content 0) or
// of delete files (content 1, step 566), with the sequence number its entries inherit
// where they give none. A manifest names its files, each entry added, existing or
// deleted (status 2), which a scan of the snapshot does not read. A data file is read
// in Parquet; a delete file is format v2's position or equality deletes in Parquet.
// v3's deletion vectors (Puffin), and files in Avro or ORC, are refused.

// DataFile is a data file a snapshot holds, with what its manifest entry says of it.
type DataFile struct {
	Path  string // its name in the table's storage (Table.Name): a local path, or a path in an fs.FS
	URI   string // file_path as the manifest gives it, the name a position delete gives
	Seq   int64  // its data sequence number, which decides the deletes that apply
	Spec  int    // the ID of the partition spec it was written under; -1 where unknown
	Part  string // its partition values, as a key equal for two files of one partition
	Rows  int64  // its record count; -1 where unknown
	Facts map[string]parquet.ColumnFacts
}

// DeleteFile is a delete file a snapshot holds (step 566): position deletes, rows of
// file_path and pos, or equality deletes, rows of the columns of Equality's field
// IDs, each deleting the rows of equal values.
type DeleteFile struct {
	Path     string
	URI      string
	Equality []int32 // the field IDs of an equality delete; nil for a position delete
	Seq      int64
	Spec     int
	Part     string
	Global   bool // written under an unpartitioned spec: an equality delete of every partition
}

// Files is the files a snapshot holds.
type Files struct {
	Data    []DataFile
	Deletes []DeleteFile
	FS      fs.FS // the file system their paths are in, nil for the local one
}

// manifestRef is a manifest a snapshot holds: its content, data or deletes; the ID
// of the partition spec its files were written under, nil where the manifest list
// does not say; and the sequence number its entries inherit.
type manifestRef struct {
	path    string
	content int64
	specID  *int
	seq     int64
}

// Files is the files snapshot s of t holds, in its manifests' order, each data file
// with its facts by the column names of schema sch, the schema the scan reads.
func (t *Table) Files(ctx context.Context, s *Snapshot, sch *Schema) (*Files, error) {
	var manifests []manifestRef
	for _, m := range s.Manifests {
		manifests = append(manifests, manifestRef{path: m})
	}
	if s.ManifestList != "" {
		recs, err := t.readAvro(ctx, s.ManifestList)
		if err != nil {
			return nil, err
		}
		defer release(recs)
		manifests = nil
		for _, rec := range recs {
			paths, content := column(rec, "manifest_path"), column(rec, "content")
			specs, seqs := column(rec, "partition_spec_id"), column(rec, "sequence_number")
			if paths == nil {
				return nil, notManifest(s.ManifestList, "manifest_path")
			}
			for i := range int(rec.NumRows()) {
				ref := manifestRef{path: paths.ValueStr(i), content: intAt(content, i), seq: intAt(seqs, i)}
				if ref.content < 0 || ref.content > 1 || ref.seq < 0 {
					return nil, notManifest(s.ManifestList, "an integer content and sequence number")
				}
				if specs != nil && !specs.IsNull(i) {
					if id := intAt(specs, i); id >= 0 {
						v := int(id)
						ref.specID = &v
					}
				}
				manifests = append(manifests, ref)
			}
		}
	}
	cols := columnsOf(sch)
	out := &Files{FS: t.FS}
	for _, m := range manifests {
		recs, err := t.readAvro(ctx, m.path)
		if err != nil {
			return nil, err
		}
		err = t.manifestFiles(m, recs, cols, out)
		release(recs)
		if err != nil {
			return nil, err
		}
	}
	return out, nil
}

// manifestFiles adds the live files of manifest m's records to out.
func (t *Table) manifestFiles(m manifestRef, recs []arrow.RecordBatch, cols map[int32]tableCol, out *Files) error {
	spec, specOK := t.spec(m.specID)
	specID := -1
	switch {
	case m.specID != nil && specOK:
		specID = *m.specID
	case specOK && t.Meta.DefaultSpecID != nil:
		specID = *t.Meta.DefaultSpecID
	case specOK:
		specID = 0
	}
	if !specOK {
		spec = nil
	}
	for _, rec := range recs {
		status, df, seqs := column(rec, "status"), column(rec, "data_file"), column(rec, "sequence_number")
		st, ok := df.(*array.Struct)
		if status == nil || !ok {
			return notManifest(m.path, "status and data_file")
		}
		fpath, format, content := field(st, "file_path"), field(st, "file_format"), field(st, "content")
		if fpath == nil || format == nil {
			return notManifest(m.path, "data_file.file_path and file_format")
		}
		part, _ := field(st, "partition").(*array.Struct)
		eqIDs := field(st, "equality_ids")
		for i := range int(rec.NumRows()) {
			stat, c := intAt(status, i), intAt(content, i)
			if stat < 0 || c < 0 {
				return notManifest(m.path, "an integer status and content")
			}
			if stat == 2 {
				continue // deleted from the table by this snapshot
			}
			// A data sequence number of none is inherited from the manifest's.
			seq := m.seq
			if seqs != nil && !seqs.IsNull(i) {
				if seq = intAt(seqs, i); seq < 0 {
					return notManifest(m.path, "an integer sequence number")
				}
			}
			uri := fpath.ValueStr(i)
			p, err := t.Name(uri)
			if err != nil {
				return err
			}
			f := strings.ToLower(format.ValueStr(i))
			switch {
			case m.content == 0 && c != 0, m.content == 1 && c != 1 && c != 2:
				return notManifest(m.path, "files of its own content alone")
			case f == "puffin":
				return uerr.New(uerr.KindUnsupported, "scan_iceberg",
					"%s's snapshot has deletion vectors (%s), which ursus does not apply yet", t.Path, uri).
					Hint("format v3's deletion vectors are to come in a later release; v2's position and equality deletes are applied")
			case f != "parquet":
				return uerr.New(uerr.KindUnsupported, "scan_iceberg",
					"%s is a %s file; ursus reads an Iceberg table's Parquet files", uri, format.ValueStr(i))
			}
			key := partKey(part, i)
			if c == 0 {
				rows := int64(-1)
				if v, ok := ordinal(field(st, "record_count"), i); ok && v >= 0 {
					rows = v
				}
				out.Data = append(out.Data, DataFile{Path: p, URI: uri, Seq: seq, Spec: specID, Part: key, Rows: rows,
					Facts: factsOf(st, i, cols, spec)})
				continue
			}
			d := DeleteFile{Path: p, URI: uri, Seq: seq, Spec: specID, Part: key, Global: specOK && len(spec) == 0}
			if c == 2 {
				if d.Equality = intList(eqIDs, i); len(d.Equality) == 0 {
					return notManifest(m.path, "the equality_ids of an equality delete")
				}
			}
			out.Deletes = append(out.Deletes, d)
		}
	}
	return nil
}

// partKey is row i of a manifest's partition record as a key: two files of one spec
// have equal keys exactly where their partition values are equal, a null apart from
// every value.
func partKey(part *array.Struct, i int) string {
	if part == nil {
		return ""
	}
	var b strings.Builder
	for j := range part.NumField() {
		f := part.Field(j)
		if f.IsNull(i) {
			b.WriteString("\x00")
		} else {
			b.WriteString("\x01" + f.ValueStr(i))
		}
		b.WriteString("\x02")
	}
	return b.String()
}

// intList is row i of a list of int field IDs; nil where it is absent, null, or not
// of integers.
func intList(a arrow.Array, i int) []int32 {
	l, ok := a.(*array.List)
	if !ok || l.IsNull(i) {
		return nil
	}
	start, end := l.ValueOffsets(i)
	vals := l.ListValues()
	if start < 0 || end < start || end > int64(vals.Len()) {
		return nil
	}
	var out []int32
	for j := int(start); j < int(end); j++ {
		v, ok := ordinal(vals, j)
		if !ok || v < 0 || v > 1<<31-1 {
			return nil
		}
		out = append(out, int32(v))
	}
	return out
}

// Applied is, for each data file of fs, the indexes in fs.Deletes of the delete files
// that apply to it, as Iceberg's spec has them: a position delete to a data file of a
// data sequence number not above its own, a position naming the file (which the scan
// matches); an equality delete to a data file of a sequence number below its own, in
// the same partition of the same spec, or in any where the delete was written
// unpartitioned. An equality delete whose partition cannot be told is refused: applied
// everywhere it would delete rows the table holds, and nowhere keep rows it deleted.
func (fs *Files) Applied() ([][]int, error) {
	out := make([][]int, len(fs.Data))
	for j, del := range fs.Deletes {
		if del.Equality != nil && !del.Global && del.Spec < 0 {
			return nil, uerr.New(uerr.KindUnsupported, "scan_iceberg",
				"the equality delete %s names a partition spec the table does not hold", del.URI)
		}
		for i, d := range fs.Data {
			switch {
			case del.Equality == nil:
				if del.Seq >= d.Seq {
					out[i] = append(out[i], j)
				}
			case del.Seq > d.Seq:
				if del.Global || (d.Spec == del.Spec && d.Part == del.Part) {
					out[i] = append(out[i], j)
				} else if d.Spec < 0 {
					return nil, uerr.New(uerr.KindUnsupported, "scan_iceberg",
						"the data file %s names a partition spec the table does not hold", d.URI)
				}
			}
		}
	}
	return out, nil
}

func notManifest(path, what string) error {
	return uerr.New(uerr.KindValue, "scan_iceberg", "%s has no %s: it is not an Iceberg manifest", path, what)
}

// readAvro is the records of the Avro file at uri, a local file.
func readAvro(ctx context.Context, uri string) ([]arrow.RecordBatch, error) {
	return (&Table{}).readAvro(ctx, uri)
}

// readAvro is the records of the Avro file at uri, in the table's storage.
func (t *Table) readAvro(ctx context.Context, uri string) ([]arrow.RecordBatch, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	p, err := t.Name(uri)
	if err != nil {
		return nil, err
	}
	f, err := t.open(p)
	if err != nil {
		return nil, uerr.Wrap(err, uerr.KindIO, "scan_iceberg", "opening %s", uri)
	}
	defer f.Close()
	r, err := avro.NewOCFReader(f)
	if err != nil {
		return nil, uerr.Wrap(err, uerr.KindValue, "scan_iceberg", "reading %s", uri)
	}
	defer r.Close()
	var recs []arrow.RecordBatch
	for r.Next() {
		rec := r.RecordBatch()
		rec.Retain()
		recs = append(recs, rec)
	}
	if err := r.Err(); err != nil {
		release(recs)
		return nil, uerr.Wrap(err, uerr.KindValue, "scan_iceberg", "reading %s", uri)
	}
	return recs, nil
}

func release(recs []arrow.RecordBatch) {
	for _, r := range recs {
		r.Release()
	}
}

// column is rec's column name, or nil.
func column(rec arrow.RecordBatch, name string) arrow.Array {
	if idx := rec.Schema().FieldIndices(name); len(idx) > 0 {
		return rec.Column(idx[0])
	}
	return nil
}

// field is struct st's field name, or nil.
func field(st *array.Struct, name string) arrow.Array {
	if i, ok := st.DataType().(*arrow.StructType).FieldIdx(name); ok {
		return st.Field(i)
	}
	return nil
}

// intAt is row i of an integer column; 0 where the column is absent, as format v1's
// content is, or the row null; -1 where the column is not of integers, which the
// caller refuses rather than read as 0: a deleted entry read as added, or a delete
// file as data, would return rows the table does not hold.
func intAt(a arrow.Array, i int) int64 {
	if a == nil || a.IsNull(i) {
		return 0
	}
	switch c := a.(type) {
	case *array.Int32:
		return int64(c.Value(i))
	case *array.Int64:
		return c.Value(i)
	}
	return -1
}
