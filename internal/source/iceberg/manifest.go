package iceberg

import (
	"context"
	"os"
	"strings"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/avro"

	"github.com/advenn/ursus/internal/uerr"
)

// A snapshot's data files, from its manifest list and manifests: Avro files, read
// through arrow-go's arrow/avro, as the maintainer chose after step 563's spike.
//
// A manifest list names the snapshot's manifests, a manifest its files, each entry
// added, existing or deleted (status 2), which a scan of the snapshot does not read.
// A manifest of deletes (content 1), and a delete file in a manifest (a data file of
// content 1 or 2), are refused: reading a table's deletes is I4 of the scope, and a
// scan that passed them over would return rows the table has deleted. A data file of
// another format than Parquet is refused too.

// DataFiles is the paths of the Parquet files snapshot s of t holds, in its
// manifests' order.
func (t *Table) DataFiles(ctx context.Context, s *Snapshot) ([]string, error) {
	manifests := s.Manifests
	if s.ManifestList != "" {
		recs, err := readAvro(ctx, s.ManifestList)
		if err != nil {
			return nil, err
		}
		defer release(recs)
		manifests = nil
		for _, rec := range recs {
			paths, content := column(rec, "manifest_path"), column(rec, "content")
			if paths == nil {
				return nil, notManifest(s.ManifestList, "manifest_path")
			}
			for i := range int(rec.NumRows()) {
				switch c := intAt(content, i); {
				case c < 0:
					return nil, notManifest(s.ManifestList, "an integer content")
				case c != 0:
					return nil, deletes(t.Path)
				}
				manifests = append(manifests, paths.ValueStr(i))
			}
		}
	}
	var files []string
	for _, m := range manifests {
		recs, err := readAvro(ctx, m)
		if err != nil {
			return nil, err
		}
		for _, rec := range recs {
			status, df := column(rec, "status"), column(rec, "data_file")
			st, ok := df.(*array.Struct)
			if status == nil || !ok {
				release(recs)
				return nil, notManifest(m, "status and data_file")
			}
			path, format, content := field(st, "file_path"), field(st, "file_format"), field(st, "content")
			if path == nil || format == nil {
				release(recs)
				return nil, notManifest(m, "data_file.file_path and file_format")
			}
			for i := range int(rec.NumRows()) {
				st, c := intAt(status, i), intAt(content, i)
				if st < 0 || c < 0 {
					release(recs)
					return nil, notManifest(m, "an integer status and content")
				}
				if st == 2 {
					continue // deleted from the table by this snapshot
				}
				if c != 0 {
					release(recs)
					return nil, deletes(t.Path)
				}
				if f := format.ValueStr(i); !strings.EqualFold(f, "parquet") {
					release(recs)
					return nil, uerr.New(uerr.KindUnsupported, "scan_iceberg",
						"%s is a %s file; ursus reads an Iceberg table's Parquet files", path.ValueStr(i), f)
				}
				p, err := LocalPath(path.ValueStr(i))
				if err != nil {
					release(recs)
					return nil, err
				}
				files = append(files, p)
			}
		}
		release(recs)
	}
	return files, nil
}

func deletes(meta string) error {
	return uerr.New(uerr.KindUnsupported, "scan_iceberg",
		"%s's snapshot has delete files, which ursus does not apply yet", meta).
		Hint("reading a table's position and equality deletes is to come before 0.9.0")
}

func notManifest(path, what string) error {
	return uerr.New(uerr.KindValue, "scan_iceberg", "%s has no %s: it is not an Iceberg manifest", path, what)
}

// readAvro is the records of the Avro file at uri.
func readAvro(ctx context.Context, uri string) ([]arrow.RecordBatch, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	p, err := LocalPath(uri)
	if err != nil {
		return nil, err
	}
	f, err := os.Open(p)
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
