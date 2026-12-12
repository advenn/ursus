package ursus

import (
	"context"
	"fmt"
	"io/fs"
	"math"
	"time"

	"github.com/advenn/ursus/dtype"
	"github.com/advenn/ursus/internal/source/iceberg"
	"github.com/advenn/ursus/internal/source/parquet"
	"github.com/advenn/ursus/internal/uerr"
)

// IcebergOption configures ScanIceberg. New in 0.9.0.
type IcebergOption func(*icebergCfg)

type icebergCfg struct {
	snapshot *int64
	asOf     *time.Time
}

// WithIcebergSnapshot reads the table's snapshot of ID id, in that snapshot's schema,
// rather than its current one. New in 0.9.0.
func WithIcebergSnapshot(id int64) IcebergOption {
	return func(c *icebergCfg) { c.snapshot = &id }
}

// WithIcebergAsOf reads the snapshot that was the table's current one at t, in that
// snapshot's schema: time travel. New in 0.9.0.
func WithIcebergAsOf(t time.Time) IcebergOption {
	return func(c *icebergCfg) { c.asOf = &t }
}

// ScanIceberg reads an Apache Iceberg table: its current snapshot, or the one
// WithIcebergSnapshot or WithIcebergAsOf asks for. location is the table's directory,
// whose metadata/ holds its metadata files, or one metadata file. The table's
// metadata, snapshot and manifests are read now, under ctx; its data files are read
// lazily, as ScanParquet reads files, every filter and projection reaching them. A
// filter skips the data files their manifest entries rule out, before any is opened:
// by their partition values, under the identity, bucket, truncate, year, month, day
// and hour transforms, and by their columns' bounds and null counts.
//
// Columns are matched to the data files by field ID, as Iceberg matches them, so a
// table whose schema has evolved reads in the snapshot's schema: a column renamed or
// reordered is read under its name in the table; a column added after a file was
// written is null in that file's rows; a dropped one is not read; an int promoted to
// a long, and a float to a double, are widened. Format versions 1 and 2 are read,
// their Parquet data files.
//
// Format v2's deletes are applied (step 566): a position delete drops the rows it
// names of a file, an equality delete the rows whose values in its columns equal one
// of its rows', a null equal to a null, each to the files Iceberg's sequence numbers
// and partitions apply it to. A file of position deletes is read whole, a filter
// reaching it only once its rows are numbered.
//
// Refused, as an unsupported error, until a later step reads them: v3's deletion
// vectors and data files in Avro or ORC. A table in object storage (s3:, gs:, abfs:)
// is read through ScanIcebergFS, over an fs.FS of the caller's. A field nested in a
// struct, a list or a map is matched by name,
// not by field ID; a decimal whose precision a file holds narrower than the table's
// is refused. New in 0.9.0.
func ScanIceberg(ctx context.Context, location string, opts ...IcebergOption) (*LazyFrame, error) {
	var c icebergCfg
	for _, o := range opts {
		o(&c)
	}
	t, err := iceberg.Load(ctx, location)
	if err != nil {
		return nil, err
	}
	return scanIcebergTable(ctx, t, c, "iceberg table "+location)
}

// ScanIcebergFS reads the Apache Iceberg table at dir in fsys, as ScanIceberg reads
// one at a path: dir is the table's directory, whose metadata/ holds its metadata
// files, or one metadata file under it. Every file is read through fsys, data files
// as ScanParquetFS reads them, through ReadAt where fsys's files have it.
//
// A table's metadata names its files by URIs under the table's location, s3://
// or file: ones, as the writer saw them. Each is read at its path below that
// location, under dir, whatever its scheme: a table copied, embedded or mounted out of
// the storage it was written in reads where it lies, and an fs.FS over an object
// store, the caller's own, reads a table in it. A file not below the location is
// refused. New in 0.9.1.
func ScanIcebergFS(ctx context.Context, fsys fs.FS, dir string, opts ...IcebergOption) (*LazyFrame, error) {
	var c icebergCfg
	for _, o := range opts {
		o(&c)
	}
	t, err := iceberg.LoadFS(ctx, fsys, dir)
	if err != nil {
		return nil, err
	}
	return scanIcebergTable(ctx, t, c, "iceberg table "+dir)
}

// scanIcebergTable reads table t, as c asks, desc naming it.
func scanIcebergTable(ctx context.Context, t *iceberg.Table, c icebergCfg, desc string) (*LazyFrame, error) {
	snap, sch, err := t.Pick(c.snapshot, c.asOf)
	if err != nil {
		return nil, err
	}
	schema, byID, err := iceberg.Columns(sch)
	if err != nil {
		return nil, err
	}
	var fs iceberg.Files
	if snap != nil {
		got, err := t.Files(ctx, snap, sch)
		if err != nil {
			return nil, err
		}
		fs = *got
	}
	if len(fs.Data) == 0 {
		return emptyFrame(schema), nil
	}
	return icebergFrame(&fs, schema, byID, desc)
}

// icebergOpener opens the file at path in fsys, or the local file at path where
// fsys is nil.
func icebergOpener(fsys fs.FS, path string) parquet.Opener {
	if fsys == nil {
		return fileOpener(path)
	}
	return readerAtOpener(fsReaderAt(fsys, path), "")
}

// icebergPosition is the column a data file's row positions are numbered in, to meet
// its position deletes: a name no table column has.
const icebergPosition = "\x00iceberg position"

// icebergFrame reads the data files of fs, its deletes applied (step 566). The files
// no delete applies to are one Parquet scan, as without deletes. A file a position
// delete applies to is scanned alone, its rows numbered as they lie in it, and those
// whose position a delete gives it are dropped, an anti-join on the position; the
// rows of files an equality delete applies to are anti-joined with its rows on its
// columns, a null equal to a null, as Iceberg has it. A filter reaches the files of
// no deletes and of equality deletes; a file of position deletes is read whole, as
// numbering its rows asks.
func icebergFrame(fs *iceberg.Files, schema *Schema, byID map[int32]string, desc string) (*LazyFrame, error) {
	scanOf := func(files []iceberg.DataFile) *LazyFrame {
		opens, names := make([]parquet.Opener, len(files)), make([]string, len(files))
		for i, f := range files {
			opens[i], names[i] = icebergOpener(fs.FS, f.Path), f.Path
		}
		o := parquet.DefaultOptions()
		o.Evolve = parquet.Evolution{Schema: schema, InsertMissing: true, IgnoreExtra: true,
			UpcastInts: true, UpcastFloats: true, ByFieldID: byID}
		// A filter skips the files their manifest entries rule out (step 565): by
		// their partition values and their columns' bounds and null counts.
		o.FileFacts = func(k int) map[string]parquet.ColumnFacts { return files[k].Facts }
		return scan(parquet.NewNamed(opens, names, desc, o))
	}
	if len(fs.Deletes) == 0 {
		return scanOf(fs.Data), nil
	}
	applied, err := fs.Applied()
	if err != nil {
		return nil, err
	}
	// Files a position delete applies to, one a group; the rest grouped by the
	// equality deletes that apply to them, in the order of their first file.
	type group struct {
		files []iceberg.DataFile
		dels  []int
		pos   bool
	}
	var groups []*group
	byKey := map[string]*group{}
	for i, d := range fs.Data {
		pos := false
		for _, j := range applied[i] {
			pos = pos || fs.Deletes[j].Equality == nil
		}
		if pos {
			if d.Rows > math.MaxUint32 {
				return nil, uerr.New(uerr.KindUnsupported, "scan_iceberg",
					"%s has %d rows and position deletes; ursus numbers a file's rows in 32 bits", d.URI, d.Rows)
			}
			groups = append(groups, &group{files: []iceberg.DataFile{d}, dels: applied[i], pos: true})
			continue
		}
		key := fmt.Sprint(applied[i])
		g := byKey[key]
		if g == nil {
			g = &group{dels: applied[i]}
			byKey[key] = g
			groups = append(groups, g)
		}
		g.files = append(g.files, d)
	}
	parts := make([]*LazyFrame, 0, len(groups))
	for _, g := range groups {
		lf := scanOf(g.files)
		var positions []iceberg.DeleteFile
		var eqKeys []string
		eqSets := map[string][]iceberg.DeleteFile{}
		for _, j := range g.dels {
			d := fs.Deletes[j]
			if d.Equality == nil {
				positions = append(positions, d)
				continue
			}
			key := fmt.Sprint(d.Equality)
			if _, ok := eqSets[key]; !ok {
				eqKeys = append(eqKeys, key)
			}
			eqSets[key] = append(eqSets[key], d)
		}
		if g.pos {
			ps, err := dtype.NewSchema(dtype.Field{Name: "file_path", Type: dtype.String, Nullable: true},
				dtype.Field{Name: "pos", Type: dtype.Int64, Nullable: true})
			if err != nil {
				return nil, err
			}
			dels := deleteScan(fs.FS, positions, ps, nil, desc).
				Filter(Col("file_path").Eq(g.files[0].URI)).
				Select(Col("pos").Alias(icebergPosition))
			lf = lf.WithRowIndex(icebergPosition, 0).
				WithColumns(Col(icebergPosition).Cast(Int64)).
				Join(dels, JoinOn(Col(icebergPosition)), JoinHow(JoinAnti)).
				Drop(icebergPosition)
		}
		for _, key := range eqKeys {
			set := eqSets[key]
			var fields []dtype.Field
			var on []Expr
			for _, id := range set[0].Equality {
				name, ok := byID[id]
				if !ok {
					return nil, uerr.New(uerr.KindUnsupported, "scan_iceberg",
						"the equality delete %s is on field %d, which the schema the scan reads has not", set[0].URI, id)
				}
				f := schema.Field(schema.IndexOf(name))
				fields = append(fields, dtype.Field{Name: name, Type: f.Type, Nullable: true})
				on = append(on, Col(name))
			}
			ks, err := dtype.NewSchema(fields...)
			if err != nil {
				return nil, uerr.Wrap(err, uerr.KindValue, "scan_iceberg", "the equality delete %s", set[0].URI)
			}
			lf = lf.Join(deleteScan(fs.FS, set, ks, byID, desc), JoinOn(on...), JoinHow(JoinAnti), JoinNullsEqual(true))
		}
		parts = append(parts, lf)
	}
	if len(parts) == 1 {
		return parts[0], nil
	}
	return Concat(parts), nil
}

// deleteScan reads delete files, in fsys or local ones where it is nil, as schema s:
// position deletes by name, equality deletes by field ID (byID), as their data files
// are read.
func deleteScan(fsys fs.FS, files []iceberg.DeleteFile, s *Schema, byID map[int32]string, desc string) *LazyFrame {
	opens, names := make([]parquet.Opener, len(files)), make([]string, len(files))
	for i, f := range files {
		opens[i], names[i] = icebergOpener(fsys, f.Path), f.Path
	}
	o := parquet.DefaultOptions()
	o.Evolve = parquet.Evolution{Schema: s, IgnoreExtra: true, UpcastInts: true, UpcastFloats: true, ByFieldID: byID}
	return scan(parquet.NewNamed(opens, names, desc+", its deletes", o))
}

// emptyFrame is a frame of no rows and schema s: a table with no snapshot yet, or a
// snapshot of no data files.
func emptyFrame(s *Schema) *LazyFrame {
	cols := make([]Expr, s.Len())
	for i, f := range s.All() {
		cols[i] = Null(f.Type).Alias(f.Name)
	}
	return Frame(Values("_", []bool{false})).Select(cols...).Filter(Lit(false))
}
