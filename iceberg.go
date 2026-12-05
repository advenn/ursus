package ursus

import (
	"context"
	"time"

	"github.com/advenn/ursus/internal/source/iceberg"
	"github.com/advenn/ursus/internal/source/parquet"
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
// Refused, as an unsupported error, until a later step reads them: a snapshot with
// delete files (format v2's position and equality deletes, v3's deletion vectors),
// data files in Avro or ORC, and a table in object storage (s3:, gs:, abfs:) rather
// than local files. A field nested in a struct, a list or a map is matched by name,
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
	snap, sch, err := t.Pick(c.snapshot, c.asOf)
	if err != nil {
		return nil, err
	}
	schema, byID, err := iceberg.Columns(sch)
	if err != nil {
		return nil, err
	}
	var files []iceberg.DataFile
	if snap != nil {
		if files, err = t.DataFiles(ctx, snap, sch); err != nil {
			return nil, err
		}
	}
	if len(files) == 0 {
		return emptyFrame(schema), nil
	}
	opens := make([]parquet.Opener, len(files))
	names := make([]string, len(files))
	for i, f := range files {
		opens[i], names[i] = fileOpener(f.Path), f.Path
	}
	o := parquet.DefaultOptions()
	o.Evolve = parquet.Evolution{Schema: schema, InsertMissing: true, IgnoreExtra: true,
		UpcastInts: true, UpcastFloats: true, ByFieldID: byID}
	// A filter skips the files their manifest entries rule out (step 565): by their
	// partition values and their columns' bounds and null counts.
	o.FileFacts = func(k int) map[string]parquet.ColumnFacts { return files[k].Facts }
	desc := "iceberg table " + location
	return scan(parquet.NewNamed(opens, names, desc, o)), nil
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
