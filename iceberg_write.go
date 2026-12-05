package ursus

import (
	"context"
	"os"
	"path/filepath"

	"github.com/advenn/ursus/internal/exec"
	"github.com/advenn/ursus/internal/physical"
	"github.com/advenn/ursus/internal/source/iceberg"
	"github.com/advenn/ursus/internal/source/parquet"
	"github.com/advenn/ursus/internal/uerr"
)

// ErrIcebergCommitConflict is wrapped by the error of a SinkIceberg whose commit
// another writer's came before: the table holds nothing of the write, which can be
// made again. errors.Is finds it; the error is an ErrIO too. New in 0.9.1.
var ErrIcebergCommitConflict = iceberg.ErrCommitConflict

// IcebergSinkOption configures SinkIceberg. New in 0.9.1.
type IcebergSinkOption func(*icebergSinkCfg)

type icebergSinkCfg struct {
	overwrite bool
}

// WithIcebergOverwrite replaces the table's rows with the query's, as Polars'
// write_iceberg mode="overwrite": its snapshot holds the written rows alone, the
// table's earlier files marked deleted in it, data and delete files alike, and kept
// for the snapshots before it, which still read them. A result of no rows empties the
// table. New in 0.9.1.
func WithIcebergOverwrite() IcebergSinkOption {
	return func(c *icebergSinkCfg) { c.overwrite = true }
}

// SinkIceberg runs the query and appends its rows, or with WithIcebergOverwrite
// replaces the table's rows with them, in the Apache Iceberg table at
// location, a table of a path: its directory, whose metadata/ holds
// v<N>.metadata.json and version-hint.text, as Hadoop's catalog and Spark's lay one
// out. Where location holds no table, a new one is made of the frame's columns, of
// format v2, unpartitioned, every column optional.
//
// The rows are written as one Parquet file under the table's data/, its columns
// given the table's field IDs, then committed: a manifest of the file, with its
// columns' bounds and null counts, a manifest list of the table's manifests and it,
// and the next metadata version, v<N+1>.metadata.json. The commit takes that name
// only where no other writer has: a commit another came before is refused with an
// error wrapping ErrIcebergCommitConflict, the write's files removed, never merged.
// An append of no rows makes no snapshot; an overwrite of none empties the table.
//
// Each column of the frame is one of the table's, matched by name, of its type or
// one widened to it without loss (an int to a long, a float to a double); every
// column the table requires is among them. A new table's columns are Iceberg's types
// for the frame's: integers of up to 32 bits an int, Int64 and Uint32 a long, a
// Categorical or Enum a string, a Datetime of up to microseconds a timestamp, a
// timestamptz where it has a zone.
//
// Refused, until a later release writes them: a partitioned table, a table of format
// v1 or v3, a table a catalog holds (its metadata files named otherwise), nested
// columns, nanosecond times and datetimes, and Uint64. New in 0.9.1.
func (lf *LazyFrame) SinkIceberg(ctx context.Context, location string, opts ...IcebergSinkOption) (err error) {
	// One query, reported to the engine's hook once as sink_iceberg, as every sink's
	// is (queryhook.go): its cfg declared before it is filled, end deferred first.
	var cfg parquetSinkCfg
	defer cfg.collect.end(ctx, "sink_iceberg", &err)
	var icfg icebergSinkCfg
	for _, o := range opts {
		o(&icfg)
	}
	// The write is planned on the query's schema. Where the schema fails, the query
	// is compiled as it is, and fails the same way inside it, reported.
	q, s := lf, (*Schema)(nil)
	var w *iceberg.Write
	var ids []ParquetFieldID
	if s, err = lf.CollectSchema(ctx); err == nil {
		if w, err = iceberg.PlanWrite(ctx, location, s); err != nil {
			return err
		}
		w.Overwrite = icfg.overwrite
		cols := make([]Expr, len(w.Columns))
		ids = make([]ParquetFieldID, len(w.Columns))
		for i, name := range w.Columns {
			cols[i] = Col(name)
			if f := s.Field(s.IndexOf(name)); !f.Type.Equal(w.Types[i]) {
				cols[i] = Col(name).Cast(w.Types[i])
			}
			ids[i] = ParquetFieldID{Path: []string{name}, ID: w.IDs[i]}
		}
		q = lf.Select(cols...)
	}
	schemaErr := err
	cfg = parquetSinkOptions([]ParquetSinkOption{WithParquetFieldIDs(ids...)})
	defer cfg.collect.done()
	root, err := q.compile(ctx, cfg.collect)
	if err != nil {
		return err
	}
	defer root.Close()
	if schemaErr != nil {
		return schemaErr
	}
	if err := writeDataFile(ctx, root, w.DataPath, cfg.write); err != nil {
		return err
	}
	return w.Commit(ctx)
}

// writeDataFile writes root's rows to a Parquet file at path, of write options o:
// to a temporary name, renamed when the footer is written.
func writeDataFile(ctx context.Context, root physical.Operator, path string, o parquet.WriteOptions) error {
	tmp, err := os.CreateTemp(filepath.Dir(path), "."+filepath.Base(path)+".*")
	if err != nil {
		return uerr.Wrap(err, uerr.KindIO, "sink_iceberg", "creating a data file under %s", filepath.Dir(path))
	}
	defer func() {
		tmp.Close()
		os.Remove(tmp.Name()) // a no-op on the success path, which ends with a rename
	}()
	pw, err := parquet.NewWriter(tmp, exec.Schema(root), o)
	if err != nil {
		return err
	}
	for b, err := range exec.Batches(ctx, root) {
		if err != nil {
			pw.Close()
			return err
		}
		if err := pw.WriteBatch(b); err != nil {
			pw.Close()
			return err
		}
	}
	if err := pw.Close(); err != nil {
		return err
	}
	if err := tmp.Close(); err != nil {
		return uerr.Wrap(err, uerr.KindIO, "sink_iceberg", "closing %s", tmp.Name())
	}
	if err := os.Rename(tmp.Name(), path); err != nil {
		return uerr.Wrap(err, uerr.KindIO, "sink_iceberg", "renaming to %s", path)
	}
	return nil
}
