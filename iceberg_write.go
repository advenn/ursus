package ursus

import (
	"context"

	"github.com/advenn/ursus/internal/source/iceberg"
)

// ErrIcebergCommitConflict is wrapped by the error of a SinkIceberg whose commit
// another writer's came before: the table holds nothing of the write, which can be
// made again. errors.Is finds it; the error is an ErrIO too. New in 0.9.1.
var ErrIcebergCommitConflict = iceberg.ErrCommitConflict

// IcebergSinkOption configures SinkIceberg. New in 0.9.1.
type IcebergSinkOption func(*icebergSinkCfg)

type icebergSinkCfg struct{}

// SinkIceberg runs the query and appends its rows to the Apache Iceberg table at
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
// A result of no rows makes no snapshot.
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
func (lf *LazyFrame) SinkIceberg(ctx context.Context, location string, opts ...IcebergSinkOption) error {
	if lf.err != nil {
		return lf.err
	}
	var cfg icebergSinkCfg
	for _, o := range opts {
		o(&cfg)
	}
	s, err := lf.CollectSchema(ctx)
	if err != nil {
		return err
	}
	w, err := iceberg.PlanWrite(ctx, location, s)
	if err != nil {
		return err
	}
	cols := make([]Expr, len(w.Columns))
	ids := make([]ParquetFieldID, len(w.Columns))
	for i, name := range w.Columns {
		cols[i] = Col(name)
		if f := s.Field(s.IndexOf(name)); !f.Type.Equal(w.Types[i]) {
			cols[i] = Col(name).Cast(w.Types[i])
		}
		ids[i] = ParquetFieldID{Path: []string{name}, ID: w.IDs[i]}
	}
	if err := lf.Select(cols...).SinkParquet(ctx, w.DataPath, WithParquetFieldIDs(ids...)); err != nil {
		return err
	}
	return w.Commit(ctx)
}
