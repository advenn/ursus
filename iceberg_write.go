package ursus

import (
	"context"
	"os"
	"path/filepath"

	"github.com/advenn/ursus/internal/data"
	"github.com/advenn/ursus/internal/exec"
	"github.com/advenn/ursus/internal/kernel"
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
	overwrite, partitions bool
}

// WithIcebergOverwrite replaces the table's rows with the query's, as Polars'
// write_iceberg mode="overwrite": its snapshot holds the written rows alone, the
// table's earlier files marked deleted in it, data and delete files alike, and kept
// for the snapshots before it, which still read them. A result of no rows empties the
// table. New in 0.9.1.
func WithIcebergOverwrite() IcebergSinkOption {
	return func(c *icebergSinkCfg) { c.overwrite = true }
}

// WithIcebergOverwritePartitions replaces the rows of each partition the query
// writes to with the query's, and keeps every other partition's, as Spark's
// overwritePartitions and pyiceberg's dynamic_partition_overwrite: its snapshot marks
// the files of those partitions deleted, data and delete files alike, keeps them for
// the snapshots before it, and keeps the other partitions' files as they were. A
// partition is the table's default spec's; a file of an earlier spec is kept. A
// result of no rows writes to no partition and makes no snapshot. An unpartitioned
// table's one partition is the table, which it overwrites, as WithIcebergOverwrite.
// It and WithIcebergOverwrite are one or the other. New in 0.9.1.
func WithIcebergOverwritePartitions() IcebergSinkOption {
	return func(c *icebergSinkCfg) { c.partitions = true }
}

// SinkIceberg runs the query and appends its rows, or with WithIcebergOverwrite
// replaces the table's rows with them, or with WithIcebergOverwritePartitions the
// rows of the partitions it writes to, in the Apache Iceberg table at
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
// A partitioned table is written by its spec (step 570): each row's partition values
// computed by its transforms, a data file a partition.
//
// Refused, until a later release writes them: a table of format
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
	if icfg.overwrite && icfg.partitions {
		return uerr.New(uerr.KindValue, "sink_iceberg",
			"WithIcebergOverwrite and WithIcebergOverwritePartitions are one or the other")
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
		w.Overwrite, w.ReplacePartitions = icfg.overwrite, icfg.partitions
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
	if w.Partitioned() {
		err = writePartitioned(ctx, root, w, cfg.write)
	} else {
		err = writeDataFile(ctx, root, w.DataPath, cfg.write)
	}
	if err != nil {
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

// writePartitioned writes root's rows to a partitioned table's data files (step 570):
// each batch's rows split by their partition, each partition's streamed to a file of
// its own, opened as its first row comes, each written to a temporary name and
// renamed as the query ends. Memory is a row group a partition written to.
func writePartitioned(ctx context.Context, root physical.Operator, w *iceberg.Write, o parquet.WriteOptions) (err error) {
	type file struct {
		path string
		tmp  *os.File
		pw   *parquet.Writer
	}
	files := map[string]*file{}
	var order []*file
	defer func() {
		for _, f := range order {
			if f.pw != nil {
				f.pw.Close()
			}
			f.tmp.Close()
			os.Remove(f.tmp.Name()) // a no-op for a file renamed
		}
	}()
	s := exec.Schema(root)
	for b, err := range exec.Batches(ctx, root) {
		if err != nil {
			return err
		}
		keys, values, err := w.Partitions(b)
		if err != nil {
			return err
		}
		rows := map[string][]int32{}
		var seen []string
		for i, k := range keys {
			if _, ok := rows[k]; !ok {
				seen = append(seen, k)
			}
			rows[k] = append(rows[k], int32(i))
		}
		for _, k := range seen {
			f := files[k]
			if f == nil {
				path, err := w.NewFile(values[k])
				if err != nil {
					return err
				}
				tmp, err := os.CreateTemp(filepath.Dir(path), "."+filepath.Base(path)+".*")
				if err != nil {
					return uerr.Wrap(err, uerr.KindIO, "sink_iceberg", "creating a data file under %s", filepath.Dir(path))
				}
				f = &file{path: path, tmp: tmp}
				files[k], order = f, append(order, f)
				if f.pw, err = parquet.NewWriter(tmp, s, o); err != nil {
					return err
				}
			}
			part := b
			if len(rows[k]) != b.Rows() {
				cols := make([]*data.Column, len(s.FieldSlice()))
				for j := range cols {
					if cols[j], err = kernel.Take(b.Column(j), rows[k]); err != nil {
						return err
					}
				}
				if part, err = data.NewBatch(s, cols); err != nil {
					return err
				}
			}
			if err := f.pw.WriteBatch(part); err != nil {
				return err
			}
		}
	}
	for _, f := range order {
		pw := f.pw
		f.pw = nil
		if err := pw.Close(); err != nil {
			return err
		}
		if err := f.tmp.Close(); err != nil {
			return uerr.Wrap(err, uerr.KindIO, "sink_iceberg", "closing %s", f.tmp.Name())
		}
		if err := os.Rename(f.tmp.Name(), f.path); err != nil {
			return uerr.Wrap(err, uerr.KindIO, "sink_iceberg", "renaming to %s", f.path)
		}
	}
	return nil
}
