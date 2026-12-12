package iceberg

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"math"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/parquet/file"
	"github.com/apache/arrow-go/v18/parquet/metadata"
	"github.com/hamba/avro/v2"
	"github.com/hamba/avro/v2/ocf"

	"github.com/advenn/ursus/dtype"
	"github.com/advenn/ursus/internal/uerr"
)

// Writing a table (step 568, I5 of v0.9-scope.md): a frame appended to a table of a
// path, its data a Parquet file of field IDs, its manifest and manifest list Avro
// written through hamba/avro, which arrow-go's arrow/avro reader brings, and the
// commit a new metadata file, v<N+1>.metadata.json, made by a link that fails where
// the name is taken: a concurrent commit is refused, never merged.
//
// A table of a path is laid out as Hadoop's catalog lays one, and Spark's: its
// metadata/ holds v<N>.metadata.json and version-hint.text. A table whose metadata
// files are named otherwise is a catalog's, which holds its pointer, and is refused.
// Format v2 is written; a v1 or v3 table is refused.

// ErrCommitConflict is wrapped by the error of a commit another writer's commit came
// before.
var ErrCommitConflict = errors.New("iceberg: another commit came first")

// Write is a frame's write to a table, planned: the columns to write and their
// types, and where.
type Write struct {
	loc      string // the table's location as its metadata gives it
	dir      string // the table's directory, local
	meta     map[string]any
	version  int // the metadata version written over; 0 for a new table
	schema   *Schema
	specJSON string
	created  bool

	// Columns are the frame's columns as written: each cast to Types[i] and given
	// field ID IDs[i].
	Columns []string
	Types   []dtype.DataType
	IDs     []int32
	// DataPath is the local path the data file of an unpartitioned table is to be
	// written to; a partitioned table's files are named by NewFile.
	DataPath string
	// Overwrite replaces the table's rows with the written ones (step 569).
	Overwrite bool
	// ReplacePartitions replaces the rows of each partition written to with the
	// written ones, and keeps the others' (step 571); an unpartitioned table's one
	// partition is the table, which it overwrites.
	ReplacePartitions bool
	dataURI           string

	part   []partField // the spec it partitions by, none for an unpartitioned table
	specID int
	files  []dataFile // the data files written, each of its partition's values
}

// dataFile is a data file a write makes: its local path, its URI as the table's
// location names it, and its partition's values in the spec's order.
type dataFile struct {
	path, uri string
	values    []any
}

// NewFile is the local path of a new data file of the partition of values, in the
// spec's order, under its directory of data/: made, and registered for Commit.
func (w *Write) NewFile(values []any) (string, error) {
	name := fmt.Sprintf("00000-%d-%s.parquet", len(w.files), newUUID())
	rel := "data/" + w.partitionPath(values) + "/" + name
	path := filepath.Join(w.dir, filepath.FromSlash(rel))
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return "", uerr.Wrap(err, uerr.KindIO, "sink_iceberg", "making a partition's directory")
	}
	w.files = append(w.files, dataFile{path: path, uri: strings.TrimSuffix(w.loc, "/") + "/" + rel, values: values})
	return path, nil
}

var versionFile = regexp.MustCompile(`^v(\d+)\.metadata\.json$`)

// PlanWrite plans writing frame, of schema s, to the table at location: the table's
// own, or, where location holds no table, a new one of s's columns.
func PlanWrite(ctx context.Context, location string, s *dtype.Schema) (*Write, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	dir, err := LocalPath(location)
	if err != nil {
		return nil, err
	}
	w := &Write{dir: dir}
	version, err := pathVersion(filepath.Join(dir, "metadata"))
	if err != nil {
		return nil, err
	}
	if version == 0 {
		if err := w.newTable(location, s); err != nil {
			return nil, err
		}
	} else if err := w.existing(filepath.Join(dir, "metadata", fmt.Sprintf("v%d.metadata.json", version)), version, s); err != nil {
		return nil, err
	}
	if !w.Partitioned() {
		name := fmt.Sprintf("00000-0-%s.parquet", newUUID())
		w.DataPath = filepath.Join(dir, "data", name)
		w.dataURI = strings.TrimSuffix(w.loc, "/") + "/data/" + name
		w.files = []dataFile{{path: w.DataPath, uri: w.dataURI}}
	}
	for _, d := range []string{filepath.Join(dir, "data"), filepath.Join(dir, "metadata")} {
		if err := os.MkdirAll(d, 0o755); err != nil {
			return nil, uerr.Wrap(err, uerr.KindIO, "sink_iceberg", "making the table's directories")
		}
	}
	return w, nil
}

// pathVersion is the current metadata version of the table of a path whose metadata
// directory is dir: version-hint.text's, or its newest v<N>.metadata.json's; 0 where
// dir holds no metadata. A metadata file of another name is a catalog's table.
func pathVersion(dir string) (int, error) {
	ents, err := os.ReadDir(dir)
	if errors.Is(err, fs.ErrNotExist) {
		return 0, nil
	}
	if err != nil {
		return 0, uerr.Wrap(err, uerr.KindIO, "sink_iceberg", "listing the table's metadata")
	}
	newest := 0
	for _, e := range ents {
		name := e.Name()
		if m := versionFile.FindStringSubmatch(name); m != nil {
			if v, err := strconv.Atoi(m[1]); err == nil && v > newest {
				newest = v
			}
		} else if strings.HasSuffix(name, ".metadata.json") {
			return 0, uerr.New(uerr.KindUnsupported, "sink_iceberg",
				"%s holds %s: the table's metadata is a catalog's, which holds its pointer", dir, name).
				Hint("ursus commits to a table of a path, laid out as Hadoop's catalog and Spark's lay one: v<N>.metadata.json and version-hint.text; catalogs are to come in a 0.9.x release")
		}
	}
	if b, err := os.ReadFile(filepath.Join(dir, "version-hint.text")); err == nil {
		if v, err := strconv.Atoi(strings.TrimSpace(string(b))); err == nil && v > 0 {
			if _, err := os.Stat(filepath.Join(dir, fmt.Sprintf("v%d.metadata.json", v))); err == nil {
				return max(v, newest), nil
			}
		}
	}
	return newest, nil
}

// icebergType is the Iceberg type a column of ursus type t is written as, and the
// type it is cast to first; ok is false for a type Iceberg's v2 has not.
func icebergType(t dtype.DataType) (name string, as dtype.DataType, ok bool) {
	switch t.ID() {
	case dtype.TypeBool:
		return "boolean", dtype.Bool, true
	case dtype.TypeInt8, dtype.TypeInt16, dtype.TypeInt32, dtype.TypeUint8, dtype.TypeUint16:
		return "int", dtype.Int32, true
	case dtype.TypeInt64, dtype.TypeUint32:
		return "long", dtype.Int64, true
	case dtype.TypeFloat32:
		return "float", dtype.Float32, true
	case dtype.TypeFloat64:
		return "double", dtype.Float64, true
	case dtype.TypeString, dtype.TypeCategorical, dtype.TypeEnum:
		return "string", dtype.String, true
	case dtype.TypeBinary:
		return "binary", dtype.Binary, true
	case dtype.TypeDate:
		return "date", dtype.Date, true
	case dtype.TypeTime:
		if t.TimeUnit() == dtype.Nano {
			return "", dtype.Null, false
		}
		return "time", dtype.Time(dtype.Micro), true
	case dtype.TypeDatetime:
		if t.TimeUnit() == dtype.Nano {
			return "", dtype.Null, false
		}
		if t.TimeZone() != "" {
			// Its zone a label: the file holds UTC instants, isAdjustedToUTC.
			return "timestamptz", dtype.Datetime(dtype.Micro, t.TimeZone()), true
		}
		return "timestamp", dtype.Datetime(dtype.Micro, ""), true
	case dtype.TypeDecimal:
		return fmt.Sprintf("decimal(%d, %d)", t.Precision(), t.Scale()), t, true
	}
	return "", dtype.Null, false
}

func refusedType(name string, t dtype.DataType) error {
	return uerr.New(uerr.KindUnsupported, "sink_iceberg",
		"column %q is of type %s, which ursus does not write to an Iceberg table", name, t).
		Hint("booleans, integers, floats, strings, binary, dates, times and datetimes of up to microseconds, and decimals are written; nested columns are to come")
}

// newTable plans a new table of s's columns, all optional, numbered from 1, its
// format v2, unpartitioned, at location.
func (w *Write) newTable(location string, s *dtype.Schema) error {
	w.created, w.loc = true, location
	var fields []Field
	for i, f := range s.FieldSlice() {
		name, as, ok := icebergType(f.Type)
		if !ok {
			return refusedType(f.Name, f.Type)
		}
		raw, _ := json.Marshal(name)
		id := int32(i + 1)
		fields = append(fields, Field{ID: id, Name: f.Name, Type: raw})
		w.Columns, w.Types, w.IDs = append(w.Columns, f.Name), append(w.Types, as), append(w.IDs, id)
	}
	w.schema = &Schema{ID: 0, Fields: fields}
	w.specJSON = "[]"
	now := time.Now().UnixMilli()
	w.meta = map[string]any{
		"format-version": 2, "table-uuid": newUUID(), "location": location,
		"last-sequence-number": 0, "last-updated-ms": now, "last-column-id": len(fields),
		"current-schema-id": 0, "schemas": []any{schemaJSON(w.schema)},
		"default-spec-id": 0, "partition-specs": []any{map[string]any{"spec-id": 0, "fields": []any{}}},
		"last-partition-id": 999, "default-sort-order-id": 0,
		"sort-orders": []any{map[string]any{"order-id": 0, "fields": []any{}}},
		"properties":  map[string]any{}, "current-snapshot-id": -1, "refs": map[string]any{},
		"snapshots": []any{}, "snapshot-log": []any{}, "metadata-log": []any{},
	}
	return nil
}

// schemaJSON is schema s as a metadata file holds it.
func schemaJSON(s *Schema) map[string]any {
	fields := make([]any, len(s.Fields))
	for i, f := range s.Fields {
		fields[i] = map[string]any{"id": f.ID, "name": f.Name, "required": f.Required, "type": f.Type}
	}
	return map[string]any{"type": "struct", "schema-id": s.ID, "fields": fields}
}

// existing plans a write to the table whose current metadata file is path: every
// column of s one of the table's, of its type or one cast to it without loss, and
// every required column of the table among them.
func (w *Write) existing(path string, version int, s *dtype.Schema) error {
	b, err := os.ReadFile(path)
	if err != nil {
		return uerr.Wrap(err, uerr.KindIO, "sink_iceberg", "reading %s", path)
	}
	t, err := parse(path, b)
	if err != nil {
		return err
	}
	if t.Meta.FormatVersion != 2 {
		return uerr.New(uerr.KindUnsupported, "sink_iceberg", "%s is of format version %d", path, t.Meta.FormatVersion).
			Hint("ursus writes to tables of format version 2")
	}
	spec, ok := t.spec(nil)
	if !ok {
		return uerr.New(uerr.KindValue, "sink_iceberg", "%s names a default partition spec it does not hold", path)
	}
	if t.Meta.DefaultSpecID != nil {
		w.specID = *t.Meta.DefaultSpecID
	}
	specJSON, _ := json.Marshal(spec)
	if len(spec) == 0 {
		specJSON = []byte("[]")
	}
	sch, err := t.schema(nil)
	if err != nil {
		return err
	}
	dec := json.NewDecoder(bytes.NewReader(b))
	dec.UseNumber()
	if err := dec.Decode(&w.meta); err != nil {
		return uerr.Wrap(err, uerr.KindValue, "sink_iceberg", "%s is not a table's metadata", path)
	}
	w.loc, w.version, w.schema, w.specJSON = t.Meta.Location, version, sch, string(specJSON)
	if w.loc == "" {
		w.loc = w.dir
	}
	byName := map[string]Field{}
	for _, f := range sch.Fields {
		byName[f.Name] = f
	}
	written := map[string]bool{}
	for _, f := range s.FieldSlice() {
		tf, ok := byName[f.Name]
		if !ok {
			return uerr.New(uerr.KindSchema, "sink_iceberg", "the table has no column %q", f.Name).
				Hint("the table's columns are added by evolving its schema, which ursus does not do")
		}
		want, err := Type(tf.Type, 0)
		if err != nil {
			return err
		}
		_, as, ok := icebergType(f.Type)
		zoned := ok && want.ID() == dtype.TypeDatetime && want.TimeZone() != "" && as.ID() == dtype.TypeDatetime &&
			as.TimeZone() != "" && as.TimeUnit() == want.TimeUnit()
		if !ok || !as.Equal(want) && !widens(as, want) && !zoned {
			return uerr.New(uerr.KindSchema, "sink_iceberg", "column %q is %s, and the table's is %s", f.Name, f.Type, want)
		}
		if !zoned {
			as = want
		}
		w.Columns, w.Types, w.IDs = append(w.Columns, f.Name), append(w.Types, as), append(w.IDs, tf.ID)
		written[f.Name] = true
	}
	for _, f := range sch.Fields {
		if f.Required && !written[f.Name] {
			return uerr.New(uerr.KindSchema, "sink_iceberg", "the frame has no column %q, which the table requires", f.Name)
		}
	}
	w.part, err = partFields(spec, sch, w.Columns)
	return err
}

// widens reports whether a column of type from is written to one of type to without
// loss: an int to a long, a float to a double.
func widens(from, to dtype.DataType) bool {
	return (from == dtype.Int32 && to == dtype.Int64) || (from == dtype.Float32 && to == dtype.Float64)
}

// change is what a commit does to the table, for its snapshot's summary.
type change struct {
	op                                      string
	replace                                 bool // of ReplacePartitions, its parent's other files kept
	addedFiles, addedRows, addedSize        int64
	deletedFiles, deletedRows, deletedOther int64
}

// Commit commits the data file written to w.DataPath: its manifest, a manifest list
// of the parent snapshot's manifests and it, and the next metadata version. With
// Overwrite, the parent's live files are not carried over but marked deleted, data
// and delete files alike, in manifests of their own (step 569): the snapshot holds the
// written rows alone, and its parents keep theirs. With ReplacePartitions, those of
// the partitions written to are, and the others are kept (step 571).
//
// A file of no rows is removed and adds nothing: an append of none makes no snapshot,
// a new table is committed all the same, and an overwrite of none empties the table;
// a replacement of a partitioned table's partitions of none replaces none.
// On any failure the files the commit wrote are removed, and on a commit another
// came before, the error wraps ErrCommitConflict.
func (w *Write) Commit(ctx context.Context) (err error) {
	var made []string // the manifests and list written, removed on failure
	defer func() {
		if err != nil {
			for _, f := range w.files {
				os.Remove(f.path)
			}
			for _, p := range made {
				os.Remove(p)
			}
		}
	}()
	// An unpartitioned table's one partition is the table: its partitions replaced,
	// it is overwritten, as Iceberg's ReplacePartitions does it.
	overwrite := w.Overwrite || (w.ReplacePartitions && !w.Partitioned())
	replace := w.ReplacePartitions && w.Partitioned() && !w.Overwrite
	var ms []map[string]any
	var rows, size int64
	written := map[string]bool{} // the partitions written to, by tupleKey
	for _, f := range w.files {
		m, err := dataMetrics(f, w)
		if err != nil {
			return err
		}
		if n := m["record_count"].(int64); n == 0 {
			os.Remove(f.path)
		} else {
			ms, rows, size = append(ms, m), rows+n, size+m["file_size_in_bytes"].(int64)
			written[tupleKey(f.values)] = true
		}
	}
	if rows == 0 {
		// No partition written to is none replaced: as an append of none.
		if !overwrite || numberOf(w.meta["current-snapshot-id"]) <= 0 {
			if !w.created {
				return nil
			}
			return w.commitMetadata(ctx)
		}
	}
	snapID := w.newSnapshotID()
	seq := numberOf(w.meta["last-sequence-number"]) + 1
	ch := change{op: "append"}
	var entries []map[string]any
	if overwrite || replace {
		ch.op = "overwrite"
		var drop func([]any) bool
		if replace {
			ch.replace = true
			drop = func(values []any) bool { return written[tupleKey(values)] }
		}
		rewritten, paths, err := w.replacedManifests(ctx, snapID, seq, &ch, drop)
		made = append(made, paths...)
		if err != nil {
			return err
		}
		entries = rewritten
	} else if entries, err = w.parentManifests(ctx); err != nil {
		return err
	}
	if rows > 0 {
		manifestPath, manifestLen, err := w.writeManifest(snapID, ms)
		if err != nil {
			return err
		}
		made = append(made, manifestPath)
		ch.addedFiles, ch.addedRows, ch.addedSize = int64(len(ms)), rows, size
		entries = append(entries, map[string]any{
			"manifest_path": w.uriOf(manifestPath), "manifest_length": manifestLen, "partition_spec_id": int32(w.specID),
			"content": int32(0), "sequence_number": seq, "min_sequence_number": seq, "added_snapshot_id": snapID,
			"added_files_count": int32(len(ms)), "existing_files_count": int32(0), "deleted_files_count": int32(0),
			"added_rows_count": rows, "existing_rows_count": int64(0), "deleted_rows_count": int64(0),
			"partitions": w.summaries(), "key_metadata": nil,
		})
	}
	listPath := filepath.Join(w.dir, "metadata", fmt.Sprintf("snap-%d-1-%s.avro", snapID, newUUID()))
	if err := w.writeList(listPath, snapID, seq, entries); err != nil {
		return err
	}
	made = append(made, listPath)
	w.addSnapshot(snapID, seq, w.uriOf(listPath), ch)
	return w.commitMetadata(ctx)
}

// replacedManifests is the manifest list entries of a commit that replaces rows,
// snapshot snapID of sequence number seq: each live file of the parent snapshot's
// manifests that drop holds of its partition's values, in the spec's order, is marked
// deleted by snapID, data and delete files alike, and each other live file of a
// manifest it drops one of is kept as an existing file, each with its own sequence
// numbers, in manifests of their own, one of data files and one of delete files, as
// Iceberg's ReplacePartitions rewrites them (step 571). A manifest it drops none of is
// carried over as it is, and one of no live file left out. A nil drop drops every file
// (step 569) and refuses a manifest of another spec than the table's; else such a
// manifest, whose partitions are not the spec's, is carried over. paths are the
// manifests written, for the caller to remove on failure.
func (w *Write) replacedManifests(ctx context.Context, snapID, seq int64, ch *change, drop func([]any) bool) ([]map[string]any, []string, error) {
	parents, err := w.parentManifests(ctx)
	if err != nil {
		return nil, nil, err
	}
	var out []map[string]any
	var kept [2][]map[string]any // the entries rewritten: of data files, of delete files
	for _, pm := range parents {
		path := pm["manifest_path"].(string)
		if pm["added_files_count"].(int32)+pm["existing_files_count"].(int32) == 0 {
			continue // its entries are deleted ones, its own snapshot's
		}
		if pm["partition_spec_id"].(int32) != int32(w.specID) {
			if drop != nil {
				out = append(out, pm)
				continue
			}
			return nil, nil, uerr.New(uerr.KindUnsupported, "sink_iceberg",
				"%s is of partition spec %d, and the table's is %d; ursus overwrites a table of one spec",
				path, pm["partition_spec_id"], w.specID)
		}
		recs, err := readAvro(ctx, path)
		if err != nil {
			return nil, nil, err
		}
		var mine [2][]map[string]any
		dropped := false
		err = func() error {
			defer release(recs)
			for _, rec := range recs {
				status, df := column(rec, "status"), column(rec, "data_file")
				st, ok := df.(*array.Struct)
				if status == nil || !ok {
					return notManifest(path, "status and data_file")
				}
				snaps := column(rec, "snapshot_id")
				seqs, fseqs := column(rec, "sequence_number"), column(rec, "file_sequence_number")
				for i := range int(rec.NumRows()) {
					switch s := intAt(status, i); {
					case s < 0:
						return notManifest(path, "an integer status")
					case s == 2:
						continue
					}
					file, err := dataFileRecord(st, i)
					if err != nil {
						return notManifest(path, err.Error())
					}
					part, _ := file["partition"].(map[string]any)
					if len(part) > len(w.part) {
						return notManifest(path, "partitions of the table's spec")
					}
					vals := make([]any, len(w.part))
					for j, p := range w.part {
						vals[j] = part[p.Name]
					}
					file["partition"] = w.partitionRecord(vals)
					// A number of none is the manifest's, as a reader inherits it.
					inherit := func(a arrow.Array, of string) int64 {
						if a != nil && !a.IsNull(i) {
							return intAt(a, i)
						}
						return pm[of].(int64)
					}
					// Status 0 is an existing file, 1 an added one, 2 a deleted one.
					e := map[string]any{"status": int32(0), "snapshot_id": inherit(snaps, "added_snapshot_id"),
						"sequence_number": inherit(seqs, "sequence_number"), "file_sequence_number": inherit(fseqs, "sequence_number"),
						"data_file": file}
					if drop == nil || drop(vals) {
						e["status"], e["snapshot_id"], dropped = int32(2), snapID, true
					}
					k := 0
					if file["content"].(int32) != 0 {
						k = 1
					}
					mine[k] = append(mine[k], e)
				}
			}
			return nil
		}()
		if err != nil {
			return nil, nil, err
		}
		if !dropped {
			out = append(out, pm)
			continue
		}
		kept[0], kept[1] = append(kept[0], mine[0]...), append(kept[1], mine[1]...)
	}
	var paths []string
	for k, name := range []string{"data", "deletes"} {
		if len(kept[k]) == 0 {
			continue
		}
		var existing, deleted int32
		var existingRows, deletedRows int64
		minSeq := seq // of the live files, as Iceberg's writers take it; seq where none is
		for _, e := range kept[k] {
			n := e["data_file"].(map[string]any)["record_count"].(int64)
			if e["status"].(int32) == 2 {
				deleted, deletedRows = deleted+1, deletedRows+n
			} else {
				existing, existingRows = existing+1, existingRows+n
				minSeq = min(minSeq, e["sequence_number"].(int64))
			}
		}
		if k == 0 {
			ch.deletedFiles, ch.deletedRows = ch.deletedFiles+int64(deleted), ch.deletedRows+deletedRows
		} else {
			ch.deletedOther += int64(deleted)
		}
		path := filepath.Join(w.dir, "metadata", newUUID()+"-m0.avro")
		n, err := writeAvro(path, w.entrySchema(), w.manifestMeta(name), kept[k])
		if err != nil {
			return nil, paths, err
		}
		paths = append(paths, path)
		out = append(out, map[string]any{
			"manifest_path": w.uriOf(path), "manifest_length": n, "partition_spec_id": int32(w.specID),
			"content": int32(k), "sequence_number": seq, "min_sequence_number": minSeq, "added_snapshot_id": snapID,
			"added_files_count": int32(0), "existing_files_count": existing, "deleted_files_count": deleted,
			"added_rows_count": int64(0), "existing_rows_count": existingRows, "deleted_rows_count": deletedRows,
			"partitions": w.summaries(), "key_metadata": nil,
		})
	}
	return out, paths, nil
}

// dataFileFields are the fields of a manifest entry's data_file this file writes, as
// manifestEntrySchema names them.
var dataFileFields = []string{"content", "file_path", "file_format", "partition", "record_count",
	"file_size_in_bytes", "column_sizes", "value_counts", "null_value_counts", "nan_value_counts", "lower_bounds",
	"upper_bounds", "key_metadata", "split_offsets", "equality_ids", "sort_order_id"}

// dataFileRecord is row i of a manifest's data_file as a record to write again: each
// field as its manifest holds it, one of none null, and format v1's content 0. A record
// without its path, format, record count or size, or of a partition, is refused.
func dataFileRecord(st *array.Struct, i int) (map[string]any, error) {
	rec := make(map[string]any, len(dataFileFields))
	for _, f := range dataFileFields {
		if a := field(st, f); a != nil {
			rec[f] = toAvro(a, i)
		} else {
			rec[f] = nil
		}
	}
	if rec["content"] == nil {
		rec["content"] = int32(0)
	}
	for _, f := range []string{"file_path", "file_format", "record_count", "file_size_in_bytes"} {
		if rec[f] == nil {
			return nil, errors.New("a data file's " + f)
		}
	}
	if _, ok := rec["content"].(int32); !ok {
		return nil, errors.New("an integer content")
	}
	if _, ok := rec["record_count"].(int64); !ok {
		return nil, errors.New("a long record count")
	}
	if _, ok := rec["partition"].(map[string]any); !ok {
		rec["partition"] = map[string]any{}
	}
	return rec, nil
}

// toAvro is row i of a, as arrow-go's arrow/avro read it, as the value hamba/avro
// writes again: a record a map, an array or a map of int keys a slice, a date its
// days and a timestamp its ticks; nil for a null and for a type not written.
func toAvro(a arrow.Array, i int) any {
	if a.IsNull(i) {
		return nil
	}
	switch c := a.(type) {
	case *array.Int32:
		return c.Value(i)
	case *array.Int64:
		return c.Value(i)
	case *array.Float32:
		return c.Value(i)
	case *array.Float64:
		return c.Value(i)
	case *array.Boolean:
		return c.Value(i)
	case *array.String:
		return c.Value(i)
	case *array.LargeString:
		return c.Value(i)
	case *array.Binary:
		return bytes.Clone(c.Value(i))
	case *array.FixedSizeBinary:
		return bytes.Clone(c.Value(i))
	case *array.Date32:
		return int32(c.Value(i))
	case *array.Timestamp:
		return int64(c.Value(i))
	case *array.Struct:
		st := c.DataType().(*arrow.StructType)
		m := make(map[string]any, c.NumField())
		for j := range c.NumField() {
			m[st.Field(j).Name] = toAvro(c.Field(j), i)
		}
		return m
	case listLike:
		start, end := c.ValueOffsets(i)
		vals := c.ListValues()
		if start < 0 || end < start || end > int64(vals.Len()) {
			return nil
		}
		out := make([]any, 0, end-start)
		for j := start; j < end; j++ {
			out = append(out, toAvro(vals, int(j)))
		}
		return out
	}
	return nil
}

// uriOf is local path p, under the table's directory, as the table's location names
// it: a file: URI where the location is one.
func (w *Write) uriOf(p string) string {
	rel, err := filepath.Rel(w.dir, p)
	if err != nil {
		return p
	}
	return strings.TrimSuffix(w.loc, "/") + "/" + filepath.ToSlash(rel)
}

func (w *Write) newSnapshotID() int64 {
	taken := map[int64]bool{}
	if snaps, ok := w.meta["snapshots"].([]any); ok {
		for _, s := range snaps {
			if sm, ok := s.(map[string]any); ok {
				taken[numberOf(sm["snapshot-id"])] = true
			}
		}
	}
	for {
		var b [8]byte
		if _, err := rand.Read(b[:]); err != nil {
			panic(err) // crypto/rand does not fail on the systems Go supports
		}
		id := int64(binary.LittleEndian.Uint64(b[:]) & math.MaxInt64)
		if id != 0 && !taken[id] {
			return id
		}
	}
}

// numberOf is a metadata file's number, decoded with UseNumber or written by this
// file; 0 for none.
func numberOf(v any) int64 {
	switch n := v.(type) {
	case json.Number:
		i, _ := n.Int64()
		return i
	case int64:
		return n
	case int:
		return int64(n)
	case int32:
		return int64(n)
	case float64:
		return int64(n)
	}
	return 0
}

// dataMetrics is the data_file record of the Parquet file at path, from its footer:
// its record count and size, and each column's sizes, value and null counts, and
// bounds in Iceberg's single-value serialization, a string's or binary's truncated
// to 16 characters or bytes, the upper one rounded up.
func dataMetrics(f dataFile, w *Write) (map[string]any, error) {
	path := f.path
	st, err := os.Stat(path)
	if err != nil {
		return nil, uerr.Wrap(err, uerr.KindIO, "sink_iceberg", "the data file")
	}
	r, err := file.OpenParquetFile(path, false)
	if err != nil {
		return nil, uerr.Wrap(err, uerr.KindIO, "sink_iceberg", "reading the data file's footer")
	}
	defer r.Close()
	md := r.MetaData()
	sizes, values, nulls, lowers, uppers := []any{}, []any{}, []any{}, []any{}, []any{}
	kv := func(id int32, v any) map[string]any { return map[string]any{"key": id, "value": v} }
	for c, id := range w.IDs {
		prim := ""
		for _, f := range w.schema.Fields {
			if f.ID == id {
				_ = json.Unmarshal(f.Type, &prim)
			}
		}
		var size, count, nullCount int64
		nullsKnown, boundsKnown := true, true
		var lo, hi []byte
		for g := range md.NumRowGroups() {
			cc, err := md.RowGroup(g).ColumnChunk(c)
			if err != nil {
				return nil, uerr.Wrap(err, uerr.KindIO, "sink_iceberg", "reading the data file's footer")
			}
			size += cc.TotalCompressedSize()
			count += cc.NumValues()
			stats, err := cc.Statistics()
			if err != nil || stats == nil {
				nullsKnown, boundsKnown = false, false
				continue
			}
			if stats.HasNullCount() {
				nullCount += stats.NullCount()
			} else {
				nullsKnown = false
			}
			if !stats.HasMinMax() {
				// A chunk of nulls alone has no bounds, and bounds none of its values.
				if !stats.HasNullCount() || stats.NullCount() != cc.NumValues() {
					boundsKnown = false
				}
				continue
			}
			l, h, ok := boundBytes(prim, stats)
			if !ok {
				boundsKnown = false
				continue
			}
			if lo == nil || lessBound(prim, l, lo) {
				lo = l
			}
			if hi == nil || lessBound(prim, hi, h) {
				hi = h
			}
		}
		sizes = append(sizes, kv(id, size))
		values = append(values, kv(id, count))
		if nullsKnown {
			nulls = append(nulls, kv(id, nullCount))
		}
		if boundsKnown && lo != nil {
			if l, h, ok := truncateBounds(prim, lo, hi); ok {
				lowers = append(lowers, kv(id, l))
				if h != nil {
					uppers = append(uppers, kv(id, h))
				}
			}
		}
	}
	return map[string]any{
		"content": int32(0), "file_path": f.uri, "file_format": "PARQUET", "partition": w.partitionRecord(f.values),
		"record_count": md.NumRows, "file_size_in_bytes": st.Size(), "column_sizes": sizes,
		"value_counts": values, "null_value_counts": nulls, "nan_value_counts": nil,
		"lower_bounds": lowers, "upper_bounds": uppers, "key_metadata": nil, "split_offsets": nil,
		"equality_ids": nil, "sort_order_id": nil,
	}, nil
}

// boundBytes is a chunk's min and max in Iceberg's single-value serialization for a
// column of Iceberg type prim; ok is false for a type whose bounds are not written.
func boundBytes(prim string, st metadata.TypedStatistics) (lo, hi []byte, ok bool) {
	le32 := func(v uint32) []byte { return binary.LittleEndian.AppendUint32(nil, v) }
	le64 := func(v uint64) []byte { return binary.LittleEndian.AppendUint64(nil, v) }
	switch s := st.(type) {
	case *metadata.Int32Statistics:
		if prim == "int" || prim == "date" {
			return le32(uint32(s.Min())), le32(uint32(s.Max())), true
		}
	case *metadata.Int64Statistics:
		switch prim {
		case "long", "time", "timestamp", "timestamptz":
			return le64(uint64(s.Min())), le64(uint64(s.Max())), true
		}
	case *metadata.Float32Statistics:
		if prim == "float" && !math.IsNaN(float64(s.Min())) && !math.IsNaN(float64(s.Max())) {
			return le32(math.Float32bits(s.Min())), le32(math.Float32bits(s.Max())), true
		}
	case *metadata.Float64Statistics:
		if prim == "double" && !math.IsNaN(s.Min()) && !math.IsNaN(s.Max()) {
			return le64(math.Float64bits(s.Min())), le64(math.Float64bits(s.Max())), true
		}
	case *metadata.ByteArrayStatistics:
		if prim == "string" || prim == "binary" {
			return bytes.Clone([]byte(s.Min())), bytes.Clone([]byte(s.Max())), true
		}
	}
	return nil, nil, false
}

// lessBound reports whether bound a is below bound b, both of a column of Iceberg
// type prim in its single-value serialization.
func lessBound(prim string, a, b []byte) bool {
	x, okx := boundOf(prim, a)
	y, oky := boundOf(prim, b)
	if !okx || !oky {
		return false
	}
	switch xv := x.(type) {
	case int64:
		return xv < y.(int64)
	case float64:
		return xv < y.(float64)
	case []byte:
		return bytes.Compare(xv, y.([]byte)) < 0
	}
	return false
}

// boundWidth is how many characters of a string, or bytes of binary, a bound keeps,
// as Iceberg's default metrics mode, truncate(16), keeps.
const boundWidth = 16

// truncateBounds is lo and hi kept to boundWidth: lo cut, hi cut and rounded up, or
// nil where no shorter string is above it.
func truncateBounds(prim string, lo, hi []byte) ([]byte, []byte, bool) {
	cut := func(b []byte) ([]byte, bool) {
		if prim == "string" {
			if !utf8.Valid(b) {
				return nil, false
			}
			if utf8.RuneCount(b) <= boundWidth {
				return b, false
			}
			n, i := 0, 0
			for i = range string(b) {
				if n == boundWidth {
					break
				}
				n++
			}
			return b[:i], true
		}
		if prim == "binary" && len(b) > boundWidth {
			return b[:boundWidth], true
		}
		return b, false
	}
	if prim != "string" && prim != "binary" {
		return lo, hi, true
	}
	l, _ := cut(lo)
	if l == nil {
		return nil, nil, false
	}
	h, cutHi := cut(hi)
	if h == nil {
		return l, nil, true
	}
	if cutHi {
		if prim == "string" {
			h = roundUpString(h)
		} else {
			h, _ = successor(h)
		}
	}
	return l, h, true
}

// roundUpString is the least valid UTF-8 string of its length or shorter above every
// string with prefix p: its last code point raised by one, as Iceberg's writers round
// a truncated upper bound; nil where none is.
func roundUpString(p []byte) []byte {
	rs := []rune(string(p))
	for i := len(rs) - 1; i >= 0; i-- {
		r := rs[i] + 1
		if r >= 0xD800 && r <= 0xDFFF {
			r = 0xE000
		}
		if r <= utf8.MaxRune {
			rs[i] = r
			return []byte(string(rs[:i+1]))
		}
	}
	return nil
}

const manifestEntrySchema = `{"type":"record","name":"manifest_entry","fields":[
{"name":"status","type":"int","field-id":0},
{"name":"snapshot_id","type":["null","long"],"default":null,"field-id":1},
{"name":"sequence_number","type":["null","long"],"default":null,"field-id":3},
{"name":"file_sequence_number","type":["null","long"],"default":null,"field-id":4},
{"name":"data_file","field-id":2,"type":{"type":"record","name":"r2","fields":[
{"name":"content","type":"int","field-id":134},
{"name":"file_path","type":"string","field-id":100},
{"name":"file_format","type":"string","field-id":101},
{"name":"partition","field-id":102,"type":{"type":"record","name":"r102","fields":[]}},
{"name":"record_count","type":"long","field-id":103},
{"name":"file_size_in_bytes","type":"long","field-id":104},
{"name":"column_sizes","default":null,"field-id":108,"type":["null",{"type":"array","logicalType":"map","items":{"type":"record","name":"k117_v118","fields":[{"name":"key","type":"int","field-id":117},{"name":"value","type":"long","field-id":118}]}}]},
{"name":"value_counts","default":null,"field-id":109,"type":["null",{"type":"array","logicalType":"map","items":{"type":"record","name":"k119_v120","fields":[{"name":"key","type":"int","field-id":119},{"name":"value","type":"long","field-id":120}]}}]},
{"name":"null_value_counts","default":null,"field-id":110,"type":["null",{"type":"array","logicalType":"map","items":{"type":"record","name":"k121_v122","fields":[{"name":"key","type":"int","field-id":121},{"name":"value","type":"long","field-id":122}]}}]},
{"name":"nan_value_counts","default":null,"field-id":137,"type":["null",{"type":"array","logicalType":"map","items":{"type":"record","name":"k138_v139","fields":[{"name":"key","type":"int","field-id":138},{"name":"value","type":"long","field-id":139}]}}]},
{"name":"lower_bounds","default":null,"field-id":125,"type":["null",{"type":"array","logicalType":"map","items":{"type":"record","name":"k126_v127","fields":[{"name":"key","type":"int","field-id":126},{"name":"value","type":"bytes","field-id":127}]}}]},
{"name":"upper_bounds","default":null,"field-id":128,"type":["null",{"type":"array","logicalType":"map","items":{"type":"record","name":"k129_v130","fields":[{"name":"key","type":"int","field-id":129},{"name":"value","type":"bytes","field-id":130}]}}]},
{"name":"key_metadata","type":["null","bytes"],"default":null,"field-id":131},
{"name":"split_offsets","default":null,"field-id":132,"type":["null",{"type":"array","items":"long","element-id":133}]},
{"name":"equality_ids","default":null,"field-id":135,"type":["null",{"type":"array","items":"int","element-id":136}]},
{"name":"sort_order_id","type":["null","int"],"default":null,"field-id":140}]}}]}`

const manifestFileSchema = `{"type":"record","name":"manifest_file","fields":[
{"name":"manifest_path","type":"string","field-id":500},
{"name":"manifest_length","type":"long","field-id":501},
{"name":"partition_spec_id","type":"int","field-id":502},
{"name":"content","type":"int","field-id":517},
{"name":"sequence_number","type":"long","field-id":515},
{"name":"min_sequence_number","type":"long","field-id":516},
{"name":"added_snapshot_id","type":"long","field-id":503},
{"name":"added_files_count","type":"int","field-id":504},
{"name":"existing_files_count","type":"int","field-id":505},
{"name":"deleted_files_count","type":"int","field-id":506},
{"name":"added_rows_count","type":"long","field-id":512},
{"name":"existing_rows_count","type":"long","field-id":513},
{"name":"deleted_rows_count","type":"long","field-id":514},
{"name":"partitions","default":null,"field-id":507,"type":["null",{"type":"array","element-id":508,"items":{"type":"record","name":"r508","fields":[
{"name":"contains_null","type":"boolean","field-id":509},
{"name":"contains_nan","type":["null","boolean"],"default":null,"field-id":518},
{"name":"lower_bound","type":["null","bytes"],"default":null,"field-id":510},
{"name":"upper_bound","type":["null","bytes"],"default":null,"field-id":511}]}}]},
{"name":"key_metadata","type":["null","bytes"],"default":null,"field-id":519}]}`

// writeAvro writes records to a new Avro file at path, of schema and header metadata
// meta, the schema's field IDs kept in its header; it returns the file's length.
func writeAvro(path, schema string, meta map[string]string, records []map[string]any) (int64, error) {
	f, err := os.Create(path)
	if err != nil {
		return 0, uerr.Wrap(err, uerr.KindIO, "sink_iceberg", "creating %s", path)
	}
	md := make(map[string][]byte, len(meta))
	for k, v := range meta {
		md[k] = []byte(v)
	}
	enc, err := ocf.NewEncoder(schema, f, ocf.WithMetadata(md), ocf.WithCodec(ocf.Deflate),
		ocf.WithSchemaMarshaler(ocf.FullSchemaMarshaler), ocf.WithEncoderSchemaCache(&avro.SchemaCache{}))
	if err != nil {
		f.Close()
		os.Remove(path)
		return 0, uerr.Wrap(err, uerr.KindInternal, "sink_iceberg", "an Avro schema of a manifest")
	}
	for _, r := range records {
		if err := enc.Encode(r); err != nil {
			f.Close()
			os.Remove(path)
			return 0, uerr.Wrap(err, uerr.KindInternal, "sink_iceberg", "encoding a manifest's entry")
		}
	}
	if err := enc.Close(); err != nil {
		f.Close()
		os.Remove(path)
		return 0, uerr.Wrap(err, uerr.KindIO, "sink_iceberg", "writing %s", path)
	}
	n, err := f.Seek(0, io.SeekCurrent)
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	if err != nil {
		os.Remove(path)
		return 0, uerr.Wrap(err, uerr.KindIO, "sink_iceberg", "writing %s", path)
	}
	return n, nil
}

// writeManifest writes the manifest of the data files of metrics ms, added by
// snapshot snapID, their sequence number inherited from the manifest list's.
func (w *Write) writeManifest(snapID int64, ms []map[string]any) (string, int64, error) {
	path := filepath.Join(w.dir, "metadata", newUUID()+"-m0.avro")
	entries := make([]map[string]any, len(ms))
	for i, m := range ms {
		entries[i] = map[string]any{"status": int32(1), "snapshot_id": snapID, "sequence_number": nil,
			"file_sequence_number": nil, "data_file": m}
	}
	n, err := writeAvro(path, w.entrySchema(), w.manifestMeta("data"), entries)
	return path, n, err
}

// summaries is a manifest list entry's partition summaries: none for a partitioned
// table's, which a reader takes as no pruning of the manifest; an empty list for an
// unpartitioned one's.
func (w *Write) summaries() any {
	if w.Partitioned() {
		return nil
	}
	return []any{}
}

// manifestMeta is the header metadata of a manifest of the table's, of content data
// or deletes.
func (w *Write) manifestMeta(content string) map[string]string {
	sch, _ := json.Marshal(schemaJSON(w.schema))
	return map[string]string{
		"schema": string(sch), "schema-id": strconv.Itoa(w.schema.ID), "partition-spec": w.specJSON,
		"partition-spec-id": strconv.Itoa(w.specID), "format-version": "2", "content": content,
	}
}

// parentManifests is the manifest list of the table's current snapshot as records to
// write again, none for a table of no snapshot.
func (w *Write) parentManifests(ctx context.Context) ([]map[string]any, error) {
	cur := numberOf(w.meta["current-snapshot-id"])
	if cur <= 0 {
		return nil, nil
	}
	var list string
	for _, s := range w.meta["snapshots"].([]any) {
		if sm, ok := s.(map[string]any); ok && numberOf(sm["snapshot-id"]) == cur {
			list, _ = sm["manifest-list"].(string)
		}
	}
	if list == "" {
		return nil, uerr.New(uerr.KindValue, "sink_iceberg", "the table's current snapshot has no manifest list")
	}
	recs, err := readAvro(ctx, list)
	if err != nil {
		return nil, err
	}
	defer release(recs)
	var out []map[string]any
	for _, rec := range recs {
		for i := range int(rec.NumRows()) {
			e := map[string]any{}
			// Each field by its v2 name, or the name an older writer gave it. One of
			// none, or not of integers, is refused: a count read as 0 would tell a
			// reader the manifest holds no file, and it would pass the files over.
			for _, f := range []struct {
				name, alias string
				long        bool
			}{{"manifest_path", "", false}, {"manifest_length", "", true}, {"partition_spec_id", "", false},
				{"content", "", false}, {"sequence_number", "", true}, {"min_sequence_number", "", true},
				{"added_snapshot_id", "", true}, {"added_files_count", "added_data_files_count", false},
				{"existing_files_count", "existing_data_files_count", false},
				{"deleted_files_count", "deleted_data_files_count", false}, {"added_rows_count", "", true},
				{"existing_rows_count", "", true}, {"deleted_rows_count", "", true}} {
				a := column(rec, f.name)
				if a == nil && f.alias != "" {
					a = column(rec, f.alias)
				}
				if a == nil {
					return nil, notManifest(list, f.name)
				}
				if f.name == "manifest_path" {
					e[f.name] = a.ValueStr(i)
					continue
				}
				v := intAt(a, i)
				if v < 0 || a.IsNull(i) {
					return nil, notManifest(list, "an integer "+f.name)
				}
				if f.long {
					e[f.name] = v
				} else {
					e[f.name] = int32(v)
				}
			}
			parts, err := summaries(column(rec, "partitions"), i)
			if err != nil {
				return nil, notManifest(list, "partitions of field summaries")
			}
			e["partitions"], e["key_metadata"] = parts, binaryAt(column(rec, "key_metadata"), i)
			out = append(out, e)
		}
	}
	return out, nil
}

// writeList writes the manifest list of snapshot snapID, of sequence number seq.
func (w *Write) writeList(path string, snapID, seq int64, entries []map[string]any) error {
	meta := map[string]string{"snapshot-id": strconv.FormatInt(snapID, 10),
		"sequence-number": strconv.FormatInt(seq, 10), "format-version": "2"}
	if cur := numberOf(w.meta["current-snapshot-id"]); cur > 0 {
		meta["parent-snapshot-id"] = strconv.FormatInt(cur, 10)
	}
	_, err := writeAvro(path, manifestFileSchema, meta, entries)
	return err
}

// addSnapshot makes snapshot snapID, of the manifest list at listURI, the table's
// current one in w.meta, its summary ch's.
func (w *Write) addSnapshot(snapID, seq int64, listURI string, ch change) {
	now := time.Now().UnixMilli()
	n := func(v int64) string { return strconv.FormatInt(v, 10) }
	summary := map[string]any{"operation": ch.op}
	if ch.addedFiles > 0 {
		summary["added-data-files"], summary["added-records"], summary["added-files-size"] =
			n(ch.addedFiles), n(ch.addedRows), n(ch.addedSize)
	}
	if ch.deletedFiles > 0 {
		summary["deleted-data-files"], summary["deleted-records"] = n(ch.deletedFiles), n(ch.deletedRows)
	}
	if ch.deletedOther > 0 {
		summary["removed-delete-files"] = n(ch.deletedOther)
	}
	if ch.replace {
		summary["replace-partitions"] = "true"
	}
	snap := map[string]any{"snapshot-id": snapID, "sequence-number": seq, "timestamp-ms": now,
		"manifest-list": listURI, "summary": summary, "schema-id": w.schema.ID}
	cur := numberOf(w.meta["current-snapshot-id"])
	if cur > 0 {
		snap["parent-snapshot-id"] = cur
	}
	switch {
	case (ch.op == "overwrite" && !ch.replace) || cur <= 0:
		summary["total-records"], summary["total-data-files"], summary["total-delete-files"] =
			n(ch.addedRows), n(ch.addedFiles), "0"
	default:
		for _, s := range w.meta["snapshots"].([]any) {
			sm, ok := s.(map[string]any)
			if !ok || numberOf(sm["snapshot-id"]) != cur {
				continue
			}
			ps, _ := sm["summary"].(map[string]any)
			for k, add := range map[string]int64{"total-records": ch.addedRows - ch.deletedRows,
				"total-data-files": ch.addedFiles - ch.deletedFiles, "total-delete-files": -ch.deletedOther} {
				if v, ok := ps[k].(string); ok {
					if t, err := strconv.ParseInt(v, 10, 64); err == nil {
						summary[k] = n(t + add)
					}
				}
			}
		}
	}
	appendTo := func(key string, v any) {
		list, _ := w.meta[key].([]any)
		w.meta[key] = append(list, v)
	}
	appendTo("snapshots", snap)
	appendTo("snapshot-log", map[string]any{"snapshot-id": snapID, "timestamp-ms": now})
	w.meta["current-snapshot-id"] = snapID
	w.meta["last-sequence-number"] = seq
	refs, _ := w.meta["refs"].(map[string]any)
	if refs == nil {
		refs = map[string]any{}
	}
	refs["main"] = map[string]any{"snapshot-id": snapID, "type": "branch"}
	w.meta["refs"] = refs
}

// commitMetadata writes w.meta as the next metadata version and points
// version-hint.text at it: linked to its name, which fails where another commit took
// the name first.
func (w *Write) commitMetadata(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	dir := filepath.Join(w.dir, "metadata")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return uerr.Wrap(err, uerr.KindIO, "sink_iceberg", "making the table's metadata directory")
	}
	now := time.Now().UnixMilli()
	if w.version > 0 {
		list, _ := w.meta["metadata-log"].([]any)
		w.meta["metadata-log"] = append(list, map[string]any{"timestamp-ms": w.meta["last-updated-ms"],
			"metadata-file": w.uriOf(filepath.Join(dir, fmt.Sprintf("v%d.metadata.json", w.version)))})
	}
	w.meta["last-updated-ms"] = now
	body, err := json.MarshalIndent(w.meta, "", " ")
	if err != nil {
		return uerr.Wrap(err, uerr.KindInternal, "sink_iceberg", "the table's metadata")
	}
	next := w.version + 1
	final := filepath.Join(dir, fmt.Sprintf("v%d.metadata.json", next))
	tmp, err := os.CreateTemp(dir, ".v*.metadata.json.tmp")
	if err != nil {
		return uerr.Wrap(err, uerr.KindIO, "sink_iceberg", "writing the table's metadata")
	}
	defer os.Remove(tmp.Name())
	if _, err := tmp.Write(body); err != nil {
		tmp.Close()
		return uerr.Wrap(err, uerr.KindIO, "sink_iceberg", "writing the table's metadata")
	}
	if err := tmp.Close(); err != nil {
		return uerr.Wrap(err, uerr.KindIO, "sink_iceberg", "writing the table's metadata")
	}
	if err := os.Link(tmp.Name(), final); err != nil {
		if errors.Is(err, fs.ErrExist) {
			return uerr.Wrap(ErrCommitConflict, uerr.KindIO, "sink_iceberg",
				"%s was committed by another writer since this write began", final).
				Hint("nothing of this write is left in the table; write again")
		}
		return uerr.Wrap(err, uerr.KindIO, "sink_iceberg", "committing %s", final)
	}
	hint, err := os.CreateTemp(dir, ".version-hint.*.tmp")
	if err == nil {
		_, err = hint.WriteString(strconv.Itoa(next))
		if cerr := hint.Close(); err == nil {
			err = cerr
		}
		if err == nil {
			err = os.Rename(hint.Name(), filepath.Join(dir, "version-hint.text"))
		}
		os.Remove(hint.Name())
		if err == nil {
			// Hadoop's local file system keeps a checksum beside each file it writes;
			// the hint's, written by Spark, no longer matches, and a Hadoop reader
			// would log the mismatch and list the directory instead of reading it.
			if rerr := os.Remove(filepath.Join(dir, ".version-hint.text.crc")); rerr != nil && !errors.Is(rerr, fs.ErrNotExist) {
				err = rerr
			}
		}
	}
	if err != nil {
		// The commit stands: v<next> is the newest version, which a reader finds
		// without the hint.
		return uerr.Wrap(err, uerr.KindIO, "sink_iceberg", "pointing version-hint.text at %s", final)
	}
	return nil
}

// summaries is row i of a manifest list's partitions, its field summaries, as
// records to write again: nil where null.
func summaries(a arrow.Array, i int) ([]any, error) {
	if a == nil || a.IsNull(i) {
		return nil, nil
	}
	l, ok := a.(listLike)
	if !ok {
		return nil, errors.New("not a list")
	}
	st, ok := l.ListValues().(*array.Struct)
	if !ok {
		return nil, errors.New("not a list of records")
	}
	start, end := l.ValueOffsets(i)
	if start < 0 || end < start || end > int64(st.Len()) {
		return nil, errors.New("offsets out of range")
	}
	nulls, nans := field(st, "contains_null"), field(st, "contains_nan")
	lo, hi := field(st, "lower_bound"), field(st, "upper_bound")
	b, isBool := nulls.(*array.Boolean)
	if !isBool {
		return nil, errors.New("no contains_null")
	}
	out := []any{}
	for j := int(start); j < int(end); j++ {
		r := map[string]any{"contains_null": b.Value(j), "contains_nan": nil,
			"lower_bound": binaryAt(lo, j), "upper_bound": binaryAt(hi, j)}
		if n, ok := nans.(*array.Boolean); ok && !n.IsNull(j) {
			r["contains_nan"] = n.Value(j)
		}
		out = append(out, r)
	}
	return out, nil
}

// binaryAt is row j of a binary column, copied; nil where absent or null.
func binaryAt(a arrow.Array, j int) any {
	if b, ok := a.(*array.Binary); ok && !b.IsNull(j) {
		return bytes.Clone(b.Value(j))
	}
	return nil
}

// newUUID is a random UUID, version 4.
func newUUID() string {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		panic(err)
	}
	b[6] = b[6]&0x0f | 0x40
	b[8] = b[8]&0x3f | 0x80
	h := hex.EncodeToString(b[:])
	return h[:8] + "-" + h[8:12] + "-" + h[12:16] + "-" + h[16:20] + "-" + h[20:]
}
