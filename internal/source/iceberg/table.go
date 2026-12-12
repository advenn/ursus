// Package iceberg reads Apache Iceberg tables (step 564, I2 of v0.9-scope.md): a
// table's metadata file, the snapshot asked for and its schema, and, through its
// manifest list and manifests, the data files a scan of it reads. The data files are
// read by the Parquet source, its columns matched by field ID
// (parquet.Evolution.ByFieldID).
package iceberg

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/advenn/ursus/dtype"
	"github.com/advenn/ursus/internal/uerr"
)

// maxMetadataBytes is the largest metadata file read: years of snapshots of a busy
// table take some megabytes.
const maxMetadataBytes = 256 << 20

// Table is a table's metadata file as read.
type Table struct {
	Path string // the metadata file
	Meta Metadata
	// FS is the file system the table's files are read in, nil for the local one
	// (step 572); root is the table's directory in it.
	FS   fs.FS
	root string
}

// Metadata is the part of a table's metadata file a scan reads.
type Metadata struct {
	FormatVersion     int               `json:"format-version"`
	Location          string            `json:"location"`
	CurrentSchemaID   *int              `json:"current-schema-id"`
	Schema            *Schema           `json:"schema"` // format v1's one schema
	Schemas           []Schema          `json:"schemas"`
	CurrentSnapshotID *int64            `json:"current-snapshot-id"`
	Snapshots         []Snapshot        `json:"snapshots"`
	SnapshotLog       []SnapshotLogItem `json:"snapshot-log"`
	DefaultSpecID     *int              `json:"default-spec-id"`
	PartitionSpecs    []PartitionSpec   `json:"partition-specs"`
	PartitionSpec     []PartitionField  `json:"partition-spec"` // format v1's one spec
}

// PartitionSpec is one of a table's partition specs.
type PartitionSpec struct {
	ID     int              `json:"spec-id"`
	Fields []PartitionField `json:"fields"`
}

// PartitionField is a field of a partition spec: a transform of a source column.
type PartitionField struct {
	SourceID  int32  `json:"source-id"`
	FieldID   int32  `json:"field-id"`
	Name      string `json:"name"`
	Transform string `json:"transform"`
}

// spec is the fields of the table's partition spec of ID id, or of its default one
// where id is nil; ok is false where it holds no such spec, or, with id nil, where it
// holds more than one and names none its default: a manifest's files are then read
// with no partition values.
func (t *Table) spec(id *int) (fields []PartitionField, ok bool) {
	m := &t.Meta
	if id == nil {
		if m.DefaultSpecID == nil {
			switch {
			case len(m.PartitionSpecs) == 1:
				return m.PartitionSpecs[0].Fields, true
			case len(m.PartitionSpecs) == 0:
				return m.PartitionSpec, true
			}
			return nil, false
		}
		id = m.DefaultSpecID
	}
	for _, s := range m.PartitionSpecs {
		if s.ID == *id {
			return s.Fields, true
		}
	}
	if len(m.PartitionSpecs) == 0 && *id == 0 {
		return m.PartitionSpec, true
	}
	return nil, false
}

// Snapshot is one of a table's snapshots.
type Snapshot struct {
	ID           int64    `json:"snapshot-id"`
	TimestampMs  int64    `json:"timestamp-ms"`
	ManifestList string   `json:"manifest-list"`
	Manifests    []string `json:"manifests"` // format v1, where there is no list
	SchemaID     *int     `json:"schema-id"`
}

// SnapshotLogItem is when a snapshot became the table's current one.
type SnapshotLogItem struct {
	SnapshotID  int64 `json:"snapshot-id"`
	TimestampMs int64 `json:"timestamp-ms"`
}

// Schema is one of a table's schemas.
type Schema struct {
	ID     int     `json:"schema-id"`
	Fields []Field `json:"fields"`
}

// Field is a field of a schema or of a struct.
type Field struct {
	ID       int32           `json:"id"`
	Name     string          `json:"name"`
	Required bool            `json:"required"`
	Type     json.RawMessage `json:"type"`
}

// LocalPath is uri as a path of the local file system: a file: URI's path, or uri
// itself where it has no scheme. The path is taken as written, as Iceberg's Java
// writers and pyiceberg take it, not unescaped: a partition's directory they escape,
// s=a%2Fb, is named so on disk (step 572). Any other scheme is refused: a table in
// other storage is read through an fs.FS (LoadFS).
func LocalPath(uri string) (string, error) {
	scheme, rest, ok := splitScheme(uri)
	if !ok {
		return uri, nil
	}
	if strings.EqualFold(scheme, "file") {
		// file:/p, file:///p and file://host/p are each /p.
		if strings.HasPrefix(rest, "//") {
			rest = rest[2:]
			if j := strings.IndexByte(rest, '/'); j > 0 {
				rest = rest[j:]
			}
		}
		return rest, nil
	}
	return "", uerr.New(uerr.KindUnsupported, "scan_iceberg",
		"%s is in %s storage, and the table is read from local files", uri, scheme).
		Hint("ScanIcebergFS reads a table through an fs.FS of yours, over object storage among others")
}

// metadataVersion matches a metadata file's name and its version: v3.metadata.json,
// as the Hadoop catalog names one, or 00003-<uuid>.metadata.json, as others do.
var metadataVersion = regexp.MustCompile(`^v?(\d+)(?:-[^/]*)?\.metadata\.json$`)

// Load reads the table at location: a metadata file, or a table's directory, whose
// metadata/version-hint.text names its current metadata file, or, where there is
// none, its metadata file of the highest version.
func Load(ctx context.Context, location string) (*Table, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	p, err := LocalPath(location)
	if err != nil {
		return nil, err
	}
	return load(nil, p)
}

// LoadFS reads the table at name in fsys, as Load reads one at a path: a metadata
// file, under the table's metadata/, or the table's directory. Its files are read in
// fsys, each at its path below the table's location, as its metadata gives it, under
// the table's directory (step 572): a table copied or mounted out of the storage it
// was written in reads where it lies.
func LoadFS(ctx context.Context, fsys fs.FS, name string) (*Table, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if fsys == nil || !fs.ValidPath(name) {
		return nil, uerr.New(uerr.KindValue, "scan_iceberg", "%q in a file system of %T: no table's path", name, fsys).
			Hint("a path in an fs.FS is slash-separated and unrooted, as fs.ValidPath has it")
	}
	return load(fsys, name)
}

// load reads the table at p, in fsys, or a local path where fsys is nil.
func load(fsys fs.FS, p string) (*Table, error) {
	root := p
	if strings.HasSuffix(p, ".metadata.json") {
		root = path.Dir(path.Dir(p))
	} else {
		var err error
		if p, err = currentMetadata(fsys, joinIn(fsys, p, "metadata")); err != nil {
			return nil, err
		}
	}
	f, err := openIn(fsys, p)
	if err != nil {
		return nil, uerr.Wrap(err, uerr.KindIO, "scan_iceberg", "opening the table's metadata")
	}
	defer f.Close()
	b, err := io.ReadAll(io.LimitReader(f, maxMetadataBytes+1))
	if err != nil {
		return nil, uerr.Wrap(err, uerr.KindIO, "scan_iceberg", "reading %s", p)
	}
	if len(b) > maxMetadataBytes {
		return nil, uerr.New(uerr.KindValue, "scan_iceberg", "%s is larger than %d bytes", p, maxMetadataBytes)
	}
	t, err := parse(p, b)
	if err != nil {
		return nil, err
	}
	t.FS, t.root = fsys, root
	return t, nil
}

// openIn opens name in fsys, or the local file of path name where fsys is nil.
func openIn(fsys fs.FS, name string) (fs.File, error) {
	if fsys == nil {
		return os.Open(name)
	}
	return fsys.Open(name)
}

// joinIn joins path elements as fsys's paths join, or the local file system's where
// fsys is nil.
func joinIn(fsys fs.FS, elem ...string) string {
	if fsys == nil {
		return filepath.Join(elem...)
	}
	return path.Join(elem...)
}

// Name is the name of the file of uri in the table's storage: its local path, or, in
// an fs.FS, its path below the table's location under the table's directory, whatever
// its scheme; a file not below the location is refused.
func (t *Table) Name(uri string) (string, error) {
	if t.FS == nil {
		return LocalPath(uri)
	}
	rel, ok := below(t.Meta.Location, uri)
	if !ok {
		return "", uerr.New(uerr.KindUnsupported, "scan_iceberg",
			"%s is not below the table's location, %s: through an fs.FS, a table's files are read below it", uri,
			t.Meta.Location)
	}
	return path.Join(t.root, rel), nil
}

// below is uri's path below location, each taken as its host and path, so the
// schemes s3: and s3a:, or file:/ and file:///, are one; false where uri is not below
// it, or its path below it climbs out.
func below(location, uri string) (string, bool) {
	l, u := strings.TrimSuffix(hostPath(location), "/"), hostPath(uri)
	if l == "" || !strings.HasPrefix(u, l+"/") {
		return "", false
	}
	rel := path.Clean(u[len(l)+1:])
	return rel, fs.ValidPath(rel) && rel != "."
}

// hostPath is a URI's host and path, as written, or a path without a scheme as it
// is, slashed.
func hostPath(uri string) string {
	_, rest, ok := splitScheme(uri)
	if !ok {
		return filepath.ToSlash(uri)
	}
	return strings.TrimPrefix(rest, "//")
}

// splitScheme is uri's scheme and the rest of it, as written, not unescaped; false
// for a path, a Windows one of a drive letter among them.
func splitScheme(uri string) (scheme, rest string, ok bool) {
	i := strings.IndexByte(uri, ':')
	if i < 2 {
		return "", "", false
	}
	for k, r := range uri[:i] {
		letter := r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z'
		if !letter && (k == 0 || !(r >= '0' && r <= '9' || r == '+' || r == '-' || r == '.')) {
			return "", "", false
		}
	}
	return uri[:i], uri[i+1:], true
}

// open opens the file of name, as Name gives it, in the table's storage.
func (t *Table) open(name string) (fs.File, error) { return openIn(t.FS, name) }

// parse is the table whose metadata file, at p, holds b.
func parse(p string, b []byte) (*Table, error) {
	t := &Table{Path: p}
	if err := json.Unmarshal(b, &t.Meta); err != nil {
		return nil, uerr.Wrap(err, uerr.KindValue, "scan_iceberg", "%s is not a table's metadata", p)
	}
	if v := t.Meta.FormatVersion; v < 1 || v > 3 {
		return nil, uerr.New(uerr.KindUnsupported, "scan_iceberg", "%s is of format version %d", p, v).
			Hint("ursus reads Iceberg's format versions 1, 2 and 3")
	}
	return t, nil
}

// currentMetadata is the current metadata file in dir, in fsys, or a local
// directory where fsys is nil.
func currentMetadata(fsys fs.FS, dir string) (string, error) {
	var hint []byte
	var ents []fs.DirEntry
	var err error
	if fsys == nil {
		hint, _ = os.ReadFile(filepath.Join(dir, "version-hint.text"))
	} else {
		hint, _ = fs.ReadFile(fsys, path.Join(dir, "version-hint.text"))
	}
	if v := strings.TrimSpace(string(hint)); v != "" {
		if _, err := strconv.Atoi(v); err == nil {
			return joinIn(fsys, dir, "v"+v+".metadata.json"), nil
		}
	}
	if fsys == nil {
		ents, err = os.ReadDir(dir)
	} else {
		ents, err = fs.ReadDir(fsys, dir)
	}
	if err != nil {
		return "", uerr.Wrap(err, uerr.KindIO, "scan_iceberg", "listing the table's metadata")
	}
	best, bestV := "", -1
	for _, e := range ents {
		m := metadataVersion.FindStringSubmatch(e.Name())
		if m == nil {
			continue
		}
		if v, err := strconv.Atoi(m[1]); err == nil && v > bestV {
			best, bestV = e.Name(), v
		}
	}
	if best == "" {
		return "", uerr.New(uerr.KindIO, "scan_iceberg", "%s holds no metadata file", dir).
			Hint("a table's location holds metadata/, with its metadata files")
	}
	return joinIn(fsys, dir, best), nil
}

// Pick returns the snapshot a scan reads and the schema it reads it in: the one of
// ID id, or the table's current one as of asOf, or else its current one; nil where the
// table has none yet. A snapshot asked for by ID or time is read in its own schema,
// as pyiceberg and Spark read one; the current one in the table's current schema.
func (t *Table) Pick(id *int64, asOf *time.Time) (*Snapshot, *Schema, error) {
	m := &t.Meta
	var want *int64
	switch {
	case id != nil:
		want = id
	case asOf != nil:
		ms := asOf.UnixMilli()
		log := m.SnapshotLog
		if len(log) == 0 { // a writer that keeps no log: the snapshots' own times
			for _, s := range m.Snapshots {
				log = append(log, SnapshotLogItem{SnapshotID: s.ID, TimestampMs: s.TimestampMs})
			}
		}
		best := int64(-1 << 63)
		for _, l := range log {
			if l.TimestampMs <= ms && l.TimestampMs >= best {
				v := l.SnapshotID
				want, best = &v, l.TimestampMs
			}
		}
		if want == nil {
			return nil, nil, uerr.New(uerr.KindValue, "scan_iceberg",
				"the table had no snapshot as of %s", asOf.UTC().Format(time.RFC3339Nano))
		}
	default:
		if m.CurrentSnapshotID != nil && *m.CurrentSnapshotID >= 0 {
			want = m.CurrentSnapshotID
		}
	}
	if want == nil {
		s, err := t.schema(nil)
		return nil, s, err
	}
	for i := range m.Snapshots {
		if s := &m.Snapshots[i]; s.ID == *want {
			var sid *int
			if id != nil || asOf != nil {
				sid = s.SchemaID
			}
			sch, err := t.schema(sid)
			return s, sch, err
		}
	}
	return nil, nil, uerr.New(uerr.KindValue, "scan_iceberg", "the table has no snapshot %d", *want)
}

// schema is the table's schema of ID id, or its current one where id is nil.
func (t *Table) schema(id *int) (*Schema, error) {
	m := &t.Meta
	if id == nil {
		id = m.CurrentSchemaID
	}
	if id == nil && m.Schema != nil {
		return m.Schema, nil
	}
	for i := range m.Schemas {
		if id != nil && m.Schemas[i].ID == *id {
			return &m.Schemas[i], nil
		}
	}
	if m.Schema != nil && (id == nil || m.Schema.ID == *id) {
		return m.Schema, nil
	}
	return nil, uerr.New(uerr.KindValue, "scan_iceberg", "%s names a schema it does not hold", t.Path)
}

// maxTypeDepth bounds how deeply a schema's types nest, as the readers' (step 412).
const maxTypeDepth = 1_000

// Columns is schema s as ursus reads it: its fields' types (Type), and the names of
// its top-level fields by field ID, for the Parquet source.
func Columns(s *Schema) (*dtype.Schema, map[int32]string, error) {
	fields := make([]dtype.Field, len(s.Fields))
	byID := make(map[int32]string, len(s.Fields))
	for i, f := range s.Fields {
		dt, err := Type(f.Type, 0)
		if err != nil {
			return nil, nil, fmt.Errorf("column %q: %w", f.Name, err)
		}
		fields[i] = dtype.Field{Name: f.Name, Type: dt, Nullable: !f.Required}
		byID[f.ID] = f.Name
	}
	out, err := dtype.NewSchema(fields...)
	if err != nil {
		return nil, nil, uerr.Wrap(err, uerr.KindValue, "scan_iceberg", "the table's schema")
	}
	return out, byID, nil
}

var decimalType = regexp.MustCompile(`^decimal\(\s*(\d+)\s*,\s*(\d+)\s*\)$`)

var errType = errors.New("not an Iceberg type")

// Type is the ursus type of an Iceberg type, as its JSON gives it: a primitive's name,
// or a struct's, a list's or a map's object. A map is a List of Structs of key and
// value, as ursus reads a Parquet MAP (step 558). Every field nested in a struct or a
// map is nullable, required or not, as the Parquet source reads every one
// (structType): a required field simply never holds a null.
func Type(raw json.RawMessage, depth int) (dtype.DataType, error) {
	if depth > maxTypeDepth {
		return dtype.Null, uerr.New(uerr.KindUnsupported, "scan_iceberg", "a type nests deeper than %d", maxTypeDepth)
	}
	var name string
	if json.Unmarshal(raw, &name) == nil {
		switch name {
		case "boolean":
			return dtype.Bool, nil
		case "int":
			return dtype.Int32, nil
		case "long":
			return dtype.Int64, nil
		case "float":
			return dtype.Float32, nil
		case "double":
			return dtype.Float64, nil
		case "date":
			return dtype.Date, nil
		case "time":
			return dtype.Time(dtype.Micro), nil
		case "timestamp":
			return dtype.Datetime(dtype.Micro, ""), nil
		case "timestamptz":
			return dtype.Datetime(dtype.Micro, "UTC"), nil
		case "timestamp_ns":
			return dtype.Datetime(dtype.Nano, ""), nil
		case "timestamptz_ns":
			return dtype.Datetime(dtype.Nano, "UTC"), nil
		case "string":
			return dtype.String, nil
		case "binary", "uuid":
			return dtype.Binary, nil
		}
		if strings.HasPrefix(name, "fixed[") && strings.HasSuffix(name, "]") {
			return dtype.Binary, nil
		}
		if m := decimalType.FindStringSubmatch(name); m != nil {
			p, _ := strconv.Atoi(m[1])
			s, _ := strconv.Atoi(m[2])
			if p < 1 || p > 38 || s > p {
				return dtype.Null, uerr.New(uerr.KindUnsupported, "scan_iceberg", "%s is outside ursus's decimals", name)
			}
			return dtype.Decimal(uint8(p), uint8(s)), nil
		}
		return dtype.Null, uerr.New(uerr.KindUnsupported, "scan_iceberg", "the type %q", name)
	}
	var n struct {
		Type    string          `json:"type"`
		Fields  []Field         `json:"fields"`
		Element json.RawMessage `json:"element"`
		Key     json.RawMessage `json:"key"`
		Value   json.RawMessage `json:"value"`
	}
	if err := json.Unmarshal(raw, &n); err != nil {
		return dtype.Null, uerr.Wrap(errType, uerr.KindValue, "scan_iceberg", "%.80s", raw)
	}
	switch n.Type {
	case "struct":
		fields := make([]dtype.Field, len(n.Fields))
		for i, f := range n.Fields {
			dt, err := Type(f.Type, depth+1)
			if err != nil {
				return dtype.Null, err
			}
			fields[i] = dtype.Field{Name: f.Name, Type: dt, Nullable: true}
		}
		return dtype.Struct(fields...), nil
	case "list":
		dt, err := Type(n.Element, depth+1)
		if err != nil {
			return dtype.Null, err
		}
		return dtype.List(dt), nil
	case "map":
		k, err := Type(n.Key, depth+1)
		if err != nil {
			return dtype.Null, err
		}
		v, err := Type(n.Value, depth+1)
		if err != nil {
			return dtype.Null, err
		}
		return dtype.List(dtype.Struct(dtype.Field{Name: "key", Type: k, Nullable: true},
			dtype.Field{Name: "value", Type: v, Nullable: true})), nil
	}
	return dtype.Null, uerr.Wrap(errType, uerr.KindValue, "scan_iceberg", "%.80s", raw)
}
