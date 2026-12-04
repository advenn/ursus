package ursus_test

// Step 564, I2 of context_files/v0.9-scope.md: ScanIceberg. The oracle workflow's
// nested job has pyiceberg 0.12.0 write tables and read each scan of them
// (bench/scripts/oracle/iceberg_tables.py), and TestIcebergTablesForPyiceberg holds
// ursus's reading of each to pyiceberg's; the refusals and a table of no snapshot are
// held here, of metadata files written by hand.

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/advenn/ursus"
	"github.com/advenn/ursus/ursustest"
)

// TestIcebergTablesForPyiceberg reads, where URSUS_ICEBERG_DIR names the directory
// iceberg_tables.py wrote, every scan its cases.json lists, as of the snapshot asked
// for, and holds it to pyiceberg's rows, both sorted by id. Without it nothing runs.
func TestIcebergTablesForPyiceberg(t *testing.T) {
	dir := os.Getenv("URSUS_ICEBERG_DIR")
	if dir == "" {
		t.Skip("URSUS_ICEBERG_DIR names no directory; the oracle workflow's nested job sets it")
	}
	b, err := os.ReadFile(filepath.Join(dir, "cases.json"))
	if err != nil {
		t.Fatal(err)
	}
	var cases []struct {
		Name       string `json:"name"`
		Table      string `json:"table"`
		Want       string `json:"want"`
		SnapshotID *int64 `json:"snapshot_id"`
		AsOfMs     *int64 `json:"as_of_ms"`
	}
	if err := json.Unmarshal(b, &cases); err != nil {
		t.Fatal(err)
	}
	if len(cases) == 0 {
		t.Fatal("no scan to check")
	}
	ctx := t.Context()
	for _, c := range cases {
		t.Run(c.Name, func(t *testing.T) {
			var opts []ursus.IcebergOption
			if c.SnapshotID != nil {
				opts = append(opts, ursus.WithIcebergSnapshot(*c.SnapshotID))
			}
			if c.AsOfMs != nil {
				opts = append(opts, ursus.WithIcebergAsOf(time.UnixMilli(*c.AsOfMs)))
			}
			lf, err := ursus.ScanIceberg(ctx, c.Table, opts...)
			if err != nil {
				t.Fatal(err)
			}
			got, err := lf.Sort(ursus.Asc(ursus.Col("id"))).Collect(ctx)
			if err != nil {
				t.Fatal(err)
			}
			want, err := ursus.ScanParquet(c.Want).Sort(ursus.Asc(ursus.Col("id"))).Collect(ctx)
			if err != nil {
				t.Fatal(err)
			}
			ursustest.AssertFrameEqual(t, got, want)
		})
	}
}

// icebergTable writes a table directory whose metadata/ holds metadata, as the
// version-1 metadata file the table's version hint names.
func icebergTable(t *testing.T, metadata string) string {
	t.Helper()
	dir := t.TempDir()
	if err := os.MkdirAll(filepath.Join(dir, "metadata"), 0o755); err != nil {
		t.Fatal(err)
	}
	for name, body := range map[string]string{"v1.metadata.json": metadata, "version-hint.text": "1"} {
		if err := os.WriteFile(filepath.Join(dir, "metadata", name), []byte(body), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	return dir
}

const icebergNoSnapshot = `{"format-version":2,"location":"/t","current-schema-id":0,` +
	`"schemas":[{"schema-id":0,"fields":[{"id":1,"name":"id","required":false,"type":"long"},` +
	`{"id":2,"name":"s","required":false,"type":"string"}]}],"current-snapshot-id":-1,"snapshots":[]}`

// TestScanIcebergOfNoSnapshot: a table created and never written reads as no rows,
// its columns the schema's, as listed in its metadata file.
func TestScanIcebergOfNoSnapshot(t *testing.T) {
	lf, err := ursus.ScanIceberg(t.Context(), icebergTable(t, icebergNoSnapshot))
	if err != nil {
		t.Fatal(err)
	}
	df, err := lf.Collect(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	var meta struct {
		Schemas []struct {
			Fields []struct {
				Name string `json:"name"`
			} `json:"fields"`
		} `json:"schemas"`
	}
	if err := json.Unmarshal([]byte(icebergNoSnapshot), &meta); err != nil {
		t.Fatal(err)
	}
	names := df.Schema().Names()
	if df.Height() != 0 || len(names) != len(meta.Schemas[0].Fields) {
		t.Fatalf("%d rows of columns %v", df.Height(), names)
	}
	for i, f := range meta.Schemas[0].Fields {
		if names[i] != f.Name {
			t.Errorf("column %d is %q, the schema's %q", i, names[i], f.Name)
		}
	}
}

// TestScanIcebergIsRefused: a location of no metadata, metadata that is not a
// table's, a format version past 3, a snapshot the table lacks, a time before its
// first snapshot, a type ursus has not, and a table in object storage, each refused
// by its kind.
func TestScanIcebergIsRefused(t *testing.T) {
	ctx := t.Context()
	withSnapshot := `{"format-version":2,"location":"/t","current-schema-id":0,"schemas":[{"schema-id":0,` +
		`"fields":[{"id":1,"name":"id","required":false,"type":"long"}]}],"current-snapshot-id":5,` +
		`"snapshot-log":[{"snapshot-id":5,"timestamp-ms":1000000}],` +
		`"snapshots":[{"snapshot-id":5,"timestamp-ms":1000000,"manifest-list":"/nowhere/l.avro"}]}`
	badType := `{"format-version":2,"location":"/t","current-schema-id":0,"schemas":[{"schema-id":0,` +
		`"fields":[{"id":1,"name":"v","required":false,"type":"variant"}]}],"current-snapshot-id":-1}`
	for _, c := range []struct {
		what     string
		location string
		opts     []ursus.IcebergOption
		is       error
	}{
		{"no metadata", t.TempDir(), nil, ursus.ErrIO},
		{"metadata not a table's", icebergTable(t, `[1, 2]`), nil, ursus.ErrValue},
		{"format version 9", icebergTable(t, `{"format-version":9}`), nil, ursus.ErrUnsupported},
		{"a snapshot the table lacks", icebergTable(t, withSnapshot), []ursus.IcebergOption{ursus.WithIcebergSnapshot(6)}, ursus.ErrValue},
		{"before the first snapshot", icebergTable(t, withSnapshot),
			[]ursus.IcebergOption{ursus.WithIcebergAsOf(time.UnixMilli(999_999))}, ursus.ErrValue},
		{"a manifest list not there", icebergTable(t, withSnapshot), nil, ursus.ErrIO},
		{"a variant column", icebergTable(t, badType), nil, ursus.ErrUnsupported},
		{"object storage", "s3://bucket/warehouse/t", nil, ursus.ErrUnsupported},
	} {
		_, err := ursus.ScanIceberg(ctx, c.location, c.opts...)
		if !errors.Is(err, c.is) {
			t.Errorf("%s: %v, not a refusal of the kind %v", c.what, err, c.is)
		}
	}
}
