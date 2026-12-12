package ursus_test

// Step 564, I2 of context_files/v0.9-scope.md: ScanIceberg. The oracle workflow's
// nested job has pyiceberg 0.12.0 write tables and read each scan of them
// (bench/scripts/oracle/iceberg_tables.py), and TestIcebergTablesForPyiceberg holds
// ursus's reading of each to pyiceberg's; the refusals and a table of no snapshot are
// held here, of metadata files written by hand.

import (
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/advenn/ursus"
	"github.com/advenn/ursus/internal/plan"
	"github.com/advenn/ursus/internal/source/parquet"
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
			want, err := ursus.ScanParquet(c.Want).Sort(ursus.Asc(ursus.Col("id"))).Collect(ctx)
			if err != nil {
				t.Fatal(err)
			}
			// Step 572: read at its path, and through an fs.FS, alike.
			fsys, name := icebergFS(c.Table)
			for _, scan := range []struct {
				how string
				lf  func() (*ursus.LazyFrame, error)
			}{{"ScanIceberg", func() (*ursus.LazyFrame, error) { return ursus.ScanIceberg(ctx, c.Table, opts...) }},
				{"ScanIcebergFS", func() (*ursus.LazyFrame, error) { return ursus.ScanIcebergFS(ctx, fsys, name, opts...) }}} {
				lf, err := scan.lf()
				if err != nil {
					t.Fatalf("%s: %v", scan.how, err)
				}
				got, err := lf.Sort(ursus.Asc(ursus.Col("id"))).Collect(ctx)
				if err != nil {
					t.Fatalf("%s: %v", scan.how, err)
				}
				ursustest.AssertFrameEqual(t, got, want)
			}
		})
	}
}

// icebergFS is the table at path as ScanIcebergFS takes it: the directory above the
// table's own as an fs.FS, and the table's path in it, a metadata file's under the
// table's metadata/. A file: URI, as pyiceberg gives a table's location, is its path.
func icebergFS(path string) (fs.FS, string) {
	if u, err := url.Parse(path); err == nil && u.Scheme == "file" {
		path = filepath.FromSlash(u.Path)
	}
	root := path
	if strings.HasSuffix(path, ".metadata.json") {
		root = filepath.Dir(filepath.Dir(path))
	}
	rel, _ := filepath.Rel(filepath.Dir(root), path)
	return os.DirFS(filepath.Dir(root)), filepath.ToSlash(rel)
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

// TestIcebergPruningForPyiceberg (step 565, I3): on the tables iceberg_tables.py
// wrote, each filter's answer is the same filter's over the table read whole, a
// differential as step 71's is for Parquet's statistics; and a filter marked skip
// rules out at least one data file by its manifest entry, its partition values or its
// columns' bounds and null counts, so the differential is not of a pruner that never
// prunes. Without URSUS_ICEBERG_DIR nothing runs.
func TestIcebergPruningForPyiceberg(t *testing.T) {
	dir := os.Getenv("URSUS_ICEBERG_DIR")
	if dir == "" {
		t.Skip("URSUS_ICEBERG_DIR names no directory; the oracle workflow's nested job sets it")
	}
	b, err := os.ReadFile(filepath.Join(dir, "cases.json"))
	if err != nil {
		t.Fatal(err)
	}
	var cases []struct {
		Name  string `json:"name"`
		Table string `json:"table"`
	}
	if err := json.Unmarshal(b, &cases); err != nil {
		t.Fatal(err)
	}
	tables := map[string]string{}
	for _, c := range cases {
		if name, ok := strings.CutSuffix(c.Name, "_current"); ok {
			tables[name] = c.Table
		}
	}

	c := ursus.Col
	date := func(y, m, d int) ursus.Expr {
		return ursus.Lit(time.Date(y, time.Month(m), d, 0, 0, 0, 0, time.UTC)).Cast(ursus.Date)
	}
	instant := func(dt ursus.DataType, y, m, d, h, mi int) ursus.Expr {
		return ursus.Lit(time.Date(y, time.Month(m), d, h, mi, 0, 0, time.UTC)).Cast(dt)
	}
	naive, utc := ursus.Datetime(ursus.Micro, ""), ursus.Datetime(ursus.Micro, "UTC")
	type filter struct {
		name string
		e    ursus.Expr
		skip bool
	}
	byTable := map[string][]filter{
		"prune_v2": {
			{"truncate: id == 0", c("id").Eq(int64(0)), true},
			{"truncate: id == 17", c("id").Eq(int64(17)), true},
			{"truncate: id == 64", c("id").Eq(int64(64)), true},
			{"truncate: id == 119", c("id").Eq(int64(119)), true},
			{"truncate: id < 25", c("id").Lt(int64(25)), true},
			{"truncate: id >= 100", c("id").Ge(int64(100)), true},
			{"id > 200", c("id").Gt(int64(200)), true},
			{"truncate: s == db037", c("s").Eq("db037"), true},
			{"truncate: s < c", c("s").Lt("c"), true},
			{"truncate: s in", c("s").IsIn("ab007", "ga064"), true},
			{"month: d >= 2027-03-01", c("d").Ge(date(2027, 3, 1)), true},
			{"month: d == 2026-04-11", c("d").Eq(date(2026, 4, 11)), true},
			{"day: ts < 2026-03-05", c("ts").Lt(instant(naive, 2026, 3, 5, 0, 0)), true},
			{"day: ts == 2026-03-15 14:00", c("ts").Eq(instant(naive, 2026, 3, 15, 14, 0)), true},
			{"bounds: v > 250", c("v").Gt(250.0), true},
			{"bounds: v <= 15", c("v").Le(15.0), true},
			{"nulls: n is null", c("n").IsNull(), true},
			{"nulls: n is not null", c("n").IsNotNull(), true},
			{"n is null or id == 5", c("n").IsNull().Or(c("id").Eq(int64(5))), true},
			{"v != 1", c("v").Ne(1.0), false},
			{"s != db037", c("s").Ne("db037"), false},
		},
		"prunetime_v2": {
			{"year: d < 2022-01-01", c("d").Lt(date(2022, 1, 1)), true},
			{"year: d == 2021-03-26", c("d").Eq(date(2021, 3, 26)), true},
			{"hour: ts >= 2026-06-02 12:00", c("ts").Ge(instant(utc, 2026, 6, 2, 12, 0)), true},
			{"hour: ts == 2026-06-01 10:50", c("ts").Eq(instant(utc, 2026, 6, 1, 10, 50)), true},
		},
		"parts_v2": {
			{"identity: kind == a", c("kind").Eq("a"), true},
			{"identity: kind is null", c("kind").IsNull(), true},
			{"identity: kind is not null", c("kind").IsNotNull(), true},
			{"identity: kind in", c("kind").IsIn("a", "b"), true},
			{"n > 45", c("n").Gt(int64(45)), false},
		},
		"evolve_v2": {
			{"promoted int: a > 100000", c("a").Gt(int64(100_000)), true},
			{"promoted float: f > 10", c("f").Gt(10.0), true},
			{"added: x == y", c("x").Eq("y"), true},
			{"re-added: label is not null", c("label").IsNotNull(), false},
		},
	}
	// Every id the table holds, each in one bucket of pyiceberg's: a hash of ursus's
	// that differed from pyiceberg-core's would skip the file holding it.
	for id := int64(10); id < 90; id++ {
		byTable["parts_v2"] = append(byTable["parts_v2"], filter{fmt.Sprintf("bucket: id == %d", id), c("id").Eq(id), true})
	}

	ctx := t.Context()
	for table, filters := range byTable {
		loc, ok := tables[table]
		if !ok {
			t.Fatalf("cases.json has no table %s", table)
		}
		whole, err := ursus.ScanIceberg(ctx, loc)
		if err != nil {
			t.Fatal(err)
		}
		all, err := whole.Collect(ctx)
		if err != nil {
			t.Fatal(err)
		}
		for _, f := range filters {
			t.Run(table+"/"+f.name, func(t *testing.T) {
				lf, err := ursus.ScanIceberg(ctx, loc)
				if err != nil {
					t.Fatal(err)
				}
				src := lf.Plan().(*plan.Scan).Src.(*parquet.Source)
				got, err := lf.Filter(f.e).Sort(ursus.Asc(c("id"))).Collect(ctx)
				if err != nil {
					t.Fatal(err)
				}
				want, err := all.Lazy().Filter(f.e).Sort(ursus.Asc(c("id"))).Collect(ctx)
				if err != nil {
					t.Fatal(err)
				}
				ursustest.AssertFrameEqual(t, got, want)
				read, skipped := src.FileStats()
				t.Logf("%d rows; %d files read, %d skipped", got.Height(), read, skipped)
				if f.skip && skipped == 0 {
					t.Errorf("no file skipped, %d read", read)
				}
			})
		}
	}
}

// TestIcebergDeletesForSpark (step 566, I4): where URSUS_ICEBERG_DELETES_DIR names the
// directory iceberg_deletes.py wrote, every table Spark wrote with position and
// equality deletes reads as its rows with the deleted rows removed by hand, whole and
// filtered and narrowed through the deletes; a table of deletion vectors is refused.
func TestIcebergDeletesForSpark(t *testing.T) {
	dir := os.Getenv("URSUS_ICEBERG_DELETES_DIR")
	if dir == "" {
		t.Skip("URSUS_ICEBERG_DELETES_DIR names no directory; the oracle workflow's iceberg-deletes job sets it")
	}
	b, err := os.ReadFile(filepath.Join(dir, "cases.json"))
	if err != nil {
		t.Fatal(err)
	}
	var cases []struct {
		Name    string `json:"name"`
		Table   string `json:"table"`
		Want    string `json:"want"`
		Refused bool   `json:"refused"`
	}
	if err := json.Unmarshal(b, &cases); err != nil {
		t.Fatal(err)
	}
	if len(cases) == 0 {
		t.Fatal("no table to check")
	}
	ctx := t.Context()
	for _, tc := range cases {
		t.Run(tc.Name, func(t *testing.T) {
			// Step 572: read at its path, and through an fs.FS, alike.
			fsys, name := icebergFS(tc.Table)
			for _, scan := range []struct {
				how string
				lf  func() (*ursus.LazyFrame, error)
			}{{"ScanIceberg", func() (*ursus.LazyFrame, error) { return ursus.ScanIceberg(ctx, tc.Table) }},
				{"ScanIcebergFS", func() (*ursus.LazyFrame, error) { return ursus.ScanIcebergFS(ctx, fsys, name) }}} {
				t.Run(scan.how, func(t *testing.T) { checkDeletes(t, scan.lf, tc.Want, tc.Refused) })
			}
		})
	}
}

// checkDeletes holds the table scan reads to the rows of the Parquet file want,
// whole and filtered; or, where refused, to an unsupported error.
func checkDeletes(t *testing.T, scan func() (*ursus.LazyFrame, error), wantPath string, refused bool) {
	t.Helper()
	ctx := t.Context()
	c := ursus.Col
	lf, err := scan()
	if refused {
		if err == nil {
			_, err = lf.Collect(ctx)
		}
		if !errors.Is(err, ursus.ErrUnsupported) {
			t.Fatalf("%v, not refused as unsupported", err)
		}
		return
	}
	if err != nil {
		t.Fatal(err)
	}
	for _, q := range []struct {
		what string
		of   func(*ursus.LazyFrame) *ursus.LazyFrame
	}{
		{"whole", func(lf *ursus.LazyFrame) *ursus.LazyFrame { return lf }},
		{"id < 40, id alone", func(lf *ursus.LazyFrame) *ursus.LazyFrame {
			return lf.Filter(c("id").Lt(int64(40))).Select(c("id"))
		}},
	} {
		got, err := q.of(lf).Sort(ursus.Asc(c("id"))).Collect(ctx)
		if err != nil {
			t.Fatalf("%s: %v", q.what, err)
		}
		want, err := q.of(ursus.ScanParquet(wantPath)).Sort(ursus.Asc(c("id"))).Collect(ctx)
		if err != nil {
			t.Fatalf("%s: %v", q.what, err)
		}
		t.Logf("%s: %d rows", q.what, got.Height())
		ursustest.AssertFrameEqual(t, got, want)
	}
}
