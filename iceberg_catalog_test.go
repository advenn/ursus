package ursus_test

import (
	"context"
	"encoding/json"
	"errors"
	"io/fs"
	"net/http"
	"net/http/httptest"
	"os"
	"path"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"testing/fstest"

	"github.com/advenn/ursus"
	"github.com/advenn/ursus/ursustest"
)

// TestIcebergRESTForPyiceberg, where URSUS_ICEBERG_REST_DIR names the directory
// iceberg_rest.py wrote: each table pyiceberg wrote through Iceberg's REST catalog
// fixture, read through the catalog with ScanIcebergCatalog, reads as pyiceberg read
// it, at a snapshot asked for too, a namespace of two levels among them; a table the
// catalog does not hold is an ErrIO error. Without it, nothing runs.
func TestIcebergRESTForPyiceberg(t *testing.T) {
	dir := os.Getenv("URSUS_ICEBERG_REST_DIR")
	if dir == "" {
		t.Skip("URSUS_ICEBERG_REST_DIR names no directory; the oracle workflow's iceberg-rest job sets it")
	}
	b, err := os.ReadFile(filepath.Join(dir, "cases.json"))
	if err != nil {
		t.Fatal(err)
	}
	var run struct {
		URI   string `json:"uri"`
		Cases []struct {
			Name       string `json:"name"`
			Table      string `json:"table"`
			SnapshotID *int64 `json:"snapshot_id"`
			Want       string `json:"want"`
		} `json:"cases"`
	}
	if err := json.Unmarshal(b, &run); err != nil {
		t.Fatal(err)
	}
	if len(run.Cases) != 3 {
		t.Fatalf("cases.json holds %d cases", len(run.Cases))
	}
	ctx := t.Context()
	cat := &ursus.IcebergCatalog{URI: run.URI}
	for _, c := range run.Cases {
		t.Run(c.Name, func(t *testing.T) {
			var opts []ursus.IcebergOption
			if c.SnapshotID != nil {
				opts = append(opts, ursus.WithIcebergSnapshot(*c.SnapshotID))
			}
			lf, err := ursus.ScanIcebergCatalog(ctx, cat, c.Table, opts...)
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
			t.Logf("%s: %d rows", c.Table, got.Height())
			ursustest.AssertFrameEqual(t, got, want)
		})
	}
	if _, err := ursus.ScanIcebergCatalog(ctx, cat, "db.nope"); !errors.Is(err, ursus.ErrIO) {
		t.Fatalf("a table the catalog does not hold: %v", err)
	}
}

// TestScanIcebergCatalog (step 573): a REST catalog httptest serves, of a table
// SinkIceberg wrote, its config's prefix overriding its default and its warehouse
// asked for. Read through it, the table reads as at its path, whole and at its first
// snapshot, and, its directory moved away, through the fs.FS Storage gives for its
// location, given the config the catalog answered with. A table the catalog does not
// hold is an ErrIO error of the catalog's message; an identifier of no namespace an
// ErrValue; a table of a location not local, with no Storage, unsupported.
func TestScanIcebergCatalog(t *testing.T) {
	ctx := t.Context()
	loc := partitionedTable(t)
	for _, r := range [][2]int{{0, 30}, {30, 50}} {
		if err := sparkRows(r[0], r[1]).SinkIceberg(ctx, loc); err != nil {
			t.Fatal(err)
		}
	}
	metaPath := filepath.Join(loc, "metadata", "v3.metadata.json")
	meta, err := os.ReadFile(metaPath)
	if err != nil {
		t.Fatal(err)
	}
	var snaps struct {
		Snapshots []struct {
			ID int64 `json:"snapshot-id"`
		} `json:"snapshots"`
	}
	if err := json.Unmarshal(meta, &snaps); err != nil || len(snaps.Snapshots) != 2 {
		t.Fatalf("v3.metadata.json: %v, %d snapshots", err, len(snaps.Snapshots))
	}

	var mu sync.Mutex
	location := "" // where set, the location the catalog's metadata gives
	warehouse := "wh1"
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		at := location
		mu.Unlock()
		switch r.URL.EscapedPath() {
		case "/v1/config":
			if r.URL.Query().Get("warehouse") != warehouse {
				w.WriteHeader(http.StatusBadRequest)
				w.Write([]byte(`{"error":{"message":"which warehouse?","type":"BadRequestException","code":400}}`))
				return
			}
			w.Write([]byte(`{"defaults":{"prefix":"none"},"overrides":{"prefix":"cat/wh1"}}`))
		case "/v1/cat/wh1/namespaces/lake%1Fsub/tables/events":
			m := meta
			if at != "" {
				var md map[string]any
				if err := json.Unmarshal(meta, &md); err != nil {
					t.Error(err)
				}
				md["location"] = at
				m, _ = json.Marshal(md)
			}
			json.NewEncoder(w).Encode(map[string]any{"metadata-location": metaPath, "metadata": json.RawMessage(m),
				"config": map[string]string{"token": "t0"}})
		default:
			w.WriteHeader(http.StatusNotFound)
			w.Write([]byte(`{"error":{"message":"Table does not exist: lake.sub.nope","type":"NoSuchTableException","code":404}}`))
		}
	}))
	defer srv.Close()
	cat := &ursus.IcebergCatalog{URI: srv.URL + "/", Client: srv.Client(), Warehouse: warehouse}

	collect := func(what string, lf *ursus.LazyFrame, err error) *ursus.DataFrame {
		t.Helper()
		if err != nil {
			t.Fatalf("%s: %v", what, err)
		}
		df, err := lf.Sort(ursus.Asc(ursus.Col("id"))).Collect(ctx)
		if err != nil {
			t.Fatalf("%s: %v", what, err)
		}
		return df
	}
	first := ursus.WithIcebergSnapshot(snaps.Snapshots[0].ID)
	lf, err := ursus.ScanIceberg(ctx, loc)
	whole := collect("at its path", lf, err)
	lf, err = ursus.ScanIceberg(ctx, loc, first)
	atFirst := collect("at its path, its first snapshot", lf, err)
	lf, err = ursus.ScanIcebergCatalog(ctx, cat, "lake.sub.events")
	ursustest.AssertFrameEqual(t, collect("through the catalog", lf, err), whole)
	lf, err = ursus.ScanIcebergCatalog(ctx, cat, "lake.sub.events", first)
	ursustest.AssertFrameEqual(t, collect("through the catalog, its first snapshot", lf, err), atFirst)

	m := fstest.MapFS{}
	err = filepath.WalkDir(loc, func(p string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return err
		}
		b, err := os.ReadFile(p)
		if err != nil {
			return err
		}
		rel, err := filepath.Rel(loc, p)
		m[path.Join("lake/events", filepath.ToSlash(rel))] = &fstest.MapFile{Data: b}
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(loc, loc+"-moved"); err != nil {
		t.Fatal(err)
	}
	var gotLoc string
	var gotConfig map[string]string
	stored := *cat
	stored.Storage = func(_ context.Context, location string, config map[string]string) (fs.FS, string, error) {
		gotLoc, gotConfig = location, config
		return m, "lake/events", nil
	}
	lf, err = ursus.ScanIcebergCatalog(ctx, &stored, "lake.sub.events")
	ursustest.AssertFrameEqual(t, collect("through the catalog and its Storage", lf, err), whole)
	if gotLoc != loc || gotConfig["token"] != "t0" {
		t.Fatalf("Storage was given %q and %v; the table lies at %q", gotLoc, gotConfig, loc)
	}

	_, err = ursus.ScanIcebergCatalog(ctx, cat, "lake.sub.nope")
	if !errors.Is(err, ursus.ErrIO) || !strings.Contains(err.Error(), "NoSuchTableException") {
		t.Fatalf("a table the catalog does not hold: %v", err)
	}
	if _, err := ursus.ScanIcebergCatalog(ctx, cat, "events"); !errors.Is(err, ursus.ErrValue) {
		t.Fatalf("an identifier of no namespace: %v", err)
	}
	mu.Lock()
	location = "s3://bucket/events"
	mu.Unlock()
	if _, err := ursus.ScanIcebergCatalog(ctx, cat, "lake.sub.events"); !errors.Is(err, ursus.ErrUnsupported) {
		t.Fatalf("a table in s3 storage, with no Storage: %v", err)
	}
}
