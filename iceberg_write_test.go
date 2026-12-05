package ursus_test

// Step 568, I5 of context_files/v0.9-scope.md: SinkIceberg. What it writes is read
// back by ScanIceberg and held to the frames written, a round trip over generated
// frames; Spark and pyiceberg read it in the oracle workflow's iceberg-deletes job
// (TestIcebergSinkForSpark, iceberg_check_writes.py). A commit another came before is
// refused, and so is each table and type the sink does not write.

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/advenn/ursus"
	"github.com/advenn/ursus/internal/source/iceberg"
	"github.com/advenn/ursus/ursustest"
)

// sinkRows is a frame of rows lo to hi of the columns a sink writes: an Int8, an
// Int64, a Uint32, a Float32, a Float64, a String, a Binary, a Bool, a Date, a
// Datetime in milliseconds, a Datetime in UTC, a Time and a Decimal, nulls among
// them.
func sinkRows(lo, hi int) *ursus.LazyFrame {
	n := hi - lo
	ids, i8s, u32s := make([]int64, n), make([]int8, n), make([]uint32, n)
	f32s, f64s, strs, bins := make([]float32, n), make([]float64, n), make([]string, n), make([][]byte, n)
	bools, valid := make([]bool, n), make([]bool, n)
	for k := range n {
		i := lo + k
		ids[k], i8s[k], u32s[k] = int64(i), int8(i%100-50), uint32(i)*40_000
		f32s[k], f64s[k] = float32(i)/8, float64(i)*1.25-30
		strs[k], bins[k] = fmt.Sprintf("row %d of a sink", i), []byte{byte(i), byte(i >> 8)}
		bools[k], valid[k] = i%3 == 0, i%7 != 0
	}
	return ursus.Frame(ursus.Values("id", ids), ursus.ValuesNullable("i8", i8s, valid), ursus.Values("u32", u32s),
		ursus.Values("f32", f32s), ursus.ValuesNullable("f64", f64s, valid), ursus.ValuesNullable("s", strs, valid),
		ursus.Values("bin", bins), ursus.Values("b", bools)).
		WithColumns(
			ursus.Col("id").Mul(int64(3)).Cast(ursus.Int32).Cast(ursus.Date).Alias("day"),
			ursus.Col("id").Mul(int64(3_600_007)).Cast(ursus.Datetime(ursus.Milli, "")).Alias("ms"),
			ursus.Col("id").Mul(int64(86_400_000_013)).Cast(ursus.Datetime(ursus.Micro, "UTC")).Alias("utc"),
			ursus.Col("id").Mul(int64(1_000_003)).Cast(ursus.TimeOf(ursus.Micro)).Alias("t"),
			ursus.Col("f64").Cast(ursus.Decimal(12, 2)).Alias("dec"),
		)
}

// asWritten is frame lf as an Iceberg table holds it: the Int8 an int, the Uint32 a
// long, the milliseconds microseconds.
func asWritten(lf *ursus.LazyFrame) *ursus.LazyFrame {
	return lf.WithColumns(ursus.Col("i8").Cast(ursus.Int32), ursus.Col("u32").Cast(ursus.Int64),
		ursus.Col("ms").Cast(ursus.Datetime(ursus.Micro, "")))
}

// TestSinkIcebergRoundTrip: a new table, appended to twice and once with no rows,
// reads as the frames written, as the Iceberg types hold them; its table of no rows
// is readable too.
func TestSinkIcebergRoundTrip(t *testing.T) {
	ctx := t.Context()
	loc := filepath.Join(t.TempDir(), "t")
	for _, part := range [][2]int{{0, 40}, {40, 40}, {40, 75}} {
		if err := sinkRows(part[0], part[1]).SinkIceberg(ctx, loc); err != nil {
			t.Fatalf("rows %d to %d: %v", part[0], part[1], err)
		}
	}
	lf, err := ursus.ScanIceberg(ctx, loc)
	if err != nil {
		t.Fatal(err)
	}
	got, err := lf.Sort(ursus.Asc(ursus.Col("id"))).Collect(ctx)
	if err != nil {
		t.Fatal(err)
	}
	want, err := asWritten(sinkRows(0, 75)).Collect(ctx)
	if err != nil {
		t.Fatal(err)
	}
	ursustest.AssertFrameEqual(t, got, want)

	empty := filepath.Join(t.TempDir(), "e")
	if err := sinkRows(0, 0).SinkIceberg(ctx, empty); err != nil {
		t.Fatal(err)
	}
	lf, err = ursus.ScanIceberg(ctx, empty)
	if err != nil {
		t.Fatal(err)
	}
	got, err = lf.Collect(ctx)
	if err != nil {
		t.Fatal(err)
	}
	gs, ws := got.Schema().FieldSlice(), want.Schema().FieldSlice()
	if got.Height() != 0 || len(gs) != len(ws) {
		t.Fatalf("a table of no rows reads as %d rows of %v", got.Height(), got.Schema())
	}
	for i := range ws {
		if gs[i].Name != ws[i].Name || !gs[i].Type.Equal(ws[i].Type) {
			t.Errorf("column %d of a table of no rows is %s %s, not %s %s", i, gs[i].Name, gs[i].Type, ws[i].Name, ws[i].Type)
		}
	}
}

// TestSinkIcebergRefusesALateCommit: two writes planned on one version, the second to
// commit is refused with ErrIcebergCommitConflict, its data file removed, and the
// table holds the first alone.
func TestSinkIcebergRefusesALateCommit(t *testing.T) {
	ctx := t.Context()
	loc := filepath.Join(t.TempDir(), "t")
	if err := sinkRows(0, 10).SinkIceberg(ctx, loc); err != nil {
		t.Fatal(err)
	}
	var writes []*iceberg.Write
	for range 2 {
		lf := sinkRows(10, 20)
		s, err := lf.CollectSchema(ctx)
		if err != nil {
			t.Fatal(err)
		}
		w, err := iceberg.PlanWrite(ctx, loc, s)
		if err != nil {
			t.Fatal(err)
		}
		cols := make([]ursus.Expr, len(w.Columns))
		ids := make([]ursus.ParquetFieldID, len(w.Columns))
		for i, name := range w.Columns {
			cols[i], ids[i] = ursus.Col(name).Cast(w.Types[i]), ursus.ParquetFieldID{Path: []string{name}, ID: w.IDs[i]}
		}
		if err := lf.Select(cols...).SinkParquet(ctx, w.DataPath, ursus.WithParquetFieldIDs(ids...)); err != nil {
			t.Fatal(err)
		}
		writes = append(writes, w)
	}
	if err := writes[0].Commit(ctx); err != nil {
		t.Fatal(err)
	}
	err := writes[1].Commit(ctx)
	if !errors.Is(err, ursus.ErrIcebergCommitConflict) || !errors.Is(err, ursus.ErrIO) {
		t.Fatalf("the late commit: %v", err)
	}
	if _, err := os.Stat(writes[1].DataPath); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("the late write's data file is left: %v", err)
	}
	lf, err := ursus.ScanIceberg(ctx, loc)
	if err != nil {
		t.Fatal(err)
	}
	got, err := lf.Sort(ursus.Asc(ursus.Col("id"))).Collect(ctx)
	if err != nil {
		t.Fatal(err)
	}
	want, err := asWritten(sinkRows(0, 20)).Collect(ctx)
	if err != nil {
		t.Fatal(err)
	}
	ursustest.AssertFrameEqual(t, got, want)
}

// TestSinkIcebergIsRefused: a table of format v1, a partitioned one, a catalog's, a
// column the table has not or of a narrower type than the frame's, a required column
// missing, and a type Iceberg's v2 has not, each refused by its kind before anything
// is written.
func TestSinkIcebergIsRefused(t *testing.T) {
	ctx := t.Context()
	table := func(meta string) string {
		return icebergTable(t, meta)
	}
	schema := `"current-schema-id":0,"schemas":[{"schema-id":0,"fields":[` +
		`{"id":1,"name":"id","required":true,"type":"long"},{"id":2,"name":"n","required":false,"type":"int"}]}]`
	v2 := `{"format-version":2,"location":"/t",` + schema +
		`,"default-spec-id":0,"partition-specs":[{"spec-id":0,"fields":[]}],"current-snapshot-id":-1}`
	partitioned := `{"format-version":2,"location":"/t",` + schema +
		`,"default-spec-id":0,"partition-specs":[{"spec-id":0,"fields":[{"source-id":1,"field-id":1000,"name":"id","transform":"identity"}]}],"current-snapshot-id":-1}`
	v1 := `{"format-version":1,"location":"/t",` + schema + `,"partition-spec":[],"current-snapshot-id":-1}`
	catalogs := t.TempDir()
	if err := os.MkdirAll(filepath.Join(catalogs, "metadata"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(catalogs, "metadata", "00001-0a.metadata.json"), []byte(v2), 0o644); err != nil {
		t.Fatal(err)
	}
	ids := ursus.Values("id", []int64{1, 2})
	for _, c := range []struct {
		what  string
		frame *ursus.LazyFrame
		loc   string
		is    error
	}{
		{"format v1", ursus.Frame(ids), table(v1), ursus.ErrUnsupported},
		{"partitioned", ursus.Frame(ids), table(partitioned), ursus.ErrUnsupported},
		{"a catalog's", ursus.Frame(ids), catalogs, ursus.ErrUnsupported},
		{"a column the table has not", ursus.Frame(ids, ursus.Values("x", []int64{1, 2})), table(v2), ursus.ErrSchema},
		{"narrower in the table", ursus.Frame(ids, ursus.Values("n", []int64{1, 2})), table(v2), ursus.ErrSchema},
		{"a required column missing", ursus.Frame(ursus.Values("n", []int32{1, 2})), table(v2), ursus.ErrSchema},
		{"a Uint64", ursus.Frame(ursus.Values("u", []uint64{1, 2})), filepath.Join(t.TempDir(), "new"), ursus.ErrUnsupported},
		{"a list", ursus.Frame(ids).Select(ursus.ConcatList(ursus.Col("id"))), filepath.Join(t.TempDir(), "new"), ursus.ErrUnsupported},
	} {
		if err := c.frame.SinkIceberg(ctx, c.loc); !errors.Is(err, c.is) {
			t.Errorf("%s: %v, not a refusal of the kind %v", c.what, err, c.is)
		}
		if data, _ := filepath.Glob(filepath.Join(c.loc, "data", "*")); len(data) > 0 {
			t.Errorf("%s: wrote %v", c.what, data)
		}
	}
}

// sparkRows is rows lo to hi of the columns of the table iceberg_deletes.py has Spark
// make, spark_made_v2, as it makes them: id, s, d, ts, f, and n, null every fourth.
func sparkRows(lo, hi int) *ursus.LazyFrame {
	n := hi - lo
	ids, strs, days, ts := make([]int64, n), make([]string, n), make([]int32, n), make([]int64, n)
	fs, ns, valid := make([]float64, n), make([]int32, n), make([]bool, n)
	day0 := int32(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC).Unix() / 86_400)
	ts0 := time.Date(2026, 3, 1, 0, 0, 0, 0, time.UTC).UnixMicro()
	for k := range n {
		i := lo + k
		ids[k], strs[k], days[k] = int64(i), fmt.Sprintf("ursus %d", i), day0+int32(i)
		ts[k], fs[k], ns[k], valid[k] = ts0+int64(i)*7*3_600_000_000, float64(i)*0.5, int32(i), i%4 != 0
	}
	return ursus.Frame(ursus.Values("id", ids), ursus.Values("s", strs), ursus.Values("d", days),
		ursus.Values("ts", ts), ursus.Values("f", fs), ursus.ValuesNullable("n", ns, valid)).
		WithColumns(ursus.Col("d").Cast(ursus.Date), ursus.Col("ts").Cast(ursus.Datetime(ursus.Micro, "")))
}

// TestIcebergSinkForSpark, where URSUS_ICEBERG_DELETES_DIR names the directory
// iceberg_deletes.py wrote: SinkIceberg appends to the table Spark made, and makes a
// table of its own in Spark's catalog, appended to twice; ScanIceberg reads each as
// the rows written, and sink_cases.json lists each with a Parquet file of its rows,
// for iceberg_check_writes.py to read them with Spark and pyiceberg. Without it,
// nothing runs.
func TestIcebergSinkForSpark(t *testing.T) {
	dir := os.Getenv("URSUS_ICEBERG_DELETES_DIR")
	if dir == "" {
		t.Skip("URSUS_ICEBERG_DELETES_DIR names no directory; the oracle workflow's iceberg-deletes job sets it")
	}
	b, err := os.ReadFile(filepath.Join(dir, "sink.json"))
	if err != nil {
		t.Fatal(err)
	}
	var sink struct {
		DB        string `json:"db"`
		SparkMade struct {
			Table string `json:"table"`
			Want  string `json:"want"`
		} `json:"spark_made"`
	}
	if err := json.Unmarshal(b, &sink); err != nil {
		t.Fatal(err)
	}
	ctx := t.Context()
	type sinkCase struct {
		Name  string `json:"name"`
		Table string `json:"table"`
		Want  string `json:"want"`
	}
	var cases []sinkCase
	check := func(name, table string, want *ursus.LazyFrame, writes []*ursus.LazyFrame, opts ...ursus.IcebergSinkOption) {
		for i, w := range writes {
			if err := w.SinkIceberg(ctx, table, opts...); err != nil {
				t.Fatalf("%s, write %d: %v", name, i, err)
			}
		}
		wantPath := filepath.Join(dir, name+".written.parquet")
		if err := want.SinkParquet(ctx, wantPath); err != nil {
			t.Fatal(err)
		}
		lf, err := ursus.ScanIceberg(ctx, table)
		if err != nil {
			t.Fatal(err)
		}
		got, err := lf.Sort(ursus.Asc(ursus.Col("id"))).Collect(ctx)
		if err != nil {
			t.Fatal(err)
		}
		wantDF, err := ursus.ScanParquet(wantPath).Sort(ursus.Asc(ursus.Col("id"))).Collect(ctx)
		if err != nil {
			t.Fatal(err)
		}
		ursustest.AssertFrameEqual(t, got, wantDF)
		t.Logf("%s: %d rows", name, got.Height())
		cases = append(cases, sinkCase{Name: name, Table: table, Want: wantPath})
	}
	check("spark_made_v2", sink.SparkMade.Table,
		ursus.Concat([]*ursus.LazyFrame{ursus.ScanParquet(sink.SparkMade.Want), sparkRows(100, 120)}),
		[]*ursus.LazyFrame{sparkRows(100, 120)})
	check("ursus_made_v2", filepath.Join(sink.DB, "ursus_made_v2"), sparkRows(0, 50),
		[]*ursus.LazyFrame{sparkRows(0, 30), sparkRows(30, 50)})
	// Step 569: eq_v2, of equality deletes, overwritten: its data and delete files are
	// marked deleted, and Spark and pyiceberg read the new rows alone (pyiceberg
	// refuses a live equality delete).
	ids, kinds, ns := make([]int64, 20), make([]string, 20), make([]int32, 20)
	for k := range 20 {
		ids[k], kinds[k], ns[k] = int64(500+k), "o", int32(k%3)
	}
	over := ursus.Frame(ursus.Values("id", ids), ursus.Values("kind", kinds), ursus.Values("n", ns))
	check("eq_v2", filepath.Join(sink.DB, "eq_v2"), over, []*ursus.LazyFrame{over}, ursus.WithIcebergOverwrite())
	out, err := json.MarshalIndent(cases, "", " ")
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "sink_cases.json"), out, 0o644); err != nil {
		t.Fatal(err)
	}
}

// TestSinkIcebergOverwrite (step 569): an overwrite reads as its rows alone, the
// snapshot before it as the rows it replaced; an overwrite of none empties the table,
// and an append after reads as its rows.
func TestSinkIcebergOverwrite(t *testing.T) {
	ctx := t.Context()
	loc := filepath.Join(t.TempDir(), "t")
	read := func(opts ...ursus.IcebergOption) *ursus.DataFrame {
		t.Helper()
		lf, err := ursus.ScanIceberg(ctx, loc, opts...)
		if err != nil {
			t.Fatal(err)
		}
		df, err := lf.Sort(ursus.Asc(ursus.Col("id"))).Collect(ctx)
		if err != nil {
			t.Fatal(err)
		}
		return df
	}
	collect := func(lf *ursus.LazyFrame) *ursus.DataFrame {
		t.Helper()
		df, err := asWritten(lf).Collect(ctx)
		if err != nil {
			t.Fatal(err)
		}
		return df
	}
	for _, w := range []struct {
		rows      *ursus.LazyFrame
		overwrite bool
	}{{sinkRows(0, 20), false}, {sinkRows(20, 30), false}, {sinkRows(100, 115), true}} {
		var opts []ursus.IcebergSinkOption
		if w.overwrite {
			opts = append(opts, ursus.WithIcebergOverwrite())
		}
		if err := w.rows.SinkIceberg(ctx, loc, opts...); err != nil {
			t.Fatal(err)
		}
	}
	ursustest.AssertFrameEqual(t, read(), collect(sinkRows(100, 115)))

	b, err := os.ReadFile(filepath.Join(loc, "metadata", "v3.metadata.json"))
	if err != nil {
		t.Fatal(err)
	}
	var meta struct {
		Snapshots []struct {
			ID int64 `json:"snapshot-id"`
		} `json:"snapshots"`
	}
	if err := json.Unmarshal(b, &meta); err != nil || len(meta.Snapshots) != 3 {
		t.Fatalf("v3.metadata.json: %v, %d snapshots", err, len(meta.Snapshots))
	}
	ursustest.AssertFrameEqual(t, read(ursus.WithIcebergSnapshot(meta.Snapshots[1].ID)), collect(sinkRows(0, 30)))

	if err := sinkRows(0, 0).SinkIceberg(ctx, loc, ursus.WithIcebergOverwrite()); err != nil {
		t.Fatal(err)
	}
	if df := read(); df.Height() != 0 {
		t.Fatalf("an overwrite of no rows left %d", df.Height())
	}
	if err := sinkRows(200, 205).SinkIceberg(ctx, loc); err != nil {
		t.Fatal(err)
	}
	ursustest.AssertFrameEqual(t, read(), collect(sinkRows(200, 205)))
}
