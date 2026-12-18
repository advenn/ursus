package compare

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/apache/arrow-go/v18/arrow"

	"github.com/advenn/ursus"
	"github.com/advenn/ursus/internal/fuzzcheck"
	"github.com/advenn/ursus/qcheck/ast"
	"github.com/advenn/ursus/qcheck/build"
	"github.com/advenn/ursus/qcheck/gen"
	"github.com/advenn/ursus/qcheck/model"
	"github.com/advenn/ursus/qcheck/sqlplain"
)

// Plain SQL (step 580): a case's query written by sqlplain as plain DuckDB SQL,
// answered by ursus's SQLContext and by DuckDB over the same tables, each by
// DuckDB's rules. The answers must agree in names, types and values: floats that
// are noisy, a sum or an average, within their bounds (ast.BoundedAll), any other
// within PlainRel; integers, text, Booleans and dates exactly.

// PlainRel is plain SQL's tolerance for a float that is not noisy, relative to
// the larger magnitude: an average of integers, which DuckDB divides as a double,
// rounding twice, and ursus exactly, rounding once, differs by a few ulps.
const PlainRel = 4 * eps

// PlainEngine answers plain SQL over a case's tables as they are: DuckDB, through
// package duck's OpenPlain, or a test's.
type PlainEngine interface {
	// LoadPlain makes the tables the engine's, as they are, replacing the last
	// case's.
	LoadPlain(tables []*model.Table) error
	// Query runs a query and returns its answer as Arrow records, which the caller
	// releases.
	Query(ctx context.Context, text string) (*arrow.Schema, []arrow.RecordBatch, error)
}

// PlainOptions are a plain run's.
type PlainOptions struct {
	Seed     uint64        // the first case's seed; case i's is Seed+i
	Cases    int           // stop after this many cases; 0 is no limit
	Duration time.Duration // stop starting cases after this long; 0 is no limit
	Engine   PlainEngine
	// Limits bound each ursus run; its Wall is a minute when 0.
	Limits fuzzcheck.Limits
	// Timeout bounds each engine query; 0 is a minute.
	Timeout time.Duration
	// Progress, if set, is told of each case as it finishes.
	Progress func(c *gen.Case, r *Report)
}

// PlainResult is one check of a query in plain SQL.
type PlainResult struct {
	SQL *sqlplain.SQL // nil when excluded before it was written
	// Excluded is the rule that kept the query out: sqlplain's, or X-INT-WRAP
	// where DuckDB raised an overflow and ursus answered.
	Excluded string
	// BothRefused: ursus and DuckDB each raised an error.
	BothRefused bool
	// Kind is a finding's, or "" where the engines agree or the query was excluded.
	Kind    string
	Detail  string
	Verdict Verdict // a mismatch's
	Want    *Answer // DuckDB's answer, when it answered
	Ursus   error   // ursus's refusal, when it refused
}

// Compared is whether both engines answered and the answers were compared.
func (r PlainResult) Compared() bool { return r.Want != nil && r.Ursus == nil && r.Kind != KindSchema }

// CheckPlain checks q over tables: its plain SQL in ursus's SQLContext, under cfg
// inside fuzzcheck.Run, and in the engine.
func CheckPlain(q *ast.Query, tables []*model.Table, cfg model.Config, engine PlainEngine,
	lim fuzzcheck.Limits, timeout time.Duration) PlainResult {
	if lim.Wall <= 0 {
		lim.Wall = time.Minute
	}
	if timeout <= 0 {
		timeout = time.Minute
	}
	lim.API = true
	tmap := map[string]*model.Table{}
	for _, t := range tables {
		tmap[t.Name] = t
	}
	bq, bounds := ast.BoundedAll(q)
	s, err := sqlplain.Emit(bq, tmap)
	var ex *sqlplain.Excluded
	switch {
	case errors.As(err, &ex):
		return PlainResult{Excluded: ex.Rule}
	case err != nil:
		return PlainResult{Kind: KindGenerator, Detail: "sqlplain: " + err.Error()}
	}
	res := PlainResult{SQL: s}
	got, failure, readErr := plainUrsus(s.Text, tables, cfg, lim)
	switch {
	case failure != "":
		res.Kind, res.Detail = KindFuzzcheck, failure
		return res
	case readErr != nil:
		res.Kind, res.Detail = KindSchema, readErr.Error()
		return res
	}
	res.Ursus = got.Err
	want, err := plainEngine(engine, tables, s.Text, timeout)
	var se *schemaError
	switch {
	case errors.As(err, &se):
		res.Kind, res.Detail = KindSchema, err.Error()
		return res
	case err != nil && got.Err != nil:
		res.BothRefused = true
		return res
	case err != nil && overflow(err):
		res.Excluded = sqlplain.XIntWrap
		return res
	case err != nil:
		res.Kind, res.Detail = KindSQL, "DuckDB refused: "+firstLine(err)+"\nursus answered "+got.String()
		return res
	}
	res.Want = want
	if got.Err != nil {
		res.Kind, res.Detail = KindRefused, fmt.Sprintf("ursus refused, %v\nDuckDB answered %s", firstLine(got.Err), want)
		return res
	}
	if !slices.Equal(got.Types, want.Types) || !slices.Equal(got.Names, want.Names) {
		res.Kind = KindSchema
		res.Detail = fmt.Sprintf("columns: ursus %s, DuckDB %s", typedNames(got), typedNames(want))
		return res
	}
	plan := Plan{Ordered: s.Ordered, Bounds: bounds, Threads: true, Rel: PlainRel}
	res.Verdict = Compare(want, got, plan)
	if res.Verdict.Diff != "" {
		res.Kind = KindMismatch
		res.Detail = res.Verdict.Diff + "\nDuckDB answered " + want.String() + "\nursus answered " + got.String()
	}
	return res
}

func typedNames(a *Answer) string {
	parts := make([]string, len(a.Names))
	for i, n := range a.Names {
		parts[i] = n + " " + a.Types[i].String()
	}
	return "[" + strings.Join(parts, ", ") + "]"
}

// overflow is whether DuckDB's error is an integer leaving its type, which ursus
// wraps (X-INT-WRAP).
func overflow(err error) bool {
	msg := err.Error()
	return strings.Contains(msg, "Out of Range Error") || strings.Contains(msg, "Overflow")
}

// plainUrsus answers text in an SQLContext over tables, cut into records as cfg
// says, under cfg inside fuzzcheck.Run.
func plainUrsus(text string, tables []*model.Table, cfg model.Config, lim fuzzcheck.Limits) (*Answer, string, error) {
	var a *Answer
	var readErr error
	failure := guarded(fmt.Sprintf("qcheck plain %v", cfg), lim, func() error {
		sc := ursus.NewSQLContext()
		for name, recs := range build.RecordsOf(tables, cfg.Records) {
			if err := sc.Register(name, ursus.ScanArrowRecords(recs...)); err != nil {
				a = &Answer{Err: err}
				return err
			}
		}
		ctx := context.Background()
		lf, err := sc.Execute(ctx, text)
		if err != nil {
			a = &Answer{Err: err}
			return err
		}
		df, err := lf.Collect(ctx, build.Options(cfg)...)
		if err != nil {
			a = &Answer{Err: err}
			return err
		}
		names := df.Columns()
		cols := make([]ast.Column, len(names))
		for j, name := range names {
			t := build.TypeOf(df.ColumnAt(j).DType())
			if t == model.Invalid {
				readErr = fmt.Errorf("ursus answered column %q of %s, which qcheck has no type for", name, df.ColumnAt(j).DType())
				return nil
			}
			cols[j] = ast.Column{Name: name, Type: t}
		}
		a, readErr = FromUrsus(df, cols)
		return nil
	})
	if failure != "" {
		return nil, failure, nil
	}
	return a, "", readErr
}

// schemaError is an engine's answer whose column qcheck has no type for.
type schemaError struct{ msg string }

func (e *schemaError) Error() string { return e.msg }

// plainEngine is the engine's answer to text, each column read by the type its
// Arrow type holds.
func plainEngine(e PlainEngine, tables []*model.Table, text string, timeout time.Duration) (*Answer, error) {
	if err := e.LoadPlain(tables); err != nil {
		return nil, fmt.Errorf("loading the tables: %w", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	schema, recs, err := e.Query(ctx, text)
	defer func() {
		for _, r := range recs {
			r.Release()
		}
	}()
	if err != nil {
		return nil, err
	}
	cols := make([]ast.Column, schema.NumFields())
	for j := range cols {
		f := schema.Field(j)
		t := ArrowType(f.Type)
		if t == model.Invalid {
			return nil, &schemaError{fmt.Sprintf("DuckDB answered column %q of Arrow %s, which qcheck has no type for", f.Name, f.Type)}
		}
		cols[j] = ast.Column{Name: f.Name, Type: t}
	}
	return FromArrow(schema, recs, cols)
}

// ArrowType is the model type an engine's Arrow column holds: DuckDB's HUGEINT
// comes as a Decimal128 of 38 digits and scale 0, an Int128.
func ArrowType(dt arrow.DataType) model.Type {
	switch dt.ID() {
	case arrow.BOOL:
		return model.Bool
	case arrow.INT8:
		return model.Int8
	case arrow.INT16:
		return model.Int16
	case arrow.INT32:
		return model.Int32
	case arrow.INT64:
		return model.Int64
	case arrow.UINT8:
		return model.Uint8
	case arrow.UINT16:
		return model.Uint16
	case arrow.UINT32:
		return model.Uint32
	case arrow.UINT64:
		return model.Uint64
	case arrow.FLOAT32:
		return model.Float32
	case arrow.FLOAT64:
		return model.Float64
	case arrow.STRING, arrow.LARGE_STRING, arrow.STRING_VIEW:
		return model.String
	case arrow.DATE32:
		return model.Date
	case arrow.DECIMAL128:
		d := dt.(*arrow.Decimal128Type)
		if d.Precision == 38 && d.Scale == 0 {
			return model.Int128
		}
		return model.Decimal(int(d.Precision), int(d.Scale))
	}
	return model.Invalid
}

// RunPlain checks core cases in plain SQL from opts.Seed on, until opts.Cases or
// opts.Duration.
func RunPlain(opts PlainOptions) *Report {
	if opts.Limits.Wall <= 0 {
		opts.Limits.Wall = time.Minute
	}
	opts.Limits.API = true
	rep := newReport()
	rep.Plain = true
	warmUp()
	start := time.Now()
	for i := 0; opts.Cases == 0 || i < opts.Cases; i++ {
		if opts.Duration > 0 && time.Since(start) >= opts.Duration {
			break
		}
		seed := opts.Seed + uint64(i)
		c, failure := newCase(seed, true)
		if failure != "" {
			rep.add(Finding{Kind: KindGenerator, Seed: seed, Detail: failure, Core: true})
			continue
		}
		cfg := ConfigOf(c)
		res := CheckPlain(c.Query, c.Tables, cfg, opts.Engine, opts.Limits, opts.Timeout)
		if res.SQL != nil {
			rep.Runs++
			for id, n := range res.SQL.Fired {
				rep.Fired[id] += n
			}
		}
		switch {
		case res.Excluded != "":
			rep.Excluded[res.Excluded]++
		case res.BothRefused:
			rep.BothRefused++
		default:
			if res.Compared() {
				rep.Compared++
				// A Count is a frame here, n's one row: counted as the frame below it.
				rep.countQuery(&ast.Query{Root: c.Query.Root}, res.Want)
				for k, n := range res.Verdict.Fired {
					rep.Allowed[k] += n
				}
			}
			if res.Kind != "" {
				text := ""
				if res.SQL != nil {
					text = res.SQL.Text
				}
				rep.add(Finding{Kind: res.Kind, Seed: seed, Config: cfg, Case: c.String(), SQL: text,
					Detail: res.Detail, Core: true})
			}
		}
		rep.Cases++
		if opts.Progress != nil {
			opts.Progress(c, rep)
		}
	}
	rep.Elapsed = time.Since(start)
	rep.finish()
	return rep
}
