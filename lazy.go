package ursus

import (
	"context"
	"iter"
	"sync/atomic"
	"time"

	"github.com/advenn/ursus/dtype"
	"github.com/advenn/ursus/internal/data"
	"github.com/advenn/ursus/internal/exec"
	"github.com/advenn/ursus/internal/execopt"
	"github.com/advenn/ursus/internal/expr"
	"github.com/advenn/ursus/internal/physical"
	"github.com/advenn/ursus/internal/plan"
	"github.com/advenn/ursus/internal/source/parquet"
	"github.com/advenn/ursus/internal/uerr"
)

// LazyFrame is an unexecuted query.
//
// # Immutable
//
// Every builder method returns a NEW LazyFrame sharing an immutable plan. So
//
//	base := ursus.ScanParquet("events.parquet")
//	a := base.Filter(ursus.Col("x").Gt(5))
//	b := base.Filter(ursus.Col("x").Lt(0))
//
// gives two independent queries, and `base` is unchanged. That idiom is the most
// common thing anyone does with a lazy frame, and it only works because nothing
// mutates in place. It also makes a LazyFrame safe to share between goroutines.
//
// # Sticky errors
//
// A builder cannot return an error without destroying chaining, so errors are
// carried and surfaced at Collect (or read early via Err). An unknown column in
// Select does not panic and does not fail silently — it fails at Collect, with the
// available columns and a spelling suggestion.
type LazyFrame struct {
	node plan.Node
	err  error
}

// scan starts a query against a source. It was exported as Scan until step 186, with
// FromPlan and LazyFrame.Plan beside it; each took or returned a type in an internal
// package, which no caller outside the module could name. The public scans, Frame
// and Explain are their replacements; the module's own tests reach them through
// export_test.go.
func scan(src plan.Source) *LazyFrame {
	if src == nil {
		return &LazyFrame{err: uerr.New(uerr.KindValue, "scan", "nil source")}
	}
	return &LazyFrame{node: &plan.Scan{Src: src}}
}

// Err returns the first deferred error, or nil.
func (lf *LazyFrame) Err() error { return lf.err }

// derive returns a new frame, propagating any existing error unchanged: the
// FIRST error wins, so the message points at the actual mistake rather than at a
// downstream consequence of it.
func (lf *LazyFrame) derive(n plan.Node) *LazyFrame {
	if lf.err != nil {
		return lf
	}
	return &LazyFrame{node: n}
}

// nodes unwraps public expressions, collecting any deferred error.
func nodes(exprs []Expr) ([]expr.Node, error) {
	out := make([]expr.Node, len(exprs))
	for i, e := range exprs {
		if e.n == nil {
			return nil, uerr.New(uerr.KindValue, "", "expression %d is the zero Expr", i)
		}
		if err := e.Err(); err != nil {
			return nil, err
		}
		out[i] = e.n
	}
	return out, nil
}

// --- contexts ----------------------------------------------------------------

// Select computes a new set of columns, replacing the frame's columns entirely.
//
// Expressions may expand: Select(All()) keeps everything, and
// Select(ColDType(Float64).Suffix("_f")) selects and renames every float column.
//
// # An aggregate is a scalar
//
// As in Polars, an aggregate here is one value broadcast to every row:
// Select(Col("x"), Col("x").Sum()) gives each row the total. A Select whose every
// expression aggregates is one row, GroupBy().Agg(...) with no keys:
// Select(Col("x").Sum(), Col("x").Mean()). The broadcast is the aggregate over a
// window with no partition, .Over(), which streams past a memory limit (step 250).
//
// # A column of another length
//
// A reshape or an Expr.Filter is a column of its own length, as in Polars (step
// 258): Select(Col("a").Sort(), Col("b").Reverse()) sorts a and reverses b each
// alone, and Select(Col("a").Head(3), Col("b").Sum()) is three rows. Columns of two
// lengths are refused when the query runs. Each is a plan of its own over the frame,
// so it spills where the frame-level Sort, Unique and the rest do (zipselect.go).
func (lf *LazyFrame) Select(exprs ...Expr) *LazyFrame {
	if lf.err != nil {
		return lf
	}
	ns, err := nodes(exprs)
	if err != nil {
		return &LazyFrame{err: err}
	}
	if ns, err = lf.writeCategories(ns); err != nil {
		return &LazyFrame{err: err}
	}
	// One value before lowering stays one value after it: an aggregate over a
	// generator lowers to a list function of a literal (step 263).
	scalar := allScalar(ns)
	ns = lowerReshapes(ns, false)
	for _, n := range ns {
		if changesLength(n) {
			return lf.selectReshaped(ns)
		}
	}
	if scalar || allScalar(ns) {
		return lf.derive(&plan.Aggregate{Input: lf.node, Aggs: ns})
	}
	return lf.derive(&plan.Project{Input: lf.node, Exprs: bindScalars(ns)})
}

// allScalar reports whether every expression is one value for the frame, an
// aggregate or a literal, and one at least an aggregate: a Select of them is one row,
// as Polars makes it. A Select of literals alone is left as it was, a row for each.
func allScalar(ns []expr.Node) bool {
	agg := false
	for _, n := range ns {
		switch {
		case expr.IsScalar(n):
			agg = true
		case !expr.IsConstant(n):
			return false
		}
	}
	return agg
}

// lowerReshapes rewrites length-changing expressions into implodes and list kernels:
// see expr.LowerReshapes. agg is whether the context aggregates. A mode of a group's
// values is then its own aggregate, which spills (expr.ModeAggs, step 340).
func lowerReshapes(ns []expr.Node, agg bool) []expr.Node {
	out := make([]expr.Node, len(ns))
	for i, n := range ns {
		out[i] = expr.ModeAggs(expr.LowerReshapes(n, agg))
	}
	return out
}

// bindScalars broadcasts each aggregate of a row context to every row: see
// expr.BindScalars.
func bindScalars(ns []expr.Node) []expr.Node {
	out := make([]expr.Node, len(ns))
	for i, n := range ns {
		out[i] = expr.BindScalars(n)
	}
	return out
}

// Filter keeps rows where every predicate is true.
//
// Predicates are AND-ed. A row whose predicate is NULL is DROPPED, matching SQL's
// WHERE. One consequence worth knowing: Filter(p) and Filter(p.Not()) do not
// partition the input, because a row where p is null is dropped by both.
//
// An aggregate in a predicate is over the whole frame, as in Polars:
// Filter(Col("x").Gt(Col("x").Mean())) keeps the rows above the mean (step 250).
func (lf *LazyFrame) Filter(preds ...Expr) *LazyFrame {
	if lf.err != nil {
		return lf
	}
	if len(preds) == 0 {
		return lf
	}
	ns, err := nodes(preds)
	if err != nil {
		return &LazyFrame{err: err}
	}
	if ns, err = lf.writeCategories(ns); err != nil {
		return &LazyFrame{err: err}
	}
	return lf.derive(&plan.Filter{Input: lf.node, Preds: bindScalars(lowerReshapes(ns, false))})
}

// Remove is the inverse of Filter: it drops rows where ANY predicate is true.
//
// Spelled out because the alternative reading is equally plausible: this is
// NOT(p1 OR p2 OR ...), i.e. a row survives only if every predicate is false.
// Rows where a predicate is null are dropped, same as Filter.
func (lf *LazyFrame) Remove(preds ...Expr) *LazyFrame {
	if lf.err != nil || len(preds) == 0 {
		return lf
	}
	combined := preds[0]
	for _, p := range preds[1:] {
		combined = combined.Or(p)
	}
	return lf.Filter(combined.Not())
}

// Head keeps at most n rows.
func (lf *LazyFrame) Head(n int) *LazyFrame {
	if lf.err != nil {
		return lf
	}
	return lf.derive(&plan.Limit{Input: lf.node, N: n})
}

// Limit is an alias for Head.
func (lf *LazyFrame) Limit(n int) *LazyFrame { return lf.Head(n) }

// Pipe applies fn, for composing reusable query fragments.
func (lf *LazyFrame) Pipe(fn func(*LazyFrame) *LazyFrame) *LazyFrame { return fn(lf) }

// --- introspection -----------------------------------------------------------

// CollectSchema returns the result schema without reading any data.
//
// It takes a context because resolving a source's schema is real I/O — a Parquet
// footer, a CSV sample. A schema request that could not be cancelled would be a
// hole in the cancellation story, which is why this is not the no-argument
// Schema() the design documents originally specified.
func (lf *LazyFrame) CollectSchema(ctx context.Context) (s *Schema, err error) {
	defer uerr.Catch(&err, "collect_schema")
	if lf.err != nil {
		return nil, lf.err
	}
	resolved, err := plan.Resolve(ctx, lf.node)
	if err != nil {
		return nil, err
	}
	return resolved.Schema()
}

// ExplainOption configures Explain.
type ExplainOption func(*explainCfg)

type explainCfg struct {
	optimized bool
	schema    bool
	flags     plan.Flags
}

// Optimized selects the optimized plan (the default) or the plan as written.
func Optimized(b bool) ExplainOption { return func(c *explainCfg) { c.optimized = b } }

// WithSchemas annotates every plan node with its output schema.
func WithSchemas() ExplainOption { return func(c *explainCfg) { c.schema = true } }

// ExplainOptFlags renders the plan as WithOptFlags(f) runs it: the rules f turns off
// left out, where Explain would run them all.
func ExplainOptFlags(f OptFlags) ExplainOption {
	return func(c *explainCfg) { c.flags = plan.Flags(f) }
}

// Explain renders the query plan.
//
// The output is stable and diff-friendly on purpose: it is what golden tests
// snapshot, and a plan diff is the only thing that notices a query which still
// returns the right answer while reading forty columns instead of two.
func (lf *LazyFrame) Explain(ctx context.Context, opts ...ExplainOption) (out string, err error) {
	defer uerr.Catch(&err, "explain")
	cfg := explainCfg{optimized: true, flags: plan.DefaultFlags()}
	for _, o := range opts {
		o(&cfg)
	}
	if lf.err != nil {
		return "", lf.err
	}

	n := lf.node
	if cfg.optimized {
		n = plan.MarkShared(n, cfg.flags.ShareSubplans)
	}
	n, err = plan.Resolve(ctx, n)
	if err != nil {
		return "", err
	}
	if cfg.optimized {
		// Verify, always: Explain is what the golden plans are made of, so without
		// it a rule that broke a plan would render a clean golden file, and
		// `-update` would check it in. It costs a schema resolution per node per
		// rule, which a plan being rendered for a person can afford.
		o := optimizer()
		o.Verify = true
		if n, err = o.Run(n, cfg.flags); err != nil {
			return "", err
		}
	}
	return plan.Explain(n, plan.ExplainOptions{Projection: true, Schema: cfg.schema})
}

// --- execution ---------------------------------------------------------------

// CollectOption configures execution.
type CollectOption func(*collectCfg)

type collectCfg struct {
	batchSize  int
	threads    int
	threadsSet bool // WithThreads was given; otherwise a small query runs on fewer
	flags      plan.Flags
	verify     bool
	memLimit   int64
	limitSet   bool // WithMemoryLimit was given; otherwise finish takes the default
	spillDir   string
	stats      *MemoryStats
	engine     *Engine  // WithEngine's, nil for DefaultEngine
	work       *workers // the threads compile planned the query on, its engine's share
	budget     *execopt.Budget
	profiler   *physical.Profiler // Profile's, measuring each node; nil otherwise
	query      *query             // its figures for the engine's hook, from finish
	// whole is set by Collect and Count, which hold a batch of only Null columns in
	// constant space whatever its rows (physical.Options.Whole, step 529).
	whole bool
}

// cutWhole makes Collect and Count ask for batches cut at the batch size whatever
// they hold, as before step 529: the reference of the differential that holds every
// answer the same either way. Set by a test, never during a query.
var cutWhole atomic.Bool

// WithBatchSize sets the rows per batch. Results must not depend on it; the test
// suite varies it precisely to check that.
func WithBatchSize(n int) CollectOption { return func(c *collectCfg) { c.batchSize = n } }

// OptFlags chooses which optimizer rules run, for WithOptFlags: each is on in
// DefaultOptFlags, the optimizer every query gets, and off in NoOptFlags.
//
//	q.Collect(ctx, ursus.WithOptFlags(ursus.NoOptFlags()))   // the plan as written
//
//	f := ursus.DefaultOptFlags()
//	f.BuildSide = false                                     // all but one rule
//	q.Collect(ctx, ursus.WithOptFlags(f))
//
// A rule changes how a query runs, never its answer; turning one off is how a wrong
// answer is bisected to the rule that caused it, or a rule's worth measured.
type OptFlags struct {
	ProjectionPushdown    bool // read only the columns a query uses
	PredicatePushdown     bool // filter as early as the rows allow
	LimitPushdown         bool // stop reading once a Head has its rows
	SimplifyExprs         bool // fold constants and simplify expressions
	JoinPredicatePushdown bool // predicate pushdown's arm through joins
	CollapseCrossJoin     bool // a filter over a cross join becomes a join
	BuildSide             bool // an inner join hashes its smaller input
	RuntimeFilters        bool // a join's keys filter its probe side's source
	ShareSubplans         bool // a subtree used twice runs once
}

// DefaultOptFlags is every rule on, as a query runs by default.
func DefaultOptFlags() OptFlags { return OptFlags(plan.DefaultFlags()) }

// NoOptFlags is every rule off: the plan runs as it was written. That plan computes
// every value it names, so it can fail on a value the optimized plan discards before
// computing it, as a strict cast of a row a later filter drops: the optimizer keeps
// the answer, not every error (step 542).
func NoOptFlags() OptFlags { return OptFlags{} }

// WithOptFlags overrides which optimizer rules run. Use it to benchmark a rule's
// value or to bisect a wrong answer down to the rule that caused it. It took the
// internal plan.Flags until step 186, which no caller outside the module could build.
func WithOptFlags(f OptFlags) CollectOption {
	return func(c *collectCfg) { c.flags = plan.Flags(f) }
}

// WithVerify makes the optimizer assert schema preservation after every rule.
// On in tests, off by default because it costs a schema resolution per rule.
func WithVerify() CollectOption { return func(c *collectCfg) { c.verify = true } }

// WithThreads sets how many workers a query runs on, at any size of its input and
// whatever its engine's other queries.
//
// Without it a query runs on its share of its engine's threads, GOMAXPROCS by
// default, all of them where it runs alone: see Engine. It ran on runtime.NumCPU()
// each before step 397. And on fewer where its input is small, by the sources' own
// counts, an in-memory frame's length or a Parquet file's footers (step 396): on one
// where every input it reads fits in a batch; a pipeline over at most 16,384 rows on
// the goroutine that pulls it, and a group-by over at most 32,768 rows on one sink.
// Eight workers and their channels took a 1,000-row group-by two and a half times one
// thread's time. A CSV file has no count to read, and runs on them all.
//
// Results do not depend on it. Parallelism over the PIPELINE — the scan and the
// stateless per-batch operators above it — is ORDER-PRESERVING: workers process
// batches concurrently and the results are read back in input order, so the same
// query returns byte-identical output at any thread count. That is worth stating
// because it is not what every engine does, and because five things in ursus
// quietly depend on batch order — stable sort, First and Last, distinct's
// first-row rule, limit, and first-appearance group ids.
//
// WithThreads(1) reproduces the serial operator tree exactly, which is the knob to
// reach for when bisecting.
//
// # Group-by also runs N-ways, and only where that cannot change an answer
//
// Since step 17 a hash aggregation is drained by several sinks whose partial
// tables are merged. It is NOT order-preserving in the same structural way — the
// dispatcher is round-robin, so no worker holds a contiguous portion of the input
// — so it is used only where the result cannot depend on order at all: not under
// MaintainOrder, not with First, Last, ArgMin or ArgMax, and not under a memory
// limit, because a sink that has spilled cannot be merged. Every one of those
// falls back to the serial path silently and exactly.
//
// A join's build and probe run in parallel too (parjoin.go, joinbuild.go). A sort
// remains serial; it still benefits, because its input arrives faster.
//
// The trade, stated: a parallel group-by holds roughly N times the group table,
// because each worker builds its own. That is why the memory limit disables it
// rather than dividing the budget.
func WithThreads(n int) CollectOption {
	return func(c *collectCfg) {
		if n < 1 {
			n = 1
		}
		c.threads, c.threadsSet = n, true
	}
}

// MemoryStats reports what a query actually held.
//
// Peak is the number that demonstrates bounded memory: that a query FINISHED
// proves only that it did not run out, while a peak far below the input size
// proves it never held the input at all.
type MemoryStats struct {
	// Peak is the largest total the query retained at one moment, in bytes.
	//
	// It counts what buffering operators HOLD ACROSS BATCHES, deduplicated by
	// allocation so a payload two operators share is counted once. It does not
	// count a kernel's transient output, because ursus's allocator reports
	// nothing and there is no hook at the allocation site.
	//
	// Nor the result Collect assembles. Under the default budget Collect counts
	// that apart, against a limit of its own: see Collect.
	Peak int64

	// Limit is the ceiling that was in force, or 0 if there was none.
	Limit int64

	// Spills is how many files a spilling operator wrote: sorted runs for a sort,
	// radix partitions for a group-by, and for a join BOTH sides' partitions —
	// counted at every level of the recursion.
	//
	// It is a count of FILES, not of bytes and not of distinct spill events, and a
	// group-by that recursed reports more than one level's fan-out — which is the
	// only public evidence that a partition did not fit on the first try.
	Spills int64
}

// WithMemoryLimit caps what buffering operators may hold, in bytes: this query's
// alone, apart from its engine's budget, which the engine's other queries share (see
// Engine). Without it a query draws on its engine's.
//
//	df, err := ursus.ScanParquet("120gb/*.parquet").
//	    Sort(ursus.Desc(ursus.Col("ts"))).
//	    SinkParquet(ctx, "sorted.parquet",
//	        ursus.WithMemoryLimit(512<<20),
//	        ursus.WithSpillDir("/tmp/ursus"))
//
// # What it bounds
//
// Sort spills past the limit and merges the runs back, so a sort over more data
// than memory works. Group-by spills too, by radix-partitioning the keys it cannot
// hold: past the limit new keys are routed to one of sixteen files per level and
// re-aggregated afterwards. Join partitions BOTH sides on the join key and replays
// the pairs, so an equi-join over more data than memory works as well. Unique
// routes the rows whose keys it cannot hold the same way, and a window with a
// partition_by routes whole partitions; both stamp each row with its input
// position and merge back on it, so their answers keep their order exactly.
//
// Reverse writes what it holds to a file past the limit, and gives the files back
// last to first, each read whole, so it holds one at a time. Tail writes the last
// rows it holds to files too, drops the oldest as later rows cover them, and gives
// them back in order.
//
// Hstack pairs its frames a batch at a time, holding one of each.
//
// A window with no partition_by that computes a rank, an ewm function or an
// interpolation cannot spill, since those need the whole frame, nor can one whose
// single partition is larger than the limit: past the limit it FAILS, with an error
// naming the operator, which is a better outcome than being killed by the OS with no
// explanation. With only aggregates, cumulative functions, shifts, limited fills and
// rolling windows of rows, such a frame or partition is written to one file and read
// back. JoinAsOf and
// MergeSorted stream both sides, holding a few batches; a forward or nearest
// JoinAsOf also holds the right rows it reads ahead, which for a left by-key the
// right side lacks is the rest of that side. Rolling and GroupByDynamic stream their
// input; with no key they hand their windows out as they close, a batch's worth at a
// time, and with a key they hold their answer, which they give per bucket.
//
// A bounded sort — one under a Head or a TopK — never spills at all: past the
// limit it discards everything outside the current best k, which is exact.
//
// # The one thing the limit CAN change
//
// An unordered group-by's ROW ORDER depends on the limit, because the point at
// which it stops admitting new keys does. Past that point a new key goes to a
// partition file and comes back after every resident group, so the output is
// resident-first then partition-major. A spilling JOIN is the same, for the same
// reason: rows whose key stayed in memory come out in probe order, and the rest
// follow bucket by bucket.
//
// The CONTENT is invariant: same rows, same values, at every limit and at none.
// Only the sequence moves. A group-by can opt out with GroupBy.MaintainOrder, which
// restores first-appearance order exactly, spilled or not.
//
// A JOIN CANNOT, and that is a decision rather than an omission. Restoring probe
// order means holding the whole output to permute it, and a join's output can be
// larger than both of its inputs — so the flag would only work in the cases that did
// not need it. TestMemoryLimitIsNotASemanticKnob pins the content half for both, and
// TestJoinOrderIsUnspecifiedUnderALimit pins that the order really does move.
//
// # What a group-by's limit does NOT bound
//
// Partitioning divides the KEY SPACE, so it bounds a group-by whose problem is
// cardinality. It cannot divide a single key. What a key holds per VALUE rather than
// per group, a quantile's, a median's, n_unique's or a Spearman's, goes to disk of
// its own (steps 220, 241 and 339); implode, whose answer is every value, does not —
// so a group-by imploding a few very large groups still fails, with an error that
// says which of the two situations it is in.
//
// The join has the same wall in two places: a join with no key and a residual, a
// WhereExists of a predicate alone, has nothing to divide, and one join key with
// more build rows than the limit cannot be split however deep the recursion goes.
// Both refuse with a message naming which it is. A plain CROSS join has no key
// either, and needs none: past the limit its build side goes to disk whole, and
// each probe row reads it back. A window has the wall too: one partition with more
// rows than the limit refuses, saying so.
//
// # Without it
//
// A query with no WithMemoryLimit draws on its engine's budget, which DefaultEngine's
// is half the memory the process can have: the smaller of its cgroup's limit — a
// container's, or a systemd slice's — and the machine's RAM on Linux, and the
// machine's RAM on macOS and Windows. Half, because ursus's buffers are on the Go
// heap, which with GOGC=100 grows to about twice what is live before it collects. So
// a query spills by default rather than growing until the kernel kills it, and an
// operator that cannot spill fails at that point with an error naming itself.
// Collect also refuses a result too large to hold: see Collect. WithMemoryLimit(0)
// turns the budget off for the query; on another system, where no memory can be
// read, there is no default and it is off already.
//
// The engine's budget is shared by its queries: since 0.8 (step 395), sixty-four
// queries at once share the half, where each assumed it for itself. Engine says how a
// query spills for the others' holding, and is refused only for its own.
//
// The heap's slack is the Go runtime's to bound, not the budget's. On an engine whose
// budget is the default's, ursus sets the Go soft memory limit too, to nine tenths of
// the same ceiling, unless GOMEMLIMIT or an earlier debug.SetMemoryLimit chose one:
// see SetProcessMemoryLimit. Under a limit given here or to an engine, it does not,
// and a program running under a container's limit should call SetProcessMemoryLimit
// itself.
//
// # A group-by under a limit you set is serial
//
// So that a group-by that spills gives its rows in the same order on every run. A
// limit given to an engine is shared, and spills move with the other queries anyway,
// so its group-by runs in parallel, as on the default budget.
//
// Under the DEFAULT budget it runs on several workers until the query holds half the
// budget, then folds them into one and finishes serially, spilling as the serial path
// does. Half, because the fold builds the merged table while the workers' still
// exist. The batches the workers already had queued are aggregated first, so the
// switch can come a few megabytes late at the default batch size. Where it switches
// depends on scheduling, so an unordered group-by that gets that far can give its
// rows in a different order from one run to the next; their contents do not change.
// MaintainOrder, or a limit of your own, makes the order reproducible.
//
// # What it does not bound
//
// Collect materialises the whole result by definition, and under a limit you give,
// asking for a frame in memory is a request to hold it: Collect holds whatever it is
// asked to. The default budget checks it, which a limit of yours turns off. The
// larger-than-RAM story runs through SinkParquet and CollectBatches, both of which
// stream.
func WithMemoryLimit(bytes int64) CollectOption {
	return func(c *collectCfg) { c.memLimit, c.limitSet = bytes, true }
}

// WithSpillDir chooses where spill files are written. The default is the system
// temporary directory. Files are removed when the query finishes, including on
// error and on an early break out of CollectBatches.
func WithSpillDir(dir string) CollectOption {
	return func(c *collectCfg) { c.spillDir = dir }
}

// WithMemoryStats stores the query's memory accounting into *out when the query
// finishes.
//
// It is written at the end of Collect, Count, CollectInto, SinkParquet, SinkCSV,
// WriteParquet and WriteCSV, and after the last batch of CollectBatches — so
// reading it early gives a partial figure rather than a wrong one.
//
// The sinks matter most and were the ones this list used to omit: they are the
// consumers that stream, so they are where a memory limit is worth setting.
func WithMemoryStats(out *MemoryStats) CollectOption {
	return func(c *collectCfg) { c.stats = out }
}

// defaultMemoryLimit is execopt.DefaultLimit, as a variable so a test can lower it.
var defaultMemoryLimit = execopt.DefaultLimit

func baseCollectCfg() collectCfg {
	return collectCfg{
		batchSize: physical.DefaultOptions().BatchSize,
		flags:     plan.DefaultFlags(),
	}
}

// finish turns the accumulated knobs into the budget the operators share. It is
// separate from baseCollectCfg because the sinks apply their options through a
// different union type and still need exactly this step.
//
// The budget is the engine's, shared with its other queries (step 395), unless the
// query has a limit of its own, which is apart from it. The threads are the engine's
// unless the query was given WithThreads, and it takes its share of them as compile
// plans it (step 397).
func (c *collectCfg) finish() {
	e := c.engine
	if e == nil {
		e = DefaultEngine()
	}
	c.work = &workers{e: e}
	c.query = &query{hook: e.hook, start: time.Now()}
	if !c.threadsSet {
		c.threads = e.threads
	}
	if c.limitSet {
		c.budget = execopt.NewBudget(c.memLimit, c.spillDir)
		return
	}
	// The default budget is half the ceiling, and only holds if the heap's own slack
	// does too, so the Go soft limit is set with it. See SetProcessMemoryLimit.
	if e.pool.Derived() && e.pool.Limit() > 0 {
		applyAutoMemoryLimit()
	}
	c.budget = e.pool.Budget(c.spillDir)
}

func newCollectCfg(opts []CollectOption) collectCfg {
	cfg := baseCollectCfg()
	for _, o := range opts {
		o(&cfg)
	}
	cfg.finish()
	return cfg
}

// done ends the query's share of its engine's budget, and copies the budget's final
// figures out, if the caller asked for them. Every entry point that compiles a query
// defers it first: a query not taken out of its engine would hold the engine's other
// queries' even shares down for as long as the process runs.
func (c collectCfg) done() {
	c.budget.Leave()
	c.work.release()
	if c.stats == nil {
		return
	}
	*c.stats = MemoryStats{
		Peak:   c.budget.Peak(),
		Limit:  c.budget.Limit(),
		Spills: c.budget.Spills(),
	}
}

// planThreads is how many workers the query's operators are planned for: one, where
// the caller gave no WithThreads and every input the query reads fits in a batch, by
// the sources' own counts (step 396, B1 of v0.8-scope.md). Eight workers and their
// channels for one batch took a 1,000-row group-by 104 µs, and one thread 42.
func (c collectCfg) planThreads(n plan.Node) int {
	if c.threadsSet {
		return c.threads
	}
	if rows, ok := plan.LargestInput(n); ok && rows <= int64(c.batchSize) {
		return 1
	}
	return c.threads
}

// workers is the threads a query was planned on, and the engine it took them from.
type workers struct {
	e       *Engine
	threads int // 0 until compile plans the query
	done    bool
}

// take is the threads a query that wants want runs on: want, where the caller gave
// them, counted among the engine's queries on more than one; else its share of the
// engine's (Engine.share). Once.
func (w *workers) take(want int, given bool) int {
	if w.threads == 0 {
		if given {
			w.threads = w.e.hold(want)
		} else {
			w.threads = w.e.share(want)
		}
	}
	return w.threads
}

// release gives the threads back to the engine: done does, once.
func (w *workers) release() {
	if w != nil && w.threads > 0 && !w.done {
		w.done = true
		w.e.release(w.threads)
	}
}

// planned is the threads compile planned the query on, or its threads before it.
func (c collectCfg) planned() int {
	if c.work != nil && c.work.threads > 0 {
		return c.work.threads
	}
	return c.threads
}

// optimizer builds the rule set and gives it a constant folder.
//
// The injection is the whole reason plan.ConstEvaluator exists: constant folding
// needs the real kernel, the real kernel is at L50 with Arrow behind it, and
// internal/plan at L40 deliberately has no Arrow dependency at all. Wiring it
// here costs nothing — this file already imports internal/physical — and keeps
// `go test ./internal/plan` runnable without GOEXPERIMENT.
func optimizer() *plan.Optimizer {
	o := plan.NewOptimizer()
	o.SetConstEvaluator(physical.KernelFolder{})
	return o
}

// compile runs the full pipeline: resolve, optimize, lower to operators.
func (lf *LazyFrame) compile(ctx context.Context, cfg collectCfg) (physical.Operator, error) {
	if lf.err != nil {
		return nil, lf.err
	}
	// The engine's footer cache reaches the Parquet files the query plans and opens
	// (step 562): a scan's readers keep it from the context they are opened with.
	if cfg.work != nil && cfg.work.e != nil {
		ctx = parquet.WithFooterCache(ctx, cfg.work.e.footers)
	}
	node := plan.MarkShared(lf.node, cfg.flags.ShareSubplans)
	resolved, err := plan.Resolve(ctx, node)
	if err != nil {
		return nil, err
	}
	o := optimizer()
	o.Verify = cfg.verify
	optimized, err := o.Run(resolved, cfg.flags)
	if err != nil {
		return nil, err
	}
	cfg.profiler.MarkOptimized()
	// Counted among its engine's queries from here to done: the operators planned
	// below size themselves by the room the others leave it.
	cfg.budget.Join()
	root, err := physical.PlanRoot(ctx, optimized, physical.Options{
		BatchSize: cfg.batchSize,
		Threads:   cfg.work.take(cfg.planThreads(optimized), cfg.threadsSet),
		Fewer:     !cfg.threadsSet,
		Budget:    cfg.budget,
		Profiler:  cfg.profiler,
		Whole:     cfg.whole,
	})
	if err != nil || cfg.query == nil || cfg.query.hook == nil {
		return root, err
	}
	// Its rows, for the engine's hook (step 403).
	return &counted{Operator: root, rows: &cfg.query.rows}, nil
}

// Collect runs the query and returns the whole result.
//
// # A result too large to hold is an error
//
// Under the default budget, on an engine whose budget is the default's, Collect
// counts its result as it arrives, and refuses once the query holds more, the result
// and what its operators hold together, than three quarters of the memory it may use:
// the default budget and half as much again. The error is a resource error naming
// collect. The query's own holding, not its engine's other queries'.
//
// Three quarters, because ursus sets the Go soft limit at nine tenths of the same
// ceiling, and a query holds up to about a fifth more than it counts: three quarters
// and a fifth is nine tenths. Past that the collector cannot keep the heap under the
// soft limit, and under a container's limit the kernel kills the process instead.
// CollectBatches, SinkParquet and SinkCSV hold one batch at a time and are not
// checked.
//
// The result is counted apart from what the operators hold, so they spill exactly
// as they would if it were streamed, and MemoryStats.Peak leaves it out.
//
// Under a limit you give with WithMemoryLimit or WithEngineMemoryLimit, or none,
// Collect is not checked and holds whatever it is asked to, as it always has.
//
// # Cancellation
//
// The query runs under ctx. Once ctx is cancelled, or its deadline passes, before the
// query is done, Collect returns ctx's error, which errors.Is matches to
// context.Canceled or context.DeadlineExceeded, and is not an *Error: never the rows
// read before the cancel as the whole answer (step 394). The call returns within some tens of
// milliseconds of the cancel, a sort's or a join's build among it, as each looks at
// ctx as it goes; a Go function the query calls, MapElements' say, finishes the call
// it is in first. CollectBatches, Count and the writers answer a cancel so too.
//
// # A panic is an error
//
// Every entry point that runs a query recovers a panic in it and returns it as
// ErrInternal — "this is a bug in ursus" — and every goroutine the engine starts
// does the same for its own work, so no query can take down the process that asked
// it. A panic in a udf is the caller's own, and is a KindValue error naming the udf.
func (lf *LazyFrame) Collect(ctx context.Context, opts ...CollectOption) (df *DataFrame, err error) {
	var cfg collectCfg
	defer cfg.end(ctx, "collect", &err)
	cfg = newCollectCfg(opts)
	defer cfg.done()
	cfg.whole = !cutWhole.Load()
	root, err := lf.compile(ctx, cfg)
	if err != nil {
		return nil, err
	}
	b, err := exec.Collect(ctx, root, cfg.budget.Result(), cfg.planned())
	if err != nil {
		return nil, err
	}
	return &DataFrame{batch: b}, nil
}

// CollectBatches streams the result without materialising the whole frame.
//
// Breaking out of the loop tears the operator tree down, so an early exit is safe.
// Once ctx is cancelled, the loop's last yield is ctx's error, as Collect returns it:
// a batch before it is part of the answer, never the whole of it.
//
// A panic while planning, or in any operator, is an error yielded like any other.
// A panic in the loop BODY is the caller's own and propagates as it would from any
// loop: recovering around yield is something Go forbids a range function to do.
func (lf *LazyFrame) CollectBatches(ctx context.Context, opts ...CollectOption) iter.Seq2[*DataFrame, error] {
	return func(yield func(*DataFrame, error) bool) {
		var cfg collectCfg
		var failed error
		defer func() { cfg.report(ctx, "collect_batches", failed) }()
		cfg = newCollectCfg(opts)
		defer cfg.done()
		// Guarded here and in exec.Batches' Pull, and nowhere that encloses yield.
		root, err := uerr.Guard("collect_batches", func() (physical.Operator, error) {
			return lf.compile(ctx, cfg)
		})
		if err != nil {
			failed = err
			yield(nil, err)
			return
		}
		for b, err := range exec.Batches(ctx, root) {
			if err != nil {
				failed = err
				yield(nil, err)
				return
			}
			if !yield(&DataFrame{batch: b}, nil) {
				return
			}
		}
	}
}

// Count runs the query and returns its row count, retaining no data. It is not
// Polars' count(), which counts each column's non-null values; that is
// GroupBy().Agg(All().Count()).
func (lf *LazyFrame) Count(ctx context.Context, opts ...CollectOption) (n int64, err error) {
	var cfg collectCfg
	defer cfg.end(ctx, "count", &err)
	cfg = newCollectCfg(opts)
	defer cfg.done()
	if lf.err != nil {
		return 0, lf.err
	}
	// Its rows are all a count needs: a projection of no columns above the query,
	// so a scan reads none (step 370).
	rows := &LazyFrame{node: &plan.Project{Input: lf.node}}
	cfg.whole = !cutWhole.Load()
	root, err := rows.compile(ctx, cfg)
	if err != nil {
		return 0, err
	}
	return exec.Count(ctx, root)
}

// CollectInto runs the query and decodes each row into a T.
//
// A generic METHOD, which is the Go 1.27 feature this library was waiting for:
// before, this had to be a package-level function taking the frame as an argument.
func (lf *LazyFrame) CollectInto[T any](ctx context.Context, opts ...CollectOption) (rows []T, err error) {
	defer uerr.Catch(&err, "collect_into")
	df, err := lf.Collect(ctx, opts...)
	if err != nil {
		return nil, err
	}
	return decodeRows[T](df.batch)
}

var _ = data.Batch{} // data is used through DataFrame
var _ dtype.TypeID   // dtype is used through the aliases above
