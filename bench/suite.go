package bench

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"runtime/pprof"
	"runtime/trace"
	"slices"
	"strings"
	"time"

	"github.com/uhstray-io/stream"
	"github.com/uhstray-io/stream/bench/gen"
	"github.com/uhstray-io/stream/engine"
	"github.com/uhstray-io/stream/plan"
	"github.com/uhstray-io/stream/storage"
)

// Config configures Suite.
type Config struct {
	Size Size
	Dir  string // working folder; it is filled with data and runs
	// Profile names the step to profile (see Steps); CPUProfile and
	// MemProfile are the output files. MemProfile+".base" is the
	// allocation profile before the step, for pprof -diff_base. Trace is
	// an execution trace of the step (go tool trace).
	Profile, CPUProfile, MemProfile, Trace string
	// Log, if set, is told about progress.
	Log func(format string, args ...any)
}

// Steps are the step keys Config.Profile accepts.
var Steps = []string{"bronze", "silver", "gold", "load", "sql", "cold", "warm", "warm1", "schema", "recompute", "scratch", "cdc"}

// Result is one measured step.
type Result struct {
	Key  string
	Step string
	Rows int // input rows the step processed
	M    Measure
	Note string
}

// RowsPerSec is the step's throughput, or 0 when it has no row count.
func (r Result) RowsPerSec() float64 {
	if r.Rows == 0 || r.M.Wall <= 0 {
		return 0
	}
	return float64(r.Rows) / r.M.Wall.Seconds()
}

// Check is one correctness check.
type Check struct {
	Name string
	Err  error
}

// Report is the outcome of Suite.
type Report struct {
	Size    Size
	Env     []string
	Results []Result
	Checks  []Check
	Notes   []string
}

// Failed reports whether a check failed.
func (r *Report) Failed() error {
	var errs []error
	for _, c := range r.Checks {
		if c.Err != nil {
			errs = append(errs, fmt.Errorf("%s: %w", c.Name, c.Err))
		}
	}
	return errors.Join(errs...)
}

type suite struct {
	ctx context.Context
	cfg Config
	rep *Report
	l   *Lake
}

func (s *suite) logf(format string, args ...any) {
	if s.cfg.Log != nil {
		s.cfg.Log(format, args...)
	}
}

func (s *suite) check(name string, err error) {
	s.rep.Checks = append(s.rep.Checks, Check{name, err})
	if err != nil {
		s.logf("CHECK FAILED %s: %v", name, err)
	}
}

func (s *suite) note(format string, args ...any) {
	s.rep.Notes = append(s.rep.Notes, fmt.Sprintf(format, args...))
}

// measure runs f as step key, profiling it if asked.
func (s *suite) measure(key string, f func() error) (Measure, error) {
	if key != s.cfg.Profile {
		return Run(f)
	}
	if s.cfg.MemProfile != "" {
		runtime.GC()
		if err := writeProfile("allocs", s.cfg.MemProfile+".base"); err != nil {
			return Measure{}, err
		}
	}
	if s.cfg.CPUProfile != "" {
		fh, err := os.Create(s.cfg.CPUProfile)
		if err != nil {
			return Measure{}, err
		}
		defer fh.Close()
		if err := pprof.StartCPUProfile(fh); err != nil {
			return Measure{}, err
		}
	}
	if s.cfg.Trace != "" {
		fh, err := os.Create(s.cfg.Trace)
		if err != nil {
			return Measure{}, err
		}
		defer fh.Close()
		if err := trace.Start(fh); err != nil {
			return Measure{}, err
		}
	}
	m, err := Run(f)
	if s.cfg.Trace != "" {
		trace.Stop()
	}
	if s.cfg.CPUProfile != "" {
		pprof.StopCPUProfile()
	}
	if s.cfg.MemProfile != "" {
		runtime.GC()
		if perr := writeProfile("allocs", s.cfg.MemProfile); perr != nil && err == nil {
			err = perr
		}
	}
	return m, err
}

func writeProfile(name, path string) error {
	fh, err := os.Create(path)
	if err != nil {
		return err
	}
	if err := pprof.Lookup(name).WriteTo(fh, 0); err != nil {
		fh.Close()
		return err
	}
	return fh.Close()
}

func (s *suite) add(key, step string, rows int, m Measure, note string) {
	r := Result{Key: key, Step: step, Rows: rows, M: m, Note: note}
	s.rep.Results = append(s.rep.Results, r)
	s.logf("%-10s %-55s %8d rows %10s %12.0f rows/s  peak heap %s  %s", key, step, rows, r.M.Wall.Round(time.Millisecond), r.RowsPerSec(), mb(m.PeakHeap), note)
}

// load runs pipeline p once into target t as step key.
func (s *suite) load(key, step string, rows int, t Target, p engine.Pipeline) (Measure, error) {
	m, err := s.measure(key, func() error { return RunOnce(s.ctx, p, t) })
	if err != nil {
		return m, fmt.Errorf("%s: %w", step, err)
	}
	return m, nil
}

// Suite runs the end-to-end benchmarks and correctness checks.
func Suite(ctx context.Context, cfg Config) (*Report, error) {
	s := &suite{ctx: ctx, cfg: cfg, rep: &Report{Size: cfg.Size}}
	s.rep.Env = []string{
		fmt.Sprintf("%s/%s, %s, GOMAXPROCS=%d, %s", runtime.GOOS, runtime.GOARCH, CPUModel(), runtime.GOMAXPROCS(0), runtime.Version()),
		"load average before: " + LoadAverage(),
	}
	err := s.run()
	s.rep.Env = append(s.rep.Env, "load average after: "+LoadAverage())
	return s.rep, err
}

func (s *suite) run() error {
	size := s.cfg.Size
	t0 := time.Now()
	l, err := NewLake(s.cfg.Dir, size)
	if err != nil {
		return err
	}
	s.l = l
	cdcEvents := 0
	for _, f := range l.Users {
		cdcEvents += len(f)
	}
	s.note("data: %d page views in %d JSON files (%s), %d users with %d CDC events in %d CSV files; generated in %s",
		size.Rows, size.Files, mb(uint64(DirBytes(l.Views))), size.Users, cdcEvents, len(l.Users), time.Since(t0).Round(time.Millisecond))

	// (a) Initial load, layer by layer, then the whole medallion.
	for _, st := range []Stage{StageBronze, StageSilver, StageGold} {
		key := [...]string{"", "bronze", "silver", "gold"}[st]
		t, err := l.NewTarget(key)
		if err != nil {
			return err
		}
		m, err := s.load(key, "initial load, "+stageText(st), size.Rows, t, l.GoPipeline(t, Def{Stage: st, SilverWhere: DefaultWhere}))
		if err != nil {
			return err
		}
		s.add(key, "initial load, "+stageText(st), size.Rows, m, "")
	}
	goT, err := l.NewTarget("go")
	if err != nil {
		return err
	}
	goP := l.GoPipeline(goT, FullDef)
	m, err := s.load("load", "initial load, full medallion (Go API)", size.Rows, goT, goP)
	if err != nil {
		return err
	}
	s.add("load", "initial load, full medallion (Go API)", size.Rows, m,
		fmt.Sprintf("+%d CDC events; state %s, tables %s", cdcEvents, mb(uint64(StateBytes(goT, PipelineName))), mb(uint64(DirBytes(goT.Storage)))))
	s.check("gold tables and users equal values computed from the generator (initial load)", l.CheckGold(s.ctx, goT, DefaultWhere))

	// (e) The same pipeline in SQL.
	sqlT, err := l.NewTarget("sql")
	if err != nil {
		return err
	}
	sqlP := l.SQLPipeline(sqlT, FullDef)
	m, err = s.load("sql", "initial load, full medallion (SQL)", size.Rows, sqlT, sqlP)
	if err != nil {
		return err
	}
	s.add("sql", "initial load, full medallion (SQL)", size.Rows, m, "")
	s.check("Go and SQL build the same plan", samePlan(l.GoPipeline(goT, FullDef), l.SQLPipeline(goT, FullDef)))
	s.check("Go and SQL give the same tables", CompareTargets(s.ctx, goT, sqlT, StageJoin.Tables()))

	// (b) Incremental updates: a new engine per update (stream run --once).
	var cold []Measure
	var coldWritten map[string]int
	for range size.Updates {
		if err := l.AddViews(size.UpdateRows, false); err != nil {
			return err
		}
		m, err := s.measure("cold", func() error { return RunOnce(s.ctx, goP, goT) })
		if err != nil {
			return fmt.Errorf("incremental update: %w", err)
		}
		cold = append(cold, m)
		ev, err := LastCommit(s.ctx, goT, PipelineName)
		if err != nil {
			return err
		}
		coldWritten = RowsWritten(ev)
	}
	m, spread := summarize(cold)
	s.add("cold", fmt.Sprintf("+%d rows in 1 file, new engine per update", size.UpdateRows), size.UpdateRows, m,
		fmt.Sprintf("median of %d (%s); state %s", len(cold), spread, mb(uint64(StateBytes(goT, PipelineName)))))
	s.note("rows written by the last cold update: %s", formatWritten(coldWritten))

	// (b) Incremental updates into a running engine (state in memory).
	w, err := StartWarm(s.ctx, goP, goT, 5*time.Millisecond)
	if err != nil {
		return fmt.Errorf("start warm engine: %w", err)
	}
	warm, err := s.warmUpdates("warm", w, size.UpdateRows, size.Updates)
	if stopErr := w.Stop(); err == nil && stopErr != nil {
		err = fmt.Errorf("warm engine: %w", stopErr)
	}
	if err != nil {
		return err
	}
	s.add("warm", fmt.Sprintf("+%d rows in 1 file, running engine (5 ms poll)", size.UpdateRows), size.UpdateRows, warm.m,
		fmt.Sprintf("median of %d (%s), file appears → epoch committed; %s", size.Updates, warm.spread, warm.detail))

	// The fixed cost of an update: one row into a running engine that
	// polls every millisecond.
	w, err = StartWarm(s.ctx, goP, goT, time.Millisecond)
	if err != nil {
		return fmt.Errorf("start warm engine: %w", err)
	}
	n1 := 2 * size.Updates
	warm1, err := s.warmUpdates("warm1", w, 1, n1)
	if stopErr := w.Stop(); err == nil && stopErr != nil {
		err = fmt.Errorf("warm engine: %w", stopErr)
	}
	if err != nil {
		return err
	}
	s.add("warm1", "+1 row in 1 file, running engine (1 ms poll)", 1, warm1.m,
		fmt.Sprintf("median of %d (%s), file appears → epoch committed; %s", n1, warm1.spread, warm1.detail))
	s.check("gold tables equal the generator after the updates", l.CheckGold(s.ctx, goT, DefaultWhere))

	// (c) A schema change: a new field appears.
	if err := l.AddViews(size.UpdateRows, true); err != nil {
		return err
	}
	m, err = s.load("schema", "schema change", size.UpdateRows, goT, goP)
	if err != nil {
		return err
	}
	ev, err := LastCommit(s.ctx, goT, PipelineName)
	if err != nil {
		return err
	}
	written := RowsWritten(ev)
	s.add("schema", fmt.Sprintf("+%d rows with a new field `campaign`", size.UpdateRows), size.UpdateRows, m, "written: "+formatWritten(written))
	s.check("schema change: bronze gains campaign, nothing is rewritten", s.checkSchemaChange(goT, written))

	// (c) A silver definition edit: recompute by difference.
	editP := l.GoPipeline(goT, Def{Stage: StageJoin, SilverWhere: EditedWhere})
	m, err = s.load("recompute", "silver filter edited: recompute by difference", l.NextRow, goT, editP)
	if err != nil {
		return err
	}
	ev, err = LastCommit(s.ctx, goT, PipelineName)
	if err != nil {
		return err
	}
	s.add("recompute", "silver filter edited: recompute by difference", l.NextRow, m, "written: "+formatRecompute(ev))
	if ev.Cause != engine.CauseRecompute {
		s.check("definition edit commits a recompute epoch", fmt.Errorf("last commit cause %q, want %q", ev.Cause, engine.CauseRecompute))
	}

	scratchT, err := l.NewTarget("scratch")
	if err != nil {
		return err
	}
	m, err = s.load("scratch", "same edited pipeline, from scratch", l.NextRow, scratchT, l.GoPipeline(scratchT, Def{Stage: StageJoin, SilverWhere: EditedWhere}))
	if err != nil {
		return err
	}
	s.add("scratch", "same edited pipeline, from scratch (comparison)", l.NextRow, m, "")
	s.check("recompute by difference equals a from-scratch run", CompareTargets(s.ctx, goT, scratchT, StageJoin.Tables()))
	s.check("gold tables equal the generator after the edit", l.CheckGold(s.ctx, goT, EditedWhere))

	// (d) CDC state per user: a pipeline with only the users table.
	// The last gold check is done. Drop the medallion events before
	// generating the separate CDC workload.
	l.Users = nil
	cdcUsers := gen.DefaultUsers(size.CDCUsers)
	cdcDir := filepath.Join(s.cfg.Dir, "landing", "cdc_users")
	eventCount, err := writeCDCFiles(cdcDir, cdcUsers)
	if err != nil {
		return err
	}
	cdcT, err := l.NewTarget("cdc")
	if err != nil {
		return err
	}
	m, err = s.load("cdc", "AUTO CDC only", eventCount, cdcT, CDCPipeline(cdcT, cdcDir))
	if err != nil {
		return err
	}
	state, tables := StateBytes(cdcT, "users_only"), DirBytes(cdcT.Storage)
	per := func(b int64) uint64 { return uint64(float64(b) * 1e6 / float64(size.CDCUsers)) }
	s.add("cdc", fmt.Sprintf("AUTO CDC only: %d users, %d events", size.CDCUsers, eventCount), eventCount, m,
		fmt.Sprintf("per 1M users: state %s, table %s", mb(per(state)), mb(per(tables))))
	// Replay the same seed after measurement so the reference events
	// don't stay live while the engine reads the CSV files.
	reference := Lake{Users: cdcUsers.Events()}
	s.check("CDC users table equals the latest event per id", reference.CheckUsers(s.ctx, cdcT.Location(TUsers)))
	return nil
}

func stageText(st Stage) string {
	switch st {
	case StageBronze:
		return "bronze only (JSON → table)"
	case StageSilver:
		return "bronze + silver"
	case StageGold:
		return "bronze + silver + gold GROUP BY"
	}
	return "full medallion"
}

func (s *suite) checkSchemaChange(t Target, written map[string]int) error {
	_, sch, err := ReadTable(s.ctx, t.Location(TBronze))
	if err != nil {
		return err
	}
	if _, ok := sch.Index("campaign"); !ok {
		return fmt.Errorf("bronze schema %s lacks campaign", sch)
	}
	_, sch, err = ReadTable(s.ctx, t.Location(TSilver))
	if err != nil {
		return err
	}
	if _, ok := sch.Index("campaign"); ok {
		return fmt.Errorf("silver (explicit columns) gained campaign: %s", sch)
	}
	if got := written[TBronze]; got != s.cfg.Size.UpdateRows {
		return fmt.Errorf("bronze wrote %d rows, want %d (only the new ones)", got, s.cfg.Size.UpdateRows)
	}
	if got := written[TSilver]; got > s.cfg.Size.UpdateRows {
		return fmt.Errorf("silver wrote %d rows for %d new: old rows were rewritten", got, s.cfg.Size.UpdateRows)
	}
	return nil
}

func writeCDCFiles(dir string, users gen.Users) (int, error) {
	files, err := users.WriteFiles(dir)
	if err != nil {
		return 0, err
	}
	count := 0
	for _, events := range files {
		count += len(events)
	}
	return count, nil
}

// samePlan checks that two pipelines bind to the same logical plan.
func samePlan(a, b *stream.Pipeline) error {
	pa, err := a.Plan()
	if err != nil {
		return err
	}
	pb, err := b.Plan()
	if err != nil {
		return err
	}
	if fa, fb := plan.FormatPipeline(pa), plan.FormatPipeline(pb); fa != fb {
		return fmt.Errorf("plans differ\n--- Go\n%s--- SQL\n%s", fa, fb)
	}
	return nil
}

// summarize returns the measure of the median-wall run (allocations are
// the mean over all runs) and "min–max" of the wall times.
// warmRun is the summary of warmUpdates.
type warmRun struct {
	m      Measure
	spread string
	detail string // the epoch's own duration and the sync calls per update
}

// warmUpdates measures count updates of rows rows each into the running
// engine w, as step key: from the moment the file appears until the epoch
// is committed.
func (s *suite) warmUpdates(key string, w *Warm, rows, count int) (warmRun, error) {
	var ms []Measure
	var epochs []time.Duration
	var syncs storage.SyncStats
	for range count {
		publish, err := s.l.PrepareViews(rows, false)
		if err != nil {
			return warmRun{}, err
		}
		n := w.Epochs()
		before := storage.LocalSyncStats()
		m, err := s.measure(key, func() error {
			if err := publish(); err != nil {
				return err
			}
			return w.WaitEpoch(n, 5*time.Minute)
		})
		if err != nil {
			return warmRun{}, fmt.Errorf("%s update: %w", key, err)
		}
		// The sync calls up to the commit. The event log written after it
		// is counted with the next update.
		syncs = syncs.Add(storage.LocalSyncStats().Sub(before))
		ms = append(ms, m)
		if d := w.LastEpoch(); d > 0 {
			epochs = append(epochs, d)
		}
	}
	m, spread := summarize(ms)
	slices.Sort(epochs)
	detail := ""
	if len(epochs) > 0 {
		detail = fmt.Sprintf("epoch itself %s (median); ", epochs[len(epochs)/2].Round(100*time.Microsecond))
	}
	c := int64(count)
	detail += fmt.Sprintf("per update: %d objects written, %d full syncs, %d barriers, %d plain fsyncs",
		syncs.Writes/c, syncs.FullSyncs/c, syncs.Barriers/c, syncs.PlainSyncs/c)
	return warmRun{m: m, spread: spread, detail: detail}, nil
}

func summarize(ms []Measure) (Measure, string) {
	if len(ms) == 0 {
		return Measure{}, ""
	}
	sorted := slices.Clone(ms)
	slices.SortFunc(sorted, func(a, b Measure) int { return int(a.Wall - b.Wall) })
	med := sorted[len(sorted)/2]
	var sum Measure
	for _, m := range ms {
		sum = sum.Add(m)
	}
	n := uint64(len(ms))
	med.AllocBytes, med.AllocObjects = sum.AllocBytes/n, sum.AllocObjects/n
	med.PeakHeap = sum.PeakHeap
	return med, fmt.Sprintf("%s–%s", sorted[0].Wall.Round(time.Millisecond), sorted[len(sorted)-1].Wall.Round(time.Millisecond))
}

func formatWritten(m map[string]int) string {
	var parts []string
	for _, t := range StageJoin.Tables() {
		if n, ok := m[t]; ok {
			parts = append(parts, fmt.Sprintf("%s %d", t, n))
		}
	}
	return strings.Join(parts, ", ")
}

func formatRecompute(ev engine.Event) string {
	var parts []string
	for _, te := range ev.Tables {
		if te.Recomputed {
			parts = append(parts, fmt.Sprintf("%s %d of %d", te.Name, te.Rows, te.RowsComputed))
		} else if te.Rows > 0 {
			parts = append(parts, fmt.Sprintf("%s %d", te.Name, te.Rows))
		}
	}
	return strings.Join(parts, ", ")
}

func mb(b uint64) string {
	switch {
	case b >= 1<<30:
		return fmt.Sprintf("%.2f GiB", float64(b)/(1<<30))
	case b >= 1<<20:
		return fmt.Sprintf("%.1f MiB", float64(b)/(1<<20))
	default:
		return fmt.Sprintf("%.0f KiB", float64(b)/(1<<10))
	}
}

// Markdown writes the report as Markdown.
func (r *Report) Markdown(w io.Writer) {
	fmt.Fprintf(w, "### End-to-end benchmarks (%s: %d rows in %d files, %d users)\n\n", r.Size.Name, r.Size.Rows, r.Size.Files, r.Size.Users)
	for _, e := range r.Env {
		fmt.Fprintf(w, "- %s\n", e)
	}
	fmt.Fprintln(w)
	fmt.Fprintln(w, "| Step | Rows | Wall | Rows/s | CPU | Allocated | Allocs | Peak heap | Notes |")
	fmt.Fprintln(w, "|---|---:|---:|---:|---:|---:|---:|---:|---|")
	for _, x := range r.Results {
		rate := "–"
		if v := x.RowsPerSec(); v > 0 {
			rate = humanRate(v)
		}
		fmt.Fprintf(w, "| %s | %d | %s | %s | %s (%.1f×) | %s | %.2fM | %s | %s |\n",
			x.Step, x.Rows, x.M.Wall.Round(time.Millisecond), rate, x.M.CPU.Round(time.Millisecond),
			x.M.CPU.Seconds()/max(x.M.Wall.Seconds(), 1e-9), mb(x.M.AllocBytes), float64(x.M.AllocObjects)/1e6, mb(x.M.PeakHeap), x.Note)
	}
	fmt.Fprintln(w)
	for _, n := range r.Notes {
		fmt.Fprintf(w, "- %s\n", n)
	}
	fmt.Fprintln(w)
	fmt.Fprintln(w, "Checks:")
	for _, c := range r.Checks {
		if c.Err == nil {
			fmt.Fprintf(w, "- [x] %s\n", c.Name)
		} else {
			fmt.Fprintf(w, "- [ ] %s: **%s**\n", c.Name, strings.ReplaceAll(c.Err.Error(), "\n", " "))
		}
	}
}

func humanRate(v float64) string {
	switch {
	case v >= 1e6:
		return fmt.Sprintf("%.2fM", v/1e6)
	case v >= 1e3:
		return fmt.Sprintf("%.0fk", v/1e3)
	}
	return fmt.Sprintf("%.0f", v)
}

// Median combines reports of repeated runs of the same suite: for each
// step, every figure is the median of that figure over the runs (taken
// separately, so the wall time and the allocations may come from different
// runs). Notes come from the first report; a check fails if it failed in
// any run.
func Median(reps []*Report) *Report {
	if len(reps) == 0 {
		return nil
	}
	out := &Report{Size: reps[0].Size, Notes: slices.Clone(reps[0].Notes)}
	for i, r := range reps {
		for _, e := range r.Env {
			if strings.HasPrefix(e, "load average") {
				e = fmt.Sprintf("run %d %s", i+1, e)
			} else if i > 0 {
				continue
			}
			out.Env = append(out.Env, e)
		}
	}
	out.Env = append(out.Env, fmt.Sprintf("each figure is the median of %d runs", len(reps)))
	for i, res := range reps[0].Results {
		for _, r := range reps {
			if len(r.Results) <= i || r.Results[i].Key != res.Key {
				return reps[0] // runs differ in shape; nothing to combine
			}
		}
		at := func(get func(Measure) uint64) uint64 {
			xs := make([]uint64, len(reps))
			for j, r := range reps {
				xs[j] = get(r.Results[i].M)
			}
			slices.Sort(xs)
			return xs[len(xs)/2]
		}
		res.M = Measure{
			Wall:         time.Duration(at(func(m Measure) uint64 { return uint64(m.Wall) })),
			CPU:          time.Duration(at(func(m Measure) uint64 { return uint64(m.CPU) })),
			AllocBytes:   at(func(m Measure) uint64 { return m.AllocBytes }),
			AllocObjects: at(func(m Measure) uint64 { return m.AllocObjects }),
			PeakHeap:     at(func(m Measure) uint64 { return m.PeakHeap }),
			GCs:          at(func(m Measure) uint64 { return m.GCs }),
		}
		out.Results = append(out.Results, res)
	}
	failed := map[string]error{}
	for _, r := range reps {
		for _, c := range r.Checks {
			if c.Err != nil && failed[c.Name] == nil {
				failed[c.Name] = c.Err
			}
		}
	}
	for _, c := range reps[0].Checks {
		out.Checks = append(out.Checks, Check{c.Name, failed[c.Name]})
	}
	return out
}
