package cli

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"slices"
	"strings"
	"syscall"
	"time"

	"github.com/uhstray-io/stream/config"
	"github.com/uhstray-io/stream/engine"
	"github.com/uhstray-io/stream/storage"
)

// defaultInterval is how often a continuous run checks its sources.
const defaultInterval = 10 * time.Second

func init() {
	Register(&Command{
		Name:    "run",
		Summary: "run the SQL pipelines in a folder: once, or continuously until stopped",
		Usage:   "stream run DIR|stream.yaml [--once | --continuous[=10s]] [flags]",
		Help: `Pipelines
  Every folder under DIR (DIR included) that holds .sql files is one
  pipeline, named after the folder. Folders whose names start with "_" or
  "." are skipped. A query may read a table of another pipeline by its
  name; the engine finds the dependency and runs the pipelines in order.
  Relative paths in the SQL, such as read_files('landing/views/', ...),
  are relative to DIR. With a stream.yaml in DIR (or given instead of
  DIR), its pipelines, storage, checkpoints, memory target and parallelism
  are used. Flags override the file. Triggers are for 'stream serve'.

Storage
  Tables are stored at <storage>/<table>. The default storage is DIR/_lake
  and the default checkpoints are DIR/_lake/_checkpoints (with --storage
  set: <storage>/_checkpoints). Any storage URL works: a path, file://,
  mem:// or s3://.

Modes
  --once processes the data that is there and stops. Without it, stream
  runs until SIGINT (Ctrl-C) or SIGTERM, checking the sources every
  interval (--continuous=30s to change it). A table whose input has no
  data yet waits; it is not an error.

Stopping
  SIGINT (Ctrl-C) or SIGTERM stops stream cleanly, with or without
  --once: the update in progress finishes and is saved, no other starts,
  and the next run continues after it with nothing to do again. A second
  Ctrl-C quits at once; that is safe too, and the next run does the cut
  update again.

Gates
  A failed update prints where it failed: the table and the operator,
  the table's SQL as it ran, its plan and the error. --fail-on LEVEL
  makes the run exit 1 when any gate reached LEVEL (warn, error or
  critical) in an update of this run, even one that committed.

Exit status: 0 on success (and after a clean stop), 1 when a pipeline
failed or a gate reached the --fail-on level.`,
		Flags: func(fs *flag.FlagSet) func(context.Context, *Env, []string) error {
			o := &runOptions{interval: defaultInterval}
			o.memoryLimit.register(fs)
			o.target.register(fs)
			fs.BoolVar(&o.once, "once", false, "process the data that is there, then stop")
			fs.Var((*continuousFlag)(o), "continuous", "run until stopped, checking sources every `interval` (default 10s)")
			fs.StringVar(&o.storage, "storage", "", "table storage `URL` (default DIR/_lake)")
			fs.StringVar(&o.checkpoints, "checkpoints", "", "checkpoint `URL` (default DIR/_lake/_checkpoints, or <storage>/_checkpoints)")
			fs.Var((*listFlag)(&o.refresh), "full-refresh", "rebuild `TABLE` (its pipeline and every pipeline downstream) from the beginning of the sources; \"all\" for every pipeline; may repeat")
			fs.BoolVar(&o.adopt, "adopt-tables", false, "let these pipelines write tables that another pipeline wrote last, for a rename that is meant to keep its data")
			fs.IntVar(&o.parallelism, "parallelism", 0, "operators run at once per pipeline (default: number of CPUs)")
			fs.BoolVar(&o.verbose, "v", false, "verbose: print initial schemas, skipped checks and the engine log")
			fs.BoolVar(&o.lineage, "lineage", false, lineageUsage)
			fs.Var(&o.failOn, "fail-on", "exit 1 when a gate reaches `LEVEL` in this run: warn, error, critical or none (default none)")
			paramFlag(fs, &o.overrides)
			fs.Func("compute", "run every pipeline in compute `POOL` of stream.yaml", func(value string) error {
				o.overrides.Compute = &value
				return nil
			})
			return func(ctx context.Context, env *Env, args []string) error {
				if len(args) != 1 {
					return usageError("want one folder or stream.yaml, got %d arguments", len(args))
				}
				if o.once && o.continuousSet {
					return usageError("--once and --continuous cannot be used together")
				}
				return run(ctx, env, args[0], o)
			}
		},
	})
}

// lineageUsage describes --lineage, which run and serve share.
const lineageUsage = "record beside each table which files each epoch read for it, for 'stream lineage TABLE --version N'; " +
	"the default for pipelines whose stream.yaml does not set lineage.capture"

type runOptions struct {
	once          bool
	continuousSet bool
	interval      time.Duration
	storage       string
	checkpoints   string
	refresh       []string
	adopt         bool
	parallelism   int
	memoryLimit   memoryLimitFlag
	target        targetFlag
	verbose       bool
	lineage       bool
	failOn        failOnFlag
	overrides     config.Overrides
}

// continuousFlag is --continuous or --continuous=30s.
type continuousFlag runOptions

func (f *continuousFlag) IsBoolFlag() bool { return true }

func (f *continuousFlag) String() string {
	if f == nil || !f.continuousSet {
		return ""
	}
	return f.interval.String()
}

func (f *continuousFlag) Set(s string) error {
	f.continuousSet = true
	switch s {
	case "true":
		f.interval = defaultInterval
		return nil
	case "false":
		f.continuousSet = false
		return nil
	}
	d, err := time.ParseDuration(s)
	if err != nil || d <= 0 {
		return fmt.Errorf("want a positive duration such as 30s or 1m, got %q", s)
	}
	f.interval = d
	return nil
}

// listFlag collects a repeatable, comma-separated flag.
type listFlag []string

func (f *listFlag) String() string { return strings.Join(*f, ",") }

func (f *listFlag) Set(s string) error {
	for v := range strings.SplitSeq(s, ",") {
		if v = strings.TrimSpace(v); v != "" {
			*f = append(*f, v)
		}
	}
	return nil
}

func run(ctx context.Context, env *Env, dir string, o *runOptions) error {
	pr, err := loadProjectConfig(dir, loadOptions{storage: o.storage, checkpoints: o.checkpoints, parallelism: o.parallelism,
		overrides: o.overrides, saved: true, target: o.target})
	if err != nil {
		printErrors(env, env.Stderr, splitErrors(err))
		return failed
	}
	// Whatever the run prints (its summary, the log, an error) masks the
	// secrets the SQL uses.
	env = pr.masked(env)
	refresh, err := refreshSet(pr, o.refresh)
	if err != nil {
		return &ExitError{Code: 2, Err: err}
	}

	// The first signal drains the engine (see below); ctx itself is not
	// canceled by it, so the epoch in progress can finish and commit.
	signaled, stop := signal.NotifyContext(ctx, os.Interrupt, syscall.SIGTERM)
	defer stop()

	names := make([]string, len(pr.pipelines))
	for i, sp := range pr.pipelines {
		names[i] = sp.name
	}
	logger := slog.New(slog.DiscardHandler)
	if o.verbose {
		logger = slog.New(slog.NewTextHandler(env.Stderr, &slog.HandlerOptions{Level: slog.LevelDebug}))
	}
	sum := newSummary(env, o.verbose, names)
	eopts := []engine.Option{engine.Checkpoints(pr.checkpoints), engine.Logger(logger),
		engine.OnEvent(sum.event), engine.Opener(pr.opener), engine.EventRetention(pr.retention)}
	if o.lineage {
		eopts = append(eopts, engine.CaptureLineage())
	}
	if mask := pr.mask(); mask != nil {
		// No secret value reaches the event log on disk.
		eopts = append(eopts, engine.Mask(mask))
	}
	eopts = append(eopts, engine.MemoryLimit(o.memoryLimit.resolve(pr.memoryLimit)))
	e := engine.New(eopts...)
	trigger := engine.Triggered()
	if !o.once {
		trigger = engine.Continuous(o.interval)
	}
	var addErrs []string
	for _, sp := range pr.pipelines {
		var opts []engine.PipelineOption
		if refresh[sp.name] {
			opts = append(opts, engine.FullRefresh())
		}
		if o.adopt {
			opts = append(opts, engine.AdoptTables())
		}
		if sp.timeout > 0 {
			opts = append(opts, engine.UpdateTimeout(sp.timeout))
		}
		if err := e.Add(sp.p, trigger, opts...); err != nil {
			_, carets := pr.describeErrors(err)
			addErrs = append(addErrs, carets...)
		}
	}
	if len(addErrs) > 0 {
		printErrors(env, env.Stderr, addErrs)
		return failed
	}

	mode := "once"
	if !o.once {
		mode = fmt.Sprintf("continuous, checking sources every %s; Ctrl-C to stop", o.interval)
	}
	fmt.Fprintf(env.Stdout, "%s %s (%s)\n", env.style(ansiBold, "stream run"), strings.Join(names, ", "), mode)
	fmt.Fprintf(env.Stdout, "  storage      %s\n  checkpoints  %s\n", pr.storage, pr.checkpoints)
	if len(refresh) > 0 {
		var rs []string
		for _, n := range names {
			if refresh[n] {
				rs = append(rs, n)
			}
		}
		fmt.Fprintf(env.Stdout, "  full refresh %s (and every pipeline downstream)\n", strings.Join(rs, ", "))
	}

	printHeld(ctx, env, pr)

	// The first signal drains the engine: the update in progress
	// finishes and is committed, no other starts, and the next run
	// continues after it with nothing to replay. stop gives the signals
	// back to Go, so a second one ends the process at once, which is safe
	// too: the next run replays the update that was cut.
	runDone := make(chan struct{})
	go func() {
		select {
		case <-signaled.Done():
			stop()
			if ctx.Err() == nil {
				e.Drain()
				fmt.Fprintln(env.Stderr, "stream: stopping: the update in progress finishes and is saved (press Ctrl-C again to quit at once)")
			}
		case <-runDone:
		}
	}()
	start := time.Now()
	runErr := e.Run(ctx)
	close(runDone)

	sum.final(e.Status(), time.Since(start))
	failures, gates := sum.failuresAndGates()
	if runErr != nil {
		if ctx.Err() != nil && errors.Is(runErr, context.Canceled) && !hasFailure(e.Status()) {
			return failedGates(env, o.failOn, gates) // stopped by a signal: a clean stop
		}
		for _, failure := range failures {
			printFailure(context.WithoutCancel(ctx), env, pr, failure)
		}
		fmt.Fprintln(env.Stderr)
		_, carets := pr.describeErrors(runErr)
		printErrors(env, env.Stderr, carets)
		return failed
	}
	return failedGates(env, o.failOn, gates)
}

// failedGates is the error of a run in which a gate reached the --fail-on
// level, nil when none did.
func failedGates(env *Env, failOn failOnFlag, gates []engine.TableEvent) error {
	reached := failOn.reached(gates)
	if len(reached) == 0 {
		return nil
	}
	var names []string
	for _, gate := range reached {
		if !slices.Contains(names, gate.Name) {
			names = append(names, gate.Name)
		}
	}
	fmt.Fprintf(env.Stderr, "\n%s %s reached %s or worse in this run: %s\n", env.style(ansiRed, "gates failed:"),
		plural(int64(len(names)), "gate", "gates"), failOn.severity, strings.Join(names, ", "))
	return failed
}

// printHeld names the pipelines that an earlier run left held by a budget.
// The engine reads nothing for them and says nothing about it, because the
// event that paused them is already in their log.
func printHeld(ctx context.Context, env *Env, loaded *project) {
	ctx = storage.WithOpener(ctx, loaded.opener)
	for _, pipeline := range loaded.pipelines {
		state, err := engine.ReadBudgetState(ctx, loaded.checkpoints, pipeline.name, engine.BudgetOf(pipeline.p))
		if err != nil || (!state.Paused && !state.Failed) {
			continue // the engine reports a log it cannot read
		}
		verb := "paused"
		if state.Failed {
			verb = "failed"
		}
		fmt.Fprintf(env.Stdout, "  %s %s by its budget (%s); raise the limit in stream.yaml to run it again\n",
			env.style(ansiYellow, pipeline.name+":"), verb, state.Limit.Dimension)
	}
}

func hasFailure(st []engine.Status) bool {
	return slices.ContainsFunc(st, func(s engine.Status) bool { return s.State == engine.StateFailed })
}

// refreshSet maps the --full-refresh values (tables, or "all") to the
// pipelines that define them.
func refreshSet(pr *project, values []string) (map[string]bool, error) {
	out := map[string]bool{}
	for _, v := range values {
		if v == "all" {
			for _, sp := range pr.pipelines {
				out[sp.name] = true
			}
			continue
		}
		sp := pr.pipelineOf(v)
		if sp == nil {
			// A pipeline name works too.
			for _, p := range pr.pipelines {
				if p.name == v {
					sp = p
				}
			}
		}
		if sp == nil {
			var all []string
			for _, p := range pr.pipelines {
				all = append(all, p.tables...)
			}
			return nil, fmt.Errorf("--full-refresh %s: no such table; tables: %s", v, strings.Join(all, ", "))
		}
		out[sp.name] = true
	}
	return out, nil
}

// paramFlag declares --param NAME=VALUE, which may repeat, and stores each
// value in overrides.Parameters.
func paramFlag(fs *flag.FlagSet, overrides *config.Overrides) {
	fs.Func("param", "set the parameter {{`NAME`}} of the SQL for this run, as NAME=VALUE; may repeat", func(value string) error {
		name, text, found := strings.Cut(value, "=")
		if !found {
			return fmt.Errorf("want NAME=VALUE, got %q", value)
		}
		if err := config.CheckParameterName(name); err != nil {
			return err
		}
		if err := config.CheckParameterValue(text); err != nil {
			return err
		}
		if overrides.Parameters == nil {
			overrides.Parameters = map[string]string{}
		}
		overrides.Parameters[name] = text
		return nil
	})
}
