package cli

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"strings"

	"github.com/uhstray-io/stream/engine"
	"github.com/uhstray-io/stream/internal/dataflow"
	"github.com/uhstray-io/stream/observe"
	"github.com/uhstray-io/stream/storage"
)

func init() {
	Register(&Command{
		Name:    "check",
		Summary: "measure the gates of the stored tables again, without running the pipelines",
		Usage:   "stream check DIR|stream.yaml [--pipeline NAME] [--table TABLE] [--fail-on LEVEL] [--json] [flags]",
		Help: `check measures every gate (CONSTRAINT name GATE ...) of the tables as they
are stored now: nothing is read from the sources, nothing is recomputed,
and nothing is written but an entry in each pipeline's event log. A gate
that reaches a level takes no action here: check reports the level, and
--fail-on decides the exit status.

The gates are those of the SQL as it is now, so a changed rule is checked
against the data before the next run. A gate that cannot be measured (the
table is not there yet, or the rule names a column it does not have) says
why.

While 'stream serve' runs on the same checkpoints, use its API instead:
POST /api/pipelines/{pipeline}/checks/run.

Exit status: 0 when no gate reached the --fail-on level (default error),
1 when one did or a table could not be checked, 2 for a usage error.`,
		Flags: func(flags *flag.FlagSet) func(context.Context, *Env, []string) error {
			options := checkOptions{failOn: failOnFlag{severity: dataflow.SeverityError, set: true}}
			flags.StringVar(&options.pipeline, "pipeline", "", "check only the pipeline `NAME`")
			flags.Var((*listFlag)(&options.tables), "table", "check only `TABLE`; may repeat")
			flags.Var(&options.failOn, "fail-on", "exit 1 when a gate reaches `LEVEL`: warn, error, critical or none")
			flags.BoolVar(&options.asJSON, "json", false, "print the result as JSON")
			flags.StringVar(&options.storage, "storage", "", "table storage `URL` (default DIR/_lake)")
			flags.StringVar(&options.checkpoints, "checkpoints", "", "checkpoint `URL` (default DIR/_lake/_checkpoints, or <storage>/_checkpoints)")
			options.target.register(flags)
			paramFlag(flags, &options.overrides)
			return func(ctx context.Context, env *Env, args []string) error {
				if len(args) != 1 {
					return usageError("want one folder or stream.yaml, got %d arguments", len(args))
				}
				return check(ctx, env, args[0], options)
			}
		},
	})
}

type checkOptions struct {
	loadOptions
	pipeline string
	tables   []string
	failOn   failOnFlag
	asJSON   bool
}

// failOnFlag is --fail-on: the level a gate must reach to fail the
// command. set is false for "none".
type failOnFlag struct {
	severity dataflow.Severity
	set      bool
}

func (flagValue *failOnFlag) String() string {
	if flagValue == nil || !flagValue.set {
		return "none"
	}
	return flagValue.severity.String()
}

func (flagValue *failOnFlag) Set(text string) error {
	if strings.EqualFold(text, "none") {
		flagValue.set = false
		return nil
	}
	severity, known := dataflow.ParseSeverity(strings.ToLower(text))
	if !known {
		return fmt.Errorf("want warn, error, critical or none, got %q", text)
	}
	flagValue.severity, flagValue.set = severity, true
	return nil
}

// reached returns the gates of the tables at or past the flag's level.
func (flagValue failOnFlag) reached(tables []engine.TableEvent) []engine.GateEvent {
	if !flagValue.set {
		return nil
	}
	return engine.GatesAtLeast(tables, flagValue.severity)
}

func check(ctx context.Context, env *Env, arg string, options checkOptions) error {
	options.saved = true
	loaded, err := loadProjectConfig(arg, options.loadOptions)
	if err != nil {
		printErrors(env, env.Stderr, splitErrors(err))
		return failed
	}
	env = loaded.masked(env)
	byTable := map[string]string{}
	for _, name := range options.tables {
		pipeline := loaded.pipelineOf(name)
		if pipeline == nil {
			return usageError("--table %s: no such table", name)
		}
		if options.pipeline != "" && pipeline.name != options.pipeline {
			return usageError("--table %s is in pipeline %s, not %s", name, pipeline.name, options.pipeline)
		}
		byTable[name] = pipeline.name
	}
	checker := engine.New(engine.Checkpoints(loaded.checkpoints), engine.Logger(slog.New(slog.DiscardHandler)),
		engine.Opener(loaded.opener), engine.EventRetention(loaded.retention))
	found := false
	for _, pipeline := range loaded.pipelines {
		found = found || pipeline.name == options.pipeline
		// Every pipeline is added, so that one reading another's table
		// is accepted; only the chosen ones are checked.
		if err := checker.Add(pipeline.p, engine.Triggered()); err != nil {
			_, carets := loaded.describeErrors(err)
			printErrors(env, env.Stderr, carets)
			return failed
		}
	}
	if options.pipeline != "" && !found {
		return usageError("--pipeline %s: no such pipeline", options.pipeline)
	}
	defer checker.Stop(context.WithoutCancel(ctx))
	var runs []observe.CheckRun
	var reached []engine.GateEvent
	unmeasured := 0
	for _, pipeline := range loaded.pipelines {
		if options.pipeline != "" && pipeline.name != options.pipeline {
			continue
		}
		var tables []string
		for name, owner := range byTable {
			if owner == pipeline.name {
				tables = append(tables, name)
			}
		}
		if len(byTable) > 0 && len(tables) == 0 {
			continue
		}
		checks, err := checker.CheckPipeline(ctx, pipeline.name, engine.CheckOptions{Actor: "stream check", Tables: tables})
		if errors.Is(err, engine.ErrCheckpointsInUse) {
			fmt.Fprintf(env.Stderr, "stream check: %v\n  'stream serve' runs on these checkpoints: use POST /api/pipelines/%s/checks/run\n", err, pipeline.name)
			return failed
		}
		if err != nil {
			_, carets := loaded.describeErrors(err)
			printErrors(env, env.Stderr, carets)
			return failed
		}
		run := observe.CheckRunOf(checks, "stream check")
		runs = append(runs, run)
		unmeasured += run.Summary.Unmeasured
		reached = append(reached, options.failOn.reached(checks.Tables)...)
	}
	if options.asJSON {
		if runs == nil {
			runs = []observe.CheckRun{}
		}
		if err := writeJSON(env.Stdout, runs); err != nil {
			return err
		}
	} else {
		printChecks(env, runs)
	}
	switch {
	case unmeasured > 0:
		if !options.asJSON {
			fmt.Fprintf(env.Stdout, "\n%s %s could not be measured\n", env.style(ansiRed, "check failed:"), plural(int64(unmeasured), "gate", "gates"))
		}
		return failed
	case len(reached) > 0:
		if !options.asJSON {
			fmt.Fprintf(env.Stdout, "\n%s %s reached %s or worse\n", env.style(ansiRed, "check failed:"),
				plural(int64(len(reached)), "gate", "gates"), options.failOn.severity)
		}
		return failed
	}
	return nil
}

// printChecks prints a check run per pipeline: a line per gate.
func printChecks(env *Env, runs []observe.CheckRun) {
	if len(runs) == 0 {
		fmt.Fprintln(env.Stdout, "no table has a gate")
		return
	}
	for index, run := range runs {
		if index > 0 {
			fmt.Fprintln(env.Stdout)
		}
		fmt.Fprintf(env.Stdout, "%s %s  %s\n", env.style(ansiBold, "checks"), run.Pipeline, checkSummaryText(run.Summary))
		layout := grid{header: []string{"table", "version", "gate", "rule", "result", "detail"}, right: []bool{false, true}, full: true}
		for _, table := range run.Tables {
			version := ""
			if table.Version > 0 {
				version = itoa(table.Version)
			}
			for _, gate := range table.Gates {
				layout.add(table.Table, version, gate.Name, gate.Rule, gateResultText(env, gate), gateDetailText(gate))
				table.Table, version = "", ""
			}
		}
		layout.write(env.Stdout, env, "  ")
	}
}

// checkSummaryText is "3 passed, 1 warn" for a summary.
func checkSummaryText(summary observe.CheckSummary) string {
	var parts []string
	for _, count := range []struct {
		name  string
		count int
	}{{"passed", summary.Passed}, {"warn", summary.Warn}, {"error", summary.Error}, {"critical", summary.Critical}, {"unmeasured", summary.Unmeasured}} {
		if count.count > 0 {
			parts = append(parts, fmt.Sprintf("%d %s", count.count, count.name))
		}
	}
	if len(parts) == 0 {
		return "no gates"
	}
	return strings.Join(parts, ", ")
}

// gateResultText is the level a gate reached, colored.
func gateResultText(env *Env, gate observe.Gate) string {
	switch {
	case gate.Error != "":
		return env.style(ansiRed, "unmeasured")
	case gate.Severity == "":
		if gate.Passed {
			return env.style(ansiGreen, "passed")
		}
		return "failing, below every level"
	case gate.Severity == "warn":
		return env.style(ansiYellow, "warn")
	}
	return env.style(ansiRed, gate.Severity)
}

// gateDetailText says how many rows or keys failed, and why a gate could
// not be measured.
func gateDetailText(gate observe.Gate) string {
	if gate.Error != "" {
		return gate.Error
	}
	var parts []string
	if gate.Units > 1 || gate.Failing > 1 {
		parts = append(parts, fmt.Sprintf("%d of %d failing", gate.Failing, gate.Units))
	}
	if gate.Detail != "" {
		parts = append(parts, gate.Detail)
	}
	if gate.Quarantined > 0 {
		parts = append(parts, fmt.Sprintf("%s quarantined", plural(gate.Quarantined, "row", "rows")))
	}
	return strings.Join(parts, "; ")
}

// printFailure prints where an update failed: the table and the operator,
// the table's SQL as it ran (parameters bound, secrets masked), its plan
// and the error. It prints only what the failure names; a failure of no
// table (a source that could not be read) has only its error.
func printFailure(ctx context.Context, env *Env, loaded *project, failure engine.Event) {
	out := env.Stderr
	fmt.Fprintf(out, "\n%s %s", env.style(ansiRed, "failure:"), failure.Pipeline)
	if failure.Epoch != 0 {
		fmt.Fprintf(out, ", update %d", failure.Epoch)
	}
	fmt.Fprintln(out)
	if failure.Table != "" {
		where := "table " + failure.Table
		if pipeline := loaded.pipelineOf(failure.Table); pipeline != nil && pipeline.at[failure.Table] != "" {
			where += " (" + pipeline.at[failure.Table] + ")"
		}
		fmt.Fprintf(out, "  where     %s\n", where)
	}
	if failure.Operator != "" {
		fmt.Fprintf(out, "  operator  %s\n", failure.Operator)
	}
	fmt.Fprintf(out, "  error     %s\n", failure.Error)
	pipeline := loaded.pipelineOf(failure.Table)
	if failure.Table == "" || pipeline == nil {
		return
	}
	if file, source := pipeline.sourceOf(loaded, failure.Table); source != "" {
		literals := ""
		if pipeline.p != nil {
			literals = parameterText(pipeline.p.Literals)
		}
		fmt.Fprintf(out, "  %s %s\n", env.style(ansiBold, "SQL, as it ran:"), env.style(ansiDim, file+literals))
		printIndented(out, source, "    ")
	}
	info, err := observe.Describe(storage.WithOpener(ctx, loaded.opener), pipeline.p)
	if err != nil {
		return
	}
	if table := info.Table(failure.Table); table != nil && table.Explain != nil {
		fmt.Fprintf(out, "  %s\n", env.style(ansiBold, "plan:"))
		printIndented(out, observe.PlanText(table.Explain), "    ")
	}
}

// sourceOf returns the file that defines a table, relative to the
// project, and its SQL with the parameters bound and the secrets masked,
// as 'stream render' prints it. Both are "" when no file defines it.
func (pipeline *sqlPipeline) sourceOf(loaded *project, table string) (string, string) {
	place := pipeline.at[table]
	if place == "" {
		return "", ""
	}
	if index := strings.LastIndexByte(place, ':'); index >= 0 {
		place = place[:index]
	}
	for index, file := range pipeline.files {
		if name := rel(loaded.root, file); name == place && index < len(pipeline.src) {
			return name, pipeline.src[index]
		}
	}
	return "", ""
}

// printIndented prints text with indent before each line.
func printIndented(out interface{ Write([]byte) (int, error) }, text, indent string) {
	for line := range strings.SplitSeq(strings.TrimRight(text, "\n"), "\n") {
		fmt.Fprintf(out, "%s%s\n", indent, line)
	}
}
