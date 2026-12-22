package cli

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"github.com/uhstray-io/stream/internal/secrets"
	"io"
	"path/filepath"
	"slices"
	"strings"

	"github.com/uhstray-io/stream/budget"
	"github.com/uhstray-io/stream/engine"
	"github.com/uhstray-io/stream/internal/membudget"
	"github.com/uhstray-io/stream/lineage"
	"github.com/uhstray-io/stream/plan"
	"github.com/uhstray-io/stream/row"
	"github.com/uhstray-io/stream/storage"
	"github.com/uhstray-io/stream/table"
)

func init() {
	Register(&Command{
		Name:    "validate",
		Summary: "parse and bind every SQL file; print each table's schema and plan",
		Usage:   "stream validate DIR|stream.yaml [--changes] [--explain] [--json] [flags]",
		Help: `Every folder under DIR with .sql files is one pipeline, or stream.yaml lists
them (see 'stream run -h'); the config is checked too.
validate reads the schema of every source (not its data), binds every query
and prints, per table: its kind, inputs, schema and compiled plan. A table
that reads a source with no data yet shows "schema not known until data
arrives"; that is not an error.

--changes compares each compiled pipeline with its latest committed
checkpoint. It includes removed tables and does not update any table or
checkpoint. Breaking changes need a full refresh to run, but do not fail
validation.

--explain prints the plan of --changes in full: for each table the action
(create, recompute, full refresh, keep, check only or remove), the category
of its change and the reason. A change is direct when the table's own
definition changed and indirect when only a table or source above it did;
it is breaking when the rows the table holds can change and non-breaking
when they stay. An indirectly non-breaking table is kept: it is not
computed again. It implies --changes.

A table's contract is compared with the newest version the catalog
recorded, from the side of the table's readers (see 'stream contract -h').
A change that breaks its readers fails validation unless the contract
declares a new major VERSION.

Exit status: 0 when valid, 1 on validation or checkpoint read errors.`,
		Flags: func(fs *flag.FlagSet) func(context.Context, *Env, []string) error {
			var opts validateOptions
			fs.BoolVar(&opts.asJSON, "json", false, "print the report as JSON")
			opts.target.register(fs)
			fs.BoolVar(&opts.changes, "changes", false, "preview table changes since the last commit")
			fs.BoolVar(&opts.explain, "explain", false, "with --changes: the action, category and reason of each table")
			fs.StringVar(&opts.storage, "storage", "", "table storage URL (default DIR/_lake)")
			fs.StringVar(&opts.checkpoints, "checkpoints", "", "checkpoint URL for --changes (default <storage>/_checkpoints)")
			return func(ctx context.Context, env *Env, args []string) error {
				if len(args) != 1 {
					return usageError("want one folder or stream.yaml, got %d arguments", len(args))
				}
				return validate(ctx, env, args[0], opts)
			}
		},
	})
}

type validateOptions struct {
	loadOptions
	asJSON  bool
	changes bool
	explain bool
}

// report is what validate prints, as text or JSON.
type report struct {
	Root        string           `json:"root"`
	Storage     string           `json:"storage"`
	Checkpoints string           `json:"checkpoints"`
	Pipelines   []pipelineReport `json:"pipelines"`
	Errors      []string         `json:"errors,omitempty"` // errors not tied to one pipeline
	// Warnings are problems that do not fail the check, such as a
	// freshness bound a trigger cannot meet when the declaration says
	// unachievable: warn.
	Warnings []string `json:"warnings,omitempty"`
	OK       bool     `json:"ok"`
	// explain prints each change with its action and category.
	explain bool
}

type pipelineReport struct {
	Budget  []budget.Limit `json:"budget,omitempty"`
	Capture *bool          `json:"lineage_capture,omitempty"`
	Name    string         `json:"name"`
	Dir     string         `json:"dir"`
	Files   []string       `json:"files"`
	Tables  []tableReport  `json:"tables"`
	Changes []changeReport `json:"changes,omitempty"`
	Errors  []string       `json:"errors,omitempty"`
	carets  []string       // Errors with the source line and a caret, for text output
}

// Changes belong to the pipeline because removed tables have no table report.
type changeReport struct {
	Table    string          `json:"table"`
	Decision engine.Decision `json:"decision"`
	Reason   string          `json:"reason"`
	Action   engine.Action   `json:"action"`
	// Category is absent for a table that nothing changed and for a new
	// one.
	Category engine.Category `json:"category,omitempty"`
}

type tableReport struct {
	Name         string   `json:"name"`
	Kind         string   `json:"kind"`
	DefinedAt    string   `json:"defined_at,omitempty"`
	Location     string   `json:"location"`
	Inputs       []string `json:"inputs"`
	Expectations []string `json:"expectations,omitempty"`
	// Gates are the table-level rules, as "name: rule (on violation p)".
	Gates       []string       `json:"gates,omitempty"`
	SchemaKnown bool           `json:"schema_known"`
	Schema      []columnReport `json:"schema"`
	// Waiting says why the table cannot be compiled yet (no data).
	Waiting string `json:"waiting,omitempty"`
	// Plan is the compiled operator tree, when the pipeline compiled.
	Plan *explainReport `json:"plan,omitempty"`
	// Definition is the logical plan as text.
	Definition string `json:"definition"`
	// Contract is the table's data contract, when it declares one.
	Contract *contractReport `json:"contract,omitempty"`
	// Lineage is where every column of the table comes from, derived from
	// the bound plan. The text report points at `stream lineage` instead
	// of printing it.
	Lineage *lineage.Table `json:"lineage,omitempty"`
	// Properties are the table's properties, such as refresh_policy and
	// the freshness.* bound.
	Properties map[string]string `json:"properties,omitempty"`
	// Freshness is the table's freshness declaration, with the trigger it
	// is checked against. Absent when the table declares none.
	Freshness *freshnessReport `json:"freshness,omitempty"`
	// State lists the operators of the table's query that keep state
	// between epochs, and what that state grows with.
	State []plan.State `json:"state,omitempty"`
	// Watermarks are the watermarks that reach the table, and where each
	// is declared: on the table, on a table of its pipeline, or on a
	// table of another pipeline whose change feed it reads.
	Watermarks []plan.WatermarkSource `json:"watermarks,omitempty"`
	// ExpectedStateRows is the table's state.expected_rows property: the
	// author's statement that its state stays small.
	ExpectedStateRows int64 `json:"expected_state_rows,omitempty"`
	// The plan keeps table reads distinct from file sources of the same
	// name when checking upstream freshness promises.
	logical *plan.Table
}

// contractReport is what validate prints about one table's data contract:
// what it promises, what it needs from its inputs, and how it compares
// with the version recorded in the catalog.
type contractReport struct {
	Version      string         `json:"version"`
	Columns      []columnReport `json:"columns"`
	Keys         []string       `json:"keys,omitempty"`
	OnViolation  string         `json:"on_violation"`
	AllowRescued bool           `json:"allow_rescued,omitempty"`
	Requires     []string       `json:"requires,omitempty"`
	// Recorded is the version the catalog holds for this table, empty
	// when the catalog holds none.
	Recorded string `json:"recorded_version,omitempty"`
	// Compatibility says how this contract compares with the recorded
	// one: "new", "unchanged", "compatible" or "breaking: full refresh
	// needed".
	Compatibility string `json:"compatibility"`
	// Changes are the changes from the recorded version, one line each.
	Changes []string `json:"changes,omitempty"`
	// Readers says how the change from the newest recorded version looks
	// to the table's readers (ADR-0038): "unchanged", "compatible",
	// "breaking, announced by a new major version" or "breaking". A
	// breaking change that is not announced fails validate. Empty when
	// the catalog holds no version.
	Readers string `json:"readers,omitempty"`
	// ReaderChanges are the changes as readers see them, one line each.
	ReaderChanges []string `json:"reader_changes,omitempty"`
	// Freshness is the service level the contract declares, empty when it
	// declares none. It is a promise about lateness, which is reported and
	// never failed, so it carries no violation mode.
	Freshness string `json:"freshness,omitempty"`
}

type columnReport struct {
	Name string `json:"name"`
	Type string `json:"type"`
}

type explainReport struct {
	Op       string           `json:"op"`
	Detail   string           `json:"detail,omitempty"`
	Schema   string           `json:"schema,omitempty"`
	Children []*explainReport `json:"children,omitempty"`
}

func validate(ctx context.Context, env *Env, dir string, opts validateOptions) error {
	// Loading the project changes into its folder.
	project, err := filepath.Abs(dir)
	if err != nil {
		return err
	}
	opts.placeholders = true
	pr, err := loadProjectConfig(dir, opts.loadOptions)
	if err != nil {
		if opts.asJSON {
			writeJSON(env.Stdout, report{Errors: splitErrors(err)})
		} else {
			printErrors(env, env.Stderr, splitErrors(err))
		}
		return failed
	}
	env = pr.masked(env)
	if pr.opener != nil {
		ctx = storage.WithOpener(ctx, pr.opener)
	}
	rep := describe(ctx, pr, opts.changes || opts.explain)
	rep.explain = opts.explain
	// Match the engine's startup check once discovery has counted the pipelines.
	if pr.memoryLimit != 0 {
		if _, err := membudget.Divide(pr.memoryLimit, len(pr.pipelines), 0); err != nil {
			rep.Errors = append(rep.Errors, "memory_limit: "+err.Error())
			rep.OK = false
		}
	}
	freshErrs, freshWarnings := checkFreshness(pr, &rep)
	if len(freshErrs) > 0 {
		rep.Errors = append(rep.Errors, freshErrs...)
		rep.OK = false
	}
	savedErrs, savedWarnings := checkSavedSettings(ctx, project, pr.checkpoints, opts.target)
	if len(savedErrs) > 0 {
		rep.Errors = append(rep.Errors, savedErrs...)
		rep.OK = false
	}
	warnings := append(append(freshWarnings, stateWarnings(rep)...), secretWarnings(pr)...)
	rep.Warnings = sortedWarnings(append(warnings, savedWarnings...))
	if opts.asJSON {
		if err := writeJSON(env.Stdout, rep); err != nil {
			return err
		}
	} else {
		printReport(env, rep)
	}
	if !rep.OK {
		return failed
	}
	return nil
}

// describe binds and compiles every pipeline of a project, upstream
// pipelines first. A table of another pipeline that has no data yet is
// bound against the schema compiled for it, as the engine does.
func describe(ctx context.Context, pr *project, changes bool) report {
	rep := report{Root: pr.root, Storage: pr.storage, Checkpoints: pr.checkpoints, OK: true}
	plans := map[*sqlPipeline]*plan.Pipeline{}
	planErrs := map[*sqlPipeline]error{}
	for _, sp := range pr.pipelines {
		plans[sp], planErrs[sp] = sp.p.Plan()
	}
	hints := map[string]*row.Schema{} // normalized table location -> compiled schema
	schemaOf := func(ctx context.Context, src plan.Source) (*row.Schema, error) {
		s, err := src.Schema(ctx)
		if err != nil {
			return nil, err
		}
		if s.Len() == 0 {
			if t, ok := src.(interface{ TableLocation() string }); ok {
				if h := hints[t.TableLocation()]; h != nil {
					return h, nil
				}
			}
		}
		if s == nil {
			s = row.MustSchema()
		}
		return s, nil
	}
	reports := map[*sqlPipeline]pipelineReport{}
	for _, sp := range upstreamFirst(pr, plans) {
		p := pipelineReport{Name: sp.name, Dir: rel(pr.root, sp.dir), Tables: []tableReport{}}
		p.Budget = sp.p.Budget().Limits
		if capture, declared := sp.p.LineageCapture(); declared {
			p.Capture = &capture
		}
		if p.Dir == "." {
			p.Dir = ""
		}
		for _, f := range sp.files {
			p.Files = append(p.Files, rel(pr.root, f))
		}
		pl := plans[sp]
		if err := planErrs[sp]; err != nil {
			p.Errors, p.carets = pr.describeErrors(err)
			rep.OK = false
			reports[sp] = p
			continue
		}
		defs := map[string]*plan.Table{}
		for _, t := range pl.Tables {
			defs[t.Name] = t
			if err := plan.CheckProperties(t); err != nil {
				plain, caret := pr.describeError(err)
				p.Errors = append(p.Errors, plain)
				p.carets = append(p.carets, caret)
				rep.OK = false
			}
		}
		prog, err := plan.Compile(ctx, pl, plan.SourceSchema(schemaOf))
		if err == nil {
			if changes {
				preview, err := engine.PlanChange(ctx, pr.checkpoints, sp.name, prog)
				if err != nil {
					p.Errors, p.carets = pr.describeErrors(fmt.Errorf("preview changes for %s: %w", sp.name, err))
					rep.OK = false
				}
				for _, change := range preview {
					p.Changes = append(p.Changes, changeReport(change))
				}
			}
			for _, ti := range prog.Tables() {
				tr := tableOf(sp, pr, defs[ti.Name])
				tr.Inputs = ti.Inputs
				tr.Location = ti.Location
				tr.Plan = explainOf(ti.Explain)
				tr.Contract = contractOf(ctx, pr, sp.name, ti)
				if problem := readerBreak(ctx, pr, sp.name, ti); problem != "" {
					p.Errors = append(p.Errors, problem)
					p.carets = append(p.carets, problem)
					rep.OK = false
				}
				tr.Lineage = ti.Lineage
				if ti.State != nil {
					tr.State = ti.State // with what bounds each operator
				}
				tr.Watermarks = ti.Watermarks
				setSchema(&tr, ti.Schema)
				p.Tables = append(p.Tables, tr)
				hints[table.NormalizeLocation(ti.Location)] = ti.Schema
			}
			reports[sp] = p
			continue
		}
		// The pipeline did not compile: show the logical plans, and say
		// which tables wait for data and which have errors.
		waiting := map[string]string{}
		for _, e := range unjoin(err) {
			if t, why, ok := waitingFor(e); ok {
				waiting[t] = why
				continue
			}
			plain, caret := pr.describeError(e)
			p.Errors = append(p.Errors, plain)
			p.carets = append(p.carets, caret)
		}
		if len(p.Errors) > 0 {
			rep.OK = false
		}
		for _, t := range pl.Tables {
			tr := tableOf(sp, pr, t)
			tr.Inputs = inputsOf(t.Query)
			tr.Waiting = waiting[t.Name]
			p.Tables = append(p.Tables, tr)
		}
		// A table that reads a waiting table waits too.
		for changed := true; changed; {
			changed = false
			for i := range p.Tables {
				tr := &p.Tables[i]
				if tr.Waiting != "" {
					continue
				}
				for _, in := range tr.Inputs {
					if waiting[in] != "" {
						tr.Waiting = "waiting for " + in
						waiting[tr.Name] = tr.Waiting
						changed = true
						break
					}
				}
			}
		}
		reports[sp] = p
	}
	for _, sp := range pr.pipelines {
		rep.Pipelines = append(rep.Pipelines, reports[sp])
	}
	return rep
}

// upstreamFirst orders the pipelines so that a pipeline comes after the
// pipelines whose tables it reads (as far as there is no cycle).
func upstreamFirst(pr *project, plans map[*sqlPipeline]*plan.Pipeline) []*sqlPipeline {
	var out []*sqlPipeline
	state := map[*sqlPipeline]int{} // 1 visiting, 2 done
	var visit func(sp *sqlPipeline)
	visit = func(sp *sqlPipeline) {
		if state[sp] != 0 {
			return
		}
		state[sp] = 1
		if pl := plans[sp]; pl != nil {
			for _, t := range pl.Tables {
				for _, in := range inputsOf(t.Query) {
					if up := pr.pipelineOf(in); up != nil && up != sp {
						visit(up)
					}
				}
			}
		}
		state[sp] = 2
		out = append(out, sp)
	}
	for _, sp := range pr.pipelines {
		visit(sp)
	}
	return out
}

func tableOf(sp *sqlPipeline, pr *project, t *plan.Table) tableReport {
	tr := tableReport{Name: t.Name, Kind: kindText(t.Kind), DefinedAt: sp.at[t.Name], Location: pr.tableLocation(t.Name),
		Schema: []columnReport{}, Inputs: []string{}, Properties: t.Properties}
	if t.Location != "" {
		tr.Location = t.Location
	}
	for _, e := range t.Expectations {
		tr.Expectations = append(tr.Expectations, fmt.Sprintf("%s: %s (on violation %s)", e.Name, e.Cond, e.Policy))
	}
	for _, gate := range t.Gates {
		tr.Gates = append(tr.Gates, fmt.Sprintf("%s: %s (%s)", gate.Name, gate.Cond, strings.ToLower(plan.GradingText(gate.Grading))))
	}
	tr.logical = t
	tr.Definition = plan.FormatTable(t)
	tr.State = plan.StateOf(t)
	tr.ExpectedStateRows, _, _ = plan.ExpectedRows(t.Properties) // checked in describe
	return tr
}

func setSchema(tr *tableReport, s *row.Schema) {
	tr.SchemaKnown = s.Len() > 0
	for _, c := range s.Columns() {
		tr.Schema = append(tr.Schema, columnReport{Name: c.Name, Type: c.TypeName()})
	}
}

func explainOf(e *plan.Explain) *explainReport {
	if e == nil {
		return nil
	}
	r := &explainReport{Op: e.Op, Detail: e.Detail, Schema: e.Schema}
	for _, c := range e.Children {
		r.Children = append(r.Children, explainOf(c))
	}
	return r
}

// inputsOf lists the tables and sources a query reads, in order.
func inputsOf(n plan.Node) []string {
	return inputNames(n, plan.Source.Name)
}

func inputNames(query plan.Node, sourceName func(plan.Source) string) []string {
	out := []string{}
	var walk func(plan.Node)
	walk = func(node plan.Node) {
		switch node := node.(type) {
		case plan.Scan:
			name := node.Table
			if node.Source != nil {
				name = sourceName(node.Source)
			}
			if name != "" && !slices.Contains(out, name) {
				out = append(out, name)
			}
		case plan.Filter:
			walk(node.Input)
		case plan.Project:
			walk(node.Input)
		case plan.Aggregate:
			walk(node.Input)
		case plan.Distinct:
			walk(node.Input)
		case plan.RowNumber:
			walk(node.Input)
		case plan.OffsetWindow:
			walk(node.Input)
		case plan.Scalar:
			walk(node.Input)
		case plan.Join:
			walk(node.Left)
			walk(node.Right)
		case plan.Union:
			for _, input := range node.Inputs {
				walk(input)
			}
		}
	}
	walk(query)
	return out
}

// kindText names a table kind as in SQL.
func kindText(k plan.TableKind) string {
	switch k {
	case plan.StreamingTable:
		return "streaming table"
	case plan.MaterializedView:
		return "materialized view"
	case plan.AutoCDC:
		return "auto cdc (scd 1)"
	case plan.AutoCDCHistory:
		return "auto cdc (scd 2)"
	}
	return k.String()
}

// unjoin returns the errors of an errors.Join tree, flattened.
func unjoin(err error) []error {
	if err == nil {
		return nil
	}
	if j, ok := err.(interface{ Unwrap() []error }); ok {
		var out []error
		for _, e := range j.Unwrap() {
			out = append(out, unjoin(e)...)
		}
		return out
	}
	// fmt.Errorf("pipeline x: %w", joined) wraps a joined error: keep the
	// inner errors, which already name their table.
	if inner := errors.Unwrap(err); inner != nil {
		if _, ok := inner.(interface{ Unwrap() []error }); ok {
			return unjoin(inner)
		}
	}
	return []error{err}
}

func splitErrors(err error) []string {
	var out []string
	for _, e := range unjoin(err) {
		out = append(out, e.Error())
	}
	return out
}

// waitingFor reports whether a compile error only means that an input has
// no data yet, and returns the table and a reason such as "waiting for
// column user_id from page_views_raw (no data yet)".
func waitingFor(err error) (table, why string, ok bool) {
	var be *plan.BindError
	if !errors.As(err, &be) || !be.InputEmpty {
		return "", "", false
	}
	why = "waiting for data"
	if be.Column != "" {
		why = "waiting for column " + be.Column
	}
	if be.Input != "" {
		why += " from " + be.Input
	}
	return be.Table, why + " (no data yet)", true
}

func printErrors(env *Env, w io.Writer, errs []string) {
	label := "error:"
	if (w == env.Stderr && env.ErrColor) || (w == env.Stdout && env.Color) {
		label = ansiRed + label + ansiReset
	}
	for _, e := range errs {
		fmt.Fprintf(w, "%s %s\n", label, strings.TrimRight(e, "\n"))
	}
}

func printReport(env *Env, rep report) {
	w := env.Stdout
	fmt.Fprintf(w, "storage      %s\ncheckpoints  %s\n", rep.Storage, rep.Checkpoints)
	var nTables, nErrs, nWait int
	for _, p := range rep.Pipelines {
		fmt.Fprintf(w, "\n%s %s  (%s, %s)\n", env.style(ansiBold, "pipeline"), env.style(ansiBold+ansiCyan, p.Name),
			plural(int64(len(p.Files)), "file", "files"), plural(int64(len(p.Tables)), "table", "tables"))
		for _, limit := range p.Budget {
			fmt.Fprintf(w, "  budget  %s\n", limit)
		}
		if p.Capture != nil {
			fmt.Fprintf(w, "  file lineage capture  %t\n", *p.Capture)
		}
		if len(p.Changes) > 0 && rep.explain {
			printPlan(env, p.Changes)
		} else if len(p.Changes) > 0 {
			fmt.Fprintln(w, "  changes since the last commit")
			for _, change := range p.Changes {
				action := decisionText(change.Decision)
				if change.Decision == engine.DecisionBreaking {
					action = env.style(ansiYellow, action+" (full refresh needed)")
				}
				fmt.Fprintf(w, "    %s  %s  %s\n", change.Table, action, humanize(change.Reason))
			}
		}
		for _, t := range p.Tables {
			nTables++
			printTable(env, t)
		}
		if len(p.Errors) > 0 {
			fmt.Fprintln(w)
			printErrors(env, w, p.carets)
			nErrs += len(p.Errors)
		}
		for _, t := range p.Tables {
			if t.Waiting != "" {
				nWait++
			}
		}
	}
	if len(rep.Warnings) > 0 {
		fmt.Fprintln(w)
		for _, warning := range rep.Warnings {
			fmt.Fprintf(w, "%s %s\n", env.style(ansiYellow, "warning:"), warning)
		}
	}
	if len(rep.Errors) > 0 {
		fmt.Fprintln(w)
		printErrors(env, w, rep.Errors)
		nErrs += len(rep.Errors)
	}
	fmt.Fprintln(w)
	switch {
	case nErrs > 0:
		fmt.Fprintln(w, env.style(ansiRed, fmt.Sprintf("%s found.", plural(int64(nErrs), "error", "errors"))))
	case nWait > 0:
		fmt.Fprintf(w, "%s %s valid; %d wait for data.\n", env.style(ansiGreen, "ok:"), plural(int64(nTables), "table", "tables"), nWait)
	default:
		fmt.Fprintf(w, "%s %s valid.\n", env.style(ansiGreen, "ok:"), plural(int64(nTables), "table", "tables"))
	}
}

func printTable(env *Env, t tableReport) {
	w := env.Stdout
	fmt.Fprintf(w, "\n  %s  %s", env.style(ansiBold, t.Name), t.Kind)
	if t.DefinedAt != "" {
		fmt.Fprintf(w, "  %s", env.style(ansiDim, t.DefinedAt))
	}
	fmt.Fprintln(w)
	fmt.Fprintf(w, "    inputs    %s\n", orNone(strings.Join(t.Inputs, ", ")))
	for _, e := range t.Expectations {
		fmt.Fprintf(w, "    expect    %s\n", e)
	}
	for _, gate := range t.Gates {
		fmt.Fprintf(w, "    gate      %s\n", gate)
	}
	printContract(env, t.Contract)
	if t.Freshness != nil {
		var line strings.Builder
		printFreshness(&line, t.Freshness)
		fmt.Fprintf(w, "    freshness %s\n", line.String())
	}
	switch {
	case t.Waiting != "":
		fmt.Fprintf(w, "    schema    %s\n", env.style(ansiYellow, "schema not known until data arrives: "+t.Waiting))
	case !t.SchemaKnown:
		fmt.Fprintf(w, "    schema    %s\n", env.style(ansiYellow, "schema not known until data arrives"))
	default:
		g := &grid{}
		for _, c := range t.Schema {
			g.add(c.Name, c.Type)
		}
		fmt.Fprintf(w, "    schema\n")
		g.write(w, env, "      ")
	}
	printWatermarks(env, t)
	printState(env, t)
	if t.Lineage != nil {
		// Lineage is large and has its own shape, so the text report says
		// where to read it rather than printing it. --json carries it.
		fmt.Fprintf(w, "    lineage   %s\n",
			env.style(ansiDim, fmt.Sprintf("stream lineage DIR %s.COLUMN", t.Name)))
	}
	fmt.Fprintf(w, "    plan\n")
	if t.Plan != nil {
		printExplain(env, w, t.Plan, "      ", "", true, true)
		return
	}
	for line := range strings.SplitSeq(strings.TrimRight(t.Definition, "\n"), "\n") {
		fmt.Fprintf(w, "      %s\n", line)
	}
}

// printExplain draws an operator tree.
func printExplain(env *Env, w io.Writer, e *explainReport, indent, prefix string, last, root bool) {
	connector, childPrefix := "", prefix
	if !root {
		connector, childPrefix = "├─ ", prefix+"│  "
		if last {
			connector, childPrefix = "└─ ", prefix+"   "
		}
	}
	text := e.Op
	if e.Detail != "" {
		text += " " + e.Detail
	}
	fmt.Fprintf(w, "%s%s%s\n", indent, env.style(ansiDim, prefix+connector), text)
	for i, c := range e.Children {
		printExplain(env, w, c, indent, childPrefix, i == len(e.Children)-1, false)
	}
}

func orNone(s string) string {
	if s == "" {
		return "(none)"
	}
	return s
}

// secretWarnings names the secrets the SQL uses that are not set where
// validate runs. Validate checks the SQL with a placeholder for them; a run
// needs them.
func secretWarnings(pr *project) []string {
	var warnings []string
	for _, pipeline := range pr.pipelines {
		if pipeline.p == nil {
			continue
		}
		for _, name := range pipeline.p.Secrets {
			if !pr.secrets.Has(name) {
				warnings = append(warnings, fmt.Sprintf("pipeline %s: the secret %s is not set here (%s%s or the secrets file); it was checked with a placeholder, and a run needs it",
					pipeline.name, name, secrets.EnvPrefix, strings.ToUpper(name)))
			}
		}
	}
	return warnings
}
