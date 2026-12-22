package cli

import (
	"context"
	"flag"
	"fmt"
	"slices"
	"strings"

	"github.com/uhstray-io/stream/internal/catalog"
	"github.com/uhstray-io/stream/internal/masking"
	"github.com/uhstray-io/stream/lineage"
	"github.com/uhstray-io/stream/plan"
	"github.com/uhstray-io/stream/row"
	"github.com/uhstray-io/stream/table"
)

func init() {
	Register(&Command{
		Name:    "lineage",
		Summary: "show where every column of a table comes from",
		Usage:   "stream lineage DIR|stream.yaml [TABLE[.COLUMN]] [flags]",
		Help: `Lineage is derived from the pipeline definitions, so it needs no data: a
project that has never run has its lineage.

With no table, it prints every table's columns and the input columns each of
them depends on. With TABLE, only that table. With TABLE.COLUMN, it follows
the column back through every table to the source columns that feed it, and
with --impact it goes the other way: every column that would change if that
one did.

Each edge says how the column depends on the input: identity (the value,
copied), transform (computed from it), aggregation (aggregated over rows),
or an indirect kind (filter, join, group_by, sort, conditional) for an input
that decided which rows are there without being in them.

With --version, it prints the contract that version of the table was written
under, which epochs produced it and exactly which files they read. The epochs
and files come from records beside the table, which are written only by a run
that asked for them: set lineage: { capture: true } in stream.yaml, or use
--lineage with 'stream run' or 'stream serve'. A version that was already
written without them cannot be given them later.

With TABLE.COLUMN --version N, the trace uses today's definition. Each
recorded source is matched by name to direct inputs of that column. Files
cover the whole table version. They cannot identify individual rows or
recover the definition used when that version was written.

Exit status: 0 on success, 1 when the query fails.`,
		Flags: func(flags *flag.FlagSet) func(context.Context, *Env, []string) error {
			asJSON := flags.Bool("json", false, "print the lineage as JSON")
			var target targetFlag
			target.register(flags)
			storage := flags.String("storage", "", "table storage URL (default DIR/_lake)")
			version := flags.Int64("version", 0, "show the runtime lineage of this version of TABLE: the epochs and files that produced it")
			impact := flags.Bool("impact", false, "with TABLE.COLUMN, list the columns that depend on it instead")
			write := flags.Bool("write", false, "write a lineage snapshot per table under <storage>/_catalog/_lineage/")
			return func(ctx context.Context, env *Env, args []string) error {
				if len(args) < 1 || len(args) > 2 {
					return usageError("want a folder or stream.yaml, and at most one table, got %d arguments", len(args))
				}
				ask := lineageQuery{write: *write, asJSON: *asJSON, impact: *impact, version: *version}
				if len(args) == 2 {
					ask.table, ask.column, _ = strings.Cut(args[1], ".")
				}
				if ask.impact && ask.column == "" {
					return usageError("--impact needs TABLE.COLUMN")
				}
				if ask.version != 0 && ask.table == "" {
					return usageError("--version needs a table")
				}
				if ask.version != 0 && (ask.impact || ask.write) {
					return usageError("--version cannot be combined with --impact or --write")
				}
				return showLineage(ctx, env, args[0], loadOptions{storage: *storage, target: target}, ask)
			}
		},
	})
}

// lineageQuery is what the command was asked for.
type lineageQuery struct {
	table   string
	column  string
	version int64
	impact  bool
	asJSON  bool
	write   bool
}

func showLineage(ctx context.Context, env *Env, dir string, options loadOptions, ask lineageQuery) error {
	loaded, err := loadProjectConfig(dir, options)
	if err != nil {
		printErrors(env, env.Stderr, splitErrors(err))
		return failed
	}
	env = loaded.masked(env)
	if ask.version != 0 {
		// Only a column query needs the current plan.
		return showVersionLineage(ctx, env, loaded, ask)
	}
	graph, _, err := projectLineage(ctx, loaded)
	if err != nil {
		printErrors(env, env.Stderr, splitErrors(err))
		return failed
	}
	if ask.write {
		store := lineage.Open(loaded.storage)
		written := 0
		for _, table := range graph.Tables {
			// A column's expression may hold a secret's literal.
			wrote, err := store.Write(ctx, masking.Strings(table, loaded.mask()))
			if err != nil {
				return err
			}
			if wrote {
				written++
			}
		}
		fmt.Fprintf(env.Stdout, "wrote %d lineage snapshot(s) under %s/_catalog/_lineage\n", written, loaded.storage)
	}
	switch {
	case ask.impact:
		return printImpact(env, graph, ask)
	case ask.column != "":
		return printTrace(env, graph, ask)
	case ask.table != "":
		found := graph.Table(lineage.TableRef("", ask.table))
		if found == nil {
			return fmt.Errorf("no table named %s in %s", ask.table, loaded.root)
		}
		if ask.asJSON {
			return writeJSON(env.Stdout, found)
		}
		printTableLineage(env, found)
		return nil
	}
	if ask.asJSON {
		return writeJSON(env.Stdout, graph)
	}
	for index := range graph.Tables {
		printTableLineage(env, &graph.Tables[index])
	}
	return nil
}

// projectLineage compiles every pipeline of a project and returns the
// lineage graph of its tables, with a source that reads another pipeline's
// table linked to that table. It also returns each pipeline's sources by
// name, which runtime lineage needs.
func projectLineage(ctx context.Context, loaded *project) (*lineage.Graph, map[string]map[string]plan.Source, error) {
	plans := map[*sqlPipeline]*plan.Pipeline{}
	var errs []error
	for _, sqlPipe := range loaded.pipelines {
		built, err := sqlPipe.p.Plan()
		if err != nil {
			errs = append(errs, err)
			continue
		}
		plans[sqlPipe] = built
	}
	if len(errs) > 0 {
		return nil, nil, joinErrors(errs)
	}
	hints := map[string]*row.Schema{}
	schemaOf := func(ctx context.Context, src plan.Source) (*row.Schema, error) {
		found, err := src.Schema(ctx)
		if err != nil {
			return nil, err
		}
		// A source with no columns yet may be another pipeline's table
		// that has not run: bind it against the schema that pipeline
		// compiled, as the engine does. Schema may give a nil schema,
		// which is an empty one.
		if found.Len() == 0 {
			if located, ok := src.(interface{ TableLocation() string }); ok {
				if hint := hints[located.TableLocation()]; hint != nil {
					return hint, nil
				}
			}
		}
		if found == nil {
			found = row.MustSchema()
		}
		return found, nil
	}
	graph := &lineage.Graph{}
	sources := map[string]map[string]plan.Source{}
	owner := map[string]lineage.Ref{} // table location -> the table that writes it
	var links []func()
	for _, sqlPipe := range upstreamFirst(loaded, plans) {
		program, err := plan.Compile(ctx, plans[sqlPipe], plan.SourceSchema(schemaOf))
		if err != nil {
			errs = append(errs, err)
			continue
		}
		for _, info := range program.Tables() {
			if info.Lineage != nil {
				graph.Add(*info.Lineage)
			}
			hints[table.NormalizeLocation(info.Location)] = info.Schema
			owner[info.Location] = lineage.TableRef(sqlPipe.name, info.Name)
			owner[table.NormalizeLocation(info.Location)] = lineage.TableRef(sqlPipe.name, info.Name)
		}
		sources[sqlPipe.name] = map[string]plan.Source{}
		for _, definition := range plans[sqlPipe].Tables {
			walkQuerySources(definition.Query, func(src plan.Source) {
				sources[sqlPipe.name][src.Name()] = src
				located, ok := src.(interface{ TableLocation() string })
				if !ok {
					return
				}
				name, location := src.Name(), located.TableLocation()
				links = append(links, func() {
					if reads, found := owner[location]; found {
						graph.Link(name, reads)
					}
				})
			})
		}
	}
	if len(errs) > 0 {
		return nil, nil, joinErrors(errs)
	}
	// Every table's location is known now, so a source can be linked to
	// the table it reads whichever pipeline was compiled first.
	for _, link := range links {
		link()
	}
	return graph, sources, nil
}

// walkQuerySources calls visit for every source a query scans.
func walkQuerySources(node plan.Node, visit func(plan.Source)) {
	switch node := node.(type) {
	case plan.Scan:
		if node.Source != nil {
			visit(node.Source)
		}
	case *plan.Scan:
		if node.Source != nil {
			visit(node.Source)
		}
	case plan.Filter:
		walkQuerySources(node.Input, visit)
	case *plan.Filter:
		walkQuerySources(node.Input, visit)
	case plan.Project:
		walkQuerySources(node.Input, visit)
	case *plan.Project:
		walkQuerySources(node.Input, visit)
	case plan.Aggregate:
		walkQuerySources(node.Input, visit)
	case *plan.Aggregate:
		walkQuerySources(node.Input, visit)
	case plan.Distinct:
		walkQuerySources(node.Input, visit)
	case *plan.Distinct:
		walkQuerySources(node.Input, visit)
	case plan.RowNumber:
		walkQuerySources(node.Input, visit)
	case plan.OffsetWindow:
		walkQuerySources(node.Input, visit)
	case plan.Scalar:
		walkQuerySources(node.Input, visit)
	case *plan.RowNumber:
		walkQuerySources(node.Input, visit)
	case *plan.OffsetWindow:
		walkQuerySources(node.Input, visit)
	case *plan.Scalar:
		walkQuerySources(node.Input, visit)
	case plan.Join:
		walkQuerySources(node.Left, visit)
		walkQuerySources(node.Right, visit)
	case *plan.Join:
		walkQuerySources(node.Left, visit)
		walkQuerySources(node.Right, visit)
	case plan.Union:
		for _, input := range node.Inputs {
			walkQuerySources(input, visit)
		}
	case *plan.Union:
		for _, input := range node.Inputs {
			walkQuerySources(input, visit)
		}
	}
}

func printTableLineage(env *Env, found *lineage.Table) {
	fmt.Fprintf(env.Stdout, "%s.%s (%s)\n", found.Schema, found.Name, found.Kind)
	for _, column := range found.Columns {
		line := "  " + column.Name
		if column.Type != "" {
			line += " " + column.Type
		}
		if column.Origin != "" {
			line += " [" + string(column.Origin) + "]"
		}
		fmt.Fprintln(env.Stdout, line)
		for _, edge := range column.Edges {
			fmt.Fprintf(env.Stdout, "      %-12s %s.%s\n", edge.Derivation, edge.From, edge.Column)
		}
		if len(column.Edges) == 0 {
			fmt.Fprintf(env.Stdout, "      no input column\n")
		}
	}
	fmt.Fprintln(env.Stdout)
}

func printTrace(env *Env, graph *lineage.Graph, ask lineageQuery) error {
	ref := lineage.TableRef("", ask.table)
	steps, err := columnTrace(graph, ref, ask.column)
	if err != nil {
		return err
	}
	if ask.asJSON {
		return writeJSON(env.Stdout, steps)
	}
	printTraceSteps(env, ask, steps)
	return nil
}

func columnTrace(graph *lineage.Graph, ref lineage.Ref, column string) ([]lineage.Step, error) {
	found := graph.Table(ref)
	if found == nil {
		return nil, fmt.Errorf("no table named %s", ref.Name)
	}
	if found.Column(column) == nil {
		return nil, fmt.Errorf("no column named %s in %s", column, ref.Name)
	}
	return graph.Trace(ref, column), nil
}

func printTraceSteps(env *Env, ask lineageQuery, steps []lineage.Step) {
	if len(steps) == 0 {
		fmt.Fprintf(env.Stdout, "%s.%s depends on no input column\n", ask.table, ask.column)
		return
	}
	fmt.Fprintf(env.Stdout, "%s.%s\n", ask.table, ask.column)
	for _, step := range steps {
		mark := ""
		if step.Terminal {
			mark = "  <- source"
		}
		fmt.Fprintf(env.Stdout, "%s%-12s %s%s\n", strings.Repeat("  ", step.Depth+1), step.Derivation, step.ColumnRef, mark)
	}
}

func printImpact(env *Env, graph *lineage.Graph, ask lineageQuery) error {
	ref := lineage.TableRef("", ask.table)
	if graph.Table(ref) == nil {
		ref = lineage.SourceRef(ask.table)
	}
	columns := graph.Impact(ref, ask.column)
	if ask.asJSON {
		return writeJSON(env.Stdout, columns)
	}
	if len(columns) == 0 {
		fmt.Fprintf(env.Stdout, "no column depends on %s.%s\n", ask.table, ask.column)
		return nil
	}
	fmt.Fprintf(env.Stdout, "%d column(s) depend on %s.%s:\n", len(columns), ask.table, ask.column)
	for _, column := range columns {
		fmt.Fprintf(env.Stdout, "  %s\n", column)
	}
	return nil
}

// A source name connects the two reports only for direct inputs. An
// upstream table can have a different version history and source names.
type columnVersion struct {
	Table                  string              `json:"table"`
	Column                 string              `json:"column"`
	RequestedVersion       int64               `json:"requested_version"`
	CurrentTrace           []lineage.Step      `json:"current_trace"`
	CurrentColumnsBySource map[string][]string `json:"current_columns_by_source"`
	TableVersion           *lineage.Version    `json:"table_version"`
}

// showVersionLineage prints the runtime lineage of one table version: the
// epochs that produced it and the files each of them read.
func showVersionLineage(ctx context.Context, env *Env, loaded *project, ask lineageQuery) error {
	owner := loaded.pipelineOf(ask.table)
	if owner == nil {
		return fmt.Errorf("no table named %s in %s", ask.table, loaded.root)
	}
	versions, err := lineage.Versions(ctx, loaded.tableLocation(ask.table),
		lineage.VersionOptions{Version: ask.version})
	if err != nil {
		return err
	}
	store := catalog.Open(loaded.storage)
	if err := store.JoinContracts(ctx, lineage.TableRef(owner.name, ask.table), versions); err != nil {
		return err
	}
	var columns map[string][]string
	if ask.column != "" {
		graph, _, err := projectLineage(ctx, loaded)
		if err != nil {
			return err
		}
		ref := lineage.TableRef(owner.name, ask.table)
		steps, err := columnTrace(graph, ref, ask.column)
		if err != nil {
			return err
		}
		columns = make(map[string][]string)
		// Use direct edges before Trace resolves links to upstream tables.
		for _, edge := range graph.Table(ref).Column(ask.column).Edges {
			name := edge.From.Name
			if edge.From.Kind == lineage.KindSource && !slices.Contains(columns[name], edge.Column) {
				columns[name] = append(columns[name], edge.Column)
			}
		}
		if ask.asJSON {
			report := columnVersion{
				Table: ask.table, Column: ask.column, RequestedVersion: ask.version,
				CurrentTrace: steps, CurrentColumnsBySource: columns,
			}
			if len(versions) > 0 {
				report.TableVersion = &versions[0]
			}
			return writeJSON(env.Stdout, report)
		}
		fmt.Fprintln(env.Stdout, "Current definition")
		printTraceSteps(env, ask, steps)
		fmt.Fprintln(env.Stdout, "Recorded reads for the whole table version (sources matched by name)")
	} else if ask.asJSON {
		return writeJSON(env.Stdout, versions)
	}
	if len(versions) == 0 {
		fmt.Fprintf(env.Stdout, "%s has no committed version %d\n", ask.table, ask.version)
		return nil
	}
	for _, version := range versions {
		fmt.Fprintf(env.Stdout, "%s.%s version %d", version.Schema, version.Table, version.Version)
		if version.DefinitionFingerprint != "" {
			fmt.Fprintf(env.Stdout, " (definition %s)", short(version.DefinitionFingerprint))
		}
		fmt.Fprintln(env.Stdout)
		if contract := version.Contract; contract != nil {
			fmt.Fprintf(env.Stdout, "  contract %s (%s), in force after version %d\n", contract.Version,
				short(contract.ContractFingerprint), contract.AfterTableVersion)
		} else {
			fmt.Fprintln(env.Stdout, "  no contract")
		}
		if len(version.Epochs) == 0 {
			fmt.Fprintln(env.Stdout, "  no recorded reads for this version")
		}
		for _, epoch := range version.Epochs {
			cause := ""
			if epoch.Cause != "" {
				cause = " (" + epoch.Cause + ")"
			}
			fmt.Fprintf(env.Stdout, "  epoch %d%s\n", epoch.Epoch, cause)
			for _, read := range epoch.Reads {
				fmt.Fprintf(env.Stdout, "    source %s\n", read.Source)
				if names := columns[read.Source]; len(names) > 0 {
					fmt.Fprintf(env.Stdout, "      current input columns: %s\n", strings.Join(names, ", "))
				}
				if read.Note != "" {
					fmt.Fprintf(env.Stdout, "      %s\n", read.Note)
				}
				for _, file := range read.Files {
					fmt.Fprintf(env.Stdout, "      %s (%d bytes)\n", file.Key, file.Size)
				}
				if read.Note == "" && len(read.Files) == 0 {
					fmt.Fprintln(env.Stdout, "      no file")
				}
			}
		}
	}
	return nil
}

func short(fingerprint string) string {
	if len(fingerprint) > 12 {
		return fingerprint[:12]
	}
	return fingerprint
}

func joinErrors(errs []error) error {
	messages := make([]string, 0, len(errs))
	for _, err := range errs {
		messages = append(messages, err.Error())
	}
	slices.Sort(messages)
	return fmt.Errorf("%s", strings.Join(slices.Compact(messages), "\n"))
}
