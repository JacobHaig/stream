package pageviews

import (
	"fmt"
	"io"
	"slices"
	"strings"
	"text/tabwriter"

	"github.com/uhstray-io/stream/engine"
	"github.com/uhstray-io/stream/examples/internal/tables"
)

// printNewFiles prints the names of the day's files.
func printNewFiles(out io.Writer, files []File) {
	if len(files) == 0 {
		fmt.Fprintln(out, "\nNew files: none")
		return
	}
	names := make([]string, len(files))
	for i, f := range files {
		names[i] = f.Name
	}
	fmt.Fprintf(out, "\nNew files: %s\n", strings.Join(names, ", "))
}

// printSchemaChanges prints the schema_changed events: which columns a
// source or a table gained. The first run reports each initial schema.
// Sources come first, then the tables in the order of Tables.
func printSchemaChanges(out io.Writer, events []engine.Event) {
	fmt.Fprintln(out, "\nSchema changes:")
	var lines []string
	for _, ev := range schemaEvents(events) {
		what := "table " + ev.Table
		if ev.Source != "" {
			what = "source " + ev.Source
		}
		if len(ev.Changes) == 0 {
			lines = append(lines, fmt.Sprintf("%s: %s (%s)", what, ev.Message, ev.Schema))
		}
		for _, change := range ev.Changes {
			lines = append(lines, fmt.Sprintf("%s: %s", what, change))
		}
	}
	if len(lines) == 0 {
		lines = []string{"none"}
	}
	for _, line := range lines {
		fmt.Fprintf(out, "  %s\n", line)
	}
}

// schemaEvents returns the schema_changed events in a fixed order: sources
// by name, then tables in the order of Tables.
func schemaEvents(events []engine.Event) []engine.Event {
	var sources []engine.Event
	byTable := map[string][]engine.Event{}
	for _, ev := range events {
		switch {
		case ev.Type != engine.EventSchemaChanged:
		case ev.Source != "":
			sources = append(sources, ev)
		default:
			byTable[ev.Table] = append(byTable[ev.Table], ev)
		}
	}
	slices.SortStableFunc(sources, func(a, b engine.Event) int { return strings.Compare(a.Source, b.Source) })
	ordered := sources
	for _, name := range Tables {
		ordered = append(ordered, byTable[name]...)
	}
	return ordered
}

// printDecisions prints what the engine decided for each table when the
// pipeline started, and why.
func printDecisions(out io.Writer, status engine.Status) {
	fmt.Fprintln(out, "\nDecisions (what the engine did with each table, and why):")
	tw := tabwriter.NewWriter(out, 0, 0, 2, ' ', 0)
	for _, name := range Tables {
		t := tableStatus(status, name)
		fmt.Fprintf(tw, "  %s\t%s\t%s\n", name, t.Decision, t.Reason)
	}
	tw.Flush()
}

// printRules prints the pass and drop counts of the rules (expectations).
func printRules(out io.Writer, status engine.Status) {
	fmt.Fprintln(out, "\nRules:")
	for _, name := range Tables {
		for _, e := range tableStatus(status, name).Expectations {
			fmt.Fprintf(out, "  %s on %s: %d passed, %d dropped\n", e.Name, name, e.Passed, e.Failed)
		}
	}
}

// printRowChanges prints, for each table, the rows that were added (+) and
// removed (-). For a recomputed table it also says how many rows the
// recompute produced: only the difference with the stored rows was written.
func printRowChanges(out io.Writer, before, after map[string]tables.Snapshot, status engine.Status, events []engine.Event) {
	fmt.Fprintln(out, "\nRows:")
	computed := rowsComputed(events)
	for _, name := range Tables {
		added, removed := tables.Changes(before[name], after[name])
		note := ""
		if tableStatus(status, name).Decision == engine.DecisionRecompute {
			note = fmt.Sprintf(" (recomputed: %d rows, only the difference was written)", computed[name])
		}
		fmt.Fprintf(out, "  %s: %s%s\n", name, summary(len(added), len(removed)), note)
		for _, line := range removed {
			fmt.Fprintf(out, "    - %s\n", line)
		}
		for _, line := range added {
			fmt.Fprintf(out, "    + %s\n", line)
		}
	}
}

// summary says how many rows were added and removed, such as "+2 -1".
func summary(added, removed int) string {
	var parts []string
	if added > 0 {
		parts = append(parts, fmt.Sprintf("+%d", added))
	}
	if removed > 0 {
		parts = append(parts, fmt.Sprintf("-%d", removed))
	}
	if len(parts) == 0 {
		return "no change"
	}
	return strings.Join(parts, " ")
}

// tableStatus returns the engine's status of one table.
func tableStatus(status engine.Status, name string) engine.TableStatus {
	for _, t := range status.Tables {
		if t.Name == name {
			return t
		}
	}
	return engine.TableStatus{Name: name}
}

// rowsComputed returns, for each table of a recompute, the number of rows
// the recompute produced.
func rowsComputed(events []engine.Event) map[string]int {
	rows := map[string]int{}
	for _, ev := range events {
		if ev.Type != engine.EventEpochCommitted {
			continue
		}
		for _, t := range ev.Tables {
			if t.Recomputed {
				rows[t.Name] = t.RowsComputed
			}
		}
	}
	return rows
}
