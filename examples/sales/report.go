package sales

import (
	"context"
	"fmt"
	"io"
	"strings"
	"text/tabwriter"

	"github.com/uhstray-io/stream/engine"
	"github.com/uhstray-io/stream/examples/internal/tables"
)

// TableName names one table of one pipeline.
type TableName struct {
	Pipeline string
	Table    string
}

// String returns "pipeline.table".
func (t TableName) String() string { return t.Pipeline + "." + t.Table }

// Tables lists every table that the three pipelines store, in the order the
// examples print them.
var Tables = []TableName{
	{"ingest", "orders"},
	{"ingest", "customers"},
	{"ingest", "customer_history"},
	{"analytics", "spend_per_customer"},
	{"analytics", "revenue_per_region"},
	{"analytics", "customers_without_orders"},
	{"analytics", "orders_per_region"},
	{"audit", "large_orders"},
	{"audit", "large_orders_per_customer"},
}

// Snapshots is the contents of every table at one moment.
type Snapshots map[TableName]tables.Snapshot

// ReadTables reads the contents of every table.
func ReadTables(ctx context.Context, loc Locations) (Snapshots, error) {
	all := Snapshots{}
	for _, t := range Tables {
		s, err := tables.Read(ctx, loc.Table(t.Pipeline, t.Table))
		if err != nil {
			return nil, fmt.Errorf("read %s: %w", t, err)
		}
		all[t] = s
	}
	return all, nil
}

// PrintTables prints the rows of every table, one line per row.
func PrintTables(out io.Writer, all Snapshots) {
	for _, t := range Tables {
		lines := all[t].Lines()
		fmt.Fprintf(out, "%s (%s)\n", t, plural(len(lines), "row"))
		for _, line := range lines {
			fmt.Fprintf(out, "    %s\n", line)
		}
	}
}

// PrintChanges prints, for every table, the rows that were removed (-) and
// added (+) between before and after. An update is one of each.
func PrintChanges(out io.Writer, before, after Snapshots) {
	for _, t := range Tables {
		added, removed := tables.Changes(before[t], after[t])
		fmt.Fprintf(out, "%s\n", t)
		if len(added) == 0 && len(removed) == 0 {
			fmt.Fprintln(out, "    (no change)")
		}
		for _, line := range removed {
			fmt.Fprintf(out, "    - %s\n", line)
		}
		for _, line := range added {
			fmt.Fprintf(out, "    + %s\n", line)
		}
	}
}

// PrintStatus prints the engine's status of every pipeline as a small table,
// then the pass and drop counts of every rule (expectation).
func PrintStatus(out io.Writer, statuses []engine.Status) {
	tw := tabwriter.NewWriter(out, 0, 0, 2, ' ', 0)
	fmt.Fprintln(tw, "  pipeline\tstate\tepochs\tchanges written\twaited for")
	for _, s := range statuses {
		waitedFor := strings.Join(s.Upstreams, ", ")
		if waitedFor == "" {
			waitedFor = "-"
		}
		fmt.Fprintf(tw, "  %s\t%s\t%d\t%d\t%s\n", s.Pipeline, s.State, s.Epochs, s.Rows, waitedFor)
	}
	tw.Flush()

	for _, s := range statuses {
		for _, t := range s.Tables {
			for _, e := range t.Expectations {
				fmt.Fprintf(out, "  rule %s on %s.%s: %d passed, %d dropped\n",
					e.Name, s.Pipeline, t.Name, e.Passed, e.Failed)
			}
		}
	}
}

// plural returns "1 row" or "2 rows".
func plural(n int, word string) string {
	if n == 1 {
		return fmt.Sprintf("%d %s", n, word)
	}
	return fmt.Sprintf("%d %ss", n, word)
}
