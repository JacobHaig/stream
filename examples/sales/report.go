package sales

import (
	"context"
	"fmt"
	"io"
	"slices"
	"strings"
	"text/tabwriter"

	"github.com/uhstray-io/stream/engine"
	"github.com/uhstray-io/stream/table"
	"github.com/uhstray-io/stream/zset"
)

// TableName names one table of one pipeline.
type TableName struct {
	Pipeline string
	Table    string
}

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

// Versions is the latest version of each table. Every commit to a table
// makes a new version, so a version marks a point in the table's history.
type Versions map[TableName]int64

// TableVersions returns the latest version of every table.
func TableVersions(ctx context.Context, loc Locations) (Versions, error) {
	versions := Versions{}
	for _, t := range Tables {
		v, err := table.LatestVersion(ctx, loc.Table(t.Pipeline, t.Table))
		if err != nil {
			return nil, err
		}
		versions[t] = v
	}
	return versions, nil
}

// PrintTables prints the current contents of every table.
func PrintTables(ctx context.Context, w io.Writer, loc Locations) error {
	p := &printer{ctx: ctx, w: w, loc: loc}
	printTable(p, "ingest", "orders", describeOrder)
	printTable(p, "ingest", "customers", describeCustomer)
	printTable(p, "ingest", "customer_history", describeVersion)
	printTable(p, "analytics", "spend_per_customer", describeSpend)
	printTable(p, "analytics", "revenue_per_region", describeRevenue)
	printTable(p, "analytics", "customers_without_orders", describeCustomer)
	printTable(p, "analytics", "orders_per_region", describeOrderCount)
	printTable(p, "audit", "large_orders", describeOrder)
	printTable(p, "audit", "large_orders_per_customer", describeLargeOrderCount)
	return p.err
}

// PrintChanges prints, for every table, the rows that were added and removed
// since the versions in since. An update shows as one removed row (the old
// version) and one added row (the new version).
func PrintChanges(ctx context.Context, w io.Writer, loc Locations, since Versions) error {
	p := &printer{ctx: ctx, w: w, loc: loc, since: since}
	printChanges(p, "ingest", "orders", describeOrder)
	printChanges(p, "ingest", "customers", describeCustomer)
	printChanges(p, "ingest", "customer_history", describeVersion)
	printChanges(p, "analytics", "spend_per_customer", describeSpend)
	printChanges(p, "analytics", "revenue_per_region", describeRevenue)
	printChanges(p, "analytics", "customers_without_orders", describeCustomer)
	printChanges(p, "analytics", "orders_per_region", describeOrderCount)
	printChanges(p, "audit", "large_orders", describeOrder)
	printChanges(p, "audit", "large_orders_per_customer", describeLargeOrderCount)
	return p.err
}

// PrintStatus prints the engine's status of every pipeline as a small table,
// then the pass and fail counts of every rule (expectation).
func PrintStatus(w io.Writer, statuses []engine.Status) error {
	tw := tabwriter.NewWriter(w, 0, 0, 2, ' ', 0)
	fmt.Fprintln(tw, "  pipeline\tstate\tepochs\tchanges written\twaited for")
	for _, s := range statuses {
		waitedFor := strings.Join(s.Upstreams, ", ")
		if waitedFor == "" {
			waitedFor = "-"
		}
		fmt.Fprintf(tw, "  %s\t%s\t%d\t%d\t%s\n", s.Pipeline, s.State, s.Epochs, s.Rows, waitedFor)
	}
	if err := tw.Flush(); err != nil {
		return err
	}
	printExpectations(w, statuses)
	return nil
}

// printExpectations prints the pass and fail counts of every expectation,
// for example "ingest.orders amount_is_positive: 4 passed, 1 dropped".
func printExpectations(w io.Writer, statuses []engine.Status) {
	for _, s := range statuses {
		for _, t := range s.Tables {
			for _, e := range t.Expectations {
				fmt.Fprintf(w, "  rule %s on %s.%s: %d passed, %d %s\n",
					e.Name, s.Pipeline, t.Name, e.Passed, e.Failed, failedWord(e.Policy))
			}
		}
	}
}

// failedWord says what happened to the rows that broke a rule.
func failedWord(policy string) string {
	switch policy {
	case "drop":
		return "dropped"
	case "warn":
		return "kept with a warning"
	default:
		return "failed"
	}
}

// printer holds what every print call needs. It also keeps the first error:
// after an error, the remaining print calls do nothing. This keeps the lists
// of calls in PrintTables and PrintChanges short.
type printer struct {
	ctx   context.Context
	w     io.Writer
	loc   Locations
	since Versions // used by printChanges only
	err   error
}

// printTable reads the current rows of one table and prints them, one line
// per row, sorted so that the output is the same on every run.
func printTable[T comparable](p *printer, pipeline, name string, describe func(T) string) {
	if p.err != nil {
		return
	}
	rows, err := table.Snapshot[T](p.ctx, p.loc.Table(pipeline, name))
	if err != nil {
		p.err = fmt.Errorf("read %s.%s: %w", pipeline, name, err)
		return
	}
	lines := make([]string, len(rows))
	for i, row := range rows {
		lines[i] = describe(row)
	}
	slices.Sort(lines)

	fmt.Fprintf(p.w, "%s.%s (%s)\n", pipeline, name, plural(int64(len(rows)), "row"))
	for _, line := range lines {
		fmt.Fprintf(p.w, "    %s\n", line)
	}
}

// printChanges reads the change feed of one table after its version in
// p.since, adds the changes up, and prints what was added (+) and removed (-).
func printChanges[T comparable](p *printer, pipeline, name string, describe func(T) string) {
	if p.err != nil {
		return
	}

	// 1. Collect every change committed after the old version.
	oldVersion := p.since[TableName{pipeline, name}]
	var all zset.Batch[T]
	for changeSet, err := range table.Changes[T](p.ctx, p.loc.Table(pipeline, name), oldVersion) {
		if err != nil {
			p.err = fmt.Errorf("read changes of %s.%s: %w", pipeline, name, err)
			return
		}
		all = append(all, changeSet.Delta...)
	}

	// 2. Add them up. A row that was added and then removed cancels out.
	net := zset.Consolidate(all)

	// 3. Print one line per changed row: "+" for added, "-" for removed.
	fmt.Fprintf(p.w, "%s.%s\n", pipeline, name)
	if len(net) == 0 {
		fmt.Fprintln(p.w, "    (no change)")
		return
	}
	for _, line := range changeLines(net, describe) {
		fmt.Fprintf(p.w, "    %s\n", line)
	}
}

// changeLines turns changes into lines such as "+ order 106: ...". Removed
// rows come first, then added rows; each group is sorted.
func changeLines[T any](changes zset.Batch[T], describe func(T) string) []string {
	var removed, added []string
	for _, c := range changes {
		text := describe(c.Row)
		if c.Weight > 1 || c.Weight < -1 {
			text += fmt.Sprintf(" (x%d)", max(c.Weight, -c.Weight))
		}
		if c.Weight < 0 {
			removed = append(removed, "- "+text)
		} else {
			added = append(added, "+ "+text)
		}
	}
	slices.Sort(removed)
	slices.Sort(added)
	return append(removed, added...)
}

// plural returns "1 order" or "2 orders".
func plural(n int64, word string) string {
	if n == 1 {
		return fmt.Sprintf("%d %s", n, word)
	}
	return fmt.Sprintf("%d %ss", n, word)
}

// --- One "describe" function per row type: how a row is printed. ---

func describeOrder(o Order) string {
	return fmt.Sprintf("order %d: customer %d, amount %d", o.ID, o.CustomerID, o.Amount)
}

func describeCustomer(c Customer) string {
	return fmt.Sprintf("customer %d %s, region %s", c.ID, c.Name, c.Region)
}

func describeVersion(v CustomerVersion) string {
	c := v.Row
	if v.Current {
		return fmt.Sprintf("customer %d %s, region %s: from seq %d, current", c.ID, c.Name, c.Region, v.ValidFrom)
	}
	return fmt.Sprintf("customer %d %s, region %s: from seq %d to seq %d", c.ID, c.Name, c.Region, v.ValidFrom, v.ValidTo)
}

func describeSpend(kv CustomerTotal) string {
	return fmt.Sprintf("customer %d spent %d", kv.Key, kv.Value)
}

func describeRevenue(kv RegionTotal) string {
	return fmt.Sprintf("region %s: revenue %d", kv.Key, kv.Value)
}

func describeOrderCount(kv RegionTotal) string {
	return fmt.Sprintf("region %s: %s", kv.Key, plural(kv.Value, "order"))
}

func describeLargeOrderCount(kv CustomerTotal) string {
	return fmt.Sprintf("customer %d: %s", kv.Key, plural(kv.Value, "large order"))
}
