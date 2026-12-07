package e2e

import (
	"encoding/json"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"testing"

	"github.com/uhstray-io/stream/engine"
	"github.com/uhstray-io/stream/examples/sales"
	"github.com/uhstray-io/stream/storage/s3/s3test"
	"github.com/uhstray-io/stream/table"
)

// backend is a place to run the pipelines: it returns fresh locations.
type backend struct {
	name      string
	locations func(t *testing.T) sales.Locations
}

// backends are the stores every scenario runs on.
var backends = []backend{
	{"local", localLocations},
	{"s3", s3Locations},
}

// localLocations puts everything in a new temporary folder.
func localLocations(t *testing.T) sales.Locations {
	return sales.LocationsUnder(t.TempDir())
}

// s3Locations puts everything in a bucket of a new fake S3 server. The
// credentials go through AWS_* environment variables, so tests that use it
// cannot run in parallel.
func s3Locations(t *testing.T) sales.Locations {
	srv := s3test.NewServer(t)
	srv.SetEnv(t)
	return sales.LocationsUnder(srv.URL("lake", "e2e"))
}

// forEachBackend runs scenario once per backend, as subtests.
func forEachBackend(t *testing.T, scenario func(t *testing.T, loc sales.Locations)) {
	for _, b := range backends {
		t.Run(b.name, func(t *testing.T) {
			scenario(t, b.locations(t))
		})
	}
}

// writeFiles drops files into the landing area.
func writeFiles(t *testing.T, loc sales.Locations, files []sales.File) {
	t.Helper()
	if err := sales.WriteFiles(t.Context(), loc.Landing, files); err != nil {
		t.Fatal(err)
	}
}

// runPipelines runs the three pipelines with a new engine, as a new process
// would, and returns the status of each pipeline by name.
func runPipelines(t *testing.T, loc sales.Locations, opts ...engine.PipelineOption) map[string]engine.Status {
	t.Helper()
	logger := slog.New(slog.NewTextHandler(t.Output(), &slog.HandlerOptions{Level: slog.LevelWarn}))
	e, err := sales.NewEngine(loc, logger, opts...)
	if err != nil {
		t.Fatal(err)
	}
	if err := e.Run(t.Context()); err != nil {
		t.Fatalf("engine run: %v", err)
	}
	statuses := map[string]engine.Status{}
	for _, s := range e.Status() {
		if s.State != engine.StateCompleted {
			t.Errorf("pipeline %s: state %s, want %s", s.Pipeline, s.State, engine.StateCompleted)
		}
		statuses[s.Pipeline] = s
	}
	return statuses
}

// tableVersions returns the latest version of every table.
func tableVersions(t *testing.T, loc sales.Locations) sales.Versions {
	t.Helper()
	versions, err := sales.TableVersions(t.Context(), loc)
	if err != nil {
		t.Fatal(err)
	}
	return versions
}

// checkTables compares all nine tables with want.
func checkTables(t *testing.T, loc sales.Locations, want tables) {
	t.Helper()
	checkTable(t, loc, "ingest", "orders", want.orders)
	checkTable(t, loc, "ingest", "customers", want.customers)
	checkTable(t, loc, "ingest", "customer_history", want.customerHistory)
	checkTable(t, loc, "analytics", "spend_per_customer", want.spendPerCustomer)
	checkTable(t, loc, "analytics", "revenue_per_region", want.revenuePerRegion)
	checkTable(t, loc, "analytics", "customers_without_orders", want.customersWithoutOrders)
	checkTable(t, loc, "analytics", "orders_per_region", want.ordersPerRegion)
	checkTable(t, loc, "audit", "large_orders", want.largeOrders)
	checkTable(t, loc, "audit", "large_orders_per_customer", want.largeOrdersPerCustomer)
}

// checkTable compares one table with want. Row order does not matter, but
// the number of copies of each row does.
func checkTable[T comparable](t *testing.T, loc sales.Locations, pipeline, name string, want []T) {
	t.Helper()
	got, err := table.Snapshot[T](t.Context(), loc.Table(pipeline, name))
	if err != nil {
		t.Errorf("%s.%s: %v", pipeline, name, err)
		return
	}
	if !maps.Equal(countRows(got), countRows(want)) {
		t.Errorf("%s.%s:\n got: %s\nwant: %s", pipeline, name, sortedText(got), sortedText(want))
	}
}

// changesSince returns the net change of a table after version since: each
// changed row with its total weight (+ added, - removed).
func changesSince[T comparable](t *testing.T, loc sales.Locations, pipeline, name string, since int64) map[T]int64 {
	t.Helper()
	net := map[T]int64{}
	for cs, err := range table.Changes[T](t.Context(), loc.Table(pipeline, name), since) {
		if err != nil {
			t.Fatalf("%s.%s: %v", pipeline, name, err)
		}
		for _, c := range cs.Delta {
			net[c.Row] += c.Weight
			if net[c.Row] == 0 {
				delete(net, c.Row)
			}
		}
	}
	return net
}

// filesReadInLastEpoch returns the files that the named source of a pipeline
// read in the pipeline's last planned epoch. A files source offset lists
// the files read so far, so the files of one epoch are the ones in
// its "to" offset and not in its "from" offset.
func filesReadInLastEpoch(t *testing.T, loc sales.Locations, pipeline, source string) []string {
	t.Helper()
	events, err := engine.ReadEvents(t.Context(), loc.Checkpoints, pipeline)
	if err != nil {
		t.Fatal(err)
	}
	var last *engine.Event
	for i := range events {
		if events[i].Type == engine.EventEpochPlanned {
			last = &events[i]
		}
	}
	if last == nil {
		t.Fatalf("pipeline %s has no planned epoch", pipeline)
	}
	for _, s := range last.Sources {
		if s.Name != source {
			continue
		}
		before := decodeFileOffset(t, s.From)
		var read []string
		for _, f := range decodeFileOffset(t, s.To) {
			if !slices.Contains(before, f) {
				read = append(read, f)
			}
		}
		return read
	}
	t.Fatalf("pipeline %s: no source %q in epoch %d", pipeline, source, last.Epoch)
	return nil
}

// decodeFileOffset returns the file names in the offset of a files source:
// {"files": [{"key": ..., "size": ..., "etag": ...}, ...]}.
func decodeFileOffset(t *testing.T, offset []byte) []string {
	t.Helper()
	if len(offset) == 0 {
		return nil
	}
	var o struct {
		Files []struct {
			Key string `json:"key"`
		} `json:"files"`
	}
	if err := json.Unmarshal(offset, &o); err != nil {
		t.Fatalf("decode files offset %q: %v", offset, err)
	}
	keys := make([]string, len(o.Files))
	for i, f := range o.Files {
		keys[i] = f.Key
	}
	return keys
}

// countRows counts the copies of each row.
func countRows[T comparable](rows []T) map[T]int {
	counts := map[T]int{}
	for _, r := range rows {
		counts[r]++
	}
	return counts
}

// sortedText prints rows sorted, for error messages.
func sortedText[T any](rows []T) string {
	lines := make([]string, len(rows))
	for i, r := range rows {
		lines[i] = fmt.Sprintf("%+v", r)
	}
	slices.Sort(lines)
	return fmt.Sprint(lines)
}
