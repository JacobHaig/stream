package e2e

import (
	"maps"
	"slices"
	"testing"

	"github.com/uhstray-io/stream/engine"
	"github.com/uhstray-io/stream/internal/scenario/sales"
	"github.com/uhstray-io/stream/table"
)

// These tests run the three pipelines of internal/scenario/sales (ingest,
// analytics, audit) on a local folder and on a fake S3 server.

// TestSalesTwoBatches writes the first batch of files and runs the
// pipelines, then writes the second batch and runs them again. After each
// run every table must equal the expected rows.
func TestSalesTwoBatches(t *testing.T) {
	forEachBackend(t, func(t *testing.T, root string) {
		loc := sales.LocationsUnder(root)

		// 1. First batch.
		writeSalesFiles(t, loc, sales.FirstBatch)
		statuses := runSales(t, loc)
		checkSalesTables(t, loc, salesAfterFirstBatch)

		// The engine found the dependency analytics -> ingest by itself,
		// from the tables that analytics reads. audit depends on nothing.
		checkUpstreams(t, statuses, "ingest", nil)
		checkUpstreams(t, statuses, "analytics", []string{"ingest"})
		checkUpstreams(t, statuses, "audit", nil)

		// The rule on orders passed 4 orders and dropped order 105.
		checkRule(t, statuses["ingest"], "orders", 4, 1)

		// 2. Second batch. The rule passed order 106 and dropped 107.
		writeSalesFiles(t, loc, sales.SecondBatch)
		statuses = runSales(t, loc)
		checkSalesTables(t, loc, salesAfterBothBatches)
		checkRule(t, statuses["ingest"], "orders", 1, 1)
	})
}

// TestSalesIncrementalRun checks that the second run does only new work.
func TestSalesIncrementalRun(t *testing.T) {
	forEachBackend(t, func(t *testing.T, root string) {
		loc := sales.LocationsUnder(root)

		// 1. First batch; remember the orders tables.
		writeSalesFiles(t, loc, sales.FirstBatch)
		runSales(t, loc)
		ordersBefore := tableRows(t, loc.Table("ingest", "orders"))
		largeBefore := tableRows(t, loc.Table("audit", "large_orders"))

		// 2. Second batch.
		writeSalesFiles(t, loc, sales.SecondBatch)
		statuses := runSales(t, loc)

		// 3. Each pipeline needed exactly one epoch for the new files.
		for name, s := range statuses {
			if s.Epochs != 1 {
				t.Errorf("pipeline %s: %d epochs in the second run, want 1", name, s.Epochs)
			}
		}

		// 4. The sources read only the new files.
		checkFiles(t, filesReadInLastEpoch(t, loc.Checkpoints, "ingest", "order_files"), "batch-2.jsonl")
		checkFiles(t, filesReadInLastEpoch(t, loc.Checkpoints, "ingest", "customer_files"), "batch-2.csv")
		checkFiles(t, filesReadInLastEpoch(t, loc.Checkpoints, "audit", "order_files"), "batch-2.jsonl")

		// 5. The append-only tables kept their old rows and gained only
		//    order 106.
		wantNew := lines("order_id=106 customer_id=3 amount=150")
		if added, kept := newRows(ordersBefore, tableRows(t, loc.Table("ingest", "orders"))); !kept || !slices.Equal(added, wantNew) {
			t.Errorf("ingest.orders: kept old rows %v, new rows %v; want true, %v", kept, added, wantNew)
		}
		if added, kept := newRows(largeBefore, tableRows(t, loc.Table("audit", "large_orders"))); !kept || !slices.Equal(added, wantNew) {
			t.Errorf("audit.large_orders: kept old rows %v, new rows %v; want true, %v", kept, added, wantNew)
		}

		// 6. The result equals a run over all files at once
		//    (TestSalesFromScratch checks the same expected rows).
		checkSalesTables(t, loc, salesAfterBothBatches)
	})
}

// TestSalesFromScratch writes both batches before the first run. The tables
// must equal the ones of two separate runs.
func TestSalesFromScratch(t *testing.T) {
	forEachBackend(t, func(t *testing.T, root string) {
		loc := sales.LocationsUnder(root)
		writeSalesFiles(t, loc, sales.FirstBatch)
		writeSalesFiles(t, loc, sales.SecondBatch)
		runSales(t, loc)
		checkSalesTables(t, loc, salesAfterBothBatches)
	})
}

// TestSalesRestart runs a new engine over the same checkpoints with no new
// files. It must process nothing and change nothing: no output is written
// twice.
func TestSalesRestart(t *testing.T) {
	forEachBackend(t, func(t *testing.T, root string) {
		loc := sales.LocationsUnder(root)

		// 1. Process both batches.
		writeSalesFiles(t, loc, sales.FirstBatch)
		runSales(t, loc)
		writeSalesFiles(t, loc, sales.SecondBatch)
		first := runSales(t, loc)
		versionsBefore := salesVersions(t, loc)

		// 2. Restart: a new engine, the same checkpoints, no new files.
		again := runSales(t, loc)

		// 3. No epochs, no rows, and the same last epoch as before.
		for name, s := range again {
			if s.Epochs != 0 || s.Rows != 0 {
				t.Errorf("pipeline %s after restart: %d epochs and %d rows, want 0 and 0", name, s.Epochs, s.Rows)
			}
			if s.LastEpoch != first[name].LastEpoch {
				t.Errorf("pipeline %s after restart: last epoch %d, want %d", name, s.LastEpoch, first[name].LastEpoch)
			}
		}

		// 4. No table got a new version, and the contents are unchanged.
		if versionsAfter := salesVersions(t, loc); !maps.Equal(versionsAfter, versionsBefore) {
			t.Errorf("table versions changed on restart:\n got: %v\nwant: %v", versionsAfter, versionsBefore)
		}
		checkSalesTables(t, loc, salesAfterBothBatches)
	})
}

// TestSalesFullRefresh processes both batches, then runs every pipeline
// again with engine.FullRefresh: the checkpoints and tables are deleted and
// every file is read again. The tables must come out the same.
func TestSalesFullRefresh(t *testing.T) {
	forEachBackend(t, func(t *testing.T, root string) {
		loc := sales.LocationsUnder(root)

		// 1. Process both batches in two runs.
		writeSalesFiles(t, loc, sales.FirstBatch)
		runSales(t, loc)
		writeSalesFiles(t, loc, sales.SecondBatch)
		before := runSales(t, loc)

		// 2. Full refresh of all three pipelines. Every file is read again,
		//    and the epochs come after the old ones (epoch numbers are not
		//    reused).
		statuses := runSales(t, loc, engine.FullRefresh())
		for name, s := range statuses {
			if s.Epochs == 0 {
				t.Errorf("pipeline %s: no epochs in the full refresh", name)
			}
			if s.LastEpoch <= before[name].LastEpoch {
				t.Errorf("pipeline %s: last epoch %d after the full refresh, want more than %d", name, s.LastEpoch, before[name].LastEpoch)
			}
		}
		checkRule(t, statuses["ingest"], "orders", 5, 2)

		// 3. Same tables as before.
		checkSalesTables(t, loc, salesAfterBothBatches)
	})
}

// writeSalesFiles drops files into the landing area.
func writeSalesFiles(t *testing.T, loc sales.Locations, files []sales.File) {
	t.Helper()
	must(t, sales.WriteFiles(t.Context(), loc.Landing, files))
}

// runSales runs the three pipelines with a new engine, as a new process
// would, and returns the status of each pipeline by name. Every pipeline
// must complete.
func runSales(t *testing.T, loc sales.Locations, opts ...engine.PipelineOption) map[string]engine.Status {
	t.Helper()
	e, err := sales.NewEngine(loc, testLogger(t), opts...)
	must(t, err)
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

// checkSalesTables compares all nine tables with want.
func checkSalesTables(t *testing.T, loc sales.Locations, want salesTables) {
	t.Helper()
	for _, name := range sales.Tables {
		checkRows(t, name.String(), loc.Table(name.Pipeline, name.Table), want[name.String()])
	}
}

// salesVersions returns the latest version of every table.
func salesVersions(t *testing.T, loc sales.Locations) map[string]int64 {
	t.Helper()
	versions := map[string]int64{}
	for _, name := range sales.Tables {
		v, err := table.LatestVersion(t.Context(), loc.Table(name.Pipeline, name.Table))
		must(t, err)
		versions[name.String()] = v
	}
	return versions
}

// checkUpstreams checks the pipelines that a pipeline waited for.
func checkUpstreams(t *testing.T, statuses map[string]engine.Status, pipeline string, want []string) {
	t.Helper()
	if got := statuses[pipeline].Upstreams; !slices.Equal(got, want) {
		t.Errorf("pipeline %s: upstreams %v, want %v", pipeline, got, want)
	}
}

// checkFiles checks the files a source read.
func checkFiles(t *testing.T, got []string, want ...string) {
	t.Helper()
	if !slices.Equal(got, want) {
		t.Errorf("files read: %v, want %v", got, want)
	}
}
