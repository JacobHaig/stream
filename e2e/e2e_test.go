package e2e

import (
	"maps"
	"slices"
	"testing"

	"github.com/uhstray-io/stream/engine"
	"github.com/uhstray-io/stream/examples/sales"
)

// Every test runs on a local folder and on a fake S3 server.

// TestTwoBatches writes the first batch of files and runs the pipelines, then
// writes the second batch and runs them again. After each run every table
// must equal the expected tables in expected_test.go.
func TestTwoBatches(t *testing.T) {
	forEachBackend(t, func(t *testing.T, loc sales.Locations) {
		// 1. First batch.
		writeFiles(t, loc, sales.FirstBatch)
		statuses := runPipelines(t, loc)
		checkTables(t, loc, afterFirstBatch())

		// The engine found the dependency analytics -> ingest by itself,
		// from the tables that analytics reads. audit depends on nothing.
		checkUpstreams(t, statuses, "ingest", nil)
		checkUpstreams(t, statuses, "analytics", []string{"ingest"})
		checkUpstreams(t, statuses, "audit", nil)

		// The rule on orders passed 4 orders and dropped order 105.
		checkRule(t, statuses, "ingest", "orders", 4, 1)

		// 2. Second batch. The rule passed order 106 and dropped order 107.
		writeFiles(t, loc, sales.SecondBatch)
		statuses = runPipelines(t, loc)
		checkTables(t, loc, afterBothBatches())
		checkRule(t, statuses, "ingest", "orders", 1, 1)
	})
}

// TestIncrementalRun checks that the second run does only new work, and that
// its result equals a run over all files at once.
func TestIncrementalRun(t *testing.T) {
	forEachBackend(t, func(t *testing.T, loc sales.Locations) {
		// 1. First batch, then remember the table versions.
		writeFiles(t, loc, sales.FirstBatch)
		runPipelines(t, loc)
		before := tableVersions(t, loc)

		// 2. Second batch.
		writeFiles(t, loc, sales.SecondBatch)
		statuses := runPipelines(t, loc)

		// 3. Each pipeline needed exactly one epoch for the new files.
		for name, s := range statuses {
			if s.Epochs != 1 {
				t.Errorf("pipeline %s: %d epochs in the second run, want 1", name, s.Epochs)
			}
		}

		// 4. The sources read only the new files.
		checkFiles(t, filesReadInLastEpoch(t, loc, "ingest", "order_files"), []string{"batch-2.jsonl"})
		checkFiles(t, filesReadInLastEpoch(t, loc, "ingest", "customer_files"), []string{"batch-2.csv"})
		checkFiles(t, filesReadInLastEpoch(t, loc, "audit", "order_files"), []string{"batch-2.jsonl"})

		// 5. The tables changed only by the new data: order 106 was added
		//    to orders and large_orders, and nothing else.
		wantNewOrder := map[sales.Order]int64{order106: 1}
		if got := changesSince[sales.Order](t, loc, "ingest", "orders", before[sales.TableName{Pipeline: "ingest", Table: "orders"}]); !maps.Equal(got, wantNewOrder) {
			t.Errorf("ingest.orders changed by %v, want %v", got, wantNewOrder)
		}
		if got := changesSince[sales.Order](t, loc, "audit", "large_orders", before[sales.TableName{Pipeline: "audit", Table: "large_orders"}]); !maps.Equal(got, wantNewOrder) {
			t.Errorf("audit.large_orders changed by %v, want %v", got, wantNewOrder)
		}

		// 6. The result equals the expected tables, which are also the
		//    result of one run over all files (see TestFromScratch).
		checkTables(t, loc, afterBothBatches())
	})
}

// TestFromScratch writes both batches before the first run. The tables must
// equal the ones of two separate runs (TestIncrementalRun).
func TestFromScratch(t *testing.T) {
	forEachBackend(t, func(t *testing.T, loc sales.Locations) {
		writeFiles(t, loc, sales.FirstBatch)
		writeFiles(t, loc, sales.SecondBatch)
		runPipelines(t, loc)
		checkTables(t, loc, afterBothBatches())
	})
}

// TestRestart runs a new engine over the same checkpoints with no new files.
// It must process nothing and change nothing.
func TestRestart(t *testing.T) {
	forEachBackend(t, func(t *testing.T, loc sales.Locations) {
		// 1. Process both batches.
		writeFiles(t, loc, sales.FirstBatch)
		runPipelines(t, loc)
		writeFiles(t, loc, sales.SecondBatch)
		first := runPipelines(t, loc)
		versionsBefore := tableVersions(t, loc)

		// 2. Restart: a new engine, the same checkpoints, no new files.
		again := runPipelines(t, loc)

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
		if versionsAfter := tableVersions(t, loc); !maps.Equal(versionsAfter, versionsBefore) {
			t.Errorf("table versions changed on restart:\n got: %v\nwant: %v", versionsAfter, versionsBefore)
		}
		checkTables(t, loc, afterBothBatches())
	})
}

// TestFullRefresh processes both batches, then runs every pipeline again with
// engine.FullRefresh: the checkpoints and tables are deleted and every file is
// read again. The tables must come out the same.
func TestFullRefresh(t *testing.T) {
	forEachBackend(t, func(t *testing.T, loc sales.Locations) {
		// 1. Process both batches in two runs.
		writeFiles(t, loc, sales.FirstBatch)
		runPipelines(t, loc)
		writeFiles(t, loc, sales.SecondBatch)
		before := runPipelines(t, loc)

		// 2. Full refresh of all three pipelines. It reads every file
		//    again, and its epochs come after the old ones (epoch numbers
		//    are not reused).
		statuses := runPipelines(t, loc, engine.FullRefresh())
		for name, s := range statuses {
			if s.Epochs == 0 {
				t.Errorf("pipeline %s: no epochs in the full refresh", name)
			}
			if s.LastEpoch <= before[name].LastEpoch {
				t.Errorf("pipeline %s: last epoch %d after the full refresh, want more than %d", name, s.LastEpoch, before[name].LastEpoch)
			}
		}
		checkRule(t, statuses, "ingest", "orders", 5, 2)

		// 3. Same tables as before.
		checkTables(t, loc, afterBothBatches())
	})
}

// checkUpstreams checks the pipelines that a pipeline waited for.
func checkUpstreams(t *testing.T, statuses map[string]engine.Status, pipeline string, want []string) {
	t.Helper()
	if got := statuses[pipeline].Upstreams; !slices.Equal(got, want) {
		t.Errorf("pipeline %s: upstreams %v, want %v", pipeline, got, want)
	}
}

// checkRule checks the pass and fail counts of the one expectation of a
// table, as the engine reports them in its status.
func checkRule(t *testing.T, statuses map[string]engine.Status, pipeline, table string, passed, failed int64) {
	t.Helper()
	for _, ts := range statuses[pipeline].Tables {
		if ts.Name != table {
			continue
		}
		if len(ts.Expectations) != 1 {
			t.Fatalf("%s.%s: %d expectations, want 1", pipeline, table, len(ts.Expectations))
		}
		e := ts.Expectations[0]
		if e.Passed != passed || e.Failed != failed {
			t.Errorf("%s.%s rule %s: %d passed, %d failed; want %d and %d", pipeline, table, e.Name, e.Passed, e.Failed, passed, failed)
		}
		return
	}
	t.Errorf("pipeline %s has no table %s in its status", pipeline, table)
}

// checkFiles checks the files a source read.
func checkFiles(t *testing.T, got, want []string) {
	t.Helper()
	if !slices.Equal(got, want) {
		t.Errorf("files read: %v, want %v", got, want)
	}
}
