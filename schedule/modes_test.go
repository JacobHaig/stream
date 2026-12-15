package schedule_test

import (
	"context"
	"fmt"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/uhstray-io/stream/freshness"
	"github.com/uhstray-io/stream/observe"
	"github.com/uhstray-io/stream/schedule"
	"github.com/uhstray-io/stream/table"
)

// perPage reads the rows of the per_page table as "page=n" lines, sorted,
// so two runs can be compared.
func perPage(t *testing.T, storage string) []string {
	t.Helper()
	schema, _, rows, _, err := table.RowPreview(t.Context(), filepath.Join(storage, "per_page"), 1000)
	if err != nil {
		t.Fatalf("read per_page: %v", err)
	}
	page, okPage := schema.Index("page")
	count, okCount := schema.Index("n")
	if !okPage || !okCount {
		t.Fatalf("per_page has no page or n column: %v", schema.Names())
	}
	var out []string
	for value, weight := range rows.Rows() {
		if weight <= 0 {
			continue
		}
		out = append(out, fmt.Sprintf("%v=%v", value.Get(page), value.Get(count)))
	}
	slices.Sort(out)
	return out
}

// countUpdates returns how many updates of a pipeline have finished.
func countUpdates(runner *harness, name string) int { return len(runner.updates(name)) }

// runMode feeds three files through ingest, one commit at a time, and
// lets analytics follow with the freshness mode under test. It returns
// the contents of per_page and how many updates analytics took.
func runMode(t *testing.T, declaration freshness.Declaration) (rows []string, analyticsUpdates int) {
	t.Helper()
	lake := newLake(t)
	var svc *schedule.Service
	runner := start(t, lake, func(ctx context.Context, service *schedule.Service) {
		svc = service
		mustAdd(t, ctx, service, lake.ingest(), schedule.Every(20*time.Millisecond))
		mustAdd(t, ctx, service, lake.analytics(), schedule.Manual(), schedule.Freshness(declaration))
	})
	runner.waitUpdate("ingest", func(update *observe.Update) bool { return update.State == observe.UpdateCompleted }, "the first ingest update")
	waitFor(t, "the first analytics update", func() bool { return countUpdates(runner, "analytics") > 0 })
	committed := countUpdates(runner, "ingest")
	before := countUpdates(runner, "analytics")

	for i := 0; i < 3; i++ {
		lake.drop(t, 4)
		want := committed + 1
		waitFor(t, fmt.Sprintf("ingest commit %d", want), func() bool { return countUpdates(runner, "ingest") >= want })
		committed = countUpdates(runner, "ingest")
	}

	if declaration.Mode == freshness.ModeDeferred {
		// A deferred table is not woken by an upstream commit: it waits
		// for its own interval, which is an hour here, so nothing ran.
		if got := countUpdates(runner, "analytics"); got != before {
			t.Fatalf("deferred mode must not follow upstream commits: %d updates became %d", before, got)
		}
		if err := svc.RunNow("analytics"); err != nil {
			t.Fatal(err)
		}
		waitFor(t, "the deferred catch-up update", func() bool { return countUpdates(runner, "analytics") > before })
	}
	// Both modes end with every change applied.
	waitFor(t, "analytics to catch up", func() bool {
		last := runner.updates("analytics")
		return len(last) > before && last[len(last)-1].State == observe.UpdateCompleted
	})
	waitFor(t, "per_page to hold every file", func() bool { return len(perPage(t, lake.storage)) == 3 })
	return perPage(t, lake.storage), countUpdates(runner, "analytics")
}

// TestDeferredMatchesEager is the success criterion of issue 3 section 8:
// deferred mode batches the upstream changes and produces what eager mode
// would have produced for the same input, in fewer updates.
func TestDeferredMatchesEager(t *testing.T) {
	eagerRows, eagerUpdates := runMode(t, freshness.Declaration{Mode: freshness.ModeEager})
	deferredRows, deferredUpdates := runMode(t, freshness.Declaration{Mode: freshness.ModeDeferred, Every: time.Hour})

	if !slices.Equal(eagerRows, deferredRows) {
		t.Fatalf("deferred output %v differs from eager output %v", deferredRows, eagerRows)
	}
	if len(eagerRows) == 0 {
		t.Fatal("neither mode produced any rows: the test proves nothing")
	}
	if deferredUpdates > eagerUpdates {
		t.Fatalf("deferred mode took %d updates, eager %d: batching must not cost more", deferredUpdates, eagerUpdates)
	}
}

// TestEagerFollowsUpstreamWithNoTriggerFromTheUser is the eager criterion
// of issue 3 section 8: the pipeline is declared manual, and every
// upstream commit still updates it, because the mode does the triggering.
func TestEagerFollowsUpstreamWithNoTriggerFromTheUser(t *testing.T) {
	lake := newLake(t)
	runner := start(t, lake, func(ctx context.Context, service *schedule.Service) {
		mustAdd(t, ctx, service, lake.ingest(), schedule.Every(20*time.Millisecond))
		mustAdd(t, ctx, service, lake.analytics(), schedule.Manual(), schedule.Freshness(freshness.Declaration{Mode: freshness.ModeEager}))
	})
	runner.waitUpdate("ingest", func(update *observe.Update) bool { return update.State == observe.UpdateCompleted }, "the first ingest update")
	waitFor(t, "the first analytics update", func() bool { return countUpdates(runner, "analytics") > 0 })
	before := countUpdates(runner, "analytics")
	lake.drop(t, 4)
	waitFor(t, "analytics to follow the upstream commit", func() bool { return countUpdates(runner, "analytics") > before })
	if trigger, known := runner.svc.Trigger("analytics"); !known || trigger.Kind() != "on_arrival" {
		t.Fatalf("eager mode must take the triggering over, got %v", trigger)
	}
}

// TestNoDeclarationKeepsTheTriggerAndTheWakeUps proves that a pipeline
// which declares nothing behaves exactly as before: its trigger is the
// one it was given, and upstream commits still wake it.
func TestNoDeclarationKeepsTheTriggerAndTheWakeUps(t *testing.T) {
	lake := newLake(t)
	runner := start(t, lake, func(ctx context.Context, service *schedule.Service) {
		mustAdd(t, ctx, service, lake.ingest(), schedule.Every(20*time.Millisecond))
		mustAdd(t, ctx, service, lake.analytics(), schedule.Manual())
	})
	runner.waitUpdate("ingest", func(update *observe.Update) bool { return update.State == observe.UpdateCompleted }, "the first ingest update")
	if trigger, known := runner.svc.Trigger("analytics"); !known || trigger.Kind() != "manual" {
		t.Fatalf("a pipeline with no declaration keeps its trigger, got %v", trigger)
	}
	before := countUpdates(runner, "analytics")
	lake.drop(t, 4)
	waitFor(t, "analytics to be woken by its upstream", func() bool { return countUpdates(runner, "analytics") > before })
	for _, pipeline := range runner.svc.Pipelines() {
		if len(pipeline.Freshness) != 0 {
			t.Fatalf("pipeline %s reports freshness without a declaration: %v", pipeline.Name, pipeline.Freshness)
		}
	}
}

// runBounded feeds three files through ingest and lets analytics follow on
// its own short interval, with the declaration under test. It returns the
// contents of per_page.
func runBounded(t *testing.T, declaration freshness.Declaration) []string {
	t.Helper()
	lake := newLake(t)
	runner := start(t, lake, func(ctx context.Context, service *schedule.Service) {
		mustAdd(t, ctx, service, lake.ingest(), schedule.Every(20*time.Millisecond))
		mustAdd(t, ctx, service, lake.analytics(), schedule.Every(20*time.Millisecond), schedule.Freshness(declaration))
	})
	runner.waitUpdate("ingest", func(update *observe.Update) bool { return update.State == observe.UpdateCompleted }, "the first ingest update")
	waitFor(t, "the first analytics update", func() bool { return countUpdates(runner, "analytics") > 0 })
	for i := 0; i < 3; i++ {
		lake.drop(t, 4)
	}
	waitFor(t, "per_page to hold every file", func() bool { return perPageRows(lake.storage) == 3 })
	return perPage(t, lake.storage)
}

// perPageRows counts the rows of per_page, and returns 0 while the table
// is not there yet or cannot be read.
func perPageRows(storage string) int {
	schema, _, rows, _, err := table.RowPreview(context.Background(), filepath.Join(storage, "per_page"), 1000)
	if err != nil {
		return 0
	}
	if _, has := schema.Index("page"); !has {
		return 0
	}
	count := 0
	for _, weight := range rows.Rows() {
		if weight > 0 {
			count++
		}
	}
	return count
}

// TestABoundAloneDoesNotChangeTheOutput is the criterion of issue 7
// section 5 that a declared bound changes only when updates run, never
// what they commit: the same pipeline run with a bound and without it
// produces the same table.
func TestABoundAloneDoesNotChangeTheOutput(t *testing.T) {
	plain := runBounded(t, freshness.Declaration{})
	bounded := runBounded(t, freshness.Declaration{ErrorAfter: time.Hour})
	if len(plain) == 0 {
		t.Fatal("the run with no bound produced no rows: the test proves nothing")
	}
	if !slices.Equal(plain, bounded) {
		t.Fatalf("a declared bound changed the output: %v became %v", plain, bounded)
	}
}
