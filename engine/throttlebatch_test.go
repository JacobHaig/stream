package engine

import (
	"fmt"
	"maps"
	"slices"
	"testing"

	dyn "github.com/uhstray-io/stream"
	"github.com/uhstray-io/stream/budget"
	"github.com/uhstray-io/stream/format"
	"github.com/uhstray-io/stream/source/files"
	"github.com/uhstray-io/stream/table"
	"github.com/uhstray-io/stream/typed"
)

// A throttled pipeline takes a smaller batch in each epoch. These tests run
// one over each kind of source that can stop short, and compare it with the
// same pipeline without a budget.

// amountRow is a landing record of the typed pipelines in these tests.
type amountRow struct {
	ID     int64 `json:"id"`
	Amount int64 `json:"amount"`
}

// throttledReaders are the pipelines under test. Each reads the landing
// folder of a lake and stores its rows in a table named bronze.
var throttledReaders = []struct {
	name  string
	build func(lake *lake) Pipeline
}{
	{"ReadFiles", func(lake *lake) Pipeline { return bronze(lake) }},
	{"files.Rows", func(lake *lake) Pipeline {
		pipeline := dyn.NewPipeline("ingest", dyn.Storage(lake.storage))
		pipeline.StreamingTable("bronze", pipeline.FromSource(files.Rows("raw", lake.landing, files.JSON)))
		return pipeline
	}},
	{"files.Source", func(lake *lake) Pipeline {
		pipeline := typed.NewPipeline("ingest", typed.Storage(lake.storage))
		pipeline.StreamingTable("bronze", pipeline.Read(files.Source("raw", lake.landing, format.JSONLines[amountRow]())))
		return pipeline
	}},
}

// runThrottled lands the batches one after another, each as files of the
// given numbers of rows, and runs one update after each batch. It returns
// how many rows each epoch read.
func runThrottled(t *testing.T, lake *lake, build func(*lake) Pipeline, batches [][]int, limits ...budget.Limit) []int64 {
	t.Helper()
	engine := New(testOpts(lake.ckpt)...)
	if err := engine.Add(build(lake), Triggered(), Budget(budget.Budget{Limits: limits})); err != nil {
		t.Fatal(err)
	}
	defer engine.Stop(t.Context())
	next := 1
	for _, batch := range batches {
		for _, rows := range batch {
			lake.drop(rowsFile(next, rows)...)
			next += rows
		}
		mustUpdate(t, engine, "ingest", RunOptions{Cause: "manual"})
	}
	return epochRows(t, lake.ckpt, "ingest")
}

// epochRows returns how many rows each committed epoch read, in order.
func epochRows(t *testing.T, ckpt, pipeline string) []int64 {
	t.Helper()
	events, err := ReadEvents(t.Context(), ckpt, pipeline)
	if err != nil {
		t.Fatal(err)
	}
	var read []int64
	for _, event := range events {
		if event.Type != EventEpochCommitted {
			continue
		}
		var rows int64
		for _, source := range event.Sources {
			rows += source.Rows
		}
		read = append(read, rows)
	}
	return read
}

// storedAmounts reads the bronze table of a lake, whichever way it was
// written, as its rows with their weights.
func storedAmounts(t *testing.T, lake *lake) map[string]int64 {
	t.Helper()
	location := loc(lake.storage, "bronze")
	if _, _, err := table.RowSnapshot(t.Context(), location); err == nil {
		return bronzeRows(t, lake.storage)
	}
	batch, err := table.SnapshotBatch[amountRow](t.Context(), location)
	if err != nil {
		t.Fatal(err)
	}
	out := map[string]int64{}
	for _, change := range batch {
		out[fmt.Sprint(change.Row)] += change.Weight
	}
	return out
}

// TestThrottledFileSourceTakesOneFileAnEpoch: under a limit that every
// epoch is over, each epoch after the first reads one whole file, and the
// table ends up as it does without a budget.
func TestThrottledFileSourceTakesOneFileAnEpoch(t *testing.T) {
	batches := [][]int{{2, 2}, {3, 5, 1, 4}}
	always := budget.EpochDurationLimit(1, budget.Throttle) // a nanosecond
	for _, reader := range throttledReaders {
		t.Run(reader.name, func(t *testing.T) {
			throttledLake, plainLake := newLake(t), newLake(t)
			throttled := runThrottled(t, throttledLake, reader.build, batches, always)
			plain := runThrottled(t, plainLake, reader.build, batches)

			if want := []int64{4, 3, 5, 1, 4}; !slices.Equal(throttled, want) {
				t.Errorf("the throttled epochs read %v rows, want %v: one file each after the first epoch", throttled, want)
			}
			if want := []int64{4, 13}; !slices.Equal(plain, want) {
				t.Errorf("the epochs without a budget read %v rows, want %v", plain, want)
			}
			got, want := storedAmounts(t, throttledLake), storedAmounts(t, plainLake)
			if len(want) != 17 || !maps.Equal(got, want) {
				t.Errorf("the throttled table holds %v, want %v", got, want)
			}
		})
	}
}

// TestThrottledFileSourceReturnsToAFullBatch: once an epoch is back under
// the limit, the next one takes everything that waits.
func TestThrottledFileSourceReturnsToAFullBatch(t *testing.T) {
	// The first epoch reads 8 rows and passes the limit. The second is
	// throttled to one file of 3 rows, which is under it, so the third
	// takes the other three files at once.
	batches := [][]int{{8}, {3, 3, 3, 3}}
	for _, reader := range throttledReaders {
		t.Run(reader.name, func(t *testing.T) {
			lake := newLake(t)
			read := runThrottled(t, lake, reader.build, batches, budget.RowsPerEpochLimit(7, budget.Throttle))
			if want := []int64{8, 3, 9}; !slices.Equal(read, want) {
				t.Errorf("the epochs read %v rows, want %v", read, want)
			}
			if stored := storedAmounts(t, lake); len(stored) != 20 {
				t.Errorf("the table holds %d rows, want 20", len(stored))
			}
		})
	}
}

// TestThrottledTypedTableFeedTakesOneVersionAnEpoch: a typed pipeline that
// reads another table is throttled as a dynamic one is.
func TestThrottledTypedTableFeedTakesOneVersionAnEpoch(t *testing.T) {
	run := func(t *testing.T, limits ...budget.Limit) ([]int64, map[string]int64) {
		t.Helper()
		up, down := newLake(t), newLake(t)
		down.storage = memURL("down")
		writer := typed.NewPipeline("up", typed.Storage(up.storage))
		writer.StreamingTable("bronze", writer.Read(files.Source("raw", up.landing, format.JSONLines[amountRow]())))
		reader := typed.NewPipeline("down", typed.Storage(down.storage))
		reader.StreamingTable("bronze", reader.Read(table.Source[amountRow]("feed", loc(up.storage, "bronze"), table.AppendOnly())))
		engine := serving(t, up.ckpt, []Pipeline{writer})
		if err := engine.Add(reader, Triggered(), Budget(budget.Budget{Limits: limits})); err != nil {
			t.Fatal(err)
		}
		for _, versions := range []int{1, 3} {
			for range versions {
				up.drop(rowsFile(up.files*2+1, 2)...)
				mustUpdate(t, engine, "up", RunOptions{Cause: "manual"})
			}
			mustUpdate(t, engine, "down", RunOptions{Cause: "manual"})
		}
		return epochRows(t, up.ckpt, "down"), storedAmounts(t, down)
	}
	throttled, throttledRows := run(t, budget.EpochDurationLimit(1, budget.Throttle))
	plain, plainRows := run(t)
	if want := []int64{2, 2, 2, 2}; !slices.Equal(throttled, want) {
		t.Errorf("the throttled epochs read %v rows, want %v: one version each", throttled, want)
	}
	if want := []int64{2, 6}; !slices.Equal(plain, want) {
		t.Errorf("the epochs without a budget read %v rows, want %v", plain, want)
	}
	if len(plainRows) != 8 || !maps.Equal(throttledRows, plainRows) {
		t.Errorf("the throttled table holds %v, want %v", throttledRows, plainRows)
	}
}
