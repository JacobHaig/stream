package engine

import (
	"maps"
	"slices"
	"testing"

	"github.com/uhstray-io/stream/table"
	"github.com/uhstray-io/stream/typed"
	"github.com/uhstray-io/stream/typed/typedtest"
)

// eagerPolicy maintains after every epoch, with thresholds a test table
// crosses in a handful of rounds.
func eagerPolicy() table.Policy {
	return table.Policy{
		Enabled:                   true,
		TargetFileSize:            1 << 20,
		MinSmallFiles:             3,
		MinSmallFileRatio:         0.5,
		MaxEntriesSinceCheckpoint: 3,
		MaxLogEntries:             4,
		MinDeadByteRatio:          0.3,
		ShortRetentionAllowed:     true,
		MinInterval:               0,
	}
}

// ordersOnly is a one-table pipeline, so a test can watch exactly one
// table's maintenance.
func ordersOnly(storage string, orders *typedtest.Source[Order]) *typed.Pipeline {
	pipeline := typed.NewPipeline("orders_only", typed.Storage(storage))
	pipeline.StreamingTable("orders", pipeline.Read(orders))
	return pipeline
}

// runRounds feeds n rounds of orders, one engine run each.
func runRounds(t *testing.T, storage string, ckpt string, rounds int, opts ...Option) []Event {
	t.Helper()
	source := typedtest.NewSource[Order]("orders")
	var events []Event
	collect := OnEvent(func(one Event) { events = append(events, one) })
	for round := range rounds {
		source.Insert(orderBatch(int64(round)*5, 5)...)
		engine := New(testOpts(ckpt, append(opts, collect)...)...)
		if err := engine.Add(ordersOnly(storage, source), Triggered()); err != nil {
			t.Fatal(err)
		}
		if err := engine.Run(t.Context()); err != nil {
			t.Fatalf("round %d: %v", round, err)
		}
	}
	return events
}

func maintenanceEvents(events []Event) []Event {
	var out []Event
	for _, one := range events {
		if one.Type == EventTableMaintenance {
			out = append(out, one)
		}
	}
	return out
}

// With no policy the engine leaves the tables alone: every commit's file
// stays live and the log keeps every entry.
func TestManagedTablesAreOffByDefault(t *testing.T) {
	storage, ckpt := memURL("lake"), memURL("ckpt")
	events := runRounds(t, storage, ckpt, 6)
	if got := maintenanceEvents(events); len(got) != 0 {
		t.Fatalf("maintenance ran without being asked for: %v", got)
	}
	stats, err := table.Measure(t.Context(), loc(storage, "orders"), 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	if stats.LiveFiles != 6 || stats.EntriesSinceCheckpoint != 6 {
		t.Fatalf("stats without a policy = %+v, want 6 live files and no checkpoint", stats)
	}
}

// With a policy the engine packs the files, checkpoints the log, cleans it
// and frees what it replaced, and the table still holds what the pipeline
// wrote.
func TestManagedTablesMaintainThemselves(t *testing.T) {
	storage, ckpt := memURL("lake"), memURL("ckpt")
	events := runRounds(t, storage, ckpt, 8, ManagedTables(eagerPolicy()))
	location := loc(storage, "orders")

	var orders []Order
	for round := range 8 {
		orders = append(orders, orderBatch(int64(round)*5, 5)...)
	}
	want := map[Order]int64{}
	for _, order := range orders {
		want[order]++
	}
	equalMaps(t, "orders after managed maintenance", contents[Order](t, location), want)

	stats, err := table.Measure(t.Context(), location, 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	if stats.LiveFiles >= 8 {
		t.Fatalf("live files = %d after 8 epochs, want fewer: the files were not packed", stats.LiveFiles)
	}
	if stats.EntriesSinceCheckpoint > 3 {
		t.Fatalf("log entries since the checkpoint = %d, want at most 3", stats.EntriesSinceCheckpoint)
	}

	// Every action shows in the event log, with what it decided from.
	ran := map[string]bool{}
	for _, one := range maintenanceEvents(events) {
		if one.Table != "orders" {
			t.Fatalf("maintenance event for table %q", one.Table)
		}
		if one.Error != "" {
			t.Fatalf("maintenance failed: %s", one.Error)
		}
		if one.Measured == nil {
			t.Fatalf("maintenance event has no measurement: %+v", one)
		}
		if one.Message == "" {
			t.Fatalf("maintenance event has no message: %+v", one)
		}
		for _, action := range one.Maintenance {
			ran[action.Action] = true
		}
	}
	for _, action := range []table.Action{table.ActionOptimize, table.ActionCheckpoint, table.ActionCleanLog} {
		if !ran[string(action)] {
			t.Fatalf("the engine never ran %s; it ran %v", action, slices.Sorted(maps.Keys(ran)))
		}
	}
}

// One table's policy can differ from the engine's, including being off.
func TestManageTableOverridesTheEnginePolicy(t *testing.T) {
	storage, ckpt := memURL("lake"), memURL("ckpt")
	source := typedtest.NewSource[Order]("orders")
	var events []Event
	for round := range 8 {
		source.Insert(orderBatch(int64(round)*5, 5)...)
		engine := New(testOpts(ckpt, ManagedTables(eagerPolicy()),
			OnEvent(func(one Event) { events = append(events, one) }))...)
		if err := engine.Add(ordersOnly(storage, source), Triggered(), ManageTable("orders", table.Policy{})); err != nil {
			t.Fatal(err)
		}
		if err := engine.Run(t.Context()); err != nil {
			t.Fatalf("round %d: %v", round, err)
		}
	}
	if got := maintenanceEvents(events); len(got) != 0 {
		t.Fatalf("a table whose policy is off was maintained: %v", got)
	}
	stats, err := table.Measure(t.Context(), loc(storage, "orders"), 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	if stats.LiveFiles != 8 {
		t.Fatalf("live files = %d, want 8: the table should have been left alone", stats.LiveFiles)
	}
}

// Maintenance does not get in the way of a pipeline that keeps committing:
// a continuous run over many epochs still ends at the right contents, and
// the epochs stay in order.
func TestMaintenanceDoesNotDisturbCommits(t *testing.T) {
	storage, ckpt := memURL("lake"), memURL("ckpt")
	source := typedtest.NewSource[Order]("orders")
	var events []Event
	for round := range 20 {
		source.Insert(orderBatch(int64(round)*3, 3)...)
		engine := New(testOpts(ckpt, ManagedTables(eagerPolicy()),
			OnEvent(func(one Event) { events = append(events, one) }))...)
		if err := engine.Add(ordersOnly(storage, source), Triggered()); err != nil {
			t.Fatal(err)
		}
		if err := engine.Run(t.Context()); err != nil {
			t.Fatalf("round %d: %v", round, err)
		}
	}
	want := map[Order]int64{}
	for round := range 20 {
		for _, order := range orderBatch(int64(round)*3, 3) {
			want[order]++
		}
	}
	equalMaps(t, "orders after 20 maintained epochs", contents[Order](t, loc(storage, "orders")), want)

	// Every epoch committed, in order, with no gap and no repeat.
	var epochs []uint64
	for _, one := range events {
		if one.Type == EventEpochCommitted {
			epochs = append(epochs, one.Epoch)
		}
	}
	if len(epochs) != 20 {
		t.Fatalf("committed epochs = %v, want 20", epochs)
	}
	for i, epoch := range epochs {
		if epoch != uint64(i+1) {
			t.Fatalf("committed epochs = %v, want 1..20 in order", epochs)
		}
	}
}
