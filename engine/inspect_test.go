package engine

import (
	"context"
	"errors"
	"fmt"
	"runtime"
	"testing"

	dyn "github.com/uhstray-io/stream"
	"github.com/uhstray-io/stream/typed/typedtest"
)

// TestEpochDetail checks the detail of epoch_committed: the time of each
// step, what each node read, output and keeps as state, and each table's
// commit time and bytes.
func TestEpochDetail(t *testing.T) {
	l := newLake(t)
	l.drop(`{"id":1,"user":"a","amount":10}`, `{"id":2,"user":"b","amount":3}`)
	l.mustRun(medallion(l, ""))
	ev := lastCommit(t, l.ckpt, "shop")

	var names []string
	for _, s := range ev.Stages {
		names = append(names, s.Name)
		if s.DurationUS < 0 || s.DurationMS > ev.DurationMS {
			t.Errorf("stage %+v in an epoch of %d ms", s, ev.DurationMS)
		}
	}
	if want := []string{"plan", "offset_log", "read", "compute", "audit", "write", "checkpoint"}; !equalStrings(names, want) {
		t.Errorf("stages %v, want %v", names, want)
	}

	cp, err := ReadCheckpoint(t.Context(), l.ckpt, "shop")
	if err != nil {
		t.Fatal(err)
	}
	var state int64
	var rowsIn, stateful int
	for _, n := range ev.Nodes {
		state += n.StateBytes
		rowsIn += n.RowsIn
		if n.StateBytes > 0 {
			stateful++
		}
		if n.DurationMS > n.DurationUS {
			t.Errorf("node %s: %d ms but %d us", n.Label, n.DurationMS, n.DurationUS)
		}
	}
	if stateful == 0 || state != cp.StateBytes || len(cp.Nodes) != stateful {
		t.Errorf("nodes keep %d bytes in %d nodes; the checkpoint has %d bytes in %d nodes", state, stateful, cp.StateBytes, len(cp.Nodes))
	}
	if rowsIn == 0 {
		t.Errorf("no node reports rows in: %+v", ev.Nodes)
	}
	for _, te := range ev.Tables {
		if te.Committed && te.BytesWritten <= 0 {
			t.Errorf("table %s committed and wrote %d bytes", te.Name, te.BytesWritten)
		}
		if te.DurationMS < 0 || te.DurationMS > ev.DurationMS {
			t.Errorf("table %s: commit took %d ms in an epoch of %d ms", te.Name, te.DurationMS, ev.DurationMS)
		}
	}
}

// TestMeasureAllocations: without the option an epoch reports no
// allocations, with it every step and the operators that ran report what
// they allocated, and the steps together are no more than the epoch.
//
// The epoch is thousands of rows because the runtime's counters move a
// span at a time: a two-row epoch can allocate and still report 0.
func TestMeasureAllocations(t *testing.T) {
	rows := make([]string, 20_000)
	for i := range rows {
		rows[i] = fmt.Sprintf(`{"id":%d,"user":"u%d","amount":%d}`, i+1, i%97, i%11)
	}
	off := newLake(t)
	off.drop(rows...)
	off.mustRun(medallion(off, ""))
	for _, stage := range lastCommit(t, off.ckpt, "shop").Stages {
		if stage.AllocBytes != 0 || stage.AllocObjects != 0 {
			t.Errorf("without the option, step %s reports %d bytes in %d objects", stage.Name, stage.AllocBytes, stage.AllocObjects)
		}
	}

	lake := newLake(t)
	lake.drop(rows...)
	lake.mustRun(medallion(lake, ""), MeasureAllocations())
	commit := lastCommit(t, lake.ckpt, "shop")
	var stageBytes, stageObjects uint64
	for _, stage := range commit.Stages {
		stageBytes += stage.AllocBytes
		stageObjects += stage.AllocObjects
	}
	// 20,000 rows cannot pass through the engine in under a megabyte.
	if stageBytes < 1<<20 || stageObjects < 1000 {
		t.Errorf("the steps allocated %d bytes in %d objects for 20,000 rows: %+v", stageBytes, stageObjects, commit.Stages)
	}
	var nodeBytes, nodeObjects uint64
	var measured int
	for _, node := range commit.Nodes {
		nodeBytes += node.AllocBytes
		nodeObjects += node.AllocObjects
		if node.AllocBytes > 0 {
			measured++
		}
	}
	if measured == 0 {
		t.Errorf("no operator reports an allocation: %+v", commit.Nodes)
	}
	// The operators run inside the compute step, so they cannot have
	// allocated more than the steps together.
	if nodeBytes > stageBytes || nodeObjects > stageObjects {
		t.Errorf("operators allocated %d bytes in %d objects, the steps %d bytes in %d objects",
			nodeBytes, nodeObjects, stageBytes, stageObjects)
	}
}

func equalStrings(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

// TestReadCheckpoint reads the checkpoints of a pipeline with no epoch, a
// committed one, and one with an epoch planned but not committed.
func TestReadCheckpoint(t *testing.T) {
	l := newLake(t)
	cp, err := ReadCheckpoint(t.Context(), l.ckpt, "tiers")
	if err != nil || cp.Epoch != 0 || cp.Pending || cp.StateBytes != 0 {
		t.Fatalf("no checkpoints: %+v, %v", cp, err)
	}

	l.drop(`{"id":1,"amount":10}`)
	l.mustRun(tiers(l, ""))
	cp, err = ReadCheckpoint(t.Context(), l.ckpt, "tiers")
	if err != nil {
		t.Fatal(err)
	}
	if cp.Epoch != 1 || cp.Pending || cp.RefreshPending || cp.Committed.IsZero() || len(cp.Ends["raw"]) == 0 {
		t.Errorf("after epoch 1: %+v", cp)
	}

	l.drop(`{"id":2,"amount":3}`)
	crash := withHook(func(_ string, p hookPoint, epoch uint64) error {
		if p == hookAfterOffsets {
			return permanent(errCrash)
		}
		return nil
	})
	if _, err := l.run(tiers(l, ""), crash); !errors.Is(err, errCrash) {
		t.Fatalf("crash run: %v", err)
	}
	cp, err = ReadCheckpoint(t.Context(), l.ckpt, "tiers")
	if err != nil {
		t.Fatal(err)
	}
	if cp.Epoch != 1 || !cp.Pending || cp.PendingEpoch != 2 || cp.PendingRecompute {
		t.Errorf("after a crash in epoch 2: %+v", cp)
	}
	l.mustRun(tiers(l, ""))
	if cp, _ = ReadCheckpoint(t.Context(), l.ckpt, "tiers"); cp.Epoch != 2 || cp.Pending {
		t.Errorf("after the replay: %+v", cp)
	}
}

// originsDef is a pipeline with a kept file table (bronze), a kept AUTO
// CDC table (users), both read by recomputed tables, and a kept table that
// no recomputed table reads (users_ids). where filters silver.
func originsDef(users string, where string) func(*lake) *dyn.Pipeline {
	return func(l *lake) *dyn.Pipeline {
		p := dyn.NewPipeline("origins", dyn.Storage(l.storage))
		p.StreamingTable("bronze", p.ReadFiles("raw", l.landing, dyn.JSON))
		p.StreamingTable("silver", p.ReadTable("bronze").Select("id", "user", "amount").Where(where))
		p.AutoCDC("users", p.ReadFiles("user_files", users, dyn.JSON), dyn.Keys("name"), dyn.SequenceBy("seq"))
		p.MaterializedView("users_ids", p.ReadTable("users").Select("name"))
		p.MaterializedView("per_country", p.ReadTable("silver").Join(p.ReadTable("users"), "user = name").
			GroupBy("country").Agg(dyn.Count().As("n")))
		return p
	}
}

// TestRecomputeNodeOrigins: in a partial recompute, every node has the
// right Origin. A kept table that a recomputed table reads gives its stored
// rows; a kept table's node that did not run at all is skipped; a node
// that ran, even over no rows, has no Origin and reports its duration.
func TestRecomputeNodeOrigins(t *testing.T) {
	l := newLake(t)
	users := memURL("users")
	putFile(t, users, "u1.json", `{"name":"a","country":"fr","seq":1}`+"\n"+`{"name":"b","country":"de","seq":1}`+"\n")
	l.drop(`{"id":1,"user":"a","amount":10}`, `{"id":2,"user":"b","amount":3}`, `{"id":3,"user":"a","amount":4}`)
	l.mustRun(originsDef(users, "amount > 0")(l))

	check := func(when string, want map[string]string) {
		t.Helper()
		ev := lastCommit(t, l.ckpt, "origins")
		if ev.Cause != CauseRecompute {
			t.Fatalf("%s: cause %q, want recompute", when, ev.Cause)
		}
		got := map[string]string{}
		var all []string
		var ranNS int64
		for _, n := range ev.Nodes {
			v := fmt.Sprintf("%d/%s", n.Rows, n.Origin)
			all = append(all, n.Label+"="+v)
			got[n.Label] = v
			switch n.Origin {
			case "":
				// On Windows the clock counts in steps of about 100 ns, so
				// a step over a few rows can take 0 steps. Elsewhere it
				// counts nanoseconds, and a node that ran took some.
				zeroOK := runtime.GOOS == "windows" && n.DurationNS == 0
				if (n.DurationNS <= 0 && !zeroOK) || n.DurationUS != n.DurationNS/1000 {
					t.Errorf("%s: node %s ran but reports %d ns, %d us", when, n.Label, n.DurationNS, n.DurationUS)
				}
				ranNS += n.DurationNS
			case NodeStoredRows, NodeSkipped:
				if n.DurationNS != 0 {
					t.Errorf("%s: node %s did not run but reports %d ns", when, n.Label, n.DurationNS)
				}
			default:
				t.Errorf("%s: node %s has origin %q", when, n.Label, n.Origin)
			}
		}
		for label, v := range want {
			if got[label] != v {
				t.Errorf("%s: node %s = %q, want %q (nodes: %v)", when, label, got[label], v, all)
			}
		}
		if ranNS <= 0 {
			t.Errorf("%s: the nodes that ran report no time together", when)
		}
	}

	// Only silver's edit, no new data: no kept node runs. bronze and
	// users give their stored rows to the recomputed tables; users_ids
	// and the CDC change feed do not run. The sources run, over nothing.
	l.mustRun(originsDef(users, "amount > 3")(l))
	check("edit only", map[string]string{
		"source raw":        "0/",
		"source user_files": "0/",
		"table bronze":      "3/stored_table_rows",
		"table users":       "2/stored_table_rows",
		"table users_ids":   "0/skipped",
		"table silver":      "2/",
	})

	// New page views but no user files: the kept nodes run over the new
	// data; users' source and users_ids run over no rows.
	l.drop(`{"id":4,"user":"c","amount":7}`)
	l.mustRun(originsDef(users, "amount > 4")(l))
	check("edit and new page views", map[string]string{
		"source raw":        "1/",
		"source user_files": "0/",
		"table bronze":      "4/stored_table_rows",
		"table users":       "2/stored_table_rows",
		"table users_ids":   "0/",
	})

	// New data for both kept tables.
	l.drop(`{"id":5,"user":"c","amount":9}`)
	putFile(t, users, "u2.json", `{"name":"c","country":"fr","seq":1}`+"\n")
	l.mustRun(originsDef(users, "amount > 5")(l))
	check("edit and new data", map[string]string{
		"source raw":        "1/",
		"source user_files": "1/",
		"table bronze":      "5/stored_table_rows",
		"table users":       "3/stored_table_rows",
		"table users_ids":   "1/",
	})
	sameAs(t, l, originsDef(users, "amount > 5"), "bronze", "silver", "users", "users_ids", "per_country")
}

// TestFullRefreshDecisions: a full refresh decides full_refresh for every
// table it resets, with the reason, in the Status and in table_decision
// events: the requested pipeline, the downstream pipelines it cascades to,
// and typed pipelines too. The next start decides as usual.
func TestFullRefreshDecisions(t *testing.T) {
	l := newLake(t)
	up, down := upDown(l, memURL("down"))
	l.drop(`{"id":1,"amount":10}`)
	run := func(opts ...PipelineOption) *Engine {
		t.Helper()
		e := New(testOpts(l.ckpt)...)
		e.Add(up, Triggered(), opts...)
		e.Add(down, Triggered())
		if err := e.Run(t.Context()); err != nil {
			t.Fatal(err)
		}
		return e
	}
	run()
	e := run(FullRefresh())
	want := map[string]string{"up": "full refresh requested", "down": "full refresh of upstream up"}
	for pipeline, reason := range want {
		for _, ts := range statusOf(t, e, pipeline).Tables {
			if ts.Decision != DecisionFullRefresh || ts.Reason != reason {
				t.Errorf("%s.%s: %s (%s), want full_refresh (%s)", pipeline, ts.Name, ts.Decision, ts.Reason, reason)
			}
		}
		if !hasEvent(t, l.ckpt, pipeline, func(ev Event) bool {
			return ev.Type == EventTableDecision && ev.Decision == DecisionFullRefresh && ev.Message == reason
		}) {
			t.Errorf("%s: no full_refresh table_decision event", pipeline)
		}
	}
	e = run()
	for _, p := range []string{"up", "down"} {
		for _, ts := range statusOf(t, e, p).Tables {
			if ts.Decision != DecisionUnchanged {
				t.Errorf("after the refresh: %s.%s: %s, want unchanged", p, ts.Name, ts.Decision)
			}
		}
	}

	// RunPipeline with FullRefresh, on a typed pipeline.
	items := typedtest.NewSource[Item]("items")
	items.Insert(Item{SKU: "a", Qty: 1})
	ckpt := memURL("ckpt")
	tp := inventoryPipeline(memURL("inv"), items)
	e = New(testOpts(ckpt)...)
	if err := e.Add(tp, Triggered()); err != nil {
		t.Fatal(err)
	}
	defer e.Stop(context.Background())
	mustUpdate(t, e, "inventory", RunOptions{})
	mustUpdate(t, e, "inventory", RunOptions{FullRefresh: true})
	for _, ts := range statusOf(t, e, "inventory").Tables {
		if ts.Decision != DecisionFullRefresh || ts.Reason != "full refresh requested" {
			t.Errorf("typed %s: %s (%s)", ts.Name, ts.Decision, ts.Reason)
		}
	}
}

// TestRunTimeDecisionBeforeCommit: a schema_grew decided while an epoch
// runs is emitted before that epoch's epoch_committed, so a recorder can
// attach it to the epoch's flows.
func TestRunTimeDecisionBeforeCommit(t *testing.T) {
	l := newLake(t)
	l.drop(`{"id":1,"user":"a","amount":10}`)
	l.mustRun(medallion(l, ""))
	l.drop(`{"id":2,"user":"a","amount":5,"seq":7}`)
	l.mustRun(medallion(l, ""))
	evs, err := ReadEvents(t.Context(), l.ckpt, "shop")
	if err != nil {
		t.Fatal(err)
	}
	grew, committed := -1, -1
	for i, ev := range evs {
		if ev.Epoch != 2 {
			continue
		}
		switch {
		case ev.Type == EventTableDecision && ev.Decision == DecisionSchemaGrew && grew < 0:
			grew = i
		case ev.Type == EventEpochCommitted:
			committed = i
		}
	}
	if grew < 0 || committed < 0 || grew > committed {
		t.Errorf("epoch 2: schema_grew event at %d, epoch_committed at %d: want the decision first", grew, committed)
	}
}
