package plan

import (
	"bytes"
	"context"
	"fmt"
	"math/rand/v2"
	"runtime"
	"slices"
	"testing"

	"github.com/uhstray-io/stream/internal/dataflow"
	"github.com/uhstray-io/stream/row"
	"github.com/uhstray-io/stream/zset"
)

// The keys of a compiled plan share memory (see package dataflow,
// sharedkeys.go). These tests hold what that must not change: the output,
// byte for byte and in order, on any number of cores and across restarts;
// and what it must not cost: a key that stays must not keep the keys that
// passed by with it.

var (
	sharedLeft  = &memSource{name: "left", schema: schema("id string, seq int, v double, w int"), retracting: true}
	sharedRight = &memSource{name: "right", schema: schema("w int, name string, id string"), retracting: true}
	sharedFeed  = &memSource{name: "feed", schema: schema("seq int, id string, v int, gone bool")}
)

// sharedKeyTables returns a table for every operator that builds keys, with
// keys of one column, of several and of expressions.
func sharedKeyTables() []*Table {
	left, right := Scan{Source: sharedLeft, Alias: "x"}, Scan{Source: sharedRight, Alias: "y"}
	sameID := Eq(C("x.id"), C("y.id"))
	join := func(name string, kind JoinKind, cond Expr) *Table {
		return mv(name, Join{Left: left, Right: right, Kind: kind, On: cond})
	}
	feed := func(name string, kind TableKind, except ...string) *Table {
		return &Table{Name: name, Kind: kind, Query: Scan{Source: sharedFeed},
			CDC: &CDC{Keys: []string{"id"}, Sequence: C("seq"), DeleteWhen: C("gone"), Except: except}}
	}
	return []*Table{
		join("inner", InnerJoin, sameID),
		join("inner_two", InnerJoin, And(sameID, Eq(C("y.w"), C("x.w")))),
		join("inner_computed", InnerJoin, Eq(Fn("upper", C("x.id")), Fn("upper", C("y.id")))),
		join("left_outer", LeftJoin, sameID),
		join("right_outer", RightJoin, sameID),
		join("full_outer", FullJoin, sameID),
		join("left_residual", LeftJoin, And(sameID, Lt(C("x.w"), C("y.w")))),
		join("semi", SemiJoin, sameID),
		join("anti", AntiJoin, sameID),
		join("semi_residual", SemiJoin, And(sameID, Lt(C("x.w"), C("y.w")))),
		{Name: "lookup", Kind: StreamingTable, Query: Join{Left: Scan{Source: sharedFeed, Alias: "e"}, Right: right,
			Kind: InnerJoin, Lookup: true, On: Eq(C("e.id"), C("y.id"))}},
		mv("grouped", Aggregate{Input: Scan{Source: sharedLeft}, Keys: []Item{{Expr: C("id")}},
			Aggs: []Agg{{Func: AggCount}, {Func: AggMin, Args: []Expr{C("w")}}}}),
		mv("grouped_computed", Aggregate{Input: Scan{Source: sharedLeft}, Keys: []Item{{Expr: Fn("upper", C("id")), Name: "u"}, {Expr: C("w")}},
			Aggs: []Agg{{Func: AggSum, Args: []Expr{C("w")}}}}),
		feed("current", AutoCDC), feed("current_narrow", AutoCDC, "gone"), feed("history", AutoCDCHistory),
	}
}

// sharedKeyEpochs returns the same random epochs for the same seed: large
// enough that the probes, the index updates and AUTO CDC split their work,
// with retractions, NULL keys, and from the third epoch a column more.
func sharedKeyEpochs(seed uint64, epochs, rows int) []map[string]Batch {
	random := rand.New(rand.NewPCG(seed, 5))
	keyOf := func() row.Value {
		if random.IntN(40) == 0 {
			return row.Null()
		}
		return row.String(fmt.Sprintf("key-%d", random.IntN(rows*2)))
	}
	live := map[string][]row.Row{}
	change := func(name string, make func() row.Row) zset.Batch[row.Row] {
		var changes zset.Batch[row.Row]
		for range rows {
			if held := live[name]; len(held) > 0 && random.IntN(4) == 0 {
				place := random.IntN(len(held))
				changes = append(changes, zset.Change[row.Row]{Row: held[place], Weight: -1})
				held[place] = held[len(held)-1]
				live[name] = held[:len(held)-1]
				continue
			}
			added := make()
			live[name] = append(live[name], added)
			changes = append(changes, zset.Change[row.Row]{Row: added, Weight: 1})
		}
		return changes
	}
	wider := schema("id string, seq int, v double, w int, extra string")
	out := make([]map[string]Batch, epochs)
	for epoch := range out {
		leftSchema := sharedLeft.schema
		if epoch >= 2 {
			leftSchema = wider
		}
		lefts := change("left", func() row.Row {
			values := []row.Value{keyOf(), row.Int(random.Int64N(100)), row.Float(float64(random.IntN(9)) / 2), row.Int(random.Int64N(5))}
			if epoch >= 2 && random.IntN(2) == 0 {
				values = append(values, row.String("more"))
			}
			return row.Make(values...)
		})
		rights := change("right", func() row.Row {
			return row.Make(row.Int(random.Int64N(5)), row.String("name"), keyOf())
		})
		var events zset.Batch[row.Row]
		for range rows {
			events = append(events, zset.Change[row.Row]{Weight: 1, Row: row.Make(
				row.Int(int64(epoch*1000)+random.Int64N(1500)), keyOf(), row.Int(random.Int64N(9)), row.Bool(random.IntN(9) == 0))})
		}
		out[epoch] = map[string]Batch{
			"left": {Schema: leftSchema, Rows: lefts}, "right": {Schema: sharedRight.schema, Rows: rights},
			"feed": {Schema: sharedFeed.schema, Rows: events},
		}
	}
	return out
}

// checkpoints saves and restores the state of a graph as the engine does: a
// full snapshot of each node and then deltas.
type checkpoints map[dataflow.NodeID][][]byte

func (saved checkpoints) save(t *testing.T, graph *dataflow.Graph) {
	t.Helper()
	for _, node := range graph.Nodes() {
		nodeID := node.ID()
		if !node.Stateful() || !graph.Changed(nodeID) {
			continue
		}
		delta := len(saved[nodeID]) > 0 && graph.CanDelta(nodeID)
		var blob bytes.Buffer
		if err := graph.SnapshotNode(nodeID, &blob, delta); err != nil {
			t.Fatal(err)
		}
		if !delta {
			saved[nodeID] = nil
		}
		saved[nodeID] = append(saved[nodeID], blob.Bytes())
		graph.Snapshotted(nodeID)
	}
}

func (saved checkpoints) restore(t *testing.T, graph *dataflow.Graph) {
	t.Helper()
	for nodeID, blobs := range saved {
		if err := graph.RestoreNode(nodeID, graph.Node(nodeID).Label(), blobs[0], blobs[1:]...); err != nil {
			t.Fatal(err)
		}
	}
}

// TestSharedKeysKeepOutputInOrder runs the same epochs on one core without
// a break, and on two cores with a restart from the saved state before
// every epoch. Every table must give the same changes in the same order.
func TestSharedKeysKeepOutputInOrder(t *testing.T) {
	compile := func() *Program {
		return compileT(t, &Pipeline{Name: "shared", Parallelism: 2, Tables: sharedKeyTables()})
	}
	run := func(cores int, restarts bool, epochs []map[string]Batch) []map[string]Batch {
		defer runtime.GOMAXPROCS(runtime.GOMAXPROCS(cores))
		running, saved := newRunner(t, compile()), checkpoints{}
		out := make([]map[string]Batch, len(epochs))
		for epoch, sources := range epochs {
			if restarts && epoch > 0 {
				running.g = compile().NewGraph()
				saved.restore(t, running.g)
			}
			running.mustStep(sources)
			saved.save(t, running.g)
			out[epoch] = map[string]Batch{}
			for name, nodeID := range running.tables {
				out[epoch][name], _ = running.last.Output(nodeID).(Batch)
			}
		}
		return out
	}
	epochs := sharedKeyEpochs(1, 3, 17_000)
	want := run(1, false, epochs)
	got := run(2, true, epochs)
	for epoch := range want {
		for name, batch := range want[epoch] {
			if epoch == 0 && len(batch.Rows) == 0 {
				t.Errorf("table %s: the first epoch gave no rows, so it checks nothing", name)
			}
			if !slices.Equal(got[epoch][name].Rows, batch.Rows) {
				t.Errorf("epoch %d, table %s: %d changes on one core, %d on two cores with restarts, and they differ",
					epoch, name, len(batch.Rows), len(got[epoch][name].Rows))
			}
		}
	}
}

// TestStateDoesNotKeepPassingKeys sends many keys through each operator
// that leave nothing behind, with one key an epoch that stays. What stays
// is small, so what the graph holds must be too. A key that was kept where
// it was built would hold the block of keys around it, 16 KiB an epoch for
// each place that keeps one.
func TestStateDoesNotKeepPassingKeys(t *testing.T) {
	const (
		epochs  = 100
		passing = 700
		ceiling = 512 << 10
	)
	passingKey := func(index int) row.Value { return row.String(fmt.Sprintf("a key that only passes %d", index)) }
	stayingKey := func(index int) row.Value { return row.String(fmt.Sprintf("staying %d", index)) }
	both := func(added row.Row) []zset.Change[row.Row] {
		return []zset.Change[row.Row]{{Row: added, Weight: 1}, {Row: added, Weight: -1}}
	}
	for _, table := range sharedKeyTables() {
		t.Run(table.Name, func(t *testing.T) {
			running := newRunner(t, compileT(t, pipe(table)))
			step := func(sources map[string]Batch) {
				given := map[dataflow.NodeID]any{}
				for name, batch := range sources {
					if nodeID, used := running.sources[name]; used {
						given[nodeID] = batch
					}
				}
				if _, err := running.g.Exec(context.Background(), given); err != nil {
					t.Fatal(err)
				}
				for _, node := range running.g.Nodes() {
					running.g.Snapshotted(node.ID())
				}
			}
			// AUTO CDC never forgets a key, so its passing keys are known
			// from the start, and later events for them are all too old.
			feed := func(sequence int64, key row.Value) zset.Change[row.Row] {
				return zset.Change[row.Row]{Row: row.Make(row.Int(sequence), key, row.Int(1), row.Bool(false)), Weight: 1}
			}
			known := Batch{Schema: sharedFeed.schema}
			for index := range passing {
				known.Rows = append(known.Rows, feed(5, passingKey(index)))
			}
			step(map[string]Batch{"feed": known})

			held := func() int64 {
				runtime.GC()
				runtime.GC()
				var stats runtime.MemStats
				runtime.ReadMemStats(&stats)
				return int64(stats.HeapAlloc)
			}
			before := held()
			for epoch := range epochs {
				left, right := Batch{Schema: sharedLeft.schema}, Batch{Schema: sharedRight.schema}
				events := Batch{Schema: sharedFeed.schema}
				add := func(key row.Value, changes func(row.Row) []zset.Change[row.Row]) {
					left.Rows = append(left.Rows, changes(row.Make(key, row.Int(1), row.Float(1), row.Int(1)))...)
					right.Rows = append(right.Rows, changes(row.Make(row.Int(1), row.String("n"), key))...)
				}
				for index := range passing {
					add(passingKey(index), both)
					events.Rows = append(events.Rows, feed(5, passingKey(index)))
				}
				// Half of the epochs bring a new key, and the others change
				// one that is there, because a map may keep either.
				staying := stayingKey(epoch % (epochs / 2))
				add(staying, func(added row.Row) []zset.Change[row.Row] { return both(added)[:1] })
				events.Rows = append(events.Rows, feed(int64(10+epoch), staying))
				step(map[string]Batch{"left": left, "right": right, "feed": events})
			}
			grown := held() - before
			runtime.KeepAlive(running)
			t.Logf("holds %d KiB more after %d epochs", grown>>10, epochs)
			if grown > ceiling {
				t.Errorf("%d keys that stay hold %d KiB, ceiling %d: they keep the keys that passed", epochs/2, grown>>10, ceiling>>10)
			}
		})
	}
}

// TestDirtyKeysDoNotKeepPassingKeys runs many epochs without a snapshot, so
// that the keys changed since the last one add up. Each epoch changes one
// key more among many rows of a busy key. What is remembered for the next
// snapshot must be those keys, and not the blocks they were built in; and
// the snapshot must still hold every one of them.
func TestDirtyKeysDoNotKeepPassingKeys(t *testing.T) {
	const epochs, busy, ceiling = 100, 1_500, 512 << 10
	keyOf := func(text string) row.Value { return row.String("a key long enough to fill a block " + text) }
	for _, table := range sharedKeyTables() {
		switch table.Name {
		case "grouped", "grouped_computed", "current", "history":
		default:
			continue // a join remembers the rows of every batch, and so its keys
		}
		t.Run(table.Name, func(t *testing.T) {
			program := compileT(t, pipe(table))
			running, saved := newRunner(t, program), checkpoints{}
			_, feeds := running.sources["feed"]
			step := func(sequence int, keys ...row.Value) {
				batch, name := Batch{Schema: sharedLeft.schema}, "left"
				if feeds {
					batch.Schema, name = sharedFeed.schema, "feed"
				}
				for _, key := range keys {
					changed := row.Make(key, row.Int(1), row.Float(1), row.Int(1))
					if feeds {
						changed = row.Make(row.Int(int64(sequence)), key, row.Int(1), row.Bool(false))
					}
					batch.Rows = append(batch.Rows, zset.Change[row.Row]{Row: changed, Weight: 1})
				}
				if _, err := running.g.Exec(context.Background(), map[dataflow.NodeID]any{running.sources[name]: batch}); err != nil {
					t.Fatal(err)
				}
			}
			heap := func() int64 {
				runtime.GC()
				runtime.GC()
				var stats runtime.MemStats
				runtime.ReadMemStats(&stats)
				return int64(stats.HeapAlloc)
			}
			// Every key is in the state before the snapshot, so that all
			// that comes after it only marks keys as changed.
			known := []row.Value{keyOf("busy")}
			for number := range epochs {
				known = append(known, keyOf(fmt.Sprint("changing ", number)))
			}
			step(1, known...)
			saved.save(t, running.g)

			before := heap()
			for epoch := range epochs {
				// Events for the busy key come too late to count.
				step(1, slices.Repeat([]row.Value{keyOf("busy")}, busy)...)
				step(2+epoch, keyOf(fmt.Sprint("changing ", epoch)))
			}
			grown := heap() - before
			t.Logf("holds %d KiB more after %d epochs", grown>>10, epochs)
			if grown > ceiling {
				t.Errorf("%d changed keys hold %d KiB, ceiling %d: they keep the keys that passed", epochs, grown>>10, ceiling>>10)
			}

			saved.save(t, running.g)
			restored := newRunner(t, program)
			saved.restore(t, restored.g)
			running.mustStep(map[string]Batch{})
			last := map[string]Batch{"left": {Schema: sharedLeft.schema}, "feed": {Schema: sharedFeed.schema}}
			for number := range epochs {
				key := keyOf(fmt.Sprint("changing ", number))
				for name, changed := range map[string]row.Row{
					"left": row.Make(key, row.Int(1), row.Float(1), row.Int(1)),
					"feed": row.Make(row.Int(1_000), key, row.Int(2), row.Bool(false)),
				} {
					batch := last[name]
					batch.Rows = append(batch.Rows, zset.Change[row.Row]{Row: changed, Weight: 1})
					last[name] = batch
				}
			}
			for name := range last {
				if _, used := running.sources[name]; !used {
					delete(last, name)
				}
			}
			running.mustStep(last)
			restored.mustStep(last)
			want, got := running.deltaText()[table.Name], restored.deltaText()[table.Name]
			if len(want) == 0 || !slices.Equal(got, want) {
				t.Errorf("after the delta of %d changed keys the restored table gives %d changes, the running one %d, and they differ", epochs, len(got), len(want))
			}
		})
	}
}

// TestKeyGuardDoesNotKeepPassingKeys is the same check for a declared key.
func TestKeyGuardDoesNotKeepPassingKeys(t *testing.T) {
	const epochs, passing = 100, 700
	guard := NewKeyGuard("t", &Contract{Keys: []string{"id"}})
	heap := func() int64 {
		runtime.GC()
		runtime.GC()
		var stats runtime.MemStats
		runtime.ReadMemStats(&stats)
		return int64(stats.HeapAlloc)
	}
	keyed := func(text string, number int) row.Row {
		return row.Make(row.String(fmt.Sprint(text, number)), row.Int(1))
	}
	before := heap()
	for epoch := range epochs {
		check := guard.Epoch()
		for index := range passing {
			passed := keyed("a key that only passes ", index)
			batch := zset.Batch[row.Row]{{Row: passed, Weight: 1}, {Row: passed, Weight: -1}}
			if err := check.Add(sharedLeft.schema, batch); err != nil {
				t.Fatal(err)
			}
		}
		if err := check.Add(sharedLeft.schema, zset.Batch[row.Row]{{Row: keyed("staying ", epoch%(epochs/2)), Weight: 1}}); err != nil {
			t.Fatal(err)
		}
		if found := len(check.Violations()); (found > 0) != (epoch >= epochs/2) {
			t.Fatalf("epoch %d: %d violations", epoch, found)
		}
		check.Commit()
	}
	if len(guard.counts) != epochs/2 {
		t.Errorf("the guard holds %d keys, want %d", len(guard.counts), epochs/2)
	}
	if grown := heap() - before; grown > 512<<10 {
		t.Errorf("%d keys that stay hold %d KiB: they keep the keys that passed", epochs/2, grown>>10)
	}
	runtime.KeepAlive(guard)
}

// TestUniqueKeyOfColumnsEqualsItsExpression: a unique gate over plain
// columns builds its keys in another way than one over expressions, and the
// keys are in saved state, so both ways must give the same bytes.
func TestUniqueKeyOfColumnsEqualsItsExpression(t *testing.T) {
	random := rand.New(rand.NewPCG(8, 9))
	columns := relOf(testA.schema, "a")
	plain, err := bindUnique(Gate{Name: "u"}, Fn("unique", C("s"), C("k")), columns)
	if err != nil {
		t.Fatal(err)
	}
	computed, err := bindUnique(Gate{Name: "u"}, Fn("unique", Fn("coalesce", C("s"), C("s")), C("k")), columns)
	if err != nil {
		t.Fatal(err)
	}
	for range 5_000 {
		stored := randRow(random, testA.schema)
		key, keyed := plain.Key(stored)
		other, otherKeyed := computed.Key(stored)
		if key != other || keyed != otherKeyed {
			t.Fatalf("%v: the key is %q (%v) from columns and %q (%v) from expressions", stored, key, keyed, other, otherKeyed)
		}
	}
}
