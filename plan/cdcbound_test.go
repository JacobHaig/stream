package plan

import (
	"context"
	"fmt"
	"math/rand/v2"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/uhstray-io/stream/internal/dataflow"
	"github.com/uhstray-io/stream/row"
)

// A watermark on the sequence of an AUTO CDC table with merge rules and a
// delete rule (ADR-0050).

// sequenced is the kind of a sequence column: its type, the step of time
// the tests move it by, and the value at a number of steps.
type sequenced struct {
	name  string
	kind  string
	unit  time.Duration
	value func(steps int64) row.Value
}

var sequenceKinds = []sequenced{
	{"timestamp", "timestamp", time.Minute, func(steps int64) row.Value {
		return row.Timestamp(watermarkStart.Add(time.Duration(steps) * time.Minute))
	}},
	{"date", "date", 24 * time.Hour, func(steps int64) row.Value {
		return row.Date(watermarkStart.Unix()/86400 + steps)
	}},
}

// micros is the time of a sequence value in microseconds, as the
// watermark reads it.
func (kind sequenced) micros(steps int64) int64 {
	return kind.value(steps).Time().UnixMicro()
}

func (kind sequenced) source() *memSource {
	return &memSource{name: "changes", schema: schema("id int, ts " + kind.kind + ", best int, first string, op string")}
}

// mergeRuleSets are an order-free set (keep and GREATEST) and one that
// depends on the order (IGNORE NULL UPDATES), both with a delete rule.
var mergeRuleSets = map[string]func(cdc *CDC){
	"order-free": func(cdc *CDC) {
		cdc.OnUpdate = []MergeRule{
			{Column: "first", Value: target("first")},
			{Column: "best", Value: Fn("greatest", target("best"), source("best"))},
		}
	},
	"ignore nulls": func(cdc *CDC) { cdc.IgnoreNullUpdates = true },
}

// usersTable is an AUTO CDC table over the changes, keyed by id and
// sequenced by ts, deleting on op D, with the rules and the watermark
// (nil: none).
func usersTable(changes *memSource, rules func(*CDC), mark *Watermark) *Table {
	cdc := CDC{Keys: []string{"id"}, Sequence: C("ts"), DeleteWhen: Eq(C("op"), V("D")), Except: []string{"op"}}
	rules(&cdc)
	return &Table{Name: "users", Kind: AutoCDC, Query: Scan{Source: changes}, CDC: &cdc, Watermark: mark}
}

// randomChanges returns epochs of changes whose times move forward, with
// changes out of order within the delay, late ones well behind it,
// repeated times, NULLs and deletes.
func randomChanges(random *rand.Rand, kind sequenced, changes *memSource) [][]row.Row {
	keys := 1 + random.IntN(5)
	now := int64(random.IntN(10))
	epochs := make([][]row.Row, 1+random.IntN(10))
	for epoch := range epochs {
		now += int64(random.IntN(6))
		for range random.IntN(9) {
			steps := now - int64(random.IntN(4))
			if random.IntN(6) == 0 {
				steps = now - int64(4+random.IntN(20))
			}
			best, first := row.Int(random.Int64N(50)), row.String(fmt.Sprintf("v%d", random.IntN(9)))
			if random.IntN(5) == 0 {
				best = row.Null()
			}
			if random.IntN(5) == 0 {
				first = row.Null()
			}
			operation := row.String("U")
			if random.IntN(5) == 0 {
				operation = row.String("D")
			}
			epochs[epoch] = append(epochs[epoch], row.Make(row.Int(random.Int64N(int64(keys))), kind.value(steps), best, first, operation))
		}
	}
	return epochs
}

// admitted returns the changes the watermark rules admit, worked out apart
// from the graph: a change is late when its time is below the watermark
// its epoch began with, and the watermark moves at the end of an epoch to
// the newest time admitted less the delay, when that is higher.
func admitted(epochs [][]row.Row, delay time.Duration) []row.Row {
	var mark int64
	known := false
	var out []row.Row
	for _, epoch := range epochs {
		newest, seen := int64(0), false
		for _, change := range epoch {
			micros := change.Get(1).Time().UnixMicro()
			if known && micros < mark {
				continue
			}
			out = append(out, change)
			if !seen || micros > newest {
				newest, seen = micros, true
			}
		}
		if next := newest - delay.Microseconds(); seen && (!known || next > mark) {
			mark, known = next, true
		}
	}
	return out
}

// TestSequenceWatermarkMatchesRecompute is the brute-force test through a
// compiled pipeline: for both rule sets and both kinds of sequence, over
// random epochs of changes with late ones, saved after every epoch and
// restored into a new graph now and then as after a crash, the table
// equals a full recompute over the changes the watermark rules admit:
// the same table with no watermark, run once over them.
func TestSequenceWatermarkMatchesRecompute(t *testing.T) {
	for _, kind := range sequenceKinds {
		for name, rules := range mergeRuleSets {
			t.Run(kind.name+"/"+name, func(t *testing.T) {
				changes := kind.source()
				delay := 2 * kind.unit
				prog := compileT(t, pipe(usersTable(changes, rules, &Watermark{Column: "ts", Delay: delay})))
				reference := compileT(t, pipe(usersTable(changes, rules, nil)))
				random := rand.New(rand.NewPCG(47, uint64(len(name)+len(kind.name))))
				for round := range 150 {
					epochs := randomChanges(random, kind, changes)
					run := newRunner(t, prog)
					var saver snapshotter
					for _, epoch := range epochs {
						run.mustStep(map[string]Batch{"changes": ins(changes.schema, epoch...)})
						saver.save(t, run.g)
						if random.IntN(3) == 0 {
							restarted := newRunner(t, prog)
							saver.restore(t, restarted.g)
							restarted.state = run.state
							run = restarted
						}
					}
					whole := newRunner(t, reference)
					whole.mustStep(map[string]Batch{"changes": ins(changes.schema, admitted(epochs, delay)...)})
					if got, want := run.rows("users"), whole.rows("users"); !slices.Equal(got, want) {
						t.Fatalf("round %d:\n got %v\nwant %v\nepochs %v", round, got, want, epochs)
					}
				}
			})
		}
	}
}

// TestSequenceWatermarkBoundsState checks the bound in a compiled
// pipeline: over a long run of updates, the table with a watermark keeps
// the events of a few minutes per key, while the same table without one
// keeps them all. The state lint says the state is bounded, and by what.
func TestSequenceWatermarkBoundsState(t *testing.T) {
	kind := sequenceKinds[0]
	changes := kind.source()
	rules := mergeRuleSets["order-free"]
	bounded := newRunner(t, compileT(t, pipe(usersTable(changes, rules, &Watermark{Column: "ts", Delay: 5 * time.Minute}))))
	unbounded := newRunner(t, compileT(t, pipe(usersTable(changes, rules, nil))))
	const keys, epochs = 20, 200
	for epoch := range int64(epochs) {
		var batch []row.Row
		for key := range int64(keys) {
			batch = append(batch, row.Make(row.Int(key), kind.value(epoch), row.Int(epoch%13), row.String("x"), row.String("U")))
		}
		bounded.mustStep(map[string]Batch{"changes": ins(changes.schema, batch...)})
		unbounded.mustStep(map[string]Batch{"changes": ins(changes.schema, batch...)})
	}
	if got, want := bounded.rows("users"), unbounded.rows("users"); !slices.Equal(got, want) {
		t.Fatalf("users = %v, want %v", got, want)
	}
	if got, limit := savedSize(t, bounded.g), keys*7*60; got > limit {
		t.Errorf("the bounded state takes %d bytes, want at most %d", got, limit)
	}
	if got, least := savedSize(t, unbounded.g), keys*epochs*20; got < least {
		t.Errorf("the state without a watermark takes %d bytes, want at least %d (the test does not show the bound)", got, least)
	}
	prog := compileT(t, pipe(usersTable(changes, rules, &Watermark{Column: "ts", Delay: 5 * time.Minute})))
	states := prog.Tables()[0].State
	if len(states) != 1 || states[0].GrowsWithInput || states[0].BoundBy != "users.ts" {
		t.Errorf("the state lint says %+v, want a state bounded by users.ts", states)
	}
}

// savedSize returns the bytes of a full snapshot of every table node.
func savedSize(t *testing.T, graph *dataflow.Graph) int {
	t.Helper()
	total := 0
	for _, table := range graph.Tables() {
		node := table.(dataflow.Node)
		var saved strings.Builder
		if err := graph.SnapshotNode(node.ID(), &saved, false); err != nil {
			t.Fatal(err)
		}
		total += saved.Len()
	}
	return total
}

// TestSequenceWatermarkLateEvents checks that a late event is handled as
// a late row of a streaming table: counted as late and dropped, or held
// back for the quarantine table under the rule watermark.
func TestSequenceWatermarkLateEvents(t *testing.T) {
	kind := sequenceKinds[0]
	for _, quarantine := range []bool{false, true} {
		changes := kind.source()
		table := usersTable(changes, mergeRuleSets["order-free"], &Watermark{Column: "ts", Delay: 10 * time.Minute})
		if quarantine {
			table.Properties = map[string]string{LateRowsProperty: "quarantine"}
		}
		run := newRunner(t, compileT(t, pipe(table)))
		run.mustStep(map[string]Batch{"changes": ins(changes.schema,
			row.Make(row.Int(1), kind.value(60), row.Int(5), row.String("a"), row.String("U")))})
		run.mustStep(map[string]Batch{"changes": ins(changes.schema,
			row.Make(row.Int(1), kind.value(49), row.Int(90), row.String("late"), row.String("U")),
			row.Make(row.Int(1), kind.value(50), row.Int(7), row.String("b"), row.String("U")),
			row.Make(row.Int(1), kind.value(48), row.Null(), row.Null(), row.String("D")))})
		lateRows := int64(0)
		for _, node := range run.g.Nodes() {
			lateRows += run.last.Stats(node.ID()).Late
		}
		if lateRows != 2 {
			t.Errorf("quarantine %t: %d late events, want 2", quarantine, lateRows)
		}
		var held []string
		for _, graphTable := range run.g.Tables() {
			for _, heldRow := range graphTable.Quarantined() {
				held = append(held, fmt.Sprint(heldRow.Rules))
			}
		}
		if want := map[bool]int{false: 0, true: 2}[quarantine]; len(held) != want || want > 0 && held[0] != "[watermark]" {
			t.Errorf("quarantine %t: held back %v, want %d events under the rule watermark", quarantine, held, want)
		}
		// The event at 50 is in time and comes before the one at 60: it
		// becomes the first, and the late delete and late best are not
		// seen.
		want := []string{row.Make(row.Int(1), kind.value(60), row.Int(7), row.String("b")).String()}
		if got := run.rows("users"); !slices.Equal(got, want) {
			t.Errorf("quarantine %t: users = %v, want %v", quarantine, got, want)
		}
	}
}

// TestSequenceWatermarkErrors checks where a watermark on an AUTO CDC
// table is refused.
func TestSequenceWatermarkErrors(t *testing.T) {
	changes := sequenceKinds[0].source()
	other := &memSource{name: "changes", schema: schema("id int, ts timestamp, at timestamp, n int, best int, first string, op string")}
	orderFree := mergeRuleSets["order-free"]
	history := usersTable(changes, orderFree, &Watermark{Column: "ts"})
	history.Kind = AutoCDCHistory
	intSequence := usersTable(other, orderFree, &Watermark{Column: "n"})
	intSequence.CDC.Sequence = C("n")
	cases := []struct {
		table *Table
		want  string
	}{
		{usersTable(changes, func(*CDC) {}, &Watermark{Column: "ts"}), "needs SCD type 1 with merge rules"},
		{history, "needs SCD type 1 with merge rules"},
		{usersTable(other, orderFree, &Watermark{Column: "at"}), "must be on its SEQUENCE BY column"},
		{intSequence, "the column is BIGINT, want TIMESTAMP or DATE"},
	}
	for _, testCase := range cases {
		_, err := Compile(context.Background(), pipe(testCase.table))
		if err == nil || !strings.Contains(err.Error(), testCase.want) {
			t.Errorf("got %v, want an error with %q", err, testCase.want)
		}
	}
}

// TestSequenceWatermarkInPieces runs one epoch as several rounds, as the
// engine does for a large file. The watermark moves only in the last
// round, so the stage never folds an event that a later piece of the same
// epoch comes before: the pieces give what one Step gives.
func TestSequenceWatermarkInPieces(t *testing.T) {
	kind := sequenceKinds[0]
	changes := kind.source()
	prog := compileT(t, pipe(usersTable(changes, mergeRuleSets["ignore nulls"], &Watermark{Column: "ts"})))
	change := func(steps int64, best any, first string) row.Row {
		value := row.Null()
		if number, ok := best.(int); ok {
			value = row.Int(int64(number))
		}
		return row.Make(row.Int(1), kind.value(steps), value, row.String(first), row.String("U"))
	}
	opening := ins(changes.schema, change(0, 1, "a"))
	pieces := []Batch{
		ins(changes.schema, change(120, nil, "c")),
		ins(changes.schema, change(30, 9, "b")),
	}
	once := newRunner(t, prog)
	once.mustStep(map[string]Batch{"changes": opening})
	once.mustStep(map[string]Batch{"changes": ins(changes.schema, pieces[0].Rows[0].Row, pieces[1].Rows[0].Row)})

	split := newRunner(t, prog)
	split.mustStep(map[string]Batch{"changes": opening})
	sourceID := split.sources["changes"]
	rounds := split.g.StartSplit(map[dataflow.NodeID]bool{sourceID: true})
	for index, piece := range append(pieces, Batch{}) {
		result, err := rounds.Round(context.Background(), map[dataflow.NodeID]any{sourceID: piece}, index == len(pieces))
		if err != nil {
			t.Fatal(err)
		}
		if out, ok := result.Output(split.tables["users"]).(Batch); ok {
			for _, delta := range out.Rows {
				if split.state["users"][delta.Row] += delta.Weight; split.state["users"][delta.Row] == 0 {
					delete(split.state["users"], delta.Row)
				}
			}
		}
	}
	// IGNORE NULL UPDATES: best keeps 9 from the event at 30, which comes
	// before the one at 120 with NULL.
	want := []string{row.Make(row.Int(1), kind.value(120), row.Int(9), row.String("c")).String()}
	if got := once.rows("users"); !slices.Equal(got, want) {
		t.Fatalf("in one Step users = %v, want %v", got, want)
	}
	if got := split.rows("users"); !slices.Equal(got, want) {
		t.Fatalf("in pieces users = %v, want, as in one Step, %v", got, want)
	}
}
