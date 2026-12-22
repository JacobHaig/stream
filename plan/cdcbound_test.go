package plan

import (
	"context"
	"fmt"
	"maps"
	"math/rand/v2"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/uhstray-io/stream/internal/dataflow"
	"github.com/uhstray-io/stream/row"
)

// A watermark on the sequence of an AUTO CDC table: with merge rules and
// a delete rule (ADR-0051), plain, or with history, on a TIMESTAMP, DATE
// or integer sequence (ADR-0056).

// sequenced is the kind of a sequence column: its type, the step the
// tests move it by, and the value at a number of steps.
type sequenced struct {
	name  string
	kind  string
	unit  time.Duration // a step of a TIMESTAMP or DATE sequence; 0 for an integer
	value func(steps int64) row.Value
}

// integerStep is a step of an integer sequence.
const integerStep = 10

var sequenceKinds = []sequenced{
	{"timestamp", "timestamp", time.Minute, func(steps int64) row.Value {
		return row.Timestamp(watermarkStart.Add(time.Duration(steps) * time.Minute))
	}},
	{"date", "date", 24 * time.Hour, func(steps int64) row.Value {
		return row.Date(watermarkStart.Unix()/86400 + steps)
	}},
	{"int", "int", 0, func(steps int64) row.Value { return row.Int(1_000_000 + integerStep*steps) }},
}

// mark returns the watermark on ts with a delay of steps.
func (kind sequenced) mark(steps int64) *Watermark {
	if kind.unit == 0 {
		return &Watermark{Column: "ts", Lag: integerStep * steps}
	}
	return &Watermark{Column: "ts", Delay: time.Duration(steps) * kind.unit}
}

// position is a sequence value as the watermark reads it: microseconds,
// or the integer itself.
func (kind sequenced) position(value row.Value) int64 {
	if value.Kind() == row.KindInt {
		return value.Int()
	}
	return value.Time().UnixMicro()
}

// micros is the position of the sequence value at steps.
func (kind sequenced) micros(steps int64) int64 {
	return kind.position(kind.value(steps))
}

// delay is a delay of steps as the watermark counts it.
func (kind sequenced) delay(steps int64) int64 {
	return kind.micros(steps) - kind.micros(0)
}

func (kind sequenced) source() *memSource {
	return &memSource{name: "changes", schema: schema("id int, ts " + kind.kind + ", best int, first string, op string")}
}

// mergeRuleSets are an order-free set (keep and GREATEST) and one that
// depends on the order (IGNORE NULL UPDATES), both with a delete rule.
var mergeRuleSets = map[string]func(cdc *CDC){
	"plain": func(*CDC) {},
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
// from the graph: a change is late when its sequence is below the
// watermark its epoch began with, and the watermark moves at the end of
// an epoch to the newest sequence admitted less the delay, when that is
// higher.
func admitted(epochs [][]row.Row, kind sequenced, delay int64) []row.Row {
	var mark int64
	known := false
	var out []row.Row
	for _, epoch := range epochs {
		newest, seen := int64(0), false
		for _, change := range epoch {
			micros := kind.position(change.Get(1))
			if known && micros < mark {
				continue
			}
			out = append(out, change)
			if !seen || micros > newest {
				newest, seen = micros, true
			}
		}
		if next := newest - delay; seen && (!known || next > mark) {
			mark, known = next, true
		}
	}
	return out
}

// tableKinds are the kinds of AUTO CDC table a watermark bounds.
var tableKinds = []TableKind{AutoCDC, AutoCDCHistory}

// TestSequenceWatermarkMatchesRecompute is the brute-force test through a
// compiled pipeline: for SCD types 1 and 2, plain or with each rule set,
// and each kind of sequence, over random epochs of changes with late
// ones, saved after every epoch and restored into a new graph now and
// then as after a crash, the table equals a full recompute over the
// changes the watermark rules admit: the same table with no watermark,
// run once over them.
func TestSequenceWatermarkMatchesRecompute(t *testing.T) {
	for _, kind := range sequenceKinds {
		for _, tableKind := range tableKinds {
			for _, name := range slices.Sorted(maps.Keys(mergeRuleSets)) {
				rules := mergeRuleSets[name]
				t.Run(kind.name+"/"+tableKind.String()+"/"+name, func(t *testing.T) {
					testSequenceWatermark(t, kind, tableKind, name, rules)
				})
			}
		}
	}
}

func testSequenceWatermark(t *testing.T, kind sequenced, tableKind TableKind, name string, rules func(*CDC)) {
	changes := kind.source()
	bounded, unbounded := usersTable(changes, rules, kind.mark(2)), usersTable(changes, rules, nil)
	bounded.Kind, unbounded.Kind = tableKind, tableKind
	prog := compileT(t, pipe(bounded))
	reference := compileT(t, pipe(unbounded))
	random := rand.New(rand.NewPCG(47, uint64(len(name)+len(kind.name))+uint64(tableKind)))
	for round := range 100 {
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
		whole.mustStep(map[string]Batch{"changes": ins(changes.schema, admitted(epochs, kind, kind.delay(2))...)})
		if got, want := run.rows("users"), whole.rows("users"); !slices.Equal(got, want) {
			t.Fatalf("round %d:\n got %v\nwant %v\nepochs %v", round, got, want, epochs)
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
// table is refused, and how its delay must be written.
func TestSequenceWatermarkErrors(t *testing.T) {
	changes := sequenceKinds[0].source()
	other := &memSource{name: "changes", schema: schema("id int, ts timestamp, at timestamp, n int, best int, first string, op string")}
	orderFree := mergeRuleSets["order-free"]
	sequencedBy := func(column string, mark *Watermark) *Table {
		table := usersTable(other, orderFree, mark)
		table.CDC.Sequence = C(column)
		return table
	}
	counted := &memSource{name: "changes", schema: schema("id int, n int")}
	streaming := &Table{Name: "counted", Kind: StreamingTable, Query: Scan{Source: counted}, Watermark: &Watermark{Column: "n", Lag: 5}}
	cases := []struct {
		table *Table
		want  string
	}{
		{usersTable(other, orderFree, &Watermark{Column: "at"}), "must be on its SEQUENCE BY column"},
		{sequencedBy("n", &Watermark{Column: "n", Delay: time.Minute}), "the column is BIGINT, so its delay is a number in its units"},
		{usersTable(changes, orderFree, &Watermark{Column: "ts", Lag: 5}), "the column is TIMESTAMP, so its delay is an interval"},
		{sequencedBy("n", &Watermark{Column: "n", Lag: -1}), "the delay is negative"},
		{streaming, "only the SEQUENCE BY column of an AUTO CDC table may be an integer"},
	}
	for _, testCase := range cases {
		_, err := Compile(context.Background(), pipe(testCase.table))
		if err == nil || !strings.Contains(err.Error(), testCase.want) {
			t.Errorf("got %v, want an error with %q", err, testCase.want)
		}
	}
}

// TestSequenceWatermarkBoundsEveryKind checks the bound of each table
// kind on an integer sequence in a compiled pipeline. Over a long run in
// which stable keys are updated and new keys are written and deleted,
// the table with a watermark equals the one without, its saved state
// stays small while the other grows with the run, and the state lint
// names the watermark as the bound.
func TestSequenceWatermarkBoundsEveryKind(t *testing.T) {
	kind := sequenceKinds[2]
	for _, tableKind := range tableKinds {
		for _, name := range []string{"plain", "ignore nulls"} {
			t.Run(tableKind.String()+"/"+name, func(t *testing.T) {
				changes := kind.source()
				withMark, without := usersTable(changes, mergeRuleSets[name], kind.mark(3)), usersTable(changes, mergeRuleSets[name], nil)
				withMark.Kind, without.Kind = tableKind, tableKind
				bounded, unbounded := newRunner(t, compileT(t, pipe(withMark))), newRunner(t, compileT(t, pipe(without)))
				const keys, epochs = 20, 200
				for epoch := range int64(epochs) {
					var batch []row.Row
					for key := range int64(keys) {
						batch = append(batch, row.Make(row.Int(key), kind.value(epoch), row.Int(epoch%13), row.String("x"), row.String("U")))
					}
					for added := range int64(3) {
						key := keys + 3*epoch + added
						batch = append(batch,
							row.Make(row.Int(key), kind.value(epoch), row.Int(1), row.String("y"), row.String("U")),
							row.Make(row.Int(key), kind.value(epoch+1), row.Null(), row.Null(), row.String("D")))
					}
					bounded.mustStep(map[string]Batch{"changes": ins(changes.schema, batch...)})
					unbounded.mustStep(map[string]Batch{"changes": ins(changes.schema, batch...)})
				}
				if got, want := bounded.rows("users"), unbounded.rows("users"); !slices.Equal(got, want) {
					t.Fatalf("users = %v, want %v", got, want)
				}
				if got, limit := savedSize(t, bounded.g), (keys+10)*6*60; got > limit {
					t.Errorf("the bounded state takes %d bytes, want at most %d", got, limit)
				}
				if got, least := savedSize(t, unbounded.g), 3*epochs*20; got < least {
					t.Errorf("the state without a watermark takes %d bytes, want at least %d (the test does not show the bound)", got, least)
				}
				states := compileT(t, pipe(withMark)).Tables()[0].State
				if len(states) != 1 || states[0].GrowsWithInput || states[0].BoundBy != "users.ts" {
					t.Errorf("the state lint says %+v, want a state bounded by users.ts", states)
				}
			})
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

// feedUsers is the pipeline of cdcFeedPipeline: a feed with a watermark on
// the time it received each change, and an AUTO CDC table of users
// sequenced by an integer version, with a time to live for its deleted
// keys when ttl is not "", and a watermark on the version lag behind when
// lag is not 0 (ADR-0061).
func feedUsers(source *memSource, ttl string, lag int64) *Pipeline {
	pipeline := cdcFeedPipeline(source)
	users := pipeline.Tables[1]
	users.Properties = nil
	if ttl != "" {
		users.Properties = map[string]string{StateTTLProperty: ttl}
	}
	if lag > 0 {
		users.Watermark = &Watermark{Column: "version", Lag: lag}
	}
	return pipeline
}

// randomFeed returns epochs of changes to a few users: each epoch was
// received a random number of minutes after the one before, and its
// versions move forward, with ones out of order, late ones and deletes.
// Each epoch also has a heartbeat with no version, which no AUTO CDC
// table takes in, so that the feed's watermark moves every epoch.
func randomFeed(random *rand.Rand) [][]row.Row {
	keys := 1 + random.Int64N(4)
	epochs := make([][]row.Row, 1+random.IntN(14))
	minutes, version := 0, int64(10)
	for epoch := range epochs {
		minutes += random.IntN(40)
		version += random.Int64N(3)
		received := row.Timestamp(watermarkStart.Add(time.Duration(minutes) * time.Minute))
		epochs[epoch] = append(epochs[epoch], row.Make(received, row.Int(-1), row.Null(), row.String("U"), row.String("heartbeat")))
		for range random.IntN(7) {
			changed := version - random.Int64N(8)
			if random.IntN(5) == 0 {
				changed = version - 8 - random.Int64N(10) // late, most of the time
			}
			operation := row.String("U")
			if random.IntN(4) == 0 {
				operation = row.String("D")
			}
			name := row.String(fmt.Sprintf("n%d", random.IntN(5)))
			epochs[epoch] = append(epochs[epoch], row.Make(received, row.Int(random.Int64N(keys)), row.Int(changed), operation, name))
		}
	}
	return epochs
}

// admittedByVersion returns each epoch's changes that a watermark on the
// version lag behind admits, worked out apart from the graph, with the
// heartbeats.
func admittedByVersion(epochs [][]row.Row, lag int64) [][]row.Row {
	var mark int64
	known := false
	out := make([][]row.Row, len(epochs))
	for index, epoch := range epochs {
		newest, seen := int64(0), false
		for _, change := range epoch {
			if change.Get(2).IsNull() {
				out[index] = append(out[index], change)
				continue
			}
			version := change.Get(2).Int()
			if known && version < mark {
				continue
			}
			out[index] = append(out[index], change)
			if !seen || version > newest {
				newest, seen = version, true
			}
		}
		if seen && (!known || newest-lag > mark) {
			mark, known = newest-lag, true
		}
	}
	return out
}

// TestSequenceWatermarkWithTTLMatchesTTLOnly is the brute-force test of a
// watermark on the sequence and pipelines.state.ttl on one table, through
// a compiled pipeline (ADR-0061). The time to live is measured on the
// feed's watermark; the watermark on the integer version is no clock for
// it. Over random epochs of changes with late ones, saved after every
// epoch and restored into a new graph now and then, the table equals,
// after every epoch, the same table with only the time to live fed the
// changes the watermark admits, epoch by epoch. Over the rounds the time
// to live must change the table against the one with only the watermark.
func TestSequenceWatermarkWithTTLMatchesTTLOnly(t *testing.T) {
	source := &memSource{name: "changes", schema: schema("received timestamp, id int, version int, op string, name string")}
	random := rand.New(rand.NewPCG(71, 73))
	ttlMattered := 0
	for round := range 400 {
		lag := 1 + random.Int64N(10)
		ttl := fmt.Sprintf("%d minutes", 10+random.IntN(50))
		both := compileT(t, feedUsers(source, ttl, lag))
		run := newRunner(t, both)
		ttlOnly := newRunner(t, compileT(t, feedUsers(source, ttl, 0)))
		markOnly := newRunner(t, compileT(t, feedUsers(source, "", lag)))
		epochs := randomFeed(random)
		admittedEpochs := admittedByVersion(epochs, lag)
		var saver snapshotter
		for index, epoch := range epochs {
			run.mustStep(map[string]Batch{"changes": ins(source.schema, epoch...)})
			ttlOnly.mustStep(map[string]Batch{"changes": ins(source.schema, admittedEpochs[index]...)})
			markOnly.mustStep(map[string]Batch{"changes": ins(source.schema, epoch...)})
			got := run.rows("users")
			if want := ttlOnly.rows("users"); !slices.Equal(got, want) {
				t.Fatalf("round %d epoch %d, lag %d, %s:\n got %v\nwant %v\nepochs %v", round, index, lag, ttl, got, want, epochs)
			}
			if !slices.Equal(got, markOnly.rows("users")) {
				ttlMattered++
			}
			saver.save(t, run.g)
			if random.IntN(3) == 0 {
				restarted := newRunner(t, both)
				saver.restore(t, restarted.g)
				restarted.state = run.state
				run = restarted
			}
		}
	}
	if ttlMattered == 0 {
		t.Fatal("the time to live never changed the table: the test does not show it")
	}
	t.Logf("the time to live changed the table in %d epochs", ttlMattered)
}

// TestSequenceWatermarkWithTTL checks the plan of a table with both
// bounds: the state lint names both, and the time to live is measured on
// event time only. A TIMESTAMP sequence's watermark is the table's own
// clock; an integer one is not, so the table needs another (ADR-0061).
func TestSequenceWatermarkWithTTL(t *testing.T) {
	kind := sequenceKinds[0]
	timed := usersTable(kind.source(), mergeRuleSets["plain"], kind.mark(2))
	timed.Properties = map[string]string{StateTTLProperty: "1 hour"}
	states := compileT(t, pipe(timed)).Tables()[0].State
	if len(states) != 1 || states[0].BoundBy != "users.ts" || !strings.Contains(states[0].TTL, "on the watermark of users.ts") ||
		!strings.Contains(states[0].Keeps, "within the time to live") || states[0].GrowsWithInput {
		t.Errorf("the state lint says %+v, want the watermark and the time to live", states)
	}
	source := &memSource{name: "changes", schema: schema("received timestamp, id int, version int, op string, name string")}
	feed := compileT(t, feedUsers(source, "1 hour", 5)).Table("users").State
	if len(feed) != 1 || feed[0].BoundBy != "users.version" || !strings.Contains(feed[0].TTL, "on the watermark of feed.received") ||
		strings.Contains(feed[0].TTL, "version") {
		t.Errorf("the state lint says %+v, want the time to live on feed.received only", feed)
	}
	integer := usersTable(sequenceKinds[2].source(), mergeRuleSets["plain"], sequenceKinds[2].mark(2))
	integer.Properties = map[string]string{StateTTLProperty: "1 hour"}
	if _, err := Compile(t.Context(), pipe(integer)); err == nil || !strings.Contains(err.Error(), "the watermark on the integer sequence") {
		t.Errorf("a time to live with only an integer watermark: %v, want it refused", err)
	}
	merged := usersTable(kind.source(), mergeRuleSets["ignore nulls"], kind.mark(2))
	merged.Properties = map[string]string{StateTTLProperty: "1 hour"}
	if _, err := Compile(t.Context(), pipe(merged)); err == nil || !strings.Contains(err.Error(), "not supported with merge rules") {
		t.Errorf("a time to live with merge rules and a watermark: %v, want it refused", err)
	}
}
