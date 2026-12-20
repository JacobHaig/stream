package plan

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"

	"github.com/uhstray-io/stream/internal/dataflow"
	"github.com/uhstray-io/stream/row"
)

// target and source are the two rows a merge rule reads.
func target(name string) Col { return Col{Table: MergeTarget, Name: name} }
func source(name string) Col { return Col{Table: MergeSource, Name: name} }

var playerEvents = &memSource{name: "player_events", schema: schema("id int, seq int, joined string, best int, score int, email string, op string")}

// playerTable is an AUTO CDC table over playerEvents that stores every
// column but score and op.
func playerTable(name string, kind TableKind, cdc CDC) *Table {
	cdc.Keys, cdc.Sequence = []string{"id"}, C("seq")
	cdc.DeleteWhen = Eq(C("op"), V("delete"))
	if cdc.Columns == nil {
		cdc.Except = []string{"score", "op"}
	}
	return &Table{Name: name, Kind: kind, Query: Scan{Source: playerEvents}, CDC: &cdc}
}

var playerRules = []MergeRule{
	{Column: "joined", Value: target("joined")},
	{Column: "best", Value: Fn("greatest", target("best"), source("score"))},
	{Column: "email", Value: Fn("coalesce", source("email"), target("email"))},
}

// TestMergeRulesRun runs the rule kinds through a compiled pipeline:
// keep, an expression over a column that is not stored, and ignore
// nulls, on both SCD types, with a late event and a delete.
func TestMergeRulesRun(t *testing.T) {
	pipeline := pipe(
		playerTable("players", AutoCDC, CDC{OnUpdate: playerRules}),
		playerTable("history", AutoCDCHistory, CDC{OnUpdate: playerRules}),
		playerTable("plain", AutoCDC, CDC{}),
	)
	run := newRunner(t, compileT(t, pipeline))
	run.mustStep(map[string]Batch{"player_events": ins(playerEvents.schema,
		R(1, 1, "jan", 0, 10, "a@x", "upsert"),
		R(2, 1, "feb", 0, 5, "b@x", "upsert"),
		R(1, 3, "mar", 0, 7, nil, "upsert"),
	)})
	// A late event for player 1 (seq 2) with the highest score, and a
	// delete and a new row for player 2.
	run.mustStep(map[string]Batch{"player_events": ins(playerEvents.schema,
		R(1, 2, "feb", 0, 40, "c@x", "upsert"),
		R(2, 2, "feb", 0, 0, nil, "delete"),
		R(2, 3, "apr", 3, 1, nil, "upsert"),
	)})
	want := map[string][]string{
		// Player 1: joined stays jan; best is the greatest of 0 (stored
		// from the first event), 40 and 7; email keeps c@x, since the
		// seq 3 event has NULL. Player 2's new row starts as it is.
		// (A row prints without its last NULL columns.)
		"players": {"(1, 3, jan, 40, c@x)", "(2, 3, apr, 3)"},
		"history": {
			"(1, 1, jan, 0, a@x, 1, 2)", "(1, 2, jan, 40, c@x, 2, 3)", "(1, 3, jan, 40, c@x, 3)",
			"(2, 1, feb, 0, b@x, 1, 2)", "(2, 3, apr, 3, NULL, 3)",
		},
		"plain": {"(1, 3, mar, 0)", "(2, 3, apr, 3)"},
	}
	for table, rows := range want {
		if got := run.rows(table); !slices.Equal(got, rows) {
			t.Errorf("%s = %v, want %v", table, got, rows)
		}
	}
}

// TestIgnoreNullUpdates checks IGNORE NULL UPDATES: each stored column
// with no rule keeps its value when the event has NULL, and a rule of its
// own wins over it.
func TestIgnoreNullUpdates(t *testing.T) {
	pipeline := pipe(playerTable("players", AutoCDC, CDC{IgnoreNullUpdates: true,
		OnUpdate: []MergeRule{{Column: "joined", Value: source("joined")}}}))
	run := newRunner(t, compileT(t, pipeline))
	run.mustStep(map[string]Batch{"player_events": ins(playerEvents.schema, R(1, 1, "jan", 5, 0, "a@x", "upsert"))})
	run.mustStep(map[string]Batch{"player_events": ins(playerEvents.schema, R(1, 2, nil, nil, 0, nil, "upsert"))})
	if got, want := run.rows("players"), []string{"(1, 2, NULL, 5, a@x)"}; !slices.Equal(got, want) {
		t.Errorf("players = %v, want %v", got, want)
	}
}

// TestMergeRuleErrors checks the rules validate refuses, and what it says.
func TestMergeRuleErrors(t *testing.T) {
	cases := []struct {
		name  string
		rules []MergeRule
		cdc   CDC
		want  []string
	}{
		{name: "unknown column", rules: []MergeRule{{Column: "bset", Value: target("best")}},
			want: []string{"ON UPDATE SET", "column bset does not exist"}},
		{name: "column not stored", rules: []MergeRule{{Column: "score", Value: source("score")}},
			want: []string{"column score is not stored in the table"}},
		{name: "key column", rules: []MergeRule{{Column: "id", Value: target("id")}},
			want: []string{"id is a key column"}},
		{name: "two rules", rules: []MergeRule{{Column: "best", Value: target("best")}, {Column: "best", Value: source("best")}},
			want: []string{"ON UPDATE SET best: the column has two rules"}},
		{name: "not qualified", rules: []MergeRule{{Column: "best", Value: Fn("greatest", C("best"), source("score"))}},
			want: []string{"column best: say which row it is from", "target.best", "source.best"}},
		{name: "other qualifier", rules: []MergeRule{{Column: "best", Value: Col{Table: "player_events", Name: "best"}}},
			want: []string{"say which row it is from"}},
		{name: "target column not stored", rules: []MergeRule{{Column: "best", Value: target("score")}},
			want: []string{"ON UPDATE SET best", "target.score does not exist"}},
		{name: "unknown source column", rules: []MergeRule{{Column: "best", Value: source("scor")}},
			want: []string{"source.scor does not exist"}},
		{name: "wrong type", rules: []MergeRule{{Column: "best", Value: source("email")}},
			want: []string{"ON UPDATE SET best: the rule is STRING and the column is BIGINT; add a CAST"}},
		{name: "volatile", rules: []MergeRule{{Column: "joined", Value: Cast{X: Fn("current_timestamp"), To: row.KindString}}},
			want: []string{"is not a function of its inputs"}},
	}
	for _, test := range cases {
		t.Run(test.name, func(t *testing.T) {
			table := playerTable("players", AutoCDC, CDC{OnUpdate: test.rules})
			_, err := Compile(context.Background(), pipe(table))
			if err == nil {
				t.Fatal("Compile succeeded, want an error")
			}
			for _, want := range test.want {
				if !strings.Contains(err.Error(), want) {
					t.Errorf("error %q does not say %q", err, want)
				}
			}
		})
	}
}

// TestMergeRulesWithTimeToLive checks that a time to live for the
// tombstones is refused on a table with merge rules: the rules keep a
// key's events, which the time to live does not yet know how to drop.
func TestMergeRulesWithTimeToLive(t *testing.T) {
	source := &memSource{name: "changes", schema: schema("received timestamp, id int, version int, op string, name string")}
	pipeline := cdcFeedPipeline(source)
	pipeline.Tables[1].CDC.OnUpdate = []MergeRule{{Column: "name", Value: target("name")}}
	_, err := Compile(context.Background(), pipeline)
	if err == nil || !strings.Contains(err.Error(), "pipelines.state.ttl is not supported with merge rules") {
		t.Fatalf("Compile error %v, want the time to live refused", err)
	}
}

// TestMergeRuleDecimal checks that a DECIMAL rule is converted to the
// column's type, and that a value that does not fit stops the update.
func TestMergeRuleDecimal(t *testing.T) {
	events := &memSource{name: "events", schema: schema("id int, seq int, total decimal(5;2), amount decimal(5;2)")}
	table := &Table{Name: "totals", Kind: AutoCDC, Query: Scan{Source: events}, CDC: &CDC{
		Keys: []string{"id"}, Sequence: C("seq"), Columns: []string{"id", "total"},
		OnUpdate: []MergeRule{{Column: "total", Value: Add(target("total"), source("amount"))}},
	}}
	run := newRunner(t, compileT(t, pipe(table)))
	decimal := func(text string) row.Value {
		value, err := row.ParseDecimal(text, 5, 2)
		if err != nil {
			t.Fatal(err)
		}
		return value
	}
	event := func(seq int64, total, amount string) row.Row {
		return row.Make(row.Int(1), row.Int(seq), decimal(total), decimal(amount))
	}
	run.mustStep(map[string]Batch{"events": ins(events.schema, event(1, "100.50", "0"), event(2, "0", "200.25"))})
	if got, want := run.rows("totals"), []string{"(1, 300.75)"}; !slices.Equal(got, want) {
		t.Errorf("totals = %v, want %v", got, want)
	}
	err := run.step(map[string]Batch{"events": ins(events.schema, event(3, "0", "999.99"))})
	if !errors.Is(err, dataflow.ErrOverflow) {
		t.Fatalf("step error %v, want an overflow", err)
	}
}

// TestMergeRulesInDefinition checks that the rules are part of what
// validate prints and of the table's fingerprint, and that the state lint
// says an SCD type 1 table with rules keeps its events.
func TestMergeRulesInDefinition(t *testing.T) {
	plain := playerTable("players", AutoCDC, CDC{})
	ruled := playerTable("players", AutoCDC, CDC{OnUpdate: playerRules, IgnoreNullUpdates: true})
	text := FormatTable(ruled)
	if want := "ignore null updates on update set joined = target.joined, best = greatest(target.best, source.score), email = coalesce(source.email, target.email)"; !strings.Contains(text, want) {
		t.Errorf("FormatTable = %q, want it to hold %q", text, want)
	}
	if !strings.Contains(definition(ruled), "IGNORE NULL UPDATES ON UPDATE SET joined = target.joined") {
		t.Errorf("definition = %q, want the rules", definition(ruled))
	}
	plainProgram, ruledProgram := compileT(t, pipe(plain)), compileT(t, pipe(ruled))
	if plainProgram.Tables()[0].Fingerprint == ruledProgram.Tables()[0].Fingerprint {
		t.Error("the rules do not change the fingerprint")
	}
	if detail := ruledProgram.Tables()[0].Explain.Detail; !strings.Contains(detail, "ON UPDATE SET joined = target.joined") {
		t.Errorf("explain detail %q, want the rules", detail)
	}
	states := StateOf(ruled)
	if len(states) == 0 || !states[0].GrowsWithInput || !strings.Contains(states[0].Keeps, "every event of each key") {
		t.Errorf("state %+v, want the events of each key, growing with the input", states)
	}
}

// TestLineageOfMergeRules checks that a column with a rule traces to its
// own event column and to every event column its rule reads, a target
// column counting as the event column it is stored from.
func TestLineageOfMergeRules(t *testing.T) {
	table := playerTable("players", AutoCDC, CDC{OnUpdate: playerRules})
	players := lineageOf(t, &Pipeline{Name: "league", Tables: []*Table{table}})["players"]
	indirect := []string{"group_by source:player_events.id", "sort source:player_events.seq",
		"conditional source:player_events.op"}
	wantEdges(t, players, "joined", append([]string{"transform source:player_events.joined"}, indirect...)...)
	wantEdges(t, players, "best", append([]string{"transform source:player_events.best",
		"transform source:player_events.score"}, indirect...)...)
	wantEdges(t, players, "seq", append([]string{"identity source:player_events.seq"}, indirect...)...)
}
