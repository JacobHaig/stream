package plan

import (
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/uhstray-io/stream/row"
)

// TestWindowBounds checks window_start and window_end against windows
// worked out by hand: aligned to the Unix epoch, moved by the start
// argument, before 1970 too, and NULL for NULL.
func TestWindowBounds(t *testing.T) {
	timestamp := func(text string) row.Value {
		moment, err := time.Parse(time.DateTime, text)
		if err != nil {
			t.Fatal(err)
		}
		return row.Timestamp(moment)
	}
	input := schema("t timestamp, d date")
	tests := []struct {
		call      Expr
		moment    row.Value
		want      row.Value
		wantFails string
	}{
		{Fn("window_start", C("t"), V("10 minutes")), timestamp("2026-03-04 05:16:07"), timestamp("2026-03-04 05:10:00"), ""},
		{Fn("window_end", C("t"), V("10 minutes")), timestamp("2026-03-04 05:16:07"), timestamp("2026-03-04 05:20:00"), ""},
		{Fn("window_start", C("t"), V("10 minutes")), timestamp("2026-03-04 05:10:00"), timestamp("2026-03-04 05:10:00"), ""},
		{Fn("window_end", C("t"), V("1 hour")), timestamp("2026-03-04 05:00:00"), timestamp("2026-03-04 06:00:00"), ""},
		{Fn("window_start", C("t"), V("1 day"), V("6 hours")), timestamp("2026-03-04 05:16:07"), timestamp("2026-03-03 06:00:00"), ""},
		{Fn("window_start", C("t"), V("1 day"), V("6 hours")), timestamp("2026-03-04 06:00:00"), timestamp("2026-03-04 06:00:00"), ""},
		{Fn("window_start", C("t"), V("1 day"), V("-18 hours")), timestamp("2026-03-04 05:16:07"), timestamp("2026-03-03 06:00:00"), ""},
		{Fn("window_start", C("t"), V("7 days")), timestamp("1969-12-31 23:00:00"), timestamp("1969-12-25 00:00:00"), ""},
		{Fn("window_start", C("t"), V("1 hour 30 minutes")), timestamp("1969-12-31 23:00:00"), timestamp("1969-12-31 22:30:00"), ""},
		{Fn("window_start", C("t"), V("10 minutes")), row.Null(), row.Null(), ""},
		{Fn("window_start", C("d"), V("1 hour")), row.Null(), row.Null(), ""},
		{Fn("window_start", C("t"), V("0 minutes")), row.Null(), row.Null(), "more than zero"},
		{Fn("window_start", C("t"), V("1 month")), row.Null(), row.Null(), "no fixed length"},
		{Fn("window_start", C("t"), V(10)), row.Null(), row.Null(), "an interval written as a string"},
		{Fn("window_start", C("t"), C("t")), row.Null(), row.Null(), "must be a constant"},
		{Fn("window_start", V(1), V("1 hour")), row.Null(), row.Null(), "a date or timestamp"},
	}
	for _, test := range tests {
		bound, err := bindExpr(test.call, relOf(input, "x"))
		if test.wantFails != "" {
			if err == nil || !strings.Contains(err.Error(), test.wantFails) {
				t.Errorf("%s: got %v, want an error with %q", test.call, err, test.wantFails)
			}
			continue
		}
		if err != nil {
			t.Fatalf("%s: %v", test.call, err)
		}
		if bound.kind != row.KindTimestamp {
			t.Errorf("%s: kind %s", test.call, bound.kind)
		}
		got := bound.eval(row.Make(test.moment, row.Null()))
		if row.Compare(got, test.want) != 0 || got.IsNull() != test.want.IsNull() {
			t.Errorf("%s at %v: got %v, want %v", test.call, test.moment, got, test.want)
		}
	}
	dateCall := must(bindExpr(Fn("window_end", C("d"), V("12 hours")), relOf(input, "x")))
	if got, want := dateCall.eval(row.Make(row.Null(), date(2026, 3, 4))), timestamp("2026-03-04 12:00:00"); row.Compare(got, want) != 0 {
		t.Errorf("window_end of a date: got %v, want %v", got, want)
	}
}

// TestWindowKeepsTheWatermark checks that a window of a column a watermark
// bounds is bounded too, so an aggregate grouped by it drops old windows.
func TestWindowKeepsTheWatermark(t *testing.T) {
	for _, call := range []Expr{
		Fn("window_start", C("ts"), V("10 minutes")),
		Fn("window_end", C("ts"), V("10 minutes"), V("1 minute")),
	} {
		if !monotonic(call) {
			t.Errorf("%s is not monotonic", call)
		}
	}
	if monotonic(Fn("window_start", Fn("lower", C("ts")), V("10 minutes"))) {
		t.Error("window_start(lower(ts)) is monotonic")
	}
}

// At each exact slide boundary two windows are open. The oldest is still
// accepting events and the one ending here must already be gone.
func TestSlidingWindowWatermark(t *testing.T) {
	const minute = 60_000_000
	source := &memSource{name: "events", schema: schema("ts timestamp")}
	events := &Table{Name: "accepted", Kind: StreamingTable, Query: Scan{Source: source}, Watermark: &Watermark{Column: "ts"}}
	input, start, end := SlidingWindow(Scan{Table: "accepted"}, Pos{}, C("ts"), V("10 minutes"), V("5 minutes"), V("1 minute"))
	counts := mv("counts", Aggregate{Input: input, Keys: []Item{{Expr: start, Name: "start"}, {Expr: end, Name: "end"}}, Aggs: []Agg{{Func: AggCount, Name: "n"}}})
	program := compileT(t, pipe(events, counts))
	run := newRunner(t, program)
	var saver snapshotter
	stamp := func(minutes int64) row.Value { return row.TimestampMicros(minutes * minute) }
	want := bag{}
	for epoch := range 60 {
		now := int64(epoch)*5 - 49
		rows := []row.Row{R(stamp(now))}
		if epoch > 0 {
			rows = append(rows, R(stamp(now-6)))
		}
		run.mustStep(map[string]Batch{"events": ins(source.schema, rows...)})
		if epoch > 0 {
			delete(want, R(stamp(now-5), stamp(now+5), 1))
		}
		want[R(stamp(now-5), stamp(now+5), min(2, epoch+1))] = 1
		want[R(stamp(now), stamp(now+10), 1)] = 1
		if got := run.rows("counts"); !slices.Equal(got, bagText(want)) {
			t.Fatalf("epoch %d got %v want %v", epoch, got, bagText(want))
		}
		if got := stateOf(run.g, "group"); got != 2 {
			t.Fatalf("epoch %d holds %d groups, want 2", epoch, got)
		}
		saver.save(t, run.g)
		if epoch%15 == 7 {
			run.g = program.NewGraph()
			saver.restore(t, run.g)
		}
	}
}

func TestSlidingWindowFanout(t *testing.T) {
	source := &memSource{name: "events", schema: schema("ts timestamp")}
	input, _, _ := SlidingWindow(Scan{Source: source}, Pos{}, C("ts"), V("1 day"), V("1 microsecond"))
	if _, err := Compile(t.Context(), pipe(mv("many", input))); err == nil || !strings.Contains(err.Error(), "increase the slide") {
		t.Fatalf("unexpected error %v", err)
	}
}
