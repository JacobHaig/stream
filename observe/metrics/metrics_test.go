package metrics

import (
	"math"
	"strings"
	"sync"
	"testing"
)

func TestExpositionGolden(t *testing.T) {
	reg := NewRegistry()
	rows := reg.Counter("stream_flow_rows_written_total", "Changes written.\nPer table.", "pipeline", "table", "sign")
	rows.With("shop", "orders", "added").Add(12)
	rows.With("shop", "orders", "removed").Add(2)
	rows.With("a\"b", `c\d`, "x\ny").Inc()
	g := reg.Gauge("stream_source_backlog", "Files waiting.", "pipeline", "source")
	g.With("shop", "raw").Set(3)
	g.With("shop", "raw").Add(-1)
	h := reg.Histogram("stream_update_duration_seconds", "Update duration.", []float64{0.1, 1, 10}, "pipeline")
	h.With("shop").Observe(0.05)
	h.With("shop").Observe(0.1) // on a bound: counts in that bucket
	h.With("shop").Observe(5)
	h.With("shop").Observe(100)
	reg.GaugeFunc("go_goroutines", "Goroutines.", func() float64 { return 7 })
	reg.Gauge("empty_gauge", "No series.")
	n := 0
	reg.OnCollect(func() { n++ })

	var b strings.Builder
	if err := reg.WriteText(&b); err != nil {
		t.Fatal(err)
	}
	want := `# HELP empty_gauge No series.
# TYPE empty_gauge gauge
# HELP go_goroutines Goroutines.
# TYPE go_goroutines gauge
go_goroutines 7
# HELP stream_flow_rows_written_total Changes written.\nPer table.
# TYPE stream_flow_rows_written_total counter
stream_flow_rows_written_total{pipeline="a\"b",table="c\\d",sign="x\ny"} 1
stream_flow_rows_written_total{pipeline="shop",table="orders",sign="added"} 12
stream_flow_rows_written_total{pipeline="shop",table="orders",sign="removed"} 2
# HELP stream_source_backlog Files waiting.
# TYPE stream_source_backlog gauge
stream_source_backlog{pipeline="shop",source="raw"} 2
# HELP stream_update_duration_seconds Update duration.
# TYPE stream_update_duration_seconds histogram
stream_update_duration_seconds_bucket{pipeline="shop",le="0.1"} 2
stream_update_duration_seconds_bucket{pipeline="shop",le="1"} 2
stream_update_duration_seconds_bucket{pipeline="shop",le="10"} 3
stream_update_duration_seconds_bucket{pipeline="shop",le="+Inf"} 4
stream_update_duration_seconds_sum{pipeline="shop"} 105.15
stream_update_duration_seconds_count{pipeline="shop"} 4
`
	if got := b.String(); got != want {
		t.Errorf("exposition:\n%s\nwant:\n%s", got, want)
	}
	if n != 1 {
		t.Errorf("OnCollect ran %d times, want 1", n)
	}
}

func TestFormatFloat(t *testing.T) {
	for v, want := range map[float64]string{1: "1", 0.25: "0.25", 1e21: "1e+21", math.Inf(1): "+Inf", math.Inf(-1): "-Inf"} {
		if got := FormatFloat(v); got != want {
			t.Errorf("FormatFloat(%v) = %q, want %q", v, got, want)
		}
	}
	if FormatFloat(math.NaN()) != "NaN" {
		t.Error("NaN")
	}
}

func TestConcurrentAndPanics(t *testing.T) {
	reg := NewRegistry()
	c := reg.Counter("c_total", "c", "l")
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			for range 1000 {
				c.With("x").Inc()
			}
		})
	}
	wg.Wait()
	if v := c.With("x").Value(); v != 8000 {
		t.Errorf("counter = %v, want 8000", v)
	}
	mustPanic(t, "duplicate", func() { reg.Counter("c_total", "again") })
	mustPanic(t, "bad name", func() { reg.Gauge("1bad", "x") })
	mustPanic(t, "bad label", func() { reg.Gauge("ok", "x", "le") })
	mustPanic(t, "label count", func() { c.With("a", "b") })
	mustPanic(t, "negative", func() { c.With("x").Add(-1) })
}

func mustPanic(t *testing.T, name string, f func()) {
	t.Helper()
	defer func() {
		if recover() == nil {
			t.Errorf("%s: no panic", name)
		}
	}()
	f()
}
