package budget_test

import (
	"strings"
	"testing"
	"time"

	"github.com/uhstray-io/stream/budget"
)

func TestParseValuePerUnit(t *testing.T) {
	for _, test := range []struct {
		dimension budget.Dimension
		text      string
		want      float64
	}{
		{budget.CPU, "30s", 30},
		{budget.CPU, "10m", 600},
		{budget.CPU, "2h", 7200},
		{budget.CPU, "1d", 86400},
		{budget.CPU, "1h30m", 5400},
		{budget.EpochDuration, "500ms", 0.5},
		{budget.Memory, "512MiB", 512 << 20},
		{budget.Memory, "2GiB", 2 << 30},
		{budget.Storage, "100MB", 1e8},
		{budget.Storage, "1024", 1024},
		{budget.EgressBytes, "1TiB", 1 << 40},
		{budget.RowsPerEpoch, "1_000_000", 1e6},
		{budget.S3Requests, "50000", 50000},
	} {
		got, err := budget.ParseValue(test.dimension, test.text)
		if err != nil {
			t.Errorf("%s %q: %v", test.dimension, test.text, err)
			continue
		}
		if got != test.want {
			t.Errorf("%s %q = %v, want %v", test.dimension, test.text, got, test.want)
		}
	}
}

func TestParseValueRejectsUnknownUnits(t *testing.T) {
	for _, test := range []struct {
		dimension budget.Dimension
		text      string
		contains  string
	}{
		{budget.Memory, "512gigs", "unknown unit"},
		{budget.CPU, "30 s", "remove the spaces"},
		{budget.CPU, "30", "has no unit"},
		{budget.CPU, "30x", "unknown unit"},
		{budget.RowsPerEpoch, "many", "write a count"},
		{budget.Memory, "MiB", "expected a number"},
	} {
		_, err := budget.ParseValue(test.dimension, test.text)
		if err == nil {
			t.Errorf("%s %q: want an error", test.dimension, test.text)
			continue
		}
		if !strings.Contains(err.Error(), test.contains) {
			t.Errorf("%s %q: error %q does not mention %q", test.dimension, test.text, err, test.contains)
		}
	}
	if _, err := budget.ParseValue("disk", "1"); err == nil || !strings.Contains(err.Error(), "unknown budget dimension") {
		t.Errorf("unknown dimension: got %v", err)
	}
}

func TestValidateNamesTheField(t *testing.T) {
	for _, test := range []struct {
		name     string
		limit    budget.Limit
		contains string
	}{
		{"negative", budget.Limit{Dimension: budget.CPU, Window: budget.Day, Value: -1, Action: budget.Warn, WarnRatio: 0.8}, "budget.cpu.limit must be more than 0"},
		{"zero", budget.Limit{Dimension: budget.CPU, Window: budget.Day, Value: 0, Action: budget.Warn, WarnRatio: 0.8}, "budget.cpu.limit must be more than 0"},
		{"window", budget.Limit{Dimension: budget.CPU, Window: "week", Value: 1, Action: budget.Warn, WarnRatio: 0.8}, "budget.cpu.window must be one of"},
		{"action", budget.Limit{Dimension: budget.CPU, Window: budget.Day, Value: 1, Action: "stop", WarnRatio: 0.8}, "budget.cpu.action must be one of"},
		{"warn above 100%", budget.Limit{Dimension: budget.CPU, Window: budget.Day, Value: 1, Action: budget.Warn, WarnRatio: 1.2}, "budget.cpu.warn_at must be more than 0% and at most 100%"},
		{"warn zero", budget.Limit{Dimension: budget.CPU, Window: budget.Day, Value: 1, Action: budget.Warn, WarnRatio: 0}, "budget.cpu.warn_at"},
		{"dimension", budget.Limit{Dimension: "disk", Window: budget.Day, Value: 1, Action: budget.Warn, WarnRatio: 0.8}, "unknown dimension"},
		{"auto resume per epoch", budget.Limit{Dimension: budget.Memory, Window: budget.Epoch, Value: 1, Action: budget.Pause, WarnRatio: 0.8, AutoResume: true}, "auto_resume needs a window that resets"},
		{"auto resume without pause", budget.Limit{Dimension: budget.CPU, Window: budget.Day, Value: 1, Action: budget.Warn, WarnRatio: 0.8, AutoResume: true}, "auto_resume only applies to the pause action"},
	} {
		t.Run(test.name, func(t *testing.T) {
			err := test.limit.Validate()
			if err == nil {
				t.Fatalf("want an error")
			}
			if !strings.Contains(err.Error(), test.contains) {
				t.Fatalf("error %q does not mention %q", err, test.contains)
			}
		})
	}
	good := budget.Declare(budget.CPU, 60, budget.Pause)
	if err := good.Validate(); err != nil {
		t.Fatalf("a good limit: %v", err)
	}
}

func TestInheritOverridesPerDimension(t *testing.T) {
	defaults := budget.Budget{}
	defaults.Set(budget.Declare(budget.CPU, 60, budget.Warn))
	defaults.Set(budget.Declare(budget.Memory, 1<<30, budget.Pause))
	own := budget.Budget{}
	own.Set(budget.Declare(budget.Memory, 2<<30, budget.Fail))
	merged := budget.Inherit(defaults, own)
	cpu, declared := merged.Of(budget.CPU)
	if !declared || cpu.Value != 60 || cpu.Action != budget.Warn {
		t.Fatalf("cpu = %+v, %v; want the default", cpu, declared)
	}
	memory, declared := merged.Of(budget.Memory)
	if !declared || memory.Value != 2<<30 || memory.Action != budget.Fail {
		t.Fatalf("memory = %+v, %v; want the pipeline's own", memory, declared)
	}
	// The defaults are not changed by inheriting them.
	if base, _ := defaults.Of(budget.Memory); base.Value != 1<<30 {
		t.Fatalf("Inherit changed the defaults: %+v", base)
	}
}

func TestWindowStartAndEnd(t *testing.T) {
	moment := time.Date(2026, 12, 13, 14, 37, 9, 0, time.UTC)
	for _, test := range []struct {
		window     budget.Window
		start, end time.Time
	}{
		{budget.Hour, time.Date(2026, 12, 13, 14, 0, 0, 0, time.UTC), time.Date(2026, 12, 13, 15, 0, 0, 0, time.UTC)},
		{budget.Day, time.Date(2026, 12, 13, 0, 0, 0, 0, time.UTC), time.Date(2026, 12, 14, 0, 0, 0, 0, time.UTC)},
		{budget.Month, time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC), time.Date(2027, 1, 1, 0, 0, 0, 0, time.UTC)},
	} {
		if got := test.window.Start(moment); !got.Equal(test.start) {
			t.Errorf("%s start = %s, want %s", test.window, got, test.start)
		}
		if got := test.window.End(moment); !got.Equal(test.end) {
			t.Errorf("%s end = %s, want %s", test.window, got, test.end)
		}
	}
	// A local time is read as the UTC window it falls in.
	local := time.Date(2026, 12, 13, 23, 30, 0, 0, time.FixedZone("ahead", 2*3600))
	if got := budget.Day.Start(local); !got.Equal(time.Date(2026, 12, 13, 0, 0, 0, 0, time.UTC)) {
		t.Errorf("day start of a non-UTC time = %s", got)
	}
}

func TestDimensionFacts(t *testing.T) {
	if !budget.CPU.Estimated() || !budget.Memory.Estimated() {
		t.Error("cpu and memory are estimates")
	}
	for _, dimension := range []budget.Dimension{budget.Storage, budget.RowsPerEpoch, budget.S3Requests, budget.EgressBytes, budget.EpochDuration} {
		if dimension.Estimated() {
			t.Errorf("%s is counted per pipeline, so it is exact", dimension)
		}
	}
	if budget.Memory.Measure() != budget.Peak {
		t.Error("memory is a peak")
	}
	if budget.Storage.Measure() != budget.Level {
		t.Error("storage is a level")
	}
	if budget.CPU.Measure() != budget.Total {
		t.Error("cpu adds up")
	}
}
