package config

import (
	"slices"
	"strings"
	"testing"
	"time"
)

const operationsYAML = `defaults:
  timeout: 30m
  retries: { count: 3, backoff: 10s, max_backoff: 5m, on: [source, timeout] }
pipelines:
  - name: one
    sql: one
  - name: two
    sql: two
    timeout: 0
    retries: { count: 0 }
    priority: 5
`

// TestOperationsSettings: timeout, retries and priority are read from the
// defaults and from a pipeline, and a pipeline's own retries replace the
// defaults' whole.
func TestOperationsSettings(t *testing.T) {
	cfg, err := Parse([]byte(operationsYAML))
	if err != nil {
		t.Fatal(err)
	}
	one, two := cfg.Pipeline("one"), cfg.Pipeline("two")
	if one.Timeout != 30*time.Minute || one.Retries.Count == nil || *one.Retries.Count != 3 ||
		one.Retries.Backoff != 10*time.Second || one.Retries.MaxBackoff != 5*time.Minute ||
		!slices.Equal(one.Retries.Kinds, []string{"source", "timeout"}) || one.Priority != 0 {
		t.Fatalf("one: %+v", one.Settings)
	}
	if two.Timeout != 0 || two.Retries.Count == nil || *two.Retries.Count != 0 || two.Retries.Backoff != 0 ||
		len(two.Retries.Kinds) != 0 || two.Priority != 5 {
		t.Fatalf("two: its own retries replace the defaults whole: %+v", two.Settings)
	}
	*one.Retries.Count = 9
	if *cfg.Defaults.Retries.Count != 3 {
		t.Fatal("a pipeline's retries share memory with the defaults")
	}
	*one.Retries.Count = 3
	again, err := Parse(cfg.YAML())
	if err != nil {
		t.Fatalf("YAML does not parse back: %v\n%s", err, cfg.YAML())
	}
	if !again.Pipeline("one").Retries.Equal(one.Retries) || again.Pipeline("two").Priority != 5 ||
		again.Pipeline("one").Timeout != 30*time.Minute {
		t.Fatalf("round trip lost the operations settings:\n%s", cfg.YAML())
	}
}

func TestOperationsSettingsErrors(t *testing.T) {
	for _, test := range []struct{ yaml, want string }{
		{"defaults: { timeout: soon }", "defaults.timeout"},
		{"defaults: { retries: { on: [nope] } }", `unknown failure kind "nope"`},
		{"defaults: { retries: { count: -1 } }", "defaults.retries.count must be at least 0"},
		{"defaults: { retries: { backoff: 1m, max_backoff: 10s } }", "max_backoff (10s) is less than backoff (1m)"},
		{"defaults: { retries: { tries: 3 } }", `unknown key "tries"`},
		{"defaults: { priority: high }", "defaults.priority must be a whole number"},
	} {
		_, err := Parse([]byte(test.yaml))
		if err == nil || !strings.Contains(err.Error(), test.want) {
			t.Errorf("%s: err = %v, want %q", test.yaml, err, test.want)
		}
	}
}

// TestOperationsOverrides: the saved layer sets and clears the timeout,
// replaces the retries whole and sets the priority.
func TestOperationsOverrides(t *testing.T) {
	cfg, err := Parse([]byte(operationsYAML))
	if err != nil {
		t.Fatal(err)
	}
	none, hour, count, priority := "0", "1h", 1, -2
	effective, err := cfg.Effective(cfg.Pipeline("one"), Overrides{Timeout: &hour, Priority: &priority},
		Overrides{Retries: &RetrySpec{Count: &count}})
	if err != nil {
		t.Fatal(err)
	}
	if effective.Timeout != time.Hour || effective.Priority != -2 || *effective.Retries.Count != 1 ||
		effective.Retries.Backoff != 0 || len(effective.Retries.Kinds) != 0 {
		t.Fatalf("effective: %+v", effective.Settings)
	}
	cleared, _ := cfg.Effective(cfg.Pipeline("one"), Overrides{Timeout: &none})
	if cleared.Timeout != 0 {
		t.Fatalf("timeout 0 must clear the timeout: %s", cleared.Timeout)
	}
	bad := "-5m"
	err = cfg.CheckOverrides(Overrides{Timeout: &bad, Retries: &RetrySpec{Kinds: []string{"waiting"}}})
	if err == nil || !strings.Contains(err.Error(), "timeout") || !strings.Contains(err.Error(), `unknown failure kind "waiting"`) {
		t.Fatalf("CheckOverrides = %v", err)
	}
	merged := Overrides{Priority: &priority}.On(Overrides{Timeout: &hour})
	if merged.Priority == nil || merged.Timeout == nil || merged.IsZero() {
		t.Fatalf("On lost a field: %+v", merged)
	}
}
