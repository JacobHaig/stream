package config

import (
	"strings"
	"testing"
	"time"

	"github.com/uhstray-io/stream/freshness"
)

func TestFreshnessBlock(t *testing.T) {
	cfg, err := Parse([]byte(`
defaults:
  freshness:
    measure: processing
    warn_after: 2m
    error_after: 5m
pipelines:
  - name: raw
    sql: a.sql
  - name: gold
    sql: b.sql
    freshness:
      error_after: 30m
      mode: deferred
      every: 1d
      unachievable: warn
`))
	if err != nil {
		t.Fatalf("Parse: %v", err)
	}
	want := freshness.Declaration{Measure: freshness.Processing, WarnAfter: 2 * time.Minute, ErrorAfter: 5 * time.Minute}
	if cfg.Defaults.Freshness != want {
		t.Fatalf("defaults.freshness = %#v, want %#v", cfg.Defaults.Freshness, want)
	}
	if cfg.Pipelines[0].Freshness != want {
		t.Fatalf("a pipeline with no block inherits the defaults, got %#v", cfg.Pipelines[0].Freshness)
	}
	gold := freshness.Declaration{Measure: freshness.Processing, WarnAfter: 2 * time.Minute, ErrorAfter: 30 * time.Minute,
		Mode: freshness.ModeDeferred, Every: 24 * time.Hour, Unachievable: freshness.WarnUnachievable}
	if cfg.Pipelines[1].Freshness != gold {
		t.Fatalf("gold.freshness = %#v, want %#v", cfg.Pipelines[1].Freshness, gold)
	}
}

func TestFreshnessBlockErrors(t *testing.T) {
	cases := map[string]string{
		"warn after error":  "warn_after: 10m\n    error_after: 5m",
		"unknown measure":   "measure: staleness\n    error_after: 5m",
		"event time":        "measure: event_time\n    error_after: 5m",
		"deferred no every": "error_after: 5m\n    mode: deferred",
		"unknown key":       "bound: 5m",
	}
	for name, block := range cases {
		t.Run(name, func(t *testing.T) {
			_, err := Parse([]byte("defaults:\n  freshness:\n    " + block + "\n"))
			if err == nil {
				t.Fatalf("Parse(%q) = nil, want an error", block)
			}
		})
	}
}

func TestFreshnessServiceBlock(t *testing.T) {
	cfg, err := Parse([]byte("freshness:\n  check: 2s\n  webhook: http://localhost:9999/hook\n"))
	if err != nil {
		t.Fatalf("Parse: %v", err)
	}
	if cfg.Freshness.Check != 2*time.Second || cfg.Freshness.Webhook != "http://localhost:9999/hook" {
		t.Fatalf("freshness service block = %#v", cfg.Freshness)
	}
	if _, err := Parse([]byte("freshness:\n  webhook: ftp://nope\n")); err == nil ||
		!strings.Contains(err.Error(), "http:// or https://") {
		t.Fatalf("a non-HTTP webhook must be rejected, got %v", err)
	}
	if _, err := Parse([]byte("freshness:\n  check: 0\n")); err == nil {
		t.Fatal("a zero check interval must be rejected")
	}
}

func TestFreshnessRoundTripsThroughYAML(t *testing.T) {
	// YAML writes the effective config, so the measure is spelled out
	// here too; everything else must come back unchanged.
	cfg, err := Parse([]byte(`
defaults:
  freshness:
    measure: backlog_age
    error_after: 5m
    mode: eager
`))
	if err != nil {
		t.Fatalf("Parse: %v", err)
	}
	back, err := Parse(cfg.YAML())
	if err != nil {
		t.Fatalf("Parse(YAML): %v\n%s", err, cfg.YAML())
	}
	if back.Defaults.Freshness != cfg.Defaults.Freshness {
		t.Fatalf("round trip = %#v, want %#v\n%s", back.Defaults.Freshness, cfg.Defaults.Freshness, cfg.YAML())
	}
	if back.Freshness != cfg.Freshness {
		t.Fatalf("service block round trip = %#v, want %#v", back.Freshness, cfg.Freshness)
	}
}
