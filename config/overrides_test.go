package config

import (
	"strings"
	"testing"
)

const poolsYAML = `compute:
  small: { description: laptop, parallelism: 2, memory_bound: 64MiB }
  large: { parallelism: 8, max_concurrent_updates: 1 }
defaults:
  compute: small
  parameters: { region: us, rows: "10" }
pipelines:
  - name: one
    sql: one
    parameters: { region: eu }
  - name: two
    sql: two
    compute: large
    parallelism: 3
`

func TestComputePoolsAndParameters(t *testing.T) {
	cfg, err := Parse([]byte(poolsYAML))
	if err != nil {
		t.Fatal(err)
	}
	if pools := cfg.Pools(); len(pools) != 3 || pools[0].Name != DefaultPool || pools[1].Description != "laptop" || pools[2].MaxConcurrentUpdates != 1 {
		t.Fatalf("pools: %+v", pools)
	}
	one, err := cfg.Effective(cfg.Pipeline("one"))
	if err != nil {
		t.Fatal(err)
	}
	if one.Compute != "small" || one.Parallelism != 2 || one.Ingestion.MemoryBound != 64<<20 ||
		one.Parameters["region"] != "eu" || one.Parameters["rows"] != "10" {
		t.Fatalf("one: %+v", one.Settings)
	}
	if cfg.Defaults.Parameters["region"] != "us" {
		t.Fatalf("a pipeline's parameter changed the defaults: %v", cfg.Defaults.Parameters)
	}
	two, _ := cfg.Effective(cfg.Pipeline("two"))
	if two.Compute != "large" || two.Parallelism != 3 {
		t.Fatalf("two: the file's parallelism wins over the pool's: %+v", two.Settings)
	}
	large, zero := "large", 0
	moved, err := cfg.Effective(cfg.Pipeline("one"), Overrides{Compute: &large, Parameters: map[string]string{"rows": "5"}})
	if err != nil || moved.Parallelism != 8 || moved.Parameters["rows"] != "5" || moved.Parameters["region"] != "eu" {
		t.Fatalf("overridden: %+v %v", moved, err)
	}
	cleared, _ := cfg.Effective(cfg.Pipeline("two"), Overrides{Parallelism: &zero})
	if cleared.Parallelism != 8 {
		t.Fatalf("parallelism 0 hands it back to the pool: %d", cleared.Parallelism)
	}
	if got := strings.TrimSpace(string(cfg.YAML())); !strings.Contains(got, "max_concurrent_updates: 1") || !strings.Contains(got, `region: "eu"`) {
		t.Fatalf("YAML:\n%s", got)
	}
}

func TestPoolAndParameterErrors(t *testing.T) {
	for _, testCase := range []struct{ yaml, want string }{
		{"pipelines: [{ name: one, sql: one, compute: huge }]\n", `unknown compute pool "huge"`},
		{"compute: { 1x: {} }\n", "must start with a letter"},
		{"compute: { big: { cores: 2 } }\n", `unknown key "cores"`},
		{"defaults: { parameters: { pipeline.name: x } }\n", "reserved"},
		{"defaults: { parameters: [a] }\n", "must be a mapping"},
		{"pipelines: [{ name: _settings, sql: one }]\n", "reserved"},
	} {
		_, err := Parse([]byte(testCase.yaml))
		if err == nil || !strings.Contains(err.Error(), testCase.want) {
			t.Errorf("%q: %v, want %q", testCase.yaml, err, testCase.want)
		}
	}
}

func TestCheckOverrides(t *testing.T) {
	cfg, err := Parse([]byte(poolsYAML))
	if err != nil {
		t.Fatal(err)
	}
	bad, negative, bound := "sometimes", -1, "lots"
	err = cfg.CheckOverrides(Overrides{
		Trigger:       &TriggerSpec{Kind: "every"},
		RefreshPolicy: &bad, Parallelism: &negative,
		Ingestion:  &IngestionOverrides{MemoryBound: &bound},
		Parameters: map[string]string{"x": "two\nlines"},
	})
	for _, want := range []string{"trigger: trigger every needs every", "refresh_policy", "parallelism", "ingestion.memory_bound", "line break"} {
		if err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("CheckOverrides: %v, want %q", err, want)
		}
	}
	for _, spec := range []TriggerSpec{{Kind: "every", Every: "30s"}, {Kind: "on_arrival", Every: "250ms", Settle: "2s"},
		{Kind: "cron", Cron: "@daily", Timezone: "Europe/Paris"}, {Kind: "manual"}, {Kind: "continuous"}} {
		trigger, err := spec.Trigger()
		if err != nil || trigger.Spec() != spec {
			t.Errorf("%+v: round trip %+v, %v", spec, trigger.Spec(), err)
		}
	}
	if _, err := (TriggerSpec{Kind: "manual", Every: "1s"}).Trigger(); err == nil {
		t.Error("manual with an interval is accepted")
	}
}
