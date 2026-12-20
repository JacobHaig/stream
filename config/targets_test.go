package config

import (
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"
)

const targetsYAML = `name: shop
storage: ./_lake
server:
  address: 127.0.0.1:8081
  dashboard: true
  tokens:
    alice: ${ALICE_TOKEN}
compute:
  large:
    description: the big host
    parallelism: 8
    max_concurrent_updates: 1
defaults:
  trigger: { every: 10s }
  parameters:
    region: us
    min_amount: { type: decimal, default: "10.50" }
  retries: { count: 3, backoff: 30s }
pipelines:
  - name: ingest
    sql: pipelines/ingest
    compute: large
    parameters:
      limit: { type: int, default: 5 }
  - sql: pipelines/report.sql
    trigger: manual
targets:
  dev:
    storage: ./_dev
  prod:
    storage: s3://lake/shop
    checkpoints: s3://lake/_checkpoints
    saved_settings: refuse
    server:
      address: 0.0.0.0:8081
      tokens:
        deploy: ${DEPLOY_TOKEN}
    compute:
      large:
        max_concurrent_updates: 4
      small:
        parallelism: 1
    defaults:
      trigger: { cron: "@hourly" }
      parameters:
        region: eu
    pipelines:
      ingest:
        parameters:
          limit: 50
        retries: { count: 1 }
      report:
        compute: small
`

func TestTargetOverlay(t *testing.T) {
	lookup := env("ALICE_TOKEN", "a-secret", "DEPLOY_TOKEN", "d-secret")
	t.Run("no target", func(t *testing.T) {
		cfg, err := parse([]byte(targetsYAML), "stream.yaml", lookup, "")
		if err != nil {
			t.Fatal(err)
		}
		if cfg.Target != "" || !slices.Equal(cfg.Targets, []string{"dev", "prod"}) {
			t.Fatalf("target %q, targets %v", cfg.Target, cfg.Targets)
		}
		if cfg.Storage != "./_lake" || cfg.SavedSettings != SavedSettingsAllow || cfg.Server.Address != "127.0.0.1:8081" {
			t.Fatalf("the file as written changed: %+v", cfg)
		}
		if ingest := cfg.Pipeline("ingest"); ingest.Parameters["limit"] != "5" || ingest.Trigger.Every != 10*time.Second {
			t.Fatalf("ingest: %+v", ingest.Settings)
		}
	})
	t.Run("dev changes only storage", func(t *testing.T) {
		cfg, err := parse([]byte(targetsYAML), "stream.yaml", lookup, "dev")
		if err != nil {
			t.Fatal(err)
		}
		if cfg.Target != "dev" || cfg.Storage != "./_dev" || cfg.Checkpoints != "./_dev/_checkpoints" {
			t.Fatalf("target %q storage %q checkpoints %q", cfg.Target, cfg.Storage, cfg.Checkpoints)
		}
	})
	cfg, err := parse([]byte(targetsYAML), "stream.yaml", lookup, "prod")
	if err != nil {
		t.Fatal(err)
	}
	ingest, report := cfg.Pipeline("ingest"), cfg.Pipeline("report")
	large, small := cfg.Pool("large"), cfg.Pool("small")
	for _, check := range []struct {
		what      string
		got, want any
	}{
		{"target", cfg.Target, "prod"},
		{"storage", cfg.Storage, "s3://lake/shop"},
		{"checkpoints", cfg.Checkpoints, "s3://lake/_checkpoints"},
		{"saved_settings", cfg.SavedSettings, SavedSettingsRefuse},
		{"server.address", cfg.Server.Address, "0.0.0.0:8081"},
		{"server.dashboard is kept", cfg.Server.Dashboard, true},
		// tokens replace whole: prod does not keep alice's token.
		{"server.tokens", len(cfg.Server.Tokens) == 1 && cfg.Server.Tokens[0].Name == "deploy", true},
		{"a pool merges key by key", large.MaxConcurrentUpdates, 4},
		{"the pool keeps its parallelism", large.Parallelism, 8},
		{"the pool keeps its description", large.Description, "the big host"},
		{"a new pool", small != nil && small.Parallelism == 1, true},
		// The trigger replaces whole: cron, with no every left over.
		{"defaults.trigger", cfg.Defaults.Trigger, Trigger{Kind: TriggerCron, Cron: "@hourly"}},
		{"defaults.parameters merge", cfg.Defaults.Parameters["region"], "eu"},
		{"the declared type stays", cfg.Defaults.ParameterTypes["min_amount"], TypeDecimal},
		{"a pipeline inherits the target's defaults", ingest.Trigger.Kind, TriggerCron},
		{"a short value keeps the pipeline's type", ingest.ParameterTypes["limit"], TypeInt},
		{"the pipeline's value", ingest.Parameters["limit"], "50"},
		{"the inherited parameter", ingest.Parameters["region"], "eu"},
		// retries replace whole: no backoff from the defaults.
		{"retries replace whole", ingest.Retries.Backoff, time.Duration(0)},
		{"retries count", *ingest.Retries.Count, 1},
		{"the pipeline's own trigger wins over the target's defaults", report.Trigger.Kind, TriggerManual},
		{"a pipeline's pool", report.Compute, "small"},
		{"the SQL is the file's", report.SQL, []string{"pipelines/report.sql"}},
	} {
		if !equalValues(check.got, check.want) {
			t.Errorf("%s: got %#v, want %#v", check.what, check.got, check.want)
		}
	}
}

func equalValues(got, want any) bool {
	if left, ok := got.([]string); ok {
		right, _ := want.([]string)
		return slices.Equal(left, right)
	}
	return got == want
}

func TestTargetErrors(t *testing.T) {
	base := "pipelines:\n  - name: ingest\n    sql: pipelines/ingest\n"
	for _, test := range []struct {
		name, src, target, want string
	}{
		{"unknown target", base + "targets:\n  dev: { storage: ./dev }\n", "prod", `unknown target "prod" (targets: dev)`},
		{"no targets", base, "prod", `target "prod": the file has no targets`},
		{"bad target name", base + "targets:\n  1st: {}\n", "", `target name "1st" must start with a letter`},
		{"unknown key", base + "targets:\n  prod:\n    storag: s3://lake\n", "prod", `6:5: unknown key "storag" in targets.prod; did you mean "storage"?`},
		{"unknown key in a target not chosen", base + "targets:\n  prod:\n    storag: s3://lake\n", "", `unknown key "storag" in targets.prod`},
		{"rename the project", base + "targets:\n  prod:\n    name: other\n", "", `targets.prod.name: a target cannot rename the project`},
		{"nested targets", base + "targets:\n  prod:\n    targets: {}\n", "", `a target cannot hold targets`},
		{"unknown pipeline", base + "targets:\n  prod:\n    pipelines:\n      ingset: { priority: 1 }\n", "", `targets.prod.pipelines: the file has no pipeline "ingset"; did you mean "ingest"?`},
		{"a list of pipelines", base + "targets:\n  prod:\n    pipelines:\n      - name: ingest\n", "", `targets.prod.pipelines must be a mapping of pipeline names to settings`},
		{"change the SQL", base + "targets:\n  prod:\n    pipelines:\n      ingest: { sql: other }\n", "prod", `targets.prod.pipelines.ingest.sql: a target cannot rename a pipeline or change its SQL`},
		{"unknown setting in a target not chosen", base + "targets:\n  dev: {}\n  prod:\n    pipelines:\n      ingest: { trigerr: manual }\n", "dev", `unknown key "trigerr" in targets.prod.pipelines.ingest; did you mean "trigger"?`},
		{"unknown setting in defaults", base + "targets:\n  prod:\n    defaults: { paralelism: 2 }\n", "", `unknown key "paralelism" in targets.prod.defaults`},
		{"unknown key deeper in a target", base + "targets:\n  prod:\n    server: { adress: 1.2.3.4:80 }\n", "", `unknown key "adress" in server`},
		{"a bad value points at the target", base + "targets:\n  prod:\n    defaults:\n      parallelism: lots\n", "prod", `7:20: targets.prod.defaults.parallelism must be a whole number`},
		{"an unknown pool of the target", base + "targets:\n  prod:\n    defaults: { compute: huge }\n", "prod", `defaults.compute: unknown compute pool "huge"`},
		{"saved_settings", base + "saved_settings: never\n", "", `saved_settings must be one of allow, refuse`},
	} {
		t.Run(test.name, func(t *testing.T) {
			_, err := parse([]byte(test.src), "stream.yaml", env(), test.target)
			if err == nil || !strings.Contains(err.Error(), test.want) {
				t.Fatalf("got %v, want an error with %q", err, test.want)
			}
		})
	}
	t.Run("one report of an unknown key of the file", func(t *testing.T) {
		_, err := parse([]byte(base+"storag: x\ntargets:\n  dev: {}\n  prod: {}\n"), "stream.yaml", env(), "")
		if err == nil || strings.Count(err.Error(), `unknown key "storag"`) != 1 {
			t.Fatalf("got %v, want the unknown key once", err)
		}
	})
	t.Run("a target not chosen reads no variables", func(t *testing.T) {
		src := base + "targets:\n  prod:\n    storage: ${PROD_LAKE}\n    defaults: { parallelism: ${PROD_WORKERS} }\n"
		if _, err := parse([]byte(src), "stream.yaml", env(), ""); err != nil {
			t.Fatalf("a target that is not chosen must not need its variables: %v", err)
		}
		if _, err := parse([]byte(src), "stream.yaml", env(), "prod"); err == nil || !strings.Contains(err.Error(), "PROD_LAKE") {
			t.Fatalf("the chosen target needs its variables, got %v", err)
		}
	})
}

// TestTargetFromEnvironment checks STREAM_TARGET, and that WithTarget wins
// over it.
func TestTargetFromEnvironment(t *testing.T) {
	dir := t.TempDir()
	write(t, filepath.Join(dir, "pipelines", "ingest", "a.sql"), "CREATE TABLE a AS SELECT 1 AS x;")
	write(t, filepath.Join(dir, "stream.yaml"), "pipelines:\n  - sql: pipelines/ingest\ntargets:\n  prod: { storage: ./prod-lake }\n")
	t.Setenv(TargetEnv, "prod")
	cfg, err := Load(filepath.Join(dir, "stream.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Target != "prod" || cfg.Storage != filepath.Join(dir, "prod-lake") {
		t.Fatalf("STREAM_TARGET: target %q storage %q", cfg.Target, cfg.Storage)
	}
	if cfg, err = Discover(dir, WithTarget("")); err != nil || cfg.Target != "" || cfg.Storage != filepath.Join(dir, DefaultStorage) {
		t.Fatalf("WithTarget(\"\") must apply the file as written: %v %+v", err, cfg)
	}
	if _, err := Parse([]byte("storage: x\n")); err != nil {
		t.Fatalf("Parse must not read STREAM_TARGET: %v", err)
	}
	empty := t.TempDir()
	write(t, filepath.Join(empty, "a", "a.sql"), "CREATE TABLE a AS SELECT 1 AS x;")
	if _, err := Discover(empty); err == nil || !strings.Contains(err.Error(), "has no stream.yaml") {
		t.Fatalf("a folder with no config file and STREAM_TARGET: got %v", err)
	}
}

// TestTargetFolderDiscovery checks a target's pipelines key in a project
// that finds its pipelines from the folder layout.
func TestTargetFolderDiscovery(t *testing.T) {
	dir := t.TempDir()
	write(t, filepath.Join(dir, "ingest", "a.sql"), "CREATE TABLE a AS SELECT 1 AS x;")
	write(t, filepath.Join(dir, "report", "b.sql"), "CREATE TABLE b AS SELECT 1 AS x;")
	write(t, filepath.Join(dir, "stream.yaml"), "defaults: { trigger: { every: 5s } }\ntargets:\n  prod:\n    pipelines:\n      report: { trigger: manual }\n  typo:\n    pipelines:\n      reprot: { trigger: manual }\n")
	cfg, err := Discover(dir, WithTarget("prod"))
	if err != nil {
		t.Fatal(err)
	}
	if got := cfg.Pipeline("report").Trigger.Kind; got != TriggerManual {
		t.Fatalf("report: trigger %s, want manual", got)
	}
	if got := cfg.Pipeline("ingest").Trigger; got.Every != 5*time.Second {
		t.Fatalf("ingest: trigger %v, want every 5s", got)
	}
	if _, err := Discover(dir, WithTarget("typo")); err == nil || !strings.Contains(err.Error(), `the folders hold no pipeline "reprot"`) {
		t.Fatalf("got %v, want an error for the unknown pipeline", err)
	}
}

func write(t *testing.T, path, text string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte(text), 0o644); err != nil {
		t.Fatal(err)
	}
}
