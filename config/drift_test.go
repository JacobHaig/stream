package config

import (
	"strings"
	"testing"
)

const driftYAML = `compute:
  small: { parallelism: 2 }
  large: { parallelism: 4 }
defaults:
  parameters:
    region: us
pipelines:
  - name: ingest
    sql: ingest
    compute: small
    trigger: { every: 30s }
    parameters:
      limit: { type: int, default: 5 }
targets:
  prod:
    storage: s3://lake/prod
`

func savedLayer(t *testing.T) Overrides {
	t.Helper()
	compute, parallelism, mode, timeout, priority := "small", 3, "permissive", "15m", 2
	return Overrides{
		Trigger:     &TriggerSpec{Kind: "cron", Cron: "0 6 * * *", Timezone: "Europe/Paris"},
		Compute:     &compute, // the same as the file: no drift
		Parallelism: &parallelism,
		Ingestion:   &IngestionOverrides{Mode: &mode},
		Parameters:  map[string]string{"limit": "50", "region": "us"},
		Timeout:     &timeout,
		Retries:     &RetrySpec{Count: new(1), Backoff: "1m"},
		Priority:    &priority,
	}
}

// TestDrift checks which saved settings drift from the file, and which
// hold the file's value.
func TestDrift(t *testing.T) {
	cfg := mustParse(t, driftYAML, env())
	changed, same, err := cfg.Drift(cfg.Pipeline("ingest"), savedLayer(t))
	if err != nil {
		t.Fatal(err)
	}
	var settings []string
	for _, difference := range changed {
		settings = append(settings, difference.Setting)
	}
	if got := strings.Join(settings, " "); got != "trigger parallelism ingestion.mode parameters.limit timeout retries priority" {
		t.Errorf("drift: %s", got)
	}
	if got := strings.Join(same, " "); got != "compute parameters.region" {
		t.Errorf("same as the file: %s", got)
	}
	if changed[0].File != "every 30s" || changed[0].Saved != `cron "0 6 * * *" in Europe/Paris` {
		t.Errorf("trigger: %+v", changed[0])
	}
	if changed[1].File != "2" || changed[1].Saved != "3" {
		t.Errorf("parallelism: the pool's 2 is the file's value, got %+v", changed[1])
	}
	if changed, same, err := cfg.Drift(cfg.Pipeline("ingest"), Overrides{}); err != nil || len(changed)+len(same) != 0 {
		t.Errorf("an empty layer: %v %v %v", changed, same, err)
	}
}

// TestPatchRoundTrip puts the patch into stream.yaml, with no target and
// under a target, and checks that the file then gives what the saved
// layer gave, so that the saved layer has no drift left.
func TestPatchRoundTrip(t *testing.T) {
	saved := savedLayer(t)
	for _, target := range []string{"", "prod"} {
		t.Run("target "+target, func(t *testing.T) {
			cfg, err := parse([]byte(driftYAML), "stream.yaml", env(), target)
			if err != nil {
				t.Fatal(err)
			}
			patch, err := cfg.Patch(cfg.Pipeline("ingest"), saved)
			if err != nil {
				t.Fatal(err)
			}
			if patch.Target != target || len(patch.Changed) != 7 || !strings.Contains(patch.YAML, "limit: { type: int, default: \"50\" }") {
				t.Fatalf("patch: %+v", patch)
			}
			var promoted string
			if target == "" {
				if patch.Path[0] != "pipelines" || !strings.HasPrefix(strings.SplitN(patch.YAML, "pipelines:\n", 2)[1], "  - name: ingest\n") {
					t.Fatalf("no target: %+v", patch)
				}
				// The keys replace the entry's own.
				promoted = strings.Replace(driftYAML, "    compute: small\n    trigger: { every: 30s }\n    parameters:\n      limit: { type: int, default: 5 }\n",
					"    compute: small\n"+indentLines(patch.Keys, "    "), 1)
			} else {
				if !strings.Contains(patch.YAML, "targets:\n  prod:\n    pipelines:\n      ingest:\n        trigger: { cron: \"0 6 * * *\", timezone: \"Europe/Paris\" }\n") {
					t.Fatalf("under the target:\n%s", patch.YAML)
				}
				promoted = driftYAML + "    pipelines:\n      ingest:\n" + indentLines(patch.Keys, "        ")
			}
			after, err := parse([]byte(promoted), "stream.yaml", env(), target)
			if err != nil {
				t.Fatalf("the promoted file does not load: %v\n%s", err, promoted)
			}
			changed, _, err := after.Drift(after.Pipeline("ingest"), saved)
			if err != nil || len(changed) != 0 {
				t.Fatalf("drift after the promotion: %+v %v\n%s", changed, err, promoted)
			}
			if target == "" {
				if region := after.Pipeline("ingest").Parameters["region"]; region != "us" {
					t.Errorf("the entry's parameters are written whole; region is %q", region)
				}
			}
		})
	}
	cfg := mustParse(t, driftYAML, env())
	patch, err := cfg.Patch(cfg.Pipeline("ingest"), Overrides{})
	if err != nil || patch.YAML != "" || len(patch.Changed) != 0 {
		t.Errorf("no drift, no patch: %+v %v", patch, err)
	}
}

func indentLines(text, pad string) string {
	var out strings.Builder
	for line := range strings.SplitSeq(strings.TrimSuffix(text, "\n"), "\n") {
		out.WriteString(pad + line + "\n")
	}
	return out.String()
}
