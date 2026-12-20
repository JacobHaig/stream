package config

import (
	"path/filepath"
	"strings"
	"testing"
)

const identitiesYAML = `identities:
  ingest:
    description: reads the landing zone
    secrets: [landing_sas, API_*]
    storage: [./landing, s3://raw/shop]
  report:
    secrets: report_key
defaults:
  run_as: ingest
pipelines:
  - name: one
    sql: one
  - name: two
    sql: two
    run_as: report
  - name: three
    sql: three
    run_as: default
`

func TestIdentities(t *testing.T) {
	cfg, err := Parse([]byte(identitiesYAML))
	if err != nil {
		t.Fatal(err)
	}
	all := cfg.AllIdentities()
	if len(all) != 3 || all[0].Name != DefaultIdentity || !all[0].Open || all[1].Description != "reads the landing zone" {
		t.Fatalf("identities: %+v", all)
	}
	for _, test := range []struct {
		pipeline, identity string
	}{{"one", "ingest"}, {"two", "report"}, {"three", DefaultIdentity}} {
		effective, err := cfg.Effective(cfg.Pipeline(test.pipeline))
		if err != nil {
			t.Fatal(err)
		}
		if effective.RunAs != test.identity {
			t.Errorf("%s runs as %q, want %q", test.pipeline, effective.RunAs, test.identity)
		}
	}
	ingest := cfg.Identity("ingest")
	for _, test := range []struct {
		secret string
		want   bool
	}{{"landing_sas", true}, {"LANDING_SAS", true}, {"api_key", true}, {"api", false}, {"report_key", false}} {
		if got := ingest.AllowsSecret(test.secret); got != test.want {
			t.Errorf("ingest.AllowsSecret(%q) = %v, want %v", test.secret, got, test.want)
		}
	}
	if !cfg.Identity("").AllowsSecret("anything") || !cfg.Identity(DefaultIdentity).AllowsLocation("/anywhere") {
		t.Error("the undeclared default identity must allow everything")
	}
	if cfg.Identity("missing") != nil {
		t.Error("an unknown identity must be nil")
	}
}

func TestIdentityLocations(t *testing.T) {
	root := t.TempDir()
	identity := &Identity{Name: "ingest", Storage: []string{filepath.Join(root, "landing"), "s3://raw/shop", "mem://test/"}}
	for _, test := range []struct {
		location string
		want     bool
	}{
		{filepath.Join(root, "landing"), true},
		{filepath.Join(root, "landing", "orders"), true},
		{filepath.Join(root, "landing", "..", "secret"), false},
		{filepath.Join(root, "landing2"), false},
		{root, false},
		{"file://" + filepath.ToSlash(filepath.Join(root, "landing", "x")), true},
		{"s3://raw/shop", true},
		{"s3://raw/shop/orders/?region=eu", true},
		{"S3://raw/shop/orders", true},
		{"s3://raw/shopping", false},
		{"s3://raw", false},
		{"mem://test/x", true},
	} {
		if got := identity.AllowsLocation(test.location); got != test.want {
			t.Errorf("AllowsLocation(%q) = %v, want %v", test.location, got, test.want)
		}
	}
	if (&Identity{Name: "none"}).AllowsLocation(root) {
		t.Error("an identity with no storage must allow no location")
	}
	if !(&Identity{Name: "all", Storage: []string{AnyEntry}}).AllowsLocation("s3://any/where") {
		t.Error("* must allow every location")
	}
}

func TestIdentityErrors(t *testing.T) {
	for _, test := range []struct {
		yaml, want string
	}{
		{"defaults: { run_as: nobody }\n", `defaults.run_as: unknown identity "nobody"`},
		{"pipelines:\n  - name: one\n    sql: one\n    run_as: nobody\n", `pipeline one.run_as: unknown identity "nobody"`},
		{"identities:\n  9bad: {}\n", `identity name "9bad"`},
		{"identities:\n  ingest: { secrets: [api-key] }\n", "secret name"},
		{"identities:\n  ingest: { storage: [ftp://x/y] }\n", "unsupported URL scheme"},
		{"identities:\n  ingest: { colour: red }\n", `unknown key "colour"`},
	} {
		_, err := Parse([]byte(test.yaml))
		if err == nil || !strings.Contains(err.Error(), test.want) {
			t.Errorf("%q: got %v, want %q", test.yaml, err, test.want)
		}
	}
}

func TestRunAsOverride(t *testing.T) {
	cfg, err := Parse([]byte(identitiesYAML))
	if err != nil {
		t.Fatal(err)
	}
	report, nobody := "report", "nobody"
	effective, err := cfg.Effective(cfg.Pipeline("one"), Overrides{RunAs: &report})
	if err != nil || effective.RunAs != "report" {
		t.Fatalf("run_as override: %v, %+v", err, effective)
	}
	if err := cfg.CheckOverrides(Overrides{RunAs: &nobody}); err == nil || !strings.Contains(err.Error(), `run_as: unknown identity "nobody"`) {
		t.Fatalf("unknown identity: %v", err)
	}
	if (Overrides{RunAs: &report}).IsZero() {
		t.Fatal("an override with run_as is not zero")
	}
	if merged := (Overrides{}).On(Overrides{RunAs: &report}); merged.RunAs == nil || *merged.RunAs != "report" {
		t.Fatalf("On: %+v", merged)
	}
}

func TestIdentitiesResolveAndEncode(t *testing.T) {
	dir := t.TempDir()
	cfg, err := Parse([]byte(identitiesYAML + "  - name: four\n    sql: four\n"))
	if err != nil {
		t.Fatal(err)
	}
	cfg.resolveIdentities(dir)
	if got := cfg.Identity("ingest").Storage[0]; got != filepath.Join(dir, "landing") {
		t.Fatalf("storage resolved to %q", got)
	}
	encoded := string(cfg.YAML())
	if !strings.Contains(encoded, "identities:") || !strings.Contains(encoded, "run_as: ingest") {
		t.Fatalf("encode:\n%s", encoded)
	}
	again, err := Parse([]byte(encoded))
	if err != nil {
		t.Fatalf("parse the encoded config: %v\n%s", err, encoded)
	}
	if identity := again.Identity("ingest"); identity == nil || len(identity.Secrets) != 2 || identity.Storage[1] != "s3://raw/shop" {
		t.Fatalf("round trip: %+v", identity)
	}
}
