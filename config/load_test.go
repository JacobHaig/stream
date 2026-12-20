package config

import (
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"
)

// tree writes files (path -> content) under a new temp folder.
func tree(t *testing.T, files map[string]string) string {
	t.Helper()
	root := t.TempDir()
	for name, content := range files {
		p := filepath.Join(root, filepath.FromSlash(name))
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, []byte(content), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	return root
}

func names(ps []*Pipeline) []string {
	var out []string
	for _, p := range ps {
		out = append(out, p.Name)
	}
	return out
}

func TestDiscoverLayout(t *testing.T) {
	t.Setenv(AuthTokenEnv, "")
	root := tree(t, map[string]string{
		"top.sql":                        "",
		"pipelines/ingest/users.sql":     "",
		"pipelines/ingest/bronze.SQL":    "",
		"pipelines/analytics/gold.sql":   "",
		"pipelines/analytics/silver.sql": "",
		"pipelines/analytics/deep/x.sql": "",
		"pipelines/analytics/notes.txt":  "",
		"_lake/t/ignored.sql":            "",
		".git/ignored.sql":               "",
		"docs/readme.md":                 "",
	})
	c, err := Discover(root)
	if err != nil {
		t.Fatal(err)
	}
	if c.Dir != root || c.Name != filepath.Base(root) {
		t.Errorf("dir %q name %q", c.Dir, c.Name)
	}
	if c.Storage != filepath.Join(root, "_lake") || c.Checkpoints != filepath.Join(root, "_lake", "_checkpoints") {
		t.Errorf("storage %q checkpoints %q", c.Storage, c.Checkpoints)
	}
	if got, want := names(c.Pipelines), []string{filepath.Base(root), "analytics", "deep", "ingest"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("pipelines %v, want %v", got, want)
	}
	an := c.Pipeline("analytics")
	if want := []string{filepath.Join(root, "pipelines/analytics/gold.sql"), filepath.Join(root, "pipelines/analytics/silver.sql")}; !reflect.DeepEqual(an.Files, want) {
		t.Errorf("analytics files %v", an.Files)
	}
	if !reflect.DeepEqual(an.SQL, []string{"pipelines/analytics"}) || !reflect.DeepEqual(an.Settings, defaultSettings()) {
		t.Errorf("analytics %+v", an)
	}
	if in := c.Pipeline("ingest"); len(in.Files) != 2 || !strings.HasSuffix(in.Files[0], "bronze.SQL") {
		t.Errorf("ingest files %v", in.Files)
	}
	// The effective config reads back the same.
	c2, err := parse(c.YAML(), "", env(), "")
	if err != nil {
		t.Fatalf("%v\n%s", err, c.YAML())
	}
	if err := c2.Resolve(root); err != nil {
		t.Fatal(err)
	}
	for i := range c.Pipelines {
		c2.Pipelines[i].Line = 0
	}
	// The effective YAML lists every pipeline explicitly. Only the
	// original folder project will pick up a new sibling on restart.
	if !c.FolderDiscovery() || c2.FolderDiscovery() {
		t.Fatal("lost the distinction between folders and an explicit pipeline list")
	}
	c.fromFolders = false
	if !reflect.DeepEqual(c, c2) {
		t.Errorf("YAML of a discovered config does not read back\n%s\n%s", dump(c), dump(c2))
	}
}

func TestDiscoverErrors(t *testing.T) {
	t.Setenv(AuthTokenEnv, "")
	root := tree(t, map[string]string{"a/x/q.sql": "", "b/x/r.sql": ""})
	_, err := Discover(root)
	if err == nil || err.Error() != "two pipelines are named x: a/x and b/x; rename one folder" {
		t.Errorf("duplicate names: %v", err)
	}
	root = tree(t, map[string]string{"readme.md": "", "_lake/x.sql": ""})
	if _, err = Discover(root); err == nil || !strings.HasPrefix(err.Error(), "no .sql files in ") {
		t.Errorf("no sql: %v", err)
	}
	root = tree(t, map[string]string{"stream.yaml": "", "stream.json": "{}", "a.sql": ""})
	if _, err = Discover(root); err == nil || !strings.HasSuffix(err.Error(), "has both stream.yaml and stream.json; keep one") {
		t.Errorf("two configs: %v", err)
	}
	if _, err = Discover(filepath.Join(root, "missing")); err == nil {
		t.Errorf("missing folder: no error")
	}
}

// TestDiscoverPlanLayout is the folder of plan §2.1.
func TestDiscoverPlanLayout(t *testing.T) {
	root := tree(t, map[string]string{
		"stream.yaml":                    planExample,
		"pipelines/ingest/bronze.sql":    "",
		"pipelines/ingest/users.sql":     "",
		"pipelines/analytics/silver.sql": "",
		"pipelines/analytics/gold.sql":   "",
	})
	c, err := Discover(root)
	if err != nil {
		t.Fatal(err)
	}
	if c.Name != "shop" || c.Storage != "s3://lake/shop" || c.Dir != root {
		t.Errorf("config %s", dump(c))
	}
	in := c.Pipeline("ingest")
	if want := []string{filepath.Join(root, "pipelines/ingest/bronze.sql"), filepath.Join(root, "pipelines/ingest/users.sql")}; !reflect.DeepEqual(in.Files, want) {
		t.Errorf("ingest files %v", in.Files)
	}
	if in.Trigger.Every != 30*time.Second || c.Pipeline("analytics").Trigger.Every != time.Minute {
		t.Errorf("triggers %v %v", in.Trigger, c.Pipeline("analytics").Trigger)
	}
}

func TestLoadNoPipelinesKey(t *testing.T) {
	root := tree(t, map[string]string{
		"stream.yml": "storage: ./data\ndefaults: { trigger: manual }\nserver: { metrics: false }\n",
		"p/a.sql":    "",
		"data/x.sql": "", // the storage folder is not a pipeline
	})
	c, err := Discover(root)
	if err != nil {
		t.Fatal(err)
	}
	if c.Storage != filepath.Join(root, "data") || c.Checkpoints != filepath.Join(root, "data", "_checkpoints") {
		t.Errorf("storage %q checkpoints %q", c.Storage, c.Checkpoints)
	}
	if got := names(c.Pipelines); !reflect.DeepEqual(got, []string{"p"}) {
		t.Errorf("pipelines %v", got)
	}
	if c.Server.Metrics || c.Pipeline("p").Trigger.Kind != TriggerManual {
		t.Errorf("settings not applied: %s", dump(c))
	}
}

func TestLoadSQLEntries(t *testing.T) {
	root := tree(t, map[string]string{
		"conf/stream.yaml": `pipelines:
  - name: one
    sql: [../sql/a, ../sql/b/x.sql, "../sql/c/*.sql"]
  - sql: ../sql/single.sql
`,
		"sql/a/2.sql":      "",
		"sql/a/1.sql":      "",
		"sql/a/sub/no.sql": "",
		"sql/b/x.sql":      "",
		"sql/c/z.sql":      "",
		"sql/c/y.sql":      "",
		"sql/c/n.txt":      "",
		"sql/single.sql":   "",
	})
	c, err := Load(filepath.Join(root, "conf", "stream.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	if c.Dir != filepath.Join(root, "conf") || c.Name != "conf" {
		t.Errorf("dir %q name %q", c.Dir, c.Name)
	}
	var got []string
	for _, f := range c.Pipeline("one").Files {
		got = append(got, strings.TrimPrefix(filepath.ToSlash(f), filepath.ToSlash(root)+"/"))
	}
	if want := []string{"sql/a/1.sql", "sql/a/2.sql", "sql/b/x.sql", "sql/c/y.sql", "sql/c/z.sql"}; !reflect.DeepEqual(got, want) {
		t.Errorf("files %v, want %v", got, want)
	}
	if p := c.Pipeline("single"); p == nil || len(p.Files) != 1 {
		t.Errorf("single: %+v", p)
	}
}

func TestLoadErrors(t *testing.T) {
	root := tree(t, map[string]string{
		"stream.yaml": `pipelines:
  - name: missing
    sql: nope
  - name: glob
    sql: "a/*.txt"
  - name: empty
    sql: empty
  - name: a
    sql: a
  - name: again
    sql: [a/1.sql]
`,
		"a/1.sql":     "",
		"empty/x.txt": "",
	})
	path := filepath.Join(root, "stream.yaml")
	_, err := Load(path)
	want := strings.Join([]string{
		path + `:2:1: pipeline missing: sql "nope": no such file or folder`,
		path + `:4:1: pipeline glob: sql "a/*.txt" matches no .sql files`,
		path + `:6:1: pipeline empty: sql "empty": the folder has no .sql files`,
		path + `:10:1: pipeline again: a/1.sql also belongs to pipeline a`,
	}, "\n")
	if err == nil || err.Error() != want {
		t.Errorf("got\n%v\nwant\n%s", err, want)
	}

	// Syntax errors name the file.
	bad := filepath.Join(root, "bad.yaml")
	if err := os.WriteFile(bad, []byte("a: [\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := Load(bad); err == nil || err.Error() != bad+`:1:4: '[' is never closed` {
		t.Errorf("syntax: %v", err)
	}
	if _, err := Load(filepath.Join(root, "none.yaml")); err == nil {
		t.Errorf("missing file: no error")
	}
}

func TestLoadJSON(t *testing.T) {
	root := tree(t, map[string]string{
		"stream.json": `{
  "name": "shop",
  "storage": "./lake",
  "server": {"address": "127.0.0.1:9999", "dashboard": false},
  "history": {"max_updates": 10},
  "pipelines": [
    {"name": "ingest", "sql": "in", "trigger": {"every": "30s"}, "parallelism": 2},
    {"name": "manual", "sql": ["in/a.sql"], "trigger": "manual"}
  ]
}`,
		"in/a.sql": "",
	})
	_, err := Discover(root)
	if err == nil || !strings.Contains(err.Error(), "in/a.sql also belongs to pipeline ingest") {
		t.Fatalf("got %v", err)
	}
	// Without the overlap it loads.
	data, _ := os.ReadFile(filepath.Join(root, "stream.json"))
	data = []byte(strings.Replace(string(data), `"in/a.sql"`, `"other/b.sql"`, 1))
	if err := os.WriteFile(filepath.Join(root, "stream.json"), data, 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(root, "other"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(root, "other", "b.sql"), nil, 0o644); err != nil {
		t.Fatal(err)
	}
	c, err := Discover(root)
	if err != nil {
		t.Fatal(err)
	}
	if c.Name != "shop" || c.Server.Address != "127.0.0.1:9999" || c.Server.Dashboard || c.History.MaxUpdates != 10 ||
		c.Pipeline("ingest").Parallelism != 2 || c.Pipeline("manual").Trigger.Kind != TriggerManual ||
		c.Storage != filepath.Join(root, "lake") {
		t.Errorf("config %s", dump(c))
	}
}

func TestEmptyServiceDiscoversSavedPipeline(t *testing.T) {
	root := tree(t, map[string]string{"stream.yaml": "defaults: { trigger: manual }\n"})
	for _, path := range []string{root, filepath.Join(root, "stream.yaml")} {
		cfg, err := ForService(path)
		if err != nil || !cfg.FolderDiscovery() || len(cfg.Pipelines) != 0 {
			t.Fatalf("empty: %+v %v", cfg, err)
		}
	}
	if _, err := Discover(root); err == nil {
		t.Fatal("accepted an empty batch project")
	}
	cfg, err := ForService(root)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(filepath.Join(root, "orders"), 0755); err != nil {
		t.Fatal(err)
	}
	file := filepath.Join(root, "orders", "orders.sql")
	if err := os.WriteFile(file, nil, 0644); err != nil {
		t.Fatal(err)
	}
	pipeline, err := cfg.DiscoverPipeline("orders")
	if err != nil || pipeline.Trigger.Kind != TriggerManual || pipeline.Files[0] != file || len(cfg.Pipelines) != 0 {
		t.Fatalf("discovered: %+v %v", pipeline, err)
	}
	if err := os.WriteFile(filepath.Join(root, "orders", "other.sql"), nil, 0644); err != nil {
		t.Fatal(err)
	}
	if _, err := cfg.DiscoverPipeline("orders"); err == nil {
		t.Fatal("accepted a multi-file folder")
	}
}
