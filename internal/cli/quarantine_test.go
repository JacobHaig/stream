package cli

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/uhstray-io/stream/storage/s3/s3test"
)

func TestQuarantineHistory(t *testing.T) {
	dir := t.TempDir()
	t.Chdir(dir)
	write(t, "stream.yaml", `storage: ./data
checkpoints: ./state
pipelines:
  - name: shop
    sql: sql
`)
	const query = `CREATE OR REFRESH STREAMING TABLE orders (
  CONSTRAINT positive EXPECT (amount > 0) ON VIOLATION QUARANTINE
) AS SELECT * FROM STREAM read_files('landing/', format => 'json');`
	write(t, "sql/orders.sql", query)
	write(t, "landing/a.json", "{\"amount\":-5}\n")
	read := func(limit string) string {
		return runCLI(t, "quarantine", "stream.yaml", "orders", "--json", "--limit", limit)
	}
	if output := read("0"); !strings.Contains(output, `"changes": []`) {
		t.Fatal(output)
	}
	runCLI(t, "run", dir, "--once")
	first := read("0")
	// Relaxing the rule releases the row without changing the input.
	write(t, "sql/orders.sql", strings.Replace(query, "amount > 0", "amount > -10", 1))
	runCLI(t, "run", dir, "--once")
	var history struct {
		Pipeline  string
		Table     string
		Committed uint64 `json:"committed_epoch"`
		Truncated bool
		Changes   []struct {
			Epoch   uint64
			Version int64
			Weight  int64
			Row     struct {
				Rules  string `json:"_rules"`
				Source string `json:"_source"`
				File   string `json:"_source_file"`
				Offset *int64 `json:"_source_offset"`
				Amount int64
			}
		}
	}
	full := read("0")
	if err := json.Unmarshal([]byte(full), &history); err != nil {
		t.Fatal(err)
	}
	if history.Pipeline != "shop" || history.Table != "orders" || history.Committed != 2 || history.Truncated || len(history.Changes) != 2 {
		t.Fatal(full)
	}
	for index, weight := range []int64{1, -1} {
		change := history.Changes[index]
		if change.Epoch != uint64(index+1) || change.Version != int64(index+1) || change.Weight != weight || change.Row.Amount != -5 || change.Row.Rules != "positive" {
			t.Fatal(full)
		}
		if change.Row.Source != "orders_files" || change.Row.File != "a.json" || change.Row.Offset == nil || *change.Row.Offset != 0 {
			t.Fatalf("the change does not say where its row was read from: %s", full)
		}
	}
	limited := read("1")
	if err := json.Unmarshal([]byte(limited), &history); err != nil || !history.Truncated || len(history.Changes) != 1 || history.Changes[0].Weight != 1 {
		t.Fatal(limited, err)
	}
	text := runCLI(t, "quarantine", dir, "orders")
	for _, want := range []string{"version", "epoch", "weight", "+1", "-1", `"_rules":"positive"`} {
		if !strings.Contains(text, want) {
			t.Fatalf("missing %q in %s", want, text)
		}
	}

	// Simulate an interrupted second epoch after table writes, before publication.
	commits, err := filepath.Glob("state/shop/commits/*.json")
	if err != nil || len(commits) != 2 {
		t.Fatal(commits, err)
	}
	if err := os.Remove(commits[1]); err != nil {
		t.Fatal(err)
	}
	if got := read("0"); got != first {
		t.Fatalf("exposed an uncommitted change: %s", got)
	}

	write(t, "state/shop/refresh_in_progress.json", "{}")
	var stdout, stderr bytes.Buffer
	if code := Main(t.Context(), []string{"quarantine", dir, "orders", "--json"}, &stdout, &stderr); code != 1 || stdout.Len() != 0 || !strings.Contains(stderr.String(), "pending full refresh") {
		t.Fatalf("exit %d, stdout %s, stderr %s", code, &stdout, &stderr)
	}
}

func TestQuarantineArguments(t *testing.T) {
	dir := selectProject(t)
	for _, test := range []struct {
		args    []string
		code    int
		message string
	}{
		{[]string{"quarantine", dir}, 2, "project and a table"},
		{[]string{"quarantine", "--limit=-1", dir, "out"}, 2, "negative"},
		{[]string{"quarantine", dir, "missing"}, 1, "no table named missing"},
	} {
		var stdout, stderr bytes.Buffer
		if code := Main(t.Context(), test.args, &stdout, &stderr); code != test.code || stdout.Len() != 0 || !strings.Contains(stderr.String(), test.message) {
			t.Errorf("%v: exit %d, stdout %s, stderr %s", test.args, code, &stdout, &stderr)
		}
	}
}

func TestQuarantineConfigS3(t *testing.T) {
	dir := s3Project(t, s3test.NewServer(t), "QUARANTINE")
	t.Chdir(dir)
	write(t, "pipelines/ingest/bronze.sql", `CREATE OR REFRESH STREAMING TABLE views (
   CONSTRAINT registered EXPECT (user_id > 1) ON VIOLATION QUARANTINE
 ) AS SELECT *, user_id + 10 AS epoch FROM STREAM read_files('landing/', format => 'json');`)
	runCLI(t, "run", dir, "--once")
	output := runCLI(t, "quarantine", dir, "views")
	if !strings.Contains(output, "through epoch 1 of raw") || !strings.Contains(output, `"epoch":11`) || !strings.Contains(output, `"_rules":"registered"`) {
		t.Fatal(output)
	}
}
