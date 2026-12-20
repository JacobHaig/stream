package editor

import (
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/uhstray-io/stream/internal/sqlproject"
	"github.com/uhstray-io/stream/plan"
	"github.com/uhstray-io/stream/row"
	"github.com/uhstray-io/stream/table"
	"github.com/uhstray-io/stream/zset"
)

// Every example pipeline opens in the editor, and the round trip holds:
// saving it without a change writes the same bytes, and the SQL the
// document writes on its own compiles to the same plan, table by table.
func TestExamplesRoundTrip(t *testing.T) {
	examples, err := filepath.Abs(filepath.Join("..", "..", "examples"))
	if err != nil {
		t.Fatal(err)
	}
	entries, err := os.ReadDir(examples)
	if err != nil {
		t.Fatal(err)
	}
	opened := 0
	for _, entry := range entries {
		if !entry.IsDir() {
			continue
		}
		pipelines := sqlFolders(t, filepath.Join(examples, entry.Name()))
		if len(pipelines) == 0 {
			continue
		}
		t.Run(entry.Name(), func(t *testing.T) {
			project := t.TempDir()
			if err := os.CopyFS(project, os.DirFS(filepath.Join(examples, entry.Name()))); err != nil {
				t.Fatal(err)
			}
			// The run-serve example drops its input file while it runs.
			if entry.Name() == "run-serve" {
				landing := filepath.Join(project, "landing", "orders")
				if err := os.MkdirAll(landing, 0o755); err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(filepath.Join(landing, "1.jsonl"), []byte(`{"order_id": 1, "customer_id": 7, "amount": 120}`+"\n"), 0o644); err != nil {
					t.Fatal(err)
				}
			}
			// The Delta copy example's program puts each day's file in
			// landing/ while it runs; give the editor the first day.
			if entry.Name() == "table-delta-copy" {
				first, err := os.ReadFile(filepath.Join(project, "days", "1", "orders.jsonl"))
				if err != nil {
					t.Fatal(err)
				}
				landing := filepath.Join(project, "landing")
				if err := os.MkdirAll(landing, 0o755); err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(filepath.Join(landing, "day-1.jsonl"), first, 0o644); err != nil {
					t.Fatal(err)
				}
			}
			// The Kafka example names a connection profile that its
			// program sets. Compiling it does not dial the broker.
			if entry.Name() == "kafka-raw-first" {
				t.Setenv("STREAM_KAFKA_DEMO_BROKERS", "kafka.invalid:9092")
				t.Setenv("STREAM_KAFKA_DEMO_TLS", "false")
			}
			// Sources name their folders relative to the example.
			t.Chdir(project)
			pipelines = sqlFolders(t, project)
			before := fingerprints(t, project, pipelines)
			for _, files := range pipelines {
				for _, path := range files {
					opened++
					written, err := os.ReadFile(path)
					if err != nil {
						t.Fatal(err)
					}
					name := strings.TrimSuffix(filepath.Base(path), ".sql")
					document, err := FromSQL(name, string(written))
					if err != nil {
						t.Fatalf("%s does not open: %v", path, err)
					}
					saved, err := document.Generate(Compact, nil)
					if err != nil || saved.Text() != string(written) {
						t.Fatalf("%s saved without a change as\n%s\n%v", path, saved.Text(), err)
					}
					generated, err := fresh(document).Generate(Compact, nil)
					if err != nil {
						t.Fatalf("%s: %v", path, err)
					}
					if err := os.WriteFile(path, []byte(generated.Text()), 0o644); err != nil {
						t.Fatal(err)
					}
					after := fingerprints(t, project, pipelines)
					for table, fingerprint := range before {
						if after[table] != fingerprint {
							t.Errorf("%s: the plan of %s changed with the SQL the document writes:\n%s", path, table, generated.Text())
						}
					}
					if err := os.WriteFile(path, written, 0o644); err != nil {
						t.Fatal(err)
					}
				}
			}
		})
	}
	if opened < 14 {
		t.Fatalf("opened %d example files, want every one of them", opened)
	}
}

// sqlFolders returns, per folder that holds SQL files, its SQL files: a
// pipeline of the example each.
func sqlFolders(t *testing.T, root string) map[string][]string {
	t.Helper()
	folders := map[string][]string{}
	err := filepath.WalkDir(root, func(path string, entry fs.DirEntry, err error) error {
		if err == nil && !entry.IsDir() && strings.HasSuffix(path, ".sql") {
			folders[filepath.Dir(path)] = append(folders[filepath.Dir(path)], path)
		}
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	return folders
}

// fingerprints compiles the pipelines of an example as the SQL project
// loader does, each folder one pipeline, and returns each table's plan
// fingerprint. A table of another pipeline that was never written has no
// schema, so each compiled table is written empty, and a pipeline that
// reads one compiles after the pipeline that writes it.
func fingerprints(t *testing.T, root string, pipelines map[string][]string) map[string]string {
	t.Helper()
	var specs []sqlproject.Spec
	for _, folder := range slices.Sorted(func(yield func(string) bool) {
		for folder := range pipelines {
			if !yield(folder) {
				return
			}
		}
	}) {
		files := slices.Clone(pipelines[folder])
		slices.Sort(files)
		specs = append(specs, sqlproject.Spec{Name: filepath.Base(folder), Files: files})
	}
	project, err := sqlproject.Load(sqlproject.Options{Root: root, Storage: filepath.Join(root, "_lake")}, specs)
	if err != nil {
		t.Fatal(err)
	}
	found := map[string]string{}
	pending := slices.Clone(project.Pipelines)
	for len(pending) > 0 {
		var waiting []*sqlproject.Pipeline
		var failure error
		for _, pipeline := range pending {
			logical, err := pipeline.Plan()
			if err != nil {
				t.Fatalf("pipeline %s: %v", pipeline.Name(), err)
			}
			program, err := plan.Compile(t.Context(), logical)
			if err != nil {
				waiting, failure = append(waiting, pipeline), err
				continue
			}
			for _, info := range program.Tables() {
				found[pipeline.Name()+"."+info.Name] = info.Fingerprint
				// Give the readers in other pipelines a table to read
				// the schema of.
				writer, err := table.OpenWriter(t.Context(), project.TableLocation(info.Name), table.WriterID{Pipeline: pipeline.Name(), Table: info.Name})
				if err != nil {
					t.Fatal(err)
				}
				if _, _, err := writer.CommitRows(t.Context(), 1, info.Schema, zset.Batch[row.Row]{}); err != nil {
					t.Fatal(err)
				}
			}
		}
		if len(waiting) == len(pending) {
			t.Fatalf("%v", failure)
		}
		pending = waiting
	}
	return found
}
