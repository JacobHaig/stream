package stream

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/uhstray-io/stream/source/files"
)

// A source may skip an unreadable file after its retries. A schema change
// forbidden by the policy still stops the next epoch.
func TestIngestionRetriesAndSchemaPolicy(t *testing.T) {
	for _, retries := range []int{0, 3} {
		dir := t.TempDir()
		put := func(name, content string) {
			t.Helper()
			if err := os.WriteFile(filepath.Join(dir, name), []byte(content+"\n"), 0o600); err != nil {
				t.Fatal(err)
			}
		}
		put("a.json", `{"id":1}`)
		put("b.json", `{"id":2}
{"id":`)
		pipeline := NewPipeline("events", DefaultReadOptions(IngestMode(Permissive), SkipBad(SkipFile), ChunkRetries(retries), WithSchemaPolicy(GrowSchemaOnce)))
		source, err := pipeline.sources().ReadFiles("landing", dir, map[string]string{"format": "json"})
		if err != nil {
			t.Fatal(err)
		}
		first, err := source.Latest(t.Context(), nil)
		if err != nil {
			t.Fatal(err)
		}
		inner, err := source.(*fileSource).open()
		if err != nil {
			t.Fatal(err)
		}
		stats := inner.(files.SkipReporter).Skipped()
		if stats.Retries != int64(retries) || stats.Files != 1 {
			t.Errorf("wanted %d retries and one skipped file, got %+v", retries, stats)
		}
		put("c.json", `{"id":3,"extra":"x"}`)
		if _, err := source.Latest(t.Context(), first); err == nil || !strings.Contains(err.Error(), "schema policy") {
			t.Errorf("new column after initial load: %v", err)
		}
	}
}

// read_files can set the mode and policy independently. Neither should
// overwrite the other when the options map is traversed.
func TestFileOptionsCombineEvolutionAndPolicy(t *testing.T) {
	dir := t.TempDir()
	format, options, err := fileOptions(map[string]string{
		"format": "json", "schemaevolutionmode": "failOnNewColumns", "schemapolicy": "locked",
	})
	if err != nil {
		t.Fatal(err)
	}
	source := files.Rows("events", dir, format, options...)
	if source.Evolution() != FailOnNewColumns {
		t.Fatalf("got evolution mode %v, want failOnNewColumns", source.Evolution())
	}
	if err := os.WriteFile(filepath.Join(dir, "first.json"), []byte("{\"id\":1}\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	first, err := source.Latest(t.Context(), nil)
	if err != nil {
		t.Fatal(err)
	}
	// The mode allows widening an existing field, but the policy forbids it.
	if err := os.WriteFile(filepath.Join(dir, "second.json"), []byte("{\"id\":1.5}\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := source.Latest(t.Context(), first); err == nil || !strings.Contains(err.Error(), `schema policy "locked"`) {
		t.Fatalf("widening a locked column returned %v", err)
	}
}
