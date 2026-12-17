package e2e

import (
	"encoding/json"
	"log/slog"
	"slices"
	"strings"
	"testing"

	"github.com/uhstray-io/stream/engine"
	"github.com/uhstray-io/stream/row"
	"github.com/uhstray-io/stream/storage/s3/s3test"
	"github.com/uhstray-io/stream/table"
)

// backend is a place to run the pipelines: it returns a fresh root folder or
// URL.
type backend struct {
	name string
	root func(t *testing.T) string
}

// backends are the stores every scenario runs on.
var backends = []backend{
	{"local", localRoot},
	{"s3", s3Root},
}

// localRoot is a new temporary folder.
func localRoot(t *testing.T) string { return t.TempDir() }

// s3Root is a prefix in a bucket of a new fake S3 server. The credentials go
// through AWS_* environment variables, so tests that use it cannot run in
// parallel.
func s3Root(t *testing.T) string {
	srv := s3test.NewServer(t)
	srv.SetEnv(t)
	return srv.URL("lake", "e2e")
}

// forEachBackend runs scenario once per backend, as subtests.
func forEachBackend(t *testing.T, scenario func(t *testing.T, root string)) {
	for _, b := range backends {
		t.Run(b.name, func(t *testing.T) {
			scenario(t, b.root(t))
		})
	}
}

// testLogger sends the engine's warnings and errors to the test log.
func testLogger(t *testing.T) *slog.Logger {
	return slog.New(slog.NewTextHandler(t.Output(), &slog.HandlerOptions{Level: slog.LevelWarn}))
}

// tableRows reads a table and returns its rows as sorted text, one line per
// copy of a row, such as "id=1 name=Ada region=eu". It is written here, apart
// from stream.Snapshot, so that the tests check it.
func tableRows(t *testing.T, location string) []string {
	t.Helper()
	snapshot, err := table.Read(t.Context(), location)
	if err != nil {
		t.Fatalf("read %s: %v", location, err)
	}
	var lines []string
	for _, c := range snapshot.Rows {
		if c.Weight < 1 {
			t.Fatalf("%s: row with weight %d", location, c.Weight)
		}
		for range c.Weight {
			lines = append(lines, rowText(snapshot.Schema, c.Row))
		}
	}
	slices.Sort(lines)
	return lines
}

// rowText prints a row as name=value pairs in the schema's column order.
func rowText(schema *row.Schema, r row.Row) string {
	parts := make([]string, schema.Len())
	for i := range schema.Len() {
		parts[i] = schema.Column(i).Name + "=" + r.Get(i).String()
	}
	return strings.Join(parts, " ")
}

// checkRows compares a table with the expected lines; order does not matter.
func checkRows(t *testing.T, name, location string, want []string) {
	t.Helper()
	got := tableRows(t, location)
	want = slices.Sorted(slices.Values(want))
	if !slices.Equal(got, want) {
		t.Errorf("%s:\n got: %s\nwant: %s", name, strings.Join(got, " | "), strings.Join(want, " | "))
	}
}

// newRows returns the rows of after that are not in before (both sorted,
// as tableRows returns them), and whether before is fully contained in after.
func newRows(before, after []string) (added []string, kept bool) {
	rest := slices.Clone(after)
	for _, line := range before {
		i := slices.Index(rest, line)
		if i < 0 {
			return nil, false
		}
		rest = slices.Delete(rest, i, i+1)
	}
	return rest, true
}

// filesReadInLastEpoch returns the files that the named source of a pipeline
// read in the pipeline's last planned epoch. A files source offset names the
// files read above its watermark ({"recent": [{"key": ...}, ...]}), and the
// watermark only moves over files an earlier offset already covered, so the
// files of one epoch are the ones in its "to" offset and not in its "from"
// offset.
func filesReadInLastEpoch(t *testing.T, checkpoints, pipeline, source string) []string {
	t.Helper()
	events, err := engine.ReadEvents(t.Context(), checkpoints, pipeline)
	if err != nil {
		t.Fatal(err)
	}
	var last *engine.Event
	for i := range events {
		if events[i].Type == engine.EventEpochPlanned {
			last = &events[i]
		}
	}
	if last == nil {
		t.Fatalf("pipeline %s has no planned epoch", pipeline)
	}
	for _, s := range last.Sources {
		if s.Name != source {
			continue
		}
		before := fileKeys(t, s.From)
		var read []string
		for _, f := range fileKeys(t, s.To) {
			if !slices.Contains(before, f) {
				read = append(read, f)
			}
		}
		return read
	}
	t.Fatalf("pipeline %s: no source %q in epoch %d", pipeline, source, last.Epoch)
	return nil
}

// fileKeys returns the file names in the offset of a files source.
func fileKeys(t *testing.T, offset []byte) []string {
	t.Helper()
	if len(offset) == 0 {
		return nil
	}
	var o struct {
		Recent []struct {
			Key string `json:"key"`
		} `json:"recent"`
	}
	if err := json.Unmarshal(offset, &o); err != nil {
		t.Fatalf("decode files offset %q: %v", offset, err)
	}
	keys := make([]string, len(o.Recent))
	for i, f := range o.Recent {
		keys[i] = f.Key
	}
	return keys
}

// checkRule checks the pass and drop counts of the one expectation of a
// table, as the engine reports them in its status.
func checkRule(t *testing.T, s engine.Status, table string, passed, failed int64) {
	t.Helper()
	for _, ts := range s.Tables {
		if ts.Name != table {
			continue
		}
		if len(ts.Expectations) != 1 {
			t.Fatalf("%s.%s: %d expectations, want 1", s.Pipeline, table, len(ts.Expectations))
		}
		e := ts.Expectations[0]
		if e.Passed != passed || e.Failed != failed {
			t.Errorf("%s.%s rule %s: %d passed, %d failed; want %d and %d", s.Pipeline, table, e.Name, e.Passed, e.Failed, passed, failed)
		}
		return
	}
	t.Errorf("pipeline %s has no table %s in its status", s.Pipeline, table)
}

// lines is a short way to write expected rows, one per argument.
func lines(rows ...string) []string { return rows }

// must fails the test on an error.
func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}
