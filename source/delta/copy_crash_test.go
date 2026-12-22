package delta_test

import (
	"encoding/json"
	"fmt"
	"io"
	"maps"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/uhstray-io/stream/internal/crashfs"
	"github.com/uhstray-io/stream/internal/dataflow"
	"github.com/uhstray-io/stream/internal/deltacopy"
	"github.com/uhstray-io/stream/row"
	"github.com/uhstray-io/stream/storage"
	"github.com/uhstray-io/stream/table"
	"github.com/uhstray-io/stream/zset"
)

// The Delta copy is correct after a crash at any write of a copy
// commit, including the one this test cares most about: the Delta commit
// is written, and the process dies before the engine records the epoch.
// The engine then runs the epoch again, and the copy's run of it finds
// the copy right, adds no second Delta version for the epoch, and the
// copy reads back as the table's contents. The epoch updates one row and
// deletes another, over rows spread across several files, so the commit
// removes files and adds others.
func TestTheDeltaCopySurvivesACrashAtEveryWrite(t *testing.T) {
	schema := row.MustSchema(row.Column{Name: "id", Kind: row.KindInt}, row.Column{Name: "name", Kind: row.KindString},
		row.Column{Name: "amount", Kind: row.KindDecimal, Precision: 12, Scale: 2},
		row.Column{Name: "placed_at", Kind: row.KindTimestamp})
	line := func(key int64, name string) row.Row {
		amount, err := row.ParseDecimal(fmt.Sprintf("%d.%02d", key*1000, key), 12, 2)
		if err != nil {
			t.Fatal(err)
		}
		return row.Make(row.Int(key), row.String(name), amount, row.Timestamp(time.Date(2026, 12, 20, 9, int(key), 0, 1000, time.UTC)))
	}
	crashCopy(t, schema, line, "STREAM_DELTA_CRASH_IMAGES", copyContents)
}

func crashCopy(t *testing.T, schema *row.Schema, line func(int64, string) row.Row, imageVariable string, read func(*testing.T, string) map[row.Row]int64) {
	writerID := table.WriterID{Pipeline: "shop", Table: "orders"}
	location := filepath.Join(t.TempDir(), "table")
	writer, err := table.OpenWriter(t.Context(), location, writerID)
	if err != nil {
		t.Fatal(err)
	}
	store := crashfs.New()
	copied := store.URL("copy")
	config := deltacopy.Config{Table: location, Writer: writerID, Location: copied, FileRows: 2}
	commitRows := func(epoch uint64, changes zset.Batch[row.Row]) {
		if _, _, err := writer.CommitRows(t.Context(), epoch, schema, changes); err != nil {
			t.Fatal(err)
		}
	}
	var first zset.Batch[row.Row]
	for key := range int64(8) {
		first = append(first, zset.Change[row.Row]{Row: line(key, "a"), Weight: 1})
	}
	first = append(first, zset.Change[row.Row]{Row: line(20, "b"), Weight: 2})
	commitRows(1, first)
	if err := deltacopy.New(config).Commit(t.Context(), 1, dataflow.RowBatch{Schema: schema, Rows: first}); err != nil {
		t.Fatal(err)
	}
	second := zset.Batch[row.Row]{{Row: line(2, "a"), Weight: -1}, {Row: line(2, "c"), Weight: 1}, {Row: line(3, "a"), Weight: -1},
		{Row: line(20, "b"), Weight: -1}}
	commitRows(2, second)
	snapshot, err := table.Read(t.Context(), location)
	if err != nil {
		t.Fatal(err)
	}
	want := zset.ToMap(snapshot.Rows)
	older, err := table.Read(t.Context(), location, table.AtEpoch(writerID, 1))
	if err != nil {
		t.Fatal(err)
	}
	// With STREAM_DELTA_CRASH_IMAGES set, each copy is also written to
	// disk with the rows it must hold, for the outside readers of
	// scripts/test-delta-readers.sh.
	images := os.Getenv(imageVariable)

	mark := store.Mark()
	if err := deltacopy.New(config).Commit(t.Context(), 2, dataflow.RowBatch{Schema: schema, Rows: second}); err != nil {
		t.Fatal(err)
	}
	end := store.Len()
	if end-mark < 3 {
		t.Fatalf("the copy commit made %d writes; want files and a log entry", end-mark)
	}
	t.Logf("the copy commit wrote:\n%s", store.Trace(mark, end))

	variants := []struct {
		model crashfs.Model
		tear  bool
	}{{crashfs.Kill, false}, {crashfs.PowerLoss, false}, {crashfs.PowerLoss, true}}
	for at := mark; at <= end; at++ {
		for _, variant := range variants {
			name := fmt.Sprintf("at_%d_%s", at-mark, variant.model)
			if variant.tear {
				name += "_torn"
			}
			t.Run(name, func(t *testing.T) {
				crashed := store.Image(at, variant.model, variant.tear)
				if got := read(t, crashed.URL("copy")); !maps.Equal(got, want) && !maps.Equal(got, zset.ToMap(older.Rows)) {
					t.Fatalf("the copy after the crash holds %v", got)
				}
				if images != "" {
					saveImage(t, filepath.Join(images, name+"_crashed"), crashed.URL("copy"), schema, older.Rows, snapshot.Rows)
				}
				image := recoverCopy(t, crashed, config, schema, second)
				if got := read(t, image); !maps.Equal(got, want) {
					t.Fatalf("the copy after the restart:\n got %v\nwant %v", got, want)
				}
				if images != "" {
					saveImage(t, filepath.Join(images, name+"_recovered"), image, schema, snapshot.Rows)
				}
			})
		}
	}
}

// recoverCopy is the run after the restart: the engine runs the epoch
// again, and the copy's run of it must succeed. A run after that has
// nothing to do, and the log holds each epoch once, in Delta versions 0,
// 1, ... with no gap. Every data file in the copy is one a commit added: a
// run that crashed before its commit wrote the files the replay commits,
// not files of its own.
func recoverCopy(t *testing.T, image *crashfs.Store, config deltacopy.Config, schema *row.Schema, second zset.Batch[row.Row]) string {
	t.Helper()
	config.Location = image.URL("copy")
	if err := deltacopy.New(config).Commit(t.Context(), 2, dataflow.RowBatch{Schema: schema, Rows: second}); err != nil {
		t.Fatalf("the run after the restart: %v", err)
	}
	if err := deltacopy.New(config).Commit(t.Context(), 2, dataflow.RowBatch{Schema: schema, Rows: second}); err != nil {
		t.Fatalf("a run after the recovery: %v", err)
	}
	status, err := deltacopy.Latest(t.Context(), config.Location)
	if err != nil || status.DeltaVersion != 1 || status.Epoch != 2 {
		t.Fatalf("the copy after the recovery: %+v, %v; want Delta version 1 holding epoch 2", status, err)
	}
	versions, added := readCopyLog(t, config.Location)
	if len(versions) != 2 || versions[0] != 1 || versions[1] != 2 {
		t.Fatalf("the Delta log holds epochs %v; want [1 2]", versions)
	}
	bucket, err := storage.Open(t.Context(), config.Location)
	if err != nil {
		t.Fatal(err)
	}
	for info, err := range bucket.List(t.Context(), "") {
		if err != nil {
			t.Fatal(err)
		}
		if !strings.HasPrefix(info.Key, "_delta_log/") && !added[info.Key] {
			t.Errorf("the copy holds %s, which no commit added", info.Key)
		}
	}
	return config.Location
}

// readCopyLog reads the txn version (the epoch) of each Delta commit of
// the copy, in Delta version order, and the files the commits added. It
// fails on a gap.
func readCopyLog(t *testing.T, copied string) (versions []int64, added map[string]bool) {
	t.Helper()
	bucket, err := storage.Open(t.Context(), copied)
	if err != nil {
		t.Fatal(err)
	}
	var keys []string
	for info, err := range bucket.List(t.Context(), "_delta_log/") {
		if err != nil {
			t.Fatal(err)
		}
		keys = append(keys, info.Key)
	}
	added = map[string]bool{}
	for index, key := range keys {
		if want := fmt.Sprintf("_delta_log/%020d.json", index); key != want {
			t.Fatalf("Delta log key %d is %s, want %s", index, key, want)
		}
		reader, err := bucket.Open(t.Context(), key)
		if err != nil {
			t.Fatal(err)
		}
		data, err := io.ReadAll(reader)
		reader.Close()
		if err != nil {
			t.Fatal(err)
		}
		for entry := range strings.Lines(string(data)) {
			var action struct {
				Txn *struct{ Version int64 } `json:"txn"`
				Add *struct{ Path string }   `json:"add"`
			}
			if err := json.Unmarshal([]byte(entry), &action); err != nil {
				t.Fatalf("%s: %v", key, err)
			}
			if action.Txn != nil {
				versions = append(versions, action.Txn.Version)
			}
			if action.Add != nil {
				added[action.Add.Path] = true
			}
		}
	}
	return versions, added
}

// saveImage writes the copy at copied to folder/copy, and to
// folder/expected.json the rows it may hold: one of accept, each as
// `stream show --json` writes rows.
func saveImage(t *testing.T, folder, copied string, schema *row.Schema, accept ...zset.Batch[row.Row]) {
	t.Helper()
	bucket, err := storage.Open(t.Context(), copied)
	if err != nil {
		t.Fatal(err)
	}
	for info, err := range bucket.List(t.Context(), "") {
		if err != nil {
			t.Fatal(err)
		}
		reader, err := bucket.Open(t.Context(), info.Key)
		if err != nil {
			t.Fatal(err)
		}
		data, err := io.ReadAll(reader)
		reader.Close()
		if err != nil {
			t.Fatal(err)
		}
		path := filepath.Join(folder, "copy", filepath.FromSlash(info.Key))
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, data, 0o644); err != nil {
			t.Fatal(err)
		}
	}
	saveExpected(t, folder, schema, accept...)
}

func saveExpected(t *testing.T, folder string, schema *row.Schema, accept ...zset.Batch[row.Row]) {
	t.Helper()
	type column struct {
		Name string `json:"name"`
		Type string `json:"type"`
	}
	expected := struct {
		Schema []column            `json:"schema"`
		Accept [][]json.RawMessage `json:"accept"`
	}{}
	for _, entry := range schema.Columns() {
		expected.Schema = append(expected.Schema, column{Name: entry.Name, Type: entry.TypeName()})
	}
	for _, rows := range accept {
		shown := []json.RawMessage{}
		for _, change := range rows {
			for range change.Weight {
				var text []byte
				text = append(text, '{')
				for index, entry := range schema.Columns() {
					if index > 0 {
						text = append(text, ',')
					}
					name, _ := json.Marshal(entry.Name)
					text = append(append(text, name...), ':')
					text = change.Row.Get(index).AppendJSON(text)
				}
				shown = append(shown, append(text, '}'))
			}
		}
		expected.Accept = append(expected.Accept, shown)
	}
	data, err := json.Marshal(expected)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(folder, "expected.json"), data, 0o644); err != nil {
		t.Fatal(err)
	}
}
