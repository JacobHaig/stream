package delta_test

import (
	"encoding/json"
	"fmt"
	"io"
	"maps"
	"path/filepath"
	"strings"
	"testing"

	"github.com/uhstray-io/stream/internal/crashfs"
	"github.com/uhstray-io/stream/internal/proto/deltamirror"
	"github.com/uhstray-io/stream/internal/proto/parquet"
	"github.com/uhstray-io/stream/row"
	"github.com/uhstray-io/stream/source/delta"
	"github.com/uhstray-io/stream/storage"
	"github.com/uhstray-io/stream/table"
	"github.com/uhstray-io/stream/zset"
)

// The Delta copy is correct after a crash at any write of a copy run,
// including the one this test cares most about: the Delta commit is
// written, and the process dies before the caller records it. The next
// run, after the restart, finds the copy right, adds no second Delta
// version for the same table version, and the copy reads back as the
// table's contents.
func TestTheDeltaCopySurvivesACrashAtEveryWrite(t *testing.T) {
	schema := row.MustSchema(row.Column{Name: "id", Kind: row.KindInt}, row.Column{Name: "name", Kind: row.KindString})
	line := func(key int64, name string) row.Row { return row.Make(row.Int(key), row.String(name)) }
	location := filepath.Join(t.TempDir(), "table")
	writer, err := table.OpenWriter(t.Context(), location, table.WriterID{Pipeline: "shop", Table: "orders"})
	if err != nil {
		t.Fatal(err)
	}
	commitRows := func(epoch uint64, changes zset.Batch[row.Row]) {
		if _, _, err := writer.CommitRows(t.Context(), epoch, schema, changes); err != nil {
			t.Fatal(err)
		}
	}
	commitRows(1, zset.Batch[row.Row]{{Row: line(1, "a"), Weight: 1}, {Row: line(2, "b"), Weight: 2}})

	store := crashfs.New()
	copied := store.URL("copy")
	if _, err := deltamirror.Mirror(t.Context(), location, copied, deltamirror.Explode, parquet.GZIP); err != nil {
		t.Fatal(err)
	}
	commitRows(2, zset.Batch[row.Row]{{Row: line(2, "b"), Weight: -1}, {Row: line(3, "c"), Weight: 1}})
	snapshot, err := table.Read(t.Context(), location)
	if err != nil {
		t.Fatal(err)
	}
	want := zset.ToMap(snapshot.Rows)

	mark := store.Mark()
	stats, err := deltamirror.Mirror(t.Context(), location, copied, deltamirror.Explode, parquet.GZIP)
	if err != nil {
		t.Fatal(err)
	}
	end := store.Len()
	if stats.DeltaVersion != 1 || stats.TableVersion != snapshot.Version || end-mark < 2 {
		t.Fatalf("the copy run: %+v, %d writes", stats, end-mark)
	}
	t.Logf("the copy run wrote:\n%s", store.Trace(mark, end))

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
				image := recoverCopy(t, store.Image(at, variant.model, variant.tear), location)
				if got := copyContents(t, image); !maps.Equal(got, want) {
					t.Fatalf("the copy after the restart:\n got %v\nwant %v", got, want)
				}
			})
		}
	}
}

// recoverCopy is the run after the restart. It must succeed, the next run
// must have nothing to do, and the log must hold each table version once,
// in Delta versions 0, 1, ... with no gap. Every data file in the copy is
// one a commit added: a run that crashed before its commit wrote the file
// the replay commits, not one of its own.
func recoverCopy(t *testing.T, image *crashfs.Store, location string) string {
	t.Helper()
	copied := image.URL("copy")
	again, err := deltamirror.Mirror(t.Context(), location, copied, deltamirror.Explode, parquet.GZIP)
	if err != nil {
		t.Fatalf("the run after the restart: %v", err)
	}
	if again.DeltaVersion != 1 || again.TableVersion != 2 {
		t.Fatalf("the run after the restart: %+v; want Delta version 1 holding table version 2", again)
	}
	settled, err := deltamirror.Mirror(t.Context(), location, copied, deltamirror.Explode, parquet.GZIP)
	if err != nil || !settled.Skipped || settled.DeltaVersion != 1 {
		t.Fatalf("a run after the recovery: %+v, %v; want nothing to do", settled, err)
	}
	versions, added := readCopyLog(t, copied)
	if len(versions) != 2 || versions[0] != 1 || versions[1] != 2 {
		t.Fatalf("the Delta log holds table versions %v; want [1 2]", versions)
	}
	bucket, err := storage.Open(t.Context(), copied)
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
	return copied
}

// readCopyLog reads the txn version of each Delta commit of the copy, in
// Delta version order, and the files the commits added. It fails on a gap.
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

// copyContents reads the copy with this package's Delta reader.
func copyContents(t *testing.T, copied string) map[row.Row]int64 {
	t.Helper()
	src, err := delta.New("orders", copied, nil)
	if err != nil {
		t.Fatal(err)
	}
	latest, err := src.Latest(t.Context(), nil)
	if err != nil {
		t.Fatal(err)
	}
	batch, err := src.Read(t.Context(), nil, latest)
	if err != nil {
		t.Fatal(err)
	}
	got := map[row.Row]int64{}
	for _, change := range batch.Rows {
		got[change.Row] += change.Weight
	}
	return got
}
