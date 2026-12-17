package files_test

import (
	"context"
	"slices"
	"testing"

	"github.com/uhstray-io/stream/format"
	"github.com/uhstray-io/stream/internal/ingeststats"
	"github.com/uhstray-io/stream/source/files"
	"github.com/uhstray-io/stream/storage"
	"github.com/uhstray-io/stream/zset"
)

// skipReport lets a test inspect every quarantine report, including replays.
type skipReport func(*files.SkippedInput)

func (report skipReport) Report(_ context.Context, skipped *files.SkippedInput) error {
	report(skipped)
	return nil
}

// bucket opens a fresh local directory as a bucket.
func bucket(t *testing.T) (string, storage.Bucket) {
	t.Helper()
	dir := t.TempDir()
	store, err := storage.Open(t.Context(), dir)
	if err != nil {
		t.Fatal(err)
	}
	return dir, store
}

// A skipped record is lost data, so the source must count it
// even when there is no callback to see it. The count must also survive a
// replay of the same epoch without growing: the engine reads an epoch again
// after a crash, and it drops the same records again.
func TestSkippedRecordsAreCounted(t *testing.T) {
	dir, store := bucket(t)
	put(t, store, "a.jsonl", `{"id":1,"amount":10}`+"\n"+"not json\n"+`{"id":3,"amount":30}`+"\n")

	src := files.Source[order]("orders", dir, format.JSONLines[order](), files.IngestMode(files.Permissive))
	rep, ok := src.(files.SkipReporter)
	if !ok {
		t.Fatal("a file source must report the records it drops")
	}
	if got := rep.Skipped(); got.Total != 0 || got.Epoch != 0 || got.Last != nil {
		t.Fatalf("before any read: %+v, want zero", got)
	}

	firstOffset := latest(t, src, nil)
	if got := read(t, src, nil, firstOffset); !slices.Equal(got, zset.Insert(order{1, 10}, order{3, 30})) {
		t.Fatalf("rows = %v", got)
	}
	got := rep.Skipped()
	if got.Epoch != 1 || got.Total != 1 {
		t.Fatalf("after the first epoch: %+v, want 1 record skipped", got)
	}
	if got.Last == nil || got.Last.File != "a.jsonl" || got.Last.Line != 2 {
		t.Fatalf("last skipped = %+v, want a.jsonl line 2", got.Last)
	}

	// A replay of the same epoch drops the same record again; the total
	// counts it once.
	read(t, src, nil, firstOffset)
	if got := rep.Skipped(); got.Epoch != 1 || got.Total != 1 {
		t.Fatalf("after a replay: %+v, want the same count", got)
	}

	// A later epoch counts its own records, on top of the earlier ones.
	put(t, store, "b.jsonl", "also not json\n"+`{"id":4,"amount":40}`+"\n")
	secondOffset := latest(t, src, firstOffset)
	if got := read(t, src, firstOffset, secondOffset); !slices.Equal(got, zset.Insert(order{4, 40})) {
		t.Fatalf("second epoch rows = %v", got)
	}
	if got := rep.Skipped(); got.Epoch != 1 || got.Total != 2 || got.Last.File != "b.jsonl" {
		t.Fatalf("after the second epoch: %+v, want 1 this epoch and 2 in all from b.jsonl", got)
	}
}

// The same for a Rows source, which decodes an epoch in Latest and may
// decode it again in Read.
func TestSkippedRowsAreCounted(t *testing.T) {
	dir, store := bucket(t)
	put(t, store, "a.jsonl", `{"id":1}`+"\n"+"not json\n"+`{"id":3}`+"\n")

	src := files.Rows("orders", dir, files.JSON, files.IngestMode(files.Permissive))
	if got := src.Skipped(); got.Total != 0 {
		t.Fatalf("before any read: %+v, want zero", got)
	}
	var attempt ingeststats.Counts
	ctx := attempt.Context(t.Context())
	firstOffset, err := src.Latest(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	// Inferring the initial schema reads the same file; its records are
	// counted by the epoch that reads them, not twice.
	got := src.Skipped()
	if got.Epoch != 1 || got.Total != 1 || got.Last == nil || got.Last.Line != 2 {
		t.Fatalf("after Latest: %+v, want 1 record skipped at line 2", got)
	}

	// Read takes the rows Latest decoded: nothing is dropped again.
	if got := attempt.Records.Load(); got != 0 {
		t.Fatalf("planning charged %d skipped records before Read", got)
	}
	batch, err := src.Read(ctx, nil, firstOffset)
	if err != nil {
		t.Fatal(err)
	}
	if len(batch.Rows) != 2 {
		t.Fatalf("rows = %v, want 2", batch.Rows)
	}
	if got := src.Skipped(); got.Epoch != 1 || got.Total != 1 {
		t.Fatalf("after Read: %+v, want the same count", got)
	}

	if got := attempt.Records.Load(); got != 1 {
		t.Fatalf("cached read charged %d skips, want one", got)
	}

	// A replay is another attempt, but the source total stays the same.
	var replay ingeststats.Counts
	if _, err := src.Read(replay.Context(t.Context()), nil, firstOffset); err != nil {
		t.Fatal(err)
	}
	if got := replay.Records.Load(); got != 1 {
		t.Fatalf("replay charged %d skips, want one", got)
	}
	if got := src.Skipped(); got.Epoch != 1 || got.Total != 1 {
		t.Fatalf("after a replay: %+v, want the same count", got)
	}
}
