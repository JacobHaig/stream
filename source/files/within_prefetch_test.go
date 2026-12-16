package files

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/uhstray-io/stream/internal/dataflow"
	"github.com/uhstray-io/stream/storage"
)

// A small file followed by a large one must not cause read-ahead to
// decode the large file in a single buffer while the small one commits.
func TestThrottledPrefetchLeavesLargeFileForTheNextEpoch(t *testing.T) {
	bucket := newTimedBucket()
	bucket.write(t, "a.jsonl", 1, time.Now())
	const count = 500
	bucket.writeText(t, "b.jsonl", strings.Repeat("{\"id\":2}\n", count), time.Now())
	src := Rows("raw", "mem://landing/", JSON, MemoryBound(1024), Opener(func(context.Context, string) (storage.Bucket, error) { return bucket, nil }))
	first, err := src.LatestWithin(t.Context(), nil, 1)
	if err != nil {
		t.Fatal(err)
	}
	pending := src.next
	if pending != nil {
		<-pending.done
		if !errors.Is(pending.err, errNoPrefetch) {
			t.Fatalf("prefetched %d rows of an oversized file, error %v", len(pending.rows), pending.err)
		}
	}
	second, err := src.LatestWithin(t.Context(), first, 1)
	if err != nil {
		t.Fatal(err)
	}
	var pieces, rows int
	if err := src.ReadChunked(t.Context(), first, second, func(chunk dataflow.RowBatch) error {
		pieces++
		rows += len(chunk.Rows)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if pieces < 2 || rows != count {
		t.Fatalf("second epoch had %d pieces and %d rows, want several pieces and %d rows", pieces, rows, count)
	}
}
