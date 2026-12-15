package files

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/uhstray-io/stream/storage"
)

// BenchmarkListKnownFolder times one listing of a folder whose files the
// offset already records. That is the work a source check does whenever
// the cheap revision check cannot answer: every 30 seconds on a local
// folder, and on every check on a backend with no revision token, S3
// among them. It is the path that checks a recorded file against what the
// offset holds for it, so it is where that check could cost something.
func BenchmarkListKnownFolder(b *testing.B) {
	const fileCount = 10000
	ctx := context.Background()
	bucket, err := storage.Open(ctx, b.TempDir())
	if err != nil {
		b.Fatal(err)
	}
	for i := range fileCount {
		key := fmt.Sprintf("part-%06d.jsonl", i)
		if err := bucket.Put(ctx, key, strings.NewReader(`{"id":1}`+"\n")); err != nil {
			b.Fatal(err)
		}
	}
	var done readState
	for info, err := range bucket.List(ctx, "") {
		if err != nil {
			b.Fatal(err)
		}
		done.Recent = append(done.Recent, entryOf(info))
	}
	if len(done.Recent) != fileCount {
		b.Fatalf("listed %d files, want %d", len(done.Recent), fileCount)
	}
	done.Read = int64(len(done.Recent))
	errorf := func(format string, args ...any) error { return fmt.Errorf(format, args...) }
	b.ResetTimer()
	for b.Loop() {
		added, _, err := listNew(ctx, bucket, config{}, done, &readSet{}, seal{}, errorf)
		if err != nil || len(added) != 0 {
			b.Fatalf("added %d, err %v", len(added), err)
		}
	}
}
