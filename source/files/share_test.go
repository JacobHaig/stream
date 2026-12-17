package files

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/uhstray-io/stream/format"
	"github.com/uhstray-io/stream/internal/dataflow"
	"github.com/uhstray-io/stream/internal/nodemem"
	"github.com/uhstray-io/stream/storage"
	"github.com/uhstray-io/stream/zset"
)

// readLog writes down each epoch of a source and each piece of an epoch, so
// that two ways of reading can be compared whole.
func readLog(t *testing.T, ctx context.Context, latest func(context.Context, []byte) ([]byte, error),
	split func(context.Context, []byte, []byte) (bool, error), read func(ctx context.Context, from, upto []byte, piece func(string)) error) string {
	t.Helper()
	var log strings.Builder
	var from []byte
	for epoch := 1; ; epoch++ {
		upto, err := latest(ctx, from)
		if err != nil {
			t.Fatal(err)
		}
		if string(upto) == string(from) {
			return log.String()
		}
		inPieces, err := split(ctx, from, upto)
		if err != nil {
			t.Fatal(err)
		}
		fmt.Fprintf(&log, "epoch %d, in pieces %v\n", epoch, inPieces)
		if err := read(ctx, from, upto, func(piece string) { fmt.Fprintf(&log, "  %s\n", piece) }); err != nil {
			t.Fatal(err)
		}
		from = upto
	}
}

// A share of the engine's limit must act on a source exactly as a
// MemoryBound of that size does: the same epochs, the same pieces, the same
// rows. A share above the source's own bound changes nothing.
func TestShareActsAsAMemoryBound(t *testing.T) {
	const small = 2 << 10
	bucket := newTimedBucket()
	line := func(number, width int) string {
		return fmt.Sprintf("{\"id\":%d,\"note\":%q}\n", number, strings.Repeat("n", width))
	}
	for file := range 6 { // several epochs of small files
		bucket.writeText(t, fmt.Sprintf("a%d.jsonl", file), strings.Repeat(line(file, 60), 10), time.Now())
	}
	bucket.writeText(t, "b.jsonl", strings.Repeat(line(99, 90), 200), time.Now())
	opener := Opener(func(context.Context, string) (storage.Bucket, error) { return bucket, nil })

	rows := func(ctx context.Context, options ...Option) string {
		src := Rows("raw", "mem://landing/", JSON, append(options, opener)...)
		return readLog(t, ctx, src.Latest, src.ReadsInPieces, func(ctx context.Context, from, upto []byte, piece func(string)) error {
			return src.ReadChunked(ctx, from, upto, func(batch dataflow.RowBatch) error {
				piece(fmt.Sprint(batch.Rows))
				return nil
			})
		})
	}
	type note struct {
		ID   int    `json:"id"`
		Note string `json:"note"`
	}
	typed := func(ctx context.Context, options ...Option) string {
		src := Source("raw", "mem://landing/", format.JSONLines[note](), append(options, opener)...).(*source[note])
		return readLog(t, ctx,
			func(ctx context.Context, from []byte) ([]byte, error) { return src.Latest(ctx, from) },
			func(ctx context.Context, from, upto []byte) (bool, error) { return src.ReadsInPieces(ctx, from, upto) },
			func(ctx context.Context, from, upto []byte, piece func(string)) error {
				return src.ReadChunked(ctx, from, upto, func(batch zset.Batch[note]) error {
					piece(fmt.Sprint(batch))
					return nil
				})
			})
	}
	for name, read := range map[string]func(context.Context, ...Option) string{"rows": rows, "typed": typed} {
		t.Run(name, func(t *testing.T) {
			bounded := read(t.Context(), MemoryBound(small))
			whole := read(t.Context(), MemoryBound(1<<20))
			if bounded == whole {
				t.Fatal("the small bound changed nothing, so the test shows nothing")
			}
			if got := read(nodemem.WithShare(t.Context(), small), MemoryBound(1<<20)); got != bounded {
				t.Errorf("a share of %d reads\n%.600s\nand a bound of it\n%.600s", small, got, bounded)
			}
			if got := read(nodemem.WithShare(t.Context(), 1<<30), MemoryBound(small)); got != bounded {
				t.Error("a share above the source's own bound changed how it reads")
			}
		})
	}
}

// Under a limit, rows of an epoch that has not begun are held by nobody, so
// the source must not decode them.
func TestShareKeepsNoRowsForLater(t *testing.T) {
	bucket := newTimedBucket()
	for _, file := range []string{"a.jsonl", "b.jsonl", "c.jsonl"} {
		bucket.writeText(t, file, "{\"id\":1}\n", time.Now())
	}
	src := Rows("raw", "mem://landing/", JSON, MaxFilesPerEpoch(1),
		Opener(func(context.Context, string) (storage.Bucket, error) { return bucket, nil }))
	ctx := nodemem.WithShare(t.Context(), 1<<20)
	first, err := src.Latest(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	if src.next != nil {
		t.Error("the source decodes the next epoch ahead")
	}
	second, err := src.Latest(ctx, first)
	if err != nil {
		t.Fatal(err)
	}
	if src.cache == nil {
		t.Fatal("planning kept no rows, so the test shows nothing")
	}
	// A recompute reads from the beginning, not what was planned.
	if _, err := src.Read(ctx, nil, second); err != nil {
		t.Fatal(err)
	}
	if src.cache != nil {
		t.Error("the planned rows are held beside those of another read")
	}
}

// The error of a record that does not fit has to name what set the bound.
func TestRecordOverTheShareNamesTheLimit(t *testing.T) {
	bucket := newTimedBucket()
	bucket.writeText(t, "wide.jsonl", "{\"note\":\""+strings.Repeat("w", 5000)+"\"}\n", time.Now())
	src := Rows("raw", "mem://landing/", JSON,
		Opener(func(context.Context, string) (storage.Bucket, error) { return bucket, nil }))
	_, err := src.Latest(nodemem.WithShare(t.Context(), 1000), nil)
	if err == nil || !strings.Contains(err.Error(), "engine.MemoryLimit") || !strings.Contains(err.Error(), "wide.jsonl") {
		t.Errorf("got %v, want the file and engine.MemoryLimit named", err)
	}
}
