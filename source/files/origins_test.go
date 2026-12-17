package files

import (
	"context"
	"runtime"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/uhstray-io/stream/internal/dataflow"
	"github.com/uhstray-io/stream/row"
	"github.com/uhstray-io/stream/storage"
)

func TestRecordOriginsAfterRecovery(t *testing.T) {
	for _, test := range []struct {
		name               string
		original, accepted string
		csv                bool
		offsets            []int64
	}{
		{"JSON lines", "bad\r\n \n {}\r\nx\n{}", "\n \n {}\r\n\n{}", false, []int64{7, 14}},
		{"CSV records", "\r\na\r\nbad,row\r\n\"x\r\ny\"\r\n\n \r\nx", "\r\na\r\n\n\"x\r\ny\"\r\n\n \r\nx", true, []int64{14, 23, 26}},
	} {
		t.Run(test.name, func(t *testing.T) {
			first := Origin{Source: "events", File: "day/one", Offset: 1 << 33}
			var want []Origin
			for _, offset := range test.offsets {
				want = append(want, Origin{Source: first.Source, File: first.File, Offset: first.Offset + offset})
			}
			got, err := recordOrigins([]byte(test.original), []byte(test.accepted), test.csv, first, len(want))
			if err != nil || !slices.Equal(got, want) {
				t.Fatalf("got %v, %v, want %v", got, err, want)
			}
		})
	}
}

func originSource(bucket storage.Bucket, format Format, opts ...Option) *RowsSource {
	opts = append(opts, Opener(func(context.Context, string) (storage.Bucket, error) { return bucket, nil }))
	return Rows("events", "mem://landing/", format, opts...)
}

func readOrigins(t *testing.T, src *RowsSource, from, upto []byte, want []Origin) dataflow.RowBatch {
	t.Helper()
	calls := 0
	ctx := WithOrigins(t.Context(), func(got []Origin) {
		calls++
		if !slices.Equal(got, want) {
			t.Fatalf("origins %v, want %v", got, want)
		}
	})
	batch, err := src.Read(ctx, from, upto)
	if err != nil || calls != 1 || len(batch.Rows) != len(want) {
		t.Fatalf("read %d changes, %d callbacks, err %v, want %d changes and one callback", len(batch.Rows), calls, err, len(want))
	}
	return batch
}

func TestOriginsAcrossChunks(t *testing.T) {
	for _, test := range []struct {
		format  Format
		input   string
		records []string
	}{
		{JSON, "\r\n {\"id\":1}\r\noops\r\n\t\n {\"id\":1}\r\nbad\n{\"id\":2.5}", []string{" {\"id\":1}", " {\"id\":1}", "{\"id\":2.5}"}},
		{CSV, strings.Repeat("\r\n", 8) + "id,note\r\n1,\"a\r\nb\"\r\nwrong\r\n\r\n1,\"a\r\nb\"\r\n2,\"é\"\"c\"", []string{"1,\"a\r\nb\"", "1,\"a\r\nb\"", "2,\"é\"\"c\""}},
	} {
		t.Run(test.format.Name, func(t *testing.T) {
			bucket := newTimedBucket()
			const key = "day/one"
			bucket.writeText(t, key, test.input, time.Now())
			var want []Origin
			start := 0
			for _, record := range test.records {
				index := strings.Index(test.input[start:], record)
				if index < 0 {
					t.Fatalf("missing fixture record %q", record)
				}
				want = append(want, Origin{"events", key, int64(start + index)})
				start += index + len(record)
			}
			source := originSource(bucket, test.format, IngestMode(Permissive))
			planning := WithOrigins(t.Context(), func([]Origin) { t.Fatal("planning emitted origins") })
			upto, err := source.Latest(planning, nil)
			if err != nil {
				t.Fatal(err)
			}
			whole := readOrigins(t, source, nil, upto, want)
			for _, bound := range []int64{15, 21, 28} {
				split := originSource(bucket, test.format, IngestMode(Permissive), MemoryBound(bound))
				pinned, err := split.Latest(planning, nil)
				if err != nil {
					t.Fatal(err)
				}
				var got []Origin
				var pieces, calls int
				ctx := WithOrigins(t.Context(), func(origins []Origin) {
					calls++
					got = origins
				})
				total := 0
				err = split.ReadChunked(ctx, nil, pinned, func(piece dataflow.RowBatch) error {
					pieces++
					end := total + len(piece.Rows)
					if calls != pieces || end > len(want) || !slices.Equal(got, want[total:end]) || !slices.Equal(piece.Rows, whole.Rows[total:end]) {
						t.Fatalf("bound %d, piece %d: %v at %v, want the next rows from %v at %v", bound, pieces, piece.Rows, got, whole.Rows, want)
					}
					total = end
					return nil
				})
				if err != nil || pieces < 2 || total != len(want) {
					t.Fatalf("bound %d, %d pieces, %d rows, error %v", bound, pieces, total, err)
				}
				readOrigins(t, split, nil, upto, want)
			}
		})
	}
}

func TestOriginsAcrossParallelParts(t *testing.T) {
	defer runtime.GOMAXPROCS(runtime.GOMAXPROCS(2))
	// The midpoint lands inside the second line. The first part widens
	// the schema, invalidating any speculative read of the second part.
	const key = "parts.json"
	prefix := "{\"id\":1.5}\r\n"
	long := strings.Repeat(" ", 2*minPartBytes) + "{\"id\":2}\r\n"
	skipped := "bad\r\n\n"
	input := prefix + long + skipped + "{\"id\":3}"
	bucket := newTimedBucket()
	bucket.writeText(t, key, input, time.Now())
	schema := row.MustSchema(row.Column{Name: "id", Kind: row.KindInt})
	source := originSource(bucket, JSON, WithSchema(schema), IngestMode(Permissive))
	if len(source.units([]fileEntry{{Size: int64(len(input))}}, false)) != 2 {
		t.Fatal("fixture must split into two parts")
	}
	upto, err := source.Latest(WithOrigins(t.Context(), nil), nil)
	if err != nil {
		t.Fatal(err)
	}
	want := []Origin{{"events", key, 0}, {"events", key, int64(len(prefix))}, {"events", key, int64(len(prefix + long + skipped))}}
	batch := readOrigins(t, source, nil, upto, want)
	runtime.GOMAXPROCS(1)
	replay := readOrigins(t, originSource(bucket, JSON, IngestMode(Permissive)), nil, upto, want)
	if !slices.Equal(replay.Rows, batch.Rows) {
		t.Fatalf("serial replay changed %v to %v", batch.Rows, replay.Rows)
	}
}

func TestOriginsPrefetchAndCache(t *testing.T) {
	bucket := newTimedBucket()
	stamp := time.Now()
	for _, key := range []string{"a", "b", "c"} {
		bucket.writeText(t, key, "bad\n{\"id\":1}\n", stamp)
	}
	for _, capture := range []bool{false, true} {
		source := originSource(bucket, JSON, IngestMode(Permissive), MaxFilesPerEpoch(1))
		ctx := t.Context()
		if capture {
			ctx = WithOrigins(ctx, nil)
		}
		first, err := source.LatestWithin(ctx, nil, 1)
		if err != nil {
			t.Fatal(err)
		}
		pending := source.next
		if pending == nil {
			t.Fatal("no prefetch")
		}
		<-pending.done
		if pending.err != nil || (source.cache.origins != nil) != capture || (pending.origins != nil) != capture {
			t.Fatalf("cache and prefetch must match capture=%v, err %v", capture, pending.err)
		}
		readOrigins(t, source, nil, first, []Origin{{"events", "a", 4}})
		rest, err := source.Latest(WithOrigins(t.Context(), nil), first)
		if err != nil {
			t.Fatal(err)
		}
		readOrigins(t, source, first, rest, []Origin{{"events", "b", 4}})
		final, err := source.Latest(WithOrigins(t.Context(), nil), rest)
		if err != nil {
			t.Fatal(err)
		}
		readOrigins(t, source, rest, final, []Origin{{"events", "c", 4}})
		readOrigins(t, source, nil, final, []Origin{{"events", "a", 4}, {"events", "b", 4}, {"events", "c", 4}})
	}
}

func TestOriginsSkipFailedPiece(t *testing.T) {
	bucket := newTimedBucket()
	const record = "{\"id\":1}\n"
	const broken = record + "bad\n"
	bucket.writeText(t, "data", record+broken+record, time.Now())
	source := originSource(bucket, JSON, MemoryBound(int64(len(broken))), IngestMode(Permissive), SkipBad(SkipSegment), ChunkRetries(1))
	planning := WithOrigins(t.Context(), func([]Origin) { t.Fatal("preview or planning emitted origins") })
	if _, err := source.SampleRead(planning, 1, 0); err != nil {
		t.Fatal(err)
	}
	upto, err := source.Latest(planning, nil)
	if err != nil {
		t.Fatal(err)
	}
	readOrigins(t, source, nil, upto, []Origin{{"events", "data", 0}, {"events", "data", int64(len(record + broken))}})
	strict := originSource(bucket, JSON, MemoryBound(int64(len(broken))))
	if _, err := strict.Read(WithOrigins(t.Context(), func([]Origin) { t.Fatal("failed read emitted origins") }), nil, upto); err == nil {
		t.Fatal("strict read accepted broken record")
	}
}
