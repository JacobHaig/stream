package files_test

import (
	"encoding/json"
	"errors"
	"maps"
	"slices"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/uhstray-io/stream/format"
	"github.com/uhstray-io/stream/source/files"
	"github.com/uhstray-io/stream/storage"
	"github.com/uhstray-io/stream/storage/s3/s3test"
	"github.com/uhstray-io/stream/stream"
	"github.com/uhstray-io/stream/stream/streamtest"
	"github.com/uhstray-io/stream/zset"
)

type order struct {
	ID     int64 `json:"id" csv:"id"`
	Amount int64 `json:"amount" csv:"amount"`
}

// backends runs fn against a local directory and the fake S3 server. The S3
// case sets environment variables, so tests that use it are not parallel.
func backends(t *testing.T, fn func(t *testing.T, url string, b storage.Bucket)) {
	t.Run("local", func(t *testing.T) {
		dir := t.TempDir()
		b, err := storage.Open(t.Context(), dir)
		if err != nil {
			t.Fatal(err)
		}
		fn(t, dir, b)
	})
	t.Run("s3", func(t *testing.T) {
		srv := s3test.NewServer(t)
		srv.SetEnv(t)
		url := srv.URL("lake", "landing/orders/")
		b, err := storage.Open(t.Context(), url)
		if err != nil {
			t.Fatal(err)
		}
		fn(t, url, b)
	})
}

func put(t *testing.T, b storage.Bucket, key, content string) {
	t.Helper()
	if err := b.Put(t.Context(), key, strings.NewReader(content)); err != nil {
		t.Fatal(err)
	}
}

func latest[T any](t *testing.T, src stream.Source[T], from stream.Offset) stream.Offset {
	t.Helper()
	to, err := src.Latest(t.Context(), from)
	if err != nil {
		t.Fatal(err)
	}
	return to
}

func read[T any](t *testing.T, src stream.Source[T], from, to stream.Offset) zset.Batch[T] {
	t.Helper()
	b, err := src.Read(t.Context(), from, to)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func offsetFiles(t *testing.T, o stream.Offset) []string {
	t.Helper()
	var doc struct {
		Files []struct {
			Key  string
			Size int64
			ETag string
		}
	}
	if err := json.Unmarshal(o, &doc); err != nil {
		t.Fatalf("offset %q: %v", o, err)
	}
	var keys []string
	for _, f := range doc.Files {
		if f.Size <= 0 || f.ETag == "" {
			t.Fatalf("offset entry %+v lacks size or etag", f)
		}
		keys = append(keys, f.Key)
	}
	return keys
}

func TestIncremental(t *testing.T) {
	backends(t, func(t *testing.T, url string, b storage.Bucket) {
		put(t, b, "b.jsonl", `{"id":3,"amount":30}`+"\n")
		put(t, b, "a.jsonl", `{"id":1,"amount":10}`+"\n"+`{"id":2,"amount":20}`+"\n")
		put(t, b, "sub/c.jsonl", `{"id":4,"amount":40}`)
		put(t, b, "_SUCCESS", "")
		put(t, b, ".a.jsonl.tmp", "garbage")
		put(t, b, "_tmp/d.jsonl", "garbage")

		src := files.Source[order]("orders", url, format.JSONLines[order]())
		if a, ok := src.(stream.AppendOnlySource); !ok || !a.AppendOnly() {
			t.Fatal("file source must be append-only")
		}
		if src.Name() != "orders" {
			t.Fatalf("name = %q", src.Name())
		}
		o1 := latest(t, src, nil)
		if got := offsetFiles(t, o1); !slices.Equal(got, []string{"a.jsonl", "b.jsonl", "sub/c.jsonl"}) {
			t.Fatalf("files = %v", got)
		}
		b1 := read(t, src, nil, o1)
		want := zset.Insert(order{1, 10}, order{2, 20}, order{3, 30}, order{4, 40})
		if !slices.Equal(b1, want) {
			t.Fatalf("Read = %v, want %v", b1, want)
		}
		// Replay of the same range gives the same batch.
		if again := read(t, src, nil, o1); !slices.Equal(again, b1) {
			t.Fatalf("replay = %v, want %v", again, b1)
		}
		// Nothing new.
		if o := latest(t, src, o1); string(o) != string(o1) {
			t.Fatalf("Latest with nothing new = %s, want %s", o, o1)
		}
		// A new file that sorts before the files already read is found.
		put(t, b, "0.jsonl", `{"id":5,"amount":50}`)
		o2 := latest(t, src, o1)
		if got := read(t, src, o1, o2); !slices.Equal(got, zset.Insert(order{5, 50})) {
			t.Fatalf("second epoch = %v", got)
		}
		if got := read(t, src, o1, o1); len(got) != 0 {
			t.Fatalf("empty range = %v", got)
		}
		if _, err := src.Read(t.Context(), o2, o1); err == nil {
			t.Fatal("from not a subset of to: want error")
		}
		// A fresh instance (a restarted process) continues from the offset.
		src2 := files.Source[order]("orders", url, format.JSONLines[order]())
		if o := latest(t, src2, o2); string(o) != string(o2) {
			t.Fatalf("restarted source found new files: %s", o)
		}
	})
}

func TestMaxFilesPerEpoch(t *testing.T) {
	backends(t, func(t *testing.T, url string, b storage.Bucket) {
		for _, k := range []string{"3", "1", "2"} {
			put(t, b, k+".jsonl", `{"id":`+k+`}`)
		}
		src := files.Source[order]("orders", url, format.JSONLines[order](), files.MaxFilesPerEpoch(2))
		var from stream.Offset
		var epochs [][]int64
		for {
			to := latest(t, src, from)
			if string(to) == string(from) {
				break
			}
			var ids []int64
			for _, c := range read(t, src, from, to) {
				ids = append(ids, c.Row.ID)
			}
			epochs = append(epochs, ids)
			from = to
		}
		if len(epochs) != 2 || !slices.Equal(epochs[0], []int64{1, 2}) || !slices.Equal(epochs[1], []int64{3}) {
			t.Fatalf("epochs = %v, want [[1 2] [3]]", epochs)
		}
	})
}

func TestGlobAndCSV(t *testing.T) {
	backends(t, func(t *testing.T, url string, b storage.Bucket) {
		put(t, b, "x.csv", "id,amount\n1,10\n2,20\n")
		put(t, b, "x.jsonl", `{"id":9}`)
		put(t, b, "day=1/y.csv", "amount,id\n30,3\n")
		top := files.Source[order]("orders", url, format.CSV[order](), files.Glob("*.csv"))
		if got := read(t, top, nil, latest(t, top, nil)); !slices.Equal(got, zset.Insert(order{1, 10}, order{2, 20})) {
			t.Fatalf("*.csv = %v", got)
		}
		nested := files.Source[order]("orders", url, format.CSV[order](), files.Glob("*/*.csv"))
		if got := read(t, nested, nil, latest(t, nested, nil)); !slices.Equal(got, zset.Insert(order{3, 30})) {
			t.Fatalf("*/*.csv = %v", got)
		}
		bad := files.Source[order]("orders", url, format.CSV[order](), files.Glob("[x"))
		if _, err := bad.Latest(t.Context(), nil); err == nil {
			t.Fatal("malformed glob: want error")
		}
	})
}

func TestBadRecords(t *testing.T) {
	backends(t, func(t *testing.T, url string, b storage.Bucket) {
		put(t, b, "a.jsonl", `{"id":1}`+"\n"+`{"id":oops}`+"\n\n"+`{"id":3}`+"\r\n"+`not json`+"\n")
		put(t, b, "b.csv", "id,amount\n1,10\nx,20\n3,30\n")

		// Default: fail with the file and the line.
		strict := files.Source[order]("orders", url, format.JSONLines[order](), files.Glob("*.jsonl"))
		_, err := strict.Read(t.Context(), nil, latest(t, strict, nil))
		var bre *files.BadRecordError
		var de *format.DecodeError
		if !errors.As(err, &bre) || bre.File != "a.jsonl" || bre.Line != 2 || !errors.As(err, &de) {
			t.Fatalf("err = %v, want BadRecordError for a.jsonl line 2", err)
		}
		if !strings.Contains(err.Error(), "a.jsonl") || !strings.Contains(err.Error(), "line 2") {
			t.Fatalf("error text %q lacks file or line", err)
		}

		// Skip: count the bad records and keep the good ones.
		var skipped atomic.Int64
		var lines []int
		lenient := files.Source[order]("orders", url, format.JSONLines[order](), files.Glob("*.jsonl"),
			files.SkipBadRecords(func(e *files.BadRecordError) { skipped.Add(1); lines = append(lines, e.Line) }))
		got := read(t, lenient, nil, latest(t, lenient, nil))
		if !slices.Equal(got, zset.Insert(order{ID: 1}, order{ID: 3})) || skipped.Load() != 2 || !slices.Equal(lines, []int{2, 5}) {
			t.Fatalf("skip jsonl: rows %v, skipped %d at lines %v", got, skipped.Load(), lines)
		}

		csvSkip := files.Source[order]("orders", url, format.CSV[order](), files.Glob("*.csv"), files.SkipBadRecords(nil))
		if got := read(t, csvSkip, nil, latest(t, csvSkip, nil)); !slices.Equal(got, zset.Insert(order{1, 10}, order{3, 30})) {
			t.Fatalf("skip csv: rows %v", got)
		}
		// A CSV header error is never skipped.
		put(t, b, "c.csv", "id,amount,unknown\n1,10,x\n")
		header := files.Source[order]("orders", url, format.CSV[order](format.CSVUnknownColumns(format.RejectUnknownColumns)), files.Glob("c.csv"), files.SkipBadRecords(nil))
		if _, err := header.Read(t.Context(), nil, latest(t, header, nil)); !errors.As(err, &bre) || bre.Line != 1 {
			t.Fatalf("csv header error = %v, want BadRecordError at line 1", err)
		}
	})
}

// A file source feeding a streaming table, epoch by epoch.
func TestInPipeline(t *testing.T) {
	backends(t, func(t *testing.T, url string, b storage.Bucket) {
		p := stream.NewPipeline("ingest")
		orders := p.StreamingTable("orders",
			p.Read(files.Source[order]("orders", url, format.JSONLines[order](), files.MaxFilesPerEpoch(1))),
			stream.Expect("positive", func(o order) bool { return o.Amount > 0 }, stream.Drop))
		h := streamtest.MustNew(t, p)

		put(t, b, "1.jsonl", `{"id":1,"amount":10}`+"\n"+`{"id":2,"amount":-1}`)
		put(t, b, "2.jsonl", `{"id":3,"amount":30}`)
		h.MustStep(t)
		if got := streamtest.Contents(h, orders); !maps.Equal(got, map[order]int64{{1, 10}: 1}) {
			t.Fatalf("after epoch 1: %v", got)
		}
		h.MustStep(t)
		h.MustStep(t) // nothing new
		want := map[order]int64{{1, 10}: 1, {3, 30}: 1}
		if got := streamtest.Contents(h, orders); !maps.Equal(got, want) {
			t.Fatalf("after epoch 3: %v, want %v", got, want)
		}
	})
}

// A file that changes between planning and reading (or between a first read
// and a replay) fails the read instead of returning different rows.
func TestChangedFileFailsRead(t *testing.T) {
	backends(t, func(t *testing.T, url string, b storage.Bucket) {
		put(t, b, "a.jsonl", `{"id":1}`)
		src := files.Source[order]("orders", url, format.JSONLines[order]())
		to := latest(t, src, nil)
		first := read(t, src, nil, to)

		// Overwritten with other content (a different size).
		put(t, b, "a.jsonl", `{"id":1}`+"\n"+`{"id":2}`)
		_, err := src.Read(t.Context(), nil, to)
		if err == nil || !strings.Contains(err.Error(), "a.jsonl changed") || !strings.Contains(err.Error(), "immutable") {
			t.Fatalf("replay of a grown file = %v, want a changed-file error", err)
		}
		// Overwritten with the same size: the ETag tells.
		put(t, b, "a.jsonl", `{"id":7}`)
		if _, err := src.Read(t.Context(), nil, to); err == nil || !strings.Contains(err.Error(), "changed") {
			t.Fatalf("replay of a rewritten file = %v, want a changed-file error", err)
		}
		// Restoring the original content makes the replay valid again on
		// backends whose ETag is a content hash (S3); either way it must not
		// return rows other than the first read's.
		put(t, b, "a.jsonl", `{"id":1}`)
		if got, err := src.Read(t.Context(), nil, to); err == nil && !slices.Equal(got, first) {
			t.Fatalf("replay = %v, want %v", got, first)
		}
		// A changed file is not read again by later epochs.
		if again := latest(t, src, to); string(again) != string(to) {
			t.Fatalf("Latest after a change = %s, want %s", again, to)
		}
	})
}
