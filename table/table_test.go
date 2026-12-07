package table_test

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	mrand "math/rand/v2"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/uhstray-io/stream/storage"
	"github.com/uhstray-io/stream/storage/s3/s3test"
	"github.com/uhstray-io/stream/stream"
	"github.com/uhstray-io/stream/stream/streamtest"
	"github.com/uhstray-io/stream/table"
	"github.com/uhstray-io/stream/zset"
)

type row struct {
	K int    `json:"k"`
	V string `json:"v"`
}

var writerA = table.WriterID{Pipeline: "p", Table: "a"}

// locations returns a fresh table location for each local backend.
func locations(t *testing.T) map[string]string {
	t.Helper()
	return map[string]string{
		"local": t.TempDir() + "/tbl",
		"mem":   "mem://tabletest/" + strings.ToLower(rand.Text()),
	}
}

func eachLocation(t *testing.T, fn func(t *testing.T, loc string)) {
	for name, loc := range locations(t) {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			fn(t, loc)
		})
	}
}

func changes[T any](b zset.Batch[T]) func(func(any, int64) bool) {
	return func(yield func(any, int64) bool) {
		for r, w := range b.Rows() {
			if !yield(r, w) {
				return
			}
		}
	}
}

func mustOpen(t *testing.T, loc string, id table.WriterID) *table.Writer {
	t.Helper()
	w, err := table.OpenWriter(t.Context(), loc, id)
	if err != nil {
		t.Fatal(err)
	}
	return w
}

func mustCommit(t *testing.T, w *table.Writer, epoch uint64, b zset.Batch[row]) (int64, bool) {
	t.Helper()
	v, ok, err := w.Commit(t.Context(), epoch, changes(b))
	if err != nil {
		t.Fatalf("commit epoch %d: %v", epoch, err)
	}
	return v, ok
}

func snapshotMap(t *testing.T, loc string) map[row]int64 {
	t.Helper()
	b, err := table.SnapshotBatch[row](t.Context(), loc)
	if err != nil {
		t.Fatal(err)
	}
	return zset.ToMap(b)
}

func TestWriterIdempotent(t *testing.T) {
	eachLocation(t, func(t *testing.T, loc string) {
		ctx := t.Context()
		w := mustOpen(t, loc, writerA)
		if _, ok, err := w.LastEpoch(ctx); err != nil || ok {
			t.Fatalf("LastEpoch on new table = ok %v, err %v; want no epoch", ok, err)
		}
		if v, ok := mustCommit(t, w, 1, zset.Insert(row{1, "a"})); v != 1 || !ok {
			t.Fatalf("first commit = (%d, %v), want (1, true)", v, ok)
		}
		if v, ok := mustCommit(t, w, 1, zset.Insert(row{1, "a"})); v != 1 || ok {
			t.Fatalf("same epoch again = (%d, %v), want (1, false)", v, ok)
		}
		if v, ok := mustCommit(t, w, 2, zset.Insert(row{2, "b"})); v != 2 || !ok {
			t.Fatalf("epoch 2 = (%d, %v), want (2, true)", v, ok)
		}

		// A new Writer (a restarted process) sees the history from the log.
		w2 := mustOpen(t, loc, writerA)
		if e, ok, err := w2.LastEpoch(ctx); err != nil || !ok || e != 2 {
			t.Fatalf("LastEpoch after reopen = (%d, %v, %v), want 2", e, ok, err)
		}
		for _, epoch := range []uint64{1, 2} {
			if v, ok := mustCommit(t, w2, epoch, zset.Insert(row{9, "dup"})); v != 2 || ok {
				t.Fatalf("replayed epoch %d = (%d, %v), want (2, false)", epoch, v, ok)
			}
		}
		// Another writer is independent.
		wb := mustOpen(t, loc, table.WriterID{Pipeline: "p", Table: "b"})
		if v, ok := mustCommit(t, wb, 1, zset.Insert(row{3, "c"})); v != 3 || !ok {
			t.Fatalf("other writer epoch 1 = (%d, %v), want (3, true)", v, ok)
		}
		want := map[row]int64{{1, "a"}: 1, {2, "b"}: 1, {3, "c"}: 1}
		if got := snapshotMap(t, loc); !maps.Equal(got, want) {
			t.Fatalf("snapshot = %v, want %v", got, want)
		}
	})
}

func TestEmptyDeltaRecordsEpoch(t *testing.T) {
	eachLocation(t, func(t *testing.T, loc string) {
		ctx := t.Context()
		w := mustOpen(t, loc, writerA)
		mustCommit(t, w, 1, zset.Insert(row{1, "a"}))
		if v, ok := mustCommit(t, w, 2, nil); v != 2 || !ok {
			t.Fatalf("empty commit = (%d, %v), want (2, true)", v, ok)
		}
		// Weight-0 changes count as empty.
		mustCommit(t, w, 3, zset.Batch[row]{{Row: row{5, "z"}, Weight: 0}})
		e, ok, err := mustOpen(t, loc, writerA).LastEpoch(ctx)
		if err != nil || !ok || e != 3 {
			t.Fatalf("LastEpoch = (%d, %v, %v), want 3", e, ok, err)
		}
		log, err := table.Log(ctx, loc)
		if err != nil {
			t.Fatal(err)
		}
		if len(log) != 3 || !log[0].DataChange || log[1].DataChange || len(log[1].Adds) != 0 || log[2].DataChange {
			t.Fatalf("log = %+v; want 3 commits, only the first a data change", log)
		}
		n := 0
		for cs, err := range table.Changes[row](ctx, loc, 0) {
			if err != nil {
				t.Fatal(err)
			}
			n++
			if cs.Commit.Version != 1 {
				t.Fatalf("change feed yielded version %d", cs.Commit.Version)
			}
		}
		if n != 1 {
			t.Fatalf("change feed yielded %d commits, want 1", n)
		}
	})
}

func TestConcurrentWriters(t *testing.T) {
	const epochs = 15
	eachLocation(t, func(t *testing.T, loc string) {
		ctx := t.Context()
		ids := []table.WriterID{{"p1", "t"}, {"p2", "t"}, {"p3", "t"}}
		var wg sync.WaitGroup
		errs := make(chan error, len(ids))
		for i, id := range ids {
			wg.Go(func() {
				w, err := table.OpenWriter(ctx, loc, id)
				if err != nil {
					errs <- err
					return
				}
				for e := uint64(1); e <= epochs; e++ {
					b := zset.Insert(row{i*100 + int(e), id.Pipeline})
					if _, ok, err := w.Commit(ctx, e, changes(b)); err != nil || !ok {
						errs <- fmt.Errorf("%v epoch %d: ok %v err %v", id, e, ok, err)
						return
					}
				}
			})
		}
		wg.Wait()
		close(errs)
		for err := range errs {
			t.Fatal(err)
		}
		log, err := table.Log(ctx, loc)
		if err != nil {
			t.Fatal(err)
		}
		if len(log) != len(ids)*epochs {
			t.Fatalf("log has %d commits, want %d", len(log), len(ids)*epochs)
		}
		seen := map[string]bool{}
		for i, c := range log {
			if c.Version != int64(i+1) {
				t.Fatalf("commit %d has version %d", i, c.Version)
			}
			k := fmt.Sprint(*c.Writer, c.Epoch)
			if seen[k] {
				t.Fatalf("writer %v epoch %d committed twice", *c.Writer, c.Epoch)
			}
			seen[k] = true
		}
		if got := snapshotMap(t, loc); len(got) != len(ids)*epochs {
			t.Fatalf("snapshot has %d rows, want %d", len(got), len(ids)*epochs)
		}
	})
}

// Two instances of the same writer (a zombie and its replacement) race for
// the same epochs: each epoch is committed exactly once.
func TestSameWriterRace(t *testing.T) {
	const epochs = 20
	eachLocation(t, func(t *testing.T, loc string) {
		ctx := t.Context()
		var wg sync.WaitGroup
		for range 2 {
			w := mustOpen(t, loc, writerA)
			wg.Go(func() {
				for e := uint64(1); e <= epochs; e++ {
					if _, _, err := w.Commit(ctx, e, changes(zset.Insert(row{int(e), "x"}))); err != nil {
						t.Error(err)
						return
					}
				}
			})
		}
		wg.Wait()
		log, err := table.Log(ctx, loc)
		if err != nil {
			t.Fatal(err)
		}
		var got []uint64
		for _, c := range log {
			got = append(got, c.Epoch)
		}
		if !slices.IsSorted(got) || len(slices.Compact(slices.Clone(got))) != len(got) || len(got) != epochs {
			t.Fatalf("committed epochs %v, want 1..%d once each", got, epochs)
		}
	})
}

// Random deltas with retractions over many epochs, with compactions in
// between: the snapshot always equals the integrated deltas, and the change
// feed integrates to the same contents.
func TestSnapshotMatchesIntegratedDeltas(t *testing.T) {
	eachLocation(t, func(t *testing.T, loc string) {
		ctx := t.Context()
		rng := mrand.New(mrand.NewPCG(1, 2))
		w := mustOpen(t, loc, writerA)
		want := map[row]int64{}
		for e := uint64(1); e <= 40; e++ {
			var b zset.Batch[row]
			for range rng.IntN(6) {
				b = append(b, zset.Change[row]{Row: row{rng.IntN(8), "v"}, Weight: int64(1 + rng.IntN(2))})
			}
			// Retract some existing rows (never below zero).
			for _, r := range slices.Collect(maps.Keys(want)) {
				if rng.IntN(4) == 0 {
					b = append(b, zset.Change[row]{Row: r, Weight: -want[r]})
				}
			}
			mustCommit(t, w, e, b)
			zset.Integrate(want, b)
			if e%7 == 0 {
				if err := table.Compact(ctx, loc); err != nil {
					t.Fatal(err)
				}
			}
			if got := snapshotMap(t, loc); !maps.Equal(got, want) {
				t.Fatalf("epoch %d: snapshot = %v, want %v", e, got, want)
			}
		}
		feed := map[row]int64{}
		for cs, err := range table.Changes[row](ctx, loc, 0) {
			if err != nil {
				t.Fatal(err)
			}
			if !cs.Commit.DataChange || cs.Commit.Checkpoint {
				t.Fatalf("change feed yielded a non-data commit %+v", cs.Commit)
			}
			zset.Integrate(feed, cs.Delta)
		}
		if !maps.Equal(feed, want) {
			t.Fatalf("integrated change feed = %v, want %v", feed, want)
		}
		// Snapshot expands weights.
		rows, err := table.Snapshot[row](ctx, loc)
		if err != nil {
			t.Fatal(err)
		}
		var n int64
		for _, w := range want {
			n += w
		}
		if int64(len(rows)) != n {
			t.Fatalf("Snapshot has %d rows, want %d", len(rows), n)
		}
	})
}

func TestCompactionKeepsWriterEpochs(t *testing.T) {
	eachLocation(t, func(t *testing.T, loc string) {
		ctx := t.Context()
		w := mustOpen(t, loc, writerA)
		mustCommit(t, w, 1, zset.Insert(row{1, "a"}))
		mustCommit(t, w, 2, zset.Insert(row{2, "<b&>"}))
		mustCommit(t, w, 3, zset.Delete(row{1, "a"}))
		if err := table.Compact(ctx, loc); err != nil {
			t.Fatal(err)
		}
		log, err := table.Log(ctx, loc)
		if err != nil {
			t.Fatal(err)
		}
		last := log[len(log)-1]
		if !last.Checkpoint || last.DataChange || len(last.Removes) != 3 || len(last.Adds) != 1 || last.Adds[0].Rows != 1 {
			t.Fatalf("compaction commit = %+v", last)
		}
		// Compacting a compacted table does nothing.
		if err := table.Compact(ctx, loc); err != nil {
			t.Fatal(err)
		}
		if v, _ := table.LatestVersion(ctx, loc); v != 4 {
			t.Fatalf("version after second compaction = %d, want 4", v)
		}
		// A new writer finds its epoch in the checkpoint.
		w2 := mustOpen(t, loc, writerA)
		if e, ok, err := w2.LastEpoch(ctx); err != nil || !ok || e != 3 {
			t.Fatalf("LastEpoch after compaction = (%d, %v, %v), want 3", e, ok, err)
		}
		if _, ok := mustCommit(t, w2, 3, zset.Insert(row{7, "dup"})); ok {
			t.Fatal("replayed epoch 3 committed after compaction")
		}
		// Later rows cancel against the compacted file (HTML characters too).
		mustCommit(t, w2, 4, zset.Delete(row{2, "<b&>"}))
		if err := table.Compact(ctx, loc); err != nil {
			t.Fatal(err)
		}
		if got := snapshotMap(t, loc); len(got) != 0 {
			t.Fatalf("snapshot = %v, want empty", got)
		}
	})
}

func TestNegativeWeightIsCorruption(t *testing.T) {
	eachLocation(t, func(t *testing.T, loc string) {
		w := mustOpen(t, loc, writerA)
		mustCommit(t, w, 1, zset.Insert(row{1, "a"}))
		mustCommit(t, w, 2, zset.Delete(row{2, "never added"}))
		if _, err := table.SnapshotBatch[row](t.Context(), loc); err == nil || !strings.Contains(err.Error(), "negative") {
			t.Fatalf("snapshot err = %v, want negative weight error", err)
		}
		if err := table.Compact(t.Context(), loc); err == nil || !strings.Contains(err.Error(), "negative") {
			t.Fatalf("compact err = %v, want negative weight error", err)
		}
	})
}

func TestEmptyTable(t *testing.T) {
	eachLocation(t, func(t *testing.T, loc string) {
		ctx := t.Context()
		if rows, err := table.Snapshot[row](ctx, loc); err != nil || len(rows) != 0 {
			t.Fatalf("snapshot of missing table = %v, %v", rows, err)
		}
		src := table.Source[row]("feed", loc)
		if to, err := src.Latest(ctx, nil); err != nil || to != nil {
			t.Fatalf("Latest on missing table = %q, %v", to, err)
		}
		if err := table.Drop(ctx, loc); err != nil {
			t.Fatal(err)
		}
		if err := table.Compact(ctx, loc); err != nil {
			t.Fatal(err)
		}
	})
}

func TestDrop(t *testing.T) {
	eachLocation(t, func(t *testing.T, loc string) {
		ctx := t.Context()
		w := mustOpen(t, loc, writerA)
		for e := uint64(1); e <= 3; e++ {
			mustCommit(t, w, e, zset.Insert(row{int(e), "x"}))
		}
		b, err := storage.Open(ctx, loc)
		if err != nil {
			t.Fatal(err)
		}
		if err := b.Put(ctx, "other/keep.txt", strings.NewReader("keep")); err != nil {
			t.Fatal(err)
		}
		src := table.Source[row]("feed", loc)
		off, err := src.Latest(ctx, nil)
		if err != nil {
			t.Fatal(err)
		}
		if err := table.Drop(ctx, loc); err != nil {
			t.Fatal(err)
		}
		var left []string
		for info, err := range b.List(ctx, "") {
			if err != nil {
				t.Fatal(err)
			}
			left = append(left, info.Key)
		}
		if !slices.Equal(left, []string{"other/keep.txt"}) {
			t.Fatalf("objects after drop = %v", left)
		}
		// A reader ahead of the recreated table is told to refresh.
		if _, err := src.Latest(ctx, off); err == nil || !strings.Contains(err.Error(), "full refresh") {
			t.Fatalf("Latest after drop = %v, want full refresh error", err)
		}
		// The table starts again from version 1 with a fresh writer.
		if v, ok := mustCommit(t, mustOpen(t, loc, writerA), 1, zset.Insert(row{1, "new"})); v != 1 || !ok {
			t.Fatalf("commit after drop = (%d, %v)", v, ok)
		}
	})
}

func TestHintRecovery(t *testing.T) {
	eachLocation(t, func(t *testing.T, loc string) {
		ctx := t.Context()
		w := mustOpen(t, loc, writerA)
		for e := uint64(1); e <= 5; e++ {
			mustCommit(t, w, e, zset.Insert(row{int(e), "x"}))
		}
		b, err := storage.Open(ctx, loc)
		if err != nil {
			t.Fatal(err)
		}
		for _, hint := range []string{"", "2", "999", "garbage"} {
			if hint == "" {
				err = b.Delete(ctx, "_log/_last")
			} else {
				err = b.Put(ctx, "_log/_last", strings.NewReader(hint))
			}
			if err != nil {
				t.Fatal(err)
			}
			if v, err := table.LatestVersion(ctx, loc); err != nil || v != 5 {
				t.Fatalf("hint %q: latest = %d, %v; want 5", hint, v, err)
			}
		}
	})
}

func TestSourceChangeFeed(t *testing.T) {
	eachLocation(t, func(t *testing.T, loc string) {
		ctx := t.Context()
		w := mustOpen(t, loc, writerA)
		mustCommit(t, w, 1, zset.Insert(row{1, "a"}, row{2, "b"}))
		mustCommit(t, w, 2, nil) // empty: not in the feed
		mustCommit(t, w, 3, zset.Update(row{1, "a"}, row{1, "A"}))

		src := table.Source[row]("feed", loc)
		if tl, ok := src.(interface{ TableLocation() string }); !ok || tl.TableLocation() != table.NormalizeLocation(loc) {
			t.Fatalf("TableLocation missing or wrong (want %q)", table.NormalizeLocation(loc))
		}
		if a, ok := src.(stream.AppendOnlySource); !ok || a.AppendOnly() {
			t.Fatal("table source must report AppendOnly() == false by default")
		}
		to, err := src.Latest(ctx, nil)
		if err != nil || version(t, to) != 3 {
			t.Fatalf("Latest(nil) = %q, %v; want 3", to, err)
		}
		b1, err := src.Read(ctx, nil, to)
		if err != nil {
			t.Fatal(err)
		}
		want := map[row]int64{{1, "A"}: 1, {2, "b"}: 1}
		if got := zset.ToMap(b1); !maps.Equal(got, want) {
			t.Fatalf("Read(nil, 3) = %v, want %v", got, want)
		}
		// Replay of the same range is identical, including order.
		b2, err := src.Read(ctx, nil, to)
		if err != nil || !slices.Equal(b1, b2) {
			t.Fatalf("replay = %v, %v; want %v", b2, err, b1)
		}
		// Nothing new: Latest returns from. Compaction and empty commits do
		// not count as new.
		if err := table.Compact(ctx, loc); err != nil {
			t.Fatal(err)
		}
		mustCommit(t, w, 4, nil)
		if again, err := src.Latest(ctx, to); err != nil || string(again) != string(to) {
			t.Fatalf("Latest(3) with only non-data commits = %q, %v", again, err)
		}
		mustCommit(t, w, 5, zset.Delete(row{2, "b"}))
		to2, err := src.Latest(ctx, to)
		if err != nil || version(t, to2) != 6 {
			t.Fatalf("Latest(3) = %q, %v; want 6", to2, err)
		}
		b3, err := src.Read(ctx, to, to2)
		if err != nil || !zset.Equal(b3, zset.Delete(row{2, "b"})) {
			t.Fatalf("Read(3, 6) = %v, %v", b3, err)
		}
		if _, err := src.Read(ctx, to2, to); err == nil {
			t.Fatal("reversed range: want error")
		}
	})
}

func TestSourceMaxCommitsAndAppendOnly(t *testing.T) {
	eachLocation(t, func(t *testing.T, loc string) {
		ctx := t.Context()
		w := mustOpen(t, loc, writerA)
		for e := uint64(1); e <= 5; e++ {
			mustCommit(t, w, e, zset.Insert(row{int(e), "x"}))
		}
		src := table.Source[row]("orders_feed", loc, table.MaxCommitsPerEpoch(2), table.AppendOnly())
		if src.Name() != "orders_feed" || !src.(stream.AppendOnlySource).AppendOnly() {
			t.Fatal("options not applied")
		}
		var offsets []int64
		var from stream.Offset
		total := map[row]int64{}
		for {
			to, err := src.Latest(ctx, from)
			if err != nil {
				t.Fatal(err)
			}
			if string(to) == string(from) {
				break
			}
			b, err := src.Read(ctx, from, to)
			if err != nil {
				t.Fatal(err)
			}
			zset.Integrate(total, b)
			offsets = append(offsets, version(t, to))
			from = to
		}
		if !slices.Equal(offsets, []int64{2, 4, 5}) {
			t.Fatalf("offsets = %v, want [2 4 5]", offsets)
		}
		if len(total) != 5 {
			t.Fatalf("read %d rows, want 5", len(total))
		}
		mustCommit(t, w, 6, zset.Delete(row{1, "x"}))
		to, _ := src.Latest(ctx, from)
		if _, err := src.Read(ctx, from, to); err == nil || !strings.Contains(err.Error(), "AppendOnly") {
			t.Fatalf("Read of a retraction from an AppendOnly source = %v, want error", err)
		}
	})
}

type order struct {
	ID       int64 `json:"id"`
	Customer int64 `json:"customer"`
	Amount   int64 `json:"amount"`
}

func orderCustomer(o order) int64 { return o.Customer }
func orderAmount(o order) int64   { return o.Amount }

// A downstream pipeline reads an upstream materialized view's change feed
// through table.Source. Its result always equals the same query computed
// from scratch over the upstream input.
func TestPipelineReadsChangeFeed(t *testing.T) {
	loc := "mem://tabletest/" + strings.ToLower(rand.Text()) + "/spend"

	orders := streamtest.NewSource[order]("orders").AllowRetractions()
	up := stream.NewPipeline("up")
	spend := up.MaterializedView("spend", up.Read(orders).GroupBy(orderCustomer).Sum(orderAmount),
		stream.ExportTo(table.Sink[stream.KV[int64, int64]](loc, table.WriterID{Pipeline: "up", Table: "spend"})))
	uh := streamtest.MustNew(t, up)

	down := stream.NewPipeline("down")
	feed := down.Read(table.Source[stream.KV[int64, int64]]("spend_feed", loc))
	bigSpenders := down.MaterializedView("big", feed.Filter(func(kv stream.KV[int64, int64]) bool { return kv.Value >= 100 }))
	dh := streamtest.MustNew(t, down)

	rng := mrand.New(mrand.NewPCG(3, 4))
	live := map[order]int64{}
	var nextID int64
	for epoch := 1; epoch <= 30; epoch++ {
		var b zset.Batch[order]
		for range rng.IntN(5) {
			nextID++
			b = append(b, zset.Change[order]{Row: order{nextID, rng.Int64N(5), rng.Int64N(80)}, Weight: 1})
		}
		for o := range live {
			if rng.IntN(5) == 0 {
				b = append(b, zset.Change[order]{Row: o, Weight: -1})
			}
		}
		zset.Integrate(live, b)
		orders.Push(b)
		uh.MustStep(t)
		if epoch%10 == 0 {
			if err := table.Compact(t.Context(), loc); err != nil {
				t.Fatal(err)
			}
		}
		if epoch%3 != 0 { // the downstream pipeline sometimes lags behind
			continue
		}
		dh.MustStep(t)

		// From scratch: total per customer over the live orders.
		totals := map[int64]int64{}
		for o, w := range live {
			totals[o.Customer] += o.Amount * w
		}
		want := map[stream.KV[int64, int64]]int64{}
		for c, sum := range totals {
			if sum >= 100 {
				want[stream.KV[int64, int64]{Key: c, Value: sum}] = 1
			}
		}
		if got := streamtest.Contents(dh, bigSpenders); !maps.Equal(got, want) {
			t.Fatalf("epoch %d: downstream = %v, want %v", epoch, got, want)
		}
		// The stored table equals the upstream view.
		snap, err := table.SnapshotBatch[stream.KV[int64, int64]](t.Context(), loc)
		if err != nil {
			t.Fatal(err)
		}
		if got := zset.ToMap(snap); !maps.Equal(got, streamtest.Contents(uh, spend)) {
			t.Fatalf("epoch %d: table snapshot = %v, upstream view = %v", epoch, got, streamtest.Contents(uh, spend))
		}
	}
}

// The same flows against the fake S3 server, including a log write whose
// response is lost after the server stored it.
func TestS3(t *testing.T) {
	srv := s3test.NewServer(t)
	srv.SetEnv(t)
	loc := srv.URL("lake", "tables/orders")
	ctx := t.Context()

	w := mustOpen(t, loc, writerA)
	mustCommit(t, w, 1, zset.Insert(row{1, "a"}, row{2, "b"}))

	// The commit of version 2 is applied, then the response fails (and so
	// do the client's retries, which then see 412).
	srv.InjectFault(s3test.Fault{Method: "PUT", Key: "tables/orders/_log/00000000000000000002.json", Status: 500, AfterApply: true})
	v, ok, err := w.Commit(ctx, 2, changes(zset.Delete(row{1, "a"})))
	if err != nil || v != 2 || !ok {
		t.Fatalf("commit with lost response = (%d, %v, %v), want (2, true, nil)", v, ok, err)
	}
	// Replaying the epoch from a fresh writer is a no-op.
	if v, ok := mustCommit(t, mustOpen(t, loc, writerA), 2, zset.Delete(row{1, "a"})); v != 2 || ok {
		t.Fatalf("replay = (%d, %v), want (2, false)", v, ok)
	}

	// A failure that is not applied: the commit fails, the data file is an
	// orphan, and the retry succeeds.
	srv.InjectFault(s3test.Fault{Method: "PUT", Key: "tables/orders/_log/00000000000000000003.json", Status: 403, Code: "AccessDenied"})
	if _, _, err := w.Commit(ctx, 3, changes(zset.Insert(row{3, "c"}))); err == nil {
		t.Fatal("commit with a failed log write: want error")
	}
	if v, ok := mustCommit(t, w, 3, zset.Insert(row{3, "c"})); v != 3 || !ok {
		t.Fatalf("retried commit = (%d, %v), want (3, true)", v, ok)
	}
	var dataFiles int
	for _, k := range srv.Keys("lake") {
		if strings.HasPrefix(k, "tables/orders/data/") {
			dataFiles++
		}
	}
	if dataFiles != 4 { // three commits plus one orphan
		t.Fatalf("data files = %d, want 4", dataFiles)
	}
	if err := table.Compact(ctx, loc); err != nil {
		t.Fatal(err)
	}
	want := map[row]int64{{2, "b"}: 1, {3, "c"}: 1}
	if got := snapshotMap(t, loc); !maps.Equal(got, want) {
		t.Fatalf("snapshot = %v, want %v", got, want)
	}
	src := table.Source[row]("feed", loc)
	to, err := src.Latest(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	b, err := src.Read(ctx, nil, to)
	if err != nil || !maps.Equal(zset.ToMap(b), want) {
		t.Fatalf("change feed = %v, %v", b, err)
	}
	if err := table.Drop(ctx, loc); err != nil {
		t.Fatal(err)
	}
	if keys := srv.Keys("lake"); len(keys) != 0 {
		t.Fatalf("keys after drop = %v", keys)
	}
}

func TestOpenWriterValidates(t *testing.T) {
	if _, err := table.OpenWriter(context.Background(), t.TempDir(), table.WriterID{Pipeline: "p"}); err == nil {
		t.Fatal("want error for a writer id without a table")
	}
	if _, err := table.OpenWriter(context.Background(), "", writerA); err == nil {
		t.Fatal("want error for an empty location")
	}
	if _, err := table.SnapshotBatch[row](context.Background(), "nope://x"); err == nil || errors.Is(err, storage.ErrNotExist) {
		t.Fatalf("unknown scheme: err = %v", err)
	}
}

// version returns the table version in a table source offset.
func version(t *testing.T, o stream.Offset) int64 {
	t.Helper()
	var doc struct {
		Table   string
		Version int64
	}
	if err := json.Unmarshal(o, &doc); err != nil || doc.Table == "" {
		t.Fatalf("offset %q: %v", o, err)
	}
	return doc.Version
}

func TestNormalizeLocation(t *testing.T) {
	wd, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	for _, group := range [][]string{
		{"/tmp/x/t", "/tmp/x/t/", "/tmp/x//t", "/tmp/x/./t", "file:///tmp/x/t", "file:///tmp/x/t/", "file://localhost/tmp/x/t", "FILE:///tmp/x/t"},
		{"./rel/t", "rel/t", "rel/t/", "file://" + filepath.ToSlash(wd) + "/rel/t"},
		{"mem://a/t", "mem://a//t", "mem://a/t/", "mem://a/./t"},
		{"mem://a"},
		{"s3://b/p/t?region=x&endpoint=http://h:1/", "s3://b/p/t/?endpoint=http%3A%2F%2Fh%3A1%2F&region=x", "s3://b//p/t?region=x&endpoint=http://h:1/"},
	} {
		want := table.NormalizeLocation(group[0])
		if table.NormalizeLocation(want) != want {
			t.Errorf("NormalizeLocation is not idempotent on %q", want)
		}
		for _, in := range group {
			got := table.NormalizeLocation(in)
			if got != want {
				t.Errorf("NormalizeLocation(%q) = %q, want %q", in, got, want)
			}
			if tl := table.Source[row]("feed", in).(interface{ TableLocation() string }).TableLocation(); tl != want {
				t.Errorf("TableLocation(%q) = %q, want %q", in, tl, want)
			}
		}
	}
	for in, want := range map[string]string{
		"/tmp/x/t":         "file:///tmp/x/t",
		"mem://a//t/":      "mem://a/t",
		"s3://b/t?z=1&a=2": "s3://b/t?a=2&z=1",
	} {
		if got := table.NormalizeLocation(in); got != want {
			t.Errorf("NormalizeLocation(%q) = %q, want %q", in, got, want)
		}
	}
	// A pipeline's table location and a source naming the same table match.
	p := stream.NewPipeline("up", stream.Storage("mem://lake/up/?x=1"))
	p.StreamingTable("orders", p.Read(streamtest.NewSource[row]("in")))
	g, err := p.Build()
	if err != nil {
		t.Fatal(err)
	}
	src := table.Source[row]("feed", "mem://lake//up/orders?x=1").(interface{ TableLocation() string })
	if got, want := src.TableLocation(), table.NormalizeLocation(g.Tables()[0].Location()); got != want {
		t.Fatalf("TableLocation = %q, normalized pipeline table location = %q", got, want)
	}
}

// A reader whose offset is version 2 must notice that the table was dropped
// and rewritten up to a version >= 2, instead of silently skipping the new
// versions and never retracting the old rows. (Review finding.)
func TestSourceDetectsRecreatedTable(t *testing.T) {
	eachLocation(t, func(t *testing.T, loc string) {
		ctx := t.Context()
		w := mustOpen(t, loc, writerA)
		mustCommit(t, w, 1, zset.Insert(row{1, "old1"}))
		mustCommit(t, w, 2, zset.Insert(row{2, "old2"}))
		src := table.Source[row]("feed", loc)
		off, err := src.Latest(ctx, nil)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := src.Read(ctx, nil, off); err != nil {
			t.Fatal(err)
		}
		if err := table.Drop(ctx, loc); err != nil {
			t.Fatal(err)
		}
		w2 := mustOpen(t, loc, writerA)
		for e := uint64(1); e <= 3; e++ {
			mustCommit(t, w2, e, zset.Insert(row{int(e) * 10, "new"}))
		}
		if _, err := src.Latest(ctx, off); err == nil || !strings.Contains(err.Error(), "full refresh") {
			t.Fatalf("Latest after recreate = %v, want a full refresh error", err)
		}
		// A replay of a planned range fails too: version 2 now names other
		// content.
		if _, err := src.Read(ctx, nil, off); err == nil || !strings.Contains(err.Error(), "full refresh") {
			t.Fatalf("Read after recreate = %v, want a full refresh error", err)
		}
		// Bare-version offsets from before table ids are rejected.
		if _, err := src.Latest(ctx, stream.Offset("2")); err == nil {
			t.Fatal("bare version offset: want error")
		}
		// A reader starting over sees only the new table.
		to, err := src.Latest(ctx, nil)
		if err != nil {
			t.Fatal(err)
		}
		got, err := src.Read(ctx, nil, to)
		if err != nil || !zset.Equal(got, zset.Insert(row{10, "new"}, row{20, "new"}, row{30, "new"})) {
			t.Fatalf("fresh read = %v, %v", got, err)
		}
	})
}

// A Writer loaded before the table was dropped and recreated must not claim
// a version past the end of the new log (which would leave a gap). It
// reloads, and its epochs start over. (Review finding.)
func TestStaleWriterAfterDrop(t *testing.T) {
	eachLocation(t, func(t *testing.T, loc string) {
		ctx := t.Context()
		w := mustOpen(t, loc, writerA)
		for e := uint64(1); e <= 5; e++ {
			mustCommit(t, w, e, zset.Insert(row{int(e), "x"}))
		}
		if err := table.Drop(ctx, loc); err != nil {
			t.Fatal(err)
		}
		other := mustOpen(t, loc, table.WriterID{Pipeline: "q", Table: "b"})
		mustCommit(t, other, 1, zset.Insert(row{100, "y"}))
		if v, ok := mustCommit(t, w, 6, zset.Insert(row{6, "x"})); v != 2 || !ok {
			t.Fatalf("stale writer commit = (%d, %v), want (2, true)", v, ok)
		}
		want := map[row]int64{{100, "y"}: 1, {6, "x"}: 1}
		if got := snapshotMap(t, loc); !maps.Equal(got, want) {
			t.Fatalf("snapshot = %v, want %v", got, want)
		}
		// After a Drop with nothing written since, the old writer starts its
		// epochs over (full refresh restarts at epoch 1).
		if err := table.Drop(ctx, loc); err != nil {
			t.Fatal(err)
		}
		if v, ok := mustCommit(t, w, 1, zset.Insert(row{1, "again"})); v != 1 || !ok {
			t.Fatalf("epoch 1 after drop = (%d, %v), want (1, true)", v, ok)
		}
		if e, ok, err := w.LastEpoch(ctx); err != nil || !ok || e != 1 {
			t.Fatalf("LastEpoch = (%d, %v, %v), want 1", e, ok, err)
		}
		// Every commit of the new table carries one table id.
		log, err := table.Log(ctx, loc)
		if err != nil || len(log) != 1 || log[0].TableID == "" {
			t.Fatalf("log = %+v, %v", log, err)
		}
	})
}

// A full refresh resets an ExportTo table sink: the table is dropped, the
// next commit starts a new table, and readers of the old table are told to
// refresh.
func TestSinkReset(t *testing.T) {
	eachLocation(t, func(t *testing.T, loc string) {
		ctx := t.Context()
		sink := table.Sink[row](loc, writerA)
		for e := uint64(1); e <= 3; e++ {
			if err := sink.Commit(ctx, e, zset.Insert(row{int(e), "old"})); err != nil {
				t.Fatal(err)
			}
		}
		src := table.Source[row]("feed", loc)
		off, err := src.Latest(ctx, nil)
		if err != nil {
			t.Fatal(err)
		}
		before, err := table.Log(ctx, loc)
		if err != nil {
			t.Fatal(err)
		}
		r, ok := sink.(interface{ Reset(context.Context) error })
		if !ok {
			t.Fatal("table sink does not implement Reset")
		}
		if err := r.Reset(ctx); err != nil {
			t.Fatal(err)
		}
		if err := sink.Commit(ctx, 4, zset.Insert(row{4, "new"})); err != nil {
			t.Fatal(err)
		}
		if got := snapshotMap(t, loc); !maps.Equal(got, map[row]int64{{4, "new"}: 1}) {
			t.Fatalf("snapshot after reset = %v", got)
		}
		after, err := table.Log(ctx, loc)
		if err != nil || len(after) != 1 || after[0].TableID == before[0].TableID {
			t.Fatalf("log after reset = %+v, %v; want one commit with a new table id", after, err)
		}
		if _, err := src.Latest(ctx, off); err == nil || !strings.Contains(err.Error(), "recreated") {
			t.Fatalf("old reader offset after reset: err = %v, want a recreated error", err)
		}
		// Epochs restart too: a full refresh commits epoch 1 again.
		if err := r.Reset(ctx); err != nil {
			t.Fatal(err)
		}
		if err := sink.Commit(ctx, 1, zset.Insert(row{1, "again"})); err != nil {
			t.Fatal(err)
		}
		if got := snapshotMap(t, loc); !maps.Equal(got, map[row]int64{{1, "again"}: 1}) {
			t.Fatalf("snapshot after second reset = %v", got)
		}
	})
}
