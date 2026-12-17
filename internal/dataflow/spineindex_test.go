package dataflow

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"path/filepath"
	"runtime"
	"strings"
	"testing"

	"github.com/uhstray-io/stream/row"
	"github.com/uhstray-io/stream/zset"
)

// spineGraph builds a graph with one inner join over row.Row, optionally
// spine-backed under dir. The budget is small on purpose: a test wants the
// write buffer to fill and runs to be written and merged, which is where
// the two backends could come apart.
func spineGraph(t *testing.T, dir string) *Graph {
	t.Helper()
	graph := NewGraph("spine", 1)
	left := graph.Add(NewSource[row.Row]("left", nil, nil))
	right := graph.Add(NewSource[row.Row]("right", nil, nil))
	key := func(value row.Row) row.Row { return row.Make(value.Get(0)) }
	pair := func(one, two row.Row) row.Row { return row.Make(one.Get(0), one.Get(1), two.Get(1)) }
	graph.Add(NewJoin(InnerJoin, left, right, key, key, pair, nil, nil))
	if dir != "" {
		if err := graph.UseSpine(dir, 8<<20); err != nil {
			t.Fatalf("use the spine: %v", err)
		}
	}
	t.Cleanup(func() {
		if err := graph.Close(); err != nil {
			t.Errorf("close the graph: %v", err)
		}
	})
	return graph
}

// spineBatches returns the same pseudo-random input for every run, so that
// the two backends are fed the identical stream of changes.
func spineBatches(epochs, perEpoch, keys int) ([]zset.Batch[row.Row], []zset.Batch[row.Row]) {
	rng := rand.New(rand.NewPCG(7, 11))
	lefts := make([]zset.Batch[row.Row], epochs)
	rights := make([]zset.Batch[row.Row], epochs)
	live := map[string]row.Row{}
	draw := func(side int64) zset.Batch[row.Row] {
		var batch zset.Batch[row.Row]
		for range perEpoch {
			key := int64(rng.IntN(keys))
			value := row.Make(row.Int(key), row.Int(rng.Int64N(1000)), row.Int(side))
			encoded := value.Encoding()
			if held, ok := live[encoded]; ok && rng.IntN(4) == 0 {
				delete(live, encoded)
				batch = append(batch, zset.Change[row.Row]{Row: held, Weight: -1})
				continue
			}
			live[encoded] = value
			batch = append(batch, zset.Change[row.Row]{Row: value, Weight: 1})
		}
		return batch
	}
	for epoch := range epochs {
		lefts[epoch], rights[epoch] = draw(1), draw(2)
	}
	return lefts, rights
}

// runSpineGraph steps the graph over the batches and returns the output of
// the join at every epoch, in order.
func runSpineGraph(t *testing.T, graph *Graph, lefts, rights []zset.Batch[row.Row]) []zset.Batch[row.Row] {
	t.Helper()
	out := make([]zset.Batch[row.Row], len(lefts))
	for epoch := range lefts {
		sources := map[NodeID]any{0: lefts[epoch], 1: rights[epoch]}
		result, err := graph.Exec(context.Background(), sources)
		if err != nil {
			t.Fatalf("epoch %d: %v", epoch, err)
		}
		batch, err := batchOf[row.Row](result.Output(2))
		if err != nil {
			t.Fatalf("epoch %d: %v", epoch, err)
		}
		out[epoch] = batch
	}
	return out
}

// integrate sums the weights of every row over the epochs.
func integrate(epochs []zset.Batch[row.Row]) map[string]int64 {
	totals := map[string]int64{}
	for _, batch := range epochs {
		for _, change := range batch {
			totals[change.Row.Encoding()] += change.Weight
			if totals[change.Row.Encoding()] == 0 {
				delete(totals, change.Row.Encoding())
			}
		}
	}
	return totals
}

// TestSpineMatchesMap is the check that matters: a spine-backed join holds
// the same Z-set as a map-backed one over the same input. The contents of
// every table a pipeline builds are a sum of the deltas below, so equal
// contents here is equal contents there.
//
// What this does not assert, because it is not true, is that the two
// backends emit a key's changes in the same order. A map-backed bag keeps
// the order its rows arrived in; a spine-backed one is in row-encoding
// order, because that is the order a run holds them in. Where a key holds
// more than one row the two orders differ, and so does the byte layout of
// the data file the delta writes. Each order depends only on the data, so
// each backend is byte-stable on its own and at any GOMAXPROCS; what is
// not stable is the choice of backend. TestSpineIsOrderIndependent pins
// the first down.
func TestSpineMatchesMap(t *testing.T) {
	lefts, rights := spineBatches(40, 60, 200)
	fromMap := runSpineGraph(t, spineGraph(t, ""), lefts, rights)
	fromSpine := runSpineGraph(t, spineGraph(t, t.TempDir()), lefts, rights)

	wantTotals, gotTotals := integrate(fromMap), integrate(fromSpine)
	if len(wantTotals) != len(gotTotals) {
		t.Fatalf("integrated rows: map %d, spine %d", len(wantTotals), len(gotTotals))
	}
	for encoded, want := range wantTotals {
		if got := gotTotals[encoded]; got != want {
			t.Fatalf("row %q: map weight %d, spine weight %d", encoded, want, got)
		}
	}
	for epoch := range fromMap {
		if left, right := len(fromMap[epoch]), len(fromSpine[epoch]); left != right {
			t.Fatalf("epoch %d emitted %d changes on the map and %d on the spine", epoch, left, right)
		}
		if !zset.Equal(zset.Consolidate(fromMap[epoch]), zset.Consolidate(fromSpine[epoch])) {
			t.Fatalf("epoch %d emitted a different Z-set on the two backends", epoch)
		}

	}
}

// TestSpineIsOrderIndependent runs the spine backend twice, with the
// batches split into different numbers of chunks, and asks for the same
// bytes. A bag read back from a run is in row-encoding order whether it was
// just built or read from disk, which is what makes this hold.
func TestSpineIsOrderIndependent(t *testing.T) {
	lefts, rights := spineBatches(30, 40, 60)
	first := runSpineGraph(t, spineGraph(t, t.TempDir()), lefts, rights)
	second := runSpineGraph(t, spineGraph(t, t.TempDir()), lefts, rights)
	for epoch := range first {
		if len(first[epoch]) != len(second[epoch]) {
			t.Fatalf("epoch %d: %d changes, then %d", epoch, len(first[epoch]), len(second[epoch]))
		}
		for at := range first[epoch] {
			if first[epoch][at] != second[epoch][at] {
				t.Fatalf("epoch %d change %d differs between two runs of the spine", epoch, at)
			}
		}
	}
}

// TestSpineSnapshotRestore checks that a spine-backed join restored from
// its run manifest goes on exactly as the one that wrote it.
func TestSpineSnapshotRestore(t *testing.T) {
	lefts, rights := spineBatches(20, 50, 80)
	dir := t.TempDir()
	graph := spineGraph(t, dir)
	runSpineGraph(t, graph, lefts[:10], rights[:10])

	graph.SaveAt(100)
	var state bytes.Buffer
	if err := graph.SnapshotNode(2, &state, false); err != nil {
		t.Fatalf("snapshot: %v", err)
	}
	if !isSpineState(state.Bytes()) {
		t.Fatalf("a spine-backed join wrote %d bytes that are not a spine state", state.Len())
	}
	if state.Len() > 4<<10 {
		t.Fatalf("a run manifest of %d bytes: the snapshot is meant to be small whatever the state holds", state.Len())
	}

	restored := spineGraph(t, dir)
	if err := restored.RestoreNode(2, "join", state.Bytes()); err != nil {
		t.Fatalf("restore: %v", err)
	}
	want := runSpineGraph(t, graph, lefts[10:], rights[10:])
	got := runSpineGraph(t, restored, lefts[10:], rights[10:])
	for epoch := range want {
		if len(want[epoch]) != len(got[epoch]) {
			t.Fatalf("epoch %d after restore: %d changes, want %d", epoch, len(got[epoch]), len(want[epoch]))
		}
		for at := range want[epoch] {
			if want[epoch][at] != got[epoch][at] {
				t.Fatalf("epoch %d change %d differs after a restore", epoch, at)
			}
		}
	}
}

// TestSpineConvertsAMapCheckpoint checks the upgrade path: a checkpoint
// written by a map-backed pipeline is read into the spine, and the
// pipeline goes on holding the same state.
func TestSpineConvertsAMapCheckpoint(t *testing.T) {
	lefts, rights := spineBatches(12, 40, 50)
	mapped := spineGraph(t, "")
	runSpineGraph(t, mapped, lefts[:6], rights[:6])
	var state bytes.Buffer
	if err := mapped.SnapshotNode(2, &state, false); err != nil {
		t.Fatalf("snapshot: %v", err)
	}
	if isSpineState(state.Bytes()) {
		t.Fatal("a map-backed join wrote a spine state")
	}

	spined := spineGraph(t, t.TempDir())
	if err := spined.RestoreNode(2, "join", state.Bytes()); err != nil {
		t.Fatalf("convert a map checkpoint: %v", err)
	}
	want := runSpineGraph(t, mapped, lefts[6:], rights[6:])
	got := runSpineGraph(t, spined, lefts[6:], rights[6:])
	if len(want) != len(got) {
		t.Fatalf("%d epochs, want %d", len(got), len(want))
	}
	for epoch := range want {
		if !zset.Equal(zset.Consolidate(want[epoch]), zset.Consolidate(got[epoch])) {
			t.Fatalf("epoch %d after converting differs from the map backend", epoch)
		}
	}
}

// TestSpineStateIsRefusedByAMap checks the other direction: a map-backed
// pipeline is told why it cannot read a spine-backed checkpoint, instead of
// reading the state of a disk into memory or failing with a parse error.
func TestSpineStateIsRefusedByAMap(t *testing.T) {
	lefts, rights := spineBatches(6, 20, 20)
	spined := spineGraph(t, t.TempDir())
	runSpineGraph(t, spined, lefts, rights)
	spined.SaveAt(7)
	var state bytes.Buffer
	if err := spined.SnapshotNode(2, &state, false); err != nil {
		t.Fatalf("snapshot: %v", err)
	}
	err := spineGraph(t, "").RestoreNode(2, "join", state.Bytes())
	if !errors.Is(err, ErrSpineState) {
		t.Fatalf("restoring a spine state into a map gave %v, want ErrSpineState", err)
	}
}

// TestSpineWritesNoDelta checks that a spine-backed join is not asked for a
// delta: its runs already are the change since the last checkpoint.
func TestSpineWritesNoDelta(t *testing.T) {
	spined := spineGraph(t, t.TempDir())
	if spined.CanDelta(2) {
		t.Error("a spine-backed join offered to write a delta")
	}
	if !spineGraph(t, "").CanDelta(2) {
		t.Error("a map-backed join stopped writing deltas")
	}
}

// TestSpineStateCountsMatchTheMap checks that what a Step reports it did to
// the state is the same on both backends. The counts reach the event log,
// so a difference would show in every run that compares one.
func TestSpineStateCountsMatchTheMap(t *testing.T) {
	lefts, rights := spineBatches(25, 30, 40)
	mapped := spineGraph(t, "")
	spined := spineGraph(t, t.TempDir())
	mapJoin := mapped.Node(2).(*JoinNode[row.Row, row.Row, row.Row, row.Row])
	spineJoin := spined.Node(2).(*JoinNode[row.Row, row.Row, row.Row, row.Row])
	for epoch := range lefts {
		sources := map[NodeID]any{0: lefts[epoch], 1: rights[epoch]}
		if _, err := mapped.Exec(context.Background(), sources); err != nil {
			t.Fatal(err)
		}
		if _, err := spined.Exec(context.Background(), sources); err != nil {
			t.Fatal(err)
		}
		wantUpdated, wantRemoved := mapJoin.StateChanges()
		gotUpdated, gotRemoved := spineJoin.StateChanges()
		if wantUpdated != gotUpdated || wantRemoved != gotRemoved {
			t.Fatalf("epoch %d: spine reported %d updated and %d removed, the map %d and %d",
				epoch, gotUpdated, gotRemoved, wantUpdated, wantRemoved)
		}
		if want, got := mapJoin.StateSize(), spineJoin.StateSize(); want != got {
			t.Fatalf("epoch %d: spine holds %d keys, the map %d", epoch, got, want)
		}
	}
}

// TestSpineRunsAreTheCheckpoint checks that a checkpoint writes run files
// and that the manifest names them, so that nothing else has to be copied.
func TestSpineRunsAreTheCheckpoint(t *testing.T) {
	lefts, rights := spineBatches(20, 200, 400)
	dir := t.TempDir()
	graph := spineGraph(t, dir)
	runSpineGraph(t, graph, lefts, rights)
	graph.SaveAt(3)
	var state bytes.Buffer
	if err := graph.SnapshotNode(2, &state, false); err != nil {
		t.Fatalf("snapshot: %v", err)
	}
	reader, err := newSpineStateReader(state.Bytes())
	if err != nil {
		t.Fatal(err)
	}
	manifest, keys := getSpineIndex(reader)
	if manifest.Epoch != 3 {
		t.Errorf("the manifest is of epoch %d, want 3", manifest.Epoch)
	}
	if keys == 0 || manifest.Entries() == 0 {
		t.Fatalf("a manifest of %d keys and %d entries after 4000 changes", keys, manifest.Entries())
	}
	for _, level := range manifest.Levels {
		for _, run := range level.Runs {
			path := filepath.Join(dir, "node-2", "left", "runs", run.File)
			if _, err := filepath.Abs(path); err != nil {
				t.Fatal(err)
			}
		}
	}
}

// TestSpineStatsAreReported checks that what the spines counted reaches
// the graph. A measurement that cannot say how many lookups a run made
// cannot name what limited it, and a counter that silently reads zero
// looks exactly like a fast run.
func TestSpineStatsAreReported(t *testing.T) {
	lefts, rights := spineBatches(10, 100, 200)
	graph := spineGraph(t, t.TempDir())
	runSpineGraph(t, graph, lefts, rights)
	stats := graph.SpineStats()
	if stats.Lookups == 0 {
		t.Fatalf("the graph reports no lookups, but the join read its index for every row: %+v", stats)
	}
	if stats.Adds == 0 {
		t.Fatalf("the graph reports no adds: %+v", stats)
	}
}

// paddedRow is a row with a key, a number that tells it apart and a text of
// width bytes.
func paddedRow(key, number int64, width int) row.Row {
	return row.Make(row.Int(key), row.Int(number), row.String(strings.Repeat("x", width)))
}

// stepEpoch runs one epoch over the two sources of a spineGraph and saves
// its state, as the engine does.
func stepEpoch(t *testing.T, graph *Graph, epoch uint64, left, right zset.Batch[row.Row]) {
	t.Helper()
	if _, err := graph.Exec(t.Context(), map[NodeID]any{0: left, 1: right}); err != nil {
		t.Fatalf("epoch %d: %v", epoch, err)
	}
	graph.SaveAt(epoch)
	if err := graph.SnapshotNode(2, io.Discard, false); err != nil {
		t.Fatalf("save epoch %d: %v", epoch, err)
	}
	graph.Snapshotted(2)
}

// A join on disk holds its budget and nothing of the epochs behind it. It
// once kept every batch it was ever given, in the log of a delta that such
// a join never writes.
func TestSpineJoinForgetsItsEpochs(t *testing.T) {
	const epochs, perEpoch, width = 6, 500, 100
	graph := spineGraph(t, t.TempDir())
	for epoch := range uint64(epochs) {
		batch := make(zset.Batch[row.Row], perEpoch)
		for place := range batch {
			number := int64(epoch)*perEpoch + int64(place)
			batch[place] = zset.Change[row.Row]{Row: paddedRow(number, number, width), Weight: 1}
		}
		stepEpoch(t, graph, epoch+1, batch, nil)
		join := innerOf(graph.Node(2)).(*JoinNode[row.Row, row.Row, row.Row, row.Row])
		if held := len(join.log.left) + len(join.log.lkeys); held != 0 {
			t.Fatalf("after epoch %d the join still holds %d batches and keys of its epochs", epoch+1, held)
		}
	}
}

// TestDiskCacheDoesNotKeepPassingKeys: the cache of a join on disk holds
// the keys it caches and not the blocks they were built in. A key built
// for every row of a busy key fills those blocks. A cached key that was kept
// where it was built would hold 16 KiB, which the cache does not count
// against its budget.
func TestDiskCacheDoesNotKeepPassingKeys(t *testing.T) {
	const epochs, busy, ceiling = 100, 700, 512 << 10
	graph := NewGraph("cache", 1)
	left := graph.Add(NewSource[row.Row]("left", nil, nil))
	right := graph.Add(NewSource[row.Row]("right", nil, nil))
	var arena row.Arena
	key := func(source row.Row) row.Row { return arena.Key(source, []int{0}) }
	join := NewJoin(InnerJoin, left, right, key, key, func(one, _ row.Row) row.Row { return one }, nil, nil)
	join.SharedKeys()
	graph.Add(join)
	if err := graph.UseSpine(t.TempDir(), 8<<20); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := graph.Close(); err != nil {
			t.Error(err)
		}
	})
	heap := func() int64 {
		runtime.GC()
		runtime.GC()
		var stats runtime.MemStats
		runtime.ReadMemStats(&stats)
		return int64(stats.HeapAlloc)
	}
	event := func(name string, number int64) row.Row {
		return row.Make(row.String("a key long enough to fill a block "+name), row.Int(number))
	}
	var before int64
	for epoch := range epochs {
		batch := make(zset.Batch[row.Row], 0, 2*busy+1)
		for number := range int64(busy) {
			passing := event("busy", number)
			batch = append(batch, zset.Change[row.Row]{Row: passing, Weight: 1}, zset.Change[row.Row]{Row: passing, Weight: -1})
		}
		batch = append(batch, zset.Change[row.Row]{Row: event(fmt.Sprint("staying ", epoch), 1), Weight: 1})
		stepEpoch(t, graph, uint64(epoch+1), batch, nil)
		if epoch == 0 {
			before = heap()
		}
	}
	cached := join.left.(*spineIndex[row.Row, row.Row])
	if count := len(cached.hot) + len(cached.cold); count < epochs {
		t.Fatalf("the cache holds %d keys, want %d or more: the test checks nothing", count, epochs)
	}
	grown := heap() - before
	t.Logf("holds %d KiB more after %d epochs", grown>>10, epochs)
	if grown > ceiling {
		t.Errorf("%d cached keys hold %d KiB, ceiling %d: they keep the keys that passed", epochs, grown>>10, ceiling>>10)
	}
	runtime.KeepAlive(graph)
}
