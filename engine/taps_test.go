package engine

import (
	"context"
	"fmt"
	"maps"
	"testing"
	"time"

	dyn "github.com/uhstray-io/stream"
	"github.com/uhstray-io/stream/internal/dataflow"
)

// emptyGraph and emptyResult stand in for a real epoch where a test only
// cares about how frames are delivered.
func emptyGraph() *dataflow.Graph { return dataflow.NewGraph("shop", 1) }

func emptyResult() *dataflow.Result {
	result, err := emptyGraph().Exec(context.Background(), nil)
	if err != nil {
		panic(err)
	}
	return result
}

// tapped is a two-table pipeline over the landing folder: a filter that
// drops rows and an aggregate over what is left.
func tapped(lake *lake) *dyn.Pipeline {
	pipeline := dyn.NewPipeline("shop", dyn.Storage(lake.storage))
	pipeline.StreamingTable("bronze", pipeline.ReadFiles("raw", lake.landing, dyn.JSON))
	pipeline.StreamingTable("silver", pipeline.ReadTable("bronze").Select("id", "user", "amount").Where("amount > 0"))
	pipeline.MaterializedView("gold", pipeline.ReadTable("silver").GroupBy("user").Agg(dyn.Sum("amount").As("total")))
	return pipeline
}

func (lake *lake) dropOrders(from, upto int) {
	for id := from; id <= upto; id++ {
		amount := id * 10
		if id%4 == 0 {
			amount = -amount
		}
		lake.drop(fmt.Sprintf(`{"id":%d,"user":"u%d","amount":%d}`, id, id%3, amount))
	}
}

// collect reads every tap a watch delivers until the watch closes.
func collect(watch *Watch, into *[]Tap, done chan<- struct{}) {
	go func() {
		for frame := range watch.Frames {
			*into = append(*into, frame)
		}
		close(done)
	}()
}

func TestTapsShowRowsFlowingThroughEveryNode(t *testing.T) {
	lake := newLake(t)
	lake.dropOrders(1, 6)
	taps := NewTaps()
	watch := taps.Watch(WatchOptions{Pipeline: "shop", Rows: 5, Profiles: true})
	var frames []Tap
	done := make(chan struct{})
	collect(watch, &frames, done)

	lake.mustRun(tapped(lake), WithTaps(taps))
	if past := taps.History("shop", 0); len(past) != 1 {
		t.Errorf("history = %d epochs, want 1", len(past))
	}
	watch.Close()
	<-done
	if past := taps.History("shop", 0); len(past) != 0 {
		t.Errorf("a pipeline nobody watches kept %d epochs", len(past))
	}

	if len(frames) != 1 {
		t.Fatalf("got %d tap frames, want 1 (one epoch)", len(frames))
	}
	frame := frames[0]
	if frame.Pipeline != "shop" || frame.Epoch != 1 {
		t.Errorf("frame = %s epoch %d, want shop epoch 1", frame.Pipeline, frame.Epoch)
	}
	byLabel := map[string]NodeTap{}
	for _, node := range frame.Nodes {
		byLabel[node.Label] = node
	}
	filter, ok := byLabel["filter"]
	if !ok {
		t.Fatalf("no filter node in %v", slicesOfLabels(frame))
	}
	// Of the six orders, the ones whose id divides by four are negative.
	if filter.RowsIn != 6 || filter.RowsOut != 5 {
		t.Errorf("filter: in=%d out=%d, want 6 in and 5 out", filter.RowsIn, filter.RowsOut)
	}
	if filter.Sample == nil || filter.Sample.Shown != 5 || filter.Sample.Total != 5 {
		t.Fatalf("filter sample = %+v, want 5 rows", filter.Sample)
	}
	if len(filter.Profiles) != 3 {
		t.Errorf("filter profiles = %d, want one per column", len(filter.Profiles))
	}
	gold, ok := byLabel["table gold"]
	if !ok || gold.RowsOut == 0 {
		t.Fatalf("gold table tap = %+v, want rows", gold)
	}
}

func slicesOfLabels(frame Tap) []string {
	var out []string
	for _, node := range frame.Nodes {
		out = append(out, node.Label)
	}
	return out
}

// TestTapsDoNotChangeTheOutput runs the same pipeline over the same files
// twice, once with a watcher and once without, and requires both runs to
// write exactly the same rows to every table.
func TestTapsDoNotChangeTheOutput(t *testing.T) {
	run := func(watched bool) map[string]map[string]int64 {
		lake := newLake(t)
		lake.dropOrders(1, 12)
		opts := []Option{}
		if watched {
			taps := NewTaps()
			watch := taps.Watch(WatchOptions{Pipeline: "shop", Rows: MaxTapRows, Profiles: true})
			var frames []Tap
			done := make(chan struct{})
			collect(watch, &frames, done)
			defer func() {
				watch.Close()
				<-done
				if len(frames) == 0 {
					t.Error("the watched run delivered no taps")
				}
			}()
			opts = append(opts, WithTaps(taps))
		}
		lake.mustRun(tapped(lake), opts...)
		out := map[string]map[string]int64{}
		for _, name := range []string{"bronze", "silver", "gold"} {
			rows, _ := lake.rows(name)
			out[name] = rows
		}
		return out
	}
	withTaps, without := run(true), run(false)
	for name, rows := range without {
		if !maps.Equal(withTaps[name], rows) {
			t.Errorf("table %s differs with taps on:\n with %v\n without %v", name, sorted(withTaps[name]), sorted(rows))
		}
	}
}

// TestTapsAreOffWithoutAWatcher checks the fast path: a tap set with no
// watcher remembers nothing and says it is not watching.
func TestTapsAreOffWithoutAWatcher(t *testing.T) {
	lake := newLake(t)
	lake.dropOrders(1, 4)
	taps := NewTaps()
	if taps.Watching("shop") {
		t.Fatal("an empty tap set says it is watching")
	}
	lake.mustRun(tapped(lake), WithTaps(taps))
	if len(taps.History("shop", 0)) != 0 {
		t.Error("a tap set with no watcher remembered epochs")
	}
	// A nil tap set is the production default and must be free to ask.
	var none *Taps
	if none.Watching("shop") {
		t.Error("a nil tap set says it is watching")
	}
}

// TestTapsStopWhenTheLastWatcherLeaves checks that closing the last watch
// turns the taps off again, which is what makes them free when nobody
// looks.
func TestTapsStopWhenTheLastWatcherLeaves(t *testing.T) {
	taps := NewTaps()
	first := taps.Watch(WatchOptions{Pipeline: "shop"})
	second := taps.Watch(WatchOptions{Pipeline: "shop"})
	if !taps.Watching("shop") {
		t.Fatal("two watchers and the taps are off")
	}
	first.Close()
	if !taps.Watching("shop") {
		t.Fatal("one watcher left and the taps are off")
	}
	second.Close()
	if taps.Watching("shop") {
		t.Fatal("no watcher left and the taps are still on")
	}
	second.Close() // closing twice is allowed
}

// TestTapsDropFramesForASlowWatcher checks that a watcher who does not read
// loses epochs instead of holding the pipeline up, and is told how many when
// it comes back.
func TestTapsDropFramesForASlowWatcher(t *testing.T) {
	taps := NewTaps()
	watch := taps.Watch(WatchOptions{Pipeline: "shop"})
	defer watch.Close()
	graph, result := emptyGraph(), emptyResult()
	for epoch := uint64(1); epoch <= 20; epoch++ {
		taps.publish("shop", epoch, graph, result)
	}
	// The channel holds a few frames; the rest were dropped rather than
	// made the pipeline wait.
	delivered := 0
	for draining := true; draining; {
		select {
		case <-watch.Frames:
			delivered++
		default:
			draining = false
		}
	}
	if delivered == 0 || delivered >= 20 {
		t.Fatalf("%d of 20 frames were delivered, want some but not all", delivered)
	}
	// The next frame tells the watcher what it missed.
	taps.publish("shop", 21, graph, result)
	select {
	case frame := <-watch.Frames:
		if frame.Missed != int64(20-delivered) {
			t.Errorf("missed = %d, want %d", frame.Missed, 20-delivered)
		}
	case <-time.After(time.Second):
		t.Fatal("no frame after the watcher caught up")
	}
}
