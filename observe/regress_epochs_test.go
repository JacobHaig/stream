package observe

import (
	"fmt"
	"testing"
	"time"

	"github.com/uhstray-io/stream/engine"
)

// One update that drains a backlog runs many epochs. Every event calls
// publishUpdate -> view(), which rebuilds the timeline and every span of
// every epoch so far, under r.mu: the cost of an update grows with the
// square of its epochs.
func feed(r *Recorder, epochs int) time.Duration {
	start := time.Now()
	r.Begin("p", CauseNewData, "", false)
	r.Handle(engine.Event{Type: engine.EventRunStarted, Pipeline: "p"})
	stages := []engine.StageEvent{{Name: "plan", DurationUS: 10}, {Name: "read", DurationUS: 10}, {Name: "compute", DurationUS: 10}, {Name: "write", DurationUS: 10}, {Name: "checkpoint", DurationUS: 10}}
	var tables []engine.TableEvent
	for i := range 5 {
		tables = append(tables, engine.TableEvent{Name: fmt.Sprint("t", i), Rows: 1, Added: 1})
	}
	for e := uint64(1); e <= uint64(epochs); e++ {
		r.Handle(engine.Event{Type: engine.EventEpochPlanned, Pipeline: "p", Epoch: e})
		r.Handle(engine.Event{Type: engine.EventEpochStarted, Pipeline: "p", Epoch: e, Attempt: 1})
		r.Handle(engine.Event{Type: engine.EventEpochCommitted, Pipeline: "p", Epoch: e, Stages: stages, Tables: tables})
	}
	r.Handle(engine.Event{Type: engine.EventRunCompleted, Pipeline: "p"})
	return time.Since(start)
}

func TestReviewManyEpochsQuadratic(t *testing.T) {
	// One timing of a short run is noisy when the machine is busy (other
	// test packages run at the same time). The fastest of several runs is
	// close to the real cost; quadratic cost gives a ratio near 64, linear
	// cost near 8.
	fastest := func(epochs int) time.Duration {
		best := feed(NewRecorder(), epochs)
		for range 4 {
			best = min(best, feed(NewRecorder(), epochs))
		}
		return best
	}
	small := fastest(250)
	big := fastest(2000)
	last, _ := func() (Update, bool) { recorder := NewRecorder(); feed(recorder, 300); return recorder.Last("p") }()
	t.Logf("250 epochs: %s, 2000 epochs: %s (ratio %.1f, linear would be 8); spans kept for 300 epochs: %d", small, big, float64(big)/float64(small), len(last.Spans))
	if float64(big)/float64(small) > 20 {
		t.Errorf("recording cost is superlinear in epochs per update: 8x epochs took %.0fx time", float64(big)/float64(small))
	}
}
