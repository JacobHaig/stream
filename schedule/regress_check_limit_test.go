package schedule_test

import (
	"context"
	"fmt"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/uhstray-io/stream/observe"
	"github.com/uhstray-io/stream/schedule"
	"github.com/uhstray-io/stream/typed"
	"github.com/uhstray-io/stream/typed/typedtest"
)

type checkedRow struct{ Key int }

// overlap tracks how many Latest calls run at once, across sources.
type overlap struct {
	lock     sync.Mutex
	counting bool
	running  int
	most     int
	calls    int
}

func (tracker *overlap) start() {
	tracker.lock.Lock()
	defer tracker.lock.Unlock()
	tracker.counting, tracker.running, tracker.most, tracker.calls = true, 0, 0, 0
}

func (tracker *overlap) enter() {
	tracker.lock.Lock()
	defer tracker.lock.Unlock()
	tracker.running++
	if tracker.counting {
		tracker.calls++
		tracker.most = max(tracker.most, tracker.running)
	}
}

func (tracker *overlap) leave() {
	tracker.lock.Lock()
	defer tracker.lock.Unlock()
	tracker.running--
}

func (tracker *overlap) read() (most, calls int) {
	tracker.lock.Lock()
	defer tracker.lock.Unlock()
	return tracker.most, tracker.calls
}

// slowSource takes a while to answer Latest, as a check of a busy disk or
// a remote store does, and reports each call to a shared tracker.
type slowSource struct {
	*typedtest.Source[checkedRow]
	tracker *overlap
}

func (source slowSource) Latest(ctx context.Context, from typed.Offset) (typed.Offset, error) {
	source.tracker.enter()
	defer source.tracker.leave()
	time.Sleep(15 * time.Millisecond)
	return source.Source.Latest(ctx, from)
}

// MaxConcurrentChecks bounds how many pipelines check their sources at
// once. Without a bound, thousands of pipelines that check together sent
// thousands of file calls to one disk at once, which held an OS thread
// each and delayed the engine's lease renewal until the lease lapsed
// (experiment 01 of the extreme benchmarks).
func TestMaxConcurrentChecks(t *testing.T) {
	for _, limit := range []int{0, 2} {
		t.Run(fmt.Sprintf("limit %d", limit), func(t *testing.T) {
			lake := newLake(t)
			tracker := &overlap{}
			names := []string{}
			harness := start(t, lake, func(ctx context.Context, service *schedule.Service) {
				for index := range 8 {
					name := fmt.Sprintf("checked%d", index)
					names = append(names, name)
					source := typedtest.NewSource[checkedRow](name + "_in")
					source.Insert(checkedRow{Key: index})
					pipeline := typed.NewPipeline(name, typed.Storage(filepath.Join(lake.storage, name)))
					pipeline.StreamingTable("out", pipeline.Read[checkedRow](slowSource{source, tracker}))
					mustAdd(t, ctx, service, pipeline, schedule.Every(10*time.Millisecond))
				}
			}, schedule.MaxConcurrentChecks(limit))
			for _, name := range names {
				harness.waitUpdate(name, func(update *observe.Update) bool { return update.State == observe.UpdateCompleted }, "first update")
			}
			// From here on nothing is new, so every Latest call is a check.
			tracker.start()
			waitFor(t, "40 checks", func() bool { _, calls := tracker.read(); return calls >= 40 })
			most, _ := tracker.read()
			switch {
			case limit > 0 && most > limit:
				t.Errorf("%d checks ran at once, over the limit of %d", most, limit)
			case limit == 0 && most < 3:
				t.Errorf("without a limit at most %d checks ran at once; the test cannot tell a limit from none", most)
			}
		})
	}
}
