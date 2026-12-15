package engine

import (
	"time"

	"github.com/uhstray-io/stream/internal/dataflow"
	"github.com/uhstray-io/stream/internal/memstat"
)

// stageNames are the steps of an epoch, in order (see StageEvent).
var stageNames = []string{"plan", "offset_log", "read", "compute", "audit", "write", "checkpoint"}

// stageCost is what a step that ran before the clock started cost: the
// planning steps, which run before an epoch is executed.
type stageCost struct {
	duration       time.Duration
	bytes, objects uint64
}

// stageClock measures the steps of one attempt of an epoch. Each lap ends a
// step and starts the next; time added with add (a read inside the compute
// step) counts for its own step and not for the lap that contains it.
//
// It times with dataflow.Timer, not time.Since: a stage of a small epoch
// often takes less than the resolution of the Go monotonic clock on
// Windows, and a stage that reads 0 tells a reader nothing.
//
// With measure set it also counts what each step allocated, from the
// process's counters (see package memstat): the figures are the step's
// only while nothing else in the process allocates, which is why the
// engine option that turns this on says so.
type stageClock struct {
	timer    dataflow.Timer
	excluded time.Duration
	d        map[string]time.Duration

	measure bool
	counter memstat.Counter
	// bytes and objects allocated per step, and the amounts excluded
	// from the current lap by add.
	allocBytes, allocObjects map[string]uint64
	exclBytes, exclObj       uint64
}

// newStageClock starts the clock of an attempt, with the steps that ran
// before it (see runner.planCost).
func newStageClock(before map[string]stageCost, measure bool) *stageClock {
	clock := &stageClock{timer: dataflow.StartTimer(), d: map[string]time.Duration{}, measure: measure}
	if measure {
		clock.allocBytes, clock.allocObjects = map[string]uint64{}, map[string]uint64{}
		clock.counter.Start()
	}
	for name, cost := range before {
		clock.d[name] = cost.duration
		if measure {
			clock.allocBytes[name], clock.allocObjects[name] = cost.bytes, cost.objects
		}
	}
	return clock
}

// add counts d, spent inside the current lap, for step name. With
// measure set, bytes and objects are what that span allocated.
func (clock *stageClock) add(name string, duration time.Duration, bytes, objects uint64) {
	if clock == nil {
		return
	}
	clock.d[name] += duration
	clock.excluded += duration
	if clock.measure {
		clock.allocBytes[name] += bytes
		clock.allocObjects[name] += objects
		clock.exclBytes += bytes
		clock.exclObj += objects
	}
}

// lap ends step name.
func (c *stageClock) lap(name string) {
	if c == nil {
		return
	}
	c.d[name] += max(c.timer.Elapsed()-c.excluded, 0)
	c.timer, c.excluded = dataflow.StartTimer(), 0
	if c.measure {
		lapBytes, lapObjects := c.counter.Since()
		c.allocBytes[name] += lapBytes - min(lapBytes, c.exclBytes)
		c.allocObjects[name] += lapObjects - min(lapObjects, c.exclObj)
		c.exclBytes, c.exclObj = 0, 0
		c.counter.Start()
	}
}

func (c *stageClock) events() []StageEvent {
	if c == nil {
		return nil
	}
	out := make([]StageEvent, 0, len(stageNames))
	for _, name := range stageNames {
		if d, ok := c.d[name]; ok {
			out = append(out, StageEvent{Name: name, DurationMS: d.Milliseconds(), DurationUS: d.Microseconds(),
				AllocBytes: c.allocBytes[name], AllocObjects: c.allocObjects[name]})
		}
	}
	return out
}
