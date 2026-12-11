package engine

import (
	"time"

	"github.com/uhstray-io/stream/internal/dataflow"
	"github.com/uhstray-io/stream/internal/memstat"
)

// stageNames are the steps of an epoch, in order (see StageEvent).
var stageNames = []string{"plan", "read", "compute", "write", "checkpoint"}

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
	c       memstat.Counter
	// bytes and objects allocated per step, and the amounts excluded
	// from the current lap by add.
	ab, ao             map[string]uint64
	exclBytes, exclObj uint64
}

func newStageClock(plan time.Duration, planBytes, planObjects uint64, measure bool) *stageClock {
	c := &stageClock{timer: dataflow.StartTimer(), d: map[string]time.Duration{"plan": plan}, measure: measure}
	if measure {
		c.ab = map[string]uint64{"plan": planBytes}
		c.ao = map[string]uint64{"plan": planObjects}
		c.c.Start()
	}
	return c
}

// add counts d, spent inside the current lap, for step name. With
// measure set, bytes and objects are what that span allocated.
func (c *stageClock) add(name string, d time.Duration, bytes, objects uint64) {
	if c == nil {
		return
	}
	c.d[name] += d
	c.excluded += d
	if c.measure {
		c.ab[name] += bytes
		c.ao[name] += objects
		c.exclBytes += bytes
		c.exclObj += objects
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
		b, o := c.c.Since()
		c.ab[name] += b - min(b, c.exclBytes)
		c.ao[name] += o - min(o, c.exclObj)
		c.exclBytes, c.exclObj = 0, 0
		c.c.Start()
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
				AllocBytes: c.ab[name], AllocObjects: c.ao[name]})
		}
	}
	return out
}
