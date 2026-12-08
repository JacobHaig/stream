package engine

import "time"

// stageNames are the steps of an epoch, in order (see StageEvent).
var stageNames = []string{"plan", "read", "compute", "write", "checkpoint"}

// stageClock measures the steps of one attempt of an epoch. Each lap ends a
// step and starts the next; time added with add (a read inside the compute
// step) counts for its own step and not for the lap that contains it.
type stageClock struct {
	last     time.Time
	excluded time.Duration
	d        map[string]time.Duration
}

func newStageClock(plan time.Duration) *stageClock {
	return &stageClock{last: time.Now(), d: map[string]time.Duration{"plan": plan}}
}

// add counts d, spent inside the current lap, for step name.
func (c *stageClock) add(name string, d time.Duration) {
	if c == nil {
		return
	}
	c.d[name] += d
	c.excluded += d
}

// lap ends step name.
func (c *stageClock) lap(name string) {
	if c == nil {
		return
	}
	now := time.Now()
	c.d[name] += max(now.Sub(c.last)-c.excluded, 0)
	c.last, c.excluded = now, 0
}

func (c *stageClock) events() []StageEvent {
	if c == nil {
		return nil
	}
	out := make([]StageEvent, 0, len(stageNames))
	for _, name := range stageNames {
		if d, ok := c.d[name]; ok {
			out = append(out, StageEvent{Name: name, DurationMS: d.Milliseconds(), DurationUS: d.Microseconds()})
		}
	}
	return out
}
