package freshness_test

import (
	"testing"
	"time"

	"github.com/uhstray-io/stream/freshness"
)

// clock is a fake clock: the tests move time themselves, so nothing waits
// and the results do not depend on how fast the machine is.
type clock struct{ now time.Time }

func newClock() *clock { return &clock{now: time.Date(2026, 12, 13, 9, 0, 0, 0, time.UTC)} }

func (fake *clock) Now() time.Time         { return fake.now }
func (fake *clock) Add(step time.Duration) { fake.now = fake.now.Add(step) }

func reading(age time.Duration, cause string) freshness.Reading {
	return freshness.Reading{Age: age, Cause: cause}
}

func TestTrackerReportsOneEventPerLevelChange(t *testing.T) {
	fake := newClock()
	tracker := freshness.NewTracker(freshness.Declaration{WarnAfter: time.Minute, ErrorAfter: 5 * time.Minute})

	// The first reading only seeds the tracker.
	if _, changed := tracker.Observe(reading(0, ""), fake.Now()); changed {
		t.Fatal("the first reading must not report a change")
	}
	var changes []freshness.Change
	steps := []time.Duration{0, 30 * time.Second, 2 * time.Minute, 3 * time.Minute, 6 * time.Minute, 7 * time.Minute, 0, 0}
	for _, age := range steps {
		fake.Add(time.Second)
		if change, changed := tracker.Observe(reading(age, "source:orders"), fake.Now()); changed {
			changes = append(changes, change)
		}
	}
	want := []freshness.Level{freshness.Warn, freshness.Breach, freshness.Fresh}
	if len(changes) != len(want) {
		t.Fatalf("got %d level changes %v, want %v", len(changes), changes, want)
	}
	for i, level := range want {
		if changes[i].Level != level {
			t.Fatalf("change %d = %q, want %q", i, changes[i].Level, level)
		}
	}
	if changes[0].Event() != "freshness_warn" || changes[1].Event() != "freshness_breach" || changes[2].Event() != "freshness_recovered" {
		t.Fatalf("event names = %q %q %q", changes[0].Event(), changes[1].Event(), changes[2].Event())
	}
}

func TestTrackerSaysNothingWhileABreachLasts(t *testing.T) {
	fake := newClock()
	tracker := freshness.NewTracker(freshness.Declaration{ErrorAfter: 5 * time.Minute})
	tracker.Observe(reading(0, ""), fake.Now())
	fake.Add(time.Minute)
	if _, changed := tracker.Observe(reading(6*time.Minute, "source:orders"), fake.Now()); !changed {
		t.Fatal("want one breach")
	}
	for i := 0; i < 20; i++ {
		fake.Add(time.Minute)
		if change, changed := tracker.Observe(reading(time.Duration(7+i)*time.Minute, "source:orders"), fake.Now()); changed {
			t.Fatalf("a breach that lasts emits nothing more, got %v", change)
		}
	}
	if tracker.Level() != freshness.Breach {
		t.Fatalf("level = %q, want breach", tracker.Level())
	}
	fake.Add(time.Minute)
	change, changed := tracker.Observe(reading(0, ""), fake.Now())
	if !changed || change.Level != freshness.Fresh {
		t.Fatalf("a commit that clears the backlog emits exactly one recovery, got (%v, %v)", change, changed)
	}
}

func TestTrackerRestoreKeepsABreachWithoutASecondEvent(t *testing.T) {
	fake := newClock()
	first := freshness.NewTracker(freshness.Declaration{ErrorAfter: 5 * time.Minute})
	first.Observe(reading(0, ""), fake.Now())
	fake.Add(time.Minute)
	if _, changed := first.Observe(reading(9*time.Minute, "source:orders"), fake.Now()); !changed {
		t.Fatal("want one breach before the restart")
	}

	// The service restarts: the lag is rebuilt from the commit log and the
	// offsets of the waiting input, and adopted without an event.
	restarted := freshness.NewTracker(freshness.Declaration{ErrorAfter: 5 * time.Minute})
	fake.Add(2 * time.Minute)
	restarted.Restore(reading(11*time.Minute, "source:orders"), fake.Now())
	if restarted.Level() != freshness.Breach {
		t.Fatalf("after a restart the level = %q, want breach", restarted.Level())
	}
	fake.Add(time.Minute)
	if change, changed := restarted.Observe(reading(12*time.Minute, "source:orders"), fake.Now()); changed {
		t.Fatalf("a restart must not emit a second breach, got %v", change)
	}
	fake.Add(time.Minute)
	if change, changed := restarted.Observe(reading(0, ""), fake.Now()); !changed || change.Level != freshness.Fresh {
		t.Fatalf("the recovery after a restart emits one event, got (%v, %v)", change, changed)
	}
}

func TestTrackerKeepsItsLevelWhenTheLagCannotBeMeasured(t *testing.T) {
	fake := newClock()
	tracker := freshness.NewTracker(freshness.Declaration{ErrorAfter: time.Minute})
	tracker.Observe(reading(0, ""), fake.Now())
	fake.Add(time.Minute)
	tracker.Observe(reading(2*time.Minute, "source:orders"), fake.Now())
	fake.Add(time.Minute)
	if change, changed := tracker.Observe(freshness.Reading{Unknown: true}, fake.Now()); changed {
		t.Fatalf("an unmeasurable reading must not change the level, got %v", change)
	}
	if tracker.Level() != freshness.Breach {
		t.Fatalf("level = %q, want breach", tracker.Level())
	}
}

// TestTrackerRaisesButNeverLowersOnALowerBound: an age that is only the
// least the lag can be proves that a table is late, never that it caught up.
func TestTrackerRaisesButNeverLowersOnALowerBound(t *testing.T) {
	fake := newClock()
	tracker := freshness.NewTracker(freshness.Declaration{WarnAfter: time.Minute, ErrorAfter: 5 * time.Minute})
	atLeast := func(age time.Duration) freshness.Reading {
		return freshness.Reading{Age: age, Cause: "source:orders", AtLeast: true}
	}
	tracker.Restore(atLeast(2*time.Minute), fake.Now())
	if tracker.Level() != freshness.Warn {
		t.Fatalf("level = %q after the restore, want warn", tracker.Level())
	}
	if change, changed := tracker.Observe(atLeast(6*time.Minute), fake.Now()); !changed || change.Level != freshness.Breach {
		t.Fatalf("a lower bound past error_after must breach, got (%v, %v)", change, changed)
	}
	for _, age := range []time.Duration{2 * time.Minute, time.Second} {
		if change, changed := tracker.Observe(atLeast(age), fake.Now()); changed {
			t.Fatalf("a lower bound of %s must not lower the level, got %v", age, change)
		}
		tracker.Restore(atLeast(age), fake.Now())
		if tracker.Level() != freshness.Breach || tracker.Age() != 6*time.Minute {
			t.Fatalf("after a lower bound of %s: level %q, age %s, want the breach and its age kept",
				age, tracker.Level(), tracker.Age())
		}
	}
	if change, changed := tracker.Observe(reading(time.Second, ""), fake.Now()); !changed || change.Level != freshness.Fresh {
		t.Fatalf("a full measurement must recover the table, got (%v, %v)", change, changed)
	}
}

func TestTrackerSinceAndCause(t *testing.T) {
	fake := newClock()
	tracker := freshness.NewTracker(freshness.Declaration{ErrorAfter: time.Minute})
	tracker.Observe(reading(0, ""), fake.Now())
	fake.Add(time.Hour)
	breachAt := fake.Now()
	tracker.Observe(reading(5*time.Minute, "orders <- source:landing"), breachAt)
	if !tracker.Since().Equal(breachAt) {
		t.Fatalf("Since = %s, want %s", tracker.Since(), breachAt)
	}
	if tracker.Cause() != "orders <- source:landing" {
		t.Fatalf("Cause = %q", tracker.Cause())
	}
	if tracker.Age() != 5*time.Minute {
		t.Fatalf("Age = %s", tracker.Age())
	}
}

func TestTrackerWithNoWarnLevelGoesStraightToBreach(t *testing.T) {
	fake := newClock()
	tracker := freshness.NewTracker(freshness.Declaration{ErrorAfter: time.Minute})
	tracker.Observe(reading(0, ""), fake.Now())
	fake.Add(time.Second)
	change, changed := tracker.Observe(reading(2*time.Minute, "source:orders"), fake.Now())
	if !changed || change.Previous != freshness.Fresh || change.Level != freshness.Breach {
		t.Fatalf("got (%v, %v), want one fresh -> breach change", change, changed)
	}
}
