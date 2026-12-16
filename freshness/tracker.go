package freshness

import "time"

// Reading is one measurement of a table's lag.
type Reading struct {
	// Age is the measured lag.
	Age time.Duration
	// Cause names what the lag comes from: the first upstream table or
	// source whose input is late, failing or not arriving. It is empty
	// when nothing is late.
	Cause string
	// Unknown is set when the lag could not be measured at all (no
	// checkpoint yet, the table has never committed). The tracker keeps
	// the level it has and reports no change.
	Unknown bool
	// AtLeast is set when the lag may be longer than Age, because some of
	// the waiting input could not be dated or a source could not be
	// listed. Such a reading can show that a table is late but not that
	// it caught up, so the tracker may raise the level on it and never
	// lowers it.
	AtLeast bool
}

// Change is one level change of one table.
type Change struct {
	// Previous is the level the table was at, and Level the one it moved
	// to.
	Previous Level
	Level    Level
	// Age is the lag that caused the change, and Cause names what is late.
	Age   time.Duration
	Cause string
	// Seen is when the change was measured.
	Seen time.Time
}

// Event is the event-log type of the change: freshness_warn,
// freshness_breach or freshness_recovered.
func (change Change) Event() string { return change.Level.Event() }

// Tracker turns readings of one table's lag into level changes. It reports
// a change only when the level moves, so a breach that lasts emits one
// event and nothing more, and a recovery emits exactly one event too.
//
// A Tracker holds no lock: the checker that owns it calls it from one
// goroutine.
type Tracker struct {
	declaration Declaration
	level       Level
	since       time.Time
	age         time.Duration
	cause       string
	started     bool
}

// NewTracker returns a tracker for a declaration.
func NewTracker(declaration Declaration) *Tracker {
	return &Tracker{declaration: declaration, level: Fresh}
}

// Declaration returns the declaration the tracker checks against.
func (tracker *Tracker) Declaration() Declaration { return tracker.declaration }

// Restore adopts the level of a reading without reporting a change. The
// service calls it once per table at start, with the lag rebuilt from the
// commit log and the offsets of the waiting input, so that a restart
// neither clears an open breach nor raises it a second time. A reading that
// cannot prove a level leaves the tracker at the one it has, as in Observe.
func (tracker *Tracker) Restore(reading Reading, now time.Time) {
	tracker.started = true
	level, proven := tracker.levelOf(reading)
	if !proven {
		return
	}
	tracker.age, tracker.cause = reading.Age, reading.Cause
	if level != tracker.level || tracker.since.IsZero() {
		tracker.level, tracker.since = level, now
	}
}

// levelOf returns the level a reading puts the table at, and false when the
// reading does not prove one: the lag is unknown, or the reading is only a
// lower bound on it and falls below the level the table is at.
func (tracker *Tracker) levelOf(reading Reading) (Level, bool) {
	if reading.Unknown {
		return tracker.level, false
	}
	level := tracker.declaration.Level(reading.Age)
	if reading.AtLeast && tracker.level.worse(level) {
		return tracker.level, false
	}
	return level, true
}

// Observe records a reading. It returns the level change, and false when
// the level did not move. A reading that does not prove a level changes
// nothing: the level, age and cause stay as the last one left them.
func (tracker *Tracker) Observe(reading Reading, now time.Time) (Change, bool) {
	if !tracker.started {
		tracker.Restore(reading, now)
		return Change{}, false
	}
	level, proven := tracker.levelOf(reading)
	if !proven {
		return Change{}, false
	}
	tracker.age, tracker.cause = reading.Age, reading.Cause
	if level == tracker.level {
		return Change{}, false
	}
	change := Change{Previous: tracker.level, Level: level, Age: reading.Age, Cause: reading.Cause, Seen: now}
	tracker.level, tracker.since = level, now
	return change, true
}

// Level returns the level the table is at now.
func (tracker *Tracker) Level() Level { return tracker.level }

// Since returns when the table reached its current level.
func (tracker *Tracker) Since() time.Time { return tracker.since }

// Age returns the lag of the last reading the tracker accepted.
func (tracker *Tracker) Age() time.Duration { return tracker.age }

// Cause returns what the last accepted reading said is late, or "" when
// nothing is.
func (tracker *Tracker) Cause() string { return tracker.cause }
