package schedule

import (
	"fmt"
	"strconv"
	"strings"
	"time"

	streamconfig "github.com/uhstray-io/stream/config"
)

// Cron is a parsed cron expression with five fields: minute (0-59), hour
// (0-23), day of month (1-31), month (1-12 or JAN-DEC) and day of week
// (0-7 or SUN-SAT; 0 and 7 are Sunday). Each field is *, a value, a range
// a-b, a step */n or a-b/n or a/n (from a to the end), or a list of those
// separated by commas. The macros of config.CronMacros (@hourly, @daily,
// @midnight, @weekly, @monthly, @yearly, @annually) are accepted, so this
// parser and the config check accept the same set.
//
// A Cron matches in its time zone (In); the default is the zone of the
// time given to Next.
//
// As in classic cron, when both day of month and day of week are
// restricted (neither is *), a day matches if either field matches.
type Cron struct {
	expr                     string
	minute, hour, dom, month uint64 // bit i set: value i matches
	dow                      uint64
	domStar, dowStar         bool
	loc                      *time.Location // nil: the zone of Next's argument
}

// ParseCron parses a cron expression.
func ParseCron(expr string) (*Cron, error) {
	s := strings.TrimSpace(expr)
	if m, ok := streamconfig.CronMacros[strings.ToLower(s)]; ok {
		s = m
	} else if strings.HasPrefix(s, "@") {
		return nil, fmt.Errorf("cron %q: unknown macro; use one of @hourly, @daily, @midnight, @weekly, @monthly, @yearly, @annually", expr)
	}
	fields := strings.Fields(s)
	if len(fields) != 5 {
		return nil, fmt.Errorf("cron %q: want 5 fields (minute hour day-of-month month day-of-week), got %d", expr, len(fields))
	}
	c := &Cron{expr: strings.TrimSpace(expr)}
	var err error
	if c.minute, err = parseField(fields[0], 0, 59, nil); err != nil {
		return nil, fmt.Errorf("cron %q: minute: %w", expr, err)
	}
	if c.hour, err = parseField(fields[1], 0, 23, nil); err != nil {
		return nil, fmt.Errorf("cron %q: hour: %w", expr, err)
	}
	if c.dom, err = parseField(fields[2], 1, 31, nil); err != nil {
		return nil, fmt.Errorf("cron %q: day of month: %w", expr, err)
	}
	if c.month, err = parseField(fields[3], 1, 12, monthNames); err != nil {
		return nil, fmt.Errorf("cron %q: month: %w", expr, err)
	}
	if c.dow, err = parseField(fields[4], 0, 7, dayNames); err != nil {
		return nil, fmt.Errorf("cron %q: day of week: %w", expr, err)
	}
	if c.dow&(1<<7) != 0 { // 7 is Sunday too
		c.dow |= 1
		c.dow &^= 1 << 7
	}
	c.domStar = strings.HasPrefix(fields[2], "*")
	c.dowStar = strings.HasPrefix(fields[4], "*")
	// Every field can be legal and the date still impossible, such as
	// "0 0 30 2 *" (30 February). A trigger built on one of those never
	// fires and says nothing, so refuse it here rather than let a pipeline
	// sit silent forever.
	if c.Next(time.Now()).IsZero() {
		return nil, fmt.Errorf("cron %q: matches no date in the next five years, so it would never run", expr)
	}
	return c, nil
}

// MustCron is ParseCron that panics on an error.
func MustCron(expr string) *Cron {
	c, err := ParseCron(expr)
	if err != nil {
		panic(err)
	}
	return c
}

// ParseCronIn parses a cron expression that matches in the named IANA time
// zone ("" is the local zone).
func ParseCronIn(expr, timezone string) (*Cron, error) {
	c, err := ParseCron(expr)
	if err != nil {
		return nil, err
	}
	loc := time.Local
	if timezone != "" {
		if loc, err = time.LoadLocation(timezone); err != nil {
			return nil, fmt.Errorf("cron %q: unknown time zone %q", expr, timezone)
		}
	}
	return c.In(loc), nil
}

// In returns a copy of c that matches in loc.
func (c *Cron) In(loc *time.Location) *Cron {
	d := *c
	d.loc = loc
	return &d
}

// Location returns the zone c matches in, or nil for the zone of Next's
// argument.
func (c *Cron) Location() *time.Location { return c.loc }

// String returns the expression as written.
func (c *Cron) String() string { return c.expr }

var monthNames = map[string]int{"jan": 1, "feb": 2, "mar": 3, "apr": 4, "may": 5, "jun": 6,
	"jul": 7, "aug": 8, "sep": 9, "oct": 10, "nov": 11, "dec": 12}

var dayNames = map[string]int{"sun": 0, "mon": 1, "tue": 2, "wed": 3, "thu": 4, "fri": 5, "sat": 6}

// parseField returns the set of values a field matches.
func parseField(f string, lo, hi int, names map[string]int) (uint64, error) {
	var set uint64
	for part := range strings.SplitSeq(f, ",") {
		if part == "" {
			return 0, fmt.Errorf("empty item in %q", f)
		}
		rng, stepText, hasStep := strings.Cut(part, "/")
		step := 1
		if hasStep {
			n, err := strconv.Atoi(stepText)
			if err != nil || n <= 0 {
				return 0, fmt.Errorf("bad step %q", stepText)
			}
			step = n
		}
		var a, b int
		switch {
		case rng == "*":
			a, b = lo, hi
		case strings.Contains(rng, "-"):
			x, y, _ := strings.Cut(rng, "-")
			var err error
			if a, err = value(x, lo, hi, names); err != nil {
				return 0, err
			}
			if b, err = value(y, lo, hi, names); err != nil {
				return 0, err
			}
			if a > b {
				return 0, fmt.Errorf("range %q goes backwards", rng)
			}
		default:
			v, err := value(rng, lo, hi, names)
			if err != nil {
				return 0, err
			}
			a, b = v, v
			if hasStep {
				b = hi // a/n: from a to the end
			}
		}
		for v := a; v <= b; v += step {
			set |= 1 << uint(v)
		}
	}
	return set, nil
}

func value(s string, lo, hi int, names map[string]int) (int, error) {
	if v, ok := names[strings.ToLower(s)]; ok {
		return v, nil
	}
	v, err := strconv.Atoi(s)
	if err != nil {
		return 0, fmt.Errorf("bad value %q", s)
	}
	if v < lo || v > hi {
		return 0, fmt.Errorf("value %d out of range %d-%d", v, lo, hi)
	}
	return v, nil
}

func has(set uint64, v int) bool { return set&(1<<uint(v)) != 0 }

// dayMatches reports whether the date matches the day fields.
func (c *Cron) dayMatches(t time.Time) bool {
	d, w := has(c.dom, t.Day()), has(c.dow, int(t.Weekday()))
	switch {
	case c.domStar && c.dowStar:
		return true
	case c.domStar:
		return w
	case c.dowStar:
		return d
	}
	return d || w
}

// Next returns the first time after t that matches, at a whole minute, in
// c's zone (or t's, when c has none). It returns the zero time if nothing matches within five
// years (such as February 30).
func (c *Cron) Next(t time.Time) time.Time {
	if c.loc != nil {
		t = t.In(c.loc)
	}
	t = t.Truncate(time.Minute).Add(time.Minute)
	limit := t.AddDate(5, 0, 0)
	for t.Before(limit) {
		if !has(c.month, int(t.Month())) {
			t = time.Date(t.Year(), t.Month()+1, 1, 0, 0, 0, 0, t.Location())
			continue
		}
		if !c.dayMatches(t) {
			t = time.Date(t.Year(), t.Month(), t.Day()+1, 0, 0, 0, 0, t.Location())
			continue
		}
		if !has(c.hour, t.Hour()) {
			next := time.Date(t.Year(), t.Month(), t.Day(), t.Hour()+1, 0, 0, 0, t.Location())
			if next.Hour() == t.Hour() { // a DST fold repeats the hour
				next = next.Add(time.Hour)
			}
			if c.skipped(t, next) {
				return next
			}
			t = next
			continue
		}
		if c.repeated(t) {
			// The second pass of an hour that DST repeats: a job at a
			// fixed hour already ran in the first pass.
			t = t.Truncate(time.Hour).Add(time.Hour)
			continue
		}
		if !has(c.minute, t.Minute()) {
			next := t.Add(time.Minute)
			if c.skipped(t, next) {
				return next
			}
			t = next
			continue
		}
		return t
	}
	return time.Time{}
}

// Daylight saving time follows classic (Vixie) cron: a job at a fixed hour
// runs once when the clock goes back and repeats an hour, and runs right at
// the change when the clock goes forward over its time. A job whose hour
// field is * keeps running by the real clock: every hour of the repeated
// hour, none in the skipped one.

// allHours reports whether the hour field matches every hour.
func (c *Cron) allHours() bool { return c.hour&(1<<24-1) == 1<<24-1 }

// repeated reports whether t is in the second pass of a wall-clock hour
// that the clock went back over, for a job at fixed hours.
func (c *Cron) repeated(t time.Time) bool {
	if c.allHours() {
		return false
	}
	before := t.Add(-time.Hour)
	return before.Hour() == t.Hour() && before.Day() == t.Day()
}

// skipped reports whether going from t to next, on the same day, jumped
// over wall-clock times that the job matches (the clock went forward), for
// a job at fixed hours: it then runs at next, the first time after the
// change.
func (c *Cron) skipped(t, next time.Time) bool {
	if c.allHours() || next.Day() != t.Day() {
		return false
	}
	wall := func(x time.Time) int { return x.Hour()*60 + x.Minute() }
	gap := wall(next) - wall(t) - int(next.Sub(t)/time.Minute)
	if gap <= 0 {
		return false
	}
	// The wall-clock minutes that did not happen: after t, before next.
	for m := wall(next) - gap; m < wall(next); m++ {
		if has(c.hour, m/60) && has(c.minute, m%60) {
			return true
		}
	}
	return false
}
