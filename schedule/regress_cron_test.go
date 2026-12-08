package schedule

import (
	"testing"
	"time"
)

// On the fall-back day in New York, 01:00-01:59 happens twice. A daily job
// at 01:30 should fire once that day; Next walks minute by minute through
// the repeated hour and fires again at 01:30 EST.
func TestReviewCronFallBackFiresTwice(t *testing.T) {
	ny, err := time.LoadLocation("America/New_York")
	if err != nil {
		t.Skip(err)
	}
	c := MustCron("30 1 * * *").In(ny)
	first := c.Next(time.Date(2026, 11, 1, 0, 0, 0, 0, ny))
	second := c.Next(first)
	t.Logf("first=%s second=%s", first, second)
	if second.Sub(first) < 12*time.Hour {
		t.Errorf("daily 01:30 fired twice on the fall-back day: %s and %s", first, second)
	}
}

// On the spring-forward day 02:30 does not exist. Classic cron runs such a
// job once (right after the jump); Next skips the day entirely.
func TestReviewCronSpringForwardSkipsDay(t *testing.T) {
	ny, err := time.LoadLocation("America/New_York")
	if err != nil {
		t.Skip(err)
	}
	c := MustCron("30 2 * * *").In(ny)
	got := c.Next(time.Date(2026, 3, 8, 0, 0, 0, 0, ny))
	t.Logf("next=%s", got)
	if got.Day() != 8 {
		t.Errorf("daily 02:30 skipped 2026-03-08 entirely; next fire %s", got)
	}
}
