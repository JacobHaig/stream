package schedule

import (
	"testing"
	"time"
)

// TestWindowsThatOverlapStayOpen: when a window opens before the last one
// closed, the window stays open until the last one closes.
func TestWindowsThatOverlapStayOpen(t *testing.T) {
	win := &window{MaintenanceWindow: MaintenanceWindow{Pipeline: "ingest", Cron: MustCron("*/10 * * * *").In(time.UTC), Duration: 15 * time.Minute}}
	at := func(hour, minute int) time.Time { return time.Date(2026, 5, 1, hour, minute, 0, 0, time.UTC) }
	win.at(at(9, 12))
	if !win.open() || !win.until.Equal(at(9, 25)) || !win.next.Equal(at(9, 20)) {
		t.Fatalf("at 9:12: since %v until %v next %v", win.since, win.until, win.next)
	}
	closed := &window{MaintenanceWindow: MaintenanceWindow{Pool: "large", Cron: MustCron("0 2 * * *").In(time.UTC), Duration: time.Hour}}
	closed.at(at(3, 0))
	if closed.open() || !closed.next.Equal(time.Date(2026, 5, 2, 2, 0, 0, 0, time.UTC)) {
		t.Fatalf("at 3:00: since %v next %v, want closed until 2:00 the next day", closed.since, closed.next)
	}
	closed.at(at(2, 59))
	if !closed.open() || !closed.since.Equal(at(2, 0)) || !closed.until.Equal(at(3, 0)) {
		t.Fatalf("at 2:59: since %v until %v", closed.since, closed.until)
	}
}
