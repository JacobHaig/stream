package schedule_test

import (
	"strings"
	"testing"

	"github.com/uhstray-io/stream/schedule"
)

// TestDeadCronIsRefused: a cron expression whose fields are each legal but
// whose date never happens, such as 30 February, used to parse. Trigger.next
// then returned "no next check" at every loop, so the pipeline sat idle for
// the life of the service with nothing logged and nothing wrong on the
// dashboard. A trigger that can never fire has to be refused where it is
// written.
func TestDeadCronIsRefused(t *testing.T) {
	for _, expr := range []string{"0 0 30 2 *", "0 0 31 2 *", "0 0 31 4 *"} {
		if cron, err := schedule.ParseCron(expr); err == nil {
			t.Errorf("ParseCron(%q) = %v, want an error: it never runs", expr, cron)
		} else if !strings.Contains(err.Error(), "never run") {
			t.Errorf("ParseCron(%q) error = %v, want it to say the cron never runs", expr, err)
		}
		if _, err := schedule.ParseTrigger("cron " + expr); err == nil {
			t.Errorf("ParseTrigger(cron %q) was accepted, want an error", expr)
		}
	}
	// Dates that are rare but real still parse: 29 February happens inside
	// the five-year window, and so does the last day of a 31-day month.
	for _, expr := range []string{"0 0 29 2 *", "0 0 31 1 *", "@daily", "*/5 * * * *"} {
		if _, err := schedule.ParseCron(expr); err != nil {
			t.Errorf("ParseCron(%q) = %v, want it accepted", expr, err)
		}
	}
}

// TestAddRefusesACronThatNeverRuns: the service is the boundary a trigger
// has to be good at, whatever built it.
func TestAddRefusesACronThatNeverRuns(t *testing.T) {
	lake := newLake(t)
	svc := schedule.New(nil, nil, schedule.Checkpoints(lake.checkpoints), schedule.Logger(quiet()))
	for _, cron := range []*schedule.Cron{nil, {}} {
		err := svc.Add(t.Context(), lake.ingest(), schedule.CronTrigger(cron))
		if err == nil {
			t.Fatalf("Add accepted a cron trigger (%v) that never runs", cron)
		}
		if !strings.Contains(err.Error(), "never run") {
			t.Errorf("Add error = %v, want it to say the trigger never runs", err)
		}
	}
}
