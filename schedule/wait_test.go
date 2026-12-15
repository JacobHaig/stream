package schedule

import (
	"testing"
	"time"
)

func TestWorstWaitOfEachTriggerKind(t *testing.T) {
	cases := []struct {
		name    string
		trigger Trigger
		wait    time.Duration
		forever bool
	}{
		{"every 30s", Every(30 * time.Second), 30 * time.Second, false},
		{"on_arrival defaults", OnArrival(0, 0), DefaultArrivalCheck + maxSettleWait*DefaultArrivalSettle, false},
		{"continuous", Continuous(), time.Second, false},
		{"manual", Manual(), 0, true},
		{"once", Once(), 0, true},
		{"hourly cron", CronTrigger(MustCron("0 * * * *")), time.Hour, false},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			wait, forever := testCase.trigger.WorstWait(0)
			if wait != testCase.wait || forever != testCase.forever {
				t.Fatalf("WorstWait = (%s, %v), want (%s, %v)", wait, forever, testCase.wait, testCase.forever)
			}
		})
	}
}

// TestLargestCronGapIsNotTheNominalPeriod checks the gaps a bound has to
// clear: a weekly expression leaves a week, and a monthly one leaves the
// longest month, not the average.
func TestLargestCronGapIsNotTheNominalPeriod(t *testing.T) {
	from := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	cases := []struct {
		expr string
		want time.Duration
	}{
		{"*/5 * * * *", 5 * time.Minute},
		{"0 * * * *", time.Hour},
		{"0 0 * * *", 24 * time.Hour},
		{"0 9 * * 1", 7 * 24 * time.Hour},
		{"0 0 1 * *", 31 * 24 * time.Hour},
		{"0 0 1 1 *", 366 * 24 * time.Hour},
		// Only on weekdays: Friday to Monday is three days.
		{"0 6 * * 1-5", 3 * 24 * time.Hour},
	}
	for _, testCase := range cases {
		t.Run(testCase.expr, func(t *testing.T) {
			gap, forever := largestCronGap(MustCron(testCase.expr), from)
			if forever {
				t.Fatalf("largestCronGap(%q) says never", testCase.expr)
			}
			if gap != testCase.want {
				t.Fatalf("largestCronGap(%q) = %s, want %s", testCase.expr, gap, testCase.want)
			}
		})
	}
}

func TestLargestCronGapOfNoCron(t *testing.T) {
	if _, forever := largestCronGap(nil, time.Now()); !forever {
		t.Fatal("a missing cron never runs")
	}
}
