package schedule_test

import (
	"testing"
	"time"

	"github.com/uhstray-io/stream/config"
	"github.com/uhstray-io/stream/schedule"
)

// A trigger of stream.yaml prints the check and settle times it runs
// with: an on_arrival trigger with no times prints the defaults of
// schedule.OnArrival, not 0.
func TestArrivalTriggerPrintsWhatItRunsWith(t *testing.T) {
	// config keeps its own copy of the defaults; this keeps it equal.
	if schedule.DefaultArrivalCheck != 250*time.Millisecond || schedule.DefaultArrivalSettle != time.Second {
		t.Fatalf("the defaults of OnArrival changed to %v and %v: change them in config too", schedule.DefaultArrivalCheck, schedule.DefaultArrivalSettle)
	}
	for _, test := range []struct {
		trigger config.Trigger
		want    string
	}{
		{config.Trigger{Kind: config.TriggerOnArrival}, "on_arrival 250ms settle 1s"},
		{config.Trigger{Kind: config.TriggerOnArrival, Every: 2 * time.Second}, "on_arrival 2s settle 1s"},
		{config.Trigger{Kind: config.TriggerOnArrival, Every: time.Second, Settle: 5 * time.Second}, "on_arrival 1s settle 5s"},
		{config.Trigger{Kind: config.TriggerEvery, Every: time.Minute}, "every 1m"},
	} {
		if got := test.trigger.String(); got != test.want {
			t.Errorf("%+v prints %q, want %q", test.trigger, got, test.want)
		}
	}
}
