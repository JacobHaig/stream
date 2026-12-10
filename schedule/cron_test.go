package schedule

import (
	"testing"
	"time"
)

func TestCronNext(t *testing.T) {
	at := func(s string) time.Time {
		v, err := time.Parse("2006-01-02 15:04", s)
		if err != nil {
			t.Fatal(err)
		}
		return v
	}
	tests := []struct {
		expr, from, want string
	}{
		{"* * * * *", "2026-12-07 10:15", "2026-12-07 10:16"},
		{"*/15 * * * *", "2026-12-07 10:15", "2026-12-07 10:30"},
		{"0 * * * *", "2026-12-07 10:15", "2026-12-07 11:00"},
		{"30 9 * * *", "2026-12-07 10:15", "2026-12-08 09:30"},
		{"0 9-17/4 * * *", "2026-12-07 10:15", "2026-12-07 13:00"},
		{"5,10,50 * * * *", "2026-12-07 10:15", "2026-12-07 10:50"},
		{"0 0 1 * *", "2026-12-07 10:15", "2027-01-01 00:00"},
		{"0 0 * * MON", "2026-12-07 10:15", "2026-12-14 00:00"}, // 2026-12-07 is a Monday
		{"0 0 * * 7", "2026-12-07 10:15", "2026-12-13 00:00"},   // 7 is Sunday
		{"0 0 * * sun", "2026-12-07 10:15", "2026-12-13 00:00"},
		{"0 0 13 * 5", "2026-12-07 10:15", "2026-12-11 00:00"}, // Friday or the 13th: the first wins
		{"0 0 29 2 *", "2026-12-07 10:15", "2028-02-29 00:00"},
		{"0 12 * JAN-MAR *", "2026-12-07 10:15", "2027-01-01 12:00"},
		{"10/20 * * * *", "2026-12-07 10:15", "2026-12-07 10:30"},
		{"@hourly", "2026-12-07 10:15", "2026-12-07 11:00"},
		{"@daily", "2026-12-07 10:15", "2026-12-08 00:00"},
		{"@weekly", "2026-12-07 10:15", "2026-12-13 00:00"},
		{"@monthly", "2026-12-07 10:15", "2027-01-01 00:00"},
		{"@yearly", "2026-12-07 10:15", "2027-01-01 00:00"},
	}
	for _, tt := range tests {
		c, err := ParseCron(tt.expr)
		if err != nil {
			t.Errorf("ParseCron(%q): %v", tt.expr, err)
			continue
		}
		got := c.Next(at(tt.from).Add(30 * time.Second))
		if !got.Equal(at(tt.want)) {
			t.Errorf("%q.Next(%s) = %s, want %s", tt.expr, tt.from, got.Format("2006-01-02 15:04 Mon"), tt.want)
		}
	}
	// A date that never happens, such as February 30, no longer gets as far
	// as Next: ParseCron refuses it, because a trigger built on one would
	// never fire and never say so. See TestDeadCronIsRefused.
	if _, err := ParseCron("0 0 30 2 *"); err == nil {
		t.Error("February 30 parsed")
	}
}

func TestCronTimezone(t *testing.T) {
	c, err := ParseCronIn("0 6 * * *", "America/New_York")
	if err != nil {
		t.Fatal(err)
	}
	got := c.Next(time.Date(2026, 12, 7, 12, 0, 0, 0, time.UTC)) // 07:00 in New York
	if want := time.Date(2026, 12, 8, 11, 0, 0, 0, time.UTC); !got.Equal(want) {
		t.Errorf("Next = %s, want %s", got, want)
	}
	if _, err := ParseCronIn("* * * * *", "Mars/Olympus"); err == nil {
		t.Error("unknown zone accepted")
	}
	tr, err := ParseTrigger("cron 0 6 * * * in America/New_York")
	if err != nil || tr.String() != "cron 0 6 * * * in America/New_York" {
		t.Errorf("ParseTrigger = %v, %v", tr, err)
	}
}

func TestCronErrors(t *testing.T) {
	for _, expr := range []string{"", "* * * *", "* * * * * *", "60 * * * *", "* 24 * * *", "* * 0 * *",
		"* * * 13 *", "* * * * 8", "5-1 * * * *", "*/0 * * * *", "a * * * *", "1,,2 * * * *", "*/x * * * *", "@sometimes"} {
		if _, err := ParseCron(expr); err == nil {
			t.Errorf("ParseCron(%q): no error", expr)
		}
	}
}

func TestParseTrigger(t *testing.T) {
	for in, want := range map[string]string{
		"every 30s": "every 30s", "30s": "every 30s", "continuous": "continuous", "manual": "manual",
		"once": "once", "cron */5 * * * *": "cron */5 * * * *", "every 1m": "every 1m0s",
		"on_arrival":                    "on_arrival 250ms settle 1s",
		"on_arrival 500ms":              "on_arrival 500ms settle 1s",
		"on_arrival 100ms settle 2s":    "on_arrival 100ms settle 2s",
		"ON_ARRIVAL 100ms SETTLE 1m30s": "on_arrival 100ms settle 1m30s",
	} {
		tr, err := ParseTrigger(in)
		if err != nil {
			t.Errorf("ParseTrigger(%q): %v", in, err)
			continue
		}
		if tr.String() != want {
			t.Errorf("ParseTrigger(%q) = %q, want %q", in, tr.String(), want)
		}
	}
	for _, in := range []string{"every", "every -1s", "cron", "cron * *", "sometimes", "once now",
		"on_arrival 0s", "on_arrival soon", "on_arrival 1s settle", "on_arrival 1s wait 2s", "on_arrival 1s settle -2s"} {
		if _, err := ParseTrigger(in); err == nil {
			t.Errorf("ParseTrigger(%q): no error", in)
		}
	}
}
