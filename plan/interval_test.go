package plan

import (
	"strings"
	"testing"
	"time"
)

func TestParseInterval(t *testing.T) {
	cases := []struct {
		text string
		want time.Duration
	}{
		{"10 MINUTE", 10 * time.Minute},
		{"10 minutes", 10 * time.Minute},
		{"1 hour 30 minutes", 90 * time.Minute},
		{"2 WEEKS", 14 * 24 * time.Hour},
		{"0 SECOND", 0},
		{"-5 seconds", -5 * time.Second},
		{"250 MILLISECONDS", 250 * time.Millisecond},
		{"7 microsecond", 7 * time.Microsecond},
	}
	for _, testCase := range cases {
		got, err := ParseInterval(testCase.text)
		if err != nil || got != testCase.want {
			t.Errorf("ParseInterval(%q) = %v, %v; want %v", testCase.text, got, err, testCase.want)
		}
	}
	refused := []struct{ text, want string }{
		{"", "want a number and a unit"},
		{"10", "want a number and a unit"},
		{"ten minutes", "is not a whole number"},
		{"1 month", "a month has no fixed length"},
		{"2 years", "a year has no fixed length"},
		{"3 fortnights", "unknown unit"},
		{"9223372036854775807 DAY", "too long"},
	}
	for _, testCase := range refused {
		_, err := ParseInterval(testCase.text)
		if err == nil || !strings.Contains(err.Error(), testCase.want) {
			t.Errorf("ParseInterval(%q) = %v; want an error with %q", testCase.text, err, testCase.want)
		}
	}
}

func TestIntervalString(t *testing.T) {
	cases := map[time.Duration]string{
		90 * time.Minute:        "INTERVAL '90' MINUTE",
		2 * time.Hour:           "INTERVAL '2' HOUR",
		14 * 24 * time.Hour:     "INTERVAL '14' DAY",
		1500 * time.Millisecond: "INTERVAL '1500' MILLISECOND",
		time.Microsecond:        "INTERVAL '1' MICROSECOND",
		0:                       "INTERVAL '0' DAY",
	}
	for length, want := range cases {
		if got := (Interval{Length: length}).String(); got != want {
			t.Errorf("%v: got %s, want %s", length, got, want)
		}
	}
}

func TestIntervalArithmetic(t *testing.T) {
	source := exprRow()
	bound := rel{}
	for index := range exprSchema.Len() {
		column := exprSchema.Column(index)
		bound.cols = append(bound.cols, relCol{name: column.Name, kind: column.Kind})
	}
	cases := []struct {
		expr Expr
		want any
	}{
		{Add(C("t"), Interval{Length: 10 * time.Minute}), exprTime.Add(10 * time.Minute)},
		{Sub(C("t"), Interval{Length: time.Hour}), exprTime.Add(-time.Hour)},
		{Add(Interval{Length: time.Second}, C("t")), exprTime.Add(time.Second)},
		{Add(C("d"), Interval{Length: 2 * time.Hour}), time.Date(2026, 3, 4, 2, 0, 0, 0, time.UTC)},
		{Add(C("n"), Interval{Length: time.Hour}), nil},
	}
	for _, testCase := range cases {
		expr := testCase.expr
		if testCase.want == nil {
			expr = Add(Cast{X: C("n"), To: exprSchema.Column(7).Kind}, Interval{Length: time.Hour})
		}
		compiled, err := bindExpr(expr, bound)
		if err != nil {
			t.Errorf("%s: %v", expr, err)
			continue
		}
		if got, want := compiled.eval(source), mustValue(testCase.want); got != want {
			t.Errorf("%s = %v, want %v", expr, got, want)
		}
	}
	refused := []Expr{
		Add(C("i"), Interval{Length: time.Hour}),
		Sub(Interval{Length: time.Hour}, C("t")),
		Interval{Length: time.Hour},
		Mul(C("t"), Interval{Length: time.Hour}),
	}
	for _, expr := range refused {
		if _, err := bindExpr(expr, bound); err == nil || !strings.Contains(err.Error(), "INTERVAL") {
			t.Errorf("%s: got %v, want an error about INTERVAL", expr, err)
		}
	}
}
