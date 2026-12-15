package freshness_test

import (
	"strings"
	"testing"
	"time"

	"github.com/uhstray-io/stream/freshness"
)

func TestValidateRejectsBadBounds(t *testing.T) {
	cases := []struct {
		name        string
		declaration freshness.Declaration
		want        string
	}{
		{"warn after error", freshness.Declaration{WarnAfter: 10 * time.Minute, ErrorAfter: 5 * time.Minute}, "warn first"},
		{"negative error", freshness.Declaration{ErrorAfter: -time.Second}, "must be more than 0"},
		{"negative warn", freshness.Declaration{WarnAfter: -time.Second, ErrorAfter: time.Minute}, "must be more than 0"},
		{"warn with no error", freshness.Declaration{WarnAfter: time.Minute}, "needs an error_after"},
		{"unknown measure", freshness.Declaration{Measure: "staleness", ErrorAfter: time.Minute}, "unknown freshness measure"},
		{"event time not ready", freshness.Declaration{Measure: freshness.EventTime, ErrorAfter: time.Minute}, "does not have yet"},
		{"unknown mode", freshness.Declaration{Mode: "lazy", ErrorAfter: time.Minute}, "unknown freshness mode"},
		{"deferred with no every", freshness.Declaration{Mode: freshness.ModeDeferred, ErrorAfter: time.Hour}, "needs every"},
		{"every without deferred", freshness.Declaration{Mode: freshness.ModeEager, Every: time.Hour}, "only used by the deferred mode"},
		{"event column without measure", freshness.Declaration{ErrorAfter: time.Minute, EventColumn: "ts"}, "only used by the event_time measure"},
		{"unknown unachievable", freshness.Declaration{ErrorAfter: time.Minute, Unachievable: "shrug"}, "unknown freshness unachievable"},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			err := testCase.declaration.Validate()
			if err == nil {
				t.Fatalf("Validate(%v) = nil, want an error about %q", testCase.declaration, testCase.want)
			}
			if !strings.Contains(err.Error(), testCase.want) {
				t.Fatalf("Validate(%v) = %v, want an error about %q", testCase.declaration, err, testCase.want)
			}
		})
	}
}

func TestValidateAcceptsGoodBounds(t *testing.T) {
	good := []freshness.Declaration{
		{},
		{ErrorAfter: 5 * time.Minute},
		{WarnAfter: time.Minute, ErrorAfter: 5 * time.Minute},
		{Measure: freshness.Processing, ErrorAfter: time.Hour},
		{Mode: freshness.ModeEager},
		{Mode: freshness.ModeDeferred, Every: 24 * time.Hour},
		{ErrorAfter: time.Minute, Unachievable: freshness.WarnUnachievable},
	}
	for _, declaration := range good {
		if err := declaration.Validate(); err != nil {
			t.Fatalf("Validate(%v) = %v, want nil", declaration, err)
		}
	}
}

func TestDeclaredIsFalseForTheZeroValue(t *testing.T) {
	var declaration freshness.Declaration
	if declaration.Declared() || declaration.Bounded() {
		t.Fatal("the zero declaration must declare nothing: a pipeline without one pays no cost")
	}
	if got := declaration.Of(); got != freshness.BacklogAge {
		t.Fatalf("default measure = %q, want backlog_age", got)
	}
}

func TestLevelOfAge(t *testing.T) {
	declaration := freshness.Declaration{WarnAfter: time.Minute, ErrorAfter: 5 * time.Minute}
	cases := []struct {
		age  time.Duration
		want freshness.Level
	}{
		{0, freshness.Fresh},
		{time.Minute, freshness.Fresh},
		{time.Minute + time.Nanosecond, freshness.Warn},
		{5 * time.Minute, freshness.Warn},
		{5*time.Minute + time.Nanosecond, freshness.Breach},
	}
	for _, testCase := range cases {
		if got := declaration.Level(testCase.age); got != testCase.want {
			t.Fatalf("Level(%s) = %q, want %q", testCase.age, got, testCase.want)
		}
	}
}

func TestAchievableAgainstTheWorstWait(t *testing.T) {
	declaration := freshness.Declaration{WarnAfter: time.Minute, ErrorAfter: 5 * time.Minute}
	cases := []struct {
		name     string
		delay    time.Duration
		forever  bool
		possible bool
		warning  bool
	}{
		{"every 30s", 30 * time.Second, false, true, false},
		{"on arrival", 1250 * time.Millisecond, false, true, false},
		{"every 10m", 10 * time.Minute, false, false, false},
		{"hourly cron", time.Hour, false, false, false},
		{"manual", 0, true, false, false},
		{"every 2m warns", 2 * time.Minute, false, true, true},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			possible, warning := declaration.Achievable(testCase.delay, testCase.forever)
			if possible != testCase.possible || warning != testCase.warning {
				t.Fatalf("Achievable(%s, forever=%v) = (%v, %v), want (%v, %v)", testCase.delay, testCase.forever, possible, warning, testCase.possible, testCase.warning)
			}
		})
	}
}

func TestAchievableIgnoresADeclarationWithNoBound(t *testing.T) {
	declaration := freshness.Declaration{Mode: freshness.ModeDeferred, Every: 24 * time.Hour}
	if possible, warning := declaration.Achievable(0, true); !possible || warning {
		t.Fatalf("a declaration with no bound is always achievable, got (%v, %v)", possible, warning)
	}
}

func TestPropertiesRoundTrip(t *testing.T) {
	declaration := freshness.Declaration{Measure: freshness.Processing, WarnAfter: time.Minute,
		ErrorAfter: 5 * time.Minute, Mode: freshness.ModeDeferred, Every: 24 * time.Hour,
		Unachievable: freshness.WarnUnachievable}
	back, err := freshness.FromProperties(declaration.Properties())
	if err != nil {
		t.Fatalf("FromProperties: %v", err)
	}
	if back != declaration {
		t.Fatalf("round trip = %#v, want %#v", back, declaration)
	}
}

func TestFromPropertiesReadsSQLText(t *testing.T) {
	declaration, err := freshness.FromProperties(map[string]string{
		"refresh_policy":          "recompute",
		freshness.PropErrorAfter:  "5m",
		freshness.PropWarnAfter:   "2m",
		freshness.PropMode:        "Deferred",
		freshness.PropEvery:       "1d",
		freshness.PropMeasure:     "Backlog_Age",
		freshness.PropEventColumn: "",
	})
	if err != nil {
		t.Fatalf("FromProperties: %v", err)
	}
	want := freshness.Declaration{Measure: freshness.BacklogAge, WarnAfter: 2 * time.Minute,
		ErrorAfter: 5 * time.Minute, Mode: freshness.ModeDeferred, Every: 24 * time.Hour}
	if declaration != want {
		t.Fatalf("FromProperties = %#v, want %#v", declaration, want)
	}
}

func TestFromPropertiesRejectsUnknownAndBadValues(t *testing.T) {
	if _, err := freshness.FromProperties(map[string]string{"freshness.bound": "5m"}); err == nil ||
		!strings.Contains(err.Error(), "unknown table property") {
		t.Fatalf("unknown freshness property: got %v", err)
	}
	if _, err := freshness.FromProperties(map[string]string{freshness.PropErrorAfter: "soon"}); err == nil ||
		!strings.Contains(err.Error(), "invalid duration") {
		t.Fatalf("bad duration: got %v", err)
	}
}

func TestFromPropertiesOfATableWithNoDeclaration(t *testing.T) {
	declaration, err := freshness.FromProperties(map[string]string{"refresh_policy": "recompute"})
	if err != nil {
		t.Fatalf("FromProperties: %v", err)
	}
	if declaration.Declared() {
		t.Fatal("a table with no freshness property must declare nothing")
	}
}

func TestInheritTakesThePipelineBoundOnlyWhenTheTableSetsNone(t *testing.T) {
	pipeline := freshness.Declaration{Measure: freshness.BacklogAge, WarnAfter: time.Minute,
		ErrorAfter: 5 * time.Minute, Mode: freshness.ModeEager}
	empty := freshness.Declaration{}.Inherit(pipeline)
	if empty != pipeline {
		t.Fatalf("a table with no declaration inherits the whole pipeline bound, got %#v", empty)
	}
	own := freshness.Declaration{ErrorAfter: 30 * time.Second}.Inherit(pipeline)
	if own.ErrorAfter != 30*time.Second || own.WarnAfter != 0 {
		t.Fatalf("a table with its own bound keeps all of it, got %#v", own)
	}
	if own.Mode != freshness.ModeEager {
		t.Fatalf("the mode is still inherited, got %q", own.Mode)
	}
}

func TestParseDuration(t *testing.T) {
	cases := map[string]time.Duration{
		"30s": 30 * time.Second, "5m": 5 * time.Minute, "7d": 7 * 24 * time.Hour,
		"1h30m": 90 * time.Minute, "250ms": 250 * time.Millisecond, "0": 0, "2w": 14 * 24 * time.Hour,
		"-5m": -5 * time.Minute,
	}
	for text, want := range cases {
		got, err := freshness.ParseDuration(text)
		if err != nil || got != want {
			t.Fatalf("ParseDuration(%q) = (%s, %v), want %s", text, got, err, want)
		}
	}
	for _, text := range []string{"", "5 m", "5", "five", "5x"} {
		if _, err := freshness.ParseDuration(text); err == nil {
			t.Fatalf("ParseDuration(%q) = nil error, want one", text)
		}
	}
}

// TestResolveTakesTheMostSpecificBound checks the precedence a data
// contract, a table property and a pipeline block resolve in: the
// contract's bound wins whole, because it is the one a consumer relies on.
func TestResolveTakesTheMostSpecificBound(t *testing.T) {
	contract := freshness.Declaration{ErrorAfter: time.Minute}
	table := freshness.Declaration{ErrorAfter: 5 * time.Minute}
	pipeline := freshness.Declaration{ErrorAfter: time.Hour, Unachievable: freshness.WarnUnachievable}

	got := freshness.Resolve(contract, table, pipeline)
	if got.ErrorAfter != time.Minute {
		t.Errorf("the contract's bound must win, got %s", got.ErrorAfter)
	}
	// What no level above it states is still inherited from below.
	if got.Unachievable != freshness.WarnUnachievable {
		t.Errorf("unachievable must come from the pipeline, got %q", got.Unachievable)
	}
	// With no contract, the table's bound wins over the pipeline's.
	if got := freshness.Resolve(freshness.Declaration{}, table, pipeline); got.ErrorAfter != 5*time.Minute {
		t.Errorf("the table's bound must win over the pipeline's, got %s", got.ErrorAfter)
	}
	// With neither, the pipeline's applies.
	if got := freshness.Resolve(freshness.Declaration{}, freshness.Declaration{}, pipeline); got.ErrorAfter != time.Hour {
		t.Errorf("the pipeline's bound must apply, got %s", got.ErrorAfter)
	}
}

// TestResolveOfOneOrNoneIsTheDeclarationItself checks the edges, so that a
// caller with one level does not need a special case.
func TestResolveOfOneOrNoneIsTheDeclarationItself(t *testing.T) {
	if got := freshness.Resolve(); got.Declared() {
		t.Errorf("no declaration at all must resolve to none, got %v", got)
	}
	only := freshness.Declaration{ErrorAfter: time.Minute, Mode: freshness.ModeEager}
	if got := freshness.Resolve(only); got != only {
		t.Errorf("one declaration must resolve to itself, got %v", got)
	}
}

// TestResolveMatchesAChainOfInherit checks that Resolve is the chain it
// replaces, so a caller that composes Inherit by hand gets the same
// answer as one that does not.
func TestResolveMatchesAChainOfInherit(t *testing.T) {
	contract := freshness.Declaration{Mode: freshness.ModeDeferred, Every: time.Hour}
	table := freshness.Declaration{Measure: freshness.Processing, ErrorAfter: 5 * time.Minute}
	pipeline := freshness.Declaration{ErrorAfter: time.Hour, Unachievable: freshness.WarnUnachievable}
	if got, want := freshness.Resolve(contract, table, pipeline), contract.Inherit(table.Inherit(pipeline)); got != want {
		t.Errorf("Resolve = %v, the Inherit chain = %v", got, want)
	}
}
