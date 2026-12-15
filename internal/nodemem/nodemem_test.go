package nodemem

import (
	"math"
	"runtime/debug"
	"strings"
	"testing"
)

func TestOfKeepsTheNumberItIsGiven(t *testing.T) {
	for _, bytes := range []int64{1, 1 << 20, 100 << 20, 7<<30 + 13} {
		bound := Of(bytes)
		if bound.Bytes != bytes {
			t.Errorf("Of(%d) bound is %d bytes, want %d", bytes, bound.Bytes, bytes)
		}
		if bound.From != OriginSet {
			t.Errorf("Of(%d) came from %v, want %v", bytes, bound.From, OriginSet)
		}
	}
}

// A bound of zero or less would let a reader read nothing at all, so Of
// replaces it with the fallback rather than handing back a bound that cannot
// make progress.
func TestOfReplacesANumberThatIsNotABound(t *testing.T) {
	for _, bytes := range []int64{0, -1, math.MinInt64} {
		bound := Of(bytes)
		if bound.Bytes != floorBytes {
			t.Errorf("Of(%d) bound is %d bytes, want the floor %d", bytes, bound.Bytes, floorBytes)
		}
		if bound.From != OriginSet {
			t.Errorf("Of(%d) came from %v, want %v", bytes, bound.From, OriginSet)
		}
	}
}

func TestFitsAtBelowAndAboveTheBound(t *testing.T) {
	bound := Of(1000)
	cases := []struct {
		read int64
		want bool
	}{
		{read: math.MinInt64, want: true},
		{read: 0, want: true},
		{read: 1, want: true},
		{read: 999, want: true},
		{read: 1000, want: true},
		{read: 1001, want: false},
		{read: math.MaxInt64, want: false},
	}
	for _, testCase := range cases {
		if got := bound.Fits(testCase.read); got != testCase.want {
			t.Errorf("%v.Fits(%d) is %t, want %t", bound, testCase.read, got, testCase.want)
		}
	}
}

func TestDetectIsABoundANodeCanRunUnder(t *testing.T) {
	bound := Detect()
	if bound.Bytes < floorBytes {
		t.Errorf("Detect gave %d bytes, below the floor of %d", bound.Bytes, floorBytes)
	}
	if !bound.Fits(floorBytes) {
		t.Errorf("Detect gave %v, which does not fit a read of the floor", bound)
	}
	if bound.Fits(math.MaxInt64) {
		t.Errorf("Detect gave %v, which fits any read at all", bound)
	}
}

func TestDetectIsStableAcrossCalls(t *testing.T) {
	first := Detect()
	for range 100 {
		if again := Detect(); again != first {
			t.Fatalf("Detect gave %v and then %v", first, again)
		}
	}
}

// With GOMEMLIMIT set, the bound is a share of it and says so. The limit set
// here is far above what this test binary holds, so setting it changes how
// the bound is worked out without changing how the collector runs.
func TestDetectPrefersGoMemLimit(t *testing.T) {
	const limit = 8 << 30
	previous := debug.SetMemoryLimit(limit)
	t.Cleanup(func() { debug.SetMemoryLimit(previous) })

	bound := detect()
	if bound.From != OriginGoMemLimit {
		t.Errorf("with GOMEMLIMIT set, the bound came from %v, want %v", bound.From, OriginGoMemLimit)
	}
	if want := int64(limit) / goMemLimitParts; bound.Bytes != want {
		t.Errorf("with GOMEMLIMIT at %d the bound is %d bytes, want %d", limit, bound.Bytes, want)
	}
}

// With GOMEMLIMIT unset, the bound comes from the machine, or from the
// fallback on a system that cannot say what the machine has. The expected
// number is derived from what this machine reports, so the test gives the
// same answer on a laptop and on a build server.
func TestDetectFallsBackToTheMachineThenTheDefault(t *testing.T) {
	previous := debug.SetMemoryLimit(math.MaxInt64)
	t.Cleanup(func() { debug.SetMemoryLimit(previous) })

	bound := detect()
	total, known := Total()
	if !known {
		if bound != (Bound{Bytes: floorBytes, From: OriginDefault}) {
			t.Errorf("with nothing known the bound is %v, want the fallback of %d bytes", bound, floorBytes)
		}
		return
	}
	if bound.From != OriginSystem {
		t.Errorf("with %d bytes of memory the bound came from %v, want %v", total, bound.From, OriginSystem)
	}
	if want := shareOf(total, systemParts, OriginSystem); bound != want {
		t.Errorf("with %d bytes of memory the bound is %v, want %v", total, bound, want)
	}
}

func TestShareOfNeverGoesBelowTheFloor(t *testing.T) {
	cases := []struct {
		available int64
		parts     int64
		want      int64
	}{
		{available: 64 << 30, parts: systemParts, want: 8 << 30},
		{available: 8 << 30, parts: goMemLimitParts, want: 2 << 30},
		{available: floorBytes * systemParts, parts: systemParts, want: floorBytes},
		{available: 1 << 20, parts: systemParts, want: floorBytes},
		{available: 0, parts: systemParts, want: floorBytes},
		{available: -1 << 30, parts: systemParts, want: floorBytes},
	}
	for _, testCase := range cases {
		bound := shareOf(testCase.available, testCase.parts, OriginSystem)
		if bound.Bytes != testCase.want {
			t.Errorf("one part in %d of %d bytes is %d, want %d",
				testCase.parts, testCase.available, bound.Bytes, testCase.want)
		}
		if bound.From != OriginSystem {
			t.Errorf("one part in %d of %d bytes came from %v, want %v",
				testCase.parts, testCase.available, bound.From, OriginSystem)
		}
	}
}

func TestOriginReadsAfterTheWordFrom(t *testing.T) {
	cases := []struct {
		origin Origin
		want   string
	}{
		{origin: OriginDefault, want: "the built-in default"},
		{origin: OriginSet, want: "a setting"},
		{origin: OriginGoMemLimit, want: "GOMEMLIMIT"},
		{origin: OriginSystem, want: "the machine's memory"},
		{origin: Origin(200), want: "an unknown source"},
	}
	for _, testCase := range cases {
		if got := testCase.origin.String(); got != testCase.want {
			t.Errorf("origin %d reads %q, want %q", uint8(testCase.origin), got, testCase.want)
		}
	}
}

func TestBoundReadsLikeEnglish(t *testing.T) {
	cases := []struct {
		bound Bound
		want  string
	}{
		{bound: Bound{Bytes: 2 << 30, From: OriginSystem}, want: "2.0 GiB (from the machine's memory)"},
		{bound: Bound{Bytes: floorBytes, From: OriginDefault}, want: "64.0 MiB (from the built-in default)"},
		{bound: Of(512 << 20), want: "512.0 MiB (from a setting)"},
		{bound: Bound{Bytes: 1 << 30, From: OriginGoMemLimit}, want: "1.0 GiB (from GOMEMLIMIT)"},
	}
	for _, testCase := range cases {
		if got := testCase.bound.String(); got != testCase.want {
			t.Errorf("the bound reads %q, want %q", got, testCase.want)
		}
	}
	if said := Detect().String(); !strings.Contains(said, " (from ") {
		t.Errorf("this machine's bound reads %q, which does not say where it came from", said)
	}
}

func TestFormatBytes(t *testing.T) {
	cases := []struct {
		bytes int64
		want  string
	}{
		{bytes: 0, want: "0 B"},
		{bytes: 512, want: "512 B"},
		{bytes: 1023, want: "1023 B"},
		{bytes: 1024, want: "1.0 KiB"},
		{bytes: 1536, want: "1.5 KiB"},
		{bytes: 64 << 20, want: "64.0 MiB"},
		{bytes: 2 << 30, want: "2.0 GiB"},
		{bytes: 3 << 40, want: "3.0 TiB"},
		{bytes: 5 << 50, want: "5.0 PiB"},
		{bytes: math.MaxInt64, want: "8.0 EiB"},
		{bytes: -1, want: "-1 B"},
	}
	for _, testCase := range cases {
		if got := formatBytes(testCase.bytes); got != testCase.want {
			t.Errorf("%d bytes reads %q, want %q", testCase.bytes, got, testCase.want)
		}
	}
}

// Total is a system call on some systems and nothing at all on others. What
// it must never do is answer with a figure a bound cannot be made from.
func TestTotalAnswersWithRealMemoryOrNotAtAll(t *testing.T) {
	bytes, known := Total()
	if !known {
		t.Logf("this system does not report its memory; the fallback of %d bytes stands", floorBytes)
		return
	}
	if bytes <= 0 {
		t.Fatalf("this machine reports %d bytes of memory", bytes)
	}
	if bytes < floorBytes {
		t.Errorf("this machine reports %s of memory, too little to be the real figure", formatBytes(bytes))
	}
	again, _ := Total()
	if again != bytes {
		t.Errorf("two reads of this machine's memory gave %d and %d bytes", bytes, again)
	}
}
