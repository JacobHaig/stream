package nodemem

import "testing"

// A sample of the real file, short of the lines after the ones that matter.
// The test reads this rather than the running machine, so it gives the same
// answer everywhere, Linux or not.
const sampleMeminfo = `MemTotal:       16303564 kB
MemFree:         2440884 kB
MemAvailable:   11363836 kB
Buffers:          363092 kB
Cached:          8129204 kB
SwapCached:            0 kB
SwapTotal:       2097148 kB
`

func TestParseMemTotalReadsTheRealFormat(t *testing.T) {
	bytes, known := parseMemTotal(sampleMeminfo)
	if !known {
		t.Fatal("the MemTotal line of a real /proc/meminfo was not understood")
	}
	if want := int64(16303564) << 10; bytes != want {
		t.Errorf("MemTotal of 16303564 kB read as %d bytes, want %d", bytes, want)
	}
}

// The kernel has always written kibibytes, but this package would rather
// fall back than report a number it is guessing at.
func TestParseMemTotalRefusesWhatItDoesNotUnderstand(t *testing.T) {
	cases := []struct {
		name    string
		meminfo string
	}{
		{name: "empty", meminfo: ""},
		{name: "no MemTotal line", meminfo: "MemFree: 2440884 kB\n"},
		{name: "a name that only starts the same", meminfo: "MemTotalHuge:  16303564 kB\n"},
		{name: "no number", meminfo: "MemTotal:\n"},
		{name: "a word for a number", meminfo: "MemTotal:       plenty kB\n"},
		{name: "no unit", meminfo: "MemTotal:       16303564\n"},
		{name: "a unit it does not know", meminfo: "MemTotal:       16303564 MB\n"},
		{name: "a negative number", meminfo: "MemTotal:       -16303564 kB\n"},
		{name: "zero", meminfo: "MemTotal:       0 kB\n"},
		{name: "more than a number can hold", meminfo: "MemTotal:       99999999999999999999 kB\n"},
		{name: "kibibytes that overflow when turned into bytes", meminfo: "MemTotal:       9223372036854775807 kB\n"},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			bytes, known := parseMemTotal(testCase.meminfo)
			if known {
				t.Errorf("read %d bytes from %q, want no answer at all", bytes, testCase.meminfo)
			}
			if bytes != 0 {
				t.Errorf("read %d bytes with no answer, want 0", bytes)
			}
		})
	}
}

func TestParseMemTotalTakesTheUnitEitherWay(t *testing.T) {
	for _, meminfo := range []string{"MemTotal: 1024 kB\n", "MemTotal: 1024 KB\n", "MemTotal: 1024 Kb\n"} {
		bytes, known := parseMemTotal(meminfo)
		if !known || bytes != 1<<20 {
			t.Errorf("%q read as %d bytes (known %t), want 1048576", meminfo, bytes, known)
		}
	}
}

// The last line of /proc/meminfo ends with a newline, but a reader that gets
// the file without one still has to work.
func TestParseMemTotalReadsALastLineWithNoNewline(t *testing.T) {
	bytes, known := parseMemTotal("MemFree: 100 kB\nMemTotal: 2048 kB")
	if !known || bytes != 2<<20 {
		t.Errorf("a last line with no newline read as %d bytes (known %t), want 2097152", bytes, known)
	}
}
