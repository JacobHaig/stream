package nodemem

import (
	"math"
	"strconv"
	"strings"
)

// parseMemTotal reads the MemTotal line of the Linux /proc/meminfo format
// and returns the machine's memory in bytes. It reports known as false when
// the text has no MemTotal line it understands, so that a kernel that one
// day writes the line differently leaves the fallback standing instead of
// producing a wrong number.
//
// Only Linux has this file, but the function has no build constraint on
// purpose: it is a parser over a string, and keeping it here lets its test
// run on every system against a sample of the format rather than against
// whatever machine the test happens to run on.
func parseMemTotal(meminfo string) (bytes int64, known bool) {
	for line := range strings.Lines(meminfo) {
		name, rest, found := strings.Cut(line, ":")
		if !found || name != "MemTotal" {
			continue
		}
		fields := strings.Fields(rest)
		// The kernel writes "MemTotal: <number> kB", and has written
		// kibibytes for as long as the file has existed.
		if len(fields) != 2 || !strings.EqualFold(fields[1], "kB") {
			return 0, false
		}
		kib, err := strconv.ParseInt(fields[0], 10, 64)
		if err != nil || kib <= 0 || kib > math.MaxInt64>>10 {
			return 0, false
		}
		return kib << 10, true
	}
	return 0, false
}
