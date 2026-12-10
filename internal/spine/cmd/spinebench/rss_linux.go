package main

import (
	"os"
	"strconv"
	"strings"
)

// residentBytes returns the current and peak resident set of this process,
// read from /proc/self/status (VmRSS and VmHWM, both in kibibytes).
func residentBytes() (now, peak int64) {
	data, err := os.ReadFile("/proc/self/status")
	if err != nil {
		return 0, 0
	}
	for line := range strings.Lines(string(data)) {
		name, rest, ok := strings.Cut(line, ":")
		if !ok {
			continue
		}
		var dst *int64
		switch name {
		case "VmRSS":
			dst = &now
		case "VmHWM":
			dst = &peak
		default:
			continue
		}
		fields := strings.Fields(rest)
		if len(fields) == 0 {
			continue
		}
		if kib, err := strconv.ParseInt(fields[0], 10, 64); err == nil {
			*dst = kib << 10
		}
	}
	return now, peak
}
