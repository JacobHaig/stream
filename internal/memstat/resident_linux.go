package memstat

import (
	"os"
	"strconv"
	"strings"
)

// Resident returns the current and peak resident set of this process,
// read from /proc/self/status (VmRSS and VmHWM, both in kibibytes).
func Resident() (now, peak int64) {
	data, err := os.ReadFile("/proc/self/status")
	if err != nil {
		return 0, 0
	}
	for line := range strings.Lines(string(data)) {
		name, rest, found := strings.Cut(line, ":")
		if !found {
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

// Private returns the anonymous resident memory of this process: its own
// pages, without the file pages the kernel is keeping for it. The peak is
// 0 because the kernel records a high-water mark for the whole resident
// set (VmHWM) and not for the anonymous part of it.
func Private() (now, peak int64) {
	data, err := os.ReadFile("/proc/self/status")
	if err != nil {
		return 0, 0
	}
	for line := range strings.Lines(string(data)) {
		name, rest, found := strings.Cut(line, ":")
		if !found || name != "RssAnon" {
			continue
		}
		fields := strings.Fields(rest)
		if len(fields) == 0 {
			continue
		}
		if kib, err := strconv.ParseInt(fields[0], 10, 64); err == nil {
			return kib << 10, 0
		}
	}
	return 0, 0
}
